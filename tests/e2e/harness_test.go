package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"

	demopb "workflowmvp/gen/demo"
	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

type stepAction struct {
	DelayMs, FailTimes, BarrierSize int
	FailAlways                      bool
	FailMsg, BarrierGroup, Gate     string
}

type workflowPlan struct {
	Payload string                `json:"payload,omitempty"`
	Steps   map[string]stepAction `json:"steps,omitempty"`
}

type stepOutput struct {
	Step, Worker, Payload string
	Deps                  map[string]depDigest `json:"deps,omitempty"`
}

type depDigest struct{ Status, Payload, Error string }

type stepEvent struct {
	WorkflowID, Step, Worker, ExecutionID string
	StartedAt, FinishedAt                 time.Time
	Cancelled                             bool
}

type observer struct {
	mu       sync.Mutex
	gates    map[string]chan struct{}
	barriers map[string]*struct {
		count int
		done  chan struct{}
	}
	attempts map[string]int
	events   []stepEvent
}

func newObserver() *observer {
	return &observer{
		gates:    map[string]chan struct{}{},
		attempts: map[string]int{},
		barriers: map[string]*struct {
			count int
			done  chan struct{}
		}{},
	}
}

func (o *observer) gate(name string) chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	if ch, ok := o.gates[name]; ok {
		return ch
	}
	ch := make(chan struct{})
	o.gates[name] = ch
	return ch
}

func (o *observer) openGate(name string) {
	ch := o.gate(name)
	o.mu.Lock()
	select {
	case <-ch:
	default:
		close(ch)
	}
	o.mu.Unlock()
}

func (o *observer) recordStart(wfID, step, workerName, execID string) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.attempts[wfID+":"+step]++
	o.events = append(o.events, stepEvent{WorkflowID: wfID, Step: step, Worker: workerName, ExecutionID: execID, StartedAt: time.Now()})
	return o.attempts[wfID+":"+step]
}

func (o *observer) recordFinish(execID string, cancelled bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i := len(o.events) - 1; i >= 0; i-- {
		if o.events[i].ExecutionID == execID {
			o.events[i].FinishedAt, o.events[i].Cancelled = time.Now(), cancelled
			return
		}
	}
}

func (o *observer) waitBarrier(ctx context.Context, group string, size int) error {
	o.mu.Lock()
	b, ok := o.barriers[group]
	if !ok {
		b = &struct {
			count int
			done  chan struct{}
		}{done: make(chan struct{})}
		o.barriers[group] = b
	}
	if b.count++; b.count >= size {
		select {
		case <-b.done:
		default:
			close(b.done)
		}
	}
	done := b.done
	o.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (o *observer) snapshot() []stepEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.events)
}

func (o *observer) waitEvent(t *testing.T, timeout time.Duration, pred func(stepEvent) bool) stepEvent {
	t.Helper()
	for d := time.Now().Add(timeout); time.Now().Before(d); time.Sleep(15 * time.Millisecond) {
		for _, ev := range o.snapshot() {
			if pred(ev) {
				return ev
			}
		}
	}
	t.Fatalf("timed out waiting for event; events=%+v", o.snapshot())
	return stepEvent{}
}

type workerConfig struct {
	Name, GRPCAddr, Types string
	Slots                 int
	Obs                   *observer
}

func startWorker(t *testing.T, cfg workerConfig) func() {
	t.Helper()
	if cfg.Slots <= 0 {
		cfg.Slots = 4
	}
	if cfg.Types == "" {
		cfg.Types = "e2e.work:1,e2e.join:1"
	}
	conn, err := grpc.NewClient(cfg.GRPCAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	var handlers []worker.Handler
	for _, spec := range strings.Split(cfg.Types, ",") {
		typ, verStr, ok := strings.Cut(strings.TrimSpace(spec), ":")
		if ver, _ := strconv.Atoi(verStr); ok && ver >= 1 {
			handlers = append(handlers, worker.Handler{TaskType: typ, TaskVersion: int32(ver), Execute: handlerFor(typ, cfg.Name, cfg.Obs)})
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx, pb.NewWorkerSchedulerClient(conn), cfg.Slots, handlers...) }()
	stop := sync.OnceFunc(func() {
		cancel()
		<-done
		_ = conn.Close()
	})
	t.Cleanup(stop)
	return stop
}

func handlerFor(typ, workerName string, obs *observer) func(context.Context, *pb.AssignedTask) (*anypb.Any, error) {
	switch typ {
	case "enrich":
		return func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			var in demopb.EnrichInput
			if err := task.GetWorkflowInput().UnmarshalTo(&in); err != nil {
				return nil, err
			}
			return anypb.New(&demopb.EnrichOutput{Text: strings.TrimSpace(in.GetText()) + in.GetSuffix()})
		}
	case "format":
		return func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			var in demopb.EnrichOutput
			if dep := task.GetDependencies()["enrich"]; dep == nil || dep.GetOutput() == nil || dep.GetOutput().UnmarshalTo(&in) != nil {
				return nil, errors.New("invalid enrich dependency")
			}
			return anypb.New(&demopb.FormatOutput{Text: "[grpc:" + strings.TrimSpace(in.GetText()) + "]"})
		}
	}
	return func(ctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
		var plan workflowPlan
		_ = json.Unmarshal(task.GetWorkflowInput().GetValue(), &plan)
		act, attempt := plan.Steps[task.StepName], 1
		if obs != nil {
			attempt = obs.recordStart(task.WorkflowId, task.StepName, workerName, task.ExecutionId)
			defer func() { obs.recordFinish(task.ExecutionId, ctx.Err() != nil) }()
		}
		if act.BarrierGroup != "" && obs != nil {
			if err := obs.waitBarrier(ctx, act.BarrierGroup, act.BarrierSize); err != nil {
				return nil, err
			}
		}
		if act.Gate != "" && obs != nil {
			select {
			case <-obs.gate(act.Gate):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if act.DelayMs > 0 {
			select {
			case <-time.After(time.Duration(act.DelayMs) * time.Millisecond):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if act.FailAlways || (act.FailTimes > 0 && attempt <= act.FailTimes) {
			if act.FailMsg != "" {
				return nil, errors.New(act.FailMsg)
			}
			return nil, fmt.Errorf("step %s failed attempt %d", task.StepName, attempt)
		}
		out := stepOutput{Step: task.StepName, Worker: workerName, Payload: plan.Payload}
		if deps := task.GetDependencies(); len(deps) > 0 {
			out.Deps = make(map[string]depDigest, len(deps))
			for _, k := range slices.Sorted(maps.Keys(deps)) {
				d, st := deps[k], "SUCCEEDED"
				if d.GetStatus() == pb.CompletionStatus_COMPLETION_STATUS_FAILED {
					st = "FAILED"
				}
				out.Deps[k] = depDigest{st, string(d.GetOutput().GetValue()), d.GetErrorMessage()}
			}
		}
		rawOut, _ := json.Marshal(out)
		return &anypb.Any{TypeUrl: "type.googleapis.com/e2e.StepOut", Value: rawOut}, nil
	}
}

type workerProc struct {
	cmd  *exec.Cmd
	done chan struct{}
}

// startWorkerProcess spawns an isolated OS process running worker.Run for SIGKILL/SIGSTOP takeover tests.
func startWorkerProcess(t *testing.T, name, grpcAddr string, gate <-chan struct{}, onFinish func()) *workerProc {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/gate", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-gate:
			w.WriteHeader(http.StatusNoContent)
		case <-r.Context().Done():
			w.WriteHeader(http.StatusRequestTimeout)
		}
	})
	mux.HandleFunc("/finish", func(w http.ResponseWriter, _ *http.Request) {
		if onFinish != nil {
			onFinish()
		}
		w.WriteHeader(http.StatusNoContent)
	})
	bridge := httptest.NewServer(mux)
	t.Cleanup(bridge.Close)

	cmd := exec.Command(os.Args[0], "-test.run=^TestE2EWorkerProcessHelper$")
	cmd.Env = append(os.Environ(), "E2E_WORKER_HELPER=1", "E2E_WORKER_NAME="+name, "E2E_GRPC_ADDR="+grpcAddr, "E2E_BRIDGE_URL="+bridge.URL)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker %s: %v", name, err)
	}
	wp := &workerProc{cmd: cmd, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); close(wp.done) }()
	t.Cleanup(func() {
		if cmd.Process != nil {
			_ = cmd.Process.Signal(syscall.SIGCONT)
			_ = cmd.Process.Signal(syscall.SIGTERM)
		}
		select {
		case <-wp.done:
		case <-time.After(3 * time.Second):
			if cmd.Process != nil {
				_ = cmd.Process.Kill()
			}
			<-wp.done
		}
	})
	return wp
}

func (w *workerProc) Kill() {
	if w.cmd.Process != nil {
		_ = w.cmd.Process.Kill()
	}
	<-w.done
}

func (w *workerProc) Signal(t *testing.T, sig os.Signal) {
	t.Helper()
	if err := w.cmd.Process.Signal(sig); err != nil {
		t.Fatalf("signal %v: %v", sig, err)
	}
}

func TestE2EWorkerProcessHelper(t *testing.T) {
	if os.Getenv("E2E_WORKER_HELPER") != "1" {
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	conn, err := grpc.NewClient(os.Getenv("E2E_GRPC_ADDR"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		os.Exit(2)
	}
	defer conn.Close()
	name, bridge := os.Getenv("E2E_WORKER_NAME"), os.Getenv("E2E_BRIDGE_URL")
	_ = worker.Run(ctx, pb.NewWorkerSchedulerClient(conn), 1, worker.Handler{
		TaskType: "e2e.work", TaskVersion: 1,
		Execute: func(hctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			defer func() {
				fCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				req, _ := http.NewRequestWithContext(fCtx, http.MethodPost, bridge+"/finish", nil)
				if resp, err := http.DefaultClient.Do(req); err == nil {
					_ = resp.Body.Close()
				}
			}()
			req, _ := http.NewRequestWithContext(hctx, http.MethodGet, bridge+"/gate", nil)
			if resp, err := http.DefaultClient.Do(req); err != nil {
				return nil, err
			} else {
				_ = resp.Body.Close()
			}
			raw, _ := json.Marshal(stepOutput{Step: task.StepName, Worker: name})
			return &anypb.Any{TypeUrl: "type.googleapis.com/e2e.StepOut", Value: raw}, nil
		},
	})
}

func planEnvelope(t *testing.T, p workflowPlan) workflow.ProtoEnvelope {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	return workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/e2e.Plan", Data: raw}
}

func pollUntil(t *testing.T, ctx context.Context, desc string, fn func() bool) {
	t.Helper()
	for !fn() {
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for %s: %v", desc, ctx.Err())
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func waitTerminal(t *testing.T, ctx context.Context, svc workflow.Service, id string) workflow.Result {
	t.Helper()
	var res workflow.Result
	pollUntil(t, ctx, "terminal "+id, func() bool {
		var err error
		if res, err = svc.GetResult(ctx, id); err != nil {
			t.Fatalf("GetResult(%s): %v", id, err)
		}
		return res.Status == workflow.Succeeded || res.Status == workflow.Failed || res.Status == workflow.Cancelled
	})
	return res
}

func waitStepStatus(t *testing.T, ctx context.Context, svc workflow.Service, id, step string, want workflow.Status) {
	t.Helper()
	pollUntil(t, ctx, fmt.Sprintf("%s/%s=%s", id, step, want), func() bool {
		d, err := svc.Detail(ctx, id)
		if err != nil {
			t.Fatalf("Detail(%s): %v", id, err)
		}
		return slices.ContainsFunc(d.Steps, func(s workflow.Step) bool { return s.Name == step && s.Status == want })
	})
}
