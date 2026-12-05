package e2e_test

import (
	"bytes"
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

// dagSystem exposes only the public contract surface of a workflow cluster.
type dagSystem interface {
	WorkflowAt(idx int) workflow.Service
	HTTPBaseURL(idx int) string
	WorkerGRPCAddr(idx int) string
	StopInstance(idx int)
}

type stepAction struct {
	DelayMs, FailTimes, BarrierSize int
	FailAlways, PanicOnFirst        bool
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

type observerServer struct {
	srv      *httptest.Server
	mu       sync.Mutex
	signals  map[string]chan struct{}
	barriers map[string]*struct {
		count int
		done  chan struct{}
	}
	attempts       map[string]int
	inflight, peak int
	events         []stepEvent
}

func newObserver(t *testing.T) *observerServer {
	t.Helper()
	o := &observerServer{
		signals: map[string]chan struct{}{}, attempts: map[string]int{},
		barriers: map[string]*struct {
			count int
			done  chan struct{}
		}{},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/ready", func(w http.ResponseWriter, r *http.Request) {
		o.closeSig("ready:" + r.URL.Query().Get("worker"))
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		var q struct{ WorkflowID, Step, Worker, ExecutionID string }
		_ = json.NewDecoder(r.Body).Decode(&q)
		o.mu.Lock()
		o.attempts[q.WorkflowID+":"+q.Step]++
		att := o.attempts[q.WorkflowID+":"+q.Step]
		o.inflight++
		o.peak = max(o.peak, o.inflight)
		o.events = append(o.events, stepEvent{q.WorkflowID, q.Step, q.Worker, q.ExecutionID, time.Now(), time.Time{}, false})
		o.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]int{"attempt": att})
	})
	mux.HandleFunc("/finish", func(w http.ResponseWriter, r *http.Request) {
		var q struct {
			ExecutionID string
			Cancelled   bool
		}
		_ = json.NewDecoder(r.Body).Decode(&q)
		o.mu.Lock()
		o.inflight = max(o.inflight-1, 0)
		for i := len(o.events) - 1; i >= 0; i-- {
			if o.events[i].ExecutionID == q.ExecutionID {
				o.events[i].FinishedAt, o.events[i].Cancelled = time.Now(), q.Cancelled
				break
			}
		}
		o.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("/barrier", func(w http.ResponseWriter, r *http.Request) {
		g, size := r.URL.Query().Get("group"), mustAtoi(r.URL.Query().Get("size"))
		o.mu.Lock()
		b, ok := o.barriers[g]
		if !ok {
			b = &struct {
				count int
				done  chan struct{}
			}{done: make(chan struct{})}
			o.barriers[g] = b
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
		waitCh(w, r, done)
	})
	mux.HandleFunc("/gate", func(w http.ResponseWriter, r *http.Request) { waitCh(w, r, o.sig("gate:"+r.URL.Query().Get("name"))) })
	o.srv = httptest.NewServer(mux)
	t.Cleanup(o.srv.Close)
	return o
}

func waitCh(w http.ResponseWriter, r *http.Request, ch <-chan struct{}) {
	select {
	case <-ch:
		w.WriteHeader(http.StatusNoContent)
	case <-r.Context().Done():
		w.WriteHeader(http.StatusRequestTimeout)
	}
}

func (o *observerServer) sig(k string) chan struct{} {
	o.mu.Lock()
	defer o.mu.Unlock()
	if ch, ok := o.signals[k]; ok {
		return ch
	}
	ch := make(chan struct{})
	o.signals[k] = ch
	return ch
}

func (o *observerServer) closeSig(k string) {
	ch := o.sig(k)
	o.mu.Lock()
	select {
	case <-ch:
	default:
		close(ch)
	}
	o.mu.Unlock()
}

func (o *observerServer) URL() string          { return o.srv.URL }
func (o *observerServer) openGate(name string) { o.closeSig("gate:" + name) }
func (o *observerServer) peakInflight() int    { o.mu.Lock(); defer o.mu.Unlock(); return o.peak }
func (o *observerServer) snapshot() []stepEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return slices.Clone(o.events)
}
func (o *observerServer) waitReady(t *testing.T, names ...string) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for _, n := range names {
		select {
		case <-o.sig("ready:" + n):
		case <-time.After(time.Until(deadline)):
			t.Fatalf("worker %s did not signal ready", n)
		}
	}
}
func (o *observerServer) waitEvent(t *testing.T, timeout time.Duration, pred func(stepEvent) bool) stepEvent {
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

type workerProc struct {
	name string
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	stop func()
}

type workerConfig struct {
	Name, GRPCAddr, ObserverURL, Types string
	Slots                              int
}

func startWorkerProcess(t *testing.T, cfg workerConfig) *workerProc {
	t.Helper()
	if cfg.Slots <= 0 {
		cfg.Slots = 4
	}
	if cfg.Types == "" {
		cfg.Types = "e2e.work:1,e2e.join:1"
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestE2EWorkerProcessHelper$")
	cmd.Env = append(os.Environ(), "E2E_WORKER_HELPER=1", "E2E_WORKER_NAME="+cfg.Name,
		"E2E_GRPC_ADDR="+cfg.GRPCAddr, "E2E_OBSERVER_URL="+cfg.ObserverURL,
		"E2E_SLOTS="+strconv.Itoa(cfg.Slots), "E2E_TYPES="+cfg.Types)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatalf("start worker %s: %v", cfg.Name, err)
	}
	wp := &workerProc{name: cfg.Name, cmd: cmd, done: make(chan struct{})}
	go func() { wp.err = cmd.Wait(); close(wp.done) }()
	wp.stop = sync.OnceFunc(func() {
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
	t.Cleanup(wp.stop)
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
		t.Fatalf("signal %v to %s: %v", sig, w.name, err)
	}
}
func (w *workerProc) WaitExit(t *testing.T, timeout time.Duration) error {
	t.Helper()
	select {
	case <-w.done:
		return w.err
	case <-time.After(timeout):
		t.Fatalf("worker %s did not exit within %v", w.name, timeout)
		return nil
	}
}

// TestE2EWorkerProcessHelper runs an isolated real workflow/worker.Run OS process.
func TestE2EWorkerProcessHelper(t *testing.T) {
	if os.Getenv("E2E_WORKER_HELPER") != "1" {
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	name, obsURL := os.Getenv("E2E_WORKER_NAME"), os.Getenv("E2E_OBSERVER_URL")
	conn, err := grpc.NewClient(os.Getenv("E2E_GRPC_ADDR"), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		os.Exit(2)
	}
	defer conn.Close()

	var handlers []worker.Handler
	for _, spec := range strings.Split(os.Getenv("E2E_TYPES"), ",") {
		typ, verStr, ok := strings.Cut(strings.TrimSpace(spec), ":")
		if ver := mustAtoi(verStr); ok && ver >= 1 {
			handlers = append(handlers, worker.Handler{TaskType: typ, TaskVersion: int32(ver), Execute: handlerFor(typ, name, obsURL)})
		}
	}
	if obsURL != "" {
		_ = postJSON(ctx, obsURL+"/ready?worker="+name, nil, nil)
	}
	_ = worker.Run(ctx, pb.NewWorkerSchedulerClient(conn), max(mustAtoi(os.Getenv("E2E_SLOTS")), 1), handlers...)
}

func handlerFor(typ, workerName, obsURL string) func(context.Context, *pb.AssignedTask) (*anypb.Any, error) {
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
		if obsURL != "" {
			var reply struct{ Attempt int }
			_ = postJSON(ctx, obsURL+"/start", map[string]string{
				"WorkflowID": task.WorkflowId, "Step": task.StepName, "Worker": workerName, "ExecutionID": task.ExecutionId,
			}, &reply)
			attempt = max(reply.Attempt, 1)
			defer func() {
				fCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_ = postJSON(fCtx, obsURL+"/finish", map[string]any{"ExecutionID": task.ExecutionId, "Cancelled": ctx.Err() != nil}, nil)
			}()
		}
		if act.PanicOnFirst && attempt == 1 {
			panic("simulated worker crash")
		}
		if act.BarrierGroup != "" && obsURL != "" {
			if err := postJSON(ctx, fmt.Sprintf("%s/barrier?group=%s&size=%d", obsURL, act.BarrierGroup, act.BarrierSize), nil, nil); err != nil {
				return nil, err
			}
		}
		if act.Gate != "" && obsURL != "" {
			if err := postJSON(ctx, obsURL+"/gate?name="+act.Gate, nil, nil); err != nil {
				return nil, err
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

func postJSON(ctx context.Context, url string, payload, dst any) error {
	var body bytes.Buffer
	if payload != nil {
		_ = json.NewEncoder(&body).Encode(payload)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, &body)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if dst != nil {
		_ = json.NewDecoder(resp.Body).Decode(dst)
	}
	return nil
}

func mustAtoi(s string) int { n, _ := strconv.Atoi(s); return n }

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
