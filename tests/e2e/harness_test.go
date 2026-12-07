package e2e_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

func startWorker(t *testing.T, grpcAddr string, slots int, handlers ...worker.Handler) func() {
	t.Helper()
	conn, err := grpc.NewClient(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- worker.Run(ctx, pb.NewWorkerSchedulerClient(conn), slots, handlers...) }()
	stop := sync.OnceFunc(func() {
		cancel()
		<-done
		_ = conn.Close()
	})
	t.Cleanup(stop)
	return stop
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
	mux.HandleFunc("/finish", func(w http.ResponseWriter, _ *http.Request) { onFinish(); w.WriteHeader(http.StatusNoContent) })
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
		_ = cmd.Process.Signal(syscall.SIGCONT)
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-wp.done:
		case <-time.After(3 * time.Second):
			_ = cmd.Process.Kill()
			<-wp.done
		}
	})
	return wp
}

func (w *workerProc) Kill() { _ = w.cmd.Process.Kill(); <-w.done }
func (w *workerProc) Signal(t *testing.T, s os.Signal) {
	if err := w.cmd.Process.Signal(s); err != nil {
		t.Fatalf("signal %v: %v", s, err)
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
		Execute: func(hctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
			defer func() {
				if resp, err := http.Post(bridge+"/finish", "", nil); err == nil {
					_ = resp.Body.Close()
				}
			}()
			req, _ := http.NewRequestWithContext(hctx, http.MethodGet, bridge+"/gate", nil)
			if resp, err := http.DefaultClient.Do(req); err != nil {
				return nil, err
			} else {
				_ = resp.Body.Close()
			}
			return &anypb.Any{TypeUrl: "type.googleapis.com/e2e.Worker", Value: []byte(name)}, nil
		},
	})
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
