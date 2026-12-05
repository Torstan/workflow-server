package e2e_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"workflowmvp/business/app"
	"workflowmvp/business/demo"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

type localInstance struct {
	wf       workflow.Service
	grpcAddr string
	httpURL  string
	stop     func()
}

type localCluster struct{ instances [2]*localInstance }

func startLocalCluster(t *testing.T, pollInterval time.Duration) dagSystem {
	t.Helper()
	if pollInterval <= 0 {
		pollInterval = 10 * time.Millisecond
	}
	pool := pgtest.NewPool(t, "workflow_e2e", "../../schema.sql")
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := &localCluster{}
	for i := range c.instances {
		sched := scheduler.NewPostgres(pool)
		wf := workflow.NewService(sched)
		mCtx, mCancel := context.WithCancel(context.Background())
		mDone := make(chan error, 1)
		go func() { mDone <- sched.Run(mCtx, scheduler.RunConfig{PollInterval: pollInterval, ClaimBatch: 100}) }()

		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			mCancel()
			<-mDone
			t.Fatal(err)
		}
		grpcSrv := scheduler.NewWorkerServer(sched)
		gDone := make(chan error, 1)
		go func() { gDone <- grpcSrv.Serve(lis) }()

		biz := app.New(wf)
		biz.Register("demo.process", demo.Builder{})
		biz.Register("demo.async", demo.AsyncBuilder{})
		notifier := app.NewNotifier()
		watcher := app.NewCompletionWatcher(biz, notifier)
		watcher.Interval, watcher.Log = 20*time.Millisecond, quiet
		wCtx, wCancel := context.WithCancel(context.Background())
		wDone := make(chan struct{})
		go func() { defer close(wDone); watcher.Run(wCtx) }()
		httpSrv := httptest.NewServer((&app.HTTPServer{App: biz, Log: quiet}).Handler())

		inst := &localInstance{
			wf: wf, grpcAddr: lis.Addr().String(), httpURL: httpSrv.URL,
			stop: sync.OnceFunc(func() {
				wCancel()
				<-wDone
				notifier.Close()
				httpSrv.Close()
				grpcSrv.GracefulStop()
				_ = lis.Close()
				if err := <-gDone; err != nil && err != grpc.ErrServerStopped {
					t.Errorf("grpc serve: %v", err)
				}
				mCancel()
				if err := <-mDone; err != nil {
					t.Errorf("scheduler run: %v", err)
				}
			}),
		}
		t.Cleanup(inst.stop)
		c.instances[i] = inst
	}
	return c
}

func (c *localCluster) WorkflowAt(idx int) workflow.Service { return c.instances[idx].wf }
func (c *localCluster) HTTPBaseURL(idx int) string          { return c.instances[idx].httpURL }
func (c *localCluster) WorkerGRPCAddr(idx int) string       { return c.instances[idx].grpcAddr }
func (c *localCluster) StopInstance(idx int)                { c.instances[idx].stop() }
