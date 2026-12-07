package e2e_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"workflowmvp/business/app"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

type e2eStringBuilder struct{}

func (e2eStringBuilder) Build(_ context.Context, r app.Request) (workflow.CreateRequest, error) {
	msg, err := workflow.NewMessage(r.Payload)
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	if _, ok := msg.(*wrapperspb.StringValue); !ok {
		return workflow.CreateRequest{}, fmt.Errorf("e2e.async requires google.protobuf.StringValue")
	}
	fallback, err := workflow.MarshalMessage(wrapperspb.String("e2e_fallback"))
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	return workflow.CreateRequest{
		Type: "e2e.async", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: r.Payload, Fallback: fallback, ResultTaskKey: "format",
		Tasks: []workflow.TaskDefinition{
			{Key: "enrich", Type: "e2e_enrich", Version: 1, MaxAttempts: 3},
			{Key: "format", Type: "e2e_format", Version: 1, MaxAttempts: 3, DependsOn: []string{"enrich"}},
		},
	}, nil
}

type localInstance struct {
	wf                workflow.Service
	grpcAddr, httpURL string
	stop              func()
}

type localCluster struct{ instances [2]*localInstance }

func startLocalCluster(t *testing.T, pollInterval time.Duration) *localCluster {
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
		go func() { mDone <- sched.Run(mCtx, scheduler.RunConfig{PollInterval: pollInterval}) }()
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
		biz.Register("e2e.async", e2eStringBuilder{})
		httpSrv := httptest.NewServer((&app.HTTPServer{App: biz, WorkerStatus: sched, Log: quiet}).Handler())
		inst := &localInstance{
			wf: wf, grpcAddr: lis.Addr().String(), httpURL: httpSrv.URL,
			stop: sync.OnceFunc(func() {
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
