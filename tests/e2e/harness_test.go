package e2e_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
	"workflow-server/workflow/worker"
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
