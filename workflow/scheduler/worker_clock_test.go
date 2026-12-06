package scheduler

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/tests/pgtest"
)

func newSchedulerTestPools(t *testing.T, schedMaxConns int32) (*pgxpool.Pool, *pgxpool.Pool) {
	t.Helper()
	adminPool := pgtest.NewPool(t, "workflow_sched_clock", "../../schema.sql", func(cfg *pgxpool.Config) {
		cfg.MaxConns = 4
	})
	schedPool := pgtest.NewPoolInSchema(t, pgtest.SchemaOf(adminPool), func(cfg *pgxpool.Config) {
		if schedMaxConns > 0 {
			cfg.MaxConns = schedMaxConns
		}
	})
	return schedPool, adminPool
}

func startTestWorkerRPC(t *testing.T, s *Scheduler, opts ...grpc.ServerOption) pb.WorkerSchedulerClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewWorkerServer(s, opts...)
	done := make(chan error, 1)
	go func() { done <- srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
		if err := <-done; err != nil && err != grpc.ErrServerStopped {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return pb.NewWorkerSchedulerClient(conn)
}

func TestHeartbeatPoolWaitDoesNotOverwriteNewerObservation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	schedPool, adminPool := newSchedulerTestPools(t, 1)

	olderSched := NewPostgres(schedPool)
	newerSched := NewPostgres(adminPool)
	entered := make(chan struct{})
	signalEntered := sync.OnceFunc(func() { close(entered) })
	olderClient := startTestWorkerRPC(t, olderSched, grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		signalEntered()
		return handler(ctx, req)
	}))
	newerClient := startTestWorkerRPC(t, newerSched)

	// Saturate olderSched's single DB connection so the earlier Heartbeat RPC waits on pool acquisition.
	held, err := schedPool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	releaseHeld := func() {
		if !released {
			released = true
			held.Release()
		}
	}
	t.Cleanup(releaseHeld)

	olderDone := make(chan error, 1)
	go func() {
		_, err := olderClient.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "w-pool"})
		olderDone <- err
	}()

	// Wait until the older RPC reaches the server handler and blocks on pool acquisition.
	select {
	case <-entered:
	case err := <-olderDone:
		t.Fatalf("older heartbeat returned before pool wait: %v", err)
	case <-ctx.Done():
		t.Fatalf("older heartbeat never reached server: %v", ctx.Err())
	}
	time.Sleep(25 * time.Millisecond)
	if _, err := newerClient.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "w-pool"}); err != nil {
		t.Fatal(err)
	}
	newerSeen, _, err := newerSched.GetWorkerStatus(ctx, "w-pool")
	if err != nil || newerSeen.IsZero() {
		t.Fatalf("newer heartbeat status = (%v, %v), want non-zero", newerSeen, err)
	}

	// Keep holding slightly longer before unblocking the older RPC.
	time.Sleep(50 * time.Millisecond)
	releaseHeld()
	if err := <-olderDone; err != nil {
		t.Fatal(err)
	}

	finalSeen, online, err := newerSched.GetWorkerStatus(ctx, "w-pool")
	if err != nil || !online {
		t.Fatalf("final status = (%v, %t, %v), want online", finalSeen, online, err)
	}
	if finalSeen.After(newerSeen) {
		t.Fatalf("older RPC delayed by pool wait overwrote newer last_heartbeat_at: %v > %v", finalSeen, newerSeen)
	}
}
