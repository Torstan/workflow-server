package scheduler

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow/internal/model"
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

func startTestWorkerRPC(t *testing.T, s *Scheduler) pb.WorkerSchedulerClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := NewWorkerServer(s)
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
	olderClient := startTestWorkerRPC(t, olderSched)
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

	// Let the older RPC reach the server and block on pool acquisition, then send a newer heartbeat.
	time.Sleep(150 * time.Millisecond)
	if _, err := newerClient.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "w-pool"}); err != nil {
		t.Fatal(err)
	}
	newerSeen, _, err := newerSched.GetWorkerStatus(ctx, "w-pool")
	if err != nil || newerSeen.IsZero() {
		t.Fatalf("newer heartbeat status = (%v, %v), want non-zero", newerSeen, err)
	}

	// Keep holding slightly longer before unblocking the older RPC.
	time.Sleep(100 * time.Millisecond)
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

func TestPullTaskLockWaitDoesNotShiftWorkerHeartbeatAndCommitsWaiting(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	schedPool, adminPool := newSchedulerTestPools(t, 4)

	sched := NewPostgres(schedPool)
	client := startTestWorkerRPC(t, sched)

	// Register worker_session row so we can lock it while PullTask is in flight.
	if _, err := client.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "w-lock"}); err != nil {
		t.Fatal(err)
	}
	id, err := sched.Create(ctx, CreateCommand{
		Type: "clock-wait", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		Tasks: []TaskDefinition{{Key: "step", Type: "work", Version: 1, MaxAttempts: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := sched.repo.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}

	lockTx, err := adminPool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lockTx.Rollback(context.Background())
	if _, err := lockTx.Exec(ctx, "SELECT instance_id FROM worker_session WHERE instance_id=$1 FOR UPDATE", "w-lock"); err != nil {
		t.Fatal(err)
	}

	type pullRes struct {
		resp *pb.PullTaskResponse
		err  error
	}
	done := make(chan pullRes, 1)
	go func() {
		resp, err := client.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "w-lock", TaskType: "work", TaskVersion: 1})
		done <- pullRes{resp, err}
	}()

	// Hold the worker_session lock for 200ms while PullTask waits, then capture DB time before releasing.
	time.Sleep(200 * time.Millisecond)
	var afterLockWait time.Time
	if err := adminPool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&afterLockWait); err != nil {
		t.Fatal(err)
	}
	if err := lockTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	res := <-done
	if res.err != nil || res.resp.GetTask() == nil {
		t.Fatalf("PullTask = (%v, %v), want assigned task", res.resp, res.err)
	}

	seen, online, err := sched.GetWorkerStatus(ctx, "w-lock")
	if err != nil || !online || seen.IsZero() {
		t.Fatalf("worker status = (%v, %t, %v), want online", seen, online, err)
	}
	if seen.After(afterLockWait) {
		t.Fatalf("worker_session last_heartbeat_at = %v shifted past lock-wait checkpoint %v", seen, afterLockWait)
	}

	// WAITING must already be committed synchronously when PullTask returns (without draining the server).
	detail, err := sched.Detail(ctx, id)
	if err != nil || len(detail.Steps) != 1 {
		t.Fatalf("Detail = (%+v, %v), want 1 step", detail, err)
	}
	step := detail.Steps[0]
	if step.Status != model.Waiting || step.StateChangedAtUnixMicro <= 0 {
		t.Fatalf("step = %+v, want WAITING with positive state_changed_at_us", step)
	}
}
