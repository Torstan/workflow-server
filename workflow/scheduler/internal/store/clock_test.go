package store

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow/internal/model"
)

func newStoreTestPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return pgtest.NewPool(t, "workflow_store", "../../../../schema.sql")
}

func TestClockSourceUsesDatabaseClock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	// Fresh heartbeat anchors last_heartbeat_at to DB clock.
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "fresh-worker"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	seen, online, err := s.GetWorkerStatus(ctx, "fresh-worker")
	if err != nil {
		t.Fatal(err)
	}
	var dbNow time.Time
	if err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&dbNow); err != nil {
		t.Fatal(err)
	}
	if !online || dbNow.Sub(seen) > 2*time.Second || seen.After(dbNow.Add(time.Second)) {
		t.Fatalf("fresh worker status = (%v, %t), dbNow = %v", seen, online, dbNow)
	}

	// An observed RPC older than faultInterval starts stale and does not revive online status.
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "stale-worker"}, time.Now().Add(-21*time.Second)); err != nil {
		t.Fatal(err)
	}
	_, staleOnline, err := s.GetWorkerStatus(ctx, "stale-worker")
	if err != nil {
		t.Fatal(err)
	}
	if staleOnline {
		t.Fatal("worker whose only heartbeat arrived 21s ago should not be marked online")
	}

	// CreateWorkflow anchors deadline_at to DB clock_timestamp() + timeout.
	err = s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-clock-test", Type: "clock", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, 5*time.Second, []NewTask{{ID: "t1", Key: "k1", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1}})
	if err != nil {
		t.Fatal(err)
	}
	var deadline, created time.Time
	if err := pool.QueryRow(ctx, "SELECT deadline_at, created_at FROM workflow WHERE id='wf-clock-test'").Scan(&deadline, &created); err != nil {
		t.Fatal(err)
	}
	if delta := deadline.Sub(created); delta < 4*time.Second || delta > 6*time.Second {
		t.Fatalf("deadline_at - created_at = %v, want ~5s anchored to database clock", delta)
	}
}
