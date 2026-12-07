package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow/internal/model"
)

func TestPruneExpiredWorkerSessions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := pgtest.NewPool(t, "workflow_store", "../../../../schema.sql")
	s := &Postgres{DB: pool}

	if err := s.PruneExpiredWorkerSessions(ctx, 0); err == nil {
		t.Fatal("expected error for non-positive retention duration")
	}

	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "stale-idle"}, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "recent-idle"}, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-busy", Type: "prune", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{{
		ID: "task-busy", Key: "s0", Type: "tp-busy", Version: 1,
		JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	if assigned, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "stale-busy", TaskType: "tp-busy", TaskVersion: 1}, "exec-busy"); err != nil || assigned == nil {
		t.Fatalf("ClaimTask: %v, %v", assigned, err)
	}
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "stale-busy", ActiveExecutionIds: []string{"exec-busy"}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE worker_session SET last_heartbeat_at=clock_timestamp()-interval '25 hours' WHERE instance_id='stale-busy'`); err != nil {
		t.Fatal(err)
	}

	if err := s.PruneExpiredWorkerSessions(ctx, 24*time.Hour); err != nil {
		t.Fatal(err)
	}
	if seen, online, err := s.GetWorkerStatus(ctx, "stale-idle"); err != nil || !seen.IsZero() || online {
		t.Fatalf("pruned stale-idle status = (%v, %t, %v), want zero offline", seen, online, err)
	}
	for _, kept := range []string{"stale-busy", "recent-idle"} {
		if seen, _, err := s.GetWorkerStatus(ctx, kept); err != nil || seen.IsZero() {
			t.Fatalf("expected %s to remain after prune, got seen=%v err=%v", kept, seen, err)
		}
	}
}

func TestPruneCompletedWorkflows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := pgtest.NewPool(t, "workflow_store", "../../../../schema.sql")
	s := &Postgres{DB: pool}

	for _, bad := range []time.Duration{0, -time.Second} {
		if err := s.PruneCompletedWorkflows(ctx, bad); err == nil {
			t.Fatalf("PruneCompletedWorkflows(%v) succeeded, want error", bad)
		}
	}

	seedDAG := func(wid string) {
		t.Helper()
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "prune", Version: 1, MaxConcurrency: 1,
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Hour, []NewTask{
			{ID: wid + "-t1", Key: "s1", Type: "tp-prune", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			{ID: wid + "-t2", Key: "s2", Type: "tp-prune", Version: 1, DependsOn: []string{"s1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
		}); err != nil {
			t.Fatal(err)
		}
	}

	for _, tc := range []struct {
		id     string
		status model.Status
		age    string
	}{
		{"wf-prn-ok", model.Succeeded, "2 hours"},
		{"wf-prn-fail", model.Failed, "2 hours"},
		{"wf-prn-cancel", model.Cancelled, "2 hours"},
		{"wf-prn-recent", model.Succeeded, "5 minutes"},
	} {
		seedDAG(tc.id)
		if _, err := pool.Exec(ctx,
			`UPDATE workflow SET status=$2,completed_at=clock_timestamp()-$3::interval WHERE id=$1`,
			tc.id, tc.status, tc.age,
		); err != nil {
			t.Fatal(err)
		}
	}
	seedDAG("wf-prn-running")

	if err := s.PruneCompletedWorkflows(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	var wfCount, taskCount, depCount int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM workflow),
		(SELECT count(*) FROM task),
		(SELECT count(*) FROM task_dependency)`,
	).Scan(&wfCount, &taskCount, &depCount); err != nil {
		t.Fatal(err)
	}
	if wfCount != 2 || taskCount != 4 || depCount != 2 {
		t.Fatalf("after prune: wf=%d task=%d dep=%d, want 2/4/2", wfCount, taskCount, depCount)
	}
	for _, kept := range []string{"wf-prn-recent", "wf-prn-running"} {
		if _, err := s.GetWorkflow(ctx, kept); err != nil {
			t.Fatalf("expected %s to remain after prune: %v", kept, err)
		}
	}
	if _, err := s.GetWorkflow(ctx, "wf-prn-ok"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("pruned workflow lookup err = %v, want pgx.ErrNoRows", err)
	}
}
