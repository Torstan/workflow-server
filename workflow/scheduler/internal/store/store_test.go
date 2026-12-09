package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	workerpb "workflow-server/gen/workflow/worker"
	"workflow-server/tests/pgtest"
	"workflow-server/workflow"
)

func TestPruneExpiredSessionsAndCompletedWorkflows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := pgtest.NewPool(t, "workflow_store", "../../../../schema.sql")
	s := &Postgres{DB: pool}

	for _, bad := range []time.Duration{0, -time.Second} {
		if err := s.PruneExpiredWorkerSessions(ctx, bad); err == nil {
			t.Fatalf("PruneExpiredWorkerSessions(%v) succeeded", bad)
		}
		if err := s.PruneCompletedWorkflows(ctx, bad); err == nil {
			t.Fatalf("PruneCompletedWorkflows(%v) succeeded", bad)
		}
	}

	seedDAG := func(wid, taskType string) {
		t.Helper()
		if err := s.CreateWorkflow(ctx, wid, workflow.CreateRequest{
			Type: "prune", Version: 1, MaxConcurrency: 1, Timeout: time.Hour,
			Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, []NewTask{
			{ID: wid + "-t1", TaskDefinition: workflow.TaskDefinition{Key: "s1", Type: taskType, Version: 1, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 1}},
			{ID: wid + "-t2", TaskDefinition: workflow.TaskDefinition{Key: "s2", Type: taskType, Version: 1, DependsOn: []string{"s1"}, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 1}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	// Worker session pruning: delete >24h idle, keep recent idle and >24h session owning a RUNNING task.
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "stale-idle"}, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "recent-idle"}, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	seedDAG("wf-running", "tp-busy")
	if assigned, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "stale-busy", TaskType: "tp-busy", TaskVersion: 1}, "exec-busy"); err != nil || assigned == nil {
		t.Fatalf("PullTaskImpl: %v, %v", assigned, err)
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
		t.Fatalf("pruned stale-idle = (%v, %t, %v), want zero offline", seen, online, err)
	}
	for _, kept := range []string{"stale-busy", "recent-idle"} {
		if seen, _, err := s.GetWorkerStatus(ctx, kept); err != nil || seen.IsZero() {
			t.Fatalf("expected %s to remain, got seen=%v err=%v", kept, seen, err)
		}
	}

	// Completed workflow pruning: cascade-delete expired terminal workflows, keep recent terminal and RUNNING.
	for _, tc := range []struct {
		id     string
		status workflow.Status
		age    string
	}{
		{"wf-ok", workflow.Succeeded, "2 hours"},
		{"wf-fail", workflow.Failed, "2 hours"},
		{"wf-cancel", workflow.Cancelled, "2 hours"},
		{"wf-recent", workflow.Succeeded, "5 minutes"},
	} {
		seedDAG(tc.id, "tp-prune")
		if _, err := pool.Exec(ctx, `UPDATE workflow SET status=$2,completed_at=clock_timestamp()-$3::interval WHERE id=$1`, tc.id, tc.status, tc.age); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.PruneCompletedWorkflows(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	var wfCount, taskCount, depCount int
	if err := pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM workflow),(SELECT count(*) FROM task),(SELECT count(*) FROM task_dependency)`).Scan(&wfCount, &taskCount, &depCount); err != nil {
		t.Fatal(err)
	}
	if wfCount != 2 || taskCount != 4 || depCount != 2 {
		t.Fatalf("after prune: wf=%d task=%d dep=%d, want 2/4/2", wfCount, taskCount, depCount)
	}
	if _, _, err := s.GetWorkflow(ctx, "wf-ok"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("pruned workflow lookup err = %v, want pgx.ErrNoRows", err)
	}
}
