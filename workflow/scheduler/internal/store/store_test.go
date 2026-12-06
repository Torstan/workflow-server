package store

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/anypb"
	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/internal/model"
)

func TestSettleAttempt(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		attempt, maxAttempts         int
		pending, reported, succeeded bool
		wantUsed                     int
		wantStatus                   model.Status
	}{
		{"first_report_succeeds", 0, 3, true, true, true, 1, model.Succeeded},
		{"running_succeeds_no_extra_attempt", 1, 3, false, true, true, 1, model.Succeeded},
		{"first_report_fails_retries", 0, 3, true, true, false, 1, model.Ready},
		{"first_report_fails_exhausted", 0, 1, true, true, false, 1, model.Failed},
		{"pending_timeout_consumes_zero_attempts", 0, 1, true, false, false, 0, model.Ready},
		{"running_timeout_retries", 1, 2, false, false, false, 1, model.Ready},
		{"running_timeout_exhausted", 2, 2, false, false, false, 2, model.Failed},
	} {
		used, status := settleAttempt(tc.attempt, tc.maxAttempts, tc.pending, tc.reported, tc.succeeded)
		if used != tc.wantUsed || status != tc.wantStatus {
			t.Errorf("%s: got (%d, %s), want (%d, %s)", tc.name, used, status, tc.wantUsed, tc.wantStatus)
		}
	}
}

func TestCreateWorkflowPreservesValidationPrecedenceAndRollback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	// Valid multi-step DAG persists atomically.
	tasks := make([]NewTask, 5)
	for i := range tasks {
		var deps []string
		if i > 0 {
			deps = []string{tasks[i-1].Key}
		}
		tasks[i] = NewTask{
			ID: "task-" + string(rune('a'+i)), Key: "step-" + string(rune('a'+i)),
			Type: "tp", Version: 1, DependsOn: deps, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
		}
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-batch-ok", Type: "batch", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, 5*time.Second, tasks); err != nil {
		t.Fatal(err)
	}

	// Invalid cases preserve D017 error precedence and roll back workflow rows.
	for _, tc := range []struct {
		name         string
		tasks        []NewTask
		notErrSubstr string
	}{
		{
			name:  "empty_task_key",
			tasks: []NewTask{{ID: "t-empty", Key: "", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1}},
		},
		{
			name: "duplicate_task_key",
			tasks: []NewTask{
				{ID: "t1", Key: "dup", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
				{ID: "t2", Key: "dup", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			},
		},
		{
			name:         "self_dependency_precedes_cycle",
			tasks:        []NewTask{{ID: "t1", Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"k1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1}},
			notErrSubstr: "dependency cycle",
		},
		{
			name: "duplicate_dependency_precedes_cycle",
			tasks: []NewTask{
				{ID: "t1", Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"k2", "k2"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
				{ID: "t2", Key: "k2", Type: "tp", Version: 1, DependsOn: []string{"k1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			},
			notErrSubstr: "dependency cycle",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wid := "wf-invalid-" + tc.name
			err := s.CreateWorkflow(ctx, model.Workflow{
				ID: wid, Type: "batch", Version: 1, MaxConcurrency: 1,
				Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
			}, 5*time.Second, tc.tasks)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.notErrSubstr != "" && strings.Contains(err.Error(), tc.notErrSubstr) {
				t.Fatalf("error %q should have preceded %q", err.Error(), tc.notErrSubstr)
			}
			var count int
			if qerr := pool.QueryRow(ctx, "SELECT count(*) FROM workflow WHERE id=$1", wid).Scan(&count); qerr != nil || count != 0 {
				t.Fatalf("rolled back workflow %s persisted (%d rows, err=%v)", wid, count, qerr)
			}
		})
	}
}

func TestPruneExpiredWorkerSessionsAndConcurrentReturningWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	if err := s.PruneExpiredWorkerSessions(ctx, 0); err == nil {
		t.Fatal("expected error for non-positive retention duration")
	}

	// Seed stale-idle (-25h), recent-idle (-1h), and stale-busy (-25h with a RUNNING task).
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "stale-idle"}, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "recent-idle"}, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	seedRunningTask := func(wid, tid, owner, execID string, maxAttempts int) {
		t.Helper()
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "prune", Version: 1, MaxConcurrency: 1,
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Minute, []NewTask{{
			ID: tid, Key: "s0", Type: "tp-" + wid, Version: 1,
			JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: maxAttempts,
		}}); err != nil {
			t.Fatal(err)
		}
		if err := s.PromoteDependencies(ctx); err != nil {
			t.Fatal(err)
		}
		if assigned, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: owner, TaskType: "tp-" + wid, TaskVersion: 1}, execID); err != nil || assigned == nil {
			t.Fatalf("ClaimTask: %v, %v", assigned, err)
		}
		if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: owner, ActiveExecutionIds: []string{execID}}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE worker_session SET last_heartbeat_at=clock_timestamp()-interval '25 hours' WHERE instance_id=$1`, owner); err != nil {
			t.Fatal(err)
		}
	}

	seedRunningTask("wf-busy", "task-busy", "stale-busy", "exec-busy", 1)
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

	// Race empty ClaimTask, Prune, Reclaim, and Heartbeat on a 25h-old worker owning a RUNNING task.
	for i := range 15 {
		wid := fmt.Sprintf("wf-prune-race-%d", i)
		tid := fmt.Sprintf("task-prune-race-%d", i)
		owner := fmt.Sprintf("prune-owner-%d", i)
		execID := fmt.Sprintf("exec-prune-race-%d", i)
		seedRunningTask(wid, tid, owner, execID, 2)

		var wg sync.WaitGroup
		var errs [4]error
		var cancelled []string
		wg.Add(4)
		go func() {
			defer wg.Done()
			_, errs[0] = s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: owner, TaskType: "unmatched", TaskVersion: 1}, "unused-exec")
		}()
		go func() { defer wg.Done(); errs[1] = s.PruneExpiredWorkerSessions(ctx, 24*time.Hour) }()
		go func() { defer wg.Done(); errs[2] = s.ReclaimExpiredTasks(ctx) }()
		go func() {
			defer wg.Done()
			cancelled, errs[3] = s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: owner, ActiveExecutionIds: []string{execID}}, time.Now())
		}()
		wg.Wait()
		for idx, err := range errs {
			if err != nil {
				t.Fatalf("iter %d goroutine %d failed: %v", i, idx, err)
			}
		}
		if len(cancelled) != 1 || cancelled[0] != execID {
			t.Fatalf("iter %d returning Heartbeat cancelled = %v, want [%s]", i, cancelled, execID)
		}
		var status string
		var runningTasks int
		if err := pool.QueryRow(ctx, `SELECT t.status,w.running_tasks FROM task t JOIN workflow w ON w.id=t.workflow_id WHERE t.id=$1`, tid).Scan(&status, &runningTasks); err != nil {
			t.Fatal(err)
		}
		if status != string(model.Ready) || runningTasks != 0 {
			t.Fatalf("iter %d task status=%s running_tasks=%d, want READY/0", i, status, runningTasks)
		}
		if _, online, err := s.GetWorkerStatus(ctx, owner); err != nil || !online {
			t.Fatalf("iter %d returning worker online=%t err=%v, want true", i, online, err)
		}
	}
}

func TestReconcileWorkflowsCompletesDirectlyToSucceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	const (
		wid     = "wf-reconcile-direct"
		tid     = "task-reconcile-direct"
		owner   = "reconcile-worker"
		execID  = "exec-reconcile-direct"
		outType = "type.googleapis.com/demo.Out"
	)
	outBytes := []byte("direct-result")
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: wid, Type: "reconcile", Version: 1, MaxConcurrency: 1,
		Input:         model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		ResultTaskKey: "s0",
	}, time.Minute, []NewTask{{
		ID: tid, Key: "s0", Type: "tp-reconcile", Version: 1,
		JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if assigned, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{
		InstanceId: owner, TaskType: "tp-reconcile", TaskVersion: 1,
	}, execID); err != nil || assigned == nil {
		t.Fatalf("ClaimTask: %v, %v", assigned, err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId:  owner,
		ExecutionId: execID,
		WorkflowId:  wid,
		StepName:    "s0",
		Status:      workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		Output:      &anypb.Any{TypeUrl: outType, Value: outBytes},
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.ReconcileWorkflows(ctx); err != nil {
		t.Fatal(err)
	}

	var status string
	var gotType *string
	var gotData []byte
	var completedAt *time.Time
	if err := pool.QueryRow(ctx,
		`SELECT status,result_type_url,result_data,completed_at FROM workflow WHERE id=$1`, wid,
	).Scan(&status, &gotType, &gotData, &completedAt); err != nil {
		t.Fatal(err)
	}
	if status != string(model.Succeeded) || completedAt == nil {
		t.Fatalf("after single ReconcileWorkflows: status=%s completed_at=%v, want SUCCEEDED with non-nil completed_at", status, completedAt)
	}
	if gotType == nil || *gotType != outType || !bytes.Equal(gotData, outBytes) {
		t.Fatalf("result = (%v, %q), want (%q, %q)", gotType, gotData, outType, outBytes)
	}
}
