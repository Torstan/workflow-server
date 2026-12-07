package store

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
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

func TestExpireWorkflowsSingleSQLBatchAndReceipts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	mustClaim := func(owner, taskType, execID string) {
		t.Helper()
		if err := s.PromoteDependencies(ctx); err != nil {
			t.Fatal(err)
		}
		if assigned, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{
			InstanceId: owner, TaskType: taskType, TaskVersion: 1,
		}, execID); err != nil || assigned == nil {
			t.Fatalf("ClaimTask(%s, %s): %v, %v", owner, taskType, assigned, err)
		}
	}

	// 1. Seed 105 expired workflows with ordered deadlines + 1 live workflow.
	const totalExpired = 105
	for i := range totalExpired {
		wid := fmt.Sprintf("wf-exp-%03d", i)
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "expire", Version: 1, MaxConcurrency: 1,
			Input:    model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
			Fallback: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Fallback", Data: []byte(wid)},
		}, time.Minute, []NewTask{{
			ID: fmt.Sprintf("task-exp-%03d", i), Key: "s0", Type: "tp-exp", Version: 1,
			JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
		}}); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx,
			`UPDATE workflow SET deadline_at=clock_timestamp()-($2::int*interval '1 second') WHERE id=$1`,
			wid, totalExpired-i+5,
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-exp-live", Type: "expire", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Hour, []NewTask{{
		ID: "task-exp-live", Key: "s0", Type: "tp-exp", Version: 1,
		JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
	}}); err != nil {
		t.Fatal(err)
	}

	// First call expires only the 100 earliest-overdue workflows.
	if err := s.ExpireWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	var failedCount, runningCount, deferredRunning int
	if err := pool.QueryRow(ctx, `SELECT
		count(*) FILTER (WHERE status='FAILED'),
		count(*) FILTER (WHERE status='RUNNING'),
		count(*) FILTER (WHERE status='RUNNING' AND id >= 'wf-exp-100')
		FROM workflow WHERE id LIKE 'wf-exp-%' AND id<>'wf-exp-live'`,
	).Scan(&failedCount, &runningCount, &deferredRunning); err != nil {
		t.Fatal(err)
	}
	if failedCount != 100 || runningCount != 5 || deferredRunning != 5 {
		t.Fatalf("after first ExpireWorkflows: failed=%d running=%d deferredRunning=%d, want 100/5/5", failedCount, runningCount, deferredRunning)
	}

	// Second call drains the remaining 5 expired workflows and leaves wf-exp-live untouched.
	if err := s.ExpireWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	var badCompleted, badTask, liveRunning int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM workflow WHERE id LIKE 'wf-exp-%' AND id<>'wf-exp-live'
		 AND (status<>'FAILED' OR running_tasks<>0 OR completed_at IS NULL OR completed_at<deadline_at
		      OR result_type_url<>'type.googleapis.com/demo.Fallback' OR result_data<>convert_to(id,'UTF8'))),
		(SELECT count(*) FROM task WHERE workflow_id LIKE 'wf-exp-%' AND workflow_id<>'wf-exp-live'
		 AND (status<>'CANCELLED' OR error_message<>'workflow deadline exceeded' OR completed_at IS NULL)),
		(SELECT count(*) FROM workflow WHERE id='wf-exp-live' AND status='RUNNING')`,
	).Scan(&badCompleted, &badTask, &liveRunning); err != nil {
		t.Fatal(err)
	}
	if badCompleted != 0 || badTask != 0 || liveRunning != 1 {
		t.Fatalf("post-drain check: badCompleted=%d badTask=%d liveRunning=%d, want 0/0/1", badCompleted, badTask, liveRunning)
	}

	// 2. Zero-open-task workflow (all steps SUCCEEDED, awaiting reconcile) still expires with fallback.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-exp-zero-open", Type: "expire", Version: 1, MaxConcurrency: 1,
		Input:    model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		Fallback: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Fallback", Data: []byte("fb-zero")},
	}, time.Minute, []NewTask{{
		ID: "task-exp-zero-open", Key: "s0", Type: "tp-zero-open", Version: 1,
		JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	mustClaim("w-zero", "tp-zero-open", "exec-zero")
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w-zero", ExecutionId: "exec-zero", WorkflowId: "wf-exp-zero-open", StepName: "s0",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE workflow SET deadline_at=clock_timestamp()-interval '1 second' WHERE id='wf-exp-zero-open'`); err != nil {
		t.Fatal(err)
	}
	if err := s.ExpireWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	var wfStatus, taskStatus string
	var fbData []byte
	if err := pool.QueryRow(ctx,
		`SELECT w.status,w.result_data,t.status FROM workflow w JOIN task t ON t.workflow_id=w.id WHERE w.id='wf-exp-zero-open'`,
	).Scan(&wfStatus, &fbData, &taskStatus); err != nil {
		t.Fatal(err)
	}
	if wfStatus != string(model.Failed) || string(fbData) != "fb-zero" || taskStatus != string(model.Succeeded) {
		t.Fatalf("zero-open expired = (%s, %q, %s), want (FAILED, fb-zero, SUCCEEDED)", wfStatus, fbData, taskStatus)
	}

	// 3. Accepted retryable failure receipt is preserved while active leases are revoked.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-exp-receipt", Type: "expire", Version: 1, MaxConcurrency: 2,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{
		{ID: "task-exp-r1", Key: "retry-step", Type: "tp-r1", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2},
		{ID: "task-exp-r2", Key: "active-step", Type: "tp-r2", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2},
	}); err != nil {
		t.Fatal(err)
	}
	mustClaim("w-rcpt", "tp-r1", "exec-r1")
	retryReq := &workerpb.CompleteRequest{
		InstanceId: "w-rcpt", ExecutionId: "exec-r1", WorkflowId: "wf-exp-receipt", StepName: "retry-step",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_FAILED, ErrorMessage: "retryable boom",
	}
	if err := s.FinishExecution(ctx, retryReq); err != nil {
		t.Fatal(err)
	}
	mustClaim("w-rcpt", "tp-r2", "exec-r2")
	if _, err := pool.Exec(ctx, `UPDATE workflow SET deadline_at=clock_timestamp()-interval '1 second' WHERE id='wf-exp-receipt'`); err != nil {
		t.Fatal(err)
	}
	if err := s.ExpireWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	var r1Status, r1Err, r2Status string
	var r1Owner, r1Exec, r1Receipt, r2Owner, r2Exec, r2Receipt *string
	var r2Lease *time.Time
	if err := pool.QueryRow(ctx,
		`SELECT status,error_message,lease_owner,execution_id,receipt_error_message FROM task WHERE id='task-exp-r1'`,
	).Scan(&r1Status, &r1Err, &r1Owner, &r1Exec, &r1Receipt); err != nil {
		t.Fatal(err)
	}
	if r1Status != string(model.Cancelled) || r1Err != "workflow deadline exceeded" ||
		r1Owner == nil || *r1Owner != "w-rcpt" || r1Exec == nil || *r1Exec != "exec-r1" ||
		r1Receipt == nil || *r1Receipt != "retryable boom" {
		t.Fatalf("r1 receipt mismatch: status=%s err=%q owner=%v exec=%v receipt=%v", r1Status, r1Err, r1Owner, r1Exec, r1Receipt)
	}
	if err := pool.QueryRow(ctx,
		`SELECT status,lease_owner,execution_id,receipt_error_message,lease_expires_at FROM task WHERE id='task-exp-r2'`,
	).Scan(&r2Status, &r2Owner, &r2Exec, &r2Receipt, &r2Lease); err != nil {
		t.Fatal(err)
	}
	if r2Status != string(model.Cancelled) || r2Owner != nil || r2Exec != nil || r2Receipt != nil || r2Lease != nil {
		t.Fatalf("r2 active lease not revoked: status=%s owner=%v exec=%v receipt=%v lease=%v", r2Status, r2Owner, r2Exec, r2Receipt, r2Lease)
	}
	if err := s.FinishExecution(ctx, retryReq); err != nil {
		t.Fatalf("replay accepted failure receipt after expiry: %v", err)
	}

	// 4. Race concurrent FinishExecution (succeeded & retryable failed) against ExpireWorkflows.
	for i := range 12 {
		wid := fmt.Sprintf("wf-exp-race-%d", i)
		owner := fmt.Sprintf("w-race-%d", i)
		execID := fmt.Sprintf("exec-race-%d", i)
		succeed := i%2 == 0
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "expire", Version: 1, MaxConcurrency: 1,
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Minute, []NewTask{{
			ID: fmt.Sprintf("task-exp-race-%d", i), Key: "s0", Type: "tp-race-" + wid, Version: 1,
			JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2,
		}}); err != nil {
			t.Fatal(err)
		}
		mustClaim(owner, "tp-race-"+wid, execID)
		req := &workerpb.CompleteRequest{
			InstanceId: owner, ExecutionId: execID, WorkflowId: wid, StepName: "s0",
			Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		}
		if !succeed {
			req.Status = workerpb.CompletionStatus_COMPLETION_STATUS_FAILED
			req.ErrorMessage = "transient"
		}
		if _, err := pool.Exec(ctx,
			`UPDATE workflow SET deadline_at=clock_timestamp()+interval '2 milliseconds' WHERE id=$1`, wid,
		); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var finishErr, expErr error
		wg.Add(2)
		go func() { defer wg.Done(); finishErr = s.FinishExecution(ctx, req) }()
		go func() {
			defer wg.Done()
			time.Sleep(2 * time.Millisecond)
			expErr = s.ExpireWorkflows(ctx)
		}()
		wg.Wait()
		if expErr != nil || (finishErr != nil && finishErr != ErrLeaseLost) {
			t.Fatalf("race %d errors: finish=%v expire=%v", i, finishErr, expErr)
		}
		if _, err := pool.Exec(ctx,
			`UPDATE workflow SET deadline_at=clock_timestamp()-interval '1 second' WHERE id=$1 AND status='RUNNING'`, wid,
		); err != nil {
			t.Fatal(err)
		}
		if err := s.ExpireWorkflows(ctx); err != nil {
			t.Fatal(err)
		}
		var wStatus, tStatus string
		var running int
		if err := pool.QueryRow(ctx,
			`SELECT w.status,w.running_tasks,t.status FROM workflow w JOIN task t ON t.workflow_id=w.id WHERE w.id=$1`, wid,
		).Scan(&wStatus, &running, &tStatus); err != nil {
			t.Fatal(err)
		}
		if wStatus != string(model.Failed) || running != 0 {
			t.Fatalf("race %d workflow = (%s, running=%d), want (FAILED, 0)", i, wStatus, running)
		}
		if finishErr == nil {
			if succeed && tStatus != string(model.Succeeded) {
				t.Fatalf("race %d succeeded step overwritten to %s", i, tStatus)
			}
			if !succeed {
				if err := s.FinishExecution(ctx, req); err != nil {
					t.Fatalf("race %d accepted failure receipt lost after expiry: %v", i, err)
				}
			}
		} else if tStatus != string(model.Cancelled) {
			t.Fatalf("race %d rejected finish left task in %s, want CANCELLED", i, tStatus)
		}
	}
}

func TestCancelWorkflowAndDetailSingleSQLContracts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	// Unknown workflow returns pgx.ErrNoRows for both CancelWorkflow and WorkflowDetail.
	if cancelled, err := s.CancelWorkflow(ctx, "wf-missing"); !errors.Is(err, pgx.ErrNoRows) || cancelled {
		t.Fatalf("CancelWorkflow(missing) = (%t, %v), want (false, pgx.ErrNoRows)", cancelled, err)
	}
	if _, _, err := s.WorkflowDetail(ctx, "wf-missing"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("WorkflowDetail(missing) err = %v, want pgx.ErrNoRows", err)
	}

	// Multi-step workflow with accepted failure receipt + active grant: cancel preserves receipt, revokes active lease.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-cancel-rcpt", Type: "cancel", Version: 1, MaxConcurrency: 2,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{
		{ID: "t-c1", Key: "retry-step", Type: "tp-c1", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2},
		{ID: "t-c2", Key: "active-step", Type: "tp-c2", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-c", TaskType: "tp-c1", TaskVersion: 1}, "exec-c1"); err != nil {
		t.Fatal(err)
	}
	retryReq := &workerpb.CompleteRequest{
		InstanceId: "w-c", ExecutionId: "exec-c1", WorkflowId: "wf-cancel-rcpt", StepName: "retry-step",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_FAILED, ErrorMessage: "retryable err",
	}
	if err := s.FinishExecution(ctx, retryReq); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-c", TaskType: "tp-c2", TaskVersion: 1}, "exec-c2"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CancelWorkflow(ctx, "wf-cancel-rcpt"); err != nil || !cancelled {
		t.Fatalf("first CancelWorkflow = (%t, %v), want (true, nil)", cancelled, err)
	}
	// Second cancel on already-cancelled workflow returns (false, nil).
	if cancelled, err := s.CancelWorkflow(ctx, "wf-cancel-rcpt"); err != nil || cancelled {
		t.Fatalf("second CancelWorkflow = (%t, %v), want (false, nil)", cancelled, err)
	}
	// Accepted failure receipt remains replayable after cancel.
	if err := s.FinishExecution(ctx, retryReq); err != nil {
		t.Fatalf("replay accepted failure receipt after cancel: %v", err)
	}
	var c2Owner, c2Exec *string
	if err := pool.QueryRow(ctx, `SELECT lease_owner,execution_id FROM task WHERE id='t-c2'`).Scan(&c2Owner, &c2Exec); err != nil {
		t.Fatal(err)
	}
	if c2Owner != nil || c2Exec != nil {
		t.Fatalf("active lease not cleared on cancel: owner=%v exec=%v", c2Owner, c2Exec)
	}

	// Zero-open-task workflow (all steps SUCCEEDED, awaiting reconcile) can still be cancelled.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-cancel-zero-open", Type: "cancel", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{{
		ID: "t-cz0", Key: "s0", Type: "tp-cz0", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-cz", TaskType: "tp-cz0", TaskVersion: 1}, "exec-cz0"); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w-cz", ExecutionId: "exec-cz0", WorkflowId: "wf-cancel-zero-open", StepName: "s0",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
	}); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.CancelWorkflow(ctx, "wf-cancel-zero-open"); err != nil || !cancelled {
		t.Fatalf("CancelWorkflow(zero-open) = (%t, %v), want (true, nil)", cancelled, err)
	}
	w, steps, err := s.WorkflowDetail(ctx, "wf-cancel-zero-open")
	if err != nil || w.Status != model.Cancelled || len(steps) != 1 || steps[0].Status != model.Succeeded {
		t.Fatalf("WorkflowDetail(zero-open) = (%+v, %+v, %v), want CANCELLED with 1 SUCCEEDED step", w, steps, err)
	}

	// Multi-step succeeded workflow detail preserves Result.Data and created_at order.
	outBytes := []byte("detail-payload-bytes")
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-detail-multi", Type: "detail", Version: 2, MaxConcurrency: 2,
		Input:         model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		ResultTaskKey: "s2",
	}, time.Minute, []NewTask{
		{ID: "t-d1", Key: "s1", Type: "tp-d1", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
		{ID: "t-d2", Key: "s2", Type: "tp-d2", Version: 1, DependsOn: []string{"s1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE task SET created_at=created_at+interval '1 second' WHERE id='t-d2'`); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-d", TaskType: "tp-d1", TaskVersion: 1}, "exec-d1"); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w-d", ExecutionId: "exec-d1", WorkflowId: "wf-detail-multi", StepName: "s1",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-d", TaskType: "tp-d2", TaskVersion: 1}, "exec-d2"); err != nil {
		t.Fatal(err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w-d", ExecutionId: "exec-d2", WorkflowId: "wf-detail-multi", StepName: "s2",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: outBytes},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.ReconcileWorkflows(ctx); err != nil {
		t.Fatal(err)
	}
	w, steps, err = s.WorkflowDetail(ctx, "wf-detail-multi")
	if err != nil {
		t.Fatal(err)
	}
	if w.Status != model.Succeeded || w.Version != 2 || w.Result.TypeURL != "type.googleapis.com/demo.Out" || !bytes.Equal(w.Result.Data, outBytes) {
		t.Fatalf("WorkflowDetail workflow = %+v, want SUCCEEDED v2 with %q", w, outBytes)
	}
	if len(steps) != 2 || steps[0].Name != "s1" || steps[1].Name != "s2" {
		t.Fatalf("WorkflowDetail steps = %+v, want [s1, s2]", steps)
	}
}

func TestHeartbeatFastPathReturningAndConcurrentConfirm(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
	s := &Postgres{DB: pool}

	// 1. Healthy idle + active fast path: confirms WAITING, keeps RUNNING valid, cancels unknown ID.
	if cancelled, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "w-fast"}, time.Now()); err != nil || len(cancelled) != 0 {
		t.Fatalf("idle heartbeat = (%v, %v), want empty/nil", cancelled, err)
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-hb-fast", Type: "hb", Version: 1, MaxConcurrency: 2,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{
		{ID: "t-hb1", Key: "s1", Type: "tp-hb1", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2},
		{ID: "t-hb2", Key: "s2", Type: "tp-hb2", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-fast", TaskType: "tp-hb1", TaskVersion: 1}, "exec-hb1"); err != nil {
		t.Fatal(err)
	}
	if cancelled, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{
		InstanceId: "w-fast", ActiveExecutionIds: []string{"exec-hb1", "exec-stale"},
	}, time.Now()); err != nil || len(cancelled) != 1 || cancelled[0] != "exec-stale" {
		t.Fatalf("first active heartbeat = (%v, %v), want [exec-stale]", cancelled, err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-fast", TaskType: "tp-hb2", TaskVersion: 1}, "exec-hb2"); err != nil {
		t.Fatal(err)
	}
	// Mix of RUNNING (exec-hb1) + WAITING (exec-hb2) + stale ID.
	if cancelled, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{
		InstanceId: "w-fast", ActiveExecutionIds: []string{"exec-hb1", "exec-hb2", "exec-stale"},
	}, time.Now()); err != nil || len(cancelled) != 1 || cancelled[0] != "exec-stale" {
		t.Fatalf("mixed active heartbeat = (%v, %v), want [exec-stale]", cancelled, err)
	}
	// Steady-state RUNNING-only heartbeat keeps both valid with attempt=1.
	if cancelled, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{
		InstanceId: "w-fast", ActiveExecutionIds: []string{"exec-hb1", "exec-hb2"},
	}, time.Now()); err != nil || len(cancelled) != 0 {
		t.Fatalf("steady RUNNING heartbeat = (%v, %v), want empty/nil", cancelled, err)
	}
	var runningOK int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM task WHERE workflow_id='wf-hb-fast' AND status='RUNNING' AND attempt=1 AND lease_expires_at IS NULL`,
	).Scan(&runningOK); err != nil || runningOK != 2 {
		t.Fatalf("confirmed tasks = %d (err=%v), want 2", runningOK, err)
	}

	// 2. Returning worker (>20s offline) reclaims old RUNNING tasks while confirming a newly pulled WAITING task.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-hb-ret-new", Type: "hb", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{{
		ID: "t-hb-new", Key: "s0", Type: "tp-hb-new", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx,
		`UPDATE worker_session SET last_heartbeat_at=clock_timestamp()-interval '25 seconds' WHERE instance_id='w-fast'`,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: "w-fast", TaskType: "tp-hb-new", TaskVersion: 1}, "exec-hb-new"); err != nil {
		t.Fatal(err)
	}
	cancelled, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{
		InstanceId: "w-fast", ActiveExecutionIds: []string{"exec-hb1", "exec-hb2", "exec-hb-new"},
	}, time.Now())
	if err != nil || len(cancelled) != 2 {
		t.Fatalf("returning heartbeat = (%v, %v), want 2 old RUNNING cancelled", cancelled, err)
	}
	var oldReady, newRunning int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM task WHERE workflow_id='wf-hb-fast' AND status='READY'),
		(SELECT count(*) FROM task WHERE id='t-hb-new' AND status='RUNNING' AND attempt=1)`,
	).Scan(&oldReady, &newRunning); err != nil || oldReady != 2 || newRunning != 1 {
		t.Fatalf("post-returning state: oldReady=%d newRunning=%d err=%v, want 2/1", oldReady, newRunning, err)
	}

	// 3. Race Heartbeat confirming WAITING against FinishExecution and CancelWorkflow (EPQ safety).
	for i := range 12 {
		wid := fmt.Sprintf("wf-hb-race-%d", i)
		tid := fmt.Sprintf("t-hb-race-%d", i)
		owner := fmt.Sprintf("w-hb-race-%d", i)
		execID := fmt.Sprintf("exec-hb-race-%d", i)
		if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: owner}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "hb", Version: 1, MaxConcurrency: 1,
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Minute, []NewTask{{
			ID: tid, Key: "s0", Type: "tp-hb-race-" + wid, Version: 1,
			JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2,
		}}); err != nil {
			t.Fatal(err)
		}
		if err := s.PromoteDependencies(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: owner, TaskType: "tp-hb-race-" + wid, TaskVersion: 1}, execID); err != nil {
			t.Fatal(err)
		}

		mode := i % 3 // 0: Finish SUCCEEDED, 1: Finish retryable FAILED, 2: CancelWorkflow
		var wg sync.WaitGroup
		var hbCancel []string
		var hbErr, otherErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			hbCancel, hbErr = s.Heartbeat(ctx, &workerpb.HeartbeatRequest{
				InstanceId: owner, ActiveExecutionIds: []string{execID},
			}, time.Now())
		}()
		go func() {
			defer wg.Done()
			switch mode {
			case 0:
				otherErr = s.FinishExecution(ctx, &workerpb.CompleteRequest{
					InstanceId: owner, ExecutionId: execID, WorkflowId: wid, StepName: "s0",
					Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
				})
			case 1:
				otherErr = s.FinishExecution(ctx, &workerpb.CompleteRequest{
					InstanceId: owner, ExecutionId: execID, WorkflowId: wid, StepName: "s0",
					Status: workerpb.CompletionStatus_COMPLETION_STATUS_FAILED, ErrorMessage: "boom",
				})
			case 2:
				_, otherErr = s.CancelWorkflow(ctx, wid)
			}
		}()
		wg.Wait()
		if hbErr != nil || otherErr != nil {
			t.Fatalf("race %d (mode %d) errs: hb=%v other=%v", i, mode, hbErr, otherErr)
		}
		var wStatus, tStatus string
		var running int
		if err := pool.QueryRow(ctx,
			`SELECT w.status,w.running_tasks,t.status FROM workflow w JOIN task t ON t.workflow_id=w.id WHERE w.id=$1`, wid,
		).Scan(&wStatus, &running, &tStatus); err != nil {
			t.Fatal(err)
		}
		wantStatus := []model.Status{model.Succeeded, model.Ready, model.Cancelled}[mode]
		if tStatus != string(wantStatus) || running != 0 {
			t.Fatalf("race %d (mode %d): wf=%s running=%d task=%s (hbCancel=%v), want task=%s running=0",
				i, mode, wStatus, running, tStatus, hbCancel, wantStatus)
		}
	}
}

func TestPruneCompletedWorkflows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool := newStoreTestPool(t)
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

	// Seed 105 expired terminal workflows (SUCCEEDED / FAILED / CANCELLED) + 1 locked expired + 1 recent + 1 RUNNING.
	const totalExpired = 105
	terminalStatuses := []model.Status{model.Succeeded, model.Failed, model.Cancelled}
	for i := range totalExpired {
		wid := fmt.Sprintf("wf-prn-%03d", i)
		seedDAG(wid)
		st := terminalStatuses[i%len(terminalStatuses)]
		ageSec := 3600 + (totalExpired - i)
		if _, err := pool.Exec(ctx,
			`UPDATE workflow SET status=$2,completed_at=clock_timestamp()-($3::int*interval '1 second') WHERE id=$1`,
			wid, st, ageSec,
		); err != nil {
			t.Fatal(err)
		}
	}
	seedDAG("wf-prn-locked")
	if _, err := pool.Exec(ctx,
		`UPDATE workflow SET status='SUCCEEDED',completed_at=clock_timestamp()-interval '2 hours' WHERE id='wf-prn-locked'`,
	); err != nil {
		t.Fatal(err)
	}
	seedDAG("wf-prn-recent")
	if _, err := pool.Exec(ctx,
		`UPDATE workflow SET status='SUCCEEDED',completed_at=clock_timestamp()-interval '5 minutes' WHERE id='wf-prn-recent'`,
	); err != nil {
		t.Fatal(err)
	}
	seedDAG("wf-prn-running")

	// Hold a FOR UPDATE lock on wf-prn-locked so the first batch skips it.
	lockTx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lockTx.Rollback(ctx)
	if _, err := lockTx.Exec(ctx, `SELECT id FROM workflow WHERE id='wf-prn-locked' FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	// First prune removes 100 earliest unlocked expired workflows and cascades tasks/dependencies.
	if err := s.PruneCompletedWorkflows(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	var remExpired, lockedExists, deferredRem int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM workflow WHERE id LIKE 'wf-prn-0%' OR id LIKE 'wf-prn-1%'),
		(SELECT count(*) FROM workflow WHERE id='wf-prn-locked'),
		(SELECT count(*) FROM workflow WHERE id >= 'wf-prn-100' AND id <= 'wf-prn-104')`,
	).Scan(&remExpired, &lockedExists, &deferredRem); err != nil {
		t.Fatal(err)
	}
	if remExpired != 5 || lockedExists != 1 || deferredRem != 5 {
		t.Fatalf("after first prune: remExpired=%d lockedExists=%d deferredRem=%d, want 5/1/5", remExpired, lockedExists, deferredRem)
	}

	// Release lock and drain the remaining 6 expired workflows (5 deferred + 1 unlocked).
	if err := lockTx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.PruneCompletedWorkflows(ctx, time.Hour); err != nil {
		t.Fatal(err)
	}
	var wfCount, taskCount, depCount int
	if err := pool.QueryRow(ctx, `SELECT
		(SELECT count(*) FROM workflow WHERE id LIKE 'wf-prn-%'),
		(SELECT count(*) FROM task WHERE workflow_id LIKE 'wf-prn-%'),
		(SELECT count(*) FROM task_dependency WHERE task_id LIKE 'wf-prn-%')`,
	).Scan(&wfCount, &taskCount, &depCount); err != nil {
		t.Fatal(err)
	}
	// Only wf-prn-recent and wf-prn-running remain (2 workflows, 4 tasks, 2 dependencies).
	if wfCount != 2 || taskCount != 4 || depCount != 2 {
		t.Fatalf("after second prune: wf=%d task=%d dep=%d, want 2/4/2", wfCount, taskCount, depCount)
	}
	for _, kept := range []string{"wf-prn-recent", "wf-prn-running"} {
		if _, err := s.GetWorkflow(ctx, kept); err != nil {
			t.Fatalf("expected %s to remain after prune: %v", kept, err)
		}
	}
	if _, err := s.GetWorkflow(ctx, "wf-prn-000"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("pruned workflow lookup err = %v, want pgx.ErrNoRows", err)
	}
}
