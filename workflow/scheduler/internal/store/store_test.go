package store

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/anypb"

	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow/internal/model"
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
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "prune", Version: 1, MaxConcurrency: 1,
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Hour, []NewTask{
			{ID: wid + "-t1", Key: "s1", Type: taskType, Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			{ID: wid + "-t2", Key: "s2", Type: taskType, Version: 1, DependsOn: []string{"s1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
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
		status model.Status
		age    string
	}{
		{"wf-ok", model.Succeeded, "2 hours"},
		{"wf-fail", model.Failed, "2 hours"},
		{"wf-cancel", model.Cancelled, "2 hours"},
		{"wf-recent", model.Succeeded, "5 minutes"},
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
	if _, err := s.GetWorkflow(ctx, "wf-ok"); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("pruned workflow lookup err = %v, want pgx.ErrNoRows", err)
	}
}

func TestClaimQuotaSkipConcurrentAndSingleStatementFinishSucceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool := pgtest.NewPool(t, "workflow_store", "../../../../schema.sql")
	s := &Postgres{DB: pool}

	// 1. High-priority workflow with max_concurrency=1 and two READY steps + low-priority workflow:
	// second pull must skip the quota-full high-priority workflow and claim the low-priority one.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-hi", Type: "q", Version: 1, Priority: 10, MaxConcurrency: 1, ResultTaskKey: "s1",
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Hour, []NewTask{
		{ID: "hi-1", Key: "s1", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, Priority: 5, MaxAttempts: 1},
		{ID: "hi-2", Key: "s2", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, Priority: 1, MaxAttempts: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-lo", Type: "q", Version: 1, Priority: 1, MaxConcurrency: 1, ResultTaskKey: "only",
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Hour, []NewTask{
		{ID: "lo-1", Key: "only", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
	}); err != nil {
		t.Fatal(err)
	}

	first, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "w1", TaskType: "tp", TaskVersion: 1}, "exec-1")
	if err != nil || first == nil || first.WorkflowId != "wf-hi" || first.StepName != "s1" {
		t.Fatalf("first claim = (%+v, %v), want wf-hi/s1", first, err)
	}
	second, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "w1", TaskType: "tp", TaskVersion: 1}, "exec-2")
	if err != nil || second == nil || second.WorkflowId != "wf-lo" || second.StepName != "only" {
		t.Fatalf("second claim = (%+v, %v), want wf-lo/only", second, err)
	}

	// 2. Single-statement FinishExecution (SUCCEEDED): result_task_key == completed step ("only"),
	// idempotent retry, conflicting retry, and wrong workflow/step ErrLeaseLost.
	outLo := &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("lo-result")}
	reqLo := &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-lo", StepName: "only", ExecutionId: "exec-2",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, Output: outLo,
	}
	if err := s.FinishExecution(ctx, reqLo); err != nil {
		t.Fatalf("FinishExecution(wf-lo/only): %v", err)
	}
	wfLo, err := s.GetWorkflow(ctx, "wf-lo")
	if err != nil || wfLo.Status != model.Succeeded || wfLo.Result.TypeURL != outLo.TypeUrl || string(wfLo.Result.Data) != "lo-result" {
		t.Fatalf("wf-lo after finish = (%+v, %v), want SUCCEEDED with lo-result", wfLo, err)
	}
	if err := s.FinishExecution(ctx, reqLo); err != nil {
		t.Fatalf("idempotent SUCCEEDED retry: %v", err)
	}
	conflictReq := &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-lo", StepName: "only", ExecutionId: "exec-2",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("other")},
	}
	if err := s.FinishExecution(ctx, conflictReq); !errors.Is(err, ErrResultConflict) {
		t.Fatalf("conflicting SUCCEEDED retry = %v, want ErrResultConflict", err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "missing-wf", StepName: "only", ExecutionId: "exec-2",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, Output: outLo,
	}); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("missing workflow finish = %v, want ErrLeaseLost", err)
	}

	// 3. Single-statement FinishExecution (SUCCEEDED): result_task_key ("s1") != final completed step ("s2").
	outHi := &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("hi-s1-result")}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-hi", StepName: "s1", ExecutionId: "exec-1",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, Output: outHi,
	}); err != nil {
		t.Fatalf("FinishExecution(wf-hi/s1): %v", err)
	}
	third, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "w1", TaskType: "tp", TaskVersion: 1}, "exec-3")
	if err != nil || third == nil || third.WorkflowId != "wf-hi" || third.StepName != "s2" {
		t.Fatalf("third claim = (%+v, %v), want wf-hi/s2", third, err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-hi", StepName: "s2", ExecutionId: "exec-3",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("ignored-s2")},
	}); err != nil {
		t.Fatalf("FinishExecution(wf-hi/s2): %v", err)
	}
	wfHi, err := s.GetWorkflow(ctx, "wf-hi")
	if err != nil || wfHi.Status != model.Succeeded || wfHi.Result.TypeURL != outHi.TypeUrl || string(wfHi.Result.Data) != "hi-s1-result" {
		t.Fatalf("wf-hi after finish = (%+v, %v), want SUCCEEDED with hi-s1-result", wfHi, err)
	}

	// 4. Concurrent PullTaskImpl burst over a shared multi-step workflow claims every task without false empty returns.
	const n = 12
	tasks := make([]NewTask, n)
	for i := range n {
		tasks[i] = NewTask{
			ID: "c-" + string(rune('a'+i)), Key: "k-" + string(rune('a'+i)),
			Type: "race", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
		}
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-race", Type: "race", Version: 1, MaxConcurrency: n,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Hour, tasks); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	claimed := make(chan string, n)
	errs := make(chan error, n)
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			got, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{
				InstanceId: "w-race", TaskType: "race", TaskVersion: 1,
			}, "exec-race-"+string(rune('a'+idx)))
			if err != nil {
				errs <- err
				return
			}
			if got != nil {
				claimed <- got.StepName
			}
		}(i)
	}
	wg.Wait()
	close(claimed)
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	seen := make(map[string]bool, n)
	for step := range claimed {
		if seen[step] {
			t.Fatalf("duplicate claim for step %s", step)
		}
		seen[step] = true
	}
	// Each goroutine ran concurrently on a single workflow row with SKIP LOCKED, so some
	// may legitimately skip while another holds w's lock; drain remaining sequentially to verify conservation.
	for i := len(seen); i < n; i++ {
		got, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{
			InstanceId: "w-race", TaskType: "race", TaskVersion: 1,
		}, "exec-drain-"+string(rune('a'+i)))
		if err != nil || got == nil {
			t.Fatalf("drain claim %d = (%+v, %v), want non-nil", i, got, err)
		}
		if seen[got.StepName] {
			t.Fatalf("duplicate drain claim for step %s", got.StepName)
		}
		seen[got.StepName] = true
	}
	if len(seen) != n {
		t.Fatalf("claimed %d unique steps, want %d", len(seen), n)
	}

	// 5. Concurrent sibling completions on a converging diamond must always promote the join step
	// (verifies finishSucceeded takes a fresh Read Committed snapshot after acquiring workflow FOR UPDATE).
	for round := range 20 {
		wid := fmt.Sprintf("wf-diamond-%d", round)
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "diamond", Version: 1, MaxConcurrency: 2, ResultTaskKey: "join",
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Hour, []NewTask{
			{ID: wid + "-l", Key: "left", Type: "d-branch", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			{ID: wid + "-r", Key: "right", Type: "d-branch", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			{ID: wid + "-j", Key: "join", Type: "d-join", Version: 1, DependsOn: []string{"left", "right"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
		}); err != nil {
			t.Fatal(err)
		}
		a1, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "wd", TaskType: "d-branch", TaskVersion: 1}, wid+"-e1")
		if err != nil || a1 == nil {
			t.Fatalf("round %d claim 1: (%+v, %v)", round, a1, err)
		}
		a2, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "wd", TaskType: "d-branch", TaskVersion: 1}, wid+"-e2")
		if err != nil || a2 == nil {
			t.Fatalf("round %d claim 2: (%+v, %v)", round, a2, err)
		}
		gate := make(chan struct{})
		var dwg sync.WaitGroup
		derrs := make(chan error, 2)
		for _, a := range []*workerpb.AssignedTask{a1, a2} {
			dwg.Add(1)
			go func(job *workerpb.AssignedTask) {
				defer dwg.Done()
				<-gate
				if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
					InstanceId: "wd", WorkflowId: job.WorkflowId, StepName: job.StepName, ExecutionId: job.ExecutionId,
					Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
					Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte(job.StepName)},
				}); err != nil {
					derrs <- err
				}
			}(a)
		}
		close(gate)
		dwg.Wait()
		close(derrs)
		for err := range derrs {
			t.Fatalf("round %d finish branch: %v", round, err)
		}
		joinTask, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "wd", TaskType: "d-join", TaskVersion: 1}, wid+"-ej")
		if err != nil || joinTask == nil || joinTask.WorkflowId != wid {
			t.Fatalf("round %d join step not promoted after concurrent branch completions: (%+v, %v)", round, joinTask, err)
		}
		if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
			InstanceId: "wd", WorkflowId: wid, StepName: "join", ExecutionId: wid + "-ej",
			Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
			Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("joined")},
		}); err != nil {
			t.Fatalf("round %d finish join: %v", round, err)
		}
	}

	// 6. Verify ResultTaskKey == "" (NULL) and ResultTaskKey pointing to a FAILED step (ALL_SETTLED),
	// and verify QueryExecModeSimpleProtocol falls back to an explicit transaction cleanly.
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-nores", Type: "nores", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Hour, []NewTask{
		{ID: "nores-1", Key: "only", Type: "tp-nores", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "w1", TaskType: "tp-nores", TaskVersion: 1}, "exec-nores"); err != nil || got == nil {
		t.Fatalf("claim nores: (%+v, %v)", got, err)
	}
	simplePool := pgtest.NewPoolInSchema(t, pgtest.SchemaOf(pool), func(cfg *pgxpool.Config) {
		cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	})
	simpleStore := &Postgres{DB: simplePool}
	if err := simpleStore.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-nores", StepName: "only", ExecutionId: "exec-nores",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("ignored")},
	}); err != nil {
		t.Fatalf("simple protocol FinishExecution: %v", err)
	}
	if wf, err := s.GetWorkflow(ctx, "wf-nores"); err != nil || wf.Status != model.Succeeded || wf.Result.TypeURL != "" || len(wf.Result.Data) != 0 {
		t.Fatalf("wf-nores = (%+v, %v), want SUCCEEDED with empty result", wf, err)
	}

	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-failedres", Type: "failedres", Version: 1, MaxConcurrency: 1, ResultTaskKey: "upstream",
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Hour, []NewTask{
		{ID: "fr-1", Key: "upstream", Type: "tp-fr1", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
		{ID: "fr-2", Key: "downstream", Type: "tp-fr2", Version: 1, DependsOn: []string{"upstream"}, JoinPolicy: model.JoinPolicyAllSettled, MaxAttempts: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "w1", TaskType: "tp-fr1", TaskVersion: 1}, "exec-fr1"); err != nil || got == nil {
		t.Fatalf("claim fr1: (%+v, %v)", got, err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-failedres", StepName: "upstream", ExecutionId: "exec-fr1",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_FAILED, ErrorMessage: "boom",
	}); err != nil {
		t.Fatalf("fail fr1: %v", err)
	}
	if got, err := s.PullTaskImpl(ctx, &workerpb.PullTaskRequest{InstanceId: "w1", TaskType: "tp-fr2", TaskVersion: 1}, "exec-fr2"); err != nil || got == nil {
		t.Fatalf("claim fr2: (%+v, %v)", got, err)
	}
	if err := s.FinishExecution(ctx, &workerpb.CompleteRequest{
		InstanceId: "w1", WorkflowId: "wf-failedres", StepName: "downstream", ExecutionId: "exec-fr2",
		Status: workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
		Output: &anypb.Any{TypeUrl: "type.googleapis.com/demo.Out", Value: []byte("settled")},
	}); err != nil {
		t.Fatalf("succeed fr2: %v", err)
	}
	if wf, err := s.GetWorkflow(ctx, "wf-failedres"); err != nil || wf.Status != model.Succeeded || wf.Result.TypeURL != "" || len(wf.Result.Data) != 0 {
		t.Fatalf("wf-failedres = (%+v, %v), want SUCCEEDED with empty result for failed ResultTaskKey", wf, err)
	}
}
