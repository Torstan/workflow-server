package contract_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"workflow-server/workflow"
)

func TestListWorkflowsOrderingFilterAndCursor(t *testing.T) {
	ctx := context.Background()
	d := newClient(t)

	ids := make([]string, 0, 5)
	for i := range 5 {
		wfType := "list.alpha"
		if i%2 == 1 {
			wfType = "list.beta"
		}
		id, err := d.Create(ctx, workflow.CreateRequest{
			Type: wfType, Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
			Tasks: []workflow.TaskDefinition{{Key: "s1", Type: "t1", Version: 1}},
		})
		if err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
		ids = append(ids, id)
	}
	if ok, err := d.Cancel(ctx, ids[1]); err != nil || !ok {
		t.Fatalf("cancel %s = (%v, %v)", ids[1], ok, err)
	}

	// Paginate all workflows with limit=2 and verify every ID appears once.
	seen := make(map[string]bool)
	var cursor string
	var prevTime time.Time
	var prevID string
	for {
		page, err := d.List(ctx, workflow.ListRequest{Limit: 2, Cursor: cursor})
		if err != nil {
			t.Fatalf("list cursor=%q: %v", cursor, err)
		}
		for _, item := range page.Items {
			if seen[item.ID] {
				t.Fatalf("duplicate workflow %s in pagination", item.ID)
			}
			if !prevTime.IsZero() && (item.CreatedAt.After(prevTime) || (item.CreatedAt.Equal(prevTime) && item.ID >= prevID)) {
				t.Fatalf("out-of-order item (%v, %s) after (%v, %s)", item.CreatedAt, item.ID, prevTime, prevID)
			}
			seen[item.ID] = true
			prevTime = item.CreatedAt
			prevID = item.ID
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(seen) != len(ids) {
		t.Fatalf("paginated %d workflows, want %d", len(seen), len(ids))
	}

	cancelledOnly, err := d.List(ctx, workflow.ListRequest{Status: workflow.Cancelled})
	if err != nil || len(cancelledOnly.Items) != 1 || cancelledOnly.Items[0].ID != ids[1] {
		t.Fatalf("cancelled filter = (%+v, %v), want [%s]", cancelledOnly.Items, err, ids[1])
	}
	betaRunning, err := d.List(ctx, workflow.ListRequest{Status: workflow.Running, Type: "list.beta"})
	if err != nil || len(betaRunning.Items) != 1 || betaRunning.Items[0].ID != ids[3] {
		t.Fatalf("beta running filter = (%+v, %v), want [%s]", betaRunning.Items, err, ids[3])
	}

	for _, bad := range []workflow.ListRequest{
		{Status: "UNKNOWN"},
		{Limit: -1},
		{Limit: 101},
		{Cursor: "not-base64!!!"},
	} {
		if _, err := d.List(ctx, bad); !errors.Is(err, workflow.ErrInvalidWorkflow) {
			t.Fatalf("List(%+v) err = %v, want ErrInvalidWorkflow", bad, err)
		}
	}
}

func TestRetryFailedStepResumesDAGAndPreservesSucceeded(t *testing.T) {
	ctx := context.Background()
	d, workers := newWorkers(t)

	wfID, err := d.Create(ctx, workflow.CreateRequest{
		Type: "retry.diamond", Version: 1, MaxConcurrency: 2, Timeout: time.Minute, ResultTaskKey: "join",
		Tasks: []workflow.TaskDefinition{
			{Key: "root", Type: "t.root", Version: 1, MaxAttempts: 1},
			{Key: "left", Type: "t.left", Version: 1, DependsOn: []string{"root"}, MaxAttempts: 1},
			{Key: "right", Type: "t.right", Version: 1, DependsOn: []string{"root"}, MaxAttempts: 1},
			{Key: "join", Type: "t.join", Version: 1, DependsOn: []string{"left", "right"}, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	rootWork, err := workers[0].Pull(ctx, "w1", "t.root", 1)
	if err != nil || rootWork == nil {
		t.Fatalf("pull root = (%v, %v)", rootWork, err)
	}
	if err := workers[0].Report(ctx, "w1", rootWork, workflow.Succeeded, &workflow.ProtoEnvelope{TypeURL: "t/root", Data: []byte("r")}, ""); err != nil {
		t.Fatalf("report root: %v", err)
	}

	leftWork, err := workers[0].Pull(ctx, "w1", "t.left", 1)
	if err != nil || leftWork == nil {
		t.Fatalf("pull left = (%v, %v)", leftWork, err)
	}
	if err := workers[0].Report(ctx, "w1", leftWork, workflow.Succeeded, &workflow.ProtoEnvelope{TypeURL: "t/left", Data: []byte("l")}, ""); err != nil {
		t.Fatalf("report left: %v", err)
	}

	rightWork, err := workers[1].Pull(ctx, "w2", "t.right", 1)
	if err != nil || rightWork == nil {
		t.Fatalf("pull right = (%v, %v)", rightWork, err)
	}
	if err := workers[1].Report(ctx, "w2", rightWork, workflow.Failed, nil, "transient right boom"); err != nil {
		t.Fatalf("report right failed: %v", err)
	}

	if err := d.checkStorageInvariants(ctx); err != nil {
		t.Fatal(err)
	}

	if err := d.RetryStep(ctx, "missing", "right", workflow.RetryStepRequest{}); !errors.Is(err, workflow.ErrWorkflowNotFound) {
		t.Fatalf("retry unknown workflow err = %v, want ErrWorkflowNotFound", err)
	}
	if err := d.RetryStep(ctx, wfID, "missing", workflow.RetryStepRequest{}); !errors.Is(err, workflow.ErrStepNotFound) {
		t.Fatalf("retry unknown step err = %v, want ErrStepNotFound", err)
	}
	if err := d.RetryStep(ctx, wfID, "left", workflow.RetryStepRequest{}); !errors.Is(err, workflow.ErrRetryConflict) {
		t.Fatalf("retry succeeded step err = %v, want ErrRetryConflict", err)
	}

	if err := d.RetryStep(ctx, wfID, "right", workflow.RetryStepRequest{}); err != nil {
		t.Fatalf("retry failed step right: %v", err)
	}
	if err := d.checkStorageInvariants(ctx); err != nil {
		t.Fatal(err)
	}

	// Old failed execution must not be able to report again after retry cleared execution_id.
	if err := workers[1].Report(ctx, "w2", rightWork, workflow.Failed, nil, "transient right boom"); !errors.Is(err, errExecutionLost) {
		t.Fatalf("stale report after retry = %v, want errExecutionLost", err)
	}

	// Already-succeeded steps must NOT be re-claimed.
	if again, err := workers[0].Pull(ctx, "w1", "t.left", 1); err != nil || again != nil {
		t.Fatalf("succeeded step left re-claimed = (%v, %v)", again, err)
	}

	// Retried step right is claimed with a fresh execution ID and succeeds.
	rightRetry, err := workers[1].Pull(ctx, "w2", "t.right", 1)
	if err != nil || rightRetry == nil || rightRetry.ExecutionId == rightWork.ExecutionId {
		t.Fatalf("pull retried right = (%v, %v), want fresh execution ID", rightRetry, err)
	}
	if err := workers[1].Report(ctx, "w2", rightRetry, workflow.Succeeded, &workflow.ProtoEnvelope{TypeURL: "t/right", Data: []byte("ok")}, ""); err != nil {
		t.Fatalf("report retried right: %v", err)
	}

	// Restored join step receives both left and right outputs and settles workflow to SUCCEEDED.
	joinWork, err := workers[0].Pull(ctx, "w1", "t.join", 1)
	if err != nil || joinWork == nil {
		t.Fatalf("pull join = (%v, %v)", joinWork, err)
	}
	if string(joinWork.Dependencies["left"].GetOutput().GetValue()) != "l" ||
		string(joinWork.Dependencies["right"].GetOutput().GetValue()) != "ok" {
		t.Fatalf("join deps = %+v, want left=l and right=ok", joinWork.Dependencies)
	}
	if err := workers[0].Report(ctx, "w1", joinWork, workflow.Succeeded, &workflow.ProtoEnvelope{TypeURL: "t/join", Data: []byte("done")}, ""); err != nil {
		t.Fatalf("report join: %v", err)
	}

	res, err := d.GetResult(ctx, wfID)
	if err != nil || res.Status != workflow.Succeeded || string(res.Output.Data) != "done" {
		t.Fatalf("final result = (%+v, %v), want SUCCEEDED done", res, err)
	}
	if err := d.checkStorageInvariants(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRetryFailedStepRestoresCancelledInFlightSiblingWithoutDeadlock(t *testing.T) {
	ctx := context.Background()
	d, workers := newWorkers(t)

	wfID, err := d.Create(ctx, workflow.CreateRequest{
		Type: "retry.parallel", Version: 1, MaxConcurrency: 2, Timeout: time.Minute,
		Tasks: []workflow.TaskDefinition{
			{Key: "a", Type: "t.a", Version: 1, MaxAttempts: 1},
			{Key: "b", Type: "t.b", Version: 1, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	workA, err := workers[0].Pull(ctx, "w1", "t.a", 1)
	if err != nil || workA == nil {
		t.Fatalf("pull a: %v", err)
	}
	workB, err := workers[1].Pull(ctx, "w2", "t.b", 1)
	if err != nil || workB == nil {
		t.Fatalf("pull b: %v", err)
	}
	// Confirm both to RUNNING so both consume attempt=1 (equal to max_attempts=1).
	if _, err := workers[0].Heartbeat(ctx, "w1", workA.ExecutionId); err != nil {
		t.Fatalf("hb w1: %v", err)
	}
	if _, err := workers[1].Heartbeat(ctx, "w2", workB.ExecutionId); err != nil {
		t.Fatalf("hb w2: %v", err)
	}
	if err := workers[0].Report(ctx, "w1", workA, workflow.Failed, nil, "a failed"); err != nil {
		t.Fatalf("fail a: %v", err)
	}

	// Retry a: sibling b was cascade-CANCELLED with attempt=1 == max_attempts=1,
	// so RetryStep must bump b's max_attempts as well so b is claimable.
	if err := d.RetryStep(ctx, wfID, "a", workflow.RetryStepRequest{Timeout: 2 * time.Minute}); err != nil {
		t.Fatalf("retry a: %v", err)
	}
	if err := d.checkStorageInvariants(ctx); err != nil {
		t.Fatal(err)
	}

	retryA, err := workers[0].Pull(ctx, "w1", "t.a", 1)
	if err != nil || retryA == nil {
		t.Fatalf("pull retried a = (%v, %v)", retryA, err)
	}
	retryB, err := workers[1].Pull(ctx, "w2", "t.b", 1)
	if err != nil || retryB == nil {
		t.Fatalf("pull restored b = (%v, %v)", retryB, err)
	}
	if err := workers[0].Report(ctx, "w1", retryA, workflow.Succeeded, nil, ""); err != nil {
		t.Fatalf("report a: %v", err)
	}
	if err := workers[1].Report(ctx, "w2", retryB, workflow.Succeeded, nil, ""); err != nil {
		t.Fatalf("report b: %v", err)
	}

	info, err := d.Get(ctx, wfID)
	if err != nil || info.Status != workflow.Succeeded {
		t.Fatalf("final status = (%+v, %v), want SUCCEEDED", info, err)
	}
	if err := d.checkStorageInvariants(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestRetryFailedStepRejectsAlreadySettledAllSettledDownstream(t *testing.T) {
	ctx := context.Background()
	d, workers := newWorkers(t)

	wfID, err := d.Create(ctx, workflow.CreateRequest{
		Type: "retry.settled.conflict", Version: 1, MaxConcurrency: 2, Timeout: 200 * time.Millisecond,
		Tasks: []workflow.TaskDefinition{
			{Key: "a", Type: "t.a", Version: 1, MaxAttempts: 1},
			{Key: "b", Type: "t.b", Version: 1, DependsOn: []string{"a"}, JoinPolicy: workflow.JoinPolicyAllSettled, MaxAttempts: 1},
			{Key: "c", Type: "t.c", Version: 1, DependsOn: []string{"b"}, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}

	workA, err := workers[0].Pull(ctx, "w1", "t.a", 1)
	if err != nil || workA == nil {
		t.Fatalf("pull a: %v", err)
	}
	if err := workers[0].Report(ctx, "w1", workA, workflow.Failed, nil, "a degraded"); err != nil {
		t.Fatalf("fail a: %v", err)
	}
	workB, err := workers[0].Pull(ctx, "w1", "t.b", 1)
	if err != nil || workB == nil {
		t.Fatalf("pull b: %v", err)
	}
	if err := workers[0].Report(ctx, "w1", workB, workflow.Succeeded, nil, ""); err != nil {
		t.Fatalf("succeed b: %v", err)
	}

	// Let workflow expire while c is still open -> workflow FAILED, b stays SUCCEEDED.
	eventually(t, func() bool {
		info, err := d.Get(ctx, wfID)
		return err == nil && info.Status == workflow.Failed
	})

	if err := d.RetryStep(ctx, wfID, "a", workflow.RetryStepRequest{}); !errors.Is(err, workflow.ErrRetryConflict) {
		t.Fatalf("retry a after ALL_SETTLED downstream b succeeded = %v, want ErrRetryConflict", err)
	}
	if err := d.checkStorageInvariants(ctx); err != nil {
		t.Fatal(err)
	}
}
