package contract_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func pull(t *testing.T, ctx context.Context, endpoint api.WorkerEndpoint, owner, typ string) api.Assignment {
	t.Helper()
	var work *api.Assignment
	eventually(t, func() bool {
		var err error
		work, err = endpoint.Pull(ctx, owner, typ, 1)
		if err != nil {
			t.Fatal(err)
		}
		return work != nil
	})
	if work.ExecutionID == "" || work.WorkflowRemaining <= 0 {
		t.Fatalf("incomplete assignment: %+v", work)
	}
	return *work
}

func entered(t *testing.T, ctx context.Context, c api.Client, id, name string, state api.StepStatus) int64 {
	t.Helper()
	var when int64
	eventually(t, func() bool {
		detail, err := c.GetWorkflow(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range detail.Steps {
			if s.Name == name && s.Status == state && s.StateChangedAtUnixMicro > 0 {
				when = s.StateChangedAtUnixMicro
				return true
			}
		}
		return false
	})
	return when
}

func TestPullExclusiveAndShortResult(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", api.StepReady)
	if w, err := endpoints[0].Pull(ctx, "idle", "enrich", 2); err != nil || w != nil {
		t.Fatalf("version mismatch returned %+v, %v", w, err)
	}
	eventually(t, func() bool {
		seen, online, err := endpoints[1].WorkerStatus(ctx, "idle")
		return err == nil && online && !seen.IsZero()
	})
	type response struct {
		owner string
		w     *api.Assignment
		err   error
	}
	start := make(chan struct{})
	results := make(chan response, 2)
	for i, owner := range []string{"A", "B"} {
		go func() {
			<-start
			w, err := endpoints[i].Pull(ctx, owner, "enrich", 1)
			results <- response{owner, w, err}
		}()
	}
	close(start)
	var claim response
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.w != nil {
			if claim.w != nil {
				t.Fatal("two workers received the same step")
			}
			claim = got
		}
	}
	if claim.w == nil || claim.w.WorkflowID != id || claim.w.StepName != "remote" || claim.w.ExecutionID == "" || claim.w.WorkflowInput.TypeURL != "type.googleapis.com/google.protobuf.StringValue" {
		t.Fatalf("expected one matching assignment, got %+v", claim.w)
	}
	entered(t, ctx, c, id, "remote", api.StepWaiting)
	if err := endpoints[1].Report(ctx, claim.owner, *claim.w, api.StepSucceeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	when := entered(t, ctx, c, id, "remote", api.StepSucceeded)
	if err := endpoints[0].Report(ctx, claim.owner, *claim.w, api.StepSucceeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	if got := entered(t, ctx, c, id, "remote", api.StepSucceeded); got != when {
		t.Fatalf("replay changed state entry time %d -> %d", when, got)
	}
	after := pull(t, ctx, endpoints[0], "C", "format")
	output := &api.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue", Data: []byte{10, 2, 'o', 'k'}}
	if err := endpoints[0].Report(ctx, "C", after, api.StepSucceeded, output, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == api.WorkflowSucceeded && r.Output.TypeURL == output.TypeURL && bytes.Equal(r.Output.Data, output.Data)
	})
}

func TestIdleWorkerExpiresAfterEmptyPull(t *testing.T) {
	t.Parallel()
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", api.StepReady)
	sent := time.Now()
	if w, err := ep[0].Pull(ctx, "idle", "wrong-type", 1); err != nil || w != nil {
		t.Fatalf("wrong task type: got %+v, %v; want an empty Pull", w, err)
	}
	var lastSeen time.Time
	eventually(t, func() bool {
		seen, online, err := ep[1].WorkerStatus(ctx, "idle")
		lastSeen = seen
		return err == nil && online && !seen.IsZero()
	})
	// The server received the empty Pull between sent and our online observation.
	offlineBy := time.Now().Add(20 * time.Second)
	for time.Now().Before(offlineBy) {
		_, online, err := ep[1].WorkerStatus(ctx, "idle")
		if err != nil || (!online && time.Since(sent) < 20*time.Second) {
			t.Fatalf("idle worker expired early: online %t, err %v, elapsed %s", online, err, time.Since(sent))
		}
		time.Sleep(min(time.Second, time.Until(offlineBy)))
	}
	for _, endpoint := range ep {
		seen, online, err := endpoint.WorkerStatus(ctx, "idle")
		if err != nil || online || !seen.Equal(lastSeen) {
			t.Fatalf("idle worker after expiry: last seen %v, online %t, err %v; want offline since %v", seen, online, err, lastSeen)
		}
	}
	work := pull(t, ctx, ep[1], "idle", "enrich")
	if work.WorkflowID != id || work.StepName != "remote" {
		t.Fatalf("matching Pull after the empty Pull: %+v", work)
	}
}

func TestFailedFirstReportOnLastAttempt(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	work := pull(t, ctx, ep[0], "A", "peer") // peer has one attempt.
	entered(t, ctx, c, id, "peer", api.StepWaiting)
	if err := ep[1].Report(ctx, "A", work, api.StepFailed, nil, "first and final"); err != nil {
		t.Fatal(err)
	}
	assertSteps(t, ctx, c, id, api.WorkflowFailed, map[string]api.StepStatus{
		"peer": api.StepFailed, "retry": api.StepCancelled, "missing": api.StepCancelled,
	})
	if again, err := ep[0].Pull(ctx, "B", "peer", 1); err != nil || again != nil {
		t.Fatalf("exhausted step granted again: %+v, %v", again, err)
	}
}

func TestBusinessFailureRetriesOnNextPull(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	for _, step := range []string{"peer", "missing"} {
		work := pull(t, ctx, ep[0], "other", step)
		if err := ep[0].Report(ctx, "other", work, api.StepSucceeded, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	first := pull(t, ctx, ep[0], "A", "retry")
	if lost, err := ep[0].Heartbeat(ctx, "A", first.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("first heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, id, "retry", api.StepRunning)
	if err := ep[0].Report(ctx, "A", first, api.StepFailed, nil, "try again"); err != nil {
		t.Fatal(err)
	}
	// This must be the very next RPC. Polling here would hide a retry delay.
	second, err := ep[1].Pull(ctx, "B", "retry", 1)
	if err != nil || second == nil || second.WorkflowID != id || second.StepName != "retry" ||
		second.ExecutionID == "" || second.ExecutionID == first.ExecutionID {
		t.Fatalf("next Pull after failure: got %+v, %v; want a new grant for %s/retry", second, err, id)
	}
	output := &api.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue", Data: []byte{10, 2, 'o', 'k'}}
	if err := ep[1].Report(ctx, "B", *second, api.StepSucceeded, output, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, id)
		return err == nil && result.Status == api.WorkflowSucceeded && result.Output.TypeURL == output.TypeURL && bytes.Equal(result.Output.Data, output.Data)
	})
}

func TestPullRetryReplayAndFailFast(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	first := pull(t, ctx, ep[0], "A", "retry")
	peer := pull(t, ctx, ep[1], "P", "peer")
	if lost, err := ep[0].Heartbeat(ctx, "P", peer.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("confirm peer: %v %v", lost, err)
	}
	if err := ep[0].Report(ctx, "A", first, api.StepFailed, nil, "temporary"); err != nil {
		t.Fatal(err)
	}
	for _, e := range ep {
		if err := e.Report(ctx, "A", first, api.StepFailed, nil, "temporary"); err != nil {
			t.Fatal(err)
		}
	}
	if err := ep[1].Report(ctx, "A", first, api.StepFailed, nil, "conflict"); !errors.Is(err, api.ErrResultConflict) {
		t.Fatalf("conflicting replay: %v", err)
	}
	second, err := ep[1].Pull(ctx, "B", "retry", 1)
	if err != nil || second == nil || second.ExecutionID == first.ExecutionID {
		t.Fatalf("immediate retry: %+v %v", second, err)
	}
	if err := ep[0].Report(ctx, "A", first, api.StepFailed, nil, "temporary"); !errors.Is(err, api.ErrExecutionLost) {
		t.Fatalf("old result after reassignment: %v", err)
	}
	for _, e := range ep {
		lost, err := e.Heartbeat(ctx, "B", first.ExecutionID, second.ExecutionID)
		if err != nil || !slices.Equal(lost, []string{first.ExecutionID}) {
			t.Fatalf("mixed heartbeat: %v, %v", lost, err)
		}
	}
	when := entered(t, ctx, c, id, "retry", api.StepRunning)
	if _, err := ep[0].Heartbeat(ctx, "B", second.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if got := entered(t, ctx, c, id, "retry", api.StepRunning); got != when {
		t.Fatalf("heartbeat changed state time %d -> %d", when, got)
	}
	if err := ep[0].Report(ctx, "B", *second, api.StepFailed, nil, "second failure"); err != nil {
		t.Fatal(err)
	}
	assertSteps(t, ctx, c, id, api.WorkflowFailed, map[string]api.StepStatus{"retry": api.StepFailed, "peer": api.StepCancelled, "missing": api.StepCancelled})
	result, err := c.GetResult(ctx, id)
	if err != nil || result.Output.TypeURL != "" || len(result.Output.Data) != 0 {
		t.Fatalf("business failure returned a workflow output: %+v %v", result, err)
	}
	lost, err := ep[1].Heartbeat(ctx, "P", peer.ExecutionID)
	if err != nil || !slices.Equal(lost, []string{peer.ExecutionID}) {
		t.Fatalf("active sibling after workflow failure: %v %v", lost, err)
	}
}

func TestFailedReceiptSurvivesWorkflowClosure(t *testing.T) {
	for _, tc := range []struct {
		close, workflow, taskType, report, reason string
	}{
		{"cancel", "contract.parallel", "retry", "", "workflow cancelled"},
		{"sibling", "contract.parallel", "retry", "temporary", "workflow failed"},
		{"deadline", "contract.active-deadline", "enrich", "temporary", "workflow deadline exceeded"},
	} {
		t.Run(tc.close, func(t *testing.T) {
			c, ep := newWorkers(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			id := submit(t, ctx, c, tc.workflow)
			work := pull(t, ctx, ep[0], "A", tc.taskType)
			if err := ep[0].Report(ctx, "A", work, api.StepFailed, nil, tc.report); err != nil {
				t.Fatal(err)
			}
			entered(t, ctx, c, id, work.StepName, api.StepReady)
			switch tc.close {
			case "cancel":
				if err := c.Cancel(ctx, id); err != nil {
					t.Fatal(err)
				}
			case "sibling":
				peer := pull(t, ctx, ep[0], "P", "peer")
				if err := ep[0].Report(ctx, "P", peer, api.StepFailed, nil, tc.reason); err != nil {
					t.Fatal(err)
				}
			case "deadline":
				time.Sleep(work.WorkflowRemaining)
			}
			closedAt := entered(t, ctx, c, id, work.StepName, api.StepCancelled)
			if err := ep[1].Report(ctx, "A", work, api.StepFailed, nil, tc.report); err != nil {
				t.Errorf("replay of accepted failure: %v", err)
			}
			if err := ep[1].Report(ctx, "A", work, api.StepFailed, nil, tc.reason); !errors.Is(err, api.ErrResultConflict) {
				t.Errorf("replay using closure reason: got %v, want result conflict", err)
			}
			if err := ep[1].Report(ctx, "A", work, api.StepSucceeded, nil, ""); !errors.Is(err, api.ErrResultConflict) {
				t.Errorf("replay as success: got %v, want result conflict", err)
			}
			d, err := c.GetWorkflow(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range d.Steps {
				if s.Name == work.StepName && s.Status == api.StepCancelled && s.Message == tc.reason && s.StateChangedAtUnixMicro == closedAt {
					return
				}
			}
			t.Fatalf("step %s after replays: got %+v, want CANCELLED at %d with reason %q", work.StepName, d.Steps, closedAt, tc.reason)
		})
	}
}

func TestWorkflowSlotHeldWhileWaitingAndRunning(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.serial")
	for _, name := range []string{"retry", "peer"} {
		entered(t, ctx, c, id, name, api.StepReady)
	}
	work := pull(t, ctx, ep[0], "A", "retry")
	for _, state := range []api.StepStatus{api.StepWaiting, api.StepRunning} {
		if state == api.StepRunning {
			if lost, err := ep[0].Heartbeat(ctx, "A", work.ExecutionID); err != nil || len(lost) != 0 {
				t.Fatalf("confirm: %v %v", lost, err)
			}
		}
		entered(t, ctx, c, id, work.StepName, state)
		if got, err := ep[1].Pull(ctx, "B", "peer", 1); err != nil || got != nil {
			t.Fatalf("second step while first is %s: %+v %v", state, got, err)
		}
	}
	output := &api.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"}
	if err := ep[0].Report(ctx, "A", work, api.StepSucceeded, output, ""); err != nil {
		t.Fatal(err)
	}
	next := pull(t, ctx, ep[1], "B", "peer")
	if result, err := c.GetResult(ctx, id); err != nil || result.Status != api.WorkflowRunning || result.Output.TypeURL != "" {
		t.Fatalf("partial workflow exposed a result: %+v %v", result, err)
	}
	if err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if lost, err := ep[1].Heartbeat(ctx, "B", next.ExecutionID); err != nil || !slices.Equal(lost, []string{next.ExecutionID}) {
		t.Fatalf("cancelled work: %v %v", lost, err)
	}
	if got := cancellationOrDeadlineResult(t, ctx, c, id); got != api.WorkflowCancelled {
		t.Fatalf("workflow status after cancellation: %s", got)
	}
}

func TestPullRecoversMissingFirstReportAndOfflineOwner(t *testing.T) {
	t.Parallel()
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	missing := pull(t, ctx, ep[0], "A", "missing")
	keep := pull(t, ctx, ep[0], "A", "peer")
	offline := pull(t, ctx, ep[1], "C", "retry")
	if lost, err := ep[1].Heartbeat(ctx, "C", offline.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("confirm offline owner: %v %v", lost, err)
	}
	// A accepted the peer step but never acknowledged missing. C stops completely.
	until := time.Now().Add(20 * time.Second)
	for time.Now().Before(until) {
		if lost, err := ep[1].Heartbeat(ctx, "A", keep.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("healthy job lost: %v %v", lost, err)
		}
		if time.Until(until) > 2*time.Second {
			if got, err := ep[0].Pull(ctx, "B", "missing", 1); err != nil || got != nil {
				t.Fatalf("premature takeover: %+v %v", got, err)
			}
		}
		time.Sleep(time.Second)
	}
	_, online, err := ep[0].WorkerStatus(ctx, "C")
	if err != nil || online {
		t.Fatalf("C should be offline: %t %v", online, err)
	}
	newMissing := pull(t, ctx, ep[1], "B", "missing")
	newRetry := pull(t, ctx, ep[0], "D", "retry")
	if newMissing.ExecutionID == missing.ExecutionID || newRetry.ExecutionID == offline.ExecutionID {
		t.Fatal("takeover reused an execution ID")
	}
	if lost, err := ep[1].Heartbeat(ctx, "A", missing.ExecutionID, keep.ExecutionID); err != nil || !slices.Equal(lost, []string{missing.ExecutionID}) {
		t.Fatalf("healthy owner after lost grant: %v %v", lost, err)
	}
	if lost, err := ep[0].Heartbeat(ctx, "C", offline.ExecutionID); err != nil || !slices.Equal(lost, []string{offline.ExecutionID}) {
		t.Fatalf("old owner revived: %v %v", lost, err)
	}
	if err := ep[1].Report(ctx, "C", offline, api.StepSucceeded, nil, ""); !errors.Is(err, api.ErrExecutionLost) {
		t.Fatalf("late result: %v", err)
	}
	for owner, work := range map[string]api.Assignment{"A": keep, "B": newMissing, "D": newRetry} {
		if err := ep[0].Report(ctx, owner, work, api.StepSucceeded, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, id)
		return err == nil && result.Status == api.WorkflowSucceeded
	})
}

func TestDeadlineFencesConfirmedExecution(t *testing.T) {
	t.Parallel()
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.active-deadline")
	work := pull(t, ctx, ep[0], "A", "enrich")
	// Receipt is later than the grant, and the remaining time is rounded down
	// to milliseconds. This report is late even if maintenance has not run yet.
	lateResult := make(chan error, 1)
	timer := time.AfterFunc(work.WorkflowRemaining+time.Millisecond, func() {
		lateResult <- ep[1].Report(ctx, "A", work, api.StepSucceeded, nil, "")
	})
	defer timer.Stop()
	if lost, err := ep[0].Heartbeat(ctx, "A", work.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("confirm: %v %v", lost, err)
	}
	entered(t, ctx, c, id, work.StepName, api.StepRunning)
	if renewals := heartbeatUntilCancelled(t, ctx, ep[0], "A", work.ExecutionID); renewals < 2 {
		t.Fatalf("only %d periodic heartbeats were accepted before expiry", renewals)
	}
	if err := <-lateResult; !errors.Is(err, api.ErrExecutionLost) {
		t.Fatalf("result after the advertised deadline: got %v, want lost execution", err)
	}
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, id)
		return err == nil && result.Status == api.WorkflowFailed
	})
	if got := cancellationOrDeadlineResult(t, ctx, c, id); got != api.WorkflowFailed {
		t.Fatalf("deadline returned %s", got)
	}
	entered(t, ctx, c, id, work.StepName, api.StepCancelled)
	lost, err := ep[1].Heartbeat(ctx, "A", work.ExecutionID)
	if err != nil || !slices.Equal(lost, []string{work.ExecutionID}) {
		t.Fatalf("heartbeat after workflow deadline: %v %v", lost, err)
	}
	if err := ep[1].Report(ctx, "A", work, api.StepSucceeded, nil, ""); !errors.Is(err, api.ErrExecutionLost) {
		t.Fatalf("result after terminal state was observed: %v", err)
	}
}

func heartbeatUntilCancelled(t *testing.T, ctx context.Context, ep api.WorkerEndpoint, owner, executionID string) int {
	t.Helper()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for renewals := 0; ; renewals++ {
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for cancellation of %s: %v", executionID, ctx.Err())
		case <-ticker.C:
		}
		lost, err := ep.Heartbeat(ctx, owner, executionID)
		if err != nil {
			t.Fatal(err)
		}
		if slices.Equal(lost, []string{executionID}) {
			return renewals
		}
		if len(lost) != 0 {
			t.Fatalf("heartbeat for %s cancelled unrelated executions: %v", executionID, lost)
		}
	}
}
