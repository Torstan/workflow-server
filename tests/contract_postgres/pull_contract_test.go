package contract_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func pull(t *testing.T, ctx context.Context, endpoint workerEndpoint, owner, typ string) assignment {
	t.Helper()
	var work *assignment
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

func entered(t *testing.T, ctx context.Context, c *pgDriver, id, name string, state workflow.Status) int64 {
	t.Helper()
	var when int64
	eventually(t, func() bool {
		detail, err := c.Detail(ctx, id)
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
	entered(t, ctx, c, id, "remote", workflow.Ready)
	if w, err := endpoints[0].Pull(ctx, "idle", "enrich", 2); err != nil || w != nil {
		t.Fatalf("version mismatch returned %+v, %v", w, err)
	}
	if seen, online, err := endpoints[1].WorkerStatus(ctx, "idle"); err != nil || online || !seen.IsZero() {
		t.Fatalf("empty pull unexpectedly registered idle worker: seen=%v online=%t err=%v", seen, online, err)
	}
	if lost, err := endpoints[0].Heartbeat(ctx, "idle"); err != nil || len(lost) != 0 {
		t.Fatalf("idle heartbeat: cancelled %v, err %v", lost, err)
	}
	eventually(t, func() bool {
		seen, online, err := endpoints[1].WorkerStatus(ctx, "idle")
		return err == nil && online && !seen.IsZero()
	})
	type response struct {
		owner string
		w     *assignment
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
	if claim.w == nil || claim.w.WorkflowID != id || claim.w.StepName != "remote" || claim.w.WorkflowInput.TypeURL != "type.googleapis.com/google.protobuf.StringValue" {
		t.Fatalf("expected one matching assignment, got %+v", claim.w)
	}
	entered(t, ctx, c, id, "remote", workflow.Waiting)
	if err := endpoints[1].Report(ctx, claim.owner, *claim.w, workflow.Succeeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	when := entered(t, ctx, c, id, "remote", workflow.Succeeded)
	if err := endpoints[0].Report(ctx, claim.owner, *claim.w, workflow.Succeeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	if got := entered(t, ctx, c, id, "remote", workflow.Succeeded); got != when {
		t.Fatalf("replay changed state entry time %d -> %d", when, got)
	}
	after := pull(t, ctx, endpoints[0], "C", "format")
	output := &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue", Data: []byte{10, 2, 'o', 'k'}}
	if err := endpoints[0].Report(ctx, "C", after, workflow.Succeeded, output, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == workflow.Succeeded && r.Output.TypeURL == output.TypeURL && bytes.Equal(r.Output.Data, output.Data)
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
	if err := ep[0].Report(ctx, "A", first, workflow.Failed, nil, "temporary"); err != nil {
		t.Fatal(err)
	}
	if err := ep[1].Report(ctx, "A", first, workflow.Failed, nil, "temporary"); err != nil {
		t.Fatalf("cross-instance idempotent replay: %v", err)
	}
	if err := ep[1].Report(ctx, "A", first, workflow.Failed, nil, "conflict"); !errors.Is(err, errResultConflict) {
		t.Fatalf("conflicting replay: %v", err)
	}
	// Must be immediately claimable on the very next Pull without polling.
	second, err := ep[1].Pull(ctx, "B", "retry", 1)
	if err != nil || second == nil || second.ExecutionID == first.ExecutionID {
		t.Fatalf("immediate retry: %+v %v", second, err)
	}
	if err := ep[0].Report(ctx, "A", first, workflow.Failed, nil, "temporary"); !errors.Is(err, errExecutionLost) {
		t.Fatalf("old result after reassignment: %v", err)
	}
	if lost, err := ep[1].Heartbeat(ctx, "B", first.ExecutionID, second.ExecutionID); err != nil || !slices.Equal(lost, []string{first.ExecutionID}) {
		t.Fatalf("mixed heartbeat: %v, %v", lost, err)
	}
	when := entered(t, ctx, c, id, "retry", workflow.Running)
	if _, err := ep[0].Heartbeat(ctx, "B", second.ExecutionID); err != nil {
		t.Fatal(err)
	}
	if got := entered(t, ctx, c, id, "retry", workflow.Running); got != when {
		t.Fatalf("heartbeat changed state time %d -> %d", when, got)
	}
	// Final attempt failure closes the workflow atomically and cancels active siblings.
	if err := ep[0].Report(ctx, "B", *second, workflow.Failed, nil, "second failure"); err != nil {
		t.Fatal(err)
	}
	assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{"retry": workflow.Failed, "peer": workflow.Cancelled, "missing": workflow.Cancelled})
	if res, err := c.GetResult(ctx, id); err != nil || res.Output.TypeURL != "" || len(res.Output.Data) != 0 {
		t.Fatalf("business failure returned a workflow output: %+v %v", res, err)
	}
	if lost, err := ep[1].Heartbeat(ctx, "P", peer.ExecutionID); err != nil || !slices.Equal(lost, []string{peer.ExecutionID}) {
		t.Fatalf("active sibling after workflow failure: %v %v", lost, err)
	}
	if again, err := ep[0].Pull(ctx, "B", "retry", 1); err != nil || again != nil {
		t.Fatalf("exhausted step granted again: %+v, %v", again, err)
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
			if err := ep[0].Report(ctx, "A", work, workflow.Failed, nil, tc.report); err != nil {
				t.Fatal(err)
			}
			entered(t, ctx, c, id, work.StepName, workflow.Ready)
			switch tc.close {
			case "cancel":
				if err := c.Cancel(ctx, id); err != nil {
					t.Fatal(err)
				}
			case "sibling":
				peer := pull(t, ctx, ep[0], "P", "peer")
				if err := ep[0].Report(ctx, "P", peer, workflow.Failed, nil, tc.reason); err != nil {
					t.Fatal(err)
				}
			case "deadline":
				time.Sleep(work.WorkflowRemaining)
			}
			closedAt := entered(t, ctx, c, id, work.StepName, workflow.Cancelled)
			if err := ep[1].Report(ctx, "A", work, workflow.Failed, nil, tc.report); err != nil {
				t.Errorf("replay of accepted failure: %v", err)
			}
			if err := ep[1].Report(ctx, "A", work, workflow.Failed, nil, tc.reason); !errors.Is(err, errResultConflict) {
				t.Errorf("replay using closure reason: got %v, want conflict", err)
			}
			if err := ep[1].Report(ctx, "A", work, workflow.Succeeded, nil, ""); !errors.Is(err, errResultConflict) {
				t.Errorf("replay as success: got %v, want conflict", err)
			}
			d, err := c.Detail(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			for _, s := range d.Steps {
				if s.Name == work.StepName && s.Status == workflow.Cancelled && s.Message == tc.reason && s.StateChangedAtUnixMicro == closedAt {
					return
				}
			}
			t.Fatalf("step %s after replays: got %+v, want CANCELLED at %d with reason %q", work.StepName, d.Steps, closedAt, tc.reason)
		})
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
	if _, online, err := ep[0].WorkerStatus(ctx, "C"); err != nil || online {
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
	if err := ep[1].Report(ctx, "C", offline, workflow.Succeeded, nil, ""); !errors.Is(err, errExecutionLost) {
		t.Fatalf("late result: %v", err)
	}
	for owner, work := range map[string]assignment{"A": keep, "B": newMissing, "D": newRetry} {
		if err := ep[0].Report(ctx, owner, work, workflow.Succeeded, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, id)
		return err == nil && result.Status == workflow.Succeeded
	})
}
