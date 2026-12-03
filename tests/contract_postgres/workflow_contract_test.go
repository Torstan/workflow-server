package contract_test

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestReadyStepRemainsAvailableUntilCancelled(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	chain := submit(t, ctx, c, "contract.chain")
	eventually(t, func() bool {
		d, err := c.GetWorkflow(ctx, chain)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(d.Steps, func(s api.StepInfo) bool {
			return s.Name == "remote" && s.Status != api.StepBlocked
		})
	})
	detail, err := c.GetWorkflow(ctx, chain)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range detail.Steps {
		if step.StateChangedAtUnixMicro <= 0 {
			t.Fatalf("step %q in %s has no state entry timestamp", step.Name, step.Status)
		}
	}

	// A second workflow reaching its deadline witnesses scheduler maintenance
	// while the first workflow is waiting for somebody to execute its root.
	short := submit(t, ctx, c, "contract.timeout")
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, short)
		return err == nil && r.Status == api.WorkflowFailed
	})
	assertSteps(t, ctx, c, chain, api.WorkflowRunning, map[string]api.StepStatus{
		"remote": api.StepReady, "after": api.StepBlocked,
	})
	result, err := c.GetResult(ctx, chain)
	if err != nil || result.Status != api.WorkflowRunning || result.Output.TypeURL != "" || len(result.Output.Data) != 0 {
		t.Fatalf("unexecuted workflow returned %+v, err=%v", result, err)
	}
	if err := c.Cancel(ctx, chain); err != nil {
		t.Fatal(err)
	}
	if got := cancellationOrDeadlineResult(t, ctx, c, chain); got != api.WorkflowCancelled {
		t.Fatalf("cancelled workflow status = %s", got)
	}
	assertSteps(t, ctx, c, chain, api.WorkflowCancelled, map[string]api.StepStatus{
		"remote": api.StepCancelled, "after": api.StepCancelled,
	})
}

func TestWorkflowTimeoutReturnsFallback(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	// When the later workflow expires, the earlier one is also due. Its
	// cancellation can still win if the scheduler has not processed its expiry.
	contender := submit(t, ctx, c, "contract.timeout")
	expired := submit(t, ctx, c, "contract.timeout")
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, expired)
		return err == nil && result.Status == api.WorkflowFailed
	})
	steps := map[string]api.StepStatus{"slow": api.StepCancelled}
	if got := cancellationOrDeadlineResult(t, ctx, c, expired); got != api.WorkflowFailed {
		t.Fatalf("expired workflow status = %s", got)
	}
	assertSteps(t, ctx, c, expired, api.WorkflowFailed, steps)

	for _, id := range []string{contender, expired} {
		if err := c.Cancel(ctx, id); err != nil {
			t.Fatal(err)
		}
		status := cancellationOrDeadlineResult(t, ctx, c, id)
		if id == expired && status != api.WorkflowFailed {
			t.Fatalf("cancelling an already expired workflow changed its status to %s", status)
		}
		assertSteps(t, ctx, c, id, status, steps)
	}
}

func cancellationOrDeadlineResult(t *testing.T, ctx context.Context, c api.Client, id string) api.WorkflowStatus {
	t.Helper()
	r, err := c.GetResult(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var want api.ProtoEnvelope
	switch r.Status {
	case api.WorkflowCancelled:
	case api.WorkflowFailed:
		want = api.ProtoEnvelope{TypeURL: "fallback", Data: []byte("fallback")}
	default:
		t.Fatalf("workflow %s status = %s, want CANCELLED or FAILED", id, r.Status)
	}
	if r.Output.TypeURL != want.TypeURL || !bytes.Equal(r.Output.Data, want.Data) {
		t.Fatalf("workflow %s is %s with output %+v, want %+v", id, r.Status, r.Output, want)
	}
	return r.Status
}

func TestSkippedChainFinishesWithoutExecutingSteps(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.skipped")
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == api.WorkflowSucceeded
	})
	assertSteps(t, ctx, c, id, api.WorkflowSucceeded, map[string]api.StepStatus{
		"remote": api.StepSkipped, "after": api.StepSkipped,
	})
}

func submit(t *testing.T, ctx context.Context, c api.Client, kind string) string {
	t.Helper()
	r, err := c.Submit(ctx, api.SubmitRequest{RequestID: kind, RequestType: kind,
		Payload: api.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"}})
	if err != nil || r.WorkflowID == "" || r.Status != api.WorkflowSubmitted {
		t.Fatalf("submit %s returned %+v, err=%v", kind, r, err)
	}
	return r.WorkflowID
}

func assertSteps(t *testing.T, ctx context.Context, c api.Client, id string, status api.WorkflowStatus, want map[string]api.StepStatus) {
	t.Helper()
	d, err := c.GetWorkflow(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]api.StepStatus)
	for _, s := range d.Steps {
		got[s.Name] = s.Status
	}
	if d.ID != id || d.Status != status || len(d.Steps) != len(want) || !maps.Equal(got, want) {
		t.Fatalf("workflow %s: status=%s steps=%v, want %s %v", d.ID, d.Status, got, status, want)
	}
}
