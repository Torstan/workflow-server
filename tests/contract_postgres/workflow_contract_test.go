package contract_test

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestReadyStepRemainsAvailableUntilCancelled(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	chain := submit(t, ctx, c, "contract.chain")
	eventually(t, func() bool {
		d, err := c.Detail(ctx, chain)
		return err == nil && slices.ContainsFunc(d.Steps, func(s workflow.Step) bool {
			return s.Name == "remote" && s.Status != workflow.Blocked
		})
	})
	detail, err := c.Detail(ctx, chain)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range detail.Steps {
		if step.StateChangedAtUnixMicro <= 0 {
			t.Fatalf("step %q in %s has no state entry timestamp", step.Name, step.Status)
		}
	}
	assertSteps(t, ctx, c, chain, workflow.Running, map[string]workflow.Status{"remote": workflow.Ready, "after": workflow.Blocked})
	if res, err := c.GetResult(ctx, chain); err != nil || res.Status != workflow.Running || res.Output.TypeURL != "" || len(res.Output.Data) != 0 {
		t.Fatalf("unexecuted workflow returned %+v, err=%v", res, err)
	}
	if _, err := c.Cancel(ctx, chain); err != nil {
		t.Fatal(err)
	}
	if got := cancellationOrDeadlineResult(t, ctx, c, chain); got != workflow.Cancelled {
		t.Fatalf("cancelled workflow status = %s", got)
	}
	assertSteps(t, ctx, c, chain, workflow.Cancelled, map[string]workflow.Status{"remote": workflow.Cancelled, "after": workflow.Cancelled})
}

func TestWorkflowTimeoutReturnsFallback(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.timeout")
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == workflow.Failed
	})
	if got := cancellationOrDeadlineResult(t, ctx, c, id); got != workflow.Failed {
		t.Fatalf("expired workflow status = %s", got)
	}
	assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{"slow": workflow.Cancelled})
	if _, err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if got := cancellationOrDeadlineResult(t, ctx, c, id); got != workflow.Failed {
		t.Fatalf("cancelling expired workflow changed status to %s", got)
	}
}

func cancellationOrDeadlineResult(t *testing.T, ctx context.Context, c *pgDriver, id string) workflow.Status {
	t.Helper()
	r, err := c.GetResult(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var want workflow.ProtoEnvelope
	switch r.Status {
	case workflow.Cancelled:
	case workflow.Failed:
		want = workflow.ProtoEnvelope{TypeURL: "fallback", Data: []byte("fallback")}
	default:
		t.Fatalf("workflow %s status = %s, want CANCELLED or FAILED", id, r.Status)
	}
	if r.Output.TypeURL != want.TypeURL || !bytes.Equal(r.Output.Data, want.Data) {
		t.Fatalf("workflow %s is %s with output %+v, want %+v", id, r.Status, r.Output, want)
	}
	return r.Status
}

func submit(t *testing.T, ctx context.Context, c *pgDriver, kind string) string {
	t.Helper()
	id, err := c.Submit(ctx, kind, workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"})
	if err != nil || id == "" {
		t.Fatalf("submit %s returned %q, err=%v", kind, id, err)
	}
	return id
}

func assertSteps(t *testing.T, ctx context.Context, c *pgDriver, id string, status workflow.Status, want map[string]workflow.Status) {
	t.Helper()
	d, err := c.Detail(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]workflow.Status, len(d.Steps))
	for _, s := range d.Steps {
		got[s.Name] = s.Status
	}
	if d.Info.ID != id || d.Info.Status != status || len(d.Steps) != len(want) || !maps.Equal(got, want) {
		t.Fatalf("workflow %s: status=%s steps=%v, want %s %v", d.Info.ID, d.Info.Status, got, status, want)
	}
}
