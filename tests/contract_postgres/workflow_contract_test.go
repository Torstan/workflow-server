package contract_test

import (
	"bytes"
	"context"
	"maps"
	"slices"
	"testing"
	"time"

	pg "workflowmvp/tests/internal/postgres"
	"workflowmvp/workflow"
)

func TestReadyStepRemainsAvailableUntilCancelled(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	chain := submit(t, ctx, c, "contract.chain")
	eventually(t, func() bool {
		d, err := c.Detail(ctx, chain)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(d.Steps, func(s workflow.Step) bool {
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

	short := submit(t, ctx, c, "contract.timeout")
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, short)
		return err == nil && r.Status == workflow.Failed
	})
	assertSteps(t, ctx, c, chain, workflow.Running, map[string]workflow.Status{
		"remote": workflow.Ready, "after": workflow.Blocked,
	})
	result, err := c.GetResult(ctx, chain)
	if err != nil || result.Status != workflow.Running || result.Output.TypeURL != "" || len(result.Output.Data) != 0 {
		t.Fatalf("unexecuted workflow returned %+v, err=%v", result, err)
	}
	if err := c.Cancel(ctx, chain); err != nil {
		t.Fatal(err)
	}
	if got := cancellationOrDeadlineResult(t, ctx, c, chain); got != workflow.Cancelled {
		t.Fatalf("cancelled workflow status = %s", got)
	}
	assertSteps(t, ctx, c, chain, workflow.Cancelled, map[string]workflow.Status{
		"remote": workflow.Cancelled, "after": workflow.Cancelled,
	})
}

func TestWorkflowTimeoutReturnsFallback(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	contender := submit(t, ctx, c, "contract.timeout")
	expired := submit(t, ctx, c, "contract.timeout")
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, expired)
		return err == nil && result.Status == workflow.Failed
	})
	steps := map[string]workflow.Status{"slow": workflow.Cancelled}
	if got := cancellationOrDeadlineResult(t, ctx, c, expired); got != workflow.Failed {
		t.Fatalf("expired workflow status = %s", got)
	}
	assertSteps(t, ctx, c, expired, workflow.Failed, steps)

	for _, id := range []string{contender, expired} {
		if err := c.Cancel(ctx, id); err != nil {
			t.Fatal(err)
		}
		status := cancellationOrDeadlineResult(t, ctx, c, id)
		if id == expired && status != workflow.Failed {
			t.Fatalf("cancelling an already expired workflow changed its status to %s", status)
		}
		assertSteps(t, ctx, c, id, status, steps)
	}
}

func cancellationOrDeadlineResult(t *testing.T, ctx context.Context, c *pg.Driver, id string) workflow.Status {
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

func submit(t *testing.T, ctx context.Context, c *pg.Driver, kind string) string {
	t.Helper()
	id, err := c.Submit(ctx, kind, workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"})
	if err != nil || id == "" {
		t.Fatalf("submit %s returned %q, err=%v", kind, id, err)
	}
	return id
}

func assertSteps(t *testing.T, ctx context.Context, c *pg.Driver, id string, status workflow.Status, want map[string]workflow.Status) {
	t.Helper()
	d, err := c.Detail(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	got := make(map[string]workflow.Status)
	for _, s := range d.Steps {
		got[s.Name] = s.Status
	}
	if d.Info.ID != id || d.Info.Status != status || len(d.Steps) != len(want) || !maps.Equal(got, want) {
		t.Fatalf("workflow %s: status=%s steps=%v, want %s %v", d.Info.ID, d.Info.Status, got, status, want)
	}
}
