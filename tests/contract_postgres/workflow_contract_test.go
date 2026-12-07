package contract_test

import (
	"bytes"
	"context"
	"maps"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestWorkflowTimeoutReturnsFallback(t *testing.T) {
	c := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.timeout")
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == workflow.Failed
	})
	if r, err := c.GetResult(ctx, id); err != nil || r.Status != workflow.Failed || r.Output.TypeURL != "fallback" || !bytes.Equal(r.Output.Data, []byte("fallback")) {
		t.Fatalf("expired workflow result = %+v, err=%v", r, err)
	}
	assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{"slow": workflow.Cancelled})
	if _, err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	if r, err := c.GetResult(ctx, id); err != nil || r.Status != workflow.Failed {
		t.Fatalf("cancelling expired workflow changed result to %+v, err=%v", r, err)
	}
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
