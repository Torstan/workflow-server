package contract_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"workflow-server/workflow"
)

func TestCreateWorkflowWithConvergingDependencies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Both steps in a layer depend on both steps in the previous layer.
	tasks := make([]workflow.TaskDefinition, 38)
	for i := range tasks {
		tasks[i] = workflow.TaskDefinition{Key: fmt.Sprintf("step-%d", i), Type: "prepare", Version: 1}
		if i >= 2 {
			base := (i/2 - 1) * 2
			tasks[i].DependsOn = []string{fmt.Sprintf("step-%d", base), fmt.Sprintf("step-%d", base+1)}
		}
	}
	client := newClient(t)
	id, err := client.Create(ctx, workflow.CreateRequest{
		Type: "dependency-graph", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"}, Tasks: tasks,
	})
	if err != nil || id == "" {
		t.Fatalf("create converging DAG: id=%q err=%v", id, err)
	}
	detail, err := client.Detail(ctx, id)
	if err != nil || detail.Info.ID != id || detail.Info.Status != workflow.Running || len(detail.Steps) != len(tasks) {
		t.Fatalf("created workflow detail = %+v, err=%v", detail, err)
	}
}

func TestCreateWorkflowRejectsInvalidGraphsAndRollsBack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := newClient(t)
	step := func(key string, deps ...string) workflow.TaskDefinition {
		return workflow.TaskDefinition{Key: key, Type: "tp", Version: 1, DependsOn: deps}
	}
	for _, tc := range []struct {
		name  string
		tasks []workflow.TaskDefinition
	}{
		{"cycle", []workflow.TaskDefinition{step("s0", "s1"), step("s1", "s2"), step("s2", "s0")}},
		{"unknown_dependency", []workflow.TaskDefinition{step("s0", "missing")}},
		{"empty_task_key", []workflow.TaskDefinition{step("")}},
		{"duplicate_task_key", []workflow.TaskDefinition{step("dup"), step("dup")}},
		{"self_dependency", []workflow.TaskDefinition{step("k1", "k1")}},
		{"duplicate_dependency", []workflow.TaskDefinition{step("k1"), step("k2", "k1", "k1")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := client.Create(ctx, workflow.CreateRequest{
				Type: "invalid-dag", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
				Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
				Tasks: tc.tasks,
			})
			if !errors.Is(err, workflow.ErrInvalidWorkflow) {
				t.Fatalf("create invalid DAG: id=%q err=%v, want ErrInvalidWorkflow", id, err)
			}
			if id != "" {
				if _, err := client.GetResult(ctx, id); !errors.Is(err, workflow.ErrWorkflowNotFound) {
					t.Fatalf("lookup after rejected DAG: got %v, want workflow not found", err)
				}
			}
		})
	}
}

func TestUnknownWorkflowReturnsNotFoundWithoutDriverError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	svc := newClient(t)
	check := func(op string, err error) {
		t.Helper()
		if !errors.Is(err, workflow.ErrWorkflowNotFound) || errors.Is(err, pgx.ErrNoRows) {
			t.Fatalf("%s error = %v, want ErrWorkflowNotFound without pgx.ErrNoRows", op, err)
		}
	}
	for op, err := range map[string]error{
		"Get":       func() error { _, err := svc.Get(ctx, "missing-workflow-id"); return err }(),
		"GetResult": func() error { _, err := svc.GetResult(ctx, "missing-workflow-id"); return err }(),
		"Detail":    func() error { _, err := svc.Detail(ctx, "missing-workflow-id"); return err }(),
	} {
		check(op, err)
	}
	if cancelled, err := svc.Cancel(ctx, "missing-workflow-id"); cancelled {
		t.Fatalf("Cancel returned cancelled=true for unknown workflow")
	} else {
		check("Cancel", err)
	}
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
