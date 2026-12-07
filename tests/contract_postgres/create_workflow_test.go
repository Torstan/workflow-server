package contract_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"workflowmvp/workflow"
)

func TestCreateWorkflowWithConvergingDependencies(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Both steps in a layer depend on both steps in the previous layer.
	dependencies := make([][]int, 38)
	for i := 2; i < len(dependencies); i += 2 {
		prerequisites := []int{i - 2, i - 1}
		dependencies[i], dependencies[i+1] = prerequisites, prerequisites
	}
	client, id, err := createDependencyGraph(t, ctx, dependencies)
	if err != nil || id == "" {
		t.Fatalf("create converging DAG: id=%q err=%v", id, err)
	}
	detail, err := client.Detail(ctx, id)
	if err != nil || detail.Info.ID != id || detail.Info.Status != workflow.Running || len(detail.Steps) != len(dependencies) {
		t.Fatalf("created workflow detail = %+v, err=%v", detail, err)
	}
}

func TestCreateWorkflowRejectsInvalidGraphsAndRollsBack(t *testing.T) {
	for _, tc := range []struct {
		name    string
		tasks   []workflow.TaskDefinition
		message string
	}{
		{
			name:    "cycle",
			tasks:   []workflow.TaskDefinition{{Key: "s0", Type: "tp", Version: 1, DependsOn: []string{"s1"}}, {Key: "s1", Type: "tp", Version: 1, DependsOn: []string{"s2"}}, {Key: "s2", Type: "tp", Version: 1, DependsOn: []string{"s0"}}},
			message: "dependency cycle",
		},
		{
			name:    "unknown_dependency",
			tasks:   []workflow.TaskDefinition{{Key: "s0", Type: "tp", Version: 1, DependsOn: []string{"missing"}}},
			message: "unknown dependency missing",
		},
		{
			name:  "empty_task_key",
			tasks: []workflow.TaskDefinition{{Key: "", Type: "tp", Version: 1}},
		},
		{
			name:  "duplicate_task_key",
			tasks: []workflow.TaskDefinition{{Key: "dup", Type: "tp", Version: 1}, {Key: "dup", Type: "tp", Version: 1}},
		},
		{
			name:  "self_dependency",
			tasks: []workflow.TaskDefinition{{Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"k1"}}},
		},
		{
			name:  "duplicate_dependency",
			tasks: []workflow.TaskDefinition{{Key: "k1", Type: "tp", Version: 1}, {Key: "k2", Type: "tp", Version: 1, DependsOn: []string{"k1", "k1"}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client := newClient(t)
			id, err := client.Create(ctx, workflow.CreateRequest{
				Type: "invalid-dag", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
				Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
				Tasks: tc.tasks,
			})
			if err == nil || (tc.message != "" && !strings.Contains(err.Error(), tc.message)) {
				t.Fatalf("create invalid DAG: id=%q err=%v, want error containing %q", id, err, tc.message)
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
	_, err := svc.Get(ctx, "missing-workflow-id")
	check("Get", err)
	_, err = svc.GetResult(ctx, "missing-workflow-id")
	check("GetResult", err)
	_, err = svc.Detail(ctx, "missing-workflow-id")
	check("Detail", err)
	if cancelled, err := svc.Cancel(ctx, "missing-workflow-id"); cancelled {
		t.Fatalf("Cancel returned cancelled=true for unknown workflow")
	} else {
		check("Cancel", err)
	}
}
