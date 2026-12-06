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

func TestCreateWorkflowRejectsInvalidDependencies(t *testing.T) {
	for _, tc := range []struct {
		name         string
		dependencies [][]int
		message      string
	}{
		{"cycle", [][]int{{1}, {2}, {0}}, "dependency cycle"},
		{"unknown_dependency", [][]int{{1}}, "unknown dependency step-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client, id, err := createDependencyGraph(t, ctx, tc.dependencies)
			if err == nil || !strings.Contains(err.Error(), tc.message) {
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
	svc := newClient(t).Workflow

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
