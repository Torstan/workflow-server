package contract_test

import (
	"context"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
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
	detail, err := client.GetWorkflow(ctx, id)
	if err != nil || detail.ID != id || detail.Status != api.WorkflowRunning || len(detail.Steps) != len(dependencies) {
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
			if id == "" || err == nil || err.Error() != tc.message {
				t.Fatalf("create invalid DAG: id=%q err=%v, want %q", id, err, tc.message)
			}
			if _, err := client.GetResult(ctx, id); !isWorkflowNotFound(err) {
				t.Fatalf("lookup after rejected DAG: got %v, want workflow not found", err)
			}
		})
	}
}
