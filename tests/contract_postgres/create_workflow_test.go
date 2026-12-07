package contract_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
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

func TestDetailReturnsDAGDependenciesAndJoinPolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client := newClient(t)
	id, err := client.Create(ctx, workflow.CreateRequest{
		Type: "dag-detail", Version: 2, MaxConcurrency: 2, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
		Tasks: []workflow.TaskDefinition{
			{Key: "fetch", Type: "tp", Version: 1},
			{Key: "branch_b", Type: "tp", Version: 1, DependsOn: []string{"fetch"}},
			{Key: "branch_a", Type: "tp", Version: 1, DependsOn: []string{"fetch"}},
			{Key: "join", Type: "tp", Version: 1, DependsOn: []string{"branch_b", "branch_a"}, JoinPolicy: workflow.JoinPolicyAllSettled},
		},
	})
	if err != nil {
		t.Fatalf("create workflow: %v", err)
	}
	detail, err := client.Detail(ctx, id)
	if err != nil {
		t.Fatalf("Detail: %v", err)
	}
	if detail.Info.ID != id || detail.Info.Type != "dag-detail" || detail.Info.Version != 2 || detail.Info.Status != workflow.Running {
		t.Fatalf("detail.Info = %+v", detail.Info)
	}
	want := []struct {
		name       string
		status     workflow.Status
		dependsOn  []string
		joinPolicy workflow.JoinPolicy
	}{
		{"branch_a", workflow.Blocked, []string{"fetch"}, workflow.JoinPolicyAllSucceeded},
		{"branch_b", workflow.Blocked, []string{"fetch"}, workflow.JoinPolicyAllSucceeded},
		{"fetch", workflow.Ready, nil, workflow.JoinPolicyAllSucceeded},
		{"join", workflow.Blocked, []string{"branch_a", "branch_b"}, workflow.JoinPolicyAllSettled},
	}
	if len(detail.Steps) != len(want) {
		t.Fatalf("len(detail.Steps) = %d, want %d: %+v", len(detail.Steps), len(want), detail.Steps)
	}
	for i, w := range want {
		got := detail.Steps[i]
		if got.Name != w.name || got.Status != w.status || got.JoinPolicy != w.joinPolicy || !slices.Equal(got.DependsOn, w.dependsOn) {
			t.Fatalf("step[%d] = %+v, want name=%s status=%s deps=%v policy=%s", i, got, w.name, w.status, w.dependsOn, w.joinPolicy)
		}
		if w.dependsOn == nil && got.DependsOn != nil {
			t.Fatalf("root step %s DependsOn = %#v, want nil", got.Name, got.DependsOn)
		}
	}
}

func TestCreateWorkflowRejectsInvalidGraphsAndRollsBack(t *testing.T) {
	step := func(key string, deps ...string) workflow.TaskDefinition {
		return workflow.TaskDefinition{Key: key, Type: "tp", Version: 1, DependsOn: deps}
	}
	for _, tc := range []struct {
		name    string
		tasks   []workflow.TaskDefinition
		message string
	}{
		{"cycle", []workflow.TaskDefinition{step("s0", "s1"), step("s1", "s2"), step("s2", "s0")}, "dependency cycle"},
		{"unknown_dependency", []workflow.TaskDefinition{step("s0", "missing")}, "unknown dependency missing"},
		{"empty_task_key", []workflow.TaskDefinition{step("")}, ""},
		{"duplicate_task_key", []workflow.TaskDefinition{step("dup"), step("dup")}, ""},
		{"self_dependency", []workflow.TaskDefinition{step("k1", "k1")}, ""},
		{"duplicate_dependency", []workflow.TaskDefinition{step("k1"), step("k2", "k1", "k1")}, ""},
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
