package contract_test

import (
	"context"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestPullPrefersUnclaimedWorkflowAtSamePriority(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	older := submit(t, ctx, c, "contract.parallel")
	if first := pull(t, ctx, endpoints[0], "A", "peer"); first.WorkflowId != older {
		t.Fatalf("initial pull got workflow %s, want %s", first.WorkflowId, older)
	}
	entered(t, ctx, c, older, "retry", workflow.Ready)

	unclaimed := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, unclaimed, "retry", workflow.Ready)
	next, err := endpoints[1].Pull(ctx, "B", "retry", 1)
	if err != nil || next == nil || next.WorkflowId != unclaimed {
		t.Fatalf("pull with two ready candidates = %+v, %v, want unclaimed workflow %s", next, err, unclaimed)
	}
}

func TestPullPrefersHigherWorkflowPriority(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	mk := func(priority int) string {
		id, err := c.Create(ctx, workflow.CreateRequest{
			Type: "prio", Version: 1, Priority: priority, MaxConcurrency: 1, Timeout: time.Minute,
			Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
			Tasks: []workflow.TaskDefinition{{Key: "only", Type: "prio.work", Version: 1, MaxAttempts: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	lowID, highID := mk(1), mk(100)
	first := pull(t, ctx, endpoints[0], "w", "prio.work")
	second := pull(t, ctx, endpoints[1], "w", "prio.work")
	if first.WorkflowId != highID || second.WorkflowId != lowID {
		t.Fatalf("dispatch order = [%s, %s], want [%s, %s]", first.WorkflowId, second.WorkflowId, highID, lowID)
	}
}
