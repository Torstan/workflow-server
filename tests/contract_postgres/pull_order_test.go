package contract_test

import (
	"context"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestPullOrdersSamePriorityFIFOAndStepPriority(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	older := submit(t, ctx, c, "contract.parallel")
	if first := pull(t, ctx, endpoints[0], "A", "peer"); first.WorkflowId != older {
		t.Fatalf("initial pull got workflow %s, want %s", first.WorkflowId, older)
	}
	entered(t, ctx, c, older, "retry", workflow.Ready)

	newer := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, newer, "retry", workflow.Ready)
	next, err := endpoints[1].Pull(ctx, "B", "retry", 1)
	if err != nil || next == nil || next.WorkflowId != older {
		t.Fatalf("pull with two same-priority ready workflows = %+v, %v, want older workflow %s (FIFO)", next, err, older)
	}

	stepOrderWF, err := c.Create(ctx, workflow.CreateRequest{
		Type: "step-prio", Version: 1, Priority: 50, MaxConcurrency: 2, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
		Tasks: []workflow.TaskDefinition{
			{Key: "low", Type: "step.work", Version: 1, Priority: 1, MaxAttempts: 1},
			{Key: "high", Type: "step.work", Version: 1, Priority: 10, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	firstStep := pull(t, ctx, endpoints[0], "A", "step.work")
	secondStep := pull(t, ctx, endpoints[1], "B", "step.work")
	if firstStep.WorkflowId != stepOrderWF || firstStep.StepName != "high" || secondStep.StepName != "low" {
		t.Fatalf("step dispatch order = [%s/%s, %s/%s], want [%s/high, %s/low]",
			firstStep.WorkflowId, firstStep.StepName, secondStep.WorkflowId, secondStep.StepName, stepOrderWF, stepOrderWF)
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
