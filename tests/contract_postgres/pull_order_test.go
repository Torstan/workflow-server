package contract_test

import (
	"context"
	"testing"
	"time"

	"workflow-server/workflow"
)

func TestPullOrderingAndQuotaSkip(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// 1. Same-priority workflows dispatch FIFO, and within a workflow higher step priority runs first.
	older := submit(t, ctx, c, "contract.parallel")
	if first := pull(t, ctx, endpoints[0], "A", "peer"); first.WorkflowId != older {
		t.Fatalf("initial pull got workflow %s, want %s", first.WorkflowId, older)
	}
	newer := submit(t, ctx, c, "contract.parallel")
	if next, err := endpoints[1].Pull(ctx, "B", "retry", 1); err != nil || next == nil || next.WorkflowId != older {
		t.Fatalf("same-priority FIFO pull = (%+v, %v), want older %s (not %s)", next, err, older, newer)
	}

	// 2. Higher workflow priority wins, and when its max_concurrency is full, Pull skips to lower priority.
	mk := func(priority int, tasks ...workflow.TaskDefinition) string {
		id, err := c.Create(ctx, workflow.CreateRequest{
			Type: "prio", Version: 1, Priority: priority, MaxConcurrency: 1, Timeout: time.Minute,
			Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
			Tasks: tasks,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	lowID := mk(1, workflow.TaskDefinition{Key: "only", Type: "prio.work", Version: 1, MaxAttempts: 1})
	highID := mk(100,
		workflow.TaskDefinition{Key: "low", Type: "prio.work", Version: 1, Priority: 1, MaxAttempts: 1},
		workflow.TaskDefinition{Key: "high", Type: "prio.work", Version: 1, Priority: 10, MaxAttempts: 1},
	)
	first := pull(t, ctx, endpoints[0], "w", "prio.work")
	second := pull(t, ctx, endpoints[1], "w", "prio.work")
	if first.WorkflowId != highID || first.StepName != "high" || second.WorkflowId != lowID || second.StepName != "only" {
		t.Fatalf("dispatch = [%s/%s, %s/%s], want [%s/high, %s/only]",
			first.WorkflowId, first.StepName, second.WorkflowId, second.StepName, highID, lowID)
	}
}
