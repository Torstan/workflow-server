package contract_test

import (
	"context"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestPullPrefersUnclaimedWorkflowAtSamePriority(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	older := submit(t, ctx, c, "contract.parallel")
	if first := pull(t, ctx, endpoints[0], "A", "peer"); first.WorkflowID != older {
		t.Fatalf("initial pull got workflow %s, want %s", first.WorkflowID, older)
	}
	entered(t, ctx, c, older, "retry", api.StepReady)

	unclaimed := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, unclaimed, "retry", api.StepReady)
	next, err := endpoints[1].Pull(ctx, "B", "retry", 1)
	if err != nil || next == nil || next.WorkflowID != unclaimed {
		t.Fatalf("pull with two ready candidates = %+v, %v, want unclaimed workflow %s", next, err, unclaimed)
	}
}
