package contract_test

import (
	"context"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestReconcileWorkflowsSkipsLockedRow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	f := newReconcileRaceFixture(t, ctx)
	var workW2 *assignment
	for range 2 {
		work := pull(t, ctx, f.worker, "worker-1", "work")
		if work.WorkflowID == f.w2 {
			w := work
			workW2 = &w
		}
	}
	if workW2 == nil {
		t.Fatalf("did not pull step for %s", f.w2)
	}

	releaseW1 := f.lockW1()
	defer releaseW1()
	if err := f.worker.Report(ctx, "worker-1", *workW2, workflow.Succeeded, nil, ""); err != nil {
		t.Fatalf("report %s while %s is locked: %v", f.w2, f.w1, err)
	}

	res, err := f.client.GetResult(ctx, f.w2)
	if err != nil || res.Status != workflow.Succeeded {
		t.Fatalf("GetResult(%s) = (%+v, %v), want SUCCEEDED without blocking on %s", f.w2, res, err, f.w1)
	}
}
