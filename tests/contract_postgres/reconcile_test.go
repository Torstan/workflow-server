package contract_test

import (
	"context"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestReconcileWorkflowsSkipsLockedRow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	f := newReconcileRaceFixture(t, ctx)
	for _, wantID := range []string{f.w1, f.w2} {
		work := pull(t, ctx, f.worker, "worker-1", "work")
		if err := f.worker.Report(ctx, "worker-1", work, api.StepSucceeded, nil, ""); err != nil {
			t.Fatalf("report %s: %v", wantID, err)
		}
	}

	releaseW1 := f.lockW1()
	defer releaseW1()
	f.startMaint()

	eventually(t, func() bool {
		res, err := f.client.GetResult(ctx, f.w2)
		return err == nil && res.Status == api.WorkflowSucceeded
	})
}
