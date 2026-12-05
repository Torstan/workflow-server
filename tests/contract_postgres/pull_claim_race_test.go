package contract_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestClaimTaskReleasesUnsentReservationWhenCancelledBeforeLeaseUpdate(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	f := newClaimRaceFixture(t, ctx)
	a := pull(t, ctx, f.worker, "A", "fetch_a")
	wantOut := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexA", Data: []byte("dep-payload")}
	if err := f.worker.Report(ctx, "A", a, api.StepSucceeded, &wantOut, ""); err != nil {
		t.Fatal(err)
	}
	entered(t, ctx, f.client, f.id, "C", api.StepReady)
	f.stopMaintenance()

	// Block Tx2 (finite lease activation) after Tx1 has committed 'infinity' reservation.
	releaseBlock := f.blockLeaseActivation(t, ctx)
	pullCtx, cancelPull := context.WithCancel(ctx)
	pullDone := make(chan error, 1)
	go func() {
		_, err := f.worker.Pull(pullCtx, "C", "merge", 1)
		pullDone <- err
	}()
	f.waitLockWaiterCount(t, ctx, 1)

	// Cancel Pull while Tx2 is still blocked (assigned == nil), then release the advisory lock
	// so ReleaseUnsent can immediately clear the unsent reservation.
	cancelPull()
	select {
	case err := <-pullDone:
		if err == nil {
			releaseBlock()
			t.Fatal("expected cancelled pull to fail")
		}
	case <-ctx.Done():
		releaseBlock()
		t.Fatal(ctx.Err())
	}
	releaseBlock()

	// Without waiting for the 20s reclaim timeout, another worker must immediately claim C.
	var reclaimed *api.Assignment
	eventually(t, func() bool {
		var err error
		reclaimed, err = f.worker.Pull(ctx, "B", "merge", 1)
		if err != nil {
			t.Fatal(err)
		}
		return reclaimed != nil
	})
	dep, ok := reclaimed.Dependencies["A"]
	if !ok || dep.Status != api.StepSucceeded || dep.Output == nil ||
		dep.Output.TypeURL != wantOut.TypeURL || !bytes.Equal(dep.Output.Data, wantOut.Data) {
		t.Fatalf("reclaimed assignment dependencies = %+v, want A output %+v", reclaimed.Dependencies, wantOut)
	}
}
