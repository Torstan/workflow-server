package contract_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestClaimTaskRollsBackSingleTransactionOnCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	f := newClaimRaceFixture(t, ctx)
	a := pull(t, ctx, f.worker, "A", "fetch_a")
	wantOut := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexA", Data: []byte("dep-payload")}
	if err := f.worker.Report(ctx, "A", a, workflow.Succeeded, &wantOut, ""); err != nil {
		t.Fatal(err)
	}
	entered(t, ctx, f.client, f.id, "C", workflow.Ready)
	f.stopMaintenance()

	// Block the single-transaction READY->WAITING update and forbid any 'infinity' lease write.
	releaseBlock := f.blockClaimUpdate(t, ctx)
	pullCtx, cancelPull := context.WithCancel(ctx)
	pullDone := make(chan error, 1)
	go func() {
		_, err := f.worker.Pull(pullCtx, "C", "merge", 1)
		pullDone <- err
	}()
	f.waitLockWaiterCount(t, ctx, 1)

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
	f.waitLockWaiterCount(t, ctx, 0)
	releaseBlock()

	// Without waiting for the 20s reclaim timeout or running maintenance, another worker must immediately claim C.
	var reclaimed *assignment
	eventually(t, func() bool {
		var err error
		reclaimed, err = f.worker.Pull(ctx, "B", "merge", 1)
		if err != nil {
			t.Fatal(err)
		}
		return reclaimed != nil
	})
	dep, ok := reclaimed.Dependencies["A"]
	if !ok || dep.Status != workflow.Succeeded || dep.Output == nil ||
		dep.Output.TypeURL != wantOut.TypeURL || !bytes.Equal(dep.Output.Data, wantOut.Data) {
		t.Fatalf("reclaimed assignment dependencies = %+v, want A output %+v", reclaimed.Dependencies, wantOut)
	}
	if err := f.checkInvariants(ctx); err != nil {
		t.Fatalf("storage invariants violated: %v", err)
	}
}
