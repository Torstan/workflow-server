package contract_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestParallelMergeAllSucceeded(t *testing.T) {
	t.Run("merges_both_outputs_and_preserves_workflow_input", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: false, maxConcurrency: 2})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		wantInput := mergeWorkflowInput()
		for _, work := range []assignment{a, b} {
			if work.WorkflowID != id || work.WorkflowInput.TypeURL != wantInput.TypeURL ||
				!bytes.Equal(work.WorkflowInput.Data, wantInput.Data) || len(work.Dependencies) != 0 {
				t.Fatalf("root assignment = %+v, want workflow input %+v and no dependencies", work, wantInput)
			}
		}
		if got, err := worker.Pull(ctx, "C", "merge", 1); err != nil || got != nil {
			t.Fatalf("merge pulled before prerequisites completed: got %+v, err=%v", got, err)
		}

		// Arbitrary binary payloads simulate unregistered protobuf outputs passed through verbatim.
		outA := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexA", Data: []byte{0x0a, 0x03, 'a', 'b', 'c', 0x12, 0x02, 0x08, 0x2a}}
		outB := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexB", Data: []byte{0x0a, 0x02, 'x', 'y', 0x1a, 0x04, 0x01, 0x02, 0x03, 0x04}}
		if err := worker.Report(ctx, "A", a, workflow.Succeeded, &outA, ""); err != nil {
			t.Fatal(err)
		}
		if got, err := worker.Pull(ctx, "C", "merge", 1); err != nil || got != nil {
			t.Fatalf("merge pulled while B is still running: got %+v, err=%v", got, err)
		}
		if err := worker.Report(ctx, "B", b, workflow.Succeeded, &outB, ""); err != nil {
			t.Fatal(err)
		}

		merge := pull(t, ctx, worker, "C", "merge")
		if merge.WorkflowID != id || merge.StepName != "C" ||
			merge.WorkflowInput.TypeURL != wantInput.TypeURL || !bytes.Equal(merge.WorkflowInput.Data, wantInput.Data) {
			t.Fatalf("merge assignment = %+v, want workflow input %+v", merge, wantInput)
		}
		assertDependency(t, merge.Dependencies, "A", workflow.Succeeded, &outA, "")
		assertDependency(t, merge.Dependencies, "B", workflow.Succeeded, &outB, "")

		merged := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Merged", Data: []byte("merged-ab")}
		if err := worker.Report(ctx, "C", merge, workflow.Succeeded, &merged, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			r, err := c.GetResult(ctx, id)
			return err == nil && r.Status == workflow.Succeeded && r.Output.TypeURL == merged.TypeURL && bytes.Equal(r.Output.Data, merged.Data)
		})
		assertSteps(t, ctx, c, id, workflow.Succeeded, map[string]workflow.Status{
			"A": workflow.Succeeded, "B": workflow.Succeeded, "C": workflow.Succeeded,
		})
	})

	t.Run("fails_fast_when_branch_fails", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: false, maxConcurrency: 2})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		entered(t, ctx, c, id, "B", workflow.Running)

		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "a boom"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{
			"A": workflow.Failed, "B": workflow.Cancelled, "C": workflow.Cancelled,
		})
	})
}

func TestParallelMergeAllSettled(t *testing.T) {
	t.Run("degraded_merge_and_slot_release", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// MaxConcurrency=1 verifies A's handled failure releases the slot for B,
		// while idempotent/conflicting failure receipts stay intact.
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: true, maxConcurrency: 1})

		a := pull(t, ctx, worker, "A", "fetch_a")
		if got, err := worker.Pull(ctx, "B", "fetch_b", 1); err != nil || got != nil {
			t.Fatalf("B pulled while single slot held by A: %+v, %v", got, err)
		}
		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "upstream a failed"); err != nil {
			t.Fatal(err)
		}
		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "upstream a failed"); err != nil {
			t.Fatalf("idempotent replay of handled failure: %v", err)
		}
		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "different error"); !errors.Is(err, errResultConflict) {
			t.Fatalf("conflicting replay of handled failure: got %v, want errResultConflict", err)
		}

		b := pull(t, ctx, worker, "B", "fetch_b")
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		assertSteps(t, ctx, c, id, workflow.Running, map[string]workflow.Status{
			"A": workflow.Failed, "B": workflow.Running, "C": workflow.Blocked,
		})

		outB := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexB", Data: []byte("only-b")}
		if err := worker.Report(ctx, "B", b, workflow.Succeeded, &outB, ""); err != nil {
			t.Fatal(err)
		}
		merge := pull(t, ctx, worker, "C", "merge")
		assertDependency(t, merge.Dependencies, "A", workflow.Failed, nil, "upstream a failed")
		assertDependency(t, merge.Dependencies, "B", workflow.Succeeded, &outB, "")

		degraded := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Merged", Data: []byte("degraded-b")}
		if err := worker.Report(ctx, "C", merge, workflow.Succeeded, &degraded, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			r, err := c.GetResult(ctx, id)
			return err == nil && r.Status == workflow.Succeeded && r.Output.TypeURL == degraded.TypeURL && bytes.Equal(r.Output.Data, degraded.Data)
		})
		assertSteps(t, ctx, c, id, workflow.Succeeded, map[string]workflow.Status{
			"A": workflow.Failed, "B": workflow.Succeeded, "C": workflow.Succeeded,
		})
	})

	t.Run("both_branches_fail_and_merge_fails_workflow", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: true, maxConcurrency: 2})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "a err"); err != nil {
			t.Fatal(err)
		}
		// B must remain running and not cancelled after A fails under ALL_SETTLED.
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("B cancelled after A failed under ALL_SETTLED: lost=%v err=%v", lost, err)
		}
		if err := worker.Report(ctx, "B", b, workflow.Failed, nil, "b err"); err != nil {
			t.Fatal(err)
		}
		merge := pull(t, ctx, worker, "C", "merge")
		assertDependency(t, merge.Dependencies, "A", workflow.Failed, nil, "a err")
		assertDependency(t, merge.Dependencies, "B", workflow.Failed, nil, "b err")
		if err := worker.Report(ctx, "C", merge, workflow.Failed, nil, "both branches failed"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{
			"A": workflow.Failed, "B": workflow.Failed, "C": workflow.Failed,
		})
	})

	t.Run("mixed_downstream_fails_fast", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: true, maxConcurrency: 2, strictChildOnA: true})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		entered(t, ctx, c, id, "B", workflow.Running)

		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "a failed"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{
			"A": workflow.Failed, "B": workflow.Cancelled, "C": workflow.Cancelled, "D": workflow.Cancelled,
		})
	})
}

func assertDependency(t *testing.T, deps map[string]depOutcome, key string, status workflow.Status, output *workflow.ProtoEnvelope, message string) {
	t.Helper()
	got, ok := deps[key]
	if !ok {
		t.Fatalf("missing dependency %q in %+v", key, deps)
	}
	if got.Status != status || got.ErrorMessage != message {
		t.Fatalf("dependency %q = %+v, want status=%s message=%q", key, got, status, message)
	}
	if output == nil {
		if got.Output != nil {
			t.Fatalf("dependency %q output = %+v, want nil", key, got.Output)
		}
		return
	}
	if got.Output == nil || got.Output.TypeURL != output.TypeURL || !bytes.Equal(got.Output.Data, output.Data) {
		t.Fatalf("dependency %q output = %+v, want %+v", key, got.Output, output)
	}
}
