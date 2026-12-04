package contract_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestParallelMergeAllSucceeded(t *testing.T) {
	t.Run("merges_both_outputs_and_preserves_workflow_input", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: false, maxConcurrency: 2})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		wantInput := mergeWorkflowInput()
		for _, work := range []api.Assignment{a, b} {
			if work.WorkflowID != id || work.WorkflowInput.TypeURL != wantInput.TypeURL ||
				!bytes.Equal(work.WorkflowInput.Data, wantInput.Data) || len(work.Dependencies) != 0 {
				t.Fatalf("root assignment = %+v, want workflow input %+v and no dependencies", work, wantInput)
			}
		}
		if got, err := worker.Pull(ctx, "C", "merge", 1); err != nil || got != nil {
			t.Fatalf("merge pulled before prerequisites completed: got %+v, err=%v", got, err)
		}

		// Arbitrary binary payloads simulate complex nested/repeated/map protobuf outputs
		// that Scheduler must pass through verbatim without decoding or registering types.
		outA := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexA", Data: []byte{0x0a, 0x03, 'a', 'b', 'c', 0x12, 0x02, 0x08, 0x2a}}
		outB := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexB", Data: []byte{0x0a, 0x02, 'x', 'y', 0x1a, 0x04, 0x01, 0x02, 0x03, 0x04}}
		if err := worker.Report(ctx, "A", a, api.StepSucceeded, &outA, ""); err != nil {
			t.Fatal(err)
		}
		if got, err := worker.Pull(ctx, "C", "merge", 1); err != nil || got != nil {
			t.Fatalf("merge pulled while B is still running: got %+v, err=%v", got, err)
		}
		if err := worker.Report(ctx, "B", b, api.StepSucceeded, &outB, ""); err != nil {
			t.Fatal(err)
		}

		merge := pull(t, ctx, worker, "C", "merge")
		if merge.WorkflowID != id || merge.StepName != "C" ||
			merge.WorkflowInput.TypeURL != wantInput.TypeURL || !bytes.Equal(merge.WorkflowInput.Data, wantInput.Data) {
			t.Fatalf("merge assignment = %+v, want workflow input %+v", merge, wantInput)
		}
		assertDependency(t, merge.Dependencies, "A", api.StepSucceeded, &outA, "")
		assertDependency(t, merge.Dependencies, "B", api.StepSucceeded, &outB, "")

		merged := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Merged", Data: []byte("merged-ab")}
		if err := worker.Report(ctx, "C", merge, api.StepSucceeded, &merged, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			r, err := c.GetResult(ctx, id)
			return err == nil && r.Status == api.WorkflowSucceeded
		})
		res, err := c.GetResult(ctx, id)
		if err != nil || res.Status != api.WorkflowSucceeded || res.Output.TypeURL != merged.TypeURL || !bytes.Equal(res.Output.Data, merged.Data) {
			t.Fatalf("workflow result = %+v, err=%v, want %+v", res, err, merged)
		}
		assertSteps(t, ctx, c, id, api.WorkflowSucceeded, map[string]api.StepStatus{
			"A": api.StepSucceeded, "B": api.StepSucceeded, "C": api.StepSucceeded,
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
		entered(t, ctx, c, id, "B", api.StepRunning)

		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "a boom"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, api.WorkflowFailed, map[string]api.StepStatus{
			"A": api.StepFailed, "B": api.StepCancelled, "C": api.StepCancelled,
		})
	})
}

func TestParallelMergeAllSettled(t *testing.T) {
	t.Run("a_fails_b_succeeds_degraded_merge", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: true, maxConcurrency: 2})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		entered(t, ctx, c, id, "B", api.StepRunning)

		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "upstream a failed"); err != nil {
			t.Fatal(err)
		}
		// Replay of the accepted failure receipt stays idempotent while conflicting reports fail.
		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "upstream a failed"); err != nil {
			t.Fatalf("idempotent replay of handled failure: %v", err)
		}
		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "different error"); !errors.Is(err, api.ErrResultConflict) {
			t.Fatalf("conflicting replay of handled failure: got %v, want ErrResultConflict", err)
		}
		// B must stay RUNNING and receive no cancellation from Heartbeat.
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionID); err != nil || len(lost) != 0 {
			t.Fatalf("B cancelled after A failed under ALL_SETTLED: lost=%v err=%v", lost, err)
		}
		assertSteps(t, ctx, c, id, api.WorkflowRunning, map[string]api.StepStatus{
			"A": api.StepFailed, "B": api.StepRunning, "C": api.StepBlocked,
		})

		outB := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexB", Data: []byte("only-b")}
		if err := worker.Report(ctx, "B", b, api.StepSucceeded, &outB, ""); err != nil {
			t.Fatal(err)
		}

		merge := pull(t, ctx, worker, "C", "merge")
		assertDependency(t, merge.Dependencies, "A", api.StepFailed, nil, "upstream a failed")
		assertDependency(t, merge.Dependencies, "B", api.StepSucceeded, &outB, "")

		degraded := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Merged", Data: []byte("degraded-b")}
		if err := worker.Report(ctx, "C", merge, api.StepSucceeded, &degraded, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			r, err := c.GetResult(ctx, id)
			return err == nil && r.Status == api.WorkflowSucceeded
		})
		res, err := c.GetResult(ctx, id)
		if err != nil || res.Status != api.WorkflowSucceeded || res.Output.TypeURL != degraded.TypeURL || !bytes.Equal(res.Output.Data, degraded.Data) {
			t.Fatalf("degraded workflow result = %+v, err=%v, want %+v", res, err, degraded)
		}
		assertSteps(t, ctx, c, id, api.WorkflowSucceeded, map[string]api.StepStatus{
			"A": api.StepFailed, "B": api.StepSucceeded, "C": api.StepSucceeded,
		})
	})

	t.Run("failed_branch_releases_workflow_slot", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: true, maxConcurrency: 1})

		a := pull(t, ctx, worker, "A", "fetch_a")
		if got, err := worker.Pull(ctx, "B", "fetch_b", 1); err != nil || got != nil {
			t.Fatalf("B pulled while single workflow slot is held by A: got %+v, err=%v", got, err)
		}
		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "a failed"); err != nil {
			t.Fatal(err)
		}
		// Slot must be returned so B can now run.
		b := pull(t, ctx, worker, "B", "fetch_b")
		outB := api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexB", Data: []byte("b-ok")}
		if err := worker.Report(ctx, "B", b, api.StepSucceeded, &outB, ""); err != nil {
			t.Fatal(err)
		}
		merge := pull(t, ctx, worker, "C", "merge")
		assertDependency(t, merge.Dependencies, "A", api.StepFailed, nil, "a failed")
		assertDependency(t, merge.Dependencies, "B", api.StepSucceeded, &outB, "")
		if err := worker.Report(ctx, "C", merge, api.StepSucceeded, &outB, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			r, err := c.GetResult(ctx, id)
			return err == nil && r.Status == api.WorkflowSucceeded
		})
	})

	t.Run("both_branches_fail_and_merge_fails_workflow", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, mergeSpec{allSettled: true, maxConcurrency: 2})

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "a err"); err != nil {
			t.Fatal(err)
		}
		if err := worker.Report(ctx, "B", b, api.StepFailed, nil, "b err"); err != nil {
			t.Fatal(err)
		}
		merge := pull(t, ctx, worker, "C", "merge")
		assertDependency(t, merge.Dependencies, "A", api.StepFailed, nil, "a err")
		assertDependency(t, merge.Dependencies, "B", api.StepFailed, nil, "b err")
		if err := worker.Report(ctx, "C", merge, api.StepFailed, nil, "both branches failed"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, api.WorkflowFailed, map[string]api.StepStatus{
			"A": api.StepFailed, "B": api.StepFailed, "C": api.StepFailed,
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
		entered(t, ctx, c, id, "B", api.StepRunning)

		if err := worker.Report(ctx, "A", a, api.StepFailed, nil, "a failed"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, api.WorkflowFailed, map[string]api.StepStatus{
			"A": api.StepFailed, "B": api.StepCancelled, "C": api.StepCancelled, "D": api.StepCancelled,
		})
	})
}

func TestCreateRejectsInvalidJoinPolicy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := createInvalidJoinPolicyWorkflow(t, ctx, "ANY_OF"); err == nil {
		t.Fatal("Create accepted unsupported join policy ANY_OF")
	}
}

func assertDependency(t *testing.T, deps map[string]api.DependencyOutcome, key string, status api.StepStatus, output *api.ProtoEnvelope, message string) {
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
