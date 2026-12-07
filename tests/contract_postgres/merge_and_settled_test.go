package contract_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
)

func mergeWorkflowInput() workflow.ProtoEnvelope {
	return workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.WorkflowInput", Data: []byte("wf-seed")}
}

func mergeWorkflow(t *testing.T, ctx context.Context, allSettled bool, maxConcurrency int, strictChildOnA bool) (*pgDriver, workerEndpoint, string) {
	t.Helper()
	d, ep := newWorkers(t)
	policy := workflow.JoinPolicyAllSucceeded
	if allSettled {
		policy = workflow.JoinPolicyAllSettled
	}
	tasks := []workflow.TaskDefinition{
		{Key: "A", Type: "fetch_a", Version: 1, MaxAttempts: 1},
		{Key: "B", Type: "fetch_b", Version: 1, MaxAttempts: 1},
		{Key: "C", Type: "merge", Version: 1, DependsOn: []string{"B", "A"}, JoinPolicy: policy, MaxAttempts: 1},
	}
	if strictChildOnA {
		tasks = append(tasks, workflow.TaskDefinition{Key: "D", Type: "strict_d", Version: 1, DependsOn: []string{"A"}, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 1})
	}
	id, err := d.Create(ctx, workflow.CreateRequest{
		Type: "merge", Version: 1, MaxConcurrency: maxConcurrency, Timeout: time.Minute,
		Input: mergeWorkflowInput(), ResultTaskKey: "C", Tasks: tasks,
	})
	if err != nil {
		t.Fatal(err)
	}
	return d, ep[0], id
}

func TestParallelMergeAllSucceeded(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, worker, id := mergeWorkflow(t, ctx, false, 2, false)

	a := pull(t, ctx, worker, "A", "fetch_a")
	b := pull(t, ctx, worker, "B", "fetch_b")
	wantInput := mergeWorkflowInput()
	for _, work := range []*pb.AssignedTask{a, b} {
		if work.WorkflowId != id || work.GetWorkflowInput().GetTypeUrl() != wantInput.TypeURL ||
			!bytes.Equal(work.GetWorkflowInput().GetValue(), wantInput.Data) || len(work.GetDependencies()) != 0 {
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
	if merge.WorkflowId != id || merge.StepName != "C" ||
		merge.GetWorkflowInput().GetTypeUrl() != wantInput.TypeURL || !bytes.Equal(merge.GetWorkflowInput().GetValue(), wantInput.Data) {
		t.Fatalf("merge assignment = %+v, want workflow input %+v", merge, wantInput)
	}
	assertDependency(t, merge.GetDependencies(), "A", pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, &outA, "")
	assertDependency(t, merge.GetDependencies(), "B", pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, &outB, "")

	merged := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Merged", Data: []byte("merged-ab")}
	if err := worker.Report(ctx, "C", merge, workflow.Succeeded, &merged, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == workflow.Succeeded && r.Output.TypeURL == merged.TypeURL && bytes.Equal(r.Output.Data, merged.Data)
	})
	assertSteps(t, ctx, c, id, workflow.Succeeded, map[string]workflow.Status{"A": workflow.Succeeded, "B": workflow.Succeeded, "C": workflow.Succeeded})
}

func TestConcurrentBranchCompletionsPromoteJoin(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	c, ep := newWorkers(t)
	for round := range 20 {
		id, err := c.Create(ctx, workflow.CreateRequest{
			Type: "diamond", Version: 1, MaxConcurrency: 2, Timeout: time.Minute,
			Input: mergeWorkflowInput(), ResultTaskKey: "join",
			Tasks: []workflow.TaskDefinition{
				{Key: "left", Type: "d-branch", Version: 1, MaxAttempts: 1},
				{Key: "right", Type: "d-branch", Version: 1, MaxAttempts: 1},
				{Key: "join", Type: "d-join", Version: 1, DependsOn: []string{"left", "right"}, MaxAttempts: 1},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		a1, a2 := pull(t, ctx, ep[0], "w", "d-branch"), pull(t, ctx, ep[1], "w", "d-branch")
		gate := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, 2)
		for i, job := range []*pb.AssignedTask{a1, a2} {
			wg.Add(1)
			go func(idx int, job *pb.AssignedTask) {
				defer wg.Done()
				<-gate
				out := &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Out", Data: []byte(job.StepName)}
				if err := ep[idx].Report(ctx, "w", job, workflow.Succeeded, out, ""); err != nil {
					errs <- err
				}
			}(i, job)
		}
		close(gate)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("round %d branch report: %v", round, err)
		}
		join, err := ep[0].Pull(ctx, "w", "d-join", 1)
		if err != nil || join == nil || join.WorkflowId != id {
			t.Fatalf("round %d join not promoted after concurrent branches: (%+v, %v)", round, join, err)
		}
		out := &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Out", Data: []byte("joined")}
		if err := ep[1].Report(ctx, "w", join, workflow.Succeeded, out, ""); err != nil {
			t.Fatalf("round %d join report: %v", round, err)
		}
	}
}

func TestParallelMergeAllSettled(t *testing.T) {
	t.Run("degraded_merge_and_slot_release", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, true, 1, false)
		detail, err := c.Detail(ctx, id)
		if err != nil || len(detail.Steps) != 3 || detail.Steps[0].DependsOn != nil ||
			detail.Steps[2].Name != "C" || detail.Steps[2].JoinPolicy != workflow.JoinPolicyAllSettled ||
			!slices.Equal(detail.Steps[2].DependsOn, []string{"A", "B"}) {
			t.Fatalf("initial merge detail = (%+v, %v), want sorted DependsOn [A B] and ALL_SETTLED", detail, err)
		}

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
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionId); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		assertSteps(t, ctx, c, id, workflow.Running, map[string]workflow.Status{"A": workflow.Failed, "B": workflow.Running, "C": workflow.Blocked})

		outB := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.ComplexB", Data: []byte("only-b")}
		if err := worker.Report(ctx, "B", b, workflow.Succeeded, &outB, ""); err != nil {
			t.Fatal(err)
		}
		merge := pull(t, ctx, worker, "C", "merge")
		assertDependency(t, merge.GetDependencies(), "A", pb.CompletionStatus_COMPLETION_STATUS_FAILED, nil, "upstream a failed")
		assertDependency(t, merge.GetDependencies(), "B", pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, &outB, "")

		degraded := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Merged", Data: []byte("degraded-b")}
		if err := worker.Report(ctx, "C", merge, workflow.Succeeded, &degraded, ""); err != nil {
			t.Fatal(err)
		}
		eventually(t, func() bool {
			r, err := c.GetResult(ctx, id)
			return err == nil && r.Status == workflow.Succeeded && r.Output.TypeURL == degraded.TypeURL && bytes.Equal(r.Output.Data, degraded.Data)
		})
		assertSteps(t, ctx, c, id, workflow.Succeeded, map[string]workflow.Status{"A": workflow.Failed, "B": workflow.Succeeded, "C": workflow.Succeeded})
		finalDetail, err := c.Detail(ctx, id)
		if err != nil {
			t.Fatalf("final detail: %v", err)
		}
		gotSteps := make(map[string]workflow.Step, len(finalDetail.Steps))
		for _, s := range finalDetail.Steps {
			gotSteps[s.Name] = s
		}
		if aStep := gotSteps["A"]; aStep.Message != "upstream a failed" || aStep.Output.TypeURL != "" || len(aStep.Output.Data) != 0 {
			t.Fatalf("failed step A detail = %+v, want error message and empty output", aStep)
		}
		if bStep := gotSteps["B"]; bStep.Message != "" || bStep.Output.TypeURL != outB.TypeURL || !bytes.Equal(bStep.Output.Data, outB.Data) {
			t.Fatalf("succeeded step B detail = %+v, want output %+v", bStep, outB)
		}
		if cStep := gotSteps["C"]; cStep.Message != "" || cStep.Output.TypeURL != degraded.TypeURL || !bytes.Equal(cStep.Output.Data, degraded.Data) {
			t.Fatalf("succeeded step C detail = %+v, want output %+v", cStep, degraded)
		}
	})

	t.Run("mixed_downstream_fails_fast", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, worker, id := mergeWorkflow(t, ctx, true, 2, true)

		a := pull(t, ctx, worker, "A", "fetch_a")
		b := pull(t, ctx, worker, "B", "fetch_b")
		if lost, err := worker.Heartbeat(ctx, "B", b.ExecutionId); err != nil || len(lost) != 0 {
			t.Fatalf("confirm B: lost=%v err=%v", lost, err)
		}
		entered(t, ctx, c, id, "B", workflow.Running)
		if err := worker.Report(ctx, "A", a, workflow.Failed, nil, "a failed"); err != nil {
			t.Fatal(err)
		}
		assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{"A": workflow.Failed, "B": workflow.Cancelled, "C": workflow.Cancelled, "D": workflow.Cancelled})
	})
}

func assertDependency(t *testing.T, deps map[string]*pb.StepOutcome, key string, status pb.CompletionStatus, output *workflow.ProtoEnvelope, message string) {
	t.Helper()
	got, ok := deps[key]
	if !ok || got.GetStatus() != status || got.GetErrorMessage() != message {
		t.Fatalf("dependency %q = %+v, want status=%v message=%q", key, got, status, message)
	}
	if output == nil {
		if got.GetOutput() != nil {
			t.Fatalf("dependency %q output = %+v, want nil", key, got.GetOutput())
		}
		return
	}
	if got.GetOutput() == nil || got.GetOutput().GetTypeUrl() != output.TypeURL || !bytes.Equal(got.GetOutput().GetValue(), output.Data) {
		t.Fatalf("dependency %q output = %+v, want %+v", key, got.GetOutput(), output)
	}
}
