package contract_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestFinalFailurePreservesFinishedSiblings(t *testing.T) {
	for _, cause := range []string{"reported", "preparation", "lease"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()
			c, ep, id := terminalFailureWorkflow(t, ctx, cause == "preparation")
			skippedAt := entered(t, ctx, c, id, "skipped", api.StepSkipped)
			peer := pull(t, ctx, ep[1], "B", "peer")
			if lost, err := ep[1].Heartbeat(ctx, "B", peer.ExecutionID); err != nil || len(lost) != 0 {
				t.Fatalf("confirm peer: cancelled %v, err %v", lost, err)
			}
			entered(t, ctx, c, id, "peer", api.StepRunning)
			completed := pull(t, ctx, ep[0], "A", "completed")
			output := &api.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue", Data: []byte("\x0a\x02ok")}
			if err := ep[0].Report(ctx, "A", completed, api.StepSucceeded, output, ""); err != nil {
				t.Fatal(err)
			}
			completedAt := entered(t, ctx, c, id, "completed", api.StepSucceeded)

			switch cause {
			case "reported":
				failing := pull(t, ctx, ep[0], "A", "failing")
				if err := ep[0].Report(ctx, "A", failing, api.StepFailed, nil, "last attempt"); err != nil {
					t.Fatal(err)
				}
			case "preparation":
				// Completing the dependency lets the scheduler evaluate the invalid condition.
				entered(t, ctx, c, id, "failing", api.StepFailed)
			case "lease":
				failing := pull(t, ctx, ep[0], "A", "failing")
				lastContact := time.Now()
				if lost, err := ep[0].Heartbeat(ctx, "A", failing.ExecutionID); err != nil || len(lost) != 0 {
					t.Fatalf("confirm last attempt: cancelled %v, err %v", lost, err)
				}
				entered(t, ctx, c, id, "failing", api.StepRunning)
				heartbeatUntilCancelled(t, ctx, ep[1], "B", peer.ExecutionID)
				if elapsed := time.Since(lastContact); elapsed < 20*time.Second {
					t.Fatalf("peer cancelled before A's lease expired, after %v", elapsed)
				}
				if err := ep[0].Report(ctx, "A", failing, api.StepFailed, nil, "late"); !errors.Is(err, api.ErrExecutionLost) {
					t.Fatalf("failure report from expired execution: %v", err)
				}
			}

			assertSteps(t, ctx, c, id, api.WorkflowFailed, map[string]api.StepStatus{
				"completed": api.StepSucceeded, "skipped": api.StepSkipped, "peer": api.StepCancelled, "failing": api.StepFailed,
			})
			if entered(t, ctx, c, id, "skipped", api.StepSkipped) != skippedAt ||
				entered(t, ctx, c, id, "completed", api.StepSucceeded) != completedAt {
				t.Fatal("terminal failure changed a finished sibling's state entry time")
			}
			changed := &api.ProtoEnvelope{TypeURL: output.TypeURL, Data: []byte("\x0a\x02no")}
			if err := ep[1].Report(ctx, "A", completed, api.StepSucceeded, changed, ""); !errors.Is(err, api.ErrResultConflict) {
				t.Fatalf("changed output for finished sibling: %v", err)
			}
			if err := ep[1].Report(ctx, "A", completed, api.StepSucceeded, output, ""); err != nil {
				t.Fatalf("replay of finished sibling's accepted output: %v", err)
			}
			if lost, err := ep[1].Heartbeat(ctx, "B", peer.ExecutionID); err != nil || !slices.Equal(lost, []string{peer.ExecutionID}) {
				t.Fatalf("heartbeat for cancelled peer: cancelled %v, err %v", lost, err)
			}
			if err := ep[1].Report(ctx, "B", peer, api.StepSucceeded, output, ""); !errors.Is(err, api.ErrExecutionLost) {
				t.Fatalf("late result from cancelled peer: %v", err)
			}
		})
	}
}
