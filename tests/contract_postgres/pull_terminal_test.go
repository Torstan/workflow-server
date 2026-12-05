package contract_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"workflowmvp/workflow"
)

func TestFinalFailurePreservesFinishedSiblings(t *testing.T) {
	for _, cause := range []string{"reported", "lease"} {
		t.Run(cause, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
			defer cancel()
			c, ep, id := terminalFailureWorkflow(t, ctx)
			peer := pull(t, ctx, ep[1], "B", "peer")
			if lost, err := ep[1].Heartbeat(ctx, "B", peer.ExecutionID); err != nil || len(lost) != 0 {
				t.Fatalf("confirm peer: cancelled %v, err %v", lost, err)
			}
			entered(t, ctx, c, id, "peer", workflow.Running)
			completed := pull(t, ctx, ep[0], "A", "completed")
			output := &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue", Data: []byte("\x0a\x02ok")}
			if err := ep[0].Report(ctx, "A", completed, workflow.Succeeded, output, ""); err != nil {
				t.Fatal(err)
			}
			completedAt := entered(t, ctx, c, id, "completed", workflow.Succeeded)

			switch cause {
			case "reported":
				failing := pull(t, ctx, ep[0], "A", "failing")
				if err := ep[0].Report(ctx, "A", failing, workflow.Failed, nil, "last attempt"); err != nil {
					t.Fatal(err)
				}
			case "lease":
				failing := pull(t, ctx, ep[0], "A", "failing")
				lastContact := time.Now()
				if lost, err := ep[0].Heartbeat(ctx, "A", failing.ExecutionID); err != nil || len(lost) != 0 {
					t.Fatalf("confirm last attempt: cancelled %v, err %v", lost, err)
				}
				entered(t, ctx, c, id, "failing", workflow.Running)
				heartbeatUntilCancelled(t, ctx, ep[1], "B", peer.ExecutionID)
				if elapsed := time.Since(lastContact); elapsed < 20*time.Second {
					t.Fatalf("peer cancelled before A's lease expired, after %v", elapsed)
				}
				if err := ep[0].Report(ctx, "A", failing, workflow.Failed, nil, "late"); !errors.Is(err, errExecutionLost) {
					t.Fatalf("failure report from expired execution: %v", err)
				}
			}

			assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{
				"completed": workflow.Succeeded, "peer": workflow.Cancelled, "failing": workflow.Failed,
			})
			if entered(t, ctx, c, id, "completed", workflow.Succeeded) != completedAt {
				t.Fatal("terminal failure changed a finished sibling's state entry time")
			}
			changed := &workflow.ProtoEnvelope{TypeURL: output.TypeURL, Data: []byte("\x0a\x02no")}
			if err := ep[1].Report(ctx, "A", completed, workflow.Succeeded, changed, ""); !errors.Is(err, errResultConflict) {
				t.Fatalf("changed output for finished sibling: %v", err)
			}
			if err := ep[1].Report(ctx, "A", completed, workflow.Succeeded, output, ""); err != nil {
				t.Fatalf("replay of finished sibling's accepted output: %v", err)
			}
			if lost, err := ep[1].Heartbeat(ctx, "B", peer.ExecutionID); err != nil || !slices.Equal(lost, []string{peer.ExecutionID}) {
				t.Fatalf("heartbeat for cancelled peer: cancelled %v, err %v", lost, err)
			}
			if err := ep[1].Report(ctx, "B", peer, workflow.Succeeded, output, ""); !errors.Is(err, errExecutionLost) {
				t.Fatalf("late result from cancelled peer: %v", err)
			}
		})
	}
}
