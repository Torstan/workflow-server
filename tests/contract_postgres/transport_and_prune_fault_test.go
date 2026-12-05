package contract_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "workflowmvp/gen/workflow/worker"
	api "workflowmvp/tests/contract"
)

func TestHandleRPCEndFinishPullDoesNotRegressFastHeartbeat(t *testing.T) {
	gate := &holdRPCEnd{release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(gate.release) })
	defer release()
	c := transportClients(t, grpc.StatsHandler(gate))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", api.StepReady)
	resp, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "enrich", TaskVersion: 1})
	if err != nil || resp.GetTask().GetExecutionId() == "" {
		t.Fatalf("pull: %v, %v", resp, err)
	}
	task := resp.Task

	// Fast Heartbeat on Scheduler B promotes READY -> RUNNING while A's HandleRPC(*stats.End) is still held.
	hb, err := c.b.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "A", ActiveExecutionIds: []string{task.ExecutionId}})
	if err != nil || len(hb.GetCancelExecutionIds()) != 0 {
		t.Fatalf("fast heartbeat: %v, %v", hb, err)
	}
	runningAt := entered(t, ctx, c, id, "remote", api.StepRunning)
	seenBefore, onlineBefore, err := c.workerStatus(ctx, "A")
	if err != nil || !onlineBefore {
		t.Fatalf("worker status before FinishPull: seen=%v online=%t err=%v", seenBefore, onlineBefore, err)
	}

	release()
	c.drainA()

	if got := entered(t, ctx, c, id, "remote", api.StepRunning); got != runningAt {
		t.Fatalf("late FinishPull regressed RUNNING step time %d -> %d", runningAt, got)
	}
	seenAfter, onlineAfter, err := c.workerStatus(ctx, "A")
	if err != nil || !onlineAfter || seenAfter.Before(seenBefore) {
		t.Fatalf("late FinishPull regressed worker heartbeat %v -> %v (online=%t, err=%v)", seenBefore, seenAfter, onlineAfter, err)
	}
	if err := c.checkInvariants(ctx); err != nil {
		t.Fatalf("storage invariants violated after late FinishPull: %v", err)
	}
	if _, err := c.b.ReportResult(ctx, &pb.CompleteRequest{
		InstanceId: "A", WorkflowId: id, StepName: task.StepName, ExecutionId: task.ExecutionId,
		Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
	}); err != nil {
		t.Fatalf("ReportResult after late FinishPull: %v", err)
	}
}

func TestHandleRPCEndReleaseUnsentOnMidRPCCancelFreesSlotImmediately(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	assigned := make(chan *pb.AssignedTask, 1)
	send := make(chan struct{})
	c := transportClients(t, gatePullResponse(assigned, send, "sent"))
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", api.StepReady)

	pullCtx, cancelPull := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		_, err := c.a.PullTask(pullCtx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "enrich", TaskVersion: 1})
		done <- err
	}()
	first := <-assigned
	if first.GetExecutionId() == "" {
		t.Fatal("missing reserved execution")
	}
	// Cancel client RPC before OutPayload fires -> HandleRPC(*stats.End) must ReleaseUnsent immediately.
	cancelPull()
	if err := <-done; status.Code(err) != codes.Canceled {
		t.Fatalf("canceled PullTask returned %v, want Canceled", err)
	}
	c.drainA()

	if seen, online, err := c.workerStatus(ctx, "A"); err != nil || online || !seen.IsZero() {
		t.Fatalf("canceled unsent pull registered worker A: seen=%v online=%t err=%v", seen, online, err)
	}
	var second *pb.AssignedTask
	eventually(t, func() bool {
		resp, err := c.b.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "B", TaskType: "enrich", TaskVersion: 1})
		if err != nil {
			t.Fatal(err)
		}
		second = resp.GetTask()
		return second != nil
	})
	if second.GetExecutionId() == first.GetExecutionId() {
		t.Fatalf("reassigned task reused unsent execution %s", first.GetExecutionId())
	}
	if err := c.checkInvariants(ctx); err != nil {
		t.Fatalf("storage invariants violated after ReleaseUnsent: %v", err)
	}
}
