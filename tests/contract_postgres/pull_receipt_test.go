package contract_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"os/exec"
	"os/signal"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	pb "workflowmvp/gen/workflow/worker"
	api "workflowmvp/tests/contract"
)

func TestWorkerReplaysLostReceiptAcrossSchedulers(t *testing.T) {
	const addressEnv = "WORKFLOW_TEST_RECEIPT_WORKER_ADDRESS"
	if address := os.Getenv(addressEnv); address != "" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		if err := runReceiptWorker(ctx, address); err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		return
	}

	type observation struct {
		report *pb.CompleteRequest
		err    error
	}
	reports := make(chan observation, 2)
	var attempts atomic.Int32
	freeSlot := make(chan struct{})
	signalFreeSlot := sync.OnceFunc(func() { close(freeSlot) })
	intercept := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		// Only B may claim the retry. A's next Pull witnesses that the
		// acknowledgment of its replay released its sole slot.
		if n := attempts.Load(); info.FullMethod == pb.WorkerScheduler_PullTask_FullMethodName && n > 0 {
			if n >= 2 {
				signalFreeSlot()
			}
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if info.FullMethod != pb.WorkerScheduler_ReportResult_FullMethodName {
			reply, err := handler(ctx, req)
			// Deliver the replay acknowledgment before a concurrent heartbeat
			// can tell A to forget its settled execution.
			if hb, ok := reply.(*pb.HeartbeatResponse); ok && len(hb.GetCancelExecutionIds()) > 0 {
				select {
				case <-freeSlot:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return reply, err
		}
		report := proto.Clone(req.(*pb.CompleteRequest)).(*pb.CompleteRequest)
		reply, err := handler(ctx, req)
		n := attempts.Add(1)
		if n <= 2 {
			reports <- observation{report, err}
		}
		if n == 1 && err == nil {
			return nil, status.Error(codes.Unavailable, "result acknowledgment lost")
		}
		return reply, err
	}
	c, b, address := receiptFixture(t, intercept)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, id, "retry", api.StepReady)

	var output bytes.Buffer
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWorkerReplaysLostReceiptAcrossSchedulers$")
	cmd.Env = append(os.Environ(), addressEnv+"="+address)
	cmd.Stdout, cmd.Stderr = &output, &output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := cmd.Process.Signal(os.Interrupt); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Error(err)
		}
		if err := cmd.Wait(); err != nil {
			t.Errorf("receipt worker: %v\n%s", err, output.String())
		}
	}()

	acceptedReport := func() *pb.CompleteRequest {
		t.Helper()
		select {
		case got := <-reports:
			if got.err != nil {
				t.Fatalf("scheduler rejected report %v: %v", got.report, got.err)
			}
			return got.report
		case <-ctx.Done():
			t.Fatal("timed out waiting for the worker to report")
			return nil
		}
	}
	first, replay := acceptedReport(), acceptedReport()
	if first.GetWorkflowId() != id || first.GetStepName() != "retry" || first.GetExecutionId() == "" ||
		first.GetInstanceId() == "" || first.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_FAILED ||
		first.GetErrorMessage() != "receipt test handler call 1" {
		t.Fatalf("unexpected first report: %v", first)
	}
	if !proto.Equal(first, replay) {
		t.Fatalf("worker changed the unacknowledged result: first %v, replay %v", first, replay)
	}
	select {
	case <-freeSlot:
	case <-ctx.Done():
		t.Fatal("worker did not release its slot after the accepted replay")
	}

	conflict := proto.Clone(first).(*pb.CompleteRequest)
	conflict.ErrorMessage = "different failure"
	if _, err := b.ReportResult(ctx, conflict); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("changed replay: got %v, want AlreadyExists", err)
	}
	resp, err := b.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "B", TaskType: "retry", TaskVersion: 1})
	next := resp.GetTask()
	if err != nil || next.GetWorkflowId() != id || next.GetStepName() != "retry" ||
		next.GetExecutionId() == "" || next.GetExecutionId() == first.GetExecutionId() {
		t.Fatalf("B should receive the second attempt: %v, %v", resp, err)
	}
	if _, err := b.ReportResult(ctx, first); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("stale replay after B's grant: got %v, want FailedPrecondition", err)
	}
	if _, err := b.ReportResult(ctx, &pb.CompleteRequest{
		InstanceId: "B", WorkflowId: id, StepName: "retry", ExecutionId: next.GetExecutionId(),
		Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED,
	}); err != nil {
		t.Fatal(err)
	}
	entered(t, ctx, c, id, "retry", api.StepSucceeded)
}
