package contract_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	pb "workflowmvp/gen/workflow/worker"
	api "workflowmvp/tests/contract"
)

func gatePullResponse(assigned chan<- *pb.AssignedTask, send <-chan struct{}, outcome string) grpc.ServerOption {
	return grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err != nil || info.FullMethod != pb.WorkerScheduler_PullTask_FullMethodName {
			return resp, err
		}
		assigned <- resp.(*pb.PullTaskResponse).GetTask()
		select {
		case <-send:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		switch outcome {
		case "unsent":
			return nil, status.Error(codes.Unavailable, "response withheld")
		case "empty":
			return &pb.PullTaskResponse{}, nil
		default:
			return resp, nil
		}
	})
}

func TestPullResponseControlsWaiting(t *testing.T) {
	for _, outcome := range []string{"sent", "unsent", "empty"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			assigned := make(chan *pb.AssignedTask, 1)
			send := make(chan struct{})
			c := transportClients(t, gatePullResponse(assigned, send, outcome))
			id := submit(t, ctx, c, "contract.chain")
			before := entered(t, ctx, c, id, "remote", api.StepReady)
			call := func(client pb.WorkerSchedulerClient, owner string) (*pb.PullTaskResponse, error) {
				return client.PullTask(ctx, &pb.PullTaskRequest{InstanceId: owner, TaskType: "enrich", TaskVersion: 1})
			}
			beginPull, err := c.now(ctx)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { _, err := call(c.a, "A"); done <- err }()
			var first *pb.AssignedTask
			select {
			case first = <-assigned:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if first.GetExecutionId() == "" {
				t.Fatal("missing first assignment")
			}
			if when := entered(t, ctx, c, id, "remote", api.StepReady); when != before {
				t.Fatal("reservation changed READY entry time")
			}
			if resp, err := call(c.b, "B"); err != nil || resp.GetTask() != nil {
				t.Fatalf("a reserved step was offered again: %v, %v", resp, err)
			}
			earliestSendTS, err := c.now(ctx)
			if err != nil {
				t.Fatal(err)
			}
			earliestSend := earliestSendTS.UnixMicro()
			close(send)
			err = <-done
			c.drainA()
			afterSendTS, nowErr := c.now(ctx)
			if nowErr != nil {
				t.Fatal(nowErr)
			}
			seen, online, lookupErr := c.workerStatus(ctx, "A")
			if lookupErr != nil {
				t.Fatal(lookupErr)
			}
			if outcome == "unsent" {
				if status.Code(err) != codes.Unavailable || online || !seen.IsZero() {
					t.Fatalf("unsent pull: %v, seen %v online %t", err, seen, online)
				}
			} else if err != nil || !online || seen.UnixMicro() < beginPull.UnixMicro() || seen.UnixMicro() > earliestSend {
				t.Fatalf("successful pull should record its receive time: %v, seen %v online %t", err, seen, online)
			}
			if outcome == "sent" {
				when := entered(t, ctx, c, id, "remote", api.StepWaiting)
				if when < earliestSend || when > afterSendTS.UnixMicro() {
					t.Fatalf("WAITING entered at %d, response released at %d", when, earliestSend)
				}
				return
			}
			if got := entered(t, ctx, c, id, "remote", api.StepReady); got != before {
				t.Fatal("unsent task changed READY entry time")
			}
			eventually(t, func() bool {
				r, err := call(c.b, "B")
				if err != nil {
					t.Fatal(err)
				}
				return r.GetTask().GetExecutionId() != "" && r.GetTask().GetExecutionId() != first.ExecutionId
			})
		})
	}
}

func TestWorkflowSlotHeldBeforePullResponse(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	assigned := make(chan *pb.AssignedTask, 1)
	send := make(chan struct{})
	c := transportClients(t, gatePullResponse(assigned, send, "sent"))
	id := submit(t, ctx, c, "contract.serial")
	for _, step := range []string{"retry", "peer"} {
		entered(t, ctx, c, id, step, api.StepReady)
	}

	done := make(chan error, 1)
	go func() {
		_, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "retry", TaskVersion: 1})
		done <- err
	}()
	var first *pb.AssignedTask
	select {
	case first = <-assigned:
		if first.GetWorkflowId() != id || first.GetStepName() != "retry" || first.GetExecutionId() == "" {
			t.Fatalf("expected A to be assigned retry, got %v", first)
		}
	case err := <-done:
		t.Fatalf("A's Pull returned before its response was released: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	peer, err := c.b.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "B", TaskType: "peer", TaskVersion: 1})
	if err != nil || peer.GetTask() != nil {
		t.Fatalf("sibling Pull while A's response was held: got %v, err %v, want an empty response", peer, err)
	}
	// The reserved READY step has an execution ID but no accepted result.
	if err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	close(send)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	_, err = c.b.ReportResult(ctx, &pb.CompleteRequest{
		InstanceId: "A", WorkflowId: id, StepName: first.StepName, ExecutionId: first.ExecutionId,
		Status: pb.CompletionStatus_COMPLETION_STATUS_FAILED,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("first report after cancellation of reserved READY step: got %v, want FailedPrecondition", err)
	}
}

// Stop the transport after it sent the response but before its server-side
// completion notification. A second Scheduler can already accept a fast result.
type holdRPCEnd struct{ release chan struct{} }

func (*holdRPCEnd) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (*holdRPCEnd) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (*holdRPCEnd) HandleConn(context.Context, stats.ConnStats)                       {}
func (h *holdRPCEnd) HandleRPC(_ context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.End); ok {
		<-h.release
	}
}

func TestFastReportPrecedesPullCompletion(t *testing.T) {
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
	if _, err := c.b.ReportResult(ctx, &pb.CompleteRequest{InstanceId: "A", WorkflowId: id, StepName: task.StepName, ExecutionId: task.ExecutionId, Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED}); err != nil {
		t.Fatal(err)
	}
	when := entered(t, ctx, c, id, "remote", api.StepSucceeded)
	release()
	c.drainA()
	if got := entered(t, ctx, c, id, "remote", api.StepSucceeded); got != when {
		t.Fatalf("late send record changed state time %d -> %d", when, got)
	}
}

func TestInvalidWorkerRequestsLeaveInstanceUnseen(t *testing.T) {
	c := transportClients(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, pullErr := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "invalid", TaskType: "enrich"})
	_, hbErr := c.a.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "invalid", ActiveExecutionIds: []string{"x", "x"}})
	_, resultErr := c.a.ReportResult(ctx, &pb.CompleteRequest{InstanceId: "invalid", ExecutionId: "x", StepName: "s", WorkflowId: "w"})
	for _, err := range []error{pullErr, hbErr, resultErr} {
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("invalid request: %v", err)
		}
	}
	c.drainA()
	if seen, online, err := c.workerStatus(ctx, "invalid"); err != nil || online || !seen.IsZero() {
		t.Fatalf("invalid request registered worker: %v %t %v", seen, online, err)
	}
}

func TestWorkerRequestsRequireTransportContext(t *testing.T) {
	c := transportClients(t, grpc.UnaryInterceptor(func(_ context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(context.Background(), req)
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", api.StepReady)

	t.Run("heartbeat", func(t *testing.T) {
		_, err := c.a.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "A"})
		if status.Code(err) != codes.Internal {
			t.Fatalf("heartbeat without transport state returned %v, want Internal", err)
		}
		if seen, online, err := c.workerStatus(ctx, "A"); err != nil || online || !seen.IsZero() {
			t.Fatalf("failed heartbeat registered worker: %v %t %v", seen, online, err)
		}
	})

	t.Run("pull", func(t *testing.T) {
		_, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "enrich", TaskVersion: 1})
		if status.Code(err) != codes.Internal {
			t.Fatalf("pull without transport state returned %v, want Internal", err)
		}
		reply, err := c.b.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "B", TaskType: "enrich", TaskVersion: 1})
		if err != nil || reply.GetTask().GetWorkflowId() != id {
			t.Fatalf("valid pull after rejected request = %v, %v, want workflow %q", reply, err, id)
		}
	})
}

// Oversized trailers fail final status delivery after the response DATA was
// accepted by the transport. The receiver may already have seen its assignment.
func TestAmbiguousPullIsHeldUntilFirstReportDeadline(t *testing.T) {
	t.Parallel()
	failStatus := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err == nil {
			err = grpc.SetTrailer(ctx, metadata.Pairs("oversized-trailer", strings.Repeat("x", 32<<10)))
		}
		return resp, err
	}
	c := transportClients(t, grpc.UnaryInterceptor(failStatus))
	ctx, cancel := context.WithTimeout(context.Background(), 28*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	ready := entered(t, ctx, c, id, "remote", api.StepReady)
	work := &pb.PullTaskRequest{InstanceId: "A", TaskType: "enrich", TaskVersion: 1}
	if _, err := c.a.PullTask(ctx, work); err == nil {
		t.Fatal("RPC succeeded despite oversized trailers")
	}
	c.drainA()
	if got := entered(t, ctx, c, id, "remote", api.StepReady); got != ready {
		t.Fatal("ambiguous send changed READY")
	}
	work.InstanceId = "B"
	if resp, err := c.b.PullTask(ctx, work); err != nil || resp.GetTask() != nil {
		t.Fatalf("ambiguous grant released immediately: %v %v", resp, err)
	}
	time.Sleep(20 * time.Second)
	eventually(t, func() bool {
		resp, err := c.b.PullTask(ctx, work)
		if err != nil {
			t.Fatal(err)
		}
		return resp.GetTask().GetWorkflowId() == id
	})
}

func TestEmptyPullLeavesExpiredGrantForMaintenance(t *testing.T) {
	t.Parallel()
	c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", api.StepReady)
	stopMaintenance()
	old := pull(t, ctx, endpoints[0], "A", "enrich")
	entered(t, ctx, c, id, "remote", api.StepWaiting)
	time.Sleep(20 * time.Second)

	if got, err := endpoints[1].Pull(ctx, "B", "unmatched", 1); err != nil || got != nil {
		t.Fatalf("unmatched Pull returned %+v, %v", got, err)
	}
	assertSteps(t, ctx, c, id, api.WorkflowRunning, map[string]api.StepStatus{
		"remote": api.StepWaiting, "after": api.StepBlocked,
	})

	resumeMaintenance()
	entered(t, ctx, c, id, "remote", api.StepReady)
	reclaimed := pull(t, ctx, endpoints[1], "B", "enrich")
	if reclaimed.WorkflowID != id || reclaimed.ExecutionID == old.ExecutionID {
		t.Fatalf("expected a new grant after maintenance, got %+v", reclaimed)
	}
}

func TestExpiredOwnerHeartbeatBeforeReassignment(t *testing.T) {
	t.Parallel()
	c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, id, "retry", api.StepReady)
	// Prevent a maintenance sweep from retiring A's grant before its late heartbeat.
	stopMaintenance()
	first := pull(t, ctx, endpoints[0], "A", "retry")
	if lost, err := endpoints[0].Heartbeat(ctx, "A", first.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, id, "retry", api.StepRunning)

	time.Sleep(20 * time.Second)
	lost, err := endpoints[1].Heartbeat(ctx, "A", first.ExecutionID)
	if err != nil || !slices.Equal(lost, []string{first.ExecutionID}) {
		t.Fatalf("heartbeat before reassignment: cancelled %v, err %v, want [%s]", lost, err, first.ExecutionID)
	}
	resumeMaintenance()
	next := pull(t, ctx, endpoints[1], "B", "retry")
	if next.WorkflowID != id || next.StepName != "retry" || next.ExecutionID == first.ExecutionID {
		t.Fatalf("expected a new execution for %s/retry after %s, got %+v", id, first.ExecutionID, next)
	}
}

func TestCancelAndDeadlineCommitOrder(t *testing.T) {
	for _, tc := range []struct {
		order string
		want  api.WorkflowStatus
	}{
		{"cancel-first", api.WorkflowCancelled},
		{"deadline-first", api.WorkflowFailed},
		{"together", ""},
	} {
		t.Run(tc.order, func(t *testing.T) {
			t.Parallel()
			c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			id := submit(t, ctx, c, "contract.active-deadline")
			entered(t, ctx, c, id, "slow", api.StepReady)
			stopMaintenance()
			// Its expiry witnesses maintenance running again after the race.
			witness := submit(t, ctx, c, "contract.timeout")
			work := pull(t, ctx, endpoints[0], "A", "enrich")
			if lost, err := endpoints[0].Heartbeat(ctx, "A", work.ExecutionID); err != nil || len(lost) != 0 {
				t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
			}
			// The grant reports whole milliseconds remaining. Both contenders
			// are eligible after this wait, but maintenance has not processed expiry.
			time.Sleep(work.WorkflowRemaining + time.Millisecond)
			var err error
			switch tc.order {
			case "cancel-first":
				err = c.Cancel(ctx, id)
				resumeMaintenance()
			case "deadline-first":
				resumeMaintenance()
				eventually(t, func() bool {
					r, err := c.GetResult(ctx, id)
					return err == nil && r.Status == api.WorkflowFailed
				})
				err = c.Cancel(ctx, id)
			case "together":
				done := make(chan error, 1)
				go func() { done <- c.Cancel(ctx, id) }()
				resumeMaintenance()
				err = <-done
			}
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, func() bool {
				r, err := c.GetResult(ctx, witness)
				return err == nil && r.Status == api.WorkflowFailed
			})
			got := cancellationOrDeadlineResult(t, ctx, c, id)
			if tc.want != "" && got != tc.want {
				t.Fatalf("%s: workflow status %s, want %s", tc.order, got, tc.want)
			}
			assertSteps(t, ctx, c, id, got, map[string]api.StepStatus{"slow": api.StepCancelled})
			if lost, err := endpoints[1].Heartbeat(ctx, "A", work.ExecutionID); err != nil || !slices.Equal(lost, []string{work.ExecutionID}) {
				t.Fatalf("heartbeat after %s: cancelled %v, err %v", got, lost, err)
			}
			if err := endpoints[1].Report(ctx, "A", work, api.StepSucceeded, nil, ""); !errors.Is(err, api.ErrExecutionLost) {
				t.Fatalf("result after %s: got %v, want lost execution", got, err)
			}
		})
	}
}
