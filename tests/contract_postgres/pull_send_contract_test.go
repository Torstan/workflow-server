package contract_test

import (
	"context"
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

func TestPullResponseControlsWaiting(t *testing.T) {
	for _, outcome := range []string{"sent", "unsent", "empty"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			assigned := make(chan *pb.AssignedTask, 1)
			send := make(chan struct{})
			gate := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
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
				if outcome == "unsent" {
					return nil, status.Error(codes.Unavailable, "response withheld")
				}
				if outcome == "empty" {
					return &pb.PullTaskResponse{}, nil
				}
				return resp, nil
			}
			c := transportClients(t, grpc.UnaryInterceptor(gate))
			id := submit(t, ctx, c, "contract.chain")
			before := entered(t, ctx, c, id, "remote", api.StepReady)
			call := func(client pb.WorkerSchedulerClient, owner string) (*pb.PullTaskResponse, error) {
				return client.PullTask(ctx, &pb.PullTaskRequest{InstanceId: owner, TaskType: "enrich", TaskVersion: 1})
			}
			beginPull := time.Now()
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
			earliestSend := time.Now().UnixMicro()
			close(send)
			err := <-done
			c.drainA()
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
				if when < earliestSend || when > time.Now().UnixMicro() {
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
