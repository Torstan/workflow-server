package worker_test

import (
	"context"
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/worker"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The peer grants work, acknowledges heartbeats and receives results through
// the published RPCs. The handler observes only its assigned task and context.
type peer struct {
	offers           chan *pb.AssignedTask
	heartbeats       chan []string
	reports          chan *pb.CompleteRequest
	ack              atomic.Bool
	heartbeatFailure atomic.Bool
	lastEmptyPull    atomic.Int64
	pullCount        atomic.Int32
	acceptAllTypes   bool
}

func (p *peer) PullTask(ctx context.Context, req *pb.PullTaskRequest, _ ...grpc.CallOption) (*pb.PullTaskResponse, error) {
	if req.GetInstanceId() == "" || (!p.acceptAllTypes && req.GetTaskType() != "test") || req.GetTaskVersion() != 1 {
		return nil, status.Error(codes.InvalidArgument, "missing instance or capability")
	}
	p.pullCount.Add(1)
	select {
	case task := <-p.offers:
		return &pb.PullTaskResponse{Task: task}, nil
	default:
		p.lastEmptyPull.Store(time.Now().UnixNano())
		return &pb.PullTaskResponse{}, nil
	}
}

func (p *peer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest, _ ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	if p.heartbeatFailure.Load() {
		return nil, status.Error(codes.Unavailable, "scheduler unreachable")
	}
	select {
	case p.heartbeats <- slices.Clone(req.GetActiveExecutionIds()):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if slices.Contains(req.GetActiveExecutionIds(), "x") && slices.Contains(req.GetActiveExecutionIds(), "y") {
		return &pb.HeartbeatResponse{CancelExecutionIds: []string{"y"}}, nil
	}
	return &pb.HeartbeatResponse{}, nil
}

func (p *peer) ReportResult(ctx context.Context, req *pb.CompleteRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	select {
	case p.reports <- proto.Clone(req).(*pb.CompleteRequest):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if !p.ack.Load() {
		return nil, status.Error(codes.Unavailable, "receipt lost")
	}
	return &emptypb.Empty{}, nil
}

func newPeer() *peer {
	return &peer{offers: make(chan *pb.AssignedTask, 3), heartbeats: make(chan []string, 8), reports: make(chan *pb.CompleteRequest, 8)}
}

func TestRunDistinguishesCallerShutdownFromRPCFailure(t *testing.T) {
	p := newPeer()
	h := worker.Handler{TaskType: "test", TaskVersion: 1, Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) { return nil, nil }}
	ctx, stop := context.WithCancelCause(context.Background())
	stop(errors.New("caller initiated shutdown"))
	if err := worker.Run(ctx, p, 1, h); !errors.Is(err, context.Canceled) {
		t.Errorf("caller cancellation: got %v", err)
	}
	h.TaskType = "unsupported"
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := worker.Run(ctx, p, 1, h); status.Code(err) != codes.InvalidArgument {
		t.Errorf("scheduler rejected task type: got %v", err)
	}
}

func offer(id string, ttl time.Duration) *pb.AssignedTask {
	return &pb.AssignedTask{WorkflowId: "wf", StepName: id, ExecutionId: id, WorkflowRemainingMs: ttl.Milliseconds()}
}

func run(t *testing.T, p *peer, slots int, fn func(context.Context, *pb.AssignedTask) (*anypb.Any, error)) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, p, slots, worker.Handler{TaskType: "test", TaskVersion: 1, Execute: fn})
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("worker shutdown: %v", err)
			}
		case <-time.After(time.Second):
			t.Error("worker did not stop")
		}
	})
	return ctx
}

func receive[T any](t *testing.T, ctx context.Context, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-ctx.Done():
		t.Fatal("timed out waiting for worker behavior")
	}
	var zero T
	return zero
}

func TestWorkerKeepsUnacknowledgedResultAndCancelsOnlyRevokedExecution(t *testing.T) {
	p := newPeer()
	p.offers <- offer("x", time.Minute)
	p.offers <- offer("y", time.Minute)
	started := make(chan string, 2)
	cancelled := make(chan struct{}, 1)
	finishX := make(chan struct{})
	ctx := run(t, p, 2, func(ctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
		started <- task.GetExecutionId()
		if task.GetExecutionId() == "y" {
			<-ctx.Done()
			cancelled <- struct{}{}
			return nil, ctx.Err()
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-finishX:
			return anypb.New(wrapperspb.String("x done"))
		}
	})
	ids := []string{receive(t, ctx, started), receive(t, ctx, started)}
	slices.Sort(ids)
	if !slices.Equal(ids, []string{"x", "y"}) {
		t.Fatalf("started %v", ids)
	}
	for {
		snapshot := receive(t, ctx, p.heartbeats)
		slices.Sort(snapshot)
		if slices.Equal(snapshot, ids) {
			break
		}
	}
	receive(t, ctx, cancelled)
	close(finishX)
	report := receive(t, ctx, p.reports)
	if report.GetExecutionId() != "x" || report.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED || report.GetInstanceId() == "" {
		t.Fatalf("unexpected result %v", report)
	}
	if active := receive(t, ctx, p.heartbeats); !slices.Equal(active, []string{"x"}) {
		t.Fatalf("pending result missing from heartbeat: %v", active)
	}
	p.ack.Store(true)
	if retry := receive(t, ctx, p.reports); !proto.Equal(retry, report) {
		t.Fatalf("result changed: %v -> %v", report, retry)
	}
	for len(receive(t, ctx, p.heartbeats)) != 0 {
	}
}

func TestWorkflowDeadlineCancelsHandler(t *testing.T) {
	p := newPeer()
	p.offers <- offer("x", 180*time.Millisecond)
	cancelled := make(chan error, 1)
	ctx := run(t, p, 1, func(ctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
		<-ctx.Done()
		cancelled <- ctx.Err()
		return nil, ctx.Err()
	})
	if err := receive(t, ctx, cancelled); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected workflow deadline, got %v", err)
	}
	select {
	case report := <-p.reports:
		t.Fatalf("reported expired execution: %v", report)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestHeartbeatOutageCancelsHandlerAtTwentySeconds(t *testing.T) {
	t.Parallel()
	p := newPeer()
	p.heartbeatFailure.Store(true)
	p.offers <- offer("x", time.Minute)
	cancelled := make(chan time.Time, 1)
	start := time.Now()
	ctx := run(t, p, 1, func(ctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
		<-ctx.Done()
		cancelled <- time.Now()
		return nil, ctx.Err()
	})
	if elapsed := receive(t, ctx, cancelled).Sub(start); elapsed < 20*time.Second || elapsed > 23*time.Second {
		t.Fatalf("handler cancelled after %v without a successful heartbeat", elapsed)
	}
}

func TestWorkerSettlesPendingResultsWhenHeartbeatsRecover(t *testing.T) {
	t.Parallel()
	p := newPeer()
	p.reports = make(chan *pb.CompleteRequest, 32)
	p.offers <- offer("running", time.Minute)
	p.offers <- offer("finished", time.Minute)
	finish := make(chan struct{})
	stopped := make(chan struct{}, 1)
	ctx := run(t, p, 3, func(ctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
		if task.GetExecutionId() == "running" {
			<-ctx.Done()
			stopped <- struct{}{}
			// A handler can race cancellation and return a value.
			return anypb.New(wrapperspb.String("too late"))
		}
		select {
		case <-finish:
			return anypb.New(wrapperspb.String("finished"))
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	for len(receive(t, ctx, p.heartbeats)) != 2 {
	}
	outage := time.Now()
	p.heartbeatFailure.Store(true)
	close(finish)
	original := receive(t, ctx, p.reports)
	if original.GetExecutionId() != "finished" || original.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		t.Fatalf("unexpected original result: %v", original)
	}
	receive(t, ctx, stopped)
	if last := time.Unix(0, p.lastEmptyPull.Load()); !last.After(outage) || time.Since(last) >= 20*time.Second {
		t.Fatalf("the idle slot did not keep the worker online: last empty Pull at %v", last)
	}
	p.heartbeatFailure.Store(false)
	snapshot := receive(t, ctx, p.heartbeats)
	slices.Sort(snapshot)
	if !slices.Equal(snapshot, []string{"finished", "running"}) {
		t.Fatalf("outstanding results missing from recovered heartbeat: %v", snapshot)
	}
	// Discard pre-recovery delivery attempts, then acknowledge both results.
	for range len(p.reports) {
		<-p.reports
	}
	p.ack.Store(true)
	accepted := map[string]*pb.CompleteRequest{}
	for len(accepted) < 2 {
		req := receive(t, ctx, p.reports)
		accepted[req.GetExecutionId()] = req
	}
	if !proto.Equal(accepted["finished"], original) {
		t.Fatalf("changed previously sent result: %v", accepted["finished"])
	}
	if req := accepted["running"]; req.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_FAILED || req.GetOutput() != nil {
		t.Fatalf("execution stopped after heartbeat loss must report failure: %v", req)
	}
	for len(receive(t, ctx, p.heartbeats)) != 0 {
	}
}

func TestIdleWorkerBoundsEmptyPullsAcrossSlots(t *testing.T) {
	p := &peer{
		offers:         make(chan *pb.AssignedTask, 8),
		heartbeats:     make(chan []string, 32),
		reports:        make(chan *pb.CompleteRequest, 16),
		acceptAllTypes: true,
	}
	p.ack.Store(true)

	var running atomic.Int32
	allRunning := make(chan struct{})
	release := make(chan struct{})

	handlers := make([]worker.Handler, 4)
	for i := range handlers {
		handlers[i] = worker.Handler{
			TaskType:    string(rune('a' + i)),
			TaskVersion: 1,
			Execute: func(ctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
				if running.Add(1) == 8 {
					close(allRunning)
				}
				select {
				case <-release:
					return nil, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, p, 8, handlers...)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	time.Sleep(1500 * time.Millisecond)
	if pulls := p.pullCount.Load(); pulls > 12 {
		t.Fatalf("idle worker with 8 slots and 4 handlers made %d empty PullTask calls in 1.5s, want <= 12", pulls)
	}

	for i := range 8 {
		p.offers <- offer(string(rune('1'+i)), time.Minute)
	}
	select {
	case <-allRunning:
	case <-ctx.Done():
		t.Fatalf("all 8 slots did not run concurrently (running=%d): %v", running.Load(), ctx.Err())
	}
	close(release)

	for range 8 {
		receive(t, ctx, p.reports)
	}
}

func TestWorkerClampsOverflowingWorkflowRemainingMs(t *testing.T) {
	p := newPeer()
	p.ack.Store(true)
	// Values > math.MaxInt64/1_000_000 overflow int64 when multiplied by time.Millisecond.
	p.offers <- &pb.AssignedTask{
		WorkflowId:          "wf-huge-ttl",
		StepName:            "step-1",
		ExecutionId:         "exec-huge-1",
		WorkflowRemainingMs: math.MaxInt64/int64(time.Millisecond) + 1,
	}
	p.offers <- &pb.AssignedTask{
		WorkflowId:          "wf-max-ttl",
		StepName:            "step-2",
		ExecutionId:         "exec-max-2",
		WorkflowRemainingMs: math.MaxInt64,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, p, 1, worker.Handler{
			TaskType:    "test",
			TaskVersion: 1,
			Execute: func(_ context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
				return anypb.New(wrapperspb.String("ok"))
			},
		})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	got := map[string]pb.CompletionStatus{}
	for len(got) < 2 {
		rep := receive(t, ctx, p.reports)
		got[rep.GetExecutionId()] = rep.GetStatus()
	}
	for _, id := range []string{"exec-huge-1", "exec-max-2"} {
		if got[id] != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
			t.Fatalf("execution %s status = %v, want SUCCEEDED", id, got[id])
		}
	}
}
