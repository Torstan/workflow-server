package worker_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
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

type peer struct {
	offers            chan *pb.AssignedTask
	heartbeats        chan []string
	reports           chan *pb.CompleteRequest
	ack               atomic.Bool
	heartbeatFailure  atomic.Bool
	heartbeatDelayNs  atomic.Int64
	lastHeartbeatInst atomic.Pointer[string]
	revokeID          atomic.Pointer[string]
	conflictID        atomic.Pointer[string]
	lastEmptyPull     atomic.Int64
	pullCount         atomic.Int32
	acceptAllTypes    bool
}

func (p *peer) PullTask(_ context.Context, req *pb.PullTaskRequest, _ ...grpc.CallOption) (*pb.PullTaskResponse, error) {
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
	if delay := time.Duration(p.heartbeatDelayNs.Load()); delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	inst := req.GetInstanceId()
	p.lastHeartbeatInst.Store(&inst)
	select {
	case p.heartbeats <- slices.Clone(req.GetActiveExecutionIds()):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if id := p.revokeID.Load(); id != nil && slices.Contains(req.GetActiveExecutionIds(), *id) {
		return &pb.HeartbeatResponse{CancelExecutionIds: []string{*id}}, nil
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
	if id := p.conflictID.Load(); id != nil && req.GetExecutionId() == *id {
		return nil, status.Error(codes.AlreadyExists, "conflicting result")
	}
	if id := p.revokeID.Load(); id != nil && req.GetExecutionId() == *id {
		return nil, status.Error(codes.Unavailable, "receipt lost")
	}
	if !p.ack.Load() {
		return nil, status.Error(codes.Unavailable, "receipt lost")
	}
	return &emptypb.Empty{}, nil
}

func newPeer() *peer {
	return &peer{offers: make(chan *pb.AssignedTask, 8), heartbeats: make(chan []string, 16), reports: make(chan *pb.CompleteRequest, 32)}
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
		var zero T
		return zero
	}
}

func TestRunValidatesConfigAndTerminatesOnMalformedTask(t *testing.T) {
	p := newPeer()
	valid := worker.Handler{TaskType: "test", TaskVersion: 1, Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) { return nil, nil }}

	ctx, stop := context.WithCancelCause(context.Background())
	stop(errors.New("caller shutdown"))
	if err := worker.Run(ctx, p, 1, valid); !errors.Is(err, context.Canceled) {
		t.Errorf("caller cancellation: got %v", err)
	}
	for _, tc := range []struct {
		client   pb.WorkerSchedulerClient
		slots    int
		handlers []worker.Handler
	}{
		{nil, 1, []worker.Handler{valid}},
		{p, 0, []worker.Handler{valid}},
		{p, 1, nil},
		{p, 1, []worker.Handler{{TaskType: " ", TaskVersion: 1, Execute: valid.Execute}}},
		{p, 1, []worker.Handler{{TaskType: "test", TaskVersion: 0, Execute: valid.Execute}}},
		{p, 1, []worker.Handler{{TaskType: "test", TaskVersion: 1}}},
	} {
		if err := worker.Run(context.Background(), tc.client, tc.slots, tc.handlers...); err == nil {
			t.Errorf("expected error for invalid config %+v", tc)
		}
	}

	runCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	badType := valid
	badType.TaskType = "unsupported"
	if err := worker.Run(runCtx, p, 1, badType); status.Code(err) != codes.InvalidArgument {
		t.Errorf("scheduler rejected task type: got %v", err)
	}
	p.offers <- &pb.AssignedTask{WorkflowId: "wf", StepName: "s"}
	if err := worker.Run(runCtx, p, 2, valid); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("malformed task returned %v, want validation error", err)
	}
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

func TestWorkerReleasesSlotOnConflictAndRevocationDuringReportRetry(t *testing.T) {
	var logBuf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	defer slog.SetDefault(prev)

	p := newPeer()
	conflict, revoke := "conflict-exec", "retry-revoke"
	p.conflictID.Store(&conflict)
	p.offers <- offer(conflict, time.Minute)
	p.offers <- offer(revoke, time.Minute)
	p.offers <- offer("final", time.Minute)

	ctx := run(t, p, 1, func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
		return anypb.New(wrapperspb.String(task.GetExecutionId()))
	})
	if rep := receive(t, ctx, p.reports); rep.GetExecutionId() != conflict {
		t.Fatalf("first report = %v, want %s", rep, conflict)
	}
	if rep := receive(t, ctx, p.reports); rep.GetExecutionId() != revoke {
		t.Fatalf("second report = %v, want %s", rep, revoke)
	}
	p.revokeID.Store(&revoke)
	p.ack.Store(true)
	rep := receive(t, ctx, p.reports)
	for rep.GetExecutionId() == revoke {
		rep = receive(t, ctx, p.reports)
	}
	if rep.GetExecutionId() != "final" || !strings.Contains(logBuf.String(), "conflicting result") {
		t.Fatalf("got report=%v log=%q", rep, logBuf.String())
	}
}

func TestWorkerCancelsAndReleasesSlotsOnHeartbeatLoss(t *testing.T) {
	t.Parallel()
	p := newPeer()
	p.offers <- offer("running", time.Minute)
	p.offers <- offer("finished", time.Minute)
	finish, stopped := make(chan struct{}), make(chan struct{}, 1)
	ctx := run(t, p, 3, func(ctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
		switch task.GetExecutionId() {
		case "running":
			<-ctx.Done()
			stopped <- struct{}{}
			return anypb.New(wrapperspb.String("too late"))
		case "finished":
			select {
			case <-finish:
				return anypb.New(wrapperspb.String("finished"))
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		default:
			return anypb.New(wrapperspb.String(task.GetExecutionId()))
		}
	})
	for len(receive(t, ctx, p.heartbeats)) != 2 {
	}
	oldInst := *p.lastHeartbeatInst.Load()
	outage := time.Now()
	p.heartbeatFailure.Store(true)
	close(finish)
	original := receive(t, ctx, p.reports)
	if original.GetExecutionId() != "finished" || original.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		t.Fatalf("unexpected original result: %v", original)
	}
	receive(t, ctx, stopped)
	if elapsed := time.Since(outage); elapsed >= 19500*time.Millisecond {
		t.Fatalf("heartbeat loss cancellation took %v, want < 19.5s (before 20s server reclaim)", elapsed)
	}
	if last := time.Unix(0, p.lastEmptyPull.Load()); !last.After(outage) || time.Since(last) >= 20*time.Second {
		t.Fatalf("expected idle slot to continue empty pulls during heartbeat outage: last=%v", last)
	}
	// Once local heartbeat loss expires, the worker must cancel both executions,
	// rotate to a fresh session instance ID so the old session stays silent, and
	// release slots without sending fabricated FAILED reports.
	p.heartbeatFailure.Store(false)
	for {
		if active := receive(t, ctx, p.heartbeats); len(active) == 0 {
			break
		}
	}
	newInst := *p.lastHeartbeatInst.Load()
	if newInst == "" || newInst == oldInst {
		t.Fatalf("worker did not rotate session instance ID after heartbeat loss: old=%q new=%q", oldInst, newInst)
	}
	p.ack.Store(true)
	p.offers <- offer("after-recovery", time.Minute)
	for {
		req := receive(t, ctx, p.reports)
		if req.GetExecutionId() == "running" {
			t.Fatalf("execution stopped after heartbeat loss must not report result: %v", req)
		}
		if req.GetExecutionId() == "after-recovery" {
			if req.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED || req.GetInstanceId() != newInst {
				t.Fatalf("recovered worker report = %v, want after-recovery SUCCEEDED on %q", req, newInst)
			}
			break
		}
	}
}

func TestWorkerRenewsOnSlowHeartbeatReplyCrossingPreviousLease(t *testing.T) {
	t.Parallel()
	p := newPeer()
	doneExec := make(chan struct{})
	started := make(chan struct{}, 1)
	cancelled := atomic.Bool{}
	ctx := run(t, p, 1, func(ctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
		started <- struct{}{}
		select {
		case <-doneExec:
			return anypb.New(wrapperspb.String("slow-hb-ok"))
		case <-ctx.Done():
			cancelled.Store(true)
			return nil, ctx.Err()
		}
	})
	// Wait for one initial idle heartbeat (ticks at t=1s, 2s, ...), then fail
	// heartbeats and offer the task ~400ms after the tick so leaseEnds = t + 19.4s.
	// At the +19s tick (t + 19.0s < leaseEnds), allow the heartbeat through with a
	// 700ms delay so the reply arrives at t + 19.7s (past previous leaseEnds).
	receive(t, ctx, p.heartbeats)
	oldInst := *p.lastHeartbeatInst.Load()
	p.heartbeatFailure.Store(true)
	time.Sleep(400 * time.Millisecond)
	p.offers <- offer("slow-hb", time.Minute)
	receive(t, ctx, started)

	time.Sleep(18100 * time.Millisecond)
	p.heartbeatDelayNs.Store(int64(700 * time.Millisecond))
	p.heartbeatFailure.Store(false)
	for {
		if active := receive(t, ctx, p.heartbeats); len(active) == 1 && active[0] == "slow-hb" {
			break
		}
	}
	p.heartbeatDelayNs.Store(0)
	if cancelled.Load() {
		t.Fatal("slow confirmed heartbeat reply unexpectedly cancelled execution")
	}
	if curInst := *p.lastHeartbeatInst.Load(); curInst != oldInst {
		t.Fatalf("slow confirmed heartbeat reply rotated session: old=%q cur=%q", oldInst, curInst)
	}
	p.ack.Store(true)
	close(doneExec)
	if req := receive(t, ctx, p.reports); req.GetExecutionId() != "slow-hb" || req.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		t.Fatalf("slow-hb report = %v, want SUCCEEDED", req)
	}
}

func TestWorkerRetriesResultAcrossBriefHeartbeatOutage(t *testing.T) {
	t.Parallel()
	p := newPeer()
	p.offers <- offer("brief", time.Minute)
	finish := make(chan struct{})
	ctx := run(t, p, 1, func(ctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
		select {
		case <-finish:
			return anypb.New(wrapperspb.String("brief-ok"))
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	for len(receive(t, ctx, p.heartbeats)) != 1 {
	}
	p.heartbeatFailure.Store(true)
	close(finish)
	original := receive(t, ctx, p.reports)
	if original.GetExecutionId() != "brief" || original.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		t.Fatalf("unexpected original result: %v", original)
	}
	time.Sleep(2 * time.Second)
	p.heartbeatFailure.Store(false)
	p.ack.Store(true)
	for {
		retry := receive(t, ctx, p.reports)
		if proto.Equal(retry, original) {
			break
		}
	}
	for len(receive(t, ctx, p.heartbeats)) != 0 {
	}
}

func TestIdleWorkerBoundsEmptyPullsAcrossSlots(t *testing.T) {
	measureEmptyPulls := func(slots int) int32 {
		p := newPeer()
		p.acceptAllTypes = true
		handlers := make([]worker.Handler, 4)
		for i := range handlers {
			handlers[i] = worker.Handler{
				TaskType: string(rune('a' + i)), TaskVersion: 1,
				Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) { return nil, nil },
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- worker.Run(ctx, p, slots, handlers...) }()
		time.Sleep(200 * time.Millisecond)
		cancel()
		<-done
		return p.pullCount.Load()
	}

	singleSlotPulls := measureEmptyPulls(1)
	multiSlotPulls := measureEmptyPulls(8)
	if singleSlotPulls < 4 || multiSlotPulls > singleSlotPulls*2 {
		t.Fatalf("empty pulls did not stay bounded across slots: 1 slot=%d, 8 slots=%d (want >=4 and 8-slot <= 2x 1-slot)", singleSlotPulls, multiSlotPulls)
	}

	p := newPeer()
	p.acceptAllTypes = true
	p.ack.Store(true)
	var running atomic.Int32
	allRunning, release := make(chan struct{}), make(chan struct{})
	handlers := make([]worker.Handler, 4)
	for i := range handlers {
		handlers[i] = worker.Handler{
			TaskType: string(rune('a' + i)), TaskVersion: 1,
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
	go func() { done <- worker.Run(ctx, p, 8, handlers...) }()
	t.Cleanup(func() { cancel(); <-done })

	for i := range 8 {
		p.offers <- offer(string(rune('1'+i)), time.Minute)
	}
	select {
	case <-allRunning:
	case <-ctx.Done():
		t.Fatalf("all 8 slots did not run concurrently (running=%d)", running.Load())
	}
	close(release)
	for range 8 {
		receive(t, ctx, p.reports)
	}
}
