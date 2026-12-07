package worker_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"slices"
	"sync"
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
	offers           chan *pb.AssignedTask
	heartbeats       chan []string
	reports          chan *pb.CompleteRequest
	ack              atomic.Bool
	heartbeatFailure atomic.Bool
	revokeID         atomic.Pointer[string]
	conflictID       atomic.Pointer[string]
	acceptAllTypes   bool
}

func (p *peer) PullTask(_ context.Context, req *pb.PullTaskRequest, _ ...grpc.CallOption) (*pb.PullTaskResponse, error) {
	if req.GetInstanceId() == "" || (!p.acceptAllTypes && req.GetTaskType() != "test") || req.GetTaskVersion() != 1 {
		return nil, status.Error(codes.InvalidArgument, "missing instance or capability")
	}
	select {
	case task := <-p.offers:
		return &pb.PullTaskResponse{Task: task}, nil
	default:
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
	// A brief heartbeat outage must not discard the unacknowledged result.
	p.heartbeatFailure.Store(true)
	time.Sleep(1200 * time.Millisecond)
	p.heartbeatFailure.Store(false)
	p.ack.Store(true)
	if retry := receive(t, ctx, p.reports); !proto.Equal(retry, report) {
		t.Fatalf("result changed: %v -> %v", report, retry)
	}
	for len(receive(t, ctx, p.heartbeats)) != 0 {
	}
}

func TestWorkflowDeadlineAndRemainingOverflow(t *testing.T) {
	p := newPeer()
	p.offers <- offer("short", 180*time.Millisecond)
	p.offers <- &pb.AssignedTask{WorkflowId: "wf", StepName: "overflow", ExecutionId: "overflow", WorkflowRemainingMs: math.MaxInt64}
	cancelled := make(chan error, 1)
	ctx := run(t, p, 2, func(ctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
		if task.GetExecutionId() == "short" {
			<-ctx.Done()
			cancelled <- ctx.Err()
			return nil, ctx.Err()
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return anypb.New(wrapperspb.String("ok"))
	})
	if err := receive(t, ctx, cancelled); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected workflow deadline, got %v", err)
	}
	p.ack.Store(true)
	if rep := receive(t, ctx, p.reports); rep.GetExecutionId() != "overflow" || rep.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		t.Fatalf("unexpected report = %v, want overflow SUCCEEDED (and no report for short)", rep)
	}
}

func TestWorkerReleasesSlotOnConflictAndRevocationDuringReportRetry(t *testing.T) {
	// Silence the expected slog.Error emitted for the injected AlreadyExists conflict.
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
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
	if rep.GetExecutionId() != "final" {
		t.Fatalf("got report=%v, want final", rep)
	}
}

func TestWorkerRunsAllSlotsConcurrentlyAcrossHandlers(t *testing.T) {
	p := newPeer()
	p.acceptAllTypes = true
	p.ack.Store(true)
	var running atomic.Int32
	allRunning, release := make(chan struct{}), make(chan struct{})
	exec := func(ctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
		if running.Add(1) == 4 {
			close(allRunning)
		}
		select {
		case <-release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, p, 4,
			worker.Handler{TaskType: "a", TaskVersion: 1, Execute: exec},
			worker.Handler{TaskType: "b", TaskVersion: 1, Execute: exec},
		)
	}()
	t.Cleanup(func() { cancel(); <-done })
	for i := range 4 {
		p.offers <- offer(string(rune('1'+i)), time.Minute)
	}
	select {
	case <-allRunning:
	case <-ctx.Done():
		t.Fatalf("all 4 slots did not run concurrently (running=%d)", running.Load())
	}
	close(release)
	for range 4 {
		receive(t, ctx, p.reports)
	}
}

type routedPeer struct {
	peer
	offersByType map[string]chan *pb.AssignedTask
	pullsByType  map[string]*atomic.Int32
	onPull       func(taskType string)
}

func (p *routedPeer) PullTask(ctx context.Context, req *pb.PullTaskRequest, _ ...grpc.CallOption) (*pb.PullTaskResponse, error) {
	if c := p.pullsByType[req.GetTaskType()]; c != nil {
		c.Add(1)
	}
	if p.onPull != nil {
		p.onPull(req.GetTaskType())
	}
	if ch := p.offersByType[req.GetTaskType()]; ch != nil {
		select {
		case task := <-ch:
			return &pb.PullTaskResponse{Task: task}, nil
		default:
		}
	}
	return &pb.PullTaskResponse{}, nil
}

func TestWorkerPerHandlerCooldownAndConcurrentHotPull(t *testing.T) {
	t.Run("cooldown_skips_empty_handler_while_hot_handler_drains", func(t *testing.T) {
		const total = 20
		rp := &routedPeer{
			peer: *newPeer(),
			offersByType: map[string]chan *pb.AssignedTask{
				"work": make(chan *pb.AssignedTask, total),
				"join": make(chan *pb.AssignedTask, 1),
			},
			pullsByType: map[string]*atomic.Int32{
				"work": new(atomic.Int32),
				"join": new(atomic.Int32),
			},
		}
		rp.ack.Store(true)
		for i := range total {
			rp.offersByType["work"] <- offer(string(rune('a'+i)), time.Minute)
		}
		var doneCount atomic.Int32
		allDone := make(chan struct{})
		exec := func(_ context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
			if doneCount.Add(1) == total {
				close(allDone)
			}
			return nil, nil
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- worker.Run(ctx, rp, 2,
				worker.Handler{TaskType: "work", TaskVersion: 1, Execute: exec},
				worker.Handler{TaskType: "join", TaskVersion: 1, Execute: exec},
			)
		}()
		t.Cleanup(func() { cancel(); <-errCh })

		select {
		case <-allDone:
		case <-ctx.Done():
			t.Fatalf("timed out draining work tasks (%d/%d)", doneCount.Load(), total)
		}
		// With per-handler cooldown (20ms), empty "join" should be probed at most a couple times
		// while 20 fast "work" tasks drain in <5ms, instead of ~20 alternating empty pulls.
		if got := rp.pullsByType["join"].Load(); got > 3 {
			t.Fatalf("empty handler 'join' polled %d times while draining %d 'work' tasks, want <= 3", got, total)
		}
	})

	t.Run("hot_slots_pull_concurrently", func(t *testing.T) {
		var inFlight atomic.Int32
		bothInFlight := make(chan struct{})
		var closeOnce sync.Once
		rp := &routedPeer{
			peer: *newPeer(),
			offersByType: map[string]chan *pb.AssignedTask{
				"work": make(chan *pb.AssignedTask, 4),
			},
			pullsByType: map[string]*atomic.Int32{"work": new(atomic.Int32)},
		}
		rp.ack.Store(true)
		for i := range 4 {
			rp.offersByType["work"] <- offer(string(rune('1'+i)), time.Minute)
		}
		rp.onPull = func(string) {
			if inFlight.Add(1) >= 2 {
				closeOnce.Do(func() { close(bothInFlight) })
			}
			select {
			case <-bothInFlight:
			case <-time.After(300 * time.Millisecond):
			}
			inFlight.Add(-1)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- worker.Run(ctx, rp, 2, worker.Handler{
				TaskType: "work", TaskVersion: 1,
				Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) { return nil, nil },
			})
		}()
		t.Cleanup(func() { cancel(); <-errCh })

		select {
		case <-bothInFlight:
		case <-time.After(500 * time.Millisecond):
			t.Fatal("hot worker slots serialized PullTask instead of pulling concurrently")
		}
	})

	t.Run("stale_hot_pull_does_not_clear_cold_probe_token", func(t *testing.T) {
		var callNum atomic.Int32
		var coldConcurrent atomic.Int32
		var maxColdConcurrent atomic.Int32
		staleStarted := make(chan struct{})
		releaseStale := make(chan struct{})
		coldProbeStarted := make(chan struct{})
		releaseColdProbe := make(chan struct{})
		var staleOnce, probeOnce sync.Once

		rp := &routedPeer{
			peer:         *newPeer(),
			offersByType: map[string]chan *pb.AssignedTask{},
			pullsByType:  map[string]*atomic.Int32{"work": new(atomic.Int32)},
		}
		rp.ack.Store(true)
		rp.onPull = func(string) {
			n := callNum.Add(1)
			switch {
			case n == 1:
				// Hot pull #1 hangs past the 20ms cooldown so a cold probe starts while it is in flight.
				staleOnce.Do(func() { close(staleStarted) })
				<-releaseStale
			case n <= 3:
				// Hot pulls #2/#3 return empty immediately, transitioning the handler to cold cooldown.
			default:
				// Cold probes after cooldown: only 1 probe may run concurrently even after stale hot pull #1 finishes.
				cur := coldConcurrent.Add(1)
				for {
					prev := maxColdConcurrent.Load()
					if cur <= prev || maxColdConcurrent.CompareAndSwap(prev, cur) {
						break
					}
				}
				probeOnce.Do(func() { close(coldProbeStarted) })
				<-releaseColdProbe
				coldConcurrent.Add(-1)
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		errCh := make(chan error, 1)
		go func() {
			errCh <- worker.Run(ctx, rp, 3, worker.Handler{
				TaskType: "work", TaskVersion: 1,
				Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) { return nil, nil },
			})
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-releaseStale:
			default:
				close(releaseStale)
			}
			select {
			case <-releaseColdProbe:
			default:
				close(releaseColdProbe)
			}
			<-errCh
		})

		select {
		case <-staleStarted:
		case <-ctx.Done():
			t.Fatal("stale hot pull never started")
		}
		select {
		case <-coldProbeStarted:
		case <-ctx.Done():
			t.Fatal("cold probe never started after cooldown")
		}
		// Completing the stale hot pull must NOT clear the active cold probe token.
		close(releaseStale)
		time.Sleep(35 * time.Millisecond)
		close(releaseColdProbe)
		if got := maxColdConcurrent.Load(); got != 1 {
			t.Fatalf("max concurrent cold probes = %d, want 1", got)
		}
	})
}
