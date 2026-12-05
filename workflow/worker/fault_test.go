package worker_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/worker"
)

type chaosPeer struct {
	mu       sync.Mutex
	rng      *rand.Rand
	offers   []*pb.AssignedTask
	settled  map[string]pb.CompletionStatus
	revoked  map[string]bool
	conflict map[string]bool
	dropNext map[string]bool
	faultPct int
}

func newChaosPeer(seed uint64, tasks []*pb.AssignedTask, faultPct int) *chaosPeer {
	return &chaosPeer{
		rng:      rand.New(rand.NewPCG(seed, seed^0x9e3779b9)),
		offers:   slices.Clone(tasks),
		settled:  map[string]pb.CompletionStatus{},
		revoked:  map[string]bool{},
		conflict: map[string]bool{},
		dropNext: map[string]bool{},
		faultPct: faultPct,
	}
}

func (p *chaosPeer) maybeTransientLocked() error {
	if p.rng.IntN(100) >= p.faultPct {
		return nil
	}
	errs := []codes.Code{
		codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted,
		codes.Aborted, codes.Internal, codes.Unknown, codes.Canceled,
	}
	return status.Error(errs[p.rng.IntN(len(errs))], "injected transient rpc fault")
}

func (p *chaosPeer) PullTask(ctx context.Context, _ *pb.PullTaskRequest, _ ...grpc.CallOption) (*pb.PullTaskResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.maybeTransientLocked(); err != nil {
		return nil, err
	}
	if len(p.offers) == 0 {
		return &pb.PullTaskResponse{}, nil
	}
	task := p.offers[0]
	p.offers = p.offers[1:]
	return &pb.PullTaskResponse{Task: task}, nil
}

func (p *chaosPeer) Heartbeat(_ context.Context, req *pb.HeartbeatRequest, _ ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.maybeTransientLocked(); err != nil {
		return nil, err
	}
	var cancel []string
	for _, id := range req.GetActiveExecutionIds() {
		if p.revoked[id] {
			cancel = append(cancel, id)
		}
	}
	return &pb.HeartbeatResponse{CancelExecutionIds: cancel}, nil
}

func (p *chaosPeer) ReportResult(_ context.Context, req *pb.CompleteRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	id := req.GetExecutionId()
	if p.revoked[id] {
		return nil, status.Error(codes.FailedPrecondition, "execution lost")
	}
	if p.conflict[id] {
		p.settled[id] = req.GetStatus()
		return nil, status.Error(codes.AlreadyExists, "conflicting result")
	}
	if err := p.maybeTransientLocked(); err != nil {
		return nil, err
	}
	// Simulate server accepting result but dropping the response once (idempotent retry).
	if p.dropNext[id] {
		delete(p.dropNext, id)
		p.settled[id] = req.GetStatus()
		return nil, status.Error(codes.Unavailable, "response dropped after commit")
	}
	p.settled[id] = req.GetStatus()
	return &emptypb.Empty{}, nil
}

func TestWorkerSurvivesRPCFaultStormWithSlotReuse(t *testing.T) {
	// Capture slog.Default because AlreadyExists intentionally logs an ERROR line.
	var logBuf bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
	defer slog.SetDefault(prev)

	const total = 10
	tasks := make([]*pb.AssignedTask, total)
	for i := range total {
		tasks[i] = offer(fmt.Sprintf("exec-%d", i), 15*time.Second)
	}
	cp := newChaosPeer(20261205, tasks, 25)
	cp.revoked["exec-2"] = true
	cp.conflict["exec-5"] = true
	cp.dropNext["exec-1"] = true
	cp.dropNext["exec-7"] = true

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, cp, 4,
			worker.Handler{
				TaskType: "test", TaskVersion: 1,
				Execute: func(hctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
					if task.GetExecutionId() == "exec-2" {
						select {
						case <-hctx.Done():
							return nil, hctx.Err()
						case <-time.After(100 * time.Millisecond):
							return nil, errors.New("revoked before ack")
						}
					}
					if task.GetExecutionId() == "exec-4" {
						return nil, errors.New("business failure")
					}
					return anypb.New(wrapperspb.String(task.GetExecutionId()))
				},
			},
		)
	}()

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		cp.mu.Lock()
		n := len(cp.settled)
		remaining := len(cp.offers)
		cp.mu.Unlock()
		if remaining == 0 && n == total-1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("worker.Run returned %v, want context.Canceled", err)
	}

	cp.mu.Lock()
	defer cp.mu.Unlock()
	if len(cp.offers) != 0 {
		t.Fatalf("%d offers left unpulled after fault storm", len(cp.offers))
	}
	for i := range total {
		id := fmt.Sprintf("exec-%d", i)
		if id == "exec-2" {
			continue
		}
		want := pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED
		if id == "exec-4" {
			want = pb.CompletionStatus_COMPLETION_STATUS_FAILED
		}
		if got := cp.settled[id]; got != want {
			t.Fatalf("%s settled status = %v, want %v", id, got, want)
		}
	}
	if !strings.Contains(logBuf.String(), "conflicting result") {
		t.Fatalf("expected AlreadyExists conflict log, got %q", logBuf.String())
	}
}

func TestWorkerRevocationDuringReportRetryReleasesSlotImmediately(t *testing.T) {
	p := newPeer()
	p.offers <- offer("y", time.Minute)
	var secondStarted atomic.Bool
	p.offers <- offer("next", time.Minute)

	revokeY := atomic.Bool{}
	client := &revokeHookPeer{peer: p, revokeY: &revokeY}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, client, 1, worker.Handler{
			TaskType: "test", TaskVersion: 1,
			Execute: func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
				if task.GetExecutionId() == "next" {
					secondStarted.Store(true)
				}
				return anypb.New(wrapperspb.String(task.GetExecutionId()))
			},
		})
	}()
	t.Cleanup(func() { cancel(); <-done })

	// First report for "y" fails with Unavailable; keep "y" unacknowledged so only Heartbeat revocation can free the slot.
	first := receive(t, ctx, p.reports)
	if first.GetExecutionId() != "y" {
		t.Fatalf("first report = %v, want y", first)
	}
	revokeY.Store(true)

	rep := receive(t, ctx, p.reports)
	for rep.GetExecutionId() == "y" {
		rep = receive(t, ctx, p.reports)
	}
	if rep.GetExecutionId() != "next" || !secondStarted.Load() {
		t.Fatalf("slot not released after revocation: got %v, secondStarted=%t", rep, secondStarted.Load())
	}
}

type revokeHookPeer struct {
	*peer
	revokeY *atomic.Bool
}

func (r *revokeHookPeer) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest, opts ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	if r.revokeY.Load() && slices.Contains(req.GetActiveExecutionIds(), "y") {
		return &pb.HeartbeatResponse{CancelExecutionIds: []string{"y"}}, nil
	}
	return r.peer.Heartbeat(ctx, req, opts...)
}

func (r *revokeHookPeer) ReportResult(ctx context.Context, req *pb.CompleteRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	r.peer.ack.Store(req.GetExecutionId() != "y")
	return r.peer.ReportResult(ctx, req, opts...)
}

func TestWorkerRejectsInvalidConfigAndNonTransientErrors(t *testing.T) {
	p := newPeer()
	validH := worker.Handler{TaskType: "test", TaskVersion: 1, Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) { return nil, nil }}

	for _, tc := range []struct {
		name     string
		client   pb.WorkerSchedulerClient
		slots    int
		handlers []worker.Handler
	}{
		{"nil client", nil, 1, []worker.Handler{validH}},
		{"zero slots", p, 0, []worker.Handler{validH}},
		{"no handlers", p, 1, nil},
		{"blank type", p, 1, []worker.Handler{{TaskType: "  ", TaskVersion: 1, Execute: validH.Execute}}},
		{"zero version", p, 1, []worker.Handler{{TaskType: "test", TaskVersion: 0, Execute: validH.Execute}}},
		{"nil execute", p, 1, []worker.Handler{{TaskType: "test", TaskVersion: 1}}},
	} {
		if err := worker.Run(context.Background(), tc.client, tc.slots, tc.handlers...); err == nil {
			t.Errorf("%s: expected error, got nil", tc.name)
		}
	}

	// Malformed AssignedTask from Scheduler must terminate Run cleanly without hanging.
	p.offers <- &pb.AssignedTask{WorkflowId: "wf", StepName: "s", ExecutionId: ""}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := worker.Run(ctx, p, 2, validH); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("malformed task returned %v, want validation error", err)
	}
}
