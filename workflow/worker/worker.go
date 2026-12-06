// Package worker runs handlers for tasks pulled from a workflow Scheduler.
package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	pb "workflowmvp/gen/workflow/worker"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	heartbeatInterval = time.Second
	emptyPollInterval = 20 * time.Millisecond
	lossTimeout       = 20 * time.Second
	// Keep one heartbeat tick of margin so the heartbeat loop cancels local work
	// before the scheduler's 20-second reclamation threshold elapses.
	localLossTimeout = lossTimeout - heartbeatInterval
)

// Handler executes one business task type and version. Execute owns the task
// until it returns, and must stop when ctx is cancelled. External effects that
// may be retried use workflow ID, step name and business operation as their key.
type Handler struct {
	TaskType    string
	TaskVersion int32
	Execute     func(context.Context, *pb.AssignedTask) (*anypb.Any, error)
}

func newInstanceID(host string) (string, error) {
	started := time.Now().UnixMicro()
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s-%d-%x", host, started, random), nil
}

// Run serves all the process's task types with at most slots concurrent grants.
// It waits for its goroutines to stop and returns the error that stopped them,
// including ctx.Err() when the caller cancels. The caller owns the connection.
func Run(ctx context.Context, client pb.WorkerSchedulerClient, slots int, handlers ...Handler) error {
	if slots < 1 || len(handlers) == 0 || client == nil {
		return errors.New("worker requires a scheduler, at least one slot and a handler")
	}
	for _, h := range handlers {
		if strings.TrimSpace(h.TaskType) == "" || h.TaskVersion < 1 || h.Execute == nil {
			return errors.New("worker handler requires a task type, positive version and Execute")
		}
	}
	host, err := os.Hostname()
	if err != nil {
		return fmt.Errorf("create worker instance ID: %w", err)
	}
	initialID, err := newInstanceID(host)
	if err != nil {
		return fmt.Errorf("create worker instance ID: %w", err)
	}
	r := runner{
		client:     client,
		host:       host,
		instanceID: initialID,
		active:     make(map[string]*execution),
		probe:      make(chan struct{}, 1),
	}
	r.probe <- struct{}{}
	ctx, stop := context.WithCancel(ctx)
	stopped := make(chan error)
	go func() { stopped <- r.heartbeat(ctx) }()
	for range slots {
		go func() {
			stopped <- r.pull(ctx, handlers)
		}()
	}
	err = <-stopped
	stop()
	for range slots {
		<-stopped
	}
	return err
}

type runner struct {
	client     pb.WorkerSchedulerClient
	host       string
	probe      chan struct{}
	next       int // guarded by probe token
	mu         sync.Mutex
	instanceID string                // guarded by mu; rotated on local lease expiry
	active     map[string]*execution // guarded by mu; executions for current instanceID
}

type execution struct {
	ctx       context.Context
	cancel    context.CancelFunc
	leaseEnds time.Time // guarded by runner.mu; advanced and expired only by heartbeat
}

func (r *runner) currentInstanceID() string {
	r.mu.Lock()
	id := r.instanceID
	r.mu.Unlock()
	return id
}

// A slot stays with the same goroutine through Pull, Execute and result receipt.
// Idle slots share one probe token so empty polling stays O(handlers) rather than O(slots*handlers).
func (r *runner) pull(ctx context.Context, handlers []Handler) error {
	for ctx.Err() == nil {
		select {
		case <-r.probe:
		case <-ctx.Done():
			return ctx.Err()
		}
		task, handler, instID, start, err := r.probeOnce(ctx, handlers)
		if err != nil {
			r.probe <- struct{}{}
			return err
		}
		if task == nil {
			pause(ctx, emptyPollInterval)
			r.probe <- struct{}{}
			continue
		}
		r.probe <- struct{}{}
		if err := r.execute(ctx, handler, task, instID, start); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (r *runner) probeOnce(ctx context.Context, handlers []Handler) (*pb.AssignedTask, Handler, string, time.Time, error) {
	for range handlers {
		if err := ctx.Err(); err != nil {
			return nil, Handler{}, "", time.Time{}, err
		}
		h := handlers[r.next]
		r.next = (r.next + 1) % len(handlers)
		instID := r.currentInstanceID()
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, lossTimeout)
		reply, err := r.client.PullTask(call, &pb.PullTaskRequest{InstanceId: instID, TaskType: h.TaskType, TaskVersion: h.TaskVersion})
		cancel()
		if err != nil && !transient(err) {
			return nil, Handler{}, "", time.Time{}, fmt.Errorf("pull %s: %w", h.TaskType, err)
		}
		if err == nil && reply.GetTask() != nil {
			return reply.GetTask(), h, instID, start, nil
		}
	}
	return nil, Handler{}, "", time.Time{}, nil
}

const (
	maxSafeRemainingMs int64 = 9223372036854
	maxDurationNanos   int64 = 9223372036854775807
)

func remainingDurationNanos(remainingMs int64) int64 {
	if remainingMs <= 0 {
		return 0
	}
	if remainingMs > maxSafeRemainingMs {
		return maxDurationNanos
	}
	return remainingMs * 1000000
}

func (r *runner) execute(ctx context.Context, h Handler, task *pb.AssignedTask, instID string, start time.Time) error {
	if task.GetExecutionId() == "" || task.GetWorkflowId() == "" || task.GetStepName() == "" {
		return errors.New("scheduler returned task without workflow, step or execution ID")
	}
	deadline := start.Add(time.Duration(remainingDurationNanos(task.GetWorkflowRemainingMs())))
	execCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	e := &execution{ctx: execCtx, cancel: cancel, leaseEnds: start.Add(localLossTimeout)}
	id := task.GetExecutionId()
	r.mu.Lock()
	now := time.Now()
	if instID != r.instanceID || execCtx.Err() != nil || !now.Before(e.leaseEnds) {
		r.mu.Unlock()
		return nil
	}
	r.active[id] = e
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		if r.active[id] == e {
			delete(r.active, id)
		}
		r.mu.Unlock()
	}()

	result := &pb.CompleteRequest{InstanceId: instID, WorkflowId: task.GetWorkflowId(), StepName: task.GetStepName(), ExecutionId: id}
	output, err := h.Execute(execCtx, task)
	if execCtx.Err() != nil {
		return nil
	}
	if err != nil {
		result.Status, result.ErrorMessage = pb.CompletionStatus_COMPLETION_STATUS_FAILED, err.Error()
	} else {
		result.Status, result.Output = pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, output
	}
	for execCtx.Err() == nil {
		call, finish := context.WithTimeout(execCtx, heartbeatInterval)
		_, err := r.client.ReportResult(call, result)
		finish()
		switch status.Code(err) {
		case codes.OK, codes.FailedPrecondition:
			return nil
		case codes.AlreadyExists:
			slog.Error("scheduler has a conflicting result", "execution_id", id, "error", err)
			return nil
		}
		if !transient(err) {
			return fmt.Errorf("report result for %s: %w", id, err)
		}
		pause(execCtx, heartbeatInterval)
	}
	return nil
}

// expireOrRotateLocked rotates the worker session to a fresh instance ID whenever
// any active execution hits its local heartbeat-loss deadline. Leaving the old
// instance ID permanently silent guarantees the scheduler reclaims all old RUNNING
// tasks after 20s even if network connectivity returns inside [19s, 20s) or an
// ambiguous Heartbeat RPC was accepted by the server just before client timeout.
func (r *runner) expireOrRotateLocked(now time.Time) error {
	for _, e := range r.active {
		if e.ctx.Err() == nil && !now.Before(e.leaseEnds) {
			nextID, err := newInstanceID(r.host)
			if err != nil {
				return err
			}
			for _, act := range r.active {
				act.cancel()
			}
			clear(r.active)
			r.instanceID = nextID
			return nil
		}
	}
	return nil
}

func (r *runner) earliestLeaseLocked() (time.Time, bool) {
	var earliest time.Time
	for _, e := range r.active {
		if e.ctx.Err() != nil {
			continue
		}
		if earliest.IsZero() || e.leaseEnds.Before(earliest) {
			earliest = e.leaseEnds
		}
	}
	return earliest, !earliest.IsZero()
}

func (r *runner) heartbeat(ctx context.Context) error {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	leaseTimer := time.NewTimer(0)
	leaseTimer.Stop()
	defer leaseTimer.Stop()
	for {
		var expireC <-chan time.Time
		var wait time.Duration
		r.mu.Lock()
		now := time.Now()
		if earliest, ok := r.earliestLeaseLocked(); ok {
			wait = earliest.Sub(now)
			if wait <= 0 {
				rotErr := r.expireOrRotateLocked(now)
				r.mu.Unlock()
				if rotErr != nil {
					return fmt.Errorf("rotate worker instance ID: %w", rotErr)
				}
				continue
			}
		}
		r.mu.Unlock()
		if wait > 0 {
			leaseTimer.Reset(wait)
			expireC = leaseTimer.C
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-expireC:
			r.mu.Lock()
			rotErr := r.expireOrRotateLocked(time.Now())
			r.mu.Unlock()
			if rotErr != nil {
				return fmt.Errorf("rotate worker instance ID: %w", rotErr)
			}
			continue
		case <-ticker.C:
			leaseTimer.Stop()
		}
		start := time.Now()
		r.mu.Lock()
		if err := r.expireOrRotateLocked(start); err != nil {
			r.mu.Unlock()
			return fmt.Errorf("rotate worker instance ID: %w", err)
		}
		instID := r.instanceID
		ids := make([]string, 0, len(r.active))
		for id, e := range r.active {
			if e.ctx.Err() == nil {
				ids = append(ids, id)
			}
		}
		r.mu.Unlock()
		call, cancel := context.WithTimeout(ctx, heartbeatInterval)
		reply, err := r.client.Heartbeat(call, &pb.HeartbeatRequest{InstanceId: instID, ActiveExecutionIds: ids})
		cancel()
		if err != nil {
			if !transient(err) {
				return fmt.Errorf("worker heartbeat: %w", err)
			}
			r.mu.Lock()
			rotErr := r.expireOrRotateLocked(time.Now())
			r.mu.Unlock()
			if rotErr != nil {
				return fmt.Errorf("rotate worker instance ID: %w", rotErr)
			}
			continue
		}
		r.mu.Lock()
		now = time.Now()
		newLease := start.Add(localLossTimeout)
		for _, id := range ids {
			e := r.active[id]
			if e == nil || e.ctx.Err() != nil {
				continue
			}
			if slices.Contains(reply.GetCancelExecutionIds(), id) {
				e.cancel()
				continue
			}
			// Scheduler explicitly confirmed this execution on instID; renew its
			// lease even if the reply arrived just past the previous leaseEnds.
			e.leaseEnds = newLease
		}
		rotErr := r.expireOrRotateLocked(now)
		r.mu.Unlock()
		if rotErr != nil {
			return fmt.Errorf("rotate worker instance ID: %w", rotErr)
		}
	}
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-time.After(d):
	case <-ctx.Done():
	}
}

func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.ResourceExhausted, codes.Aborted, codes.Unknown, codes.Internal:
		return true
	}
	return false
}
