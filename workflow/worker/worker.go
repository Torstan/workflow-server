// Package worker runs handlers for tasks pulled from a workflow Scheduler.
package worker

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	pb "workflow-server/gen/workflow/worker"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
)

const (
	heartbeatInterval = time.Second
	emptyPollInterval = 20 * time.Millisecond
	lossTimeout       = 20 * time.Second
	// Keep two heartbeat ticks of margin so the 1s heartbeat loop cancels local
	// work in [18s, 19s], strictly before the scheduler's 20s reclamation threshold.
	localLossTimeout = lossTimeout - 2*heartbeatInterval
)

// Handler executes one business task type and version. Execute owns the task
// until it returns, and must stop when ctx is cancelled. External effects that
// may be retried use workflow ID, step name and business operation as their key.
type Handler struct {
	TaskType    string
	TaskVersion int32
	Execute     func(context.Context, *pb.AssignedTask) (*anypb.Any, error)
}

func newInstanceID(host string) string {
	var random [12]byte
	if _, err := rand.Read(random[:]); err != nil {
		panic(err)
	}
	return fmt.Sprintf("%s-%d-%x", host, time.Now().UnixMicro(), random)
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
	r := runner{
		client:     client,
		host:       host,
		instanceID: newInstanceID(host),
		active:     make(map[string]*execution),
		handlers:   make([]handlerState, len(handlers)),
		wake:       make(chan struct{}),
	}
	ctx, stop := context.WithCancel(ctx)
	stopped := make(chan error)
	go func() { stopped <- r.heartbeat(ctx) }()
	for range slots {
		go func() { stopped <- r.pull(ctx, handlers) }()
	}
	err = <-stopped
	stop()
	for range slots {
		<-stopped
	}
	return err
}

type handlerState struct {
	probing       bool
	cooldownUntil time.Time // non-zero means handler is cooling down after an empty pull
}

type runner struct {
	client     pb.WorkerSchedulerClient
	host       string
	mu         sync.Mutex
	instanceID string                // guarded by mu; rotated on local lease expiry
	active     map[string]*execution // guarded by mu; executions for current instanceID
	next       int                   // guarded by mu; round-robin cursor across handlers
	handlers   []handlerState        // guarded by mu; per-handler probe/cooldown state
	wake       chan struct{}         // guarded by mu; closed and replaced to broadcast wakeups
}

type execution struct {
	ctx       context.Context
	cancel    context.CancelFunc
	leaseEnds time.Time // guarded by runner.mu; advanced and expired only by heartbeat
}

// A slot stays with the same goroutine through Pull, Execute and result receipt.
// Hot handlers are pulled concurrently across free slots, while each empty
// handler cools down independently with a single probe token so idle polling
// stays O(handlers) without starving busy handlers.
func (r *runner) pull(ctx context.Context, handlers []Handler) error {
	for ctx.Err() == nil {
		idx, instID, probed, wait, wake := r.acquireHandler(time.Now())
		if idx < 0 {
			waitCtx(ctx, wait, wake)
			continue
		}
		h := handlers[idx]
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, lossTimeout)
		reply, err := r.client.PullTask(call, &pb.PullTaskRequest{InstanceId: instID, TaskType: h.TaskType, TaskVersion: h.TaskVersion})
		cancel()
		if err != nil && !transient(err) {
			r.recordPullResult(idx, probed, false)
			return fmt.Errorf("pull %s: %w", h.TaskType, err)
		}
		task := reply.GetTask()
		if err != nil || task == nil {
			r.recordPullResult(idx, probed, false)
			continue
		}
		r.recordPullResult(idx, probed, true)
		if err := r.execute(ctx, h, task, instID, start); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (r *runner) acquireHandler(now time.Time) (int, string, bool, time.Duration, <-chan struct{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := len(r.handlers)
	var minWait time.Duration
	for off := range n {
		i := (r.next + off) % n
		st := &r.handlers[i]
		if st.cooldownUntil.IsZero() {
			r.next = (i + 1) % n
			return i, r.instanceID, false, 0, nil
		}
		if st.probing {
			if minWait == 0 || emptyPollInterval < minWait {
				minWait = emptyPollInterval
			}
			continue
		}
		if wait := st.cooldownUntil.Sub(now); wait > 0 {
			if minWait == 0 || wait < minWait {
				minWait = wait
			}
			continue
		}
		st.probing = true
		r.next = (i + 1) % n
		return i, r.instanceID, true, 0, nil
	}
	if minWait <= 0 {
		minWait = emptyPollInterval
	}
	return -1, "", false, minWait, r.wake
}

func (r *runner) recordPullResult(idx int, probed, found bool) {
	r.mu.Lock()
	st := &r.handlers[idx]
	if probed {
		st.probing = false
	}
	if found {
		wasCold := !st.cooldownUntil.IsZero()
		st.cooldownUntil = time.Time{}
		if wasCold {
			close(r.wake)
			r.wake = make(chan struct{})
		}
	} else {
		st.cooldownUntil = time.Now().Add(emptyPollInterval)
	}
	r.mu.Unlock()
}

func waitCtx(ctx context.Context, d time.Duration, wake <-chan struct{}) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-wake:
	case <-ctx.Done():
	}
}

func remainingDuration(ms int64) time.Duration {
	if ms <= 0 {
		return 0
	}
	if ms > math.MaxInt64/int64(time.Millisecond) {
		return math.MaxInt64
	}
	return time.Duration(ms) * time.Millisecond
}

func (r *runner) execute(ctx context.Context, h Handler, task *pb.AssignedTask, instID string, start time.Time) error {
	if task.GetExecutionId() == "" || task.GetWorkflowId() == "" || task.GetStepName() == "" {
		return errors.New("scheduler returned task without workflow, step or execution ID")
	}
	execCtx, cancel := context.WithDeadline(ctx, start.Add(remainingDuration(task.GetWorkflowRemainingMs())))
	defer cancel()
	e := &execution{ctx: execCtx, cancel: cancel, leaseEnds: start.Add(localLossTimeout)}
	id := task.GetExecutionId()
	r.mu.Lock()
	if instID != r.instanceID || execCtx.Err() != nil || !time.Now().Before(e.leaseEnds) {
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
		waitCtx(execCtx, heartbeatInterval, nil)
	}
	return nil
}

// expireOrRotateLocked rotates the worker session to a fresh instance ID whenever
// any active execution hits its local heartbeat-loss deadline. Leaving the old
// instance ID permanently silent guarantees the scheduler reclaims all old RUNNING
// tasks after 20s even if network connectivity returns before reclamation or an
// ambiguous Heartbeat RPC was accepted by the server just before client timeout.
func (r *runner) expireOrRotateLocked(now time.Time) {
	for _, e := range r.active {
		if e.ctx.Err() == nil && !now.Before(e.leaseEnds) {
			for _, act := range r.active {
				act.cancel()
			}
			clear(r.active)
			r.instanceID = newInstanceID(r.host)
			return
		}
	}
}

func (r *runner) heartbeat(ctx context.Context) error {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		start := time.Now()
		r.mu.Lock()
		r.expireOrRotateLocked(start)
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
			r.expireOrRotateLocked(time.Now())
			r.mu.Unlock()
			continue
		}
		r.mu.Lock()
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
		r.expireOrRotateLocked(time.Now())
		r.mu.Unlock()
	}
}

func transient(err error) bool {
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled, codes.ResourceExhausted, codes.Aborted, codes.Unknown, codes.Internal:
		return true
	}
	return false
}
