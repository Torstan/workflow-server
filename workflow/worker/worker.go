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
)

// Handler executes one business task type and version. Execute owns the task
// until it returns, and must stop when ctx is cancelled. External effects that
// may be retried use workflow ID, step name and business operation as their key.
type Handler struct {
	TaskType    string
	TaskVersion int32
	Execute     func(context.Context, *pb.AssignedTask) (*anypb.Any, error)
}

var instanceID, instanceIDErr = processInstanceID()

func processInstanceID() (string, error) {
	started := time.Now().UnixMicro()
	host, err := os.Hostname()
	if err != nil {
		return "", err
	}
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
	if instanceIDErr != nil {
		return fmt.Errorf("create worker instance ID: %w", instanceIDErr)
	}
	r := runner{
		client: client,
		active: make(map[string]*execution),
		probe:  make(chan struct{}, 1),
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
	err := <-stopped
	stop()
	for range slots {
		<-stopped
	}
	return err
}

type runner struct {
	client pb.WorkerSchedulerClient
	probe  chan struct{}
	next   int // guarded by probe token
	mu     sync.Mutex
	active map[string]*execution
}

type execution struct {
	reportCtx context.Context
	revoke    context.CancelFunc
	leaseEnds time.Time // guarded by runner.mu
	timer     *time.Timer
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
		task, handler, start, err := r.probeOnce(ctx, handlers)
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
		if err := r.execute(ctx, handler, task, start); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (r *runner) probeOnce(ctx context.Context, handlers []Handler) (*pb.AssignedTask, Handler, time.Time, error) {
	for range handlers {
		if err := ctx.Err(); err != nil {
			return nil, Handler{}, time.Time{}, err
		}
		h := handlers[r.next]
		r.next = (r.next + 1) % len(handlers)
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, lossTimeout)
		reply, err := r.client.PullTask(call, &pb.PullTaskRequest{InstanceId: instanceID, TaskType: h.TaskType, TaskVersion: h.TaskVersion})
		cancel()
		if err != nil && !transient(err) {
			return nil, Handler{}, time.Time{}, fmt.Errorf("pull %s: %w", h.TaskType, err)
		}
		if err == nil && reply.GetTask() != nil {
			return reply.GetTask(), h, start, nil
		}
	}
	return nil, Handler{}, time.Time{}, nil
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

func (r *runner) execute(ctx context.Context, h Handler, task *pb.AssignedTask, start time.Time) error {
	if task.GetExecutionId() == "" || task.GetWorkflowId() == "" || task.GetStepName() == "" {
		return errors.New("scheduler returned task without workflow, step or execution ID")
	}
	deadline := start.Add(time.Duration(remainingDurationNanos(task.GetWorkflowRemainingMs())))
	reportCtx, revoke := context.WithDeadline(ctx, deadline)
	defer revoke()
	workCtx, stopWork := context.WithCancel(reportCtx)
	defer stopWork()
	e := &execution{reportCtx: reportCtx, revoke: revoke, leaseEnds: start.Add(lossTimeout)}
	id := task.GetExecutionId()
	r.mu.Lock()
	now := time.Now()
	if !e.canReport(now) || !now.Before(e.leaseEnds) {
		r.mu.Unlock()
		return nil
	}
	e.timer = time.AfterFunc(time.Until(e.leaseEnds), func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		// A renewal may have moved the deadline while this callback waited.
		if !time.Now().Before(e.leaseEnds) {
			stopWork()
		}
	})
	r.active[id] = e
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		e.timer.Stop()
		delete(r.active, id)
	}()

	result := &pb.CompleteRequest{InstanceId: instanceID, WorkflowId: task.GetWorkflowId(), StepName: task.GetStepName(), ExecutionId: id}
	output, err := h.Execute(workCtx, task)
	r.mu.Lock()
	if !time.Now().Before(e.leaseEnds) {
		// The handler stopped without a result sent in time. An idle slot may
		// still be keeping the instance online, so this grant needs a result.
		err = errors.New("worker heartbeat confirmation expired")
	}
	r.mu.Unlock()
	if err != nil {
		result.Status, result.ErrorMessage = pb.CompletionStatus_COMPLETION_STATUS_FAILED, err.Error()
	} else {
		result.Status, result.Output = pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, output
	}
	for e.canReport(time.Now()) {
		call, finish := context.WithTimeout(reportCtx, heartbeatInterval)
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
		pause(reportCtx, heartbeatInterval)
	}
	return nil
}

// Local heartbeat loss stops the handler. Its result can still be settled
// until the workflow deadline or an explicit revocation.
func (e *execution) canReport(now time.Time) bool {
	deadline, _ := e.reportCtx.Deadline()
	return e.reportCtx.Err() == nil && now.Before(deadline)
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
		r.mu.Lock()
		now := time.Now()
		ids := make([]string, 0, len(r.active))
		for id, e := range r.active {
			if e.canReport(now) {
				ids = append(ids, id)
			}
		}
		r.mu.Unlock()
		start := time.Now()
		call, cancel := context.WithTimeout(ctx, heartbeatInterval)
		reply, err := r.client.Heartbeat(call, &pb.HeartbeatRequest{InstanceId: instanceID, ActiveExecutionIds: ids})
		cancel()
		if err != nil {
			if !transient(err) {
				return fmt.Errorf("worker heartbeat: %w", err)
			}
			continue
		}
		r.mu.Lock()
		now = time.Now()
		for _, id := range ids {
			e := r.active[id]
			if e == nil || !e.canReport(now) {
				continue
			}
			if slices.Contains(reply.GetCancelExecutionIds(), id) {
				e.revoke()
				continue
			}
			if now.Before(e.leaseEnds) {
				e.leaseEnds = start.Add(lossTimeout)
				e.timer.Reset(time.Until(e.leaseEnds))
			}
		}
		r.mu.Unlock()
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
