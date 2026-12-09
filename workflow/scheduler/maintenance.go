package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"
)

const (
	workerSessionRetention = 24 * time.Hour
	maintenanceStepTimeout = 30 * time.Second
)

// RunConfig controls periodic DAG maintenance.
type RunConfig struct {
	PollInterval time.Duration
	// WorkflowRetention deletes terminal workflows older than this duration when > 0.
	// Zero disables completed-workflow pruning.
	WorkflowRetention time.Duration
}

func (s *Scheduler) Run(ctx context.Context, c RunConfig) error {
	if c.PollInterval <= 0 {
		return errors.New("scheduler poll interval must be positive")
	}
	if c.WorkflowRetention < 0 {
		return errors.New("scheduler workflow retention must be non-negative")
	}
	log := slog.Default()
	maint := time.NewTicker(c.PollInterval)
	defer maint.Stop()
	run := func(name string, fn func(context.Context) error) bool {
		if ctx.Err() != nil {
			return false
		}
		stepCtx, cancel := context.WithTimeout(ctx, maintenanceStepTimeout)
		err := fn(stepCtx)
		cancel()
		if err != nil {
			if ctx.Err() == context.Canceled && onlyContextError(ctx, err, context.Canceled) {
				log.Info(name, "err", err)
			} else {
				log.Error(name, "err", err)
			}
		}
		return true
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-maint.C:
			if !run("expire workflows", s.repo.ExpireWorkflows) ||
				!run("reclaim worker executions", s.repo.ReclaimExpiredTasks) ||
				!run("prune worker sessions", func(stepCtx context.Context) error {
					return s.repo.PruneExpiredWorkerSessions(stepCtx, workerSessionRetention)
				}) ||
				(c.WorkflowRetention > 0 && !run("prune completed workflows", func(stepCtx context.Context) error {
					return s.repo.PruneCompletedWorkflows(stepCtx, c.WorkflowRetention)
				})) {
				return nil
			}
		}
	}
}

// onlyContextError reports whether every leaf cause in err matches target (or
// os.ErrDeadlineExceeded when ctx ended with target, covering pgx/pgconn
// aborting an in-flight socket write via SetDeadline without wrapping ctx.Err()).
// A cancellation in one connection attempt never hides a database failure in another.
func onlyContextError(ctx context.Context, err, target error) bool {
	if err == nil {
		return false
	}
	var group interface{ Unwrap() []error }
	if errors.As(err, &group) {
		if causes := group.Unwrap(); len(causes) > 0 {
			for _, cause := range causes {
				if !onlyContextError(ctx, cause, target) {
					return false
				}
			}
			return true
		}
	}
	if errors.Is(err, target) {
		return true
	}
	return ctx.Err() == target &&
		errors.Is(err, os.ErrDeadlineExceeded) &&
		!errors.Is(err, context.DeadlineExceeded)
}
