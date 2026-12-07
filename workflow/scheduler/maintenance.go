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
	type maintenanceStep struct {
		name string
		fn   func(context.Context) error
	}
	steps := []maintenanceStep{
		{"expire workflows", s.repo.ExpireWorkflows},
		{"reclaim worker executions", s.repo.ReclaimExpiredTasks},
		{"promote dependencies", s.repo.PromoteDependencies},
		{"reconcile workflows", s.repo.ReconcileWorkflows},
		{"prune worker sessions", func(stepCtx context.Context) error {
			return s.repo.PruneExpiredWorkerSessions(stepCtx, workerSessionRetention)
		}},
	}
	if c.WorkflowRetention > 0 {
		steps = append(steps, maintenanceStep{
			"prune completed workflows",
			func(stepCtx context.Context) error {
				return s.repo.PruneCompletedWorkflows(stepCtx, c.WorkflowRetention)
			},
		})
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-maint.C:
			for _, step := range steps {
				if ctx.Err() != nil {
					return nil
				}
				stepCtx, cancelStep := context.WithTimeout(ctx, maintenanceStepTimeout)
				err := step.fn(stepCtx)
				cancelStep()
				if err != nil {
					logMaintenanceError(log, ctx, step.name, err)
				}
			}
		}
	}
}

func logMaintenanceError(log *slog.Logger, ctx context.Context, operation string, err error) {
	if ctx.Err() == context.Canceled && onlyContextError(ctx, err, context.Canceled) {
		log.Info(operation, "err", err)
		return
	}
	log.Error(operation, "err", err)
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
