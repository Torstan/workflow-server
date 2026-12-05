package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"
)

const workerSessionRetention = 24 * time.Hour

// RunConfig controls periodic DAG maintenance.
type RunConfig struct {
	PollInterval time.Duration
	// ClaimBatch limits the number of REPORTING workflows completed per cycle.
	ClaimBatch int
}

func (s *Scheduler) Run(ctx context.Context, c RunConfig) error {
	if c.PollInterval <= 0 {
		return errors.New("scheduler poll interval must be positive")
	}
	if c.ClaimBatch <= 0 {
		return errors.New("scheduler claim batch must be positive")
	}
	log := slog.Default()
	maint := time.NewTicker(c.PollInterval)
	defer maint.Stop()
	steps := []struct {
		name string
		fn   func() error
	}{
		{"expire workflows", func() error { return s.repo.ExpireWorkflows(ctx) }},
		{"reclaim worker executions", func() error { return s.repo.ReclaimExpiredTasks(ctx) }},
		{"promote dependencies", func() error { return s.repo.PromoteDependencies(ctx) }},
		{"reconcile workflows", func() error { return s.repo.ReconcileWorkflows(ctx) }},
		{"complete reporting workflows", func() error { return s.repo.CompleteReportingWorkflows(ctx, c.ClaimBatch) }},
		{"prune worker sessions", func() error { return s.repo.PruneExpiredWorkerSessions(ctx, workerSessionRetention) }},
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
				if err := step.fn(); err != nil {
					logMaintenanceError(log, ctx, step.name, err)
					if ctx.Err() != nil {
						return nil
					}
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
