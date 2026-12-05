package scheduler

import (
	"context"
	"errors"
	"log/slog"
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
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-maint.C:
			if x := s.repo.ExpireWorkflows(ctx); x != nil {
				logMaintenanceError(log, ctx, "expire workflows", x)
			}
			if x := s.repo.ReclaimExpiredTasks(ctx); x != nil {
				logMaintenanceError(log, ctx, "reclaim worker executions", x)
			}
			if x := s.repo.PromoteDependencies(ctx); x != nil {
				logMaintenanceError(log, ctx, "promote dependencies", x)
			}
			if x := s.repo.ReconcileWorkflows(ctx); x != nil {
				logMaintenanceError(log, ctx, "reconcile workflows", x)
			}
			if x := s.repo.CompleteReportingWorkflows(ctx, c.ClaimBatch); x != nil {
				logMaintenanceError(log, ctx, "complete reporting workflows", x)
			}
			if x := s.repo.PruneExpiredWorkerSessions(ctx, workerSessionRetention); x != nil {
				logMaintenanceError(log, ctx, "prune worker sessions", x)
			}
		}
	}
}

func logMaintenanceError(log *slog.Logger, ctx context.Context, operation string, err error) {
	if ctx.Err() == context.Canceled && onlyCancellation(err) {
		log.Info(operation, "err", err)
		return
	}
	log.Error(operation, "err", err)
}

// pgx can join errors from several connection attempts. A cancellation in one
// attempt must not hide a database failure in another.
func onlyCancellation(err error) bool {
	if !errors.Is(err, context.Canceled) {
		return false
	}
	var group interface{ Unwrap() []error }
	if errors.As(err, &group) {
		for _, cause := range group.Unwrap() {
			if !onlyCancellation(cause) {
				return false
			}
		}
	}
	return true
}
