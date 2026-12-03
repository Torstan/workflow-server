package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"workflowmvp/workflow/scheduler/internal/store"
)

// Config controls periodic DAG maintenance.
type Config struct {
	// Deprecated: external workflow reporting has been retired.
	Owner        string
	PollInterval time.Duration
	// Deprecated: workflow completion uses a database transaction.
	LeaseDuration time.Duration
	// ClaimBatch limits the number of REPORTING workflows completed per cycle.
	ClaimBatch int
	// Deprecated: external workflow reporting has been retired.
	ReportRetry time.Duration
}

type Engine struct {
	Store  *store.Postgres
	Config Config
	Log    *slog.Logger
}

func (e *Engine) Run(ctx context.Context) error {
	maint := time.NewTicker(e.Config.PollInterval)
	defer maint.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-maint.C:
			if _, x := e.Store.ExpireWorkflows(ctx); x != nil {
				e.logMaintenanceError(ctx, "expire workflows", x)
			}
			if x := e.Store.ReclaimExpiredTasks(ctx); x != nil {
				e.logMaintenanceError(ctx, "reclaim worker executions", x)
			}
			if _, x := e.Store.PromoteDependencies(ctx); x != nil {
				e.logMaintenanceError(ctx, "promote dependencies", x)
			}
			if x := e.Store.ReconcileWorkflows(ctx); x != nil {
				e.logMaintenanceError(ctx, "reconcile workflows", x)
			}
			if x := e.Store.CompleteReportingWorkflows(ctx, e.Config.ClaimBatch); x != nil {
				e.logMaintenanceError(ctx, "complete reporting workflows", x)
			}
		}
	}
}

func (e *Engine) logMaintenanceError(ctx context.Context, operation string, err error) {
	if ctx.Err() == context.Canceled && onlyCancellation(err) {
		e.Log.Info(operation, "err", err)
		return
	}
	e.Log.Error(operation, "err", err)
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
