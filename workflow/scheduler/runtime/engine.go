package engine

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"workflowmvp/workflow/internal/reporter"
	"workflowmvp/workflow/scheduler/internal/store"
)

// Config controls DAG maintenance and delivery of completed workflow reports.
type Config struct {
	Owner        string
	PollInterval time.Duration
	// LeaseDuration and ClaimBatch apply to workflow reports.
	LeaseDuration time.Duration
	ClaimBatch    int
	ReportRetry   time.Duration
}

type Engine struct {
	Store    *store.Postgres
	Reporter reporter.Reporter
	Config   Config
	Log      *slog.Logger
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
			e.report(ctx)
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

func (e *Engine) report(ctx context.Context) {
	ws, err := e.Store.ClaimReports(ctx, e.Config.Owner, e.Config.ClaimBatch, e.Config.LeaseDuration)
	if err != nil {
		e.logMaintenanceError(ctx, "claim reports", err)
		return
	}
	for _, w := range ws {
		// Client notification belongs to the business layer. Without an optional
		// runtime reporter, a finished workflow can enter SUCCEEDED immediately.
		err = nil
		if e.Reporter != nil {
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
			err = e.Reporter.Report(rctx, w)
			cancel()
		}
		if err != nil {
			_ = e.Store.ReportFailed(context.Background(), w.ID, e.Config.Owner, err, e.Config.ReportRetry)
		} else {
			_ = e.Store.ReportSucceeded(context.Background(), w.ID, e.Config.Owner)
		}
	}
}
