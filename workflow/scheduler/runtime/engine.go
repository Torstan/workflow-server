package engine

import (
	"context"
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
				e.Log.Error("expire workflows", "err", x)
			}
			if x := e.Store.ReclaimExpiredTasks(ctx); x != nil {
				e.Log.Error("reclaim worker executions", "err", x)
			}
			if _, x := e.Store.PromoteDependencies(ctx); x != nil {
				e.Log.Error("promote dependencies", "err", x)
			}
			if x := e.Store.ReconcileWorkflows(ctx); x != nil {
				e.Log.Error("reconcile workflows", "err", x)
			}
			e.report(ctx)
		}
	}
}

func (e *Engine) report(ctx context.Context) {
	ws, err := e.Store.ClaimReports(ctx, e.Config.Owner, e.Config.ClaimBatch, e.Config.LeaseDuration)
	if err != nil {
		e.Log.Error("claim reports", "err", err)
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
