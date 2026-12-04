package app

import (
	"context"
	"log/slog"
	"time"

	"workflowmvp/workflow"
)

// CompletionWatcher delivers terminal results for one Service.
// Run one watcher per Service.
type CompletionWatcher struct {
	App      *Service
	Notifier *Notifier
	Interval time.Duration
	Log      *slog.Logger
}

func NewCompletionWatcher(a *Service, n *Notifier) *CompletionWatcher {
	return &CompletionWatcher{App: a, Notifier: n, Interval: time.Second, Log: slog.Default()}
}

func (w *CompletionWatcher) logger() *slog.Logger {
	if w.Log != nil {
		return w.Log
	}
	return slog.Default()
}

func (w *CompletionWatcher) Run(ctx context.Context) {
	if w.Interval <= 0 {
		w.logger().ErrorContext(ctx, "completion watcher interval must be positive", "interval", w.Interval)
		return
	}
	t := time.NewTicker(w.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.scan(ctx)
		}
	}
}
func (w *CompletionWatcher) scan(ctx context.Context) {
	for _, id := range w.App.submissionIDs() {
		res, err := w.App.Workflow.GetResult(ctx, id)
		if err != nil {
			continue
		}
		if res.Status != workflow.Succeeded && res.Status != workflow.Failed && res.Status != workflow.Cancelled {
			continue
		}
		callback, ok := w.App.Submission(id)
		if !ok {
			continue
		}
		nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		err = w.Notifier.Send(nctx, callback, id, res)
		cancel()
		if err != nil {
			w.logger().Error("notify client", "workflow_id", id, "err", err)
			continue
		}
		w.App.Forget(id)
	}
}
