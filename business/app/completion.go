package app

import (
	"context"
	"log/slog"
	"time"

	"workflowmvp/workflow"
)

type CompletionWatcher struct {
	App      *Service
	Notifier *Notifier
	Interval time.Duration
	Log      *slog.Logger
}

func NewCompletionWatcher(a *Service, n *Notifier) *CompletionWatcher {
	return &CompletionWatcher{App: a, Notifier: n, Interval: time.Second, Log: slog.Default()}
}

// Track includes a submission registered by Service.Submit in this watcher's scans.
func (w *CompletionWatcher) Track(id string) { w.App.trackSubmission(id, w) }

func (w *CompletionWatcher) Run(ctx context.Context) {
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
	for _, id := range w.App.trackedSubmissionIDs(w) {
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
			w.Log.Error("notify client", "workflow_id", id, "err", err)
			continue
		}
		w.App.Forget(id)
	}
}
