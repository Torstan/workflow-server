package app

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"workflowmvp/business/contract"
	"workflowmvp/workflow"
)

type CompletionWatcher struct {
	App      *Service
	Notifier *Notifier
	Interval time.Duration
	Log      *slog.Logger
	mu       sync.Mutex
	active   map[string]struct{}
}

func NewCompletionWatcher(a *Service, n *Notifier) *CompletionWatcher {
	return &CompletionWatcher{App: a, Notifier: n, Interval: time.Second, Log: slog.Default(), active: map[string]struct{}{}}
}
func (w *CompletionWatcher) Track(id string) { w.mu.Lock(); w.active[id] = struct{}{}; w.mu.Unlock() }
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
	w.mu.Lock()
	ids := make([]string, 0, len(w.active))
	for id := range w.active {
		ids = append(ids, id)
	}
	w.mu.Unlock()
	for _, id := range ids {
		info, err := w.App.Workflow.Get(ctx, id)
		if err != nil {
			continue
		}
		if info.Status != workflow.Succeeded && info.Status != workflow.Failed && info.Status != workflow.Cancelled {
			continue
		}
		res, err := w.App.Workflow.GetResult(ctx, id)
		if err != nil {
			continue
		}
		sub, ok := w.App.Submission(id)
		if !ok {
			w.done(id)
			continue
		}
		c := contract.Completion{WorkflowID: id, Status: contract.Status(info.Status), Result: contract.ProtoEnvelope{TypeURL: res.Output.TypeURL, Data: res.Output.Data}, ErrorMessage: res.ErrorMessage}
		nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		err = w.Notifier.Send(nctx, sub, c)
		cancel()
		if err != nil {
			w.Log.Error("notify client", "workflow_id", id, "err", err)
			continue
		}
		w.App.Forget(id)
		w.done(id)
	}
}
func (w *CompletionWatcher) done(id string) { w.mu.Lock(); delete(w.active, id); w.mu.Unlock() }
