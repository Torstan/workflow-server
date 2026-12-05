package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"workflowmvp/workflow"
)

const (
	defaultMaxNotifyAttempts    = 10
	defaultMaxNotifyConcurrency = 8
	notifyAttemptTimeout        = 15 * time.Second
	maxNotifyBackoff            = 30 * time.Second
)

type retryState struct {
	attempts  int
	nextRetry time.Time
}

// CompletionWatcher delivers terminal results for one Service.
// Run one watcher per Service.
type CompletionWatcher struct {
	App         *Service
	Notifier    *Notifier
	Interval    time.Duration
	maxAttempts int
	Log         *slog.Logger

	mu      sync.Mutex
	wg      sync.WaitGroup
	active  int
	pending map[string]struct{}
	queue   []string
	states  map[string]retryState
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

func (w *CompletionWatcher) attemptLimit() int {
	if w.maxAttempts > 0 {
		return w.maxAttempts
	}
	return defaultMaxNotifyAttempts
}

func (w *CompletionWatcher) Run(ctx context.Context) {
	if w.Interval <= 0 {
		w.logger().ErrorContext(ctx, "completion watcher interval must be positive", "interval", w.Interval)
		return
	}
	defer w.wg.Wait()
	t := time.NewTicker(w.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.dispatch(ctx)
		}
	}
}

func (w *CompletionWatcher) scan(ctx context.Context) {
	w.dispatch(ctx)
	w.wg.Wait()
}

func (w *CompletionWatcher) dispatch(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	spawn := w.enqueueDue(time.Now())
	for range spawn {
		go w.runWorker(ctx)
	}
}

func (w *CompletionWatcher) enqueueDue(now time.Time) int {
	ids := w.App.submissionIDs()
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.states) > 0 {
		active := make(map[string]struct{}, len(ids))
		for _, id := range ids {
			active[id] = struct{}{}
		}
		for id := range w.states {
			if _, ok := active[id]; !ok {
				delete(w.states, id)
			}
		}
	}
	if len(ids) > 0 {
		if w.pending == nil {
			w.pending = make(map[string]struct{})
		}
		for _, id := range ids {
			if _, busy := w.pending[id]; busy {
				continue
			}
			if st, ok := w.states[id]; !ok || !now.Before(st.nextRetry) {
				w.pending[id] = struct{}{}
				w.queue = append(w.queue, id)
			}
		}
	}
	spawn := min(len(w.queue), defaultMaxNotifyConcurrency-w.active)
	if spawn <= 0 {
		return 0
	}
	w.active += spawn
	w.wg.Add(spawn)
	return spawn
}

func (w *CompletionWatcher) runWorker(ctx context.Context) {
	defer w.wg.Done()
	for {
		id, ok := w.nextQueued(ctx)
		if !ok {
			return
		}
		w.deliver(ctx, id)
		w.mu.Lock()
		delete(w.pending, id)
		w.mu.Unlock()
	}
}

func (w *CompletionWatcher) nextQueued(ctx context.Context) (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if ctx.Err() != nil {
		for i, id := range w.queue {
			delete(w.pending, id)
			w.queue[i] = ""
		}
		w.queue = nil
		w.active--
		return "", false
	}
	if len(w.queue) == 0 {
		w.active--
		return "", false
	}
	id := w.queue[0]
	w.queue[0] = ""
	w.queue = w.queue[1:]
	if len(w.queue) == 0 {
		w.queue = nil
	}
	return id, true
}

func (w *CompletionWatcher) clearState(id string) {
	w.mu.Lock()
	delete(w.states, id)
	w.mu.Unlock()
}

func (w *CompletionWatcher) deliver(ctx context.Context, id string) {
	res, err := w.App.Workflow.GetResult(ctx, id)
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		w.App.Forget(id)
		w.clearState(id)
		return
	}
	if err != nil {
		return
	}
	if res.Status != workflow.Succeeded && res.Status != workflow.Failed && res.Status != workflow.Cancelled {
		return
	}
	callback, ok := w.App.Submission(id)
	if !ok {
		w.clearState(id)
		return
	}
	nctx, cancel := context.WithTimeout(ctx, notifyAttemptTimeout)
	err = w.Notifier.Send(nctx, callback, id, res)
	cancel()
	if err == nil {
		w.App.Forget(id)
		w.clearState(id)
		return
	}
	if ctx.Err() != nil {
		return
	}
	w.recordFailure(id, err)
}

func (w *CompletionWatcher) recordFailure(id string, err error) {
	permanent := isPermanentCallbackError(err)
	w.mu.Lock()
	if w.states == nil {
		w.states = make(map[string]retryState)
	}
	st := w.states[id]
	st.attempts++
	exhausted := permanent || st.attempts >= w.attemptLimit()
	if exhausted {
		delete(w.states, id)
	} else {
		st.nextRetry = time.Now().Add(w.backoffDelay(st.attempts))
		w.states[id] = st
	}
	w.mu.Unlock()

	if exhausted {
		w.logger().Error("notify client", "workflow_id", id, "attempts", st.attempts, "permanent", permanent, "err", err)
		w.App.Forget(id)
		return
	}
	w.logger().Error("notify client", "workflow_id", id, "err", err)
}

func (w *CompletionWatcher) backoffDelay(attempt int) time.Duration {
	return time.Duration(notifyBackoffNanos(int64(w.Interval), int64(time.Second), int64(maxNotifyBackoff), attempt))
}

func notifyBackoffNanos(baseNanos, defaultBaseNanos, maxBackoffNanos int64, attempt int) int64 {
	effBase := baseNanos
	if effBase <= 0 {
		effBase = defaultBaseNanos
	}
	if effBase >= maxBackoffNanos {
		return maxBackoffNanos
	}
	delay := effBase
	for step := 1; step < attempt; step++ {
		if delay >= maxBackoffNanos-delay {
			return maxBackoffNanos
		}
		delay += delay
	}
	return delay
}

func isPermanentCallbackError(err error) bool {
	var statusErr *HTTPStatusError
	if !errors.As(err, &statusErr) {
		return false
	}
	code := statusErr.StatusCode
	return code >= http.StatusBadRequest && code < http.StatusInternalServerError &&
		code != http.StatusRequestTimeout && code != http.StatusTooManyRequests
}
