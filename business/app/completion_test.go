package app

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"workflowmvp/workflow"
)

type stubWorkflowService struct {
	workflow.Service
	seq       *atomic.Int32
	getResult func(context.Context, string) (workflow.Result, error)
}

func (s stubWorkflowService) Create(context.Context, workflow.CreateRequest) (string, error) {
	if s.seq != nil {
		return "wf-" + strconv.Itoa(int(s.seq.Add(1))), nil
	}
	return "wf-1", nil
}

func (s stubWorkflowService) GetResult(ctx context.Context, id string) (workflow.Result, error) {
	if s.getResult != nil {
		return s.getResult(ctx, id)
	}
	return workflow.Result{Status: workflow.Cancelled}, nil
}

type stubBuilder struct{}

func (stubBuilder) Build(context.Context, Request) (workflow.CreateRequest, error) {
	return workflow.CreateRequest{}, nil
}

func newTestWatcher(t *testing.T, wf workflow.Service) (*Service, *CompletionWatcher) {
	t.Helper()
	svc := New(wf)
	svc.Register("test", stubBuilder{})
	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	w := NewCompletionWatcher(svc, notifier)
	w.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	return svc, w
}

func TestCompletionWatcherReportsInvalidIntervalAndHandlesNilLogger(t *testing.T) {
	var logs bytes.Buffer
	watcher := &CompletionWatcher{Log: slog.New(slog.NewTextHandler(&logs, nil))}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	watcher.Run(ctx)
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "interval") {
		t.Fatalf("Run logged %q, want an interval configuration error", logs.String())
	}

	logs.Reset()
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(receiver.Close)

	svc := New(stubWorkflowService{})
	svc.Register("test", stubBuilder{})
	if _, err := svc.Submit(context.Background(), Request{
		Type: "test", Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
	}); err != nil {
		t.Fatal(err)
	}
	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	(&CompletionWatcher{App: svc, Notifier: notifier, Interval: 10 * time.Millisecond}).scan(context.Background())

	if !strings.Contains(logs.String(), "notify client") {
		t.Fatalf("expected failure log in default logger, got %q", logs.String())
	}
	if _, ok := svc.Submission("wf-1"); !ok {
		t.Fatal("failed notification should retain submission for retry")
	}
}

func TestCompletionWatcherForgetsMissingAndPermanent4xx(t *testing.T) {
	cases := []struct {
		name       string
		httpStatus int
		getErr     error
	}{
		{"workflow_not_found", 0, workflow.ErrWorkflowNotFound},
		{"bad_request", http.StatusBadRequest, nil},
		{"not_found", http.StatusNotFound, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			target := "http://127.0.0.1:1/unused"
			if tc.httpStatus != 0 {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(tc.httpStatus)
				}))
				t.Cleanup(srv.Close)
				target = srv.URL
			}
			svc, w := newTestWatcher(t, stubWorkflowService{
				getResult: func(context.Context, string) (workflow.Result, error) {
					if tc.getErr != nil {
						return workflow.Result{}, tc.getErr
					}
					return workflow.Result{Status: workflow.Cancelled}, nil
				},
			})
			acc, err := svc.Submit(context.Background(), Request{
				Type: "test", Callback: CallbackSpec{Kind: CallbackHTTP, Target: target},
			})
			if err != nil {
				t.Fatal(err)
			}
			w.scan(context.Background())
			if _, ok := svc.Submission(acc.WorkflowID); ok {
				t.Fatalf("%s should forget submission", tc.name)
			}
		})
	}
}

func TestCompletionWatcherBackoffAndMaxAttempts(t *testing.T) {
	var deliveries, reads atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deliveries.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(receiver.Close)

	svc, w := newTestWatcher(t, stubWorkflowService{
		getResult: func(context.Context, string) (workflow.Result, error) {
			reads.Add(1)
			return workflow.Result{Status: workflow.Cancelled}, nil
		},
	})
	w.Interval = 40 * time.Millisecond
	w.maxAttempts = 3

	acc, err := svc.Submit(context.Background(), Request{
		Type: "test", Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Attempt 1 fails -> enters 40ms backoff window; immediate rescan must skip.
	w.scan(context.Background())
	w.scan(context.Background())
	if gotReads, gotDel := reads.Load(), deliveries.Load(); gotReads != 1 || gotDel != 1 {
		t.Fatalf("during backoff window: reads=%d deliveries=%d, want 1/1", gotReads, gotDel)
	}
	time.Sleep(50 * time.Millisecond)
	w.scan(context.Background())
	if _, ok := svc.Submission(acc.WorkflowID); !ok {
		t.Fatal("submission dropped before MaxAttempts")
	}
	time.Sleep(90 * time.Millisecond)
	w.scan(context.Background())
	if deliveries.Load() != 3 {
		t.Fatalf("deliveries = %d, want 3", deliveries.Load())
	}
	if _, ok := svc.Submission(acc.WorkflowID); ok {
		t.Fatal("submission retained after exhausting MaxAttempts")
	}
}

func TestNotifyBackoffNanosBounds(t *testing.T) {
	const def, capNanos int64 = 1000, 10000
	if got := notifyBackoffNanos(0, def, capNanos, 1); got != def {
		t.Fatalf("non-positive base = %d, want %d", got, def)
	}
	if got := notifyBackoffNanos(capNanos+50, def, capNanos, 1); got != capNanos {
		t.Fatalf("base > max = %d, want %d", got, capNanos)
	}
	prev := int64(0)
	for _, attempt := range []int{1, 2, 3, 4, 5, 64, 1000} {
		got := notifyBackoffNanos(def, def, math.MaxInt64, attempt)
		if got < prev || got <= 0 {
			t.Fatalf("attempt=%d produced non-monotone or overflowed delay %d (prev %d)", attempt, got, prev)
		}
		prev = got
	}
	if prev != math.MaxInt64 {
		t.Fatalf("large attempt did not saturate at MaxInt64: got %d", prev)
	}
}

func TestCompletionWatcherDrainsAllDueSubmissionsWithBoundedConcurrency(t *testing.T) {
	const total = 12
	var active, peak, delivered, seq atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		cur := active.Add(1)
		for {
			prev := peak.Load()
			if cur <= prev || peak.CompareAndSwap(prev, cur) {
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
		active.Add(-1)
		delivered.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(receiver.Close)

	svc, w := newTestWatcher(t, stubWorkflowService{seq: &seq})
	ids := make([]string, 0, total)
	for range total {
		acc, err := svc.Submit(context.Background(), Request{
			Type: "test", Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, acc.WorkflowID)
	}
	w.scan(context.Background())

	if got := delivered.Load(); got != total {
		t.Fatalf("single scan delivered %d/%d due workflows", got, total)
	}
	if got := peak.Load(); got > defaultMaxNotifyConcurrency || got < 2 {
		t.Fatalf("peak delivery concurrency = %d, want 2..%d", got, defaultMaxNotifyConcurrency)
	}
	for _, id := range ids {
		if _, ok := svc.Submission(id); ok {
			t.Fatalf("workflow %s still retained after successful delivery", id)
		}
	}
}

func TestCompletionWatcherRunAvoidsHeadOfLineBlockingAndStarvation(t *testing.T) {
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var slowCalls, seq atomic.Int32
	var slowOnce sync.Once
	slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowCalls.Add(1)
		slowOnce.Do(func() { close(slowStarted) })
		select {
		case <-releaseSlow:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(func() { close(releaseSlow); slowServer.Close() })

	const fastCount = 5
	fastDelivered := make(chan string, fastCount)
	fastServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fastDelivered <- r.Header.Get("X-Workflow-ID")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(fastServer.Close)

	var mu sync.Mutex
	statuses := map[string]workflow.Status{}
	svc, w := newTestWatcher(t, stubWorkflowService{
		seq: &seq,
		getResult: func(_ context.Context, id string) (workflow.Result, error) {
			mu.Lock()
			st := statuses[id]
			mu.Unlock()
			return workflow.Result{Status: st}, nil
		},
	})
	w.Interval = 20 * time.Millisecond

	submitWith := func(st workflow.Status, target string) string {
		acc, err := svc.Submit(context.Background(), Request{
			Type: "test", Callback: CallbackSpec{Kind: CallbackHTTP, Target: target},
		})
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		statuses[acc.WorkflowID] = st
		mu.Unlock()
		return acc.WorkflowID
	}
	for range 24 {
		submitWith(workflow.Running, fastServer.URL)
	}
	submitWith(workflow.Succeeded, slowServer.URL)
	for range fastCount - 1 {
		submitWith(workflow.Succeeded, fastServer.URL)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { defer close(runDone); w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-runDone })

	select {
	case <-slowStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for slow callback to start")
	}
	// Submit another fast callback after tick 1 starts to verify cross-tick non-blocking too.
	lateID := submitWith(workflow.Succeeded, fastServer.URL)
	deadline := time.After(500 * time.Millisecond)
	gotLate := false
	for i := range fastCount {
		select {
		case id := <-fastDelivered:
			if id == lateID {
				gotLate = true
			}
		case <-deadline:
			t.Fatalf("only %d/%d completed callbacks delivered amid slow + 24 running workflows", i, fastCount)
		}
	}
	if !gotLate {
		t.Fatalf("late fast callback %s was not delivered", lateID)
	}
	if calls := slowCalls.Load(); calls != 1 {
		t.Fatalf("in-flight slow callback dispatched %d times, want 1", calls)
	}
}
