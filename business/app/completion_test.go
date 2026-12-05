package app

import (
	"bytes"
	"context"
	"io"
	"log/slog"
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
	getResult func(context.Context, string) (workflow.Result, error)
}

func (stubWorkflowService) Create(context.Context, workflow.CreateRequest) (string, error) {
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

func TestCompletionWatcherReportsInvalidInterval(t *testing.T) {
	var logs bytes.Buffer
	watcher := &CompletionWatcher{Log: slog.New(slog.NewTextHandler(&logs, nil))}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	watcher.Run(ctx)

	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "interval") {
		t.Fatalf("Run logged %q, want an interval configuration error", logs.String())
	}
}

func TestCompletionWatcherHandlesNilLoggerOnNotifyFailure(t *testing.T) {
	var logs bytes.Buffer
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
		Type:     "test",
		Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
	}); err != nil {
		t.Fatal(err)
	}

	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := &CompletionWatcher{App: svc, Notifier: notifier, Interval: 10 * time.Millisecond}

	watcher.scan(context.Background())

	if !strings.Contains(logs.String(), "notify client") {
		t.Fatalf("expected failure log in default logger, got %q", logs.String())
	}
	if _, ok := svc.Submission("wf-1"); !ok {
		t.Fatal("failed notification should retain submission for retry")
	}
}

func TestCompletionWatcherConcurrentDeliveryAvoidsHeadOfLineBlocking(t *testing.T) {
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var slowOnce sync.Once
	slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowOnce.Do(func() { close(slowStarted) })
		select {
		case <-releaseSlow:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(func() {
		close(releaseSlow)
		slowServer.Close()
	})

	fastDelivered := make(chan string, 1)
	fastServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fastDelivered <- r.Header.Get("X-Workflow-ID")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(fastServer.Close)

	var seq atomic.Int32
	svc := New(stubWorkflowService{})
	svc.Register("slow", stubBuilder{})
	svc.Register("fast", stubBuilder{})
	// Create workflows with distinct IDs.
	svc.Workflow = seqWorkflowService{seq: &seq}
	if _, err := svc.Submit(context.Background(), Request{Type: "slow", Callback: CallbackSpec{Kind: CallbackHTTP, Target: slowServer.URL}}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Submit(context.Background(), Request{Type: "fast", Callback: CallbackSpec{Kind: CallbackHTTP, Target: fastServer.URL}}); err != nil {
		t.Fatal(err)
	}

	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := NewCompletionWatcher(svc, notifier)
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	scanDone := make(chan struct{})
	go func() {
		defer close(scanDone)
		watcher.scan(ctx)
	}()

	select {
	case got := <-fastDelivered:
		if got != "wf-2" {
			t.Fatalf("fast callback id = %q, want wf-2", got)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("slow callback blocked fast workflow notification (head-of-line blocking)")
	}
	<-slowStarted
	cancel()
	<-scanDone
}

type seqWorkflowService struct {
	stubWorkflowService
	seq *atomic.Int32
}

func (s seqWorkflowService) Create(context.Context, workflow.CreateRequest) (string, error) {
	return "wf-" + strconv.Itoa(int(s.seq.Add(1))), nil
}

func TestCompletionWatcherForgetsMissingAndPermanent4xx(t *testing.T) {
	t.Run("workflow_not_found", func(t *testing.T) {
		svc := New(stubWorkflowService{
			getResult: func(context.Context, string) (workflow.Result, error) {
				return workflow.Result{}, workflow.ErrWorkflowNotFound
			},
		})
		svc.Register("test", stubBuilder{})
		id, err := svc.Submit(context.Background(), Request{
			Type:     "test",
			Callback: CallbackSpec{Kind: CallbackHTTP, Target: "http://127.0.0.1:1/unused"},
		})
		if err != nil {
			t.Fatal(err)
		}
		notifier := NewNotifier()
		t.Cleanup(notifier.Close)
		watcher := NewCompletionWatcher(svc, notifier)
		watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

		watcher.scan(context.Background())

		if _, ok := svc.Submission(id.WorkflowID); ok {
			t.Fatal("ErrWorkflowNotFound should forget submission")
		}
	})

	for _, status := range []int{http.StatusBadRequest, http.StatusNotFound} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(status)
			}))
			t.Cleanup(receiver.Close)

			svc := New(stubWorkflowService{})
			svc.Register("test", stubBuilder{})
			id, err := svc.Submit(context.Background(), Request{
				Type:     "test",
				Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
			})
			if err != nil {
				t.Fatal(err)
			}
			notifier := NewNotifier()
			t.Cleanup(notifier.Close)
			watcher := NewCompletionWatcher(svc, notifier)
			watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

			watcher.scan(context.Background())

			if _, ok := svc.Submission(id.WorkflowID); ok {
				t.Fatalf("permanent HTTP %d should forget submission", status)
			}
		})
	}
}

func TestCompletionWatcherBackoffAndMaxAttempts(t *testing.T) {
	var deliveries atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		deliveries.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(receiver.Close)

	var reads atomic.Int32
	svc := New(stubWorkflowService{
		getResult: func(context.Context, string) (workflow.Result, error) {
			reads.Add(1)
			return workflow.Result{Status: workflow.Cancelled}, nil
		},
	})
	svc.Register("test", stubBuilder{})
	id, err := svc.Submit(context.Background(), Request{
		Type:     "test",
		Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
	})
	if err != nil {
		t.Fatal(err)
	}

	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := NewCompletionWatcher(svc, notifier)
	watcher.Interval = 40 * time.Millisecond
	watcher.maxAttempts = 3
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	// Attempt 1 fails -> enters backoff window (40ms).
	watcher.scan(context.Background())
	// Immediate second scan within backoff must not query DB or call receiver.
	watcher.scan(context.Background())
	if gotReads, gotDel := reads.Load(), deliveries.Load(); gotReads != 1 || gotDel != 1 {
		t.Fatalf("during backoff window: reads=%d deliveries=%d, want 1/1", gotReads, gotDel)
	}

	// Attempt 2 after 40ms backoff.
	time.Sleep(50 * time.Millisecond)
	watcher.scan(context.Background())
	if _, ok := svc.Submission(id.WorkflowID); !ok {
		t.Fatal("submission dropped before MaxAttempts")
	}

	// Attempt 3 after 80ms backoff -> reaches MaxAttempts=3 and is forgotten.
	time.Sleep(90 * time.Millisecond)
	watcher.scan(context.Background())
	if deliveries.Load() != 3 {
		t.Fatalf("deliveries = %d, want 3", deliveries.Load())
	}
	if _, ok := svc.Submission(id.WorkflowID); ok {
		t.Fatal("submission retained after exhausting MaxAttempts")
	}
}

func TestCompletionWatcherRunAvoidsCrossTickHeadOfLineBlocking(t *testing.T) {
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var slowCalls atomic.Int32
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
	t.Cleanup(func() {
		close(releaseSlow)
		slowServer.Close()
	})

	fastDelivered := make(chan string, 1)
	fastServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fastDelivered <- r.Header.Get("X-Workflow-ID")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(fastServer.Close)

	var seq atomic.Int32
	svc := New(seqWorkflowService{seq: &seq})
	svc.Register("slow", stubBuilder{})
	svc.Register("fast", stubBuilder{})
	if _, err := svc.Submit(context.Background(), Request{Type: "slow", Callback: CallbackSpec{Kind: CallbackHTTP, Target: slowServer.URL}}); err != nil {
		t.Fatal(err)
	}

	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := NewCompletionWatcher(svc, notifier)
	watcher.Interval = 20 * time.Millisecond
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		watcher.Run(ctx)
	}()

	<-slowStarted
	if _, err := svc.Submit(context.Background(), Request{Type: "fast", Callback: CallbackSpec{Kind: CallbackHTTP, Target: fastServer.URL}}); err != nil {
		cancel()
		<-runDone
		t.Fatal(err)
	}

	select {
	case got := <-fastDelivered:
		if got != "wf-2" {
			cancel()
			<-runDone
			t.Fatalf("fast callback id = %q, want wf-2", got)
		}
	case <-time.After(500 * time.Millisecond):
		cancel()
		<-runDone
		t.Fatal("slow callback in tick 1 blocked fast callback submitted before tick 2")
	}
	if calls := slowCalls.Load(); calls != 1 {
		cancel()
		<-runDone
		t.Fatalf("in-flight slow callback dispatched %d times, want 1", calls)
	}
	cancel()
	<-runDone
}

func TestCompletionWatcherDrainsAllDueSubmissionsWithBoundedConcurrency(t *testing.T) {
	const total = 12
	var active, peak, delivered atomic.Int32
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

	var seq atomic.Int32
	svc := New(seqWorkflowService{seq: &seq})
	svc.Register("test", stubBuilder{})
	ids := make([]string, 0, total)
	for range total {
		acc, err := svc.Submit(context.Background(), Request{
			Type:     "test",
			Callback: CallbackSpec{Kind: CallbackHTTP, Target: receiver.URL},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, acc.WorkflowID)
	}

	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := NewCompletionWatcher(svc, notifier)
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	watcher.scan(context.Background())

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

func TestCompletionWatcherRunningWorkflowsDoNotStarveCompletedCallback(t *testing.T) {
	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	var slowOnce sync.Once
	slowServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowOnce.Do(func() { close(slowStarted) })
		select {
		case <-releaseSlow:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(func() {
		close(releaseSlow)
		slowServer.Close()
	})

	const fastCount = 4
	fastDelivered := make(chan string, fastCount)
	fastServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fastDelivered <- r.Header.Get("X-Workflow-ID")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(fastServer.Close)

	var seq atomic.Int32
	var mu sync.Mutex
	statuses := map[string]workflow.Status{}
	svc := New(seqWorkflowService{
		seq: &seq,
		stubWorkflowService: stubWorkflowService{
			getResult: func(_ context.Context, id string) (workflow.Result, error) {
				mu.Lock()
				st := statuses[id]
				mu.Unlock()
				return workflow.Result{Status: st}, nil
			},
		},
	})
	svc.Register("test", stubBuilder{})

	submitWith := func(st workflow.Status, target string) {
		acc, err := svc.Submit(context.Background(), Request{
			Type:     "test",
			Callback: CallbackSpec{Kind: CallbackHTTP, Target: target},
		})
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		statuses[acc.WorkflowID] = st
		mu.Unlock()
	}
	for range 24 {
		submitWith(workflow.Running, fastServer.URL)
	}
	submitWith(workflow.Succeeded, slowServer.URL)
	for range fastCount {
		submitWith(workflow.Succeeded, fastServer.URL)
	}

	notifier := NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := NewCompletionWatcher(svc, notifier)
	watcher.Interval = 300 * time.Millisecond
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		watcher.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-runDone
	})

	// Wait for tick 1 to start, then require all 4 completed callbacks to finish within tick 1 (<200ms).
	select {
	case <-slowStarted:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for tick 1 slow callback to start")
	}
	deadline := time.After(200 * time.Millisecond)
	for i := range fastCount {
		select {
		case <-fastDelivered:
		case <-deadline:
			t.Fatalf("only %d/%d completed callbacks delivered in first tick amid 24 running workflows", i, fastCount)
		}
	}
}
