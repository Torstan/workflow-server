package app

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"workflowmvp/workflow"
)

type stubWorkflowService struct {
	workflow.Service
}

func (stubWorkflowService) Create(context.Context, workflow.CreateRequest) (string, error) {
	return "wf-1", nil
}

func (stubWorkflowService) GetResult(context.Context, string) (workflow.Result, error) {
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
