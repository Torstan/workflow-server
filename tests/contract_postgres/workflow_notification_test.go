package contract_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"workflowmvp/business/app"
	"workflowmvp/business/demo"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

func TestWorkflowNotificationEndToEndWithPostgres(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	svc := workflow.NewService(scheduler.NewPostgres(newPool(t)))
	business := app.New(svc)
	business.Register("demo.async", demo.AsyncBuilder{})
	notifier := app.NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := app.NewCompletionWatcher(business, notifier)
	watcher.Interval = 20 * time.Millisecond
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))

	delivered := make(chan string, 1)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Workflow-Status") == string(workflow.Cancelled) {
			delivered <- r.Header.Get("X-Workflow-ID")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(receiver.Close)

	input := fmt.Sprintf(`{"type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":"CgVoZWxsbw==","callback_url":%q}`, receiver.URL)
	rec := httptest.NewRecorder()
	(&app.HTTPServer{App: business}).Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(input)).WithContext(ctx))
	var accepted struct{ WorkflowID string }
	if rec.Code != http.StatusAccepted || json.NewDecoder(rec.Body).Decode(&accepted) != nil || accepted.WorkflowID == "" {
		t.Fatalf("submit failed: HTTP %d %s", rec.Code, rec.Body.String())
	}
	if ok, err := svc.Cancel(ctx, accepted.WorkflowID); err != nil || !ok {
		t.Fatalf("cancel workflow: ok=%t err=%v", ok, err)
	}

	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan struct{})
	go func() { defer close(wDone); watcher.Run(wCtx) }()
	t.Cleanup(func() { wCancel(); <-wDone })

	select {
	case got := <-delivered:
		if got != accepted.WorkflowID {
			t.Fatalf("callback workflow ID = %q, want %q", got, accepted.WorkflowID)
		}
	case <-ctx.Done():
		t.Fatalf("timed out waiting for callback: %v", ctx.Err())
	}
	eventually(t, func() bool { _, ok := business.Submission(accepted.WorkflowID); return !ok })
}
