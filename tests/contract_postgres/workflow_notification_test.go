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
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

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

	type delivery struct {
		method string
		header http.Header
		body   []byte
	}
	deliveries := make(chan delivery, 3)
	var attempts atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusNoContent)
		}
		deliveries <- delivery{method: r.Method, header: r.Header.Clone(), body: body}
	}))
	t.Cleanup(receiver.Close)

	// 1. HTTP submission registers before 202 and retries on 503.
	input := fmt.Sprintf(`{"type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":"CgVoZWxsbw==","callback_url":%q}`, receiver.URL)
	rec := httptest.NewRecorder()
	(&app.HTTPServer{App: business}).Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(input)).WithContext(ctx))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("submit returned HTTP %d: %s", rec.Code, rec.Body.String())
	}
	var accepted struct{ WorkflowID string }
	if err := json.NewDecoder(rec.Body).Decode(&accepted); err != nil {
		t.Fatal(err)
	}
	if _, ok := business.Submission(accepted.WorkflowID); !ok {
		t.Fatalf("workflow %q not registered by HTTP 202", accepted.WorkflowID)
	}
	if ok, err := svc.Cancel(ctx, accepted.WorkflowID); err != nil || !ok {
		t.Fatalf("cancel http workflow: ok=%t err=%v", ok, err)
	}

	// 2. Direct Go submission also registers automatically and delivers.
	direct, err := business.Submit(ctx, app.Request{
		Type:     "demo.async",
		Payload:  workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.EnrichInput"},
		Callback: app.CallbackSpec{Kind: app.CallbackHTTP, Target: receiver.URL},
	})
	if err != nil || direct.WorkflowID == "" {
		t.Fatalf("direct submit: %+v, %v", direct, err)
	}
	if ok, err := svc.Cancel(ctx, direct.WorkflowID); err != nil || !ok {
		t.Fatalf("cancel direct workflow: ok=%t err=%v", ok, err)
	}

	wCtx, wCancel := context.WithCancel(context.Background())
	wDone := make(chan struct{})
	go func() { defer close(wDone); watcher.Run(wCtx) }()
	t.Cleanup(func() { wCancel(); <-wDone })

	seen := map[string]int{}
	for range 3 {
		select {
		case got := <-deliveries:
			if got.method != http.MethodPost || got.header.Get("Content-Type") != "application/x-protobuf" ||
				got.header.Get("X-Workflow-Status") != string(workflow.Cancelled) {
				t.Fatalf("unexpected callback: method=%q headers=%v", got.method, got.header)
			}
			var output anypb.Any
			if err := proto.Unmarshal(got.body, &output); err != nil || output.GetTypeUrl() != "" || len(output.GetValue()) != 0 {
				t.Fatalf("unexpected cancellation callback body: %v, err=%v", &output, err)
			}
			seen[got.header.Get("X-Workflow-ID")]++
		case <-ctx.Done():
			t.Fatalf("timed out waiting for callbacks (seen=%v): %v", seen, ctx.Err())
		}
	}
	if seen[accepted.WorkflowID] < 1 || seen[direct.WorkflowID] < 1 {
		t.Fatalf("expected callbacks for both workflows, got counts %v", seen)
	}
	eventually(t, func() bool {
		_, ok1 := business.Submission(accepted.WorkflowID)
		_, ok2 := business.Submission(direct.WorkflowID)
		return !ok1 && !ok2
	})
}
