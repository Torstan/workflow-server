package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"workflowmvp/workflow"
)

type stubWorkflowService struct {
	workflow.Service
	create    func(context.Context, workflow.CreateRequest) (string, error)
	getResult func(context.Context, string) (workflow.Result, error)
	detail    func(context.Context, string) (workflow.Detail, error)
	cancel    func(context.Context, string) (bool, error)
}

func (s stubWorkflowService) Create(ctx context.Context, r workflow.CreateRequest) (string, error) {
	return s.create(ctx, r)
}
func (s stubWorkflowService) GetResult(ctx context.Context, id string) (workflow.Result, error) {
	return s.getResult(ctx, id)
}
func (s stubWorkflowService) Detail(ctx context.Context, id string) (workflow.Detail, error) {
	return s.detail(ctx, id)
}
func (s stubWorkflowService) Cancel(ctx context.Context, id string) (bool, error) {
	return s.cancel(ctx, id)
}

type stubWorkerStatusFunc func(context.Context, string) (time.Time, bool, error)

func (f stubWorkerStatusFunc) GetWorkerStatus(ctx context.Context, id string) (time.Time, bool, error) {
	return f(ctx, id)
}

type stubBuilder struct{}

func (stubBuilder) Build(context.Context, Request) (workflow.CreateRequest, error) {
	return workflow.CreateRequest{}, nil
}

func serveReq(h http.Handler, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec
}

func newTestServer(svc stubWorkflowService, ws WorkerStatusReader) http.Handler {
	appSvc := New(svc)
	appSvc.Register("test", stubBuilder{})
	return (&HTTPServer{App: appSvc, WorkerStatus: ws, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler()
}

func TestHTTPSubmitValidationAndErrorMapping(t *testing.T) {
	var calls atomic.Int32
	h := newTestServer(stubWorkflowService{
		create: func(context.Context, workflow.CreateRequest) (string, error) { calls.Add(1); return "wf-1", nil },
	}, nil)
	for _, tc := range []struct {
		method, body string
		want         int
	}{
		{http.MethodGet, "", http.StatusMethodNotAllowed},
		{http.MethodPost, `{bad-json`, http.StatusBadRequest},
		{http.MethodPost, `{"type":"unknown"}`, http.StatusBadRequest},
		{http.MethodPost, `{"type":"test"}{"trailing":true}`, http.StatusBadRequest},
		{http.MethodPost, `{"type":"test","payload":"` + strings.Repeat("a", (4<<20)+1) + `"}`, http.StatusRequestEntityTooLarge},
		{http.MethodPost, `{"type":"test"}` + strings.Repeat(" ", (4<<20)+1), http.StatusRequestEntityTooLarge},
	} {
		if rec := serveReq(h, tc.method, "/v1/submit", tc.body); rec.Code != tc.want {
			t.Fatalf("%s submit returned HTTP %d, want %d: %s", tc.method, rec.Code, tc.want, rec.Body.String())
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("rejected submits triggered %d Create calls, want 0", calls.Load())
	}

	dbErr := errors.New("pgx: dial tcp 10.0.0.5:5432: connection refused")
	errH := newTestServer(stubWorkflowService{
		create:    func(context.Context, workflow.CreateRequest) (string, error) { return "", dbErr },
		getResult: func(context.Context, string) (workflow.Result, error) { return workflow.Result{}, dbErr },
		detail:    func(context.Context, string) (workflow.Detail, error) { return workflow.Detail{}, dbErr },
		cancel:    func(context.Context, string) (bool, error) { return false, dbErr },
	}, stubWorkerStatusFunc(func(context.Context, string) (time.Time, bool, error) { return time.Time{}, false, dbErr }))
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/v1/submit", `{"type":"test"}`},
		{http.MethodGet, "/v1/workflows/wf-1", ""},
		{http.MethodGet, "/v1/workflows/wf-1/detail", ""},
		{http.MethodPost, "/v1/workflows/wf-1/cancel", ""},
		{http.MethodGet, "/v1/workers/w-1", ""},
	} {
		rec := serveReq(errH, tc.method, tc.path, tc.body)
		if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "pgx") || strings.Contains(rec.Body.String(), "connection refused") {
			t.Fatalf("%s %s = (HTTP %d, %q), want sanitized 500", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}

	nfH := newTestServer(stubWorkflowService{
		getResult: func(context.Context, string) (workflow.Result, error) {
			return workflow.Result{}, workflow.ErrWorkflowNotFound
		},
		detail: func(context.Context, string) (workflow.Detail, error) {
			return workflow.Detail{}, workflow.ErrWorkflowNotFound
		},
		cancel: func(context.Context, string) (bool, error) { return false, workflow.ErrWorkflowNotFound },
	}, nil)
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/v1/workflows/missing"},
		{http.MethodGet, "/v1/workflows/missing/detail"},
		{http.MethodPost, "/v1/workflows/missing/cancel"},
		{http.MethodGet, "/v1/workers/unconfigured"},
	} {
		if rec := serveReq(nfH, tc.method, tc.path, ""); rec.Code != http.StatusNotFound {
			t.Fatalf("%s %s = HTTP %d, want 404", tc.method, tc.path, rec.Code)
		}
	}
}

func TestHTTPQueryAndCancelWireContracts(t *testing.T) {
	deadline := time.Date(2026, 12, 7, 6, 5, 0, 0, time.UTC)
	seenLocal := time.Date(2026, 12, 7, 14, 30, 0, 123456000, time.FixedZone("CST", 8*3600))
	h := newTestServer(stubWorkflowService{
		getResult: func(_ context.Context, id string) (workflow.Result, error) {
			switch id {
			case "run":
				return workflow.Result{Status: workflow.Running}, nil
			case "cancel":
				return workflow.Result{Status: workflow.Cancelled, ErrorMessage: "workflow cancelled"}, nil
			default:
				return workflow.Result{Status: workflow.Succeeded, Output: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Out", Data: []byte("ok")}}, nil
			}
		},
		detail: func(_ context.Context, id string) (workflow.Detail, error) {
			return workflow.Detail{
				Info: workflow.Info{ID: id, Type: "order.process", Version: 2, Status: workflow.Running, DeadlineAt: deadline},
				Steps: []workflow.Step{
					{Name: "fetch", Status: workflow.Succeeded, JoinPolicy: workflow.JoinPolicyAllSucceeded, StateChangedAtUnixMicro: 1796594401200000},
					{Name: "join", Status: workflow.Blocked, Message: "waiting", DependsOn: []string{"branch_a", "branch_b"}, JoinPolicy: workflow.JoinPolicyAllSettled, StateChangedAtUnixMicro: 1796594402800000},
				},
			}, nil
		},
		cancel: func(_ context.Context, id string) (bool, error) { return id == "wf-run", nil },
	}, stubWorkerStatusFunc(func(_ context.Context, id string) (time.Time, bool, error) {
		switch id {
		case "w-online":
			return seenLocal, true, nil
		case "w-offline":
			return seenLocal, false, nil
		default:
			return time.Time{}, false, nil
		}
	}))

	for _, tc := range []struct {
		method, path string
		want, forbid []string
	}{
		{http.MethodGet, "/v1/workflows/run", []string{`"status":"RUNNING"`}, []string{`"result":`}},
		{http.MethodGet, "/v1/workflows/cancel", []string{`"status":"CANCELLED"`, `"error_message":"workflow cancelled"`}, nil},
		{http.MethodGet, "/v1/workflows/ok", []string{`"status":"SUCCEEDED"`, `"type_url":"type.googleapis.com/demo.Out"`}, nil},
		{http.MethodGet, "/v1/workflows/wf-dag/detail", []string{`"workflow_id":"wf-dag"`, `"version":2`, `"depends_on":[]`, `"depends_on":["branch_a","branch_b"]`, `"join_policy":"ALL_SETTLED"`, `"state_changed_at_unix_micro":1796594402800000`}, nil},
		{http.MethodPost, "/v1/workflows/wf-run/cancel", []string{`"workflow_id":"wf-run"`, `"cancelled":true`}, nil},
		{http.MethodPost, "/v1/workflows/wf-done/cancel", []string{`"workflow_id":"wf-done"`, `"cancelled":false`}, nil},
		{http.MethodGet, "/v1/workers/w-online", []string{`"instance_id":"w-online"`, `"online":true`, `"last_heartbeat_at":"2026-12-07T06:30:00.123456Z"`}, nil},
		{http.MethodGet, "/v1/workers/w-offline", []string{`"instance_id":"w-offline"`, `"online":false`, `"last_heartbeat_at":"2026-12-07T06:30:00.123456Z"`}, nil},
		{http.MethodGet, "/v1/workers/w-unknown", []string{`"instance_id":"w-unknown"`, `"online":false`}, []string{`"last_heartbeat_at"`}},
	} {
		rec := serveReq(h, tc.method, tc.path, "")
		var decoded map[string]any
		body := rec.Body.String()
		if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" || json.Unmarshal(rec.Body.Bytes(), &decoded) != nil {
			t.Fatalf("%s %s = (HTTP %d, cc=%q, %s)", tc.method, tc.path, rec.Code, rec.Header().Get("Cache-Control"), body)
		}
		for _, w := range tc.want {
			if !strings.Contains(body, w) {
				t.Fatalf("%s %s body = %s, want %s", tc.method, tc.path, body, w)
			}
		}
		for _, f := range tc.forbid {
			if strings.Contains(body, f) {
				t.Fatalf("%s %s body = %s, must not contain %s", tc.method, tc.path, body, f)
			}
		}
	}
}
