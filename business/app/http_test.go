package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"workflow-server/web"
	"workflow-server/workflow"
)

type stubWorkflowService struct {
	workflow.Service
	create    func(context.Context, workflow.CreateRequest) (string, error)
	getResult func(context.Context, string) (workflow.Result, error)
	detail    func(context.Context, string) (workflow.Detail, error)
	cancel    func(context.Context, string) (bool, error)
	list      func(context.Context, workflow.ListRequest) (workflow.ListResult, error)
	retryStep func(context.Context, string, string, workflow.RetryStepRequest) error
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
func (s stubWorkflowService) List(ctx context.Context, r workflow.ListRequest) (workflow.ListResult, error) {
	return s.list(ctx, r)
}
func (s stubWorkflowService) RetryStep(ctx context.Context, id, stepKey string, r workflow.RetryStepRequest) error {
	return s.retryStep(ctx, id, stepKey, r)
}

type stubWorkerStatusFunc func(context.Context, string) (time.Time, bool, error)

func (f stubWorkerStatusFunc) GetWorkerStatus(ctx context.Context, id string) (time.Time, bool, error) {
	return f(ctx, id)
}

func serveReq(h http.Handler, method, target, body string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(method, target, strings.NewReader(body)))
	return rec
}

func newTestServer(svc stubWorkflowService, ws WorkerStatusReader) http.Handler {
	return (&HTTPServer{Workflow: svc, WorkerStatus: ws, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler()
}

func TestHTTPWorkflowCreateValidationAndErrorMapping(t *testing.T) {
	var calls atomic.Int32
	var gotReq workflow.CreateRequest
	h := newTestServer(stubWorkflowService{
		create: func(_ context.Context, r workflow.CreateRequest) (string, error) {
			calls.Add(1)
			gotReq = r
			return "wf-1", nil
		},
	}, nil)

	if rec := serveReq(h, http.MethodPost, "/v1/submit", `{"type":"test"}`); rec.Code != http.StatusNotFound {
		t.Fatalf("removed /v1/submit returned HTTP %d, want 404", rec.Code)
	}

	for _, tc := range []struct {
		method, body string
		want         int
	}{
		{http.MethodDelete, "", http.StatusMethodNotAllowed},
		{http.MethodPost, `{bad-json`, http.StatusBadRequest},
		{http.MethodPost, `{"max_concurrency":1,"timeout_ms":1000,"tasks":[{"key":"s","type":"t","version":1}]}{"trailing":true}`, http.StatusBadRequest},
		{http.MethodPost, `{"max_concurrency":1,"timeout_ms":0,"tasks":[{"key":"s","type":"t","version":1}]}`, http.StatusBadRequest},
		{http.MethodPost, `{"max_concurrency":1,"timeout_ms":-50,"tasks":[{"key":"s","type":"t","version":1}]}`, http.StatusBadRequest},
		{http.MethodPost, fmt.Sprintf(`{"max_concurrency":1,"timeout_ms":%d,"tasks":[{"key":"s","type":"t","version":1}]}`, int64(math.MaxInt64)), http.StatusBadRequest},
		{http.MethodPost, `{"type":"` + strings.Repeat("a", (4<<20)+1) + `"}`, http.StatusRequestEntityTooLarge},
		{http.MethodPost, `{}` + strings.Repeat(" ", (4<<20)+1), http.StatusRequestEntityTooLarge},
	} {
		if rec := serveReq(h, tc.method, "/v1/workflows", tc.body); rec.Code != tc.want {
			t.Fatalf("%s /v1/workflows returned HTTP %d, want %d: %s", tc.method, rec.Code, tc.want, rec.Body.String())
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("rejected creates triggered %d Create calls, want 0", calls.Load())
	}

	validBody := fmt.Sprintf(`{
		"type":"order.pipeline","version":2,"priority":100,"max_concurrency":3,"timeout_ms":90000,
		"input":{"type_url":"type.googleapis.com/order.In","payload":%q},
		"fallback":{"type_url":"type.googleapis.com/order.Fallback","payload":%q},
		"result_task_key":"join",
		"tasks":[
			{"key":"prep","type":"order.prep","version":1,"priority":5,"max_attempts":2},
			{"key":"join","type":"order.join","version":2,"depends_on":["prep"],"join_policy":"ALL_SETTLED","priority":1,"max_attempts":4}
		]
	}`, base64.StdEncoding.EncodeToString([]byte("in-bytes")), base64.StdEncoding.EncodeToString([]byte("fb-bytes")))
	rec := serveReq(h, http.MethodPost, "/v1/workflows", validBody)
	if rec.Code != http.StatusAccepted || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("valid create = (HTTP %d, cc=%q, body=%s)", rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
	}
	var created struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil || created.WorkflowID != "wf-1" || created.Status != "RUNNING" {
		t.Fatalf("create response = (%+v, %v), want wf-1 RUNNING", created, err)
	}
	wantReq := workflow.CreateRequest{
		Type: "order.pipeline", Version: 2, Priority: 100, MaxConcurrency: 3, Timeout: 90 * time.Second,
		Input:         workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/order.In", Data: []byte("in-bytes")},
		Fallback:      workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/order.Fallback", Data: []byte("fb-bytes")},
		ResultTaskKey: "join",
		Tasks: []workflow.TaskDefinition{
			{Key: "prep", Type: "order.prep", Version: 1, Priority: 5, MaxAttempts: 2},
			{Key: "join", Type: "order.join", Version: 2, DependsOn: []string{"prep"}, JoinPolicy: workflow.JoinPolicyAllSettled, Priority: 1, MaxAttempts: 4},
		},
	}
	if !reflect.DeepEqual(gotReq, wantReq) || !bytes.Equal(gotReq.Input.Data, []byte("in-bytes")) {
		t.Fatalf("CreateRequest mismatch:\ngot  %+v\nwant %+v", gotReq, wantReq)
	}

	invalidH := newTestServer(stubWorkflowService{
		create: func(context.Context, workflow.CreateRequest) (string, error) {
			return "", fmt.Errorf("%w: dependency cycle", workflow.ErrInvalidWorkflow)
		},
	}, nil)
	if rec := serveReq(invalidH, http.MethodPost, "/v1/workflows", `{"max_concurrency":1,"timeout_ms":1000,"tasks":[{"key":"s","type":"t","version":1}]}`); rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "dependency cycle") {
		t.Fatalf("ErrInvalidWorkflow create = (HTTP %d, %q), want 400 with reason", rec.Code, rec.Body.String())
	}

	dbErr := errors.New("pgx: dial tcp 10.0.0.5:5432: connection refused")
	errH := newTestServer(stubWorkflowService{
		create:    func(context.Context, workflow.CreateRequest) (string, error) { return "", dbErr },
		getResult: func(context.Context, string) (workflow.Result, error) { return workflow.Result{}, dbErr },
		detail:    func(context.Context, string) (workflow.Detail, error) { return workflow.Detail{}, dbErr },
		cancel:    func(context.Context, string) (bool, error) { return false, dbErr },
		list:      func(context.Context, workflow.ListRequest) (workflow.ListResult, error) { return workflow.ListResult{}, dbErr },
		retryStep: func(context.Context, string, string, workflow.RetryStepRequest) error { return dbErr },
	}, stubWorkerStatusFunc(func(context.Context, string) (time.Time, bool, error) { return time.Time{}, false, dbErr }))
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodGet, "/v1/workflows", ""},
		{http.MethodPost, "/v1/workflows", `{"max_concurrency":1,"timeout_ms":1000,"tasks":[{"key":"s","type":"t","version":1}]}`},
		{http.MethodGet, "/v1/workflows/wf-1", ""},
		{http.MethodGet, "/v1/workflows/wf-1/detail", ""},
		{http.MethodPost, "/v1/workflows/wf-1/cancel", ""},
		{http.MethodPost, "/v1/workflows/wf-1/steps/s/retry", ""},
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
	origLocal := time.Local
	time.Local = time.FixedZone("CST", 8*3600)
	t.Cleanup(func() { time.Local = origLocal })

	deadline := time.Date(2026, 12, 7, 6, 5, 0, 0, time.UTC)
	seenLocal := time.Date(2026, 12, 7, 14, 30, 0, 123456000, time.FixedZone("CST", 8*3600))
	h := newTestServer(stubWorkflowService{
		getResult: func(_ context.Context, id string) (workflow.Result, error) {
			switch id {
			case "run":
				return workflow.Result{Status: workflow.Running}, nil
			case "cancel":
				return workflow.Result{Status: workflow.Cancelled, ErrorMessage: "workflow cancelled"}, nil
			case "empty":
				return workflow.Result{Status: workflow.Succeeded, Output: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Empty"}}, nil
			default:
				return workflow.Result{Status: workflow.Succeeded, Output: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Out", Data: []byte("ok")}}, nil
			}
		},
		detail: func(_ context.Context, id string) (workflow.Detail, error) {
			return workflow.Detail{
				Info: workflow.Info{ID: id, Type: "order.process", Version: 2, Status: workflow.Running, DeadlineAt: deadline},
				Steps: []workflow.Step{
					{
						Name:                    "fetch",
						Status:                  workflow.Succeeded,
						Output:                  workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Fetch", Data: []byte(`{"ok":true}`)},
						JoinPolicy:              workflow.JoinPolicyAllSucceeded,
						StateChangedAtUnixMicro: 1796594401200000,
					},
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
		{http.MethodGet, "/v1/workflows/empty", []string{`"status":"SUCCEEDED"`, `"result":{"type_url":"type.googleapis.com/demo.Empty","payload":""}`}, nil},
		{http.MethodGet, "/v1/workflows/ok", []string{`"status":"SUCCEEDED"`, `"type_url":"type.googleapis.com/demo.Out"`}, nil},
		{
			http.MethodGet, "/v1/workflows/wf-dag/detail",
			[]string{
				`"workflow_id":"wf-dag"`, `"version":2`,
				`"depends_on":[]`, `"depends_on":["branch_a","branch_b"]`, `"join_policy":"ALL_SETTLED"`,
				`"result":{"type_url":"type.googleapis.com/demo.Fetch","payload":"eyJvayI6dHJ1ZX0="}`,
				`"state_changed_at":"2026-12-07T06:00:01.200000+08:00"`,
				`"state_changed_at":"2026-12-07T06:00:02.800000+08:00"`,
			},
			[]string{`"state_changed_at_unix_micro"`},
		},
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

	detailRec := serveReq(h, http.MethodGet, "/v1/workflows/wf-dag/detail", "")
	var parsed struct {
		Steps []struct {
			Name           string `json:"name"`
			StateChangedAt string `json:"state_changed_at"`
			Result         *struct {
				TypeURL string `json:"type_url"`
				Payload []byte `json:"payload"`
			} `json:"result"`
		} `json:"steps"`
	}
	if err := json.Unmarshal(detailRec.Body.Bytes(), &parsed); err != nil || len(parsed.Steps) != 2 {
		t.Fatalf("decode detail = (%+v, %v)", parsed, err)
	}
	ts, err := time.Parse(time.RFC3339Nano, parsed.Steps[0].StateChangedAt)
	if err != nil || ts.UnixMicro() != 1796594401200000 {
		t.Fatalf("fetch state_changed_at = (%q, %v), want unix micro 1796594401200000", parsed.Steps[0].StateChangedAt, err)
	}
	if parsed.Steps[0].Result == nil || string(parsed.Steps[0].Result.Payload) != `{"ok":true}` {
		t.Fatalf("fetch result = %+v, want decoded json payload", parsed.Steps[0].Result)
	}
	if parsed.Steps[1].Result != nil {
		t.Fatalf("join step without output must omit result, got %+v", parsed.Steps[1].Result)
	}
}

func TestHTTPListRetryAndEmbeddedWebUI(t *testing.T) {
	createdAt := time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)
	deadlineAt := createdAt.Add(time.Minute)
	completedAt := createdAt.Add(15 * time.Second)
	var gotListReq workflow.ListRequest
	var gotRetryID, gotRetryStep string
	var gotRetryReq workflow.RetryStepRequest

	h := (&HTTPServer{
		Workflow: stubWorkflowService{
			list: func(_ context.Context, r workflow.ListRequest) (workflow.ListResult, error) {
				gotListReq = r
				if r.Cursor == "bad" {
					return workflow.ListResult{}, fmt.Errorf("%w: invalid list cursor", workflow.ErrInvalidWorkflow)
				}
				return workflow.ListResult{
					Items: []workflow.ListItem{{
						ID: "wf-1", Type: "order.pipeline", Version: 1, Status: workflow.Failed,
						CreatedAt: createdAt, DeadlineAt: deadlineAt, CompletedAt: &completedAt, ErrorMessage: "task failed",
					}},
					NextCursor: "cur-2",
				}, nil
			},
			retryStep: func(_ context.Context, id, stepKey string, r workflow.RetryStepRequest) error {
				gotRetryID, gotRetryStep, gotRetryReq = id, stepKey, r
				switch id {
				case "missing-wf":
					return workflow.ErrWorkflowNotFound
				case "missing-step":
					return workflow.ErrStepNotFound
				case "conflict":
					return fmt.Errorf("%w: workflow status is RUNNING", workflow.ErrRetryConflict)
				default:
					return nil
				}
			},
			detail: func(_ context.Context, id string) (workflow.Detail, error) {
				return workflow.Detail{
					Info: workflow.Info{ID: id, Type: "order.pipeline", Version: 1, Status: workflow.Failed, DeadlineAt: deadlineAt},
					Steps: []workflow.Step{{
						Name: "coupon", Type: "order.coupon", Version: 2, Status: workflow.Failed,
						Attempt: 1, MaxAttempts: 1, JoinPolicy: workflow.JoinPolicyAllSucceeded,
					}},
				}, nil
			},
		},
		WebUI: web.Handler(),
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	}).Handler()

	rec := serveReq(h, http.MethodGet, "/v1/workflows?status=FAILED&type=order.pipeline&limit=10&cursor=abc", "")
	if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("GET /v1/workflows = (HTTP %d, %s)", rec.Code, rec.Body.String())
	}
	if gotListReq != (workflow.ListRequest{Status: workflow.Failed, Type: "order.pipeline", Limit: 10, Cursor: "abc"}) {
		t.Fatalf("list request = %+v", gotListReq)
	}
	if !strings.Contains(rec.Body.String(), `"workflow_id":"wf-1"`) || !strings.Contains(rec.Body.String(), `"next_cursor":"cur-2"`) {
		t.Fatalf("list body = %s", rec.Body.String())
	}
	if rec := serveReq(h, http.MethodGet, "/v1/workflows?limit=abc", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid limit = HTTP %d, want 400", rec.Code)
	}
	if rec := serveReq(h, http.MethodGet, "/v1/workflows?cursor=bad", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor = HTTP %d, want 400", rec.Code)
	}

	if rec := serveReq(h, http.MethodPost, "/v1/workflows/wf-1/steps/coupon/retry", ""); rec.Code != http.StatusOK || gotRetryID != "wf-1" || gotRetryStep != "coupon" || gotRetryReq.Timeout != 0 {
		t.Fatalf("empty body retry = (HTTP %d, id=%s, step=%s, req=%+v)", rec.Code, gotRetryID, gotRetryStep, gotRetryReq)
	}
	if rec := serveReq(h, http.MethodPost, "/v1/workflows/wf-1/steps/coupon/retry", `{"timeout_ms":45000}`); rec.Code != http.StatusOK || gotRetryReq.Timeout != 45*time.Second {
		t.Fatalf("timeout retry = (HTTP %d, req=%+v)", rec.Code, gotRetryReq)
	}
	for _, tc := range []struct {
		path, body string
		want       int
	}{
		{"/v1/workflows/wf-1/steps/coupon/retry", `{"timeout_ms":-1}`, http.StatusBadRequest},
		{"/v1/workflows/wf-1/steps/coupon/retry", `{bad`, http.StatusBadRequest},
		{"/v1/workflows/wf-1/steps/coupon/retry", `{}{}`, http.StatusBadRequest},
		{"/v1/workflows/wf-1/steps/coupon/retry", `{}` + strings.Repeat(" ", (64<<10)+1), http.StatusRequestEntityTooLarge},
		{"/v1/workflows/missing-wf/steps/coupon/retry", "", http.StatusNotFound},
		{"/v1/workflows/missing-step/steps/coupon/retry", "", http.StatusNotFound},
		{"/v1/workflows/conflict/steps/coupon/retry", "", http.StatusConflict},
	} {
		if rec := serveReq(h, http.MethodPost, tc.path, tc.body); rec.Code != tc.want {
			t.Fatalf("POST %s (%s) = HTTP %d, want %d", tc.path, tc.body, rec.Code, tc.want)
		}
	}

	if rec := serveReq(h, http.MethodGet, "/v1/workflows/wf-1/detail", ""); rec.Code != http.StatusOK ||
		!strings.Contains(rec.Body.String(), `"type":"order.coupon"`) ||
		!strings.Contains(rec.Body.String(), `"version":2`) ||
		!strings.Contains(rec.Body.String(), `"attempt":1`) ||
		!strings.Contains(rec.Body.String(), `"max_attempts":1`) {
		t.Fatalf("enriched detail body = %s", rec.Body.String())
	}

	if rec := serveReq(h, http.MethodGet, "/", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Workflow Server Console") {
		t.Fatalf("GET / = (HTTP %d, len=%d)", rec.Code, rec.Body.Len())
	}
	if rec := serveReq(h, http.MethodGet, "/assets/app.js", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "DAGView") {
		t.Fatalf("GET /assets/app.js = HTTP %d", rec.Code)
	}
	if rec := serveReq(h, http.MethodPost, "/v1/submit", `{}`); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown /v1/submit with WebUI = HTTP %d, want 404", rec.Code)
	}
}
