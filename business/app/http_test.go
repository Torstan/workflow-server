package app

import (
	"bytes"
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

func (s stubWorkflowService) Create(ctx context.Context, req workflow.CreateRequest) (string, error) {
	return s.create(ctx, req)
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

func (f stubWorkerStatusFunc) GetWorkerStatus(ctx context.Context, instanceID string) (time.Time, bool, error) {
	return f(ctx, instanceID)
}

type stubBuilder struct{}

func (stubBuilder) Build(context.Context, Request) (workflow.CreateRequest, error) {
	return workflow.CreateRequest{}, nil
}

func newTestSubmitHandler(createErr error, logOut io.Writer) (http.Handler, *atomic.Int32) {
	var createCalls atomic.Int32
	svc := New(stubWorkflowService{
		create: func(context.Context, workflow.CreateRequest) (string, error) {
			createCalls.Add(1)
			if createErr != nil {
				return "", createErr
			}
			return "wf-1", nil
		},
	})
	svc.Register("test", stubBuilder{})
	if logOut == nil {
		logOut = io.Discard
	}
	return (&HTTPServer{App: svc, Log: slog.New(slog.NewTextHandler(logOut, nil))}).Handler(), &createCalls
}

func TestHTTPSubmitMapsValidationVsStorageErrors(t *testing.T) {
	t.Run("hides_internal_storage_errors_as_500", func(t *testing.T) {
		var logs bytes.Buffer
		handler, _ := newTestSubmitHandler(errors.New("pgx: dial tcp 10.0.0.5:5432: connection refused"), &logs)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(`{"type":"test"}`)))
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("storage error returned HTTP %d, want 500: %s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), "pgx") || strings.Contains(rec.Body.String(), "connection refused") {
			t.Fatalf("HTTP 500 response leaked internal error details: %q", rec.Body.String())
		}
		if !strings.Contains(logs.String(), "connection refused") {
			t.Fatalf("expected internal error to be logged, got %q", logs.String())
		}
	})

	t.Run("rejects_invalid_method_malformed_json_unknown_type_and_oversized_bodies", func(t *testing.T) {
		handler, calls := newTestSubmitHandler(nil, nil)
		for _, tc := range []struct {
			name   string
			method string
			body   string
			want   int
		}{
			{"wrong_method", http.MethodGet, "", http.StatusMethodNotAllowed},
			{"malformed_json", http.MethodPost, `{bad-json`, http.StatusBadRequest},
			{"unknown_type", http.MethodPost, `{"type":"unknown"}`, http.StatusBadRequest},
			{"trailing_json", http.MethodPost, `{"type":"test"}{"trailing":true}`, http.StatusBadRequest},
			{"oversized_payload", http.MethodPost, `{"type":"test","payload":"` + strings.Repeat("a", (4<<20)+1) + `"}`, http.StatusRequestEntityTooLarge},
			{"oversized_padding", http.MethodPost, `{"type":"test"}` + strings.Repeat(" ", (4<<20)+1), http.StatusRequestEntityTooLarge},
		} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(tc.method, "/v1/submit", strings.NewReader(tc.body)))
			if rec.Code != tc.want {
				t.Fatalf("%s returned HTTP %d, want %d: %s", tc.name, rec.Code, tc.want, rec.Body.String())
			}
		}
		if calls.Load() != 0 {
			t.Fatalf("rejected submits triggered %d Create calls, want 0", calls.Load())
		}
	})
}

func TestHTTPGetWorkflowMapsStatusesAndErrors(t *testing.T) {
	for _, tc := range []struct {
		id       string
		res      workflow.Result
		err      error
		wantCode int
		wantBody string
	}{
		{"missing", workflow.Result{}, workflow.ErrWorkflowNotFound, http.StatusNotFound, ""},
		{"db-err", workflow.Result{}, errors.New("pgx: reset"), http.StatusInternalServerError, ""},
		{"run", workflow.Result{Status: workflow.Running}, nil, http.StatusOK, `"status":"RUNNING"`},
		{"cancel", workflow.Result{Status: workflow.Cancelled, ErrorMessage: "workflow cancelled"}, nil, http.StatusOK, `"error_message":"workflow cancelled"`},
		{"ok", workflow.Result{Status: workflow.Succeeded, Output: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.Out", Data: []byte("ok")}}, nil, http.StatusOK, `"type_url":"type.googleapis.com/demo.Out"`},
	} {
		handler := (&HTTPServer{App: New(stubWorkflowService{
			getResult: func(context.Context, string) (workflow.Result, error) { return tc.res, tc.err },
		})}).Handler()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/workflows/"+tc.id, nil))
		if rec.Code != tc.wantCode {
			t.Fatalf("GET %s returned HTTP %d, want %d: %s", tc.id, rec.Code, tc.wantCode, rec.Body.String())
		}
		if tc.wantCode == http.StatusOK {
			var decoded map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil || !strings.Contains(rec.Body.String(), tc.wantBody) {
				t.Fatalf("GET %s body = %q (err=%v), want JSON containing %s", tc.id, rec.Body.String(), err, tc.wantBody)
			}
		}
	}
}

func TestHTTPGetWorkflowDetailMapsDAGAndErrors(t *testing.T) {
	deadline := time.Date(2026, 12, 7, 6, 5, 0, 0, time.UTC)

	t.Run("returns_dag_steps_with_non_null_depends_on_and_no_store", func(t *testing.T) {
		handler := (&HTTPServer{App: New(stubWorkflowService{
			detail: func(_ context.Context, id string) (workflow.Detail, error) {
				if id != "wf-dag" {
					t.Fatalf("Detail id = %q, want wf-dag", id)
				}
				return workflow.Detail{
					Info: workflow.Info{
						ID:         id,
						Type:       "order.process",
						Version:    2,
						Status:     workflow.Running,
						DeadlineAt: deadline,
					},
					Steps: []workflow.Step{
						{
							Name:                    "fetch",
							Status:                  workflow.Succeeded,
							JoinPolicy:              workflow.JoinPolicyAllSucceeded,
							StateChangedAtUnixMicro: 1796594401200000,
						},
						{
							Name:                    "join",
							Status:                  workflow.Blocked,
							Message:                 "waiting for branch_a",
							DependsOn:               []string{"branch_a", "branch_b"},
							JoinPolicy:              workflow.JoinPolicyAllSettled,
							StateChangedAtUnixMicro: 1796594402800000,
						},
					},
				}, nil
			},
		})}).Handler()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/workflows/wf-dag/detail", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET detail returned HTTP %d, want 200: %s", rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("Cache-Control = %q, want no-store", got)
		}
		var got struct {
			WorkflowID   string          `json:"workflow_id"`
			Type         string          `json:"type"`
			Version      int             `json:"version"`
			Status       workflow.Status `json:"status"`
			DeadlineAt   time.Time       `json:"deadline_at"`
			ErrorMessage string          `json:"error_message"`
			Steps        []struct {
				Name                    string              `json:"name"`
				Status                  workflow.Status     `json:"status"`
				Message                 string              `json:"message"`
				DependsOn               []string            `json:"depends_on"`
				JoinPolicy              workflow.JoinPolicy `json:"join_policy"`
				StateChangedAtUnixMicro int64               `json:"state_changed_at_unix_micro"`
			} `json:"steps"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("decode detail response: %v (%s)", err, rec.Body.String())
		}
		if got.WorkflowID != "wf-dag" || got.Type != "order.process" || got.Version != 2 || got.Status != workflow.Running || !got.DeadlineAt.Equal(deadline) {
			t.Fatalf("decoded detail header = %+v", got)
		}
		if len(got.Steps) != 2 {
			t.Fatalf("len(steps) = %d, want 2", len(got.Steps))
		}
		if got.Steps[0].Name != "fetch" || got.Steps[0].DependsOn == nil || len(got.Steps[0].DependsOn) != 0 || got.Steps[0].JoinPolicy != workflow.JoinPolicyAllSucceeded {
			t.Fatalf("root step = %+v, want non-nil empty depends_on and ALL_SUCCEEDED", got.Steps[0])
		}
		if !strings.Contains(rec.Body.String(), `"depends_on":[]`) {
			t.Fatalf("root step depends_on should marshal as []: %s", rec.Body.String())
		}
		if got.Steps[1].Name != "join" || got.Steps[1].JoinPolicy != workflow.JoinPolicyAllSettled || got.Steps[1].Message != "waiting for branch_a" ||
			len(got.Steps[1].DependsOn) != 2 || got.Steps[1].DependsOn[0] != "branch_a" || got.Steps[1].DependsOn[1] != "branch_b" ||
			got.Steps[1].StateChangedAtUnixMicro != 1796594402800000 {
			t.Fatalf("join step = %+v", got.Steps[1])
		}
	})

	t.Run("maps_not_found_and_hides_storage_errors", func(t *testing.T) {
		var logs bytes.Buffer
		handler := (&HTTPServer{
			App: New(stubWorkflowService{
				detail: func(_ context.Context, id string) (workflow.Detail, error) {
					if id == "missing" {
						return workflow.Detail{}, workflow.ErrWorkflowNotFound
					}
					return workflow.Detail{}, errors.New("pgx: connection reset")
				},
			}),
			Log: slog.New(slog.NewTextHandler(&logs, nil)),
		}).Handler()

		rec404 := httptest.NewRecorder()
		handler.ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/v1/workflows/missing/detail", nil))
		if rec404.Code != http.StatusNotFound {
			t.Fatalf("missing detail returned HTTP %d, want 404: %s", rec404.Code, rec404.Body.String())
		}

		rec500 := httptest.NewRecorder()
		handler.ServeHTTP(rec500, httptest.NewRequest(http.MethodGet, "/v1/workflows/broken/detail", nil))
		if rec500.Code != http.StatusInternalServerError {
			t.Fatalf("storage error detail returned HTTP %d, want 500: %s", rec500.Code, rec500.Body.String())
		}
		if strings.Contains(rec500.Body.String(), "pgx") || strings.Contains(rec500.Body.String(), "connection reset") {
			t.Fatalf("HTTP 500 leaked internal error: %q", rec500.Body.String())
		}
		if !strings.Contains(logs.String(), "connection reset") {
			t.Fatalf("expected storage error to be logged, got %q", logs.String())
		}
	})
}

func TestHTTPCancelWorkflowMapsStatesAndErrors(t *testing.T) {
	t.Run("cancels_running_and_handles_terminal_idempotently", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			id        string
			cancelled bool
		}{
			{"running_transitions_to_cancelled", "wf-run", true},
			{"terminal_is_idempotent_false", "wf-done", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				handler := (&HTTPServer{App: New(stubWorkflowService{
					cancel: func(_ context.Context, id string) (bool, error) {
						if id != tc.id {
							t.Fatalf("Cancel id = %q, want %q", id, tc.id)
						}
						return tc.cancelled, nil
					},
				})}).Handler()

				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/workflows/"+tc.id+"/cancel", nil))
				if rec.Code != http.StatusOK {
					t.Fatalf("POST cancel returned HTTP %d, want 200: %s", rec.Code, rec.Body.String())
				}
				if got := rec.Header().Get("Cache-Control"); got != "no-store" {
					t.Fatalf("Cache-Control = %q, want no-store", got)
				}
				var decoded struct {
					WorkflowID string `json:"workflow_id"`
					Cancelled  bool   `json:"cancelled"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
					t.Fatalf("decode cancel response: %v (%s)", err, rec.Body.String())
				}
				if decoded.WorkflowID != tc.id || decoded.Cancelled != tc.cancelled {
					t.Fatalf("decoded cancel = %+v, want {WorkflowID:%q Cancelled:%t}", decoded, tc.id, tc.cancelled)
				}
			})
		}
	})

	t.Run("maps_method_not_found_and_hides_storage_errors", func(t *testing.T) {
		var logs bytes.Buffer
		handler := (&HTTPServer{
			App: New(stubWorkflowService{
				cancel: func(_ context.Context, id string) (bool, error) {
					if id == "missing" {
						return false, workflow.ErrWorkflowNotFound
					}
					return false, errors.New("pgx: deadlock detected")
				},
			}),
			Log: slog.New(slog.NewTextHandler(&logs, nil)),
		}).Handler()

		rec405 := httptest.NewRecorder()
		handler.ServeHTTP(rec405, httptest.NewRequest(http.MethodGet, "/v1/workflows/wf-1/cancel", nil))
		if rec405.Code != http.StatusMethodNotAllowed {
			t.Fatalf("GET cancel returned HTTP %d, want 405", rec405.Code)
		}

		rec404 := httptest.NewRecorder()
		handler.ServeHTTP(rec404, httptest.NewRequest(http.MethodPost, "/v1/workflows/missing/cancel", nil))
		if rec404.Code != http.StatusNotFound {
			t.Fatalf("missing cancel returned HTTP %d, want 404: %s", rec404.Code, rec404.Body.String())
		}

		rec500 := httptest.NewRecorder()
		handler.ServeHTTP(rec500, httptest.NewRequest(http.MethodPost, "/v1/workflows/broken/cancel", nil))
		if rec500.Code != http.StatusInternalServerError {
			t.Fatalf("storage error cancel returned HTTP %d, want 500: %s", rec500.Code, rec500.Body.String())
		}
		if strings.Contains(rec500.Body.String(), "pgx") || strings.Contains(rec500.Body.String(), "deadlock") {
			t.Fatalf("HTTP 500 leaked internal error: %q", rec500.Body.String())
		}
		if !strings.Contains(logs.String(), "deadlock detected") {
			t.Fatalf("expected storage error to be logged, got %q", logs.String())
		}
	})
}

func TestHTTPGetWorkerStatusMapsStatesAndErrors(t *testing.T) {
	cst := time.FixedZone("CST", 8*3600)
	seenLocal := time.Date(2026, 12, 7, 14, 30, 0, 123456000, cst)
	wantUTC := seenLocal.UTC()

	t.Run("maps_online_offline_and_unknown_workers", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			instanceID   string
			seen         time.Time
			online       bool
			wantLastSeen *time.Time
		}{
			{"online_normalizes_utc", "worker-online", seenLocal, true, &wantUTC},
			{"known_offline_preserves_last_heartbeat", "worker-offline", seenLocal, false, &wantUTC},
			{"unknown_or_pruned_omits_last_heartbeat", "worker-unknown", time.Time{}, false, nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				handler := (&HTTPServer{
					App: New(stubWorkflowService{}),
					WorkerStatus: stubWorkerStatusFunc(func(_ context.Context, id string) (time.Time, bool, error) {
						if id != tc.instanceID {
							t.Fatalf("GetWorkerStatus id = %q, want %q", id, tc.instanceID)
						}
						return tc.seen, tc.online, nil
					}),
				}).Handler()

				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/workers/"+tc.instanceID, nil))
				if rec.Code != http.StatusOK {
					t.Fatalf("GET worker returned HTTP %d, want 200: %s", rec.Code, rec.Body.String())
				}
				if got := rec.Header().Get("Cache-Control"); got != "no-store" {
					t.Fatalf("Cache-Control = %q, want no-store", got)
				}
				var decoded struct {
					InstanceID      string     `json:"instance_id"`
					Online          bool       `json:"online"`
					LastHeartbeatAt *time.Time `json:"last_heartbeat_at"`
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &decoded); err != nil {
					t.Fatalf("decode worker status: %v (%s)", err, rec.Body.String())
				}
				if decoded.InstanceID != tc.instanceID || decoded.Online != tc.online {
					t.Fatalf("decoded worker = %+v, want id=%q online=%t", decoded, tc.instanceID, tc.online)
				}
				if tc.wantLastSeen == nil {
					if decoded.LastHeartbeatAt != nil || strings.Contains(rec.Body.String(), "last_heartbeat_at") {
						t.Fatalf("unknown worker unexpectedly included last_heartbeat_at: %s", rec.Body.String())
					}
				} else {
					if decoded.LastHeartbeatAt == nil || !decoded.LastHeartbeatAt.Equal(*tc.wantLastSeen) {
						t.Fatalf("last_heartbeat_at = %v, want %v", decoded.LastHeartbeatAt, *tc.wantLastSeen)
					}
					if !strings.Contains(rec.Body.String(), `"last_heartbeat_at":"2026-12-07T06:30:00.123456Z"`) {
						t.Fatalf("expected UTC RFC3339 timestamp, got %s", rec.Body.String())
					}
				}
			})
		}
	})

	t.Run("maps_method_storage_error_and_unconfigured_reader", func(t *testing.T) {
		var logs bytes.Buffer
		handler := (&HTTPServer{
			App: New(stubWorkflowService{}),
			WorkerStatus: stubWorkerStatusFunc(func(context.Context, string) (time.Time, bool, error) {
				return time.Time{}, false, errors.New("pgx: connection closed")
			}),
			Log: slog.New(slog.NewTextHandler(&logs, nil)),
		}).Handler()

		rec405 := httptest.NewRecorder()
		handler.ServeHTTP(rec405, httptest.NewRequest(http.MethodPost, "/v1/workers/w-1", nil))
		if rec405.Code != http.StatusMethodNotAllowed {
			t.Fatalf("POST worker returned HTTP %d, want 405", rec405.Code)
		}

		rec500 := httptest.NewRecorder()
		handler.ServeHTTP(rec500, httptest.NewRequest(http.MethodGet, "/v1/workers/w-1", nil))
		if rec500.Code != http.StatusInternalServerError {
			t.Fatalf("storage error worker returned HTTP %d, want 500: %s", rec500.Code, rec500.Body.String())
		}
		if strings.Contains(rec500.Body.String(), "pgx") || strings.Contains(rec500.Body.String(), "connection closed") {
			t.Fatalf("HTTP 500 leaked internal error: %q", rec500.Body.String())
		}
		if !strings.Contains(logs.String(), "connection closed") {
			t.Fatalf("expected storage error to be logged, got %q", logs.String())
		}

		unconfigured := (&HTTPServer{App: New(stubWorkflowService{})}).Handler()
		rec404 := httptest.NewRecorder()
		unconfigured.ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/v1/workers/w-1", nil))
		if rec404.Code != http.StatusNotFound {
			t.Fatalf("unconfigured worker endpoint returned HTTP %d, want 404", rec404.Code)
		}
	})
}
