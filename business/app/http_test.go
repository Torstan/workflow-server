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

	"workflowmvp/workflow"
)

type stubWorkflowService struct {
	workflow.Service
	create    func(context.Context, workflow.CreateRequest) (string, error)
	getResult func(context.Context, string) (workflow.Result, error)
}

func (s stubWorkflowService) Create(ctx context.Context, req workflow.CreateRequest) (string, error) {
	return s.create(ctx, req)
}

func (s stubWorkflowService) GetResult(ctx context.Context, id string) (workflow.Result, error) {
	return s.getResult(ctx, id)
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
