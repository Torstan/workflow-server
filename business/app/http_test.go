package app

import (
	"bytes"
	"context"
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
	create func(context.Context, workflow.CreateRequest) (string, error)
}

func (s stubWorkflowService) Create(ctx context.Context, req workflow.CreateRequest) (string, error) {
	return s.create(ctx, req)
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
