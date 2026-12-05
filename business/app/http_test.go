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

type createFuncWorkflowService struct {
	stubWorkflowService
	create func(context.Context, workflow.CreateRequest) (string, error)
}

func (s createFuncWorkflowService) Create(ctx context.Context, req workflow.CreateRequest) (string, error) {
	return s.create(ctx, req)
}

func TestHTTPSubmitMapsValidationVsStorageErrors(t *testing.T) {
	t.Run("rejects_invalid_callback_urls", func(t *testing.T) {
		var createCalls atomic.Int32
		svc := New(createFuncWorkflowService{
			create: func(context.Context, workflow.CreateRequest) (string, error) {
				createCalls.Add(1)
				return "wf-1", nil
			},
		})
		svc.Register("test", stubBuilder{})
		handler := (&HTTPServer{App: svc}).Handler()

		for _, badURL := range []string{"://bad", "ftp://example.com/cb", "/relative/path", "http:///missing-host"} {
			body := `{"type":"test","callback_url":` + `"` + badURL + `"` + `}`
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(body)))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("callback_url %q returned HTTP %d, want 400: %s", badURL, rec.Code, rec.Body.String())
			}
		}
		if createCalls.Load() != 0 {
			t.Fatalf("invalid callback_url triggered %d Create calls, want 0", createCalls.Load())
		}
	})

	t.Run("hides_internal_storage_errors_as_500", func(t *testing.T) {
		var logs bytes.Buffer
		svc := New(createFuncWorkflowService{
			create: func(context.Context, workflow.CreateRequest) (string, error) {
				return "", errors.New("pgx: dial tcp 10.0.0.5:5432: connection refused")
			},
		})
		svc.Register("test", stubBuilder{})
		handler := (&HTTPServer{App: svc, Log: slog.New(slog.NewTextHandler(&logs, nil))}).Handler()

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

	t.Run("builder_or_type_errors_remain_400", func(t *testing.T) {
		svc := New(stubWorkflowService{})
		handler := (&HTTPServer{App: svc, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(`{"type":"unknown"}`)))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("unknown type returned HTTP %d, want 400", rec.Code)
		}
	})

	t.Run("rejects_oversized_body", func(t *testing.T) {
		var createCalls atomic.Int32
		svc := New(createFuncWorkflowService{
			create: func(context.Context, workflow.CreateRequest) (string, error) {
				createCalls.Add(1)
				return "wf-1", nil
			},
		})
		svc.Register("test", stubBuilder{})
		handler := (&HTTPServer{App: svc, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler()

		oversized := `{"type":"test","payload":"` + strings.Repeat("a", (4<<20)+1) + `"}`
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(oversized)))
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("oversized submit body returned HTTP %d, want 413: %s", rec.Code, rec.Body.String())
		}
		if createCalls.Load() != 0 {
			t.Fatalf("oversized submit triggered %d Create calls, want 0", createCalls.Load())
		}
	})
}
