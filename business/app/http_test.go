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

func newTestSubmitHandler(createErr error, logOut io.Writer) (*Service, http.Handler, *atomic.Int32) {
	var createCalls atomic.Int32
	svc := New(createFuncWorkflowService{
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
	return svc, (&HTTPServer{App: svc, Log: slog.New(slog.NewTextHandler(logOut, nil))}).Handler(), &createCalls
}

func TestHTTPSubmitMapsValidationVsStorageErrors(t *testing.T) {
	t.Run("rejects_invalid_callback_urls", func(t *testing.T) {
		_, handler, calls := newTestSubmitHandler(nil, nil)
		for _, badURL := range []string{
			"://bad", "ftp://example.com/cb", "/relative/path", "http:///missing-host",
			"http://:8080/cb", "http://example.com:0/cb", "http://example.com:99999/cb",
		} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit",
				strings.NewReader(`{"type":"test","callback_url":"`+badURL+`"}`)))
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("callback_url %q returned HTTP %d, want 400: %s", badURL, rec.Code, rec.Body.String())
			}
		}
		if calls.Load() != 0 {
			t.Fatalf("invalid callback_url triggered %d Create calls, want 0", calls.Load())
		}
	})

	t.Run("hides_internal_storage_errors_as_500", func(t *testing.T) {
		var logs bytes.Buffer
		_, handler, _ := newTestSubmitHandler(errors.New("pgx: dial tcp 10.0.0.5:5432: connection refused"), &logs)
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

	t.Run("rejects_unknown_type_trailing_json_and_oversized_bodies", func(t *testing.T) {
		_, handler, calls := newTestSubmitHandler(nil, nil)
		for _, tc := range []struct {
			name string
			body string
			want int
		}{
			{"unknown_type", `{"type":"unknown"}`, http.StatusBadRequest},
			{"trailing_json", `{"type":"test"}{"trailing":true}`, http.StatusBadRequest},
			{"oversized_payload", `{"type":"test","payload":"` + strings.Repeat("a", (4<<20)+1) + `"}`, http.StatusRequestEntityTooLarge},
			{"oversized_padding", `{"type":"test"}` + strings.Repeat(" ", (4<<20)+1), http.StatusRequestEntityTooLarge},
		} {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", strings.NewReader(tc.body)))
			if rec.Code != tc.want {
				t.Fatalf("%s returned HTTP %d, want %d: %s", tc.name, rec.Code, tc.want, rec.Body.String())
			}
		}
		if calls.Load() != 0 {
			t.Fatalf("rejected submits triggered %d Create calls, want 0", calls.Load())
		}
	})

	t.Run("rejects_secure_grpc_callback_at_submit_boundary", func(t *testing.T) {
		svc, _, calls := newTestSubmitHandler(nil, nil)
		_, err := svc.Submit(context.Background(), Request{
			Type: "test", Callback: CallbackSpec{Kind: CallbackGRPC, Target: "127.0.0.1:9091", Insecure: false},
		})
		if !errors.Is(err, ErrInvalidRequest) || calls.Load() != 0 {
			t.Fatalf("Submit(Insecure=false gRPC) = %v (calls=%d), want ErrInvalidRequest/0", err, calls.Load())
		}
	})
}
