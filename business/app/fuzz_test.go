package app

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"

	"workflowmvp/workflow"
)

func FuzzHTTPSubmitAndCallbackValidation(f *testing.F) {
	f.Add([]byte(`{"type":"test","callback_url":"http://127.0.0.1:8080/cb"}`), "http://127.0.0.1:8080/cb")
	f.Add([]byte(`{"type":"test","callback_url":"http://:8080/cb"}`), "http://:8080/cb")
	f.Add([]byte(`{"type":"test","callback_url":"http://example.com:99999/cb"}`), "http://example.com:99999/cb")
	f.Add([]byte(`{"type":"test","callback_url":"https://example.com/cb?a=1"}`), "https://example.com/cb?a=1")
	f.Add([]byte(`{"type":"test","callback_url":"ftp://example.com/cb"}`), "ftp://example.com/cb")
	f.Add([]byte(`{invalid-json`), "://bad")
	f.Add([]byte(`{"type":"test"}{"trailing":true}`), "")

	f.Fuzz(func(t *testing.T, rawBody []byte, rawCallback string) {
		svc := New(createFuncWorkflowService{
			create: func(context.Context, workflow.CreateRequest) (string, error) {
				return "wf-fuzz", nil
			},
		})
		svc.Register("test", stubBuilder{})
		handler := (&HTTPServer{App: svc, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}).Handler()

		// 1. Raw body fuzzing on /v1/submit must never panic or return 5xx on stub create.
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", bytes.NewReader(rawBody)))
		if rec.Code >= 500 {
			t.Fatalf("raw /v1/submit returned HTTP %d: %s", rec.Code, rec.Body.String())
		}

		// 2. Structured callback_url fuzzing: any accepted URL must be valid for http.NewRequestWithContext,
		// have a non-empty hostname, and (if a port is given) a valid TCP port 1..65535.
		payload, err := json.Marshal(httpSubmit{Type: "test", CallbackURL: rawCallback})
		if err != nil {
			return
		}
		rec = httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/submit", bytes.NewReader(payload)))
		if rec.Code == http.StatusAccepted && rawCallback != "" {
			if _, err := http.NewRequestWithContext(context.Background(), http.MethodPost, rawCallback, nil); err != nil {
				t.Fatalf("accepted callback_url %q rejected by http.NewRequestWithContext: %v", rawCallback, err)
			}
			u, err := url.Parse(rawCallback)
			if err != nil || strings.TrimSpace(u.Hostname()) == "" {
				t.Fatalf("accepted callback_url %q has empty hostname (parsed=%+v, err=%v)", rawCallback, u, err)
			}
			if port := u.Port(); port != "" {
				n, err := strconv.Atoi(port)
				if err != nil || n < 1 || n > 65535 {
					t.Fatalf("accepted callback_url %q has invalid port %q", rawCallback, port)
				}
			}
		}
	})
}
