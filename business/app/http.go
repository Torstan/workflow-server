package app

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"

	"workflowmvp/workflow"
)

const maxSubmitBodyBytes = 4 << 20

type HTTPServer struct {
	App *Service
	Log *slog.Logger
}

func (s *HTTPServer) logger() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

type httpSubmit struct {
	Type        string `json:"type"`
	TypeURL     string `json:"type_url"`
	Payload     []byte `json:"payload"`
	CallbackURL string `json:"callback_url"`
}

type httpWorkflowResult struct {
	WorkflowID   string          `json:"workflow_id"`
	Status       workflow.Status `json:"status"`
	ErrorMessage string          `json:"error_message,omitempty"`
	Result       *httpResult     `json:"result,omitempty"`
}

type httpResult struct {
	TypeURL string `json:"type_url"`
	Payload string `json:"payload"`
}

func (s *HTTPServer) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("/v1/submit", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", 405)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, maxSubmitBodyBytes)
		var q httpSubmit
		dec := json.NewDecoder(r.Body)
		err := dec.Decode(&q)
		if err == nil {
			var trailing any
			if tailErr := dec.Decode(&trailing); !errors.Is(tailErr, io.EOF) {
				if tailErr != nil {
					err = tailErr
				} else {
					err = errors.New("unexpected trailing data in request body")
				}
			}
		}
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				http.Error(w, "request body too large", http.StatusRequestEntityTooLarge)
				return
			}
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		a, err := s.App.Submit(r.Context(), Request{
			Type:     q.Type,
			Payload:  workflow.ProtoEnvelope{TypeURL: q.TypeURL, Data: q.Payload},
			Callback: CallbackSpec{Kind: CallbackHTTP, Target: q.CallbackURL},
		})
		if err != nil {
			if errors.Is(err, ErrInvalidRequest) {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.logger().ErrorContext(r.Context(), "submit workflow", "err", err)
			http.Error(w, "workflow submission failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(a)
	})
	m.HandleFunc("GET /v1/workflows/{id}", s.getWorkflow)
	return m
}

func (s *HTTPServer) getWorkflow(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	res, err := s.App.Workflow.GetResult(r.Context(), id)
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, "workflow query failed", http.StatusInternalServerError)
		return
	}

	out := httpWorkflowResult{WorkflowID: id, Status: res.Status}
	switch res.Status {
	case workflow.Succeeded, workflow.Failed:
		if res.Output.TypeURL != "" {
			out.Result = &httpResult{TypeURL: res.Output.TypeURL, Payload: base64.StdEncoding.EncodeToString(res.Output.Data)}
		}
		out.ErrorMessage = res.ErrorMessage
	case workflow.Cancelled:
		out.ErrorMessage = res.ErrorMessage
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
