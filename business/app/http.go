package app

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"

	"workflowmvp/business/contract"
	"workflowmvp/workflow"
)

type HTTPServer struct {
	App     *Service
	Watcher *CompletionWatcher
}
type httpSubmit struct {
	RequestID   string `json:"request_id"`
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
		var q httpSubmit
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		a, err := s.App.Submit(r.Context(), Request{
			RequestID: q.RequestID,
			Type:      q.Type,
			Payload:   workflow.ProtoEnvelope{TypeURL: q.TypeURL, Data: q.Payload},
			Callback:  contract.CallbackSpec{Kind: contract.CallbackHTTP, Target: q.CallbackURL},
		})
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		if _, ok := s.App.Submission(a.WorkflowID); ok {
			s.Watcher.Track(a.WorkflowID)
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
