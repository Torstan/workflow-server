package app

import (
	"encoding/json"
	"net/http"

	"workflowmvp/business/contract"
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
		a, err := s.App.Submit(r.Context(), Request{RequestID: q.RequestID, Type: q.Type, Payload: contract.ProtoEnvelope{TypeURL: q.TypeURL, Data: q.Payload}, Callback: contract.CallbackSpec{Kind: contract.CallbackHTTP, Target: q.CallbackURL}})
		if err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		s.Watcher.Track(a.WorkflowID)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(a)
	})
	return m
}
