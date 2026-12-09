package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"time"

	"workflow-server/workflow"
)

const (
	maxCreateBodyBytes = 4 << 20
	rfc3339Micro       = "2006-01-02T15:04:05.000000Z07:00"
)

// WorkerStatusReader queries worker session liveness from the scheduler.
type WorkerStatusReader interface {
	GetWorkerStatus(ctx context.Context, instanceID string) (lastHeartbeat time.Time, online bool, err error)
}

type HTTPServer struct {
	Workflow     workflow.Service
	WorkerStatus WorkerStatusReader // optional; nil leaves GET /v1/workers/{instance_id} unregistered
	Log          *slog.Logger
}

type httpEnvelope struct {
	TypeURL string `json:"type_url"`
	Payload []byte `json:"payload"`
}

func toHTTPEnvelope(e workflow.ProtoEnvelope) *httpEnvelope {
	data := e.Data
	if data == nil {
		data = []byte{}
	}
	return &httpEnvelope{TypeURL: e.TypeURL, Payload: data}
}

type httpCreateWorkflow struct {
	Type           string                    `json:"type"`
	Version        int                       `json:"version"`
	Priority       int                       `json:"priority"`
	MaxConcurrency int                       `json:"max_concurrency"`
	TimeoutMS      int64                     `json:"timeout_ms"`
	Input          *httpEnvelope             `json:"input"`
	Fallback       *httpEnvelope             `json:"fallback"`
	ResultTaskKey  string                    `json:"result_task_key"`
	Tasks          []workflow.TaskDefinition `json:"tasks"`
}

type httpWorkflowStep struct {
	Name           string              `json:"name"`
	Status         workflow.Status     `json:"status"`
	Message        string              `json:"message,omitempty"`
	Result         *httpEnvelope       `json:"result,omitempty"`
	DependsOn      []string            `json:"depends_on"`
	JoinPolicy     workflow.JoinPolicy `json:"join_policy"`
	StateChangedAt string              `json:"state_changed_at,omitempty"`
}

func (s *HTTPServer) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /v1/workflows", s.createWorkflow)
	m.HandleFunc("GET /v1/workflows/{id}", s.getWorkflow)
	m.HandleFunc("GET /v1/workflows/{id}/detail", s.getWorkflowDetail)
	m.HandleFunc("POST /v1/workflows/{id}/cancel", s.cancelWorkflow)
	if s.WorkerStatus != nil {
		m.HandleFunc("GET /v1/workers/{instance_id}", s.getWorkerStatus)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		m.ServeHTTP(w, r)
	})
}

func (s *HTTPServer) writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *HTTPServer) writeServiceError(w http.ResponseWriter, r *http.Request, op, msg string, err error) {
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}
	log := s.Log
	if log == nil {
		log = slog.Default()
	}
	log.ErrorContext(r.Context(), op, "err", err)
	http.Error(w, msg, http.StatusInternalServerError)
}

func (s *HTTPServer) createWorkflow(w http.ResponseWriter, r *http.Request) {
	r.Body = http.MaxBytesReader(w, r.Body, maxCreateBodyBytes)
	var q httpCreateWorkflow
	dec := json.NewDecoder(r.Body)
	err := dec.Decode(&q)
	if err == nil {
		var trailing any
		if tailErr := dec.Decode(&trailing); !errors.Is(tailErr, io.EOF) {
			if err = tailErr; err == nil {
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
	if q.TimeoutMS <= 0 || q.TimeoutMS > math.MaxInt64/int64(time.Millisecond) {
		http.Error(w, "timeout_ms must be > 0 and within duration range", http.StatusBadRequest)
		return
	}
	req := workflow.CreateRequest{
		Type: q.Type, Version: q.Version, Priority: q.Priority, MaxConcurrency: q.MaxConcurrency,
		Timeout: time.Duration(q.TimeoutMS) * time.Millisecond, ResultTaskKey: q.ResultTaskKey, Tasks: q.Tasks,
	}
	if q.Input != nil {
		req.Input = workflow.ProtoEnvelope{TypeURL: q.Input.TypeURL, Data: q.Input.Payload}
	}
	if q.Fallback != nil {
		req.Fallback = workflow.ProtoEnvelope{TypeURL: q.Fallback.TypeURL, Data: q.Fallback.Payload}
	}
	id, err := s.Workflow.Create(r.Context(), req)
	if err != nil {
		if errors.Is(err, workflow.ErrInvalidWorkflow) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.writeServiceError(w, r, "create workflow", "workflow creation failed", err)
		return
	}
	s.writeJSON(w, http.StatusAccepted, struct {
		WorkflowID string          `json:"workflow_id"`
		Status     workflow.Status `json:"status"`
	}{WorkflowID: id, Status: workflow.Running})
}

func (s *HTTPServer) getWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	res, err := s.Workflow.GetResult(r.Context(), id)
	if err != nil {
		s.writeServiceError(w, r, "get workflow", "workflow query failed", err)
		return
	}
	out := struct {
		WorkflowID   string          `json:"workflow_id"`
		Status       workflow.Status `json:"status"`
		ErrorMessage string          `json:"error_message,omitempty"`
		Result       *httpEnvelope   `json:"result,omitempty"`
	}{WorkflowID: id, Status: res.Status}
	switch res.Status {
	case workflow.Succeeded, workflow.Failed:
		if res.Output.TypeURL != "" {
			out.Result = toHTTPEnvelope(res.Output)
		}
		out.ErrorMessage = res.ErrorMessage
	case workflow.Cancelled:
		out.ErrorMessage = res.ErrorMessage
	}
	s.writeJSON(w, http.StatusOK, out)
}

func (s *HTTPServer) getWorkflowDetail(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	detail, err := s.Workflow.Detail(r.Context(), id)
	if err != nil {
		s.writeServiceError(w, r, "get workflow detail", "workflow detail query failed", err)
		return
	}
	steps := make([]httpWorkflowStep, len(detail.Steps))
	for i, step := range detail.Steps {
		deps := step.DependsOn
		if deps == nil {
			deps = []string{}
		}
		var res *httpEnvelope
		if step.Output.TypeURL != "" || len(step.Output.Data) > 0 {
			res = toHTTPEnvelope(step.Output)
		}
		var changedAt string
		if step.StateChangedAtUnixMicro != 0 {
			changedAt = time.UnixMicro(step.StateChangedAtUnixMicro).Local().Format(rfc3339Micro)
		}
		steps[i] = httpWorkflowStep{
			Name: step.Name, Status: step.Status, Message: step.Message, Result: res,
			DependsOn: deps, JoinPolicy: step.JoinPolicy, StateChangedAt: changedAt,
		}
	}
	s.writeJSON(w, http.StatusOK, struct {
		WorkflowID   string             `json:"workflow_id"`
		Type         string             `json:"type"`
		Version      int                `json:"version"`
		Status       workflow.Status    `json:"status"`
		DeadlineAt   time.Time          `json:"deadline_at"`
		ErrorMessage string             `json:"error_message,omitempty"`
		Steps        []httpWorkflowStep `json:"steps"`
	}{
		WorkflowID: detail.Info.ID, Type: detail.Info.Type, Version: detail.Info.Version,
		Status: detail.Info.Status, DeadlineAt: detail.Info.DeadlineAt, ErrorMessage: detail.Info.ErrorMessage,
		Steps: steps,
	})
}

func (s *HTTPServer) cancelWorkflow(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	cancelled, err := s.Workflow.Cancel(r.Context(), id)
	if err != nil {
		s.writeServiceError(w, r, "cancel workflow", "workflow cancel failed", err)
		return
	}
	s.writeJSON(w, http.StatusOK, struct {
		WorkflowID string `json:"workflow_id"`
		Cancelled  bool   `json:"cancelled"`
	}{WorkflowID: id, Cancelled: cancelled})
}

func (s *HTTPServer) getWorkerStatus(w http.ResponseWriter, r *http.Request) {
	instanceID := r.PathValue("instance_id")
	seen, online, err := s.WorkerStatus.GetWorkerStatus(r.Context(), instanceID)
	if err != nil {
		s.writeServiceError(w, r, "get worker status", "worker status query failed", err)
		return
	}
	out := struct {
		InstanceID      string     `json:"instance_id"`
		Online          bool       `json:"online"`
		LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
	}{InstanceID: instanceID, Online: online}
	if !seen.IsZero() {
		utc := seen.UTC()
		out.LastHeartbeatAt = &utc
	}
	s.writeJSON(w, http.StatusOK, out)
}
