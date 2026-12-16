package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"workflow-server/workflow"
)

const (
	maxCreateBodyBytes = 4 << 20
	maxRetryBodyBytes  = 64 << 10
	rfc3339Micro       = "2006-01-02T15:04:05.000000Z07:00"
)

// WorkerStatusReader queries worker session liveness from the scheduler.
type WorkerStatusReader interface {
	GetWorkerStatus(ctx context.Context, instanceID string) (lastHeartbeat time.Time, online bool, err error)
}

type HTTPServer struct {
	Workflow     workflow.Service
	WorkerStatus WorkerStatusReader // optional; nil leaves GET /v1/workers/{instance_id} unregistered
	WebUI        http.Handler       // optional; nil leaves GET / and GET /assets/* unregistered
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
	Type           string              `json:"type,omitempty"`
	Version        int                 `json:"version,omitempty"`
	Status         workflow.Status     `json:"status"`
	Attempt        int                 `json:"attempt"`
	MaxAttempts    int                 `json:"max_attempts,omitempty"`
	Message        string              `json:"message,omitempty"`
	Result         *httpEnvelope       `json:"result,omitempty"`
	DependsOn      []string            `json:"depends_on"`
	JoinPolicy     workflow.JoinPolicy `json:"join_policy"`
	StateChangedAt string              `json:"state_changed_at,omitempty"`
}

type httpWorkflowListItem struct {
	WorkflowID   string          `json:"workflow_id"`
	Type         string          `json:"type"`
	Version      int             `json:"version"`
	Status       workflow.Status `json:"status"`
	CreatedAt    time.Time       `json:"created_at"`
	DeadlineAt   time.Time       `json:"deadline_at"`
	CompletedAt  *time.Time      `json:"completed_at,omitempty"`
	ErrorMessage string          `json:"error_message,omitempty"`
}

func (s *HTTPServer) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /v1/workflows", s.listWorkflows)
	m.HandleFunc("POST /v1/workflows", s.createWorkflow)
	m.HandleFunc("GET /v1/workflows/{id}", s.getWorkflow)
	m.HandleFunc("GET /v1/workflows/{id}/detail", s.getWorkflowDetail)
	m.HandleFunc("POST /v1/workflows/{id}/cancel", s.cancelWorkflow)
	m.HandleFunc("POST /v1/workflows/{id}/steps/{step_key}/retry", s.retryWorkflowStep)
	if s.WorkerStatus != nil {
		m.HandleFunc("GET /v1/workers/{instance_id}", s.getWorkerStatus)
	}
	if s.WebUI != nil {
		m.Handle("GET /{$}", s.WebUI)
		m.Handle("GET /assets/", s.WebUI)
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

func decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, allowEmpty bool, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	dec := json.NewDecoder(r.Body)
	err := dec.Decode(dst)
	if allowEmpty && errors.Is(err, io.EOF) {
		return true
	}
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
			return false
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func (s *HTTPServer) createWorkflow(w http.ResponseWriter, r *http.Request) {
	var q httpCreateWorkflow
	if !decodeJSONBody(w, r, maxCreateBodyBytes, false, &q) {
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
			Name: step.Name, Type: step.Type, Version: step.Version, Status: step.Status,
			Attempt: step.Attempt, MaxAttempts: step.MaxAttempts, Message: step.Message, Result: res,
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

func (s *HTTPServer) listWorkflows(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	req := workflow.ListRequest{
		Status: workflow.Status(q.Get("status")),
		Type:   q.Get("type"),
		Cursor: q.Get("cursor"),
	}
	if rawLimit := q.Get("limit"); rawLimit != "" {
		limit, err := strconv.Atoi(rawLimit)
		if err != nil {
			http.Error(w, "limit must be an integer", http.StatusBadRequest)
			return
		}
		req.Limit = limit
	}
	res, err := s.Workflow.List(r.Context(), req)
	if err != nil {
		if errors.Is(err, workflow.ErrInvalidWorkflow) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.writeServiceError(w, r, "list workflows", "workflow list failed", err)
		return
	}
	items := make([]httpWorkflowListItem, len(res.Items))
	for i, it := range res.Items {
		items[i] = httpWorkflowListItem{
			WorkflowID:   it.ID,
			Type:         it.Type,
			Version:      it.Version,
			Status:       it.Status,
			CreatedAt:    it.CreatedAt.UTC(),
			DeadlineAt:   it.DeadlineAt.UTC(),
			ErrorMessage: it.ErrorMessage,
		}
		if it.CompletedAt != nil {
			utc := it.CompletedAt.UTC()
			items[i].CompletedAt = &utc
		}
	}
	s.writeJSON(w, http.StatusOK, struct {
		Workflows  []httpWorkflowListItem `json:"workflows"`
		NextCursor string                 `json:"next_cursor,omitempty"`
	}{Workflows: items, NextCursor: res.NextCursor})
}

func (s *HTTPServer) retryWorkflowStep(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	stepKey := r.PathValue("step_key")
	var body struct {
		TimeoutMS int64 `json:"timeout_ms"`
	}
	if !decodeJSONBody(w, r, maxRetryBodyBytes, true, &body) {
		return
	}
	if body.TimeoutMS < 0 || body.TimeoutMS > math.MaxInt64/int64(time.Millisecond) {
		http.Error(w, "timeout_ms must be >= 0 and within duration range", http.StatusBadRequest)
		return
	}
	err := s.Workflow.RetryStep(r.Context(), id, stepKey, workflow.RetryStepRequest{
		Timeout: time.Duration(body.TimeoutMS) * time.Millisecond,
	})
	if err != nil {
		switch {
		case errors.Is(err, workflow.ErrInvalidWorkflow):
			http.Error(w, err.Error(), http.StatusBadRequest)
		case errors.Is(err, workflow.ErrStepNotFound):
			http.Error(w, "workflow step not found", http.StatusNotFound)
		case errors.Is(err, workflow.ErrRetryConflict):
			http.Error(w, err.Error(), http.StatusConflict)
		default:
			s.writeServiceError(w, r, "retry workflow step", "workflow step retry failed", err)
		}
		return
	}
	s.writeJSON(w, http.StatusOK, struct {
		WorkflowID string          `json:"workflow_id"`
		StepName   string          `json:"step_name"`
		Status     workflow.Status `json:"status"`
	}{WorkflowID: id, StepName: stepKey, Status: workflow.Running})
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
