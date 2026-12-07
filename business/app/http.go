package app

import (
	"context"
	"encoding/base64"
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

func (s *HTTPServer) logger() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

type httpEnvelope struct {
	TypeURL string `json:"type_url"`
	Payload []byte `json:"payload"`
}

type httpCreateTask struct {
	Key         string              `json:"key"`
	Type        string              `json:"type"`
	Version     int                 `json:"version"`
	DependsOn   []string            `json:"depends_on"`
	JoinPolicy  workflow.JoinPolicy `json:"join_policy"`
	Priority    int                 `json:"priority"`
	MaxAttempts int                 `json:"max_attempts"`
}

type httpCreateWorkflow struct {
	Type           string           `json:"type"`
	Version        int              `json:"version"`
	Priority       int              `json:"priority"`
	MaxConcurrency int              `json:"max_concurrency"`
	TimeoutMS      int64            `json:"timeout_ms"`
	Input          *httpEnvelope    `json:"input"`
	Fallback       *httpEnvelope    `json:"fallback"`
	ResultTaskKey  string           `json:"result_task_key"`
	Tasks          []httpCreateTask `json:"tasks"`
}

type httpWorkflowCreated struct {
	WorkflowID string          `json:"workflow_id"`
	Status     workflow.Status `json:"status"`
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

type httpWorkflowDetail struct {
	WorkflowID   string             `json:"workflow_id"`
	Type         string             `json:"type"`
	Version      int                `json:"version"`
	Status       workflow.Status    `json:"status"`
	DeadlineAt   time.Time          `json:"deadline_at"`
	ErrorMessage string             `json:"error_message,omitempty"`
	Steps        []httpWorkflowStep `json:"steps"`
}

type httpWorkflowStep struct {
	Name           string              `json:"name"`
	Status         workflow.Status     `json:"status"`
	Message        string              `json:"message,omitempty"`
	Result         *httpResult         `json:"result,omitempty"`
	DependsOn      []string            `json:"depends_on"`
	JoinPolicy     workflow.JoinPolicy `json:"join_policy"`
	StateChangedAt string              `json:"state_changed_at,omitempty"`
}

type httpWorkflowCancel struct {
	WorkflowID string `json:"workflow_id"`
	Cancelled  bool   `json:"cancelled"`
}

type httpWorkerStatus struct {
	InstanceID      string     `json:"instance_id"`
	Online          bool       `json:"online"`
	LastHeartbeatAt *time.Time `json:"last_heartbeat_at,omitempty"`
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
	return m
}

func (s *HTTPServer) createWorkflow(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	r.Body = http.MaxBytesReader(w, r.Body, maxCreateBodyBytes)
	var q httpCreateWorkflow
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
	if q.TimeoutMS <= 0 || q.TimeoutMS > math.MaxInt64/int64(time.Millisecond) {
		http.Error(w, "timeout_ms must be > 0 and within duration range", http.StatusBadRequest)
		return
	}
	req := workflow.CreateRequest{
		Type:           q.Type,
		Version:        q.Version,
		Priority:       q.Priority,
		MaxConcurrency: q.MaxConcurrency,
		Timeout:        time.Duration(q.TimeoutMS) * time.Millisecond,
		ResultTaskKey:  q.ResultTaskKey,
		Tasks:          make([]workflow.TaskDefinition, len(q.Tasks)),
	}
	if q.Input != nil {
		req.Input = workflow.ProtoEnvelope{TypeURL: q.Input.TypeURL, Data: q.Input.Payload}
	}
	if q.Fallback != nil {
		req.Fallback = workflow.ProtoEnvelope{TypeURL: q.Fallback.TypeURL, Data: q.Fallback.Payload}
	}
	for i, t := range q.Tasks {
		req.Tasks[i] = workflow.TaskDefinition{
			Key:         t.Key,
			Type:        t.Type,
			Version:     t.Version,
			DependsOn:   t.DependsOn,
			JoinPolicy:  t.JoinPolicy,
			Priority:    t.Priority,
			MaxAttempts: t.MaxAttempts,
		}
	}
	id, err := s.Workflow.Create(r.Context(), req)
	if err != nil {
		if errors.Is(err, workflow.ErrInvalidWorkflow) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s.logger().ErrorContext(r.Context(), "create workflow", "err", err)
		http.Error(w, "workflow creation failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(httpWorkflowCreated{WorkflowID: id, Status: workflow.Running})
}

func (s *HTTPServer) getWorkflow(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	res, err := s.Workflow.GetResult(r.Context(), id)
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

func (s *HTTPServer) getWorkflowDetail(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	detail, err := s.Workflow.Detail(r.Context(), id)
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.logger().ErrorContext(r.Context(), "get workflow detail", "workflow_id", id, "err", err)
		http.Error(w, "workflow detail query failed", http.StatusInternalServerError)
		return
	}

	steps := make([]httpWorkflowStep, len(detail.Steps))
	for i, step := range detail.Steps {
		deps := step.DependsOn
		if deps == nil {
			deps = []string{}
		}
		var res *httpResult
		if step.Output.TypeURL != "" || len(step.Output.Data) > 0 {
			res = &httpResult{
				TypeURL: step.Output.TypeURL,
				Payload: base64.StdEncoding.EncodeToString(step.Output.Data),
			}
		}
		var changedAt string
		if step.StateChangedAtUnixMicro != 0 {
			changedAt = time.UnixMicro(step.StateChangedAtUnixMicro).Local().Format(rfc3339Micro)
		}
		steps[i] = httpWorkflowStep{
			Name:           step.Name,
			Status:         step.Status,
			Message:        step.Message,
			Result:         res,
			DependsOn:      deps,
			JoinPolicy:     step.JoinPolicy,
			StateChangedAt: changedAt,
		}
	}
	out := httpWorkflowDetail{
		WorkflowID:   detail.Info.ID,
		Type:         detail.Info.Type,
		Version:      detail.Info.Version,
		Status:       detail.Info.Status,
		DeadlineAt:   detail.Info.DeadlineAt,
		ErrorMessage: detail.Info.ErrorMessage,
		Steps:        steps,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (s *HTTPServer) cancelWorkflow(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	id := r.PathValue("id")
	cancelled, err := s.Workflow.Cancel(r.Context(), id)
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		http.Error(w, "workflow not found", http.StatusNotFound)
		return
	}
	if err != nil {
		s.logger().ErrorContext(r.Context(), "cancel workflow", "workflow_id", id, "err", err)
		http.Error(w, "workflow cancel failed", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(httpWorkflowCancel{
		WorkflowID: id,
		Cancelled:  cancelled,
	})
}

func (s *HTTPServer) getWorkerStatus(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	instanceID := r.PathValue("instance_id")
	seen, online, err := s.WorkerStatus.GetWorkerStatus(r.Context(), instanceID)
	if err != nil {
		s.logger().ErrorContext(r.Context(), "get worker status", "instance_id", instanceID, "err", err)
		http.Error(w, "worker status query failed", http.StatusInternalServerError)
		return
	}
	out := httpWorkerStatus{
		InstanceID: instanceID,
		Online:     online,
	}
	if !seen.IsZero() {
		utc := seen.UTC()
		out.LastHeartbeatAt = &utc
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}
