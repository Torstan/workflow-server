// Package order contains runnable business integration examples referenced by README.md.
package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"workflow-server/workflow"
)

// QueryResponse mirrors the JSON payload returned by GET /v1/workflows/{id}.
type QueryResponse struct {
	WorkflowID   string `json:"workflow_id"`
	Status       string `json:"status"`
	ErrorMessage string `json:"error_message"`
	Result       *struct {
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"`
	} `json:"result"`
}

// WorkflowDetail mirrors the JSON payload returned by GET /v1/workflows/{id}/detail.
type WorkflowDetail struct {
	WorkflowID   string         `json:"workflow_id"`
	Type         string         `json:"type"`
	Version      int            `json:"version"`
	Status       string         `json:"status"`
	DeadlineAt   time.Time      `json:"deadline_at"`
	ErrorMessage string         `json:"error_message"`
	Steps        []WorkflowStep `json:"steps"`
}

// WorkflowStep mirrors each step entry returned by GET /v1/workflows/{id}/detail.
type WorkflowStep struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Message string `json:"message"`
	Result  *struct {
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"`
	} `json:"result"`
	DependsOn      []string `json:"depends_on"`
	JoinPolicy     string   `json:"join_policy"`
	StateChangedAt string   `json:"state_changed_at"`
}

type createEnvelopeJSON struct {
	TypeURL string `json:"type_url"`
	Payload []byte `json:"payload"`
}

type createTaskJSON struct {
	Key         string              `json:"key"`
	Type        string              `json:"type"`
	Version     int                 `json:"version"`
	DependsOn   []string            `json:"depends_on,omitempty"`
	JoinPolicy  workflow.JoinPolicy `json:"join_policy,omitempty"`
	Priority    int                 `json:"priority,omitempty"`
	MaxAttempts int                 `json:"max_attempts,omitempty"`
}

type createWorkflowJSON struct {
	Type           string              `json:"type"`
	Version        int                 `json:"version"`
	Priority       int                 `json:"priority,omitempty"`
	MaxConcurrency int                 `json:"max_concurrency"`
	TimeoutMS      int64               `json:"timeout_ms"`
	Input          *createEnvelopeJSON `json:"input,omitempty"`
	Fallback       *createEnvelopeJSON `json:"fallback,omitempty"`
	ResultTaskKey  string              `json:"result_task_key,omitempty"`
	Tasks          []createTaskJSON    `json:"tasks"`
}

// CreateWorkflow submits a dynamic workflow DAG via POST /v1/workflows and returns its workflow ID.
func CreateWorkflow(ctx context.Context, baseURL string, def workflow.CreateRequest) (string, error) {
	payload := createWorkflowJSON{
		Type:           def.Type,
		Version:        def.Version,
		Priority:       def.Priority,
		MaxConcurrency: def.MaxConcurrency,
		TimeoutMS:      def.Timeout.Milliseconds(),
		ResultTaskKey:  def.ResultTaskKey,
		Tasks:          make([]createTaskJSON, len(def.Tasks)),
	}
	if def.Input.TypeURL != "" || len(def.Input.Data) > 0 {
		payload.Input = &createEnvelopeJSON{TypeURL: def.Input.TypeURL, Payload: def.Input.Data}
	}
	if def.Fallback.TypeURL != "" || len(def.Fallback.Data) > 0 {
		payload.Fallback = &createEnvelopeJSON{TypeURL: def.Fallback.TypeURL, Payload: def.Fallback.Data}
	}
	for i, t := range def.Tasks {
		payload.Tasks[i] = createTaskJSON{
			Key:         t.Key,
			Type:        t.Type,
			Version:     t.Version,
			DependsOn:   t.DependsOn,
			JoinPolicy:  t.JoinPolicy,
			Priority:    t.Priority,
			MaxAttempts: t.MaxAttempts,
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}

	url := strings.TrimRight(baseURL, "/") + "/v1/workflows"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("create workflow failed: status=%d body=%q", resp.StatusCode, msg)
	}
	var created struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		return "", err
	}
	if created.WorkflowID == "" {
		return "", errors.New("create workflow returned empty workflow_id")
	}
	return created.WorkflowID, nil
}

// GetWorkflowDetail fetches step-level progress and DAG topology via GET /v1/workflows/{id}/detail.
func GetWorkflowDetail(ctx context.Context, baseURL, workflowID string) (WorkflowDetail, error) {
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows/" + workflowID + "/detail"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return WorkflowDetail{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return WorkflowDetail{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return WorkflowDetail{}, fmt.Errorf("workflow %s not found", workflowID)
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return WorkflowDetail{}, fmt.Errorf("detail status=%d body=%q", resp.StatusCode, msg)
	}
	var detail WorkflowDetail
	if err := json.NewDecoder(resp.Body).Decode(&detail); err != nil {
		return WorkflowDetail{}, fmt.Errorf("decode detail response: %w", err)
	}
	return detail, nil
}

// CancelWorkflow requests atomic workflow cancellation via POST /v1/workflows/{id}/cancel.
func CancelWorkflow(ctx context.Context, baseURL, workflowID string) (bool, error) {
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows/" + workflowID + "/cancel"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		return false, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return false, fmt.Errorf("workflow %s not found", workflowID)
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return false, fmt.Errorf("cancel status=%d body=%q", resp.StatusCode, msg)
	}
	var res struct {
		Cancelled bool `json:"cancelled"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&res); err != nil {
		return false, fmt.Errorf("decode cancel response: %w", err)
	}
	return res.Cancelled, nil
}

const localMicroLayout = "2006-01-02T15:04:05.000000Z07:00"

func formatLocalMicro(t time.Time) string {
	return t.Local().Format(localMicroLayout)
}

var protoJSONOpts = protojson.MarshalOptions{
	UseProtoNames:     true,
	EmitDefaultValues: true,
}

// FormatPayload formats a ProtoEnvelope/Any payload for human-readable display.
// Registered protobuf messages are rendered as compact protojson; unregistered payloads
// fall back to text only when valid printable UTF-8, otherwise a byte-count summary.
func FormatPayload(typeURL string, data []byte) string {
	if typeURL != "" {
		if msg, err := workflow.NewMessage(workflow.ProtoEnvelope{TypeURL: typeURL, Data: data}); err == nil {
			if raw, err := protoJSONOpts.Marshal(msg); err == nil {
				var compact bytes.Buffer
				if json.Compact(&compact, raw) == nil {
					return compact.String()
				}
				return string(raw)
			}
		}
	}
	if isPrintableUTF8(data) {
		return string(data)
	}
	return fmt.Sprintf("<%d bytes>", len(data))
}

func isPrintableUTF8(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	for _, r := range string(data) {
		if (r < 0x20 && r != '\t' && r != '\n' && r != '\r') || r == 0x7f {
			return false
		}
	}
	return true
}

func formatStepResult(typeURL string, data []byte) string {
	if typeURL == "" && len(data) == 0 {
		return ""
	}
	return fmt.Sprintf(" result=%s(%s)", typeURL, FormatPayload(typeURL, data))
}

// PrintWorkflowDetail formats a WorkflowDetail snapshot to out (defaults to os.Stdout).
func PrintWorkflowDetail(out io.Writer, detail WorkflowDetail) {
	if out == nil {
		out = os.Stdout
	}
	fmt.Fprintf(out, "Workflow %s [%s] status=%s deadline=%s\n",
		detail.WorkflowID, detail.Type, detail.Status, formatLocalMicro(detail.DeadlineAt))
	for _, step := range detail.Steps {
		changedAt := step.StateChangedAt
		if parsed, err := time.Parse(time.RFC3339Nano, changedAt); err == nil {
			changedAt = formatLocalMicro(parsed)
		} else if changedAt == "" {
			changedAt = "-"
		}
		var resultSummary string
		if step.Result != nil {
			resultSummary = formatStepResult(step.Result.TypeURL, step.Result.Payload)
		}
		fmt.Fprintf(out, "  - step=%-12s status=%-10s policy=%-13s deps=%v changed_at=%s msg=%q%s\n",
			step.Name, step.Status, step.JoinPolicy, step.DependsOn, changedAt, step.Message, resultSummary)
	}
}

// WaitResult polls GET /v1/workflows/{id} until the workflow reaches a terminal status.
// When SUCCEEDED and out != nil, the result envelope is unmarshaled into out.
func WaitResult(ctx context.Context, baseURL, workflowID string, interval time.Duration, out proto.Message) (QueryResponse, error) {
	if interval <= 0 {
		return QueryResponse{}, errors.New("poll interval must be > 0")
	}
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows/" + workflowID
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		cur, err := queryWorkflowOnce(ctx, url, workflowID)
		if err != nil {
			return QueryResponse{}, err
		}
		switch cur.Status {
		case "SUCCEEDED":
			if out != nil && cur.Result != nil {
				env := &anypb.Any{TypeUrl: cur.Result.TypeURL, Value: cur.Result.Payload}
				if err := env.UnmarshalTo(out); err != nil {
					return cur, fmt.Errorf("unmarshal result (%s): %w", cur.Result.TypeURL, err)
				}
			}
			return cur, nil
		case "FAILED", "CANCELLED":
			return cur, nil
		}

		select {
		case <-ctx.Done():
			return QueryResponse{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func queryWorkflowOnce(ctx context.Context, url, workflowID string) (QueryResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return QueryResponse{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return QueryResponse{}, err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound {
		return QueryResponse{}, fmt.Errorf("workflow %s not found", workflowID)
	}
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return QueryResponse{}, fmt.Errorf("query status=%d body=%q", resp.StatusCode, msg)
	}
	var cur QueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&cur); err != nil {
		return QueryResponse{}, fmt.Errorf("decode query response: %w", err)
	}
	return cur, nil
}
