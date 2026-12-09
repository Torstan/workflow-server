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

// EnvelopeJSON mirrors the {"type_url","payload"} envelope in HTTP requests and responses.
type EnvelopeJSON struct {
	TypeURL string `json:"type_url"`
	Payload []byte `json:"payload"`
}

// QueryResponse mirrors the JSON payload returned by GET /v1/workflows/{id}.
type QueryResponse struct {
	WorkflowID   string        `json:"workflow_id"`
	Status       string        `json:"status"`
	ErrorMessage string        `json:"error_message"`
	Result       *EnvelopeJSON `json:"result"`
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
	Name           string        `json:"name"`
	Status         string        `json:"status"`
	Message        string        `json:"message"`
	Result         *EnvelopeJSON `json:"result"`
	DependsOn      []string      `json:"depends_on"`
	JoinPolicy     string        `json:"join_policy"`
	StateChangedAt string        `json:"state_changed_at"`
}

func doJSON(ctx context.Context, method, url string, reqBody any, wantStatus int, notFoundMsg string, dst any) error {
	var body io.Reader
	if reqBody != nil {
		raw, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if notFoundMsg != "" && resp.StatusCode == http.StatusNotFound {
		return errors.New(notFoundMsg)
	}
	if resp.StatusCode != wantStatus {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("%s %s: status=%d body=%q", method, url, resp.StatusCode, msg)
	}
	return json.NewDecoder(resp.Body).Decode(dst)
}

// CreateWorkflow submits a dynamic workflow DAG via POST /v1/workflows and returns its workflow ID.
func CreateWorkflow(ctx context.Context, baseURL string, def workflow.CreateRequest) (string, error) {
	payload := struct {
		Type           string                    `json:"type"`
		Version        int                       `json:"version"`
		Priority       int                       `json:"priority,omitempty"`
		MaxConcurrency int                       `json:"max_concurrency"`
		TimeoutMS      int64                     `json:"timeout_ms"`
		Input          *EnvelopeJSON             `json:"input,omitempty"`
		Fallback       *EnvelopeJSON             `json:"fallback,omitempty"`
		ResultTaskKey  string                    `json:"result_task_key,omitempty"`
		Tasks          []workflow.TaskDefinition `json:"tasks"`
	}{
		Type: def.Type, Version: def.Version, Priority: def.Priority, MaxConcurrency: def.MaxConcurrency,
		TimeoutMS: def.Timeout.Milliseconds(), ResultTaskKey: def.ResultTaskKey, Tasks: def.Tasks,
	}
	if def.Input.TypeURL != "" || len(def.Input.Data) > 0 {
		payload.Input = &EnvelopeJSON{TypeURL: def.Input.TypeURL, Payload: def.Input.Data}
	}
	if def.Fallback.TypeURL != "" || len(def.Fallback.Data) > 0 {
		payload.Fallback = &EnvelopeJSON{TypeURL: def.Fallback.TypeURL, Payload: def.Fallback.Data}
	}
	var created struct {
		WorkflowID string `json:"workflow_id"`
	}
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows"
	if err := doJSON(ctx, http.MethodPost, url, payload, http.StatusAccepted, "", &created); err != nil {
		return "", err
	}
	if created.WorkflowID == "" {
		return "", errors.New("create workflow returned empty workflow_id")
	}
	return created.WorkflowID, nil
}

// GetWorkflowDetail fetches step-level progress and DAG topology via GET /v1/workflows/{id}/detail.
func GetWorkflowDetail(ctx context.Context, baseURL, workflowID string) (WorkflowDetail, error) {
	var detail WorkflowDetail
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows/" + workflowID + "/detail"
	err := doJSON(ctx, http.MethodGet, url, nil, http.StatusOK, fmt.Sprintf("workflow %s not found", workflowID), &detail)
	return detail, err
}

// CancelWorkflow requests atomic workflow cancellation via POST /v1/workflows/{id}/cancel.
func CancelWorkflow(ctx context.Context, baseURL, workflowID string) (bool, error) {
	var res struct {
		Cancelled bool `json:"cancelled"`
	}
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows/" + workflowID + "/cancel"
	err := doJSON(ctx, http.MethodPost, url, nil, http.StatusOK, fmt.Sprintf("workflow %s not found", workflowID), &res)
	return res.Cancelled, err
}

const localMicroLayout = "2006-01-02T15:04:05.000000Z07:00"

var protoJSONOpts = protojson.MarshalOptions{UseProtoNames: true, EmitDefaultValues: true}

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

// PrintWorkflowDetail formats a WorkflowDetail snapshot to out (defaults to os.Stdout).
func PrintWorkflowDetail(out io.Writer, detail WorkflowDetail) {
	if out == nil {
		out = os.Stdout
	}
	fmt.Fprintf(out, "Workflow %s [%s] status=%s deadline=%s\n",
		detail.WorkflowID, detail.Type, detail.Status, detail.DeadlineAt.Local().Format(localMicroLayout))
	for _, step := range detail.Steps {
		changedAt := step.StateChangedAt
		if parsed, err := time.Parse(time.RFC3339Nano, changedAt); err == nil {
			changedAt = parsed.Local().Format(localMicroLayout)
		} else if changedAt == "" {
			changedAt = "-"
		}
		var resultSummary string
		if step.Result != nil && (step.Result.TypeURL != "" || len(step.Result.Payload) > 0) {
			resultSummary = fmt.Sprintf(" result=%s(%s)", step.Result.TypeURL, FormatPayload(step.Result.TypeURL, step.Result.Payload))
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
	notFound := fmt.Sprintf("workflow %s not found", workflowID)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		var cur QueryResponse
		if err := doJSON(ctx, http.MethodGet, url, nil, http.StatusOK, notFound, &cur); err != nil {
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
