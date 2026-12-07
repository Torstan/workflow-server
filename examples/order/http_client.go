package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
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

// SubmitOrder submits an "order.fulfill" workflow via POST /v1/submit and returns its workflow ID.
func SubmitOrder(ctx context.Context, baseURL string, input proto.Message) (string, error) {
	env, err := anypb.New(input)
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(struct {
		Type    string `json:"type"`
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"`
	}{
		Type:    "order.fulfill",
		TypeURL: env.GetTypeUrl(),
		Payload: env.GetValue(),
	})
	if err != nil {
		return "", err
	}

	url := strings.TrimRight(baseURL, "/") + "/v1/submit"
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
		return "", fmt.Errorf("submit failed: status=%d body=%q", resp.StatusCode, msg)
	}
	var accepted struct {
		WorkflowID string `json:"WorkflowID"`
		Status     string `json:"Status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		return "", err
	}
	if accepted.WorkflowID == "" {
		return "", errors.New("submit returned empty workflow ID")
	}
	return accepted.WorkflowID, nil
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
