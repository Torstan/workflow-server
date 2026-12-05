package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"google.golang.org/protobuf/types/known/anypb"
	demopb "workflowmvp/gen/demo"
)

type workflowQueryResponse struct {
	WorkflowID   string `json:"workflow_id"`
	Status       string `json:"status"`
	ErrorMessage string `json:"error_message"`
	Result       *struct {
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"`
	} `json:"result"`
}

func main() {
	backend := flag.String("backend", "http://127.0.0.1:8080", "business API URL")
	text := flag.String("text", "hello", "EnrichInput.text")
	suffix := flag.String("suffix", "-async", "EnrichInput.suffix")
	pollInterval := flag.Duration("poll-interval", 200*time.Millisecond, "workflow status query interval")
	timeout := flag.Duration("timeout", 75*time.Second, "submission and result deadline")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	if err := run(ctx, *backend, *pollInterval, &demopb.EnrichInput{Text: *text, Suffix: *suffix}); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, backend string, pollInterval time.Duration, input *demopb.EnrichInput) error {
	if pollInterval <= 0 {
		return errors.New("poll-interval must be positive")
	}
	baseURL := strings.TrimRight(backend, "/")
	workflowID, err := submitWorkflow(ctx, baseURL, input)
	if err != nil {
		return err
	}
	fmt.Printf("SUBMITTED workflow=%s\n", workflowID)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		cur, err := queryWorkflow(ctx, baseURL, workflowID)
		if err != nil {
			return err
		}
		switch cur.Status {
		case "SUCCEEDED":
			if cur.Result == nil {
				return fmt.Errorf("workflow %s succeeded without result", workflowID)
			}
			var out demopb.FormatOutput
			envelope := &anypb.Any{TypeUrl: cur.Result.TypeURL, Value: cur.Result.Payload}
			if err := envelope.UnmarshalTo(&out); err != nil {
				return fmt.Errorf("decode workflow %s result (%s): %w", workflowID, cur.Result.TypeURL, err)
			}
			fmt.Printf("RESULT workflow=%s status=%s type=demo.FormatOutput text=%q\n", workflowID, cur.Status, out.GetText())
			return nil
		case "FAILED", "CANCELLED":
			resultType := ""
			if cur.Result != nil {
				resultType = cur.Result.TypeURL
			}
			return fmt.Errorf("workflow %s finished with %s (error=%q result_type=%s)", workflowID, cur.Status, cur.ErrorMessage, resultType)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for workflow %s result: %w", workflowID, ctx.Err())
		case <-ticker.C:
		}
	}
}

func submitWorkflow(ctx context.Context, baseURL string, input *demopb.EnrichInput) (string, error) {
	inputEnvelope, err := anypb.New(input)
	if err != nil {
		return "", err
	}
	q := struct {
		Type    string `json:"type"`
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"`
	}{Type: "demo.async", TypeURL: inputEnvelope.GetTypeUrl(), Payload: inputEnvelope.GetValue()}
	body, err := json.Marshal(q)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/submit", bytes.NewReader(body))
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
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("submit status=%d body=%q", resp.StatusCode, b)
	}
	var accepted struct{ WorkflowID, Status string }
	if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		return "", err
	}
	if accepted.WorkflowID == "" || accepted.Status != "SUBMITTED" {
		return "", fmt.Errorf("invalid submission response: %+v", accepted)
	}
	return accepted.WorkflowID, nil
}

func queryWorkflow(ctx context.Context, baseURL, workflowID string) (workflowQueryResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/workflows/"+workflowID, nil)
	if err != nil {
		return workflowQueryResponse{}, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return workflowQueryResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return workflowQueryResponse{}, fmt.Errorf("query workflow %s status=%d body=%q", workflowID, resp.StatusCode, b)
	}
	var out workflowQueryResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return workflowQueryResponse{}, err
	}
	return out, nil
}
