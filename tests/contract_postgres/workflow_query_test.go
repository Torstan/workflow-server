package contract_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	api "workflowmvp/tests/contract"
)

func TestWorkflowQueryAfterHTTPReplacement(t *testing.T) {
	startHTTP, endpoint, cancelledID := workflowQueryFixtures(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	first := startHTTP(0)
	body := strings.NewReader(`{"request_id":"polling","type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":"CgVoZWxsbw=="}`)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, first.URL+"/v1/submit", body)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := first.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusAccepted {
		t.Fatalf("submit without callback returned HTTP %d: %s", response.StatusCode, data)
	}
	var accepted struct{ WorkflowID, Status string }
	if err := json.Unmarshal(data, &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.WorkflowID == "" || accepted.Status != "SUBMITTED" {
		t.Fatalf("submit response = %+v", accepted)
	}
	first.Close()

	second := startHTTP(1)
	type queryResponse struct {
		WorkflowID   string `json:"workflow_id"`
		Status       string `json:"status"`
		ErrorMessage string `json:"error_message"`
		Result       *struct {
			TypeURL string `json:"type_url"`
			Payload []byte `json:"payload"`
		} `json:"result"`
	}
	query := func(id string, wantStatus int) queryResponse {
		t.Helper()
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, second.URL+"/v1/workflows/"+id, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, err := second.Client().Do(request)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		if response.StatusCode != wantStatus {
			body, _ := io.ReadAll(response.Body)
			t.Fatalf("query %q returned HTTP %d, want %d: %s", id, response.StatusCode, wantStatus, body)
		}
		var result queryResponse
		if wantStatus == http.StatusOK {
			if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
				t.Fatal(err)
			}
		}
		return result
	}

	current := query(accepted.WorkflowID, http.StatusOK)
	if current.WorkflowID != accepted.WorkflowID || current.Status != string(api.WorkflowRunning) || current.Result != nil {
		t.Fatalf("query before execution = %+v", current)
	}
	query(strings.Repeat("f", 32), http.StatusNotFound)
	cancelled := query(cancelledID, http.StatusOK)
	if cancelled.WorkflowID != cancelledID || cancelled.Status != string(api.WorkflowCancelled) ||
		cancelled.Result != nil || cancelled.ErrorMessage != "workflow cancelled" {
		t.Fatalf("query cancelled workflow with no result step = %+v", cancelled)
	}

	final := api.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.FormatOutput", Data: []byte("\x0a\x04done")}
	for _, step := range []struct {
		taskType string
		output   api.ProtoEnvelope
	}{
		{"enrich", api.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.EnrichOutput", Data: []byte("\x0a\x05hello")}},
		{"format", final},
	} {
		work := pull(t, ctx, endpoint, "query-test", step.taskType)
		if work.WorkflowID != accepted.WorkflowID {
			t.Fatalf("%s assignment = %+v", step.taskType, work)
		}
		if err := endpoint.Report(ctx, "query-test", work, api.StepSucceeded, &step.output, ""); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool {
		current = query(accepted.WorkflowID, http.StatusOK)
		return current.Status == string(api.WorkflowSucceeded)
	})
	if current.WorkflowID != accepted.WorkflowID || current.Result == nil ||
		current.Result.TypeURL != final.TypeURL || !bytes.Equal(current.Result.Payload, final.Data) {
		t.Fatalf("terminal response = %+v, want workflow %s and result %+v", current, accepted.WorkflowID, final)
	}
}
