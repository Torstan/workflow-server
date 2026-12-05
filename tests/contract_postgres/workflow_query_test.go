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

	"workflowmvp/workflow"
)

func TestWorkflowQueryAfterHTTPReplacement(t *testing.T) {
	_, startHTTP, endpoint, cancelledID := workflowQueryFixtures(t)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	first := startHTTP(0)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, first.URL+"/v1/submit",
		strings.NewReader(`{"type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":"CgVoZWxsbw=="}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := first.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != http.StatusAccepted {
		t.Fatalf("submit returned HTTP %d: %s (err=%v)", resp.StatusCode, data, err)
	}
	var accepted struct{ WorkflowID, Status string }
	if err := json.Unmarshal(data, &accepted); err != nil || accepted.WorkflowID == "" || accepted.Status != "SUBMITTED" {
		t.Fatalf("submit response = %+v, err=%v", accepted, err)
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
		r, err := http.NewRequestWithContext(ctx, http.MethodGet, second.URL+"/v1/workflows/"+id, nil)
		if err != nil {
			t.Fatal(err)
		}
		res, err := second.Client().Do(r)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != wantStatus {
			body, _ := io.ReadAll(res.Body)
			t.Fatalf("query %q returned HTTP %d, want %d: %s", id, res.StatusCode, wantStatus, body)
		}
		var out queryResponse
		if wantStatus == http.StatusOK {
			if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
				t.Fatal(err)
			}
		}
		return out
	}

	if cur := query(accepted.WorkflowID, http.StatusOK); cur.WorkflowID != accepted.WorkflowID || cur.Status != string(workflow.Running) || cur.Result != nil {
		t.Fatalf("query before execution = %+v", cur)
	}
	query(strings.Repeat("f", 32), http.StatusNotFound)
	if cancelled := query(cancelledID, http.StatusOK); cancelled.WorkflowID != cancelledID || cancelled.Status != string(workflow.Cancelled) ||
		cancelled.Result != nil || cancelled.ErrorMessage != "workflow cancelled" {
		t.Fatalf("query cancelled workflow with no result step = %+v", cancelled)
	}

	upstream := pull(t, ctx, endpoint, "A", "enrich")
	middle := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.EnrichOutput", Data: []byte("\x0a\x09committed")}
	if err := endpoint.Report(ctx, "A", upstream, workflow.Succeeded, &middle, ""); err != nil {
		t.Fatal(err)
	}
	downstream := pull(t, ctx, endpoint, "B", "format")
	assertDependency(t, downstream.Dependencies, "enrich", workflow.Succeeded, &middle, "")
	final := workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.FormatOutput", Data: []byte("\x0a\x04done")}
	if err := endpoint.Report(ctx, "B", downstream, workflow.Succeeded, &final, ""); err != nil {
		t.Fatal(err)
	}

	var cur queryResponse
	eventually(t, func() bool {
		cur = query(accepted.WorkflowID, http.StatusOK)
		return cur.Status == string(workflow.Succeeded)
	})
	if cur.WorkflowID != accepted.WorkflowID || cur.Result == nil ||
		cur.Result.TypeURL != final.TypeURL || !bytes.Equal(cur.Result.Payload, final.Data) {
		t.Fatalf("terminal response = %+v, want %s and %+v", cur, accepted.WorkflowID, final)
	}
}
