package e2e_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	demopb "workflowmvp/gen/demo"
	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

func TestE2EBusinessHTTPSubmitAndQuery(t *testing.T) {
	sys := startLocalCluster(t, 10*time.Millisecond)
	startWorker(t, sys.WorkerGRPCAddr(1), 2,
		worker.Handler{
			TaskType: "enrich", TaskVersion: 1,
			Execute: func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
				var in demopb.EnrichInput
				if err := task.GetWorkflowInput().UnmarshalTo(&in); err != nil {
					return nil, err
				}
				return anypb.New(&demopb.EnrichOutput{Text: strings.TrimSpace(in.GetText()) + in.GetSuffix()})
			},
		},
		worker.Handler{
			TaskType: "format", TaskVersion: 1,
			Execute: func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
				var in demopb.EnrichOutput
				if dep := task.GetDependencies()["enrich"]; dep == nil || dep.GetOutput() == nil || dep.GetOutput().UnmarshalTo(&in) != nil {
					return nil, errors.New("invalid enrich dependency")
				}
				return anypb.New(&demopb.FormatOutput{Text: "[grpc:" + strings.TrimSpace(in.GetText()) + "]"})
			},
		},
	)

	rawIn, _ := proto.Marshal(&demopb.EnrichInput{Text: "  hello-e2e ", Suffix: "-ok"})
	submitBody := fmt.Sprintf(`{"type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":%q}`,
		base64.StdEncoding.EncodeToString(rawIn))
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, sys.HTTPBaseURL(0)+"/v1/submit", strings.NewReader(submitBody))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var accepted struct{ WorkflowID, Status string }
	_ = json.NewDecoder(resp.Body).Decode(&accepted)
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || accepted.WorkflowID == "" || accepted.Status != "SUBMITTED" {
		t.Fatalf("submit failed: HTTP %d %+v", resp.StatusCode, accepted)
	}
	// Stop the submitting instance to prove cross-instance durability and queryability.
	sys.StopInstance(0)

	var queried struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
		Result     *struct {
			TypeURL string `json:"type_url"`
			Payload []byte `json:"payload"`
		} `json:"result"`
	}
	pollUntil(t, ctx, "cross-instance query SUCCEEDED", func() bool {
		qReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workflows/"+accepted.WorkflowID, nil)
		qResp, err := http.DefaultClient.Do(qReq)
		if err != nil {
			t.Fatal(err)
		}
		defer qResp.Body.Close()
		queried.Result = nil
		if qResp.StatusCode != http.StatusOK || json.NewDecoder(qResp.Body).Decode(&queried) != nil {
			t.Fatalf("cross-instance query failed: HTTP %d", qResp.StatusCode)
		}
		if queried.Status == string(workflow.Failed) || queried.Status == string(workflow.Cancelled) {
			t.Fatalf("unexpected terminal status: %+v", queried)
		}
		return queried.Status == string(workflow.Succeeded)
	})
	var out demopb.FormatOutput
	if queried.WorkflowID != accepted.WorkflowID || queried.Result == nil ||
		(&anypb.Any{TypeUrl: queried.Result.TypeURL, Value: queried.Result.Payload}).UnmarshalTo(&out) != nil ||
		out.GetText() != "[grpc:hello-e2e-ok]" {
		t.Fatalf("cross-instance query mismatch: %+v text=%q", queried, out.GetText())
	}
}
