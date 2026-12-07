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
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

func TestE2EBusinessHTTPSubmitAndQuery(t *testing.T) {
	sys := startLocalCluster(t, 10*time.Millisecond)
	unmarshalStr := func(a *anypb.Any) (string, error) {
		var s wrapperspb.StringValue
		if a == nil || a.UnmarshalTo(&s) != nil {
			return "", errors.New("invalid StringValue")
		}
		return strings.TrimSpace(s.GetValue()), nil
	}
	startWorker(t, sys.WorkerGRPCAddr(1), 2,
		worker.Handler{TaskType: "e2e_enrich", TaskVersion: 1, Execute: func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			v, err := unmarshalStr(task.GetWorkflowInput())
			if err != nil {
				return nil, err
			}
			return anypb.New(wrapperspb.String(v + "-ok"))
		}},
		worker.Handler{TaskType: "e2e_format", TaskVersion: 1, Execute: func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			v, err := unmarshalStr(task.GetDependencies()["enrich"].GetOutput())
			if err != nil {
				return nil, err
			}
			return anypb.New(wrapperspb.String("[grpc:" + v + "]"))
		}},
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	doJSON := func(method, url, body string, wantCode int, dst any) {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != wantCode || (dst != nil && json.NewDecoder(resp.Body).Decode(dst) != nil) {
			t.Fatalf("%s %s = HTTP %d, want %d", method, url, resp.StatusCode, wantCode)
		}
	}

	rawIn, _ := proto.Marshal(wrapperspb.String("  hello-e2e "))
	submitBody := fmt.Sprintf(`{"type":"e2e.async","type_url":"type.googleapis.com/google.protobuf.StringValue","payload":%q}`, base64.StdEncoding.EncodeToString(rawIn))
	var accepted struct{ WorkflowID, Status string }
	doJSON(http.MethodPost, sys.HTTPBaseURL(0)+"/v1/submit", submitBody, http.StatusAccepted, &accepted)
	if accepted.WorkflowID == "" || accepted.Status != "SUBMITTED" {
		t.Fatalf("unexpected submit response: %+v", accepted)
	}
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
		queried.Result = nil
		doJSON(http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workflows/"+accepted.WorkflowID, "", http.StatusOK, &queried)
		if queried.Status == string(workflow.Failed) || queried.Status == string(workflow.Cancelled) {
			t.Fatalf("unexpected terminal status: %+v", queried)
		}
		return queried.Status == string(workflow.Succeeded)
	})
	if queried.WorkflowID != accepted.WorkflowID || queried.Result == nil {
		t.Fatalf("cross-instance query mismatch: %+v", queried)
	}
	if out, err := unmarshalStr(&anypb.Any{TypeUrl: queried.Result.TypeURL, Value: queried.Result.Payload}); err != nil || out != "[grpc:hello-e2e-ok]" {
		t.Fatalf("cross-instance output = (%q, %v), want [grpc:hello-e2e-ok]", out, err)
	}
	doJSON(http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workers/never-seen-worker", "", http.StatusOK, nil)
}
