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

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
	"workflow-server/workflow/worker"
)

func TestE2EBusinessHTTPCreateAndQuery(t *testing.T) {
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
		worker.Handler{TaskType: "e2e_optional_fail", TaskVersion: 1, Execute: func(_ context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
			return nil, errors.New("optional branch unavailable")
		}},
		worker.Handler{TaskType: "e2e_format", TaskVersion: 1, Execute: func(_ context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			deps := task.GetDependencies()
			v, err := unmarshalStr(deps["enrich"].GetOutput())
			if err != nil {
				return nil, err
			}
			tag := "full"
			if opt := deps["optional"]; opt == nil || opt.GetStatus() != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
				tag = "degraded"
			}
			return anypb.New(wrapperspb.String("[grpc:" + v + ":" + tag + "]"))
		}},
	)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	doJSON := func(method, url, body string, wantCode int, dst any) {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, method, url, strings.NewReader(body))
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != wantCode || (dst != nil && json.NewDecoder(resp.Body).Decode(dst) != nil) {
			t.Fatalf("%s %s = HTTP %d, want %d", method, url, resp.StatusCode, wantCode)
		}
	}

	// Removed /v1/submit returns 404; cyclic DAG returns 400.
	doJSON(http.MethodPost, sys.HTTPBaseURL(0)+"/v1/submit", `{"type":"e2e.async"}`, http.StatusNotFound, nil)
	doJSON(http.MethodPost, sys.HTTPBaseURL(0)+"/v1/workflows",
		`{"type":"bad.cycle","version":1,"max_concurrency":1,"timeout_ms":10000,"tasks":[{"key":"a","type":"tp","version":1,"depends_on":["b"]},{"key":"b","type":"tp","version":1,"depends_on":["a"]}]}`,
		http.StatusBadRequest, nil)

	rawIn, _ := proto.Marshal(wrapperspb.String("  hello-e2e "))
	createBody := fmt.Sprintf(`{
		"type":"e2e.dynamic","version":1,"priority":10,"max_concurrency":2,"timeout_ms":60000,
		"input":{"type_url":"type.googleapis.com/google.protobuf.StringValue","payload":%q},
		"result_task_key":"format",
		"tasks":[
			{"key":"enrich","type":"e2e_enrich","version":1,"max_attempts":3},
			{"key":"optional","type":"e2e_optional_fail","version":1,"max_attempts":1},
			{"key":"format","type":"e2e_format","version":1,"depends_on":["enrich","optional"],"join_policy":"ALL_SETTLED","max_attempts":3}
		]
	}`, base64.StdEncoding.EncodeToString(rawIn))
	var created struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
	}
	doJSON(http.MethodPost, sys.HTTPBaseURL(0)+"/v1/workflows", createBody, http.StatusAccepted, &created)
	if created.WorkflowID == "" || created.Status != string(workflow.Running) {
		t.Fatalf("unexpected create response: %+v", created)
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
		doJSON(http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workflows/"+created.WorkflowID, "", http.StatusOK, &queried)
		if queried.Status == string(workflow.Failed) || queried.Status == string(workflow.Cancelled) {
			t.Fatalf("unexpected terminal status: %+v", queried)
		}
		return queried.Status == string(workflow.Succeeded)
	})
	if queried.WorkflowID != created.WorkflowID || queried.Result == nil {
		t.Fatalf("cross-instance query mismatch: %+v", queried)
	}
	if out, err := unmarshalStr(&anypb.Any{TypeUrl: queried.Result.TypeURL, Value: queried.Result.Payload}); err != nil || out != "[grpc:hello-e2e-ok:degraded]" {
		t.Fatalf("cross-instance output = (%q, %v), want [grpc:hello-e2e-ok:degraded]", out, err)
	}

	var detail struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
		Steps      []struct {
			Name           string   `json:"name"`
			Status         string   `json:"status"`
			Message        string   `json:"message"`
			DependsOn      []string `json:"depends_on"`
			JoinPolicy     string   `json:"join_policy"`
			StateChangedAt string   `json:"state_changed_at"`
			Result         *struct {
				TypeURL string `json:"type_url"`
				Payload []byte `json:"payload"`
			} `json:"result"`
		} `json:"steps"`
	}
	doJSON(http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workflows/"+created.WorkflowID+"/detail", "", http.StatusOK, &detail)
	if detail.WorkflowID != created.WorkflowID || detail.Status != string(workflow.Succeeded) || len(detail.Steps) != 3 {
		t.Fatalf("unexpected cross-instance detail: %+v", detail)
	}
	stepByName := make(map[string]int, len(detail.Steps))
	for i, s := range detail.Steps {
		stepByName[s.Name] = i
		parsed, err := time.Parse("2006-01-02T15:04:05.000000Z07:00", s.StateChangedAt)
		if err != nil || parsed.IsZero() {
			t.Fatalf("step %s state_changed_at = %q, err=%v, want RFC3339 microsecond timestamp", s.Name, s.StateChangedAt, err)
		}
	}
	enrichStep := detail.Steps[stepByName["enrich"]]
	if enrichStep.Result == nil {
		t.Fatalf("enrich step missing result: %+v", enrichStep)
	}
	if out, err := unmarshalStr(&anypb.Any{TypeUrl: enrichStep.Result.TypeURL, Value: enrichStep.Result.Payload}); err != nil || out != "hello-e2e-ok" {
		t.Fatalf("enrich step output = (%q, %v), want hello-e2e-ok", out, err)
	}
	optionalStep := detail.Steps[stepByName["optional"]]
	if optionalStep.Status != string(workflow.Failed) || optionalStep.Message != "optional branch unavailable" || optionalStep.Result != nil {
		t.Fatalf("optional step = %+v, want FAILED with error message and nil result", optionalStep)
	}
	formatStep := detail.Steps[stepByName["format"]]
	if formatStep.Result == nil {
		t.Fatalf("format step missing result: %+v", formatStep)
	}
	if out, err := unmarshalStr(&anypb.Any{TypeUrl: formatStep.Result.TypeURL, Value: formatStep.Result.Payload}); err != nil || out != "[grpc:hello-e2e-ok:degraded]" {
		t.Fatalf("format step output = (%q, %v), want [grpc:hello-e2e-ok:degraded]", out, err)
	}

	// Verify HTTP cancel flow on Instance 1.
	var toCancel struct {
		WorkflowID string `json:"workflow_id"`
	}
	doJSON(http.MethodPost, sys.HTTPBaseURL(1)+"/v1/workflows",
		`{"type":"e2e.cancel","version":1,"max_concurrency":1,"timeout_ms":60000,"tasks":[{"key":"wait","type":"unclaimed_type","version":1}]}`,
		http.StatusAccepted, &toCancel)
	var cancelResp struct {
		WorkflowID string `json:"workflow_id"`
		Cancelled  bool   `json:"cancelled"`
	}
	doJSON(http.MethodPost, sys.HTTPBaseURL(1)+"/v1/workflows/"+toCancel.WorkflowID+"/cancel", "", http.StatusOK, &cancelResp)
	if cancelResp.WorkflowID != toCancel.WorkflowID || !cancelResp.Cancelled {
		t.Fatalf("first cancel = %+v, want cancelled=true", cancelResp)
	}
	doJSON(http.MethodPost, sys.HTTPBaseURL(1)+"/v1/workflows/"+toCancel.WorkflowID+"/cancel", "", http.StatusOK, &cancelResp)
	if cancelResp.Cancelled {
		t.Fatalf("second cancel = %+v, want idempotent cancelled=false", cancelResp)
	}

	doJSON(http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workers/never-seen-worker", "", http.StatusOK, nil)
}
