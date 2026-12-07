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

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

func TestE2EBusinessHTTPCancelAndWorkerStatus(t *testing.T) {
	sys := startLocalCluster(t, 10*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 1. Submit on instance 0, then cancel atomically via instance 1.
	rawIn, _ := proto.Marshal(&demopb.EnrichInput{Text: "cancel-me", Suffix: "-e2e"})
	submitBody := fmt.Sprintf(`{"type":"demo.async","type_url":"type.googleapis.com/demo.EnrichInput","payload":%q}`,
		base64.StdEncoding.EncodeToString(rawIn))
	subReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, sys.HTTPBaseURL(0)+"/v1/submit", strings.NewReader(submitBody))
	subReq.Header.Set("Content-Type", "application/json")
	subResp, err := http.DefaultClient.Do(subReq)
	if err != nil {
		t.Fatal(err)
	}
	var accepted struct{ WorkflowID, Status string }
	_ = json.NewDecoder(subResp.Body).Decode(&accepted)
	subResp.Body.Close()
	if subResp.StatusCode != http.StatusAccepted || accepted.WorkflowID == "" {
		t.Fatalf("submit failed: HTTP %d %+v", subResp.StatusCode, accepted)
	}

	postCancel := func(id string) (int, struct {
		WorkflowID string `json:"workflow_id"`
		Cancelled  bool   `json:"cancelled"`
	}) {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, sys.HTTPBaseURL(1)+"/v1/workflows/"+id+"/cancel", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			WorkflowID string `json:"workflow_id"`
			Cancelled  bool   `json:"cancelled"`
		}
		if resp.StatusCode == http.StatusOK {
			if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
				t.Fatalf("decode cancel %s: %v", id, err)
			}
		}
		return resp.StatusCode, body
	}

	if code, body := postCancel(accepted.WorkflowID); code != http.StatusOK || body.WorkflowID != accepted.WorkflowID || !body.Cancelled {
		t.Fatalf("first cross-instance cancel = (%d, %+v), want (200, cancelled=true)", code, body)
	}
	if code, body := postCancel(accepted.WorkflowID); code != http.StatusOK || body.WorkflowID != accepted.WorkflowID || body.Cancelled {
		t.Fatalf("second idempotent cancel = (%d, %+v), want (200, cancelled=false)", code, body)
	}
	if code, _ := postCancel("missing-workflow-id"); code != http.StatusNotFound {
		t.Fatalf("unknown workflow cancel = HTTP %d, want 404", code)
	}

	detailReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workflows/"+accepted.WorkflowID+"/detail", nil)
	detailResp, err := http.DefaultClient.Do(detailReq)
	if err != nil {
		t.Fatal(err)
	}
	var detail struct {
		Status       workflow.Status `json:"status"`
		ErrorMessage string          `json:"error_message"`
		Steps        []struct {
			Name   string          `json:"name"`
			Status workflow.Status `json:"status"`
		} `json:"steps"`
	}
	decodeErr := json.NewDecoder(detailResp.Body).Decode(&detail)
	detailResp.Body.Close()
	if detailResp.StatusCode != http.StatusOK || decodeErr != nil || detail.Status != workflow.Cancelled || len(detail.Steps) != 2 {
		t.Fatalf("detail after cancel = (HTTP %d, err=%v, %+v), want CANCELLED with 2 steps", detailResp.StatusCode, decodeErr, detail)
	}
	for _, step := range detail.Steps {
		if step.Status != workflow.Cancelled {
			t.Fatalf("step %s status = %s after workflow cancel, want CANCELLED", step.Name, step.Status)
		}
	}

	// 2. Heartbeat on instance 0, then observe worker liveness via instance 1 HTTP API.
	conn, err := grpc.NewClient(sys.WorkerGRPCAddr(0), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	const instanceID = "e2e-http-worker-1"
	if _, err := pb.NewWorkerSchedulerClient(conn).Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: instanceID}); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	getWorker := func(id string) struct {
		InstanceID      string     `json:"instance_id"`
		Online          bool       `json:"online"`
		LastHeartbeatAt *time.Time `json:"last_heartbeat_at"`
	} {
		t.Helper()
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workers/"+id, nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var body struct {
			InstanceID      string     `json:"instance_id"`
			Online          bool       `json:"online"`
			LastHeartbeatAt *time.Time `json:"last_heartbeat_at"`
		}
		if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil {
			t.Fatalf("GET worker %s failed: HTTP %d", id, resp.StatusCode)
		}
		return body
	}

	onlineStatus := getWorker(instanceID)
	if onlineStatus.InstanceID != instanceID || !onlineStatus.Online || onlineStatus.LastHeartbeatAt == nil || onlineStatus.LastHeartbeatAt.IsZero() {
		t.Fatalf("online worker status = %+v, want online=true with non-zero last_heartbeat_at", onlineStatus)
	}
	unknownStatus := getWorker("never-seen-worker")
	if unknownStatus.InstanceID != "never-seen-worker" || unknownStatus.Online || unknownStatus.LastHeartbeatAt != nil {
		t.Fatalf("unknown worker status = %+v, want online=false and nil last_heartbeat_at", unknownStatus)
	}
}
