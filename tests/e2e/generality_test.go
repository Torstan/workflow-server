package e2e_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	demopb "workflowmvp/gen/demo"
	"workflowmvp/workflow"
)

func TestE2EComplexDAGTopologiesAndConcurrency(t *testing.T) {
	t.Run("serial_parallel_diamond_settled_and_versions", func(t *testing.T) {
		sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
		startWorkerProcess(t, workerConfig{Name: "w-v1", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 4, Types: "e2e.work:1,e2e.join:1"})
		startWorkerProcess(t, workerConfig{Name: "w-v2", GRPCAddr: sys.WorkerGRPCAddr(1), ObserverURL: obs.URL(), Slots: 4, Types: "e2e.work:2"})
		obs.waitReady(t, "w-v1", "w-v2")
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		// ingest(v1) -> {a1(v1)->a2(v2), b(v1, fails), c(v2)} -> join(ALL_SETTLED, v1) -> final(ALL_SUCCEEDED, v1)
		plan := workflowPlan{
			Payload: "opaque-seed-42",
			Steps: map[string]stepAction{
				"a1": {BarrierGroup: "fanout", BarrierSize: 3},
				"b":  {BarrierGroup: "fanout", BarrierSize: 3, FailAlways: true, FailMsg: "branch-b-boom"},
				"c":  {BarrierGroup: "fanout", BarrierSize: 3},
			},
		}
		id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
			Type: "e2e.diamond", Version: 1, MaxConcurrency: 4, Timeout: 30 * time.Second,
			Input: planEnvelope(t, plan), ResultTaskKey: "final",
			Tasks: []workflow.TaskDefinition{
				{Key: "ingest", Type: "e2e.work", Version: 1, MaxAttempts: 2},
				{Key: "a1", Type: "e2e.work", Version: 1, DependsOn: []string{"ingest"}, MaxAttempts: 2},
				{Key: "a2", Type: "e2e.work", Version: 2, DependsOn: []string{"a1"}, MaxAttempts: 2},
				{Key: "b", Type: "e2e.work", Version: 1, DependsOn: []string{"ingest"}, MaxAttempts: 1},
				{Key: "c", Type: "e2e.work", Version: 2, DependsOn: []string{"ingest"}, MaxAttempts: 2},
				{Key: "join", Type: "e2e.join", Version: 1, DependsOn: []string{"a2", "b", "c"}, JoinPolicy: workflow.JoinPolicyAllSettled, MaxAttempts: 2},
				{Key: "final", Type: "e2e.work", Version: 1, DependsOn: []string{"join"}, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 2},
			},
		})
		if err != nil {
			t.Fatalf("Create diamond DAG: %v", err)
		}
		res := waitTerminal(t, ctx, sys.WorkflowAt(1), id)
		var finalOut, joinOut stepOutput
		if res.Status != workflow.Succeeded || res.Output.TypeURL != "type.googleapis.com/e2e.StepOut" ||
			json.Unmarshal(res.Output.Data, &finalOut) != nil || json.Unmarshal([]byte(finalOut.Deps["join"].Payload), &joinOut) != nil {
			t.Fatalf("unexpected diamond result=%+v final=%+v join=%+v", res, finalOut, joinOut)
		}
		if finalOut.Step != "final" || finalOut.Payload != "opaque-seed-42" ||
			joinOut.Deps["a2"].Status != "SUCCEEDED" || joinOut.Deps["c"].Status != "SUCCEEDED" ||
			joinOut.Deps["b"].Status != "FAILED" || joinOut.Deps["b"].Error != "branch-b-boom" || joinOut.Deps["b"].Payload != "" {
			t.Fatalf("unexpected dataflow final=%+v join=%+v", finalOut, joinOut)
		}

		byStep := map[string]stepEvent{}
		for _, ev := range obs.snapshot() {
			if ev.WorkflowID == id {
				byStep[ev.Step] = ev
			}
		}
		if byStep["a2"].Worker != "w-v2" || byStep["c"].Worker != "w-v2" || byStep["ingest"].Worker != "w-v1" {
			t.Fatalf("version routing mismatch: %+v", byStep)
		}
		if byStep["a1"].StartedAt.Before(byStep["ingest"].FinishedAt) || byStep["a2"].StartedAt.Before(byStep["a1"].FinishedAt) {
			t.Fatalf("serial ordering violated: ingest=%v a1=%v a2=%v", byStep["ingest"], byStep["a1"], byStep["a2"])
		}
		detail, err := sys.WorkflowAt(1).Detail(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range detail.Steps {
			want := workflow.Succeeded
			if s.Name == "b" {
				want = workflow.Failed
			}
			if s.Status != want {
				t.Fatalf("step %s status=%s, want %s", s.Name, s.Status, want)
			}
		}
	})

	t.Run("max_concurrency_bounds_and_no_result_step", func(t *testing.T) {
		sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
		startWorkerProcess(t, workerConfig{Name: "w1", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 4})
		startWorkerProcess(t, workerConfig{Name: "w2", GRPCAddr: sys.WorkerGRPCAddr(1), ObserverURL: obs.URL(), Slots: 4})
		obs.waitReady(t, "w1", "w2")
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()

		steps, tasks := map[string]stepAction{}, make([]workflow.TaskDefinition, 6)
		for i := range tasks {
			k := fmt.Sprintf("p%d", i)
			steps[k] = stepAction{DelayMs: 80}
			tasks[i] = workflow.TaskDefinition{Key: k, Type: "e2e.work", Version: 1, MaxAttempts: 2}
		}
		id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
			Type: "e2e.bounded", Version: 1, MaxConcurrency: 2, Timeout: 30 * time.Second,
			Input: planEnvelope(t, workflowPlan{Steps: steps}), Tasks: tasks,
		})
		if err != nil {
			t.Fatal(err)
		}
		res := waitTerminal(t, ctx, sys.WorkflowAt(1), id)
		if res.Status != workflow.Succeeded || res.Output.TypeURL != "" || len(res.Output.Data) != 0 {
			t.Fatalf("no-result-step workflow = %+v, want SUCCEEDED empty output", res)
		}
		if peak := obs.peakInflight(); peak < 1 || peak > 2 {
			t.Fatalf("peak inflight = %d, want in [1, 2] (MaxConcurrency=2)", peak)
		}
	})
}

func TestE2EBusinessHTTPSubmitAndQuery(t *testing.T) {
	sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
	startWorkerProcess(t, workerConfig{Name: "demo-w", GRPCAddr: sys.WorkerGRPCAddr(1), ObserverURL: obs.URL(), Slots: 2, Types: "enrich:1,format:1"})
	obs.waitReady(t, "demo-w")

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

	type queryResp struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
		Result     *struct {
			TypeURL string `json:"type_url"`
			Payload []byte `json:"payload"`
		} `json:"result"`
	}
	var queried queryResp
	for {
		qReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, sys.HTTPBaseURL(1)+"/v1/workflows/"+accepted.WorkflowID, nil)
		qResp, err := http.DefaultClient.Do(qReq)
		if err != nil {
			t.Fatal(err)
		}
		queried = queryResp{}
		decodeErr := json.NewDecoder(qResp.Body).Decode(&queried)
		statusCode := qResp.StatusCode
		qResp.Body.Close()
		if statusCode != http.StatusOK || decodeErr != nil {
			t.Fatalf("cross-instance query failed: HTTP %d err=%v", statusCode, decodeErr)
		}
		if queried.Status == string(workflow.Succeeded) {
			break
		}
		if queried.Status == string(workflow.Failed) || queried.Status == string(workflow.Cancelled) {
			t.Fatalf("unexpected terminal status: %+v", queried)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out waiting for cross-instance query SUCCEEDED (last=%+v): %v", queried, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	var out demopb.FormatOutput
	if queried.WorkflowID != accepted.WorkflowID || queried.Result == nil ||
		(&anypb.Any{TypeUrl: queried.Result.TypeURL, Value: queried.Result.Payload}).UnmarshalTo(&out) != nil ||
		out.GetText() != "[grpc:hello-e2e-ok]" {
		t.Fatalf("cross-instance query mismatch: %+v text=%q", queried, out.GetText())
	}
}
