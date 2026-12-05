package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
)

func TestE2EBoundaryInputsNeverPanicAndStayHealthy(t *testing.T) {
	sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
	startWorkerProcess(t, workerConfig{Name: "w-health", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 2})
	obs.waitReady(t, "w-health")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	wf := sys.WorkflowAt(0)

	// 1. Workflow Go API invalid inputs & 50-node converging boundary.
	for _, req := range []workflow.CreateRequest{
		{Type: "empty", MaxConcurrency: 1, Timeout: time.Minute},
		{Type: "zero-timeout", MaxConcurrency: 1, Tasks: []workflow.TaskDefinition{{Key: "a", Type: "t", Version: 1}}},
		{Type: "int32-overflow", MaxConcurrency: math.MaxInt32 + 1, Timeout: time.Minute, Tasks: []workflow.TaskDefinition{{Key: "a", Type: "t", Version: 1}}},
		{Type: "bad-policy", MaxConcurrency: 1, Timeout: time.Minute, Tasks: []workflow.TaskDefinition{{Key: "a", Type: "t", Version: 1, JoinPolicy: "INVALID"}}},
		{Type: "cycle", MaxConcurrency: 1, Timeout: time.Minute, Tasks: []workflow.TaskDefinition{
			{Key: "a", Type: "t", Version: 1, DependsOn: []string{"b"}}, {Key: "b", Type: "t", Version: 1, DependsOn: []string{"a"}},
		}},
		{Type: "unknown-dep", MaxConcurrency: 1, Timeout: time.Minute, Tasks: []workflow.TaskDefinition{{Key: "a", Type: "t", Version: 1, DependsOn: []string{"ghost"}}}},
	} {
		if _, err := wf.Create(ctx, req); err == nil {
			t.Fatalf("expected Create(%s) error", req.Type)
		}
	}
	if _, err := wf.GetResult(ctx, "missing"); !errors.Is(err, workflow.ErrWorkflowNotFound) {
		t.Fatalf("GetResult unknown = %v", err)
	}
	big := make([]workflow.TaskDefinition, 50)
	for i := range big {
		var deps []string
		if i >= 2 {
			deps = []string{fmt.Sprintf("n%d", i-2), fmt.Sprintf("n%d", i-1)}
		}
		big[i] = workflow.TaskDefinition{Key: fmt.Sprintf("n%d", i), Type: "e2e.unused", Version: 1, DependsOn: deps}
	}
	bigID, err := wf.Create(ctx, workflow.CreateRequest{Type: "e2e.big", Version: 1, MaxConcurrency: 4, Timeout: time.Minute, Tasks: big})
	if err != nil {
		t.Fatalf("create 50-node DAG: %v", err)
	}
	_, _ = wf.Cancel(ctx, bigID)

	// 2. Business HTTP boundary inputs (400 / 404 / 405 / 413).
	for _, tc := range []struct {
		method, path, body string
		want               int
	}{
		{http.MethodGet, "/v1/submit", "", http.StatusMethodNotAllowed},
		{http.MethodPost, "/v1/submit", `{bad-json`, http.StatusBadRequest},
		{http.MethodPost, "/v1/submit", `{"type":"demo.async","callback_url":"ftp://bad"}`, http.StatusBadRequest},
		{http.MethodPost, "/v1/submit", `{"type":"unknown","type_url":"x"}`, http.StatusBadRequest},
		{http.MethodPost, "/v1/submit", `{"type":"demo.async","payload":"` + strings.Repeat("A", (4<<20)+16) + `"}`, http.StatusRequestEntityTooLarge},
		{http.MethodGet, "/v1/workflows/does-not-exist", "", http.StatusNotFound},
	} {
		req, _ := http.NewRequestWithContext(ctx, tc.method, sys.HTTPBaseURL(0)+tc.path, strings.NewReader(tc.body))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("HTTP %s %s = %d, want %d", tc.method, tc.path, resp.StatusCode, tc.want)
		}
	}

	// 3. Worker gRPC boundary inputs (InvalidArgument / FailedPrecondition).
	conn, err := grpc.NewClient(sys.WorkerGRPCAddr(1), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rpc := pb.NewWorkerSchedulerClient(conn)
	if _, err := rpc.PullTask(ctx, &pb.PullTaskRequest{TaskType: "t"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bad PullTask = %v", err)
	}
	if _, err := rpc.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "x", ActiveExecutionIds: []string{"e1", "e1"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("dup Heartbeat = %v", err)
	}
	if _, err := rpc.ReportResult(ctx, &pb.CompleteRequest{InstanceId: "x", WorkflowId: "w", StepName: "s", ExecutionId: "e",
		Status: pb.CompletionStatus_COMPLETION_STATUS_FAILED, Output: &anypb.Any{TypeUrl: "bad"}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("failed-with-output = %v", err)
	}
	if _, err := rpc.ReportResult(ctx, &pb.CompleteRequest{InstanceId: "x", WorkflowId: "missing", StepName: "s", ExecutionId: "fake",
		Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("forged ReportResult = %v", err)
	}

	// 4. Post-adversarial liveness probe.
	probeID, err := wf.Create(ctx, workflow.CreateRequest{
		Type: "e2e.probe", Version: 1, MaxConcurrency: 1, Timeout: 20 * time.Second,
		Input: planEnvelope(t, workflowPlan{Payload: "alive"}), ResultTaskKey: "s2",
		Tasks: []workflow.TaskDefinition{
			{Key: "s1", Type: "e2e.work", Version: 1, MaxAttempts: 1},
			{Key: "s2", Type: "e2e.work", Version: 1, DependsOn: []string{"s1"}, MaxAttempts: 1},
		},
	})
	if err != nil || waitTerminal(t, ctx, sys.WorkflowAt(1), probeID).Status != workflow.Succeeded {
		t.Fatalf("liveness probe failed: id=%s err=%v", probeID, err)
	}
}

func TestE2EWorkerErrorRetryAndSiblingCancellation(t *testing.T) {
	t.Run("transient_error_retries_to_success", func(t *testing.T) {
		sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
		startWorkerProcess(t, workerConfig{Name: "w-retry", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 2})
		obs.waitReady(t, "w-retry")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
			Type: "e2e.retry", Version: 1, MaxConcurrency: 1, Timeout: 20 * time.Second,
			Input: planEnvelope(t, workflowPlan{Steps: map[string]stepAction{"flaky": {FailTimes: 2, FailMsg: "transient"}}}),
			Tasks: []workflow.TaskDefinition{{Key: "flaky", Type: "e2e.work", Version: 1, MaxAttempts: 3}},
		})
		if err != nil || waitTerminal(t, ctx, sys.WorkflowAt(1), id).Status != workflow.Succeeded {
			t.Fatalf("retry workflow failed: err=%v", err)
		}
		execs := map[string]struct{}{}
		for _, ev := range obs.snapshot() {
			if ev.WorkflowID == id && ev.Step == "flaky" {
				execs[ev.ExecutionID] = struct{}{}
			}
		}
		if len(execs) != 3 {
			t.Fatalf("attempts = %d, want 3 distinct executions", len(execs))
		}
	})

	t.Run("terminal_error_cancels_running_sibling_handler", func(t *testing.T) {
		sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
		startWorkerProcess(t, workerConfig{Name: "w-sib", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 4})
		obs.waitReady(t, "w-sib")
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
			Type: "e2e.fail-cancel", Version: 1, MaxConcurrency: 2, Timeout: 30 * time.Second,
			Input: planEnvelope(t, workflowPlan{Steps: map[string]stepAction{
				"sibling": {Gate: "hold-sibling"}, "boom": {Gate: "release-boom", FailAlways: true, FailMsg: "fatal-boom"},
			}}),
			Tasks: []workflow.TaskDefinition{
				{Key: "sibling", Type: "e2e.work", Version: 1, MaxAttempts: 1},
				{Key: "boom", Type: "e2e.work", Version: 1, MaxAttempts: 1},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "sibling", workflow.Running)
		obs.openGate("release-boom")
		if res := waitTerminal(t, ctx, sys.WorkflowAt(1), id); res.Status != workflow.Failed {
			t.Fatalf("status = %s, want FAILED", res.Status)
		}
		ev := obs.waitEvent(t, 4*time.Second, func(e stepEvent) bool {
			return e.WorkflowID == id && e.Step == "sibling" && !e.FinishedAt.IsZero()
		})
		if !ev.Cancelled {
			t.Fatalf("running sibling handler was not cancelled via ctx.Done(): %+v", ev)
		}
		waitStepStatus(t, ctx, sys.WorkflowAt(1), id, "sibling", workflow.Cancelled)
	})
}

func TestE2EWorkerNodeFailureTakeover(t *testing.T) {
	for _, mode := range []string{"sigkill", "handler_panic", "freeze_resume"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			sys, obs := startLocalCluster(t, 20*time.Millisecond), newObserver(t)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			wA := startWorkerProcess(t, workerConfig{Name: "wA", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 1, Types: "e2e.work:1"})
			obs.waitReady(t, "wA")
			act := stepAction{Gate: "hold-" + mode}
			if mode == "handler_panic" {
				act = stepAction{PanicOnFirst: true}
			}
			id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
				Type: "e2e." + mode, Version: 1, MaxConcurrency: 1, Timeout: 45 * time.Second,
				Input: planEnvelope(t, workflowPlan{Steps: map[string]stepAction{"job": act}}), ResultTaskKey: "job",
				Tasks: []workflow.TaskDefinition{{Key: "job", Type: "e2e.work", Version: 1, MaxAttempts: 2}},
			})
			if err != nil {
				t.Fatal(err)
			}

			switch mode {
			case "sigkill":
				waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "job", workflow.Running)
				wA.Kill()
				obs.openGate(act.Gate)
			case "handler_panic":
				if err := wA.WaitExit(t, 10*time.Second); err == nil {
					t.Fatal("expected panicking worker process to exit non-zero")
				}
			case "freeze_resume":
				waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "job", workflow.Running)
				wA.Signal(t, syscall.SIGSTOP)
				obs.openGate(act.Gate)
			}

			startWorkerProcess(t, workerConfig{Name: "wB", GRPCAddr: sys.WorkerGRPCAddr(1), ObserverURL: obs.URL(), Slots: 1, Types: "e2e.work:1"})
			obs.waitReady(t, "wB")
			res := waitTerminal(t, ctx, sys.WorkflowAt(1), id)
			var out stepOutput
			if res.Status != workflow.Succeeded || json.Unmarshal(res.Output.Data, &out) != nil || out.Worker != "wB" {
				t.Fatalf("%s takeover result=%+v out=%+v, want SUCCEEDED by wB", mode, res, out)
			}

			if mode == "freeze_resume" {
				wA.Signal(t, syscall.SIGCONT)
				obs.waitEvent(t, 5*time.Second, func(e stepEvent) bool {
					return e.WorkflowID == id && e.Worker == "wA" && !e.FinishedAt.IsZero()
				})
				time.Sleep(300 * time.Millisecond)
				if after, err := sys.WorkflowAt(0).GetResult(ctx, id); err != nil || after.Status != workflow.Succeeded || string(after.Output.Data) != string(res.Output.Data) {
					t.Fatalf("resumed worker mutated terminal result: before=%s after=%+v err=%v", res.Output.Data, after, err)
				}
			}
		})
	}
}

func TestE2ESchedulerFailoverUnderMixedWorkload(t *testing.T) {
	t.Parallel()
	sys, obs := startLocalCluster(t, 15*time.Millisecond), newObserver(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	w0 := startWorkerProcess(t, workerConfig{Name: "w0", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 4})
	startWorkerProcess(t, workerConfig{Name: "w1", GRPCAddr: sys.WorkerGRPCAddr(1), ObserverURL: obs.URL(), Slots: 4})
	obs.waitReady(t, "w0", "w1")

	type expectation struct {
		id, wantFB string
		wantStatus workflow.Status
	}
	var cases []expectation
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			plan := workflowPlan{Payload: fmt.Sprintf("mix-%d", idx), Steps: map[string]stepAction{"s1": {DelayMs: 40}}}
			tasks := []workflow.TaskDefinition{
				{Key: "s1", Type: "e2e.work", Version: 1, MaxAttempts: 3},
				{Key: "s2", Type: "e2e.work", Version: 1, DependsOn: []string{"s1"}, MaxAttempts: 3},
			}
			if idx%2 == 0 {
				plan.Steps["s2"] = stepAction{FailTimes: 1, FailMsg: "retryable"}
			} else {
				plan.Steps["bad"] = stepAction{FailAlways: true, FailMsg: "degraded"}
				tasks = append(tasks,
					workflow.TaskDefinition{Key: "bad", Type: "e2e.work", Version: 1, DependsOn: []string{"s1"}, MaxAttempts: 1},
					workflow.TaskDefinition{Key: "join", Type: "e2e.join", Version: 1, DependsOn: []string{"s2", "bad"}, JoinPolicy: workflow.JoinPolicyAllSettled, MaxAttempts: 3},
				)
			}
			id, err := sys.WorkflowAt(idx%2).Create(ctx, workflow.CreateRequest{
				Type: "e2e.mix", Version: 1, MaxConcurrency: 3, Timeout: 35 * time.Second,
				Input: planEnvelope(t, plan), Tasks: tasks,
			})
			if err != nil {
				t.Errorf("create mix %d: %v", idx, err)
				return
			}
			mu.Lock()
			cases = append(cases, expectation{id: id, wantStatus: workflow.Succeeded})
			mu.Unlock()
		}(i)
	}
	wg.Wait()

	timeoutID, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
		Type: "e2e.mix.timeout", Version: 1, MaxConcurrency: 1, Timeout: 120 * time.Millisecond,
		Input:    planEnvelope(t, workflowPlan{Steps: map[string]stepAction{"slow": {DelayMs: 5000}}}),
		Fallback: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/e2e.Fallback", Data: []byte("fb-timeout")},
		Tasks:    []workflow.TaskDefinition{{Key: "slow", Type: "e2e.work", Version: 1, MaxAttempts: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cancelID, err := sys.WorkflowAt(1).Create(ctx, workflow.CreateRequest{
		Type: "e2e.mix.cancel", Version: 1, MaxConcurrency: 1, Timeout: 30 * time.Second,
		Input: planEnvelope(t, workflowPlan{Steps: map[string]stepAction{"hold": {Gate: "never"}}}),
		Tasks: []workflow.TaskDefinition{{Key: "hold", Type: "e2e.work", Version: 1, MaxAttempts: 2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cases = append(cases,
		expectation{id: timeoutID, wantStatus: workflow.Failed, wantFB: "fb-timeout"},
		expectation{id: cancelID, wantStatus: workflow.Cancelled},
	)

	time.Sleep(150 * time.Millisecond)
	_, _ = sys.WorkflowAt(1).Cancel(ctx, cancelID)
	sys.StopInstance(0)
	w0.stop()

	for _, c := range cases {
		res := waitTerminal(t, ctx, sys.WorkflowAt(1), c.id)
		if res.Status != c.wantStatus || (c.wantFB != "" && string(res.Output.Data) != c.wantFB) {
			t.Fatalf("workflow %s got (%s, %q), want (%s, %q)", c.id, res.Status, res.Output.Data, c.wantStatus, c.wantFB)
		}
	}
}
