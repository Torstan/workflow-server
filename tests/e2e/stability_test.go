package e2e_test

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"workflowmvp/workflow"
)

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
	for _, mode := range []string{"sigkill", "freeze_resume"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			sys, obs := startLocalCluster(t, 20*time.Millisecond), newObserver(t)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			wA := startWorkerProcess(t, workerConfig{Name: "wA", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 1, Types: "e2e.work:1"})
			obs.waitReady(t, "wA")
			act := stepAction{Gate: "hold-" + mode}
			id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
				Type: "e2e." + mode, Version: 1, MaxConcurrency: 1, Timeout: 45 * time.Second,
				Input: planEnvelope(t, workflowPlan{Steps: map[string]stepAction{"job": act}}), ResultTaskKey: "job",
				Tasks: []workflow.TaskDefinition{{Key: "job", Type: "e2e.work", Version: 1, MaxAttempts: 2}},
			})
			if err != nil {
				t.Fatal(err)
			}

			waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "job", workflow.Running)
			switch mode {
			case "sigkill":
				wA.Kill()
			case "freeze_resume":
				wA.Signal(t, syscall.SIGSTOP)
			}
			obs.openGate(act.Gate)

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

	obs.waitEvent(t, 5*time.Second, func(e stepEvent) bool { return e.Step == "s1" })
	obs.waitEvent(t, 5*time.Second, func(e stepEvent) bool { return e.WorkflowID == cancelID && e.Step == "hold" })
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
