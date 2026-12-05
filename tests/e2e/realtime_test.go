package e2e_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
)

func TestE2EParallelSpeedupAndPriorityDispatch(t *testing.T) {
	t.Run("parallel_speedup", func(t *testing.T) {
		sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()

		// Use 4 concurrent workflows (each 200ms) so multi-slot speedup is measured without
		// single-workflow FinishPull/SKIP LOCKED row-lock contention on back-to-back pulls.
		ids := make([]string, 4)
		for i := range ids {
			id, err := sys.WorkflowAt(i%2).Create(ctx, workflow.CreateRequest{
				Type: "e2e.speedup", Version: 1, MaxConcurrency: 1, Timeout: 30 * time.Second,
				Input: planEnvelope(t, workflowPlan{Steps: map[string]stepAction{"run": {DelayMs: 200}}}),
				Tasks: []workflow.TaskDefinition{{Key: "run", Type: "e2e.work", Version: 1, MaxAttempts: 2}},
			})
			if err != nil {
				t.Fatal(err)
			}
			waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "run", workflow.Ready)
			ids[i] = id
		}
		startWorkerProcess(t, workerConfig{Name: "w-fast", GRPCAddr: sys.WorkerGRPCAddr(0), ObserverURL: obs.URL(), Slots: 4, Types: "e2e.work:1"})
		obs.waitReady(t, "w-fast")

		for _, id := range ids {
			if res := waitTerminal(t, ctx, sys.WorkflowAt(1), id); res.Status != workflow.Succeeded {
				t.Fatalf("parallel workflow %s status=%s", id, res.Status)
			}
		}
		var minStart, maxEnd time.Time
		for _, ev := range obs.snapshot() {
			if minStart.IsZero() || ev.StartedAt.Before(minStart) {
				minStart = ev.StartedAt
			}
			if ev.FinishedAt.After(maxEnd) {
				maxEnd = ev.FinishedAt
			}
		}
		if span := maxEnd.Sub(minStart); span >= 650*time.Millisecond || obs.peakInflight() < 4 {
			t.Fatalf("parallel span=%v peak=%d, want <650ms and peak=4 for 4x200ms tasks", span, obs.peakInflight())
		}
	})

	t.Run("priority_dispatch", func(t *testing.T) {
		sys, obs := startLocalCluster(t, 10*time.Millisecond), newObserver(t)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		mk := func(prio int) string {
			id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
				Type: "e2e.prio", Version: 1, Priority: prio, MaxConcurrency: 1, Timeout: 30 * time.Second,
				Input: planEnvelope(t, workflowPlan{}),
				Tasks: []workflow.TaskDefinition{{Key: "only", Type: "e2e.work", Version: 1, MaxAttempts: 1}},
			})
			if err != nil {
				t.Fatal(err)
			}
			waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "only", workflow.Ready)
			return id
		}
		lowID, highID := mk(1), mk(100)
		startWorkerProcess(t, workerConfig{Name: "w-prio", GRPCAddr: sys.WorkerGRPCAddr(1), ObserverURL: obs.URL(), Slots: 1, Types: "e2e.work:1"})
		obs.waitReady(t, "w-prio")
		waitTerminal(t, ctx, sys.WorkflowAt(0), highID)
		waitTerminal(t, ctx, sys.WorkflowAt(0), lowID)
		if evs := obs.snapshot(); len(evs) < 2 || evs[0].WorkflowID != highID {
			t.Fatalf("first dispatched = %+v, want high priority %s before %s", evs, highID, lowID)
		}
	})
}

// TestE2EPerfThroughputAndDispatchLatency measures throughput and scheduler-side handoff
// latency without -race distortion. Run via `make e2e-perf` or `E2E_PERF=1`.
func TestE2EPerfThroughputAndDispatchLatency(t *testing.T) {
	if os.Getenv("E2E_PERF") != "1" {
		t.Skip("set E2E_PERF=1 or run `make e2e-perf`")
	}
	numWorkflows := envInt("E2E_PERF_WORKFLOWS", 80)
	numWorkers := envInt("E2E_PERF_WORKERS", 4)
	minTPS := float64(envInt("E2E_PERF_MIN_TPS", 40))
	maxHandoffP95 := time.Duration(envInt("E2E_PERF_MAX_HANDOFF_P95_MS", 150)) * time.Millisecond

	t.Run("bulk_diamond_throughput", func(t *testing.T) {
		sys := startLocalCluster(t, 10*time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		defer cancel()
		for i := range numWorkers {
			startWorkerProcess(t, workerConfig{Name: fmt.Sprintf("perf-w%d", i), GRPCAddr: sys.WorkerGRPCAddr(i % 2), Slots: 4})
		}

		ids, start := make([]string, numWorkflows), time.Now()
		var wg sync.WaitGroup
		errCh := make(chan error, numWorkflows)
		for i := range numWorkflows {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				id, err := sys.WorkflowAt(idx%2).Create(ctx, workflow.CreateRequest{
					Type: "e2e.perf.diamond", Version: 1, MaxConcurrency: 4, Timeout: 45 * time.Second,
					Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/e2e.Plan", Data: []byte(`{}`)}, ResultTaskKey: "join",
					Tasks: []workflow.TaskDefinition{
						{Key: "root", Type: "e2e.work", Version: 1, MaxAttempts: 2},
						{Key: "left", Type: "e2e.work", Version: 1, DependsOn: []string{"root"}, MaxAttempts: 2},
						{Key: "right", Type: "e2e.work", Version: 1, DependsOn: []string{"root"}, MaxAttempts: 2},
						{Key: "join", Type: "e2e.join", Version: 1, DependsOn: []string{"left", "right"}, MaxAttempts: 2},
					},
				})
				if err != nil {
					errCh <- err
					return
				}
				ids[idx] = id
			}(i)
		}
		wg.Wait()
		close(errCh)
		for err := range errCh {
			t.Fatal(err)
		}
		for _, id := range ids {
			if res := waitTerminal(t, ctx, sys.WorkflowAt(0), id); res.Status != workflow.Succeeded {
				t.Fatalf("perf workflow %s status=%s", id, res.Status)
			}
		}
		elapsed := time.Since(start)
		tps := float64(numWorkflows*4) / elapsed.Seconds()
		t.Logf("PERF throughput: workflows=%d tasks=%d workers=%d elapsed=%v wf/s=%.1f tasks/s=%.1f",
			numWorkflows, numWorkflows*4, numWorkers, elapsed.Round(time.Millisecond), float64(numWorkflows)/elapsed.Seconds(), tps)
		if tps < minTPS {
			t.Fatalf("task throughput %.1f tasks/s < min %.1f", tps, minTPS)
		}
	})

	t.Run("scheduler_handoff_latency", func(t *testing.T) {
		sys := startLocalCluster(t, 5*time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := grpc.NewClient(sys.WorkerGRPCAddr(0), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		client := pb.NewWorkerSchedulerClient(conn)

		const chains, depth = 30, 5
		var handoffs, pullRTTs, reportRTTs []time.Duration
		for c := range chains {
			tasks := make([]workflow.TaskDefinition, depth)
			for i := range depth {
				var deps []string
				if i > 0 {
					deps = []string{fmt.Sprintf("s%d", i-1)}
				}
				tasks[i] = workflow.TaskDefinition{Key: fmt.Sprintf("s%d", i), Type: "e2e.lat", Version: 1, DependsOn: deps, MaxAttempts: 1}
			}
			id, err := sys.WorkflowAt(c%2).Create(ctx, workflow.CreateRequest{
				Type: "e2e.perf.chain", Version: 1, MaxConcurrency: 1, Timeout: 20 * time.Second,
				Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/e2e.Plan", Data: []byte(`{}`)}, Tasks: tasks,
			})
			if err != nil {
				t.Fatal(err)
			}
			var prevDone time.Time
			for stepIdx := range depth {
				var job *pb.AssignedTask
				for job == nil {
					t0 := time.Now()
					resp, err := client.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "lat-probe", TaskType: "e2e.lat", TaskVersion: 1})
					if err != nil {
						t.Fatal(err)
					}
					if job = resp.GetTask(); job != nil {
						pullRTTs = append(pullRTTs, time.Since(t0))
						if stepIdx > 0 {
							handoffs = append(handoffs, time.Since(prevDone))
						}
						break
					}
					time.Sleep(time.Millisecond)
				}
				t1 := time.Now()
				if _, err := client.ReportResult(ctx, &pb.CompleteRequest{
					InstanceId: "lat-probe", WorkflowId: job.WorkflowId, StepName: job.StepName, ExecutionId: job.ExecutionId,
					Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, Output: &anypb.Any{TypeUrl: "type.googleapis.com/e2e.StepOut", Value: []byte("ok")},
				}); err != nil {
					t.Fatal(err)
				}
				reportRTTs = append(reportRTTs, time.Since(t1))
				prevDone = time.Now()
			}
			if res := waitTerminal(t, ctx, sys.WorkflowAt(1), id); res.Status != workflow.Succeeded {
				t.Fatalf("latency chain %s status=%s", id, res.Status)
			}
		}
		h50, h95, h99 := percentiles(handoffs)
		p50, p95, p99 := percentiles(pullRTTs)
		r50, r95, r99 := percentiles(reportRTTs)
		t.Logf("PERF handoff (n=%d): p50=%v p95=%v p99=%v | Pull RTT: p50=%v p95=%v p99=%v | Report RTT: p50=%v p95=%v p99=%v",
			len(handoffs), h50, h95, h99, p50, p95, p99, r50, r95, r99)
		if h95 > maxHandoffP95 {
			t.Fatalf("step handoff p95=%v > max %v", h95, maxHandoffP95)
		}
	})
}

func envInt(name string, def int) int {
	if n, err := strconv.Atoi(os.Getenv(name)); err == nil && n > 0 {
		return n
	}
	return def
}

func percentiles(samples []time.Duration) (p50, p95, p99 time.Duration) {
	s := slices.Clone(samples)
	slices.Sort(s)
	at := func(p int) time.Duration {
		if len(s) == 0 {
			return 0
		}
		return s[max((len(s)*p+99)/100, 1)-1].Round(time.Microsecond)
	}
	return at(50), at(95), at(99)
}
