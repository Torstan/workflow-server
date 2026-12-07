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

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
	"workflow-server/workflow/worker"
)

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
		noop := func(context.Context, *pb.AssignedTask) (*anypb.Any, error) {
			return &anypb.Any{TypeUrl: "type.googleapis.com/e2e.StepOut", Value: []byte("ok")}, nil
		}
		createBatch := func(n int) []string {
			t.Helper()
			ids := make([]string, n)
			var wg sync.WaitGroup
			errCh := make(chan error, n)
			for i := range n {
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
			return ids
		}
		waitAllSucceeded := func(ids []string) {
			t.Helper()
			for _, id := range ids {
				for {
					res, err := sys.WorkflowAt(0).GetResult(ctx, id)
					if err != nil {
						t.Fatalf("GetResult(%s): %v", id, err)
					}
					if res.Status == workflow.Succeeded {
						break
					}
					if res.Status == workflow.Failed || res.Status == workflow.Cancelled {
						t.Fatalf("perf workflow %s status=%s", id, res.Status)
					}
					select {
					case <-ctx.Done():
						t.Fatalf("timed out waiting for perf workflow %s: %v", id, ctx.Err())
					case <-time.After(time.Millisecond):
					}
				}
			}
		}

		// Warm up the DB connection pool and prepared statement caches before timing.
		warmupStops := make([]func(), numWorkers)
		for i := range numWorkers {
			warmupStops[i] = startWorker(t, sys.WorkerGRPCAddr(i%2), 4,
				worker.Handler{TaskType: "e2e.work", TaskVersion: 1, Execute: noop},
				worker.Handler{TaskType: "e2e.join", TaskVersion: 1, Execute: noop},
			)
		}
		waitAllSucceeded(createBatch(max(32, numWorkers*8)))
		for _, stop := range warmupStops {
			stop()
		}

		// Pre-create all benchmark workflows before starting workers and the throughput timer.
		ids := createBatch(numWorkflows)

		start := time.Now()
		for i := range numWorkers {
			startWorker(t, sys.WorkerGRPCAddr(i%2), 4,
				worker.Handler{TaskType: "e2e.work", TaskVersion: 1, Execute: noop},
				worker.Handler{TaskType: "e2e.join", TaskVersion: 1, Execute: noop},
			)
		}
		waitAllSucceeded(ids)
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
