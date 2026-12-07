package contract_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
)

var pbtTaskTypes = []struct {
	typ string
	ver int32
}{{"pbt_a", 1}, {"pbt_a", 2}, {"pbt_b", 1}, {"pbt_b", 2}}

func pbtSeeds(t *testing.T, defaultCount int) []uint64 {
	t.Helper()
	if raw := os.Getenv("WORKFLOW_PBT_SEED"); raw != "" {
		seed, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			t.Fatalf("invalid WORKFLOW_PBT_SEED=%q: %v", raw, err)
		}
		return []uint64{seed}
	}
	count := defaultCount
	if raw := os.Getenv("WORKFLOW_PBT_ROUNDS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			t.Fatalf("invalid WORKFLOW_PBT_ROUNDS=%q: %v", raw, err)
		}
		count = n
	}
	seeds := make([]uint64, count)
	for i := range count {
		seeds[i] = 0x51a7ef0100000001 + uint64(i)*0x9e3779b97f4a7c15
	}
	return seeds
}

func genRandomDAG(rng *rand.Rand, idx int, shortDeadline bool) workflow.CreateRequest {
	n := 1 + rng.IntN(6)
	steps := make([]workflow.TaskDefinition, n)
	for i := range n {
		var deps []string
		for j := range i {
			if rng.IntN(100) < 35 {
				deps = append(deps, fmt.Sprintf("s%d", j))
			}
		}
		p := pbtTaskTypes[rng.IntN(len(pbtTaskTypes))]
		policy := workflow.JoinPolicyAllSucceeded
		if len(deps) > 0 && rng.IntN(100) < 45 {
			policy = workflow.JoinPolicyAllSettled
		}
		steps[i] = workflow.TaskDefinition{
			Key: fmt.Sprintf("s%d", i), Type: p.typ, Version: int(p.ver), DependsOn: deps,
			JoinPolicy: policy, Priority: rng.IntN(7) - 3, MaxAttempts: 1 + rng.IntN(3),
		}
	}
	resKey, timeout := "", 30*time.Second
	if rng.IntN(3) != 0 {
		resKey = steps[rng.IntN(n)].Key
	}
	if shortDeadline {
		timeout = time.Duration(120+rng.IntN(80)) * time.Millisecond
	}
	return workflow.CreateRequest{
		Type: "pbt.random", Version: 1, Priority: rng.IntN(5) - 2, MaxConcurrency: 1 + rng.IntN(3),
		Timeout: timeout, ResultTaskKey: resKey, Tasks: steps,
		Input:    workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.In", Data: []byte(fmt.Sprintf("in-%d-%d", idx, rng.Uint32()))},
		Fallback: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.Fb", Data: []byte(fmt.Sprintf("fb-%d-%d", idx, rng.Uint32()))},
	}
}

func isWorkflowTerminal(st workflow.Status) bool {
	return st == workflow.Succeeded || st == workflow.Failed || st == workflow.Cancelled
}

// TestStatefulPBT hammers two live PostgreSQL Schedulers and real gRPC endpoints with
// random multi-workflow DAGs under -race, verifying execution uniqueness, DAG/JoinPolicy
// passthrough, cross-instance receipt replay/conflict, worker/lease aging, cancellation,
// terminal monotonicity, convergence, and 10 atomic REPEATABLE READ storage invariants.
func TestStatefulPBT(t *testing.T) {
	for _, seed := range pbtSeeds(t, 4) {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			rng := rand.New(rand.NewPCG(seed, seed^0xa5a5a5a5a5a5a5a5))
			d, endpoints := newWorkers(t)
			specs := [2]workflow.CreateRequest{genRandomDAG(rng, 0, false), genRandomDAG(rng, 1, rng.IntN(2) == 0)}
			var wfIDs [2]string
			for i := range specs {
				id, err := d.Services[i].Create(ctx, specs[i])
				if err != nil {
					t.Fatalf("pbt createDAG %d: %v", i, err)
				}
				wfIDs[i] = id
			}

			var mu sync.Mutex
			seenExecs, terminalSeen := map[string]struct{}{}, map[string]workflow.Result{}
			var stormErr error
			fail := func(err error) bool {
				if err == nil {
					return false
				}
				mu.Lock()
				if stormErr == nil {
					stormErr = err
				}
				mu.Unlock()
				return true
			}

			stormCtx, stopStorm := context.WithCancel(ctx)
			stormTimer := time.AfterFunc(300*time.Millisecond, stopStorm)
			defer func() { stormTimer.Stop(); stopStorm() }()

			var wg sync.WaitGroup
			for workerIdx := range 6 {
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					lrng, owner := rand.New(rand.NewPCG(seed+uint64(idx+1)*1009, uint64(idx+1))), fmt.Sprintf("storm-w%d", idx%3)
					for stormCtx.Err() == nil {
						sIdx, p := lrng.IntN(2), pbtTaskTypes[lrng.IntN(len(pbtTaskTypes))]
						work, err := endpoints[sIdx].Pull(ctx, owner, p.typ, p.ver)
						if fail(err) {
							return
						}
						if work == nil {
							if _, err := endpoints[sIdx].Heartbeat(ctx, owner); fail(err) {
								return
							}
							time.Sleep(5 * time.Millisecond)
							continue
						}
						wfIdx := 0
						if work.WorkflowId == wfIDs[1] {
							wfIdx = 1
						}
						if fail(verifyAssignment(specs[wfIdx], work)) {
							return
						}
						mu.Lock()
						_, dup := seenExecs[work.ExecutionId]
						seenExecs[work.ExecutionId] = struct{}{}
						mu.Unlock()
						if dup && fail(fmt.Errorf("duplicate execution_id %s", work.ExecutionId)) {
							return
						}
						if lrng.IntN(2) == 0 {
							if _, err := endpoints[1-sIdx].Heartbeat(ctx, owner, work.ExecutionId); fail(err) {
								return
							}
						}
						st, out, msg := workflow.Succeeded, &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.Out", Data: []byte("ok")}, ""
						if lrng.IntN(100) < 35 {
							st, out, msg = workflow.Failed, nil, fmt.Sprintf("err-%d", lrng.Uint32())
						}
						if err := endpoints[lrng.IntN(2)].Report(ctx, owner, work, st, out, msg); err == nil {
							if rErr := endpoints[1-sIdx].Report(ctx, owner, work, st, out, msg); rErr != nil && !errors.Is(rErr, errExecutionLost) && fail(fmt.Errorf("replay %s: %w", work.ExecutionId, rErr)) {
								return
							}
							if cErr := endpoints[sIdx].Report(ctx, owner, work, workflow.Failed, nil, msg+"-conflict"); !errors.Is(cErr, errResultConflict) && !errors.Is(cErr, errExecutionLost) && fail(fmt.Errorf("conflict %s: %v", work.ExecutionId, cErr)) {
								return
							}
						} else if !errors.Is(err, errExecutionLost) && fail(err) {
							return
						}
					}
				}(workerIdx)
			}

			wg.Add(1)
			go func() {
				defer wg.Done()
				lrng, cancelled := rand.New(rand.NewPCG(seed+99991, 42)), false
				for stormCtx.Err() == nil {
					for _, id := range wfIDs {
						res, err := d.Services[0].GetResult(ctx, id)
						if fail(err) {
							return
						}
						mu.Lock()
						prev, ok := terminalSeen[id]
						if !ok && isWorkflowTerminal(res.Status) {
							res.Output.Data = bytes.Clone(res.Output.Data)
							terminalSeen[id] = res
						}
						mu.Unlock()
						if ok && (prev.Status != res.Status || prev.Output.TypeURL != res.Output.TypeURL || !bytes.Equal(prev.Output.Data, res.Output.Data)) {
							fail(fmt.Errorf("workflow %s terminal mutated %+v -> %+v", id, prev, res))
							return
						}
					}
					if fail(d.checkStorageInvariants(ctx)) || fail(d.ageWorkerPrefix(ctx, fmt.Sprintf("storm-w%d", lrng.IntN(3)), 21*time.Second)) {
						return
					}
					if !cancelled && specs[1].Timeout > time.Second && lrng.IntN(3) == 0 {
						cancelled = true
						if _, err := d.Services[lrng.IntN(2)].Cancel(ctx, wfIDs[1]); fail(err) {
							return
						}
					}
					time.Sleep(20 * time.Millisecond)
				}
			}()

			wg.Wait()
			if stormErr != nil {
				t.Fatalf("seed=%d: %v\nrepro: WORKFLOW_PBT_SEED=%d make pbt", seed, stormErr, seed)
			}

			if err := d.ageWorkerPrefix(ctx, "storm-w%", 21*time.Second); err != nil {
				t.Fatalf("post-storm ageWorkerPrefix: %v", err)
			}
			var final [2]workflow.Result
			for deadline, idle := time.Now().Add(8*time.Second), 0; time.Now().Before(deadline); {
				var err error
				if final[0], err = d.Services[1].GetResult(ctx, wfIDs[0]); err != nil {
					t.Fatalf("drain GetResult(wf0): %v", err)
				}
				if final[1], err = d.Services[1].GetResult(ctx, wfIDs[1]); err != nil {
					t.Fatalf("drain GetResult(wf1): %v", err)
				}
				if isWorkflowTerminal(final[0].Status) && isWorkflowTerminal(final[1].Status) {
					break
				}
				progressed := false
				for _, p := range pbtTaskTypes {
					work, err := endpoints[0].Pull(ctx, "storm-drain", p.typ, p.ver)
					if err != nil {
						t.Fatalf("drain Pull: %v", err)
					}
					if work != nil {
						progressed = true
						out := &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.Out", Data: []byte("drain")}
						if err := endpoints[1].Report(ctx, "storm-drain", work, workflow.Succeeded, out, ""); err != nil && !errors.Is(err, errExecutionLost) {
							t.Fatalf("drain Report: %v", err)
						}
					}
				}
				if progressed {
					idle = 0
				} else {
					if idle++; idle >= 3 {
						if err := d.ageWorkerPrefix(ctx, "storm-w%", 21*time.Second); err != nil {
							t.Fatalf("drain ageWorkerPrefix: %v", err)
						}
						idle = 0
					}
					time.Sleep(15 * time.Millisecond)
				}
			}

			for i, res := range final {
				if !isWorkflowTerminal(res.Status) {
					t.Fatalf("seed=%d: workflow %s did not converge: %+v\nrepro: WORKFLOW_PBT_SEED=%d make pbt", seed, wfIDs[i], res, seed)
				}
				if res.Status == workflow.Failed && res.ErrorMessage == "workflow deadline exceeded" && (res.Output.TypeURL != specs[i].Fallback.TypeURL || !bytes.Equal(res.Output.Data, specs[i].Fallback.Data)) {
					t.Fatalf("seed=%d: expired workflow %s fallback mismatch: %+v vs %+v", seed, wfIDs[i], res.Output, specs[i].Fallback)
				}
				if res.Status == workflow.Failed && res.ErrorMessage == "task failed" && (res.Output.TypeURL != "" || len(res.Output.Data) != 0) {
					t.Fatalf("seed=%d: task-failed workflow %s returned output %+v", seed, wfIDs[i], res.Output)
				}
			}
			if err := d.checkStorageInvariants(ctx); err != nil {
				t.Fatalf("seed=%d: final %v\nrepro: WORKFLOW_PBT_SEED=%d make pbt", seed, err, seed)
			}
		})
	}
}

func verifyAssignment(wf workflow.CreateRequest, work *pb.AssignedTask) error {
	if work.GetWorkflowInput().GetTypeUrl() != wf.Input.TypeURL || !bytes.Equal(work.GetWorkflowInput().GetValue(), wf.Input.Data) {
		return fmt.Errorf("workflow %s step %s input mismatch", work.WorkflowId, work.StepName)
	}
	for _, step := range wf.Tasks {
		if step.Key != work.StepName {
			continue
		}
		deps := work.GetDependencies()
		if len(deps) != len(step.DependsOn) {
			return fmt.Errorf("workflow %s step %s deps=%d want %d", work.WorkflowId, work.StepName, len(deps), len(step.DependsOn))
		}
		allSettled := step.JoinPolicy == workflow.JoinPolicyAllSettled
		for _, depKey := range step.DependsOn {
			dep := deps[depKey]
			st := dep.GetStatus()
			if dep == nil || (!allSettled && st != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED) ||
				(allSettled && st != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED && st != pb.CompletionStatus_COMPLETION_STATUS_FAILED) ||
				(st == pb.CompletionStatus_COMPLETION_STATUS_FAILED && dep.GetOutput() != nil) {
				return fmt.Errorf("step %s dep %s invalid outcome %+v (allSettled=%t)", work.StepName, depKey, dep, allSettled)
			}
		}
		return nil
	}
	return fmt.Errorf("workflow %s returned unknown step %q", work.WorkflowId, work.StepName)
}
