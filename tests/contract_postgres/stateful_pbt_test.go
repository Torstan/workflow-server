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

	api "workflowmvp/tests/contract"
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

func genRandomDAG(rng *rand.Rand, idx int, shortDeadline bool) pbtDAGSpec {
	n := 1 + rng.IntN(6)
	steps := make([]pbtStepSpec, n)
	for i := range n {
		var deps []string
		for j := range i {
			if rng.IntN(100) < 35 {
				deps = append(deps, fmt.Sprintf("s%d", j))
			}
		}
		p := pbtTaskTypes[rng.IntN(len(pbtTaskTypes))]
		steps[i] = pbtStepSpec{
			Key: fmt.Sprintf("s%d", i), Type: p.typ, Version: int(p.ver), DependsOn: deps,
			AllSettled: len(deps) > 0 && rng.IntN(100) < 45, Priority: rng.IntN(7) - 3, MaxAtt: 1 + rng.IntN(3),
		}
	}
	resKey, timeout := "", 30*time.Second
	if rng.IntN(3) != 0 {
		resKey = steps[rng.IntN(n)].Key
	}
	if shortDeadline {
		timeout = time.Duration(120+rng.IntN(80)) * time.Millisecond
	}
	return pbtDAGSpec{
		Priority: rng.IntN(5) - 2, MaxConcurrency: 1 + rng.IntN(3), Timeout: timeout, ResultTaskKey: resKey, Steps: steps,
		Input:    api.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.In", Data: []byte(fmt.Sprintf("in-%d-%d", idx, rng.Uint32()))},
		Fallback: api.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.Fb", Data: []byte(fmt.Sprintf("fb-%d-%d", idx, rng.Uint32()))},
	}
}

func isWorkflowTerminal(st api.WorkflowStatus) bool {
	return st == api.WorkflowSucceeded || st == api.WorkflowFailed || st == api.WorkflowCancelled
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
			rng, f := rand.New(rand.NewPCG(seed, seed^0xa5a5a5a5a5a5a5a5)), newPBTFixture(t)
			specs := [2]pbtDAGSpec{genRandomDAG(rng, 0, false), genRandomDAG(rng, 1, rng.IntN(2) == 0)}
			wfIDs := [2]string{f.createDAG(t, ctx, 0, specs[0]), f.createDAG(t, ctx, 1, specs[1])}

			var mu sync.Mutex
			seenExecs, terminalSeen := map[string]struct{}{}, map[string]api.WorkflowResult{}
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

			// stormCtx gates loop exit only; RPCs use outer ctx so server transactions settle cleanly.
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
						work, err := f.endpoints[sIdx].Pull(ctx, owner, p.typ, p.ver)
						if fail(err) {
							return
						}
						if work == nil {
							if _, err := f.endpoints[sIdx].Heartbeat(ctx, owner); fail(err) {
								return
							}
							time.Sleep(5 * time.Millisecond)
							continue
						}
						wfIdx := 0
						if work.WorkflowID == wfIDs[1] {
							wfIdx = 1
						}
						if fail(verifyAssignment(specs[wfIdx], work)) {
							return
						}
						mu.Lock()
						_, dup := seenExecs[work.ExecutionID]
						seenExecs[work.ExecutionID] = struct{}{}
						mu.Unlock()
						if dup && fail(fmt.Errorf("duplicate execution_id %s", work.ExecutionID)) {
							return
						}
						if lrng.IntN(2) == 0 {
							if _, err := f.endpoints[1-sIdx].Heartbeat(ctx, owner, work.ExecutionID); fail(err) {
								return
							}
						}
						st, out, msg := api.StepSucceeded, &api.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.Out", Data: []byte("ok")}, ""
						if lrng.IntN(100) < 35 {
							st, out, msg = api.StepFailed, nil, fmt.Sprintf("err-%d", lrng.Uint32())
						}
						if err := f.endpoints[lrng.IntN(2)].Report(ctx, owner, *work, st, out, msg); err == nil {
							if rErr := f.endpoints[1-sIdx].Report(ctx, owner, *work, st, out, msg); rErr != nil && !errors.Is(rErr, api.ErrExecutionLost) && fail(fmt.Errorf("replay %s: %w", work.ExecutionID, rErr)) {
								return
							}
							if cErr := f.endpoints[sIdx].Report(ctx, owner, *work, api.StepFailed, nil, msg+"-conflict"); !errors.Is(cErr, api.ErrResultConflict) && !errors.Is(cErr, api.ErrExecutionLost) && fail(fmt.Errorf("conflict %s: %v", work.ExecutionID, cErr)) {
								return
							}
						} else if !errors.Is(err, api.ErrExecutionLost) && fail(err) {
							return
						}
					}
				}(workerIdx)
			}

			// Chaos + watcher goroutine: checks terminal monotonicity and 10 PG invariants while aging leases and cancelling wf1.
			wg.Add(1)
			go func() {
				defer wg.Done()
				lrng, cancelled := rand.New(rand.NewPCG(seed+99991, 42)), false
				for stormCtx.Err() == nil {
					for _, id := range wfIDs {
						res, err := f.clients[0].GetResult(ctx, id)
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
					if fail(f.checkStorageInvariants(ctx)) || fail(f.ageWorkerPrefix(ctx, fmt.Sprintf("storm-w%d", lrng.IntN(3)), 21*time.Second)) {
						return
					}
					if !cancelled && specs[1].Timeout > time.Second && lrng.IntN(3) == 0 {
						cancelled = true
						if fail(f.clients[lrng.IntN(2)].Cancel(ctx, wfIDs[1])) {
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

			if err := f.ageWorkerPrefix(ctx, "storm-w%", 21*time.Second); err != nil {
				t.Fatalf("post-storm ageWorkerPrefix: %v", err)
			}
			var final [2]api.WorkflowResult
			for deadline, idle := time.Now().Add(8*time.Second), 0; time.Now().Before(deadline); {
				var err error
				if final[0], err = f.clients[1].GetResult(ctx, wfIDs[0]); err != nil {
					t.Fatalf("drain GetResult(wf0): %v", err)
				}
				if final[1], err = f.clients[1].GetResult(ctx, wfIDs[1]); err != nil {
					t.Fatalf("drain GetResult(wf1): %v", err)
				}
				if isWorkflowTerminal(final[0].Status) && isWorkflowTerminal(final[1].Status) {
					break
				}
				progressed := false
				for _, p := range pbtTaskTypes {
					work, err := f.endpoints[0].Pull(ctx, "storm-drain", p.typ, p.ver)
					if err != nil {
						t.Fatalf("drain Pull: %v", err)
					}
					if work != nil {
						progressed = true
						out := &api.ProtoEnvelope{TypeURL: "type.googleapis.com/pbt.Out", Data: []byte("drain")}
						if err := f.endpoints[1].Report(ctx, "storm-drain", *work, api.StepSucceeded, out, ""); err != nil && !errors.Is(err, api.ErrExecutionLost) {
							t.Fatalf("drain Report: %v", err)
						}
					}
				}
				if progressed {
					idle = 0
				} else {
					if idle++; idle >= 3 {
						if err := f.ageWorkerPrefix(ctx, "storm-w%", 21*time.Second); err != nil {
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
				if res.Status == api.WorkflowFailed && res.ErrorMessage == "workflow deadline exceeded" && (res.Output.TypeURL != specs[i].Fallback.TypeURL || !bytes.Equal(res.Output.Data, specs[i].Fallback.Data)) {
					t.Fatalf("seed=%d: expired workflow %s fallback mismatch: %+v vs %+v", seed, wfIDs[i], res.Output, specs[i].Fallback)
				}
				if res.Status == api.WorkflowFailed && res.ErrorMessage == "task failed" && (res.Output.TypeURL != "" || len(res.Output.Data) != 0) {
					t.Fatalf("seed=%d: task-failed workflow %s returned output %+v", seed, wfIDs[i], res.Output)
				}
			}
			if err := f.checkStorageInvariants(ctx); err != nil {
				t.Fatalf("seed=%d: final %v\nrepro: WORKFLOW_PBT_SEED=%d make pbt", seed, err, seed)
			}
		})
	}
}

func verifyAssignment(wf pbtDAGSpec, work *api.Assignment) error {
	if work.WorkflowInput.TypeURL != wf.Input.TypeURL || !bytes.Equal(work.WorkflowInput.Data, wf.Input.Data) {
		return fmt.Errorf("workflow %s step %s input mismatch", work.WorkflowID, work.StepName)
	}
	for _, step := range wf.Steps {
		if step.Key != work.StepName {
			continue
		}
		if len(work.Dependencies) != len(step.DependsOn) {
			return fmt.Errorf("workflow %s step %s deps=%d want %d", work.WorkflowID, work.StepName, len(work.Dependencies), len(step.DependsOn))
		}
		for _, depKey := range step.DependsOn {
			dep, ok := work.Dependencies[depKey]
			if !ok {
				return fmt.Errorf("workflow %s step %s missing dep %s", work.WorkflowID, work.StepName, depKey)
			}
			if (!step.AllSettled && dep.Status != api.StepSucceeded) || (step.AllSettled && dep.Status != api.StepSucceeded && dep.Status != api.StepFailed) || (dep.Status == api.StepFailed && dep.Output != nil) {
				return fmt.Errorf("step %s dep %s invalid outcome %+v (allSettled=%t)", work.StepName, depKey, dep, step.AllSettled)
			}
		}
		return nil
	}
	return fmt.Errorf("workflow %s returned unknown step %q", work.WorkflowID, work.StepName)
}
