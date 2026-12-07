package contract_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
	"workflow-server/workflow/worker"
)

func pull(t *testing.T, ctx context.Context, endpoint workerEndpoint, owner, typ string) *pb.AssignedTask {
	t.Helper()
	var work *pb.AssignedTask
	eventually(t, func() bool {
		var err error
		work, err = endpoint.Pull(ctx, owner, typ, 1)
		if err != nil {
			t.Fatal(err)
		}
		return work != nil
	})
	if work.ExecutionId == "" || work.WorkflowRemainingMs <= 0 {
		t.Fatalf("incomplete assignment: %+v", work)
	}
	return work
}

func entered(t *testing.T, ctx context.Context, c *pgDriver, id, name string, state workflow.Status) int64 {
	t.Helper()
	var when int64
	eventually(t, func() bool {
		detail, err := c.Detail(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		for _, s := range detail.Steps {
			if s.Name == name && s.Status == state && s.StateChangedAtUnixMicro > 0 {
				when = s.StateChangedAtUnixMicro
				return true
			}
		}
		return false
	})
	return when
}

func TestPullExclusiveAndShortResult(t *testing.T) {
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", workflow.Ready)
	if w, err := endpoints[0].Pull(ctx, "idle", "enrich", 2); err != nil || w != nil {
		t.Fatalf("version mismatch returned %+v, %v", w, err)
	}
	if seen, online, err := endpoints[1].WorkerStatus(ctx, "idle"); err != nil || online || !seen.IsZero() {
		t.Fatalf("empty pull registered worker: seen=%v online=%t err=%v", seen, online, err)
	}
	if _, err := endpoints[0].Heartbeat(ctx, "idle"); err != nil {
		t.Fatal(err)
	}
	if seen, online, err := endpoints[1].WorkerStatus(ctx, "idle"); err != nil || !online || seen.IsZero() {
		t.Fatalf("heartbeat did not register worker: seen=%v online=%t err=%v", seen, online, err)
	}
	type response struct {
		owner string
		w     *pb.AssignedTask
		err   error
	}
	start := make(chan struct{})
	results := make(chan response, 2)
	for i, owner := range []string{"A", "B"} {
		go func() {
			<-start
			w, err := endpoints[i].Pull(ctx, owner, "enrich", 1)
			results <- response{owner, w, err}
		}()
	}
	close(start)
	var claim response
	for range 2 {
		got := <-results
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.w != nil {
			if claim.w != nil {
				t.Fatal("two workers received the same step")
			}
			claim = got
		}
	}
	if claim.w == nil || claim.w.WorkflowId != id || claim.w.StepName != "remote" || claim.w.GetWorkflowInput().GetTypeUrl() != "type.googleapis.com/google.protobuf.StringValue" {
		t.Fatalf("expected one matching assignment, got %+v", claim.w)
	}
	entered(t, ctx, c, id, "remote", workflow.Waiting)
	if seen, online, err := endpoints[1].WorkerStatus(ctx, claim.owner); err != nil || online || !seen.IsZero() {
		t.Fatalf("non-empty pull registered worker: seen=%v online=%t err=%v", seen, online, err)
	}
	if err := endpoints[1].Report(ctx, claim.owner, claim.w, workflow.Succeeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	when := entered(t, ctx, c, id, "remote", workflow.Succeeded)
	if err := endpoints[0].Report(ctx, claim.owner, claim.w, workflow.Succeeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	if got := entered(t, ctx, c, id, "remote", workflow.Succeeded); got != when {
		t.Fatalf("replay changed state entry time %d -> %d", when, got)
	}
	after := pull(t, ctx, endpoints[0], "C", "format")
	output := &workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue", Data: []byte{10, 2, 'o', 'k'}}
	if err := endpoints[0].Report(ctx, "C", after, workflow.Succeeded, output, ""); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() bool {
		r, err := c.GetResult(ctx, id)
		return err == nil && r.Status == workflow.Succeeded && r.Output.TypeURL == output.TypeURL && bytes.Equal(r.Output.Data, output.Data)
	})
}

func TestPullRetryReplayAndFailFast(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	id := submit(t, ctx, c, "contract.parallel")
	first := pull(t, ctx, ep[0], "A", "retry")
	peer := pull(t, ctx, ep[1], "P", "peer")
	if lost, err := ep[0].Heartbeat(ctx, "P", peer.ExecutionId); err != nil || len(lost) != 0 {
		t.Fatalf("confirm peer: %v %v", lost, err)
	}
	if err := ep[0].Report(ctx, "A", first, workflow.Failed, nil, "temporary"); err != nil {
		t.Fatal(err)
	}
	if err := ep[1].Report(ctx, "A", first, workflow.Failed, nil, "temporary"); err != nil {
		t.Fatalf("cross-instance idempotent replay: %v", err)
	}
	if err := ep[1].Report(ctx, "A", first, workflow.Failed, nil, "conflict"); !errors.Is(err, errResultConflict) {
		t.Fatalf("conflicting replay: %v", err)
	}
	// Must be immediately claimable on the very next Pull without polling.
	second, err := ep[1].Pull(ctx, "B", "retry", 1)
	if err != nil || second == nil || second.ExecutionId == first.ExecutionId {
		t.Fatalf("immediate retry: %+v %v", second, err)
	}
	if err := ep[0].Report(ctx, "A", first, workflow.Failed, nil, "temporary"); !errors.Is(err, errExecutionLost) {
		t.Fatalf("old result after reassignment: %v", err)
	}
	if lost, err := ep[1].Heartbeat(ctx, "B", first.ExecutionId, second.ExecutionId); err != nil || !slices.Equal(lost, []string{first.ExecutionId}) {
		t.Fatalf("mixed heartbeat: %v, %v", lost, err)
	}
	when := entered(t, ctx, c, id, "retry", workflow.Running)
	if _, err := ep[0].Heartbeat(ctx, "B", second.ExecutionId); err != nil {
		t.Fatal(err)
	}
	if got := entered(t, ctx, c, id, "retry", workflow.Running); got != when {
		t.Fatalf("heartbeat changed state time %d -> %d", when, got)
	}
	// Final attempt failure closes the workflow atomically and cancels active siblings.
	if err := ep[0].Report(ctx, "B", second, workflow.Failed, nil, "second failure"); err != nil {
		t.Fatal(err)
	}
	assertSteps(t, ctx, c, id, workflow.Failed, map[string]workflow.Status{"retry": workflow.Failed, "peer": workflow.Cancelled, "missing": workflow.Cancelled})
	if res, err := c.GetResult(ctx, id); err != nil || res.Output.TypeURL != "" || len(res.Output.Data) != 0 {
		t.Fatalf("business failure returned a workflow output: %+v %v", res, err)
	}
	if lost, err := ep[1].Heartbeat(ctx, "P", peer.ExecutionId); err != nil || !slices.Equal(lost, []string{peer.ExecutionId}) {
		t.Fatalf("active sibling after workflow failure: %v %v", lost, err)
	}
	if again, err := ep[0].Pull(ctx, "B", "retry", 1); err != nil || again != nil {
		t.Fatalf("exhausted step granted again: %+v, %v", again, err)
	}
}

func TestFailedReceiptSurvivesWorkflowClosure(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	work := pull(t, ctx, ep[0], "A", "retry")
	if err := ep[0].Report(ctx, "A", work, workflow.Failed, nil, ""); err != nil {
		t.Fatal(err)
	}
	entered(t, ctx, c, id, work.StepName, workflow.Ready)
	if _, err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	closedAt := entered(t, ctx, c, id, work.StepName, workflow.Cancelled)
	if err := ep[1].Report(ctx, "A", work, workflow.Failed, nil, ""); err != nil {
		t.Errorf("replay of accepted failure: %v", err)
	}
	if err := ep[1].Report(ctx, "A", work, workflow.Failed, nil, "workflow cancelled"); !errors.Is(err, errResultConflict) {
		t.Errorf("replay using closure reason: got %v, want conflict", err)
	}
	if err := ep[1].Report(ctx, "A", work, workflow.Succeeded, nil, ""); !errors.Is(err, errResultConflict) {
		t.Errorf("replay as success: got %v, want conflict", err)
	}
	d, err := c.Detail(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(d.Steps, func(s workflow.Step) bool {
		return s.Name == work.StepName && s.Status == workflow.Cancelled && s.Message == "workflow cancelled" && s.StateChangedAtUnixMicro == closedAt
	}) {
		t.Fatalf("step %s after replays: got %+v, want CANCELLED at %d", work.StepName, d.Steps, closedAt)
	}
}

func TestPullRecoversMissingFirstReportAndOfflineOwner(t *testing.T) {
	t.Parallel()
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	missing := pull(t, ctx, ep[0], "A", "missing")
	keep := pull(t, ctx, ep[0], "A", "peer")
	offline := pull(t, ctx, ep[1], "C", "retry")
	if lost, err := ep[1].Heartbeat(ctx, "C", offline.ExecutionId); err != nil || len(lost) != 0 {
		t.Fatalf("confirm offline owner: %v %v", lost, err)
	}
	until := time.Now().Add(20 * time.Second)
	for time.Now().Before(until) {
		if lost, err := ep[1].Heartbeat(ctx, "A", keep.ExecutionId); err != nil || len(lost) != 0 {
			t.Fatalf("healthy job lost: %v %v", lost, err)
		}
		if time.Until(until) > 2*time.Second {
			if got, err := ep[0].Pull(ctx, "B", "missing", 1); err != nil || got != nil {
				t.Fatalf("premature takeover: %+v %v", got, err)
			}
		}
		time.Sleep(time.Second)
	}
	if _, online, err := ep[0].WorkerStatus(ctx, "C"); err != nil || online {
		t.Fatalf("C should be offline: %t %v", online, err)
	}
	newMissing := pull(t, ctx, ep[1], "B", "missing")
	newRetry := pull(t, ctx, ep[0], "D", "retry")
	if newMissing.ExecutionId == missing.ExecutionId || newRetry.ExecutionId == offline.ExecutionId {
		t.Fatal("takeover reused an execution ID")
	}
	if lost, err := ep[1].Heartbeat(ctx, "A", missing.ExecutionId, keep.ExecutionId); err != nil || !slices.Equal(lost, []string{missing.ExecutionId}) {
		t.Fatalf("healthy owner after lost grant: %v %v", lost, err)
	}
	if lost, err := ep[0].Heartbeat(ctx, "C", offline.ExecutionId); err != nil || !slices.Equal(lost, []string{offline.ExecutionId}) {
		t.Fatalf("old owner revived: %v %v", lost, err)
	}
	if err := ep[1].Report(ctx, "C", offline, workflow.Succeeded, nil, ""); !errors.Is(err, errExecutionLost) {
		t.Fatalf("late result: %v", err)
	}
	for owner, work := range map[string]*pb.AssignedTask{"A": keep, "B": newMissing, "D": newRetry} {
		if err := ep[0].Report(ctx, owner, work, workflow.Succeeded, nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, func() bool {
		result, err := c.GetResult(ctx, id)
		return err == nil && result.Status == workflow.Succeeded
	})
}

func TestReturningWorkerPullBeforeHeartbeatReclaimsOldRunningOnly(t *testing.T) {
	t.Parallel()
	c, ep, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	oldWF := submit(t, ctx, c, "contract.parallel")
	newWF := submit(t, ctx, c, "contract.chain")
	stopMaintenance()

	oldWork := pull(t, ctx, ep[0], "A", "retry")
	if lost, err := ep[0].Heartbeat(ctx, "A", oldWork.ExecutionId); err != nil || len(lost) != 0 {
		t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, oldWF, "retry", workflow.Running)
	time.Sleep(20 * time.Second)

	newWork := pull(t, ctx, ep[1], "A", "enrich")
	if newWork.WorkflowId != newWF {
		t.Fatalf("new pull workflow = %s, want %s", newWork.WorkflowId, newWF)
	}
	if lost, err := ep[1].Heartbeat(ctx, "A", oldWork.ExecutionId, newWork.ExecutionId); err != nil || !slices.Equal(lost, []string{oldWork.ExecutionId}) {
		t.Fatalf("returning heartbeat: cancelled %v, err %v, want [%s]", lost, err, oldWork.ExecutionId)
	}
	entered(t, ctx, c, oldWF, "retry", workflow.Ready)
	entered(t, ctx, c, newWF, "remote", workflow.Running)
	resumeMaintenance()
	if next := pull(t, ctx, ep[1], "B", "retry"); next.WorkflowId != oldWF || next.ExecutionId == oldWork.ExecutionId {
		t.Fatalf("expected new execution after expiry, got %+v", next)
	}
}

type outageHeartbeatClient struct {
	pb.WorkerSchedulerClient
	outage atomic.Bool
}

func (c *outageHeartbeatClient) Heartbeat(ctx context.Context, in *pb.HeartbeatRequest, opts ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	if c.outage.Load() {
		return nil, status.Error(codes.Unavailable, "heartbeat outage")
	}
	return c.WorkerSchedulerClient.Heartbeat(ctx, in, opts...)
}

func TestWorkerHeartbeatOutageCancelsAndRecovers(t *testing.T) {
	t.Parallel()
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")

	proxy := &outageHeartbeatClient{WorkerSchedulerClient: ep[0].rpc}
	started, cancelled := make(chan struct{}, 1), make(chan struct{}, 1)
	var attempts atomic.Int32
	wCtx, stopWorker := context.WithCancel(ctx)
	wDone := make(chan error, 1)
	go func() {
		wDone <- worker.Run(wCtx, proxy, 1, worker.Handler{
			TaskType: "retry", TaskVersion: 1,
			Execute: func(hctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
				if attempts.Add(1) == 1 {
					started <- struct{}{}
					<-hctx.Done()
					cancelled <- struct{}{}
					return nil, hctx.Err()
				}
				return anypb.New(wrapperspb.String("recovered"))
			},
		})
	}()
	t.Cleanup(func() {
		stopWorker()
		if err := <-wDone; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker shutdown: %v", err)
		}
	})

	<-started
	entered(t, ctx, c, id, "retry", workflow.Running)
	proxy.outage.Store(true)
	<-cancelled
	// Restore connectivity immediately after local expiry (~19s, before server 20s reclaim)
	// so any failure to silence the expired session would renew and orphan the RUNNING step.
	proxy.outage.Store(false)

	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if d, err := c.Detail(ctx, id); err == nil && slices.ContainsFunc(d.Steps, func(s workflow.Step) bool {
			return s.Name == "retry" && s.Status == workflow.Succeeded
		}) {
			if err := c.checkStorageInvariants(ctx); err != nil {
				t.Fatalf("storage invariants violated: %v", err)
			}
			return
		}
	}
	t.Fatal("retry step did not recover after heartbeat outage")
}
