package contract_test

import (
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
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

func TestPullCommitsWaitingAndWorkerStatusSynchronously(t *testing.T) {
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	id := submit(t, ctx, c, "contract.parallel")
	for _, step := range []string{"retry", "peer", "missing"} {
		entered(t, ctx, c, id, step, workflow.Ready)
	}

	// Empty pull must not register worker_session; Heartbeat is the sole liveness writer.
	emptyResp, err := ep[0].rpc.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "idle-sync", TaskType: "no-such-type", TaskVersion: 1})
	if err != nil || emptyResp.GetTask() != nil {
		t.Fatalf("empty pull = (%v, %v), want (nil, nil)", emptyResp, err)
	}
	if seen, online, err := ep[1].WorkerStatus(ctx, "idle-sync"); err != nil || online || !seen.IsZero() {
		t.Fatalf("empty pull unexpectedly registered worker: seen=%v online=%t err=%v", seen, online, err)
	}
	if _, err := ep[0].rpc.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "idle-sync"}); err != nil {
		t.Fatalf("idle heartbeat: %v", err)
	}
	if seen, online, err := ep[1].WorkerStatus(ctx, "idle-sync"); err != nil || !online || seen.IsZero() {
		t.Fatalf("heartbeat did not synchronously register worker: seen=%v online=%t err=%v", seen, online, err)
	}

	// Non-empty pull transitions to WAITING immediately without writing worker_session.
	firstResp, err := ep[0].rpc.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "retry", TaskVersion: 1})
	if err != nil || firstResp.GetTask().GetExecutionId() == "" {
		t.Fatalf("first pull = (%v, %v), want task", firstResp, err)
	}
	assertSteps(t, ctx, c, id, workflow.Running, map[string]workflow.Status{"retry": workflow.Waiting, "peer": workflow.Ready, "missing": workflow.Ready})
	if seen, online, err := ep[1].WorkerStatus(ctx, "A"); err != nil || online || !seen.IsZero() {
		t.Fatalf("non-empty pull unexpectedly registered worker: seen=%v online=%t err=%v", seen, online, err)
	}

	// Back-to-back pulls on the same workflow must immediately claim remaining READY steps.
	for _, typ := range []string{"peer", "missing"} {
		resp, err := ep[0].rpc.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: typ, TaskVersion: 1})
		if err != nil || resp.GetTask().GetExecutionId() == "" {
			t.Fatalf("back-to-back pull %s = (%v, %v), want immediate claim", typ, resp, err)
		}
	}
	// Cancelling a WAITING workflow must reject subsequent ReportResult for the revoked grant.
	if _, err := c.Cancel(ctx, id); err != nil {
		t.Fatal(err)
	}
	_, err = ep[1].rpc.ReportResult(ctx, &pb.CompleteRequest{
		InstanceId: "A", WorkflowId: id, StepName: firstResp.GetTask().GetStepName(),
		ExecutionId: firstResp.GetTask().GetExecutionId(),
		Status:      pb.CompletionStatus_COMPLETION_STATUS_FAILED,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("report after cancelling WAITING step: got %v, want FailedPrecondition", err)
	}
	if err := c.checkStorageInvariants(ctx); err != nil {
		t.Fatalf("storage invariants violated: %v", err)
	}
}

func TestReturningWorkerPullBeforeHeartbeatReclaimsOldRunningOnly(t *testing.T) {
	t.Parallel()
	c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	oldWF := submit(t, ctx, c, "contract.parallel")
	newWF := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, oldWF, "retry", workflow.Ready)
	entered(t, ctx, c, newWF, "remote", workflow.Ready)
	stopMaintenance()

	oldWork := pull(t, ctx, endpoints[0], "A", "retry")
	if lost, err := endpoints[0].Heartbeat(ctx, "A", oldWork.ExecutionId); err != nil || len(lost) != 0 {
		t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, oldWF, "retry", workflow.Running)

	// Let instance A's worker_session expire without maintenance running.
	time.Sleep(20 * time.Second)

	// Returning instance A first pulls a brand-new task (WAITING), then heartbeats it.
	newWork := pull(t, ctx, endpoints[1], "A", "enrich")
	if newWork.WorkflowId != newWF {
		t.Fatalf("new pull workflow = %s, want %s", newWork.WorkflowId, newWF)
	}
	entered(t, ctx, c, newWF, "remote", workflow.Waiting)

	if lost, err := endpoints[1].Heartbeat(ctx, "A", oldWork.ExecutionId, newWork.ExecutionId); err != nil || !slices.Equal(lost, []string{oldWork.ExecutionId}) {
		t.Fatalf("returning heartbeat for old RUNNING + new WAITING: cancelled %v, err %v, want [%s]", lost, err, oldWork.ExecutionId)
	}
	entered(t, ctx, c, oldWF, "retry", workflow.Ready)
	entered(t, ctx, c, newWF, "remote", workflow.Running)
	resumeMaintenance()
	if next := pull(t, ctx, endpoints[1], "B", "retry"); next.WorkflowId != oldWF || next.ExecutionId == oldWork.ExecutionId {
		t.Fatalf("expected new execution after expiry, got %+v", next)
	}
}

type faultHeartbeatClient struct {
	pb.WorkerSchedulerClient
	armed             atomic.Bool
	outageUntil       atomic.Int64
	acceptedAt        atomic.Int64
	oldInstanceID     atomic.Pointer[string]
	oldExecutionID    atomic.Pointer[string]
	reportedOldExec   atomic.Bool
	recoveredEmptyAt  atomic.Int64
	recoveredInstance atomic.Pointer[string]
}

func (f *faultHeartbeatClient) ReportResult(ctx context.Context, in *pb.CompleteRequest, opts ...grpc.CallOption) (*emptypb.Empty, error) {
	if old := f.oldExecutionID.Load(); old != nil && in.GetExecutionId() == *old {
		f.reportedOldExec.Store(true)
	}
	return f.WorkerSchedulerClient.ReportResult(ctx, in, opts...)
}

func (f *faultHeartbeatClient) Heartbeat(ctx context.Context, in *pb.HeartbeatRequest, opts ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	if until := f.outageUntil.Load(); until > 0 && time.Now().UnixNano() < until {
		return nil, status.Error(codes.Unavailable, "injected heartbeat outage")
	}
	triggerOutage := false
	if len(in.GetActiveExecutionIds()) > 0 && f.armed.CompareAndSwap(true, false) {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-ctx.Done():
			f.armed.Store(true)
			return nil, ctx.Err()
		}
		triggerOutage = true
	}
	beforeCall := time.Now()
	resp, err := f.WorkerSchedulerClient.Heartbeat(ctx, in, opts...)
	if triggerOutage {
		if err != nil {
			f.armed.Store(true)
			return resp, err
		}
		inst, execID := in.GetInstanceId(), in.GetActiveExecutionIds()[0]
		f.oldInstanceID.Store(&inst)
		f.oldExecutionID.Store(&execID)
		f.acceptedAt.Store(beforeCall.UnixNano())
		f.outageUntil.Store(time.Now().Add(18800 * time.Millisecond).UnixNano())
		return resp, nil
	}
	if err == nil && len(in.GetActiveExecutionIds()) == 0 && f.outageUntil.Load() > 0 && f.recoveredEmptyAt.Load() == 0 {
		inst := in.GetInstanceId()
		f.recoveredInstance.Store(&inst)
		f.recoveredEmptyAt.Store(time.Now().UnixNano())
	}
	return resp, err
}

func TestWorkerHeartbeatOutageRecoveryDoesNotOrphanRunningTask(t *testing.T) {
	t.Parallel()
	c, ep := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	id := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, id, "retry", workflow.Ready)

	proxy := &faultHeartbeatClient{WorkerSchedulerClient: ep[0].rpc}
	proxy.armed.Store(true)
	firstStarted, firstCancelled := make(chan struct{}, 1), make(chan struct{}, 1)
	var attempts atomic.Int32

	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- worker.Run(workerCtx, proxy, 2, worker.Handler{
			TaskType: "retry", TaskVersion: 1,
			Execute: func(hctx context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
				if attempts.Add(1) == 1 {
					firstStarted <- struct{}{}
					<-hctx.Done()
					firstCancelled <- struct{}{}
					return nil, hctx.Err()
				}
				return anypb.New(wrapperspb.String("recovered-retry"))
			},
		})
	}()
	t.Cleanup(func() {
		stopWorker()
		if err := <-workerDone; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("worker shutdown: %v", err)
		}
	})

	<-firstStarted
	entered(t, ctx, c, id, "retry", workflow.Running)
	<-firstCancelled

	eventually(t, func() bool { return proxy.recoveredEmptyAt.Load() != 0 })
	if elapsed := time.Unix(0, proxy.recoveredEmptyAt.Load()).Sub(time.Unix(0, proxy.acceptedAt.Load())); elapsed >= 20*time.Second {
		t.Fatalf("post-outage empty heartbeat arrived after server 20s window (%v)", elapsed)
	}
	if oldInst, newInst := *proxy.oldInstanceID.Load(), *proxy.recoveredInstance.Load(); newInst == "" || newInst == oldInst {
		t.Fatalf("post-outage empty heartbeat reused old instance ID: old=%q new=%q", oldInst, newInst)
	}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if d, err := c.Detail(ctx, id); err == nil && slices.ContainsFunc(d.Steps, func(s workflow.Step) bool {
			return s.Name == "retry" && s.Status == workflow.Succeeded
		}) {
			if proxy.reportedOldExec.Load() {
				t.Fatal("execution stopped after heartbeat loss must not send fabricated report")
			}
			if err := c.checkStorageInvariants(ctx); err != nil {
				t.Fatalf("storage invariants violated: %v", err)
			}
			return
		}
	}
	t.Fatal("retry step did not recover after 19s-20s heartbeat outage (orphaned RUNNING task)")
}
