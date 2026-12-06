package contract_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

func gatePullResponse(assigned chan<- *pb.AssignedTask, send <-chan struct{}) grpc.ServerOption {
	return grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err != nil || info.FullMethod != pb.WorkerScheduler_PullTask_FullMethodName {
			return resp, err
		}
		assigned <- resp.(*pb.PullTaskResponse).GetTask()
		select {
		case <-send:
			return resp, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
}

func TestPullCommitsWaitingAndWorkerStatusSynchronously(t *testing.T) {
	c := transportClients(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	id := submit(t, ctx, c.pgDriver, "contract.parallel")
	for _, step := range []string{"retry", "peer", "missing"} {
		entered(t, ctx, c.pgDriver, id, step, workflow.Ready)
	}

	// Empty pull must not register worker_session; Heartbeat is the sole liveness writer.
	emptyResp, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "idle-sync", TaskType: "no-such-type", TaskVersion: 1})
	if err != nil || emptyResp.GetTask() != nil {
		t.Fatalf("empty pull = (%v, %v), want (nil, nil)", emptyResp, err)
	}
	if seen, online, err := c.workerStatus(ctx, "idle-sync"); err != nil || online || !seen.IsZero() {
		t.Fatalf("empty pull unexpectedly registered worker: seen=%v online=%t err=%v", seen, online, err)
	}
	if _, err := c.a.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "idle-sync"}); err != nil {
		t.Fatalf("idle heartbeat: %v", err)
	}
	if seen, online, err := c.workerStatus(ctx, "idle-sync"); err != nil || !online || seen.IsZero() {
		t.Fatalf("heartbeat did not synchronously register worker: seen=%v online=%t err=%v", seen, online, err)
	}

	// Non-empty pull must transition the step to WAITING without writing worker_session.
	firstResp, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "retry", TaskVersion: 1})
	if err != nil || firstResp.GetTask().GetExecutionId() == "" {
		t.Fatalf("first pull = (%v, %v), want task", firstResp, err)
	}
	detail, err := c.Detail(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	var retryStep workflow.Step
	for _, s := range detail.Steps {
		if s.Name == "retry" {
			retryStep = s
			break
		}
	}
	if retryStep.Status != workflow.Waiting || retryStep.StateChangedAtUnixMicro <= 0 {
		t.Fatalf("step status immediately after PullTask return = %+v, want WAITING", retryStep)
	}
	if seen, online, err := c.workerStatus(ctx, "A"); err != nil || online || !seen.IsZero() {
		t.Fatalf("non-empty pull unexpectedly registered worker: seen=%v online=%t err=%v", seen, online, err)
	}

	// Back-to-back pulls on the same workflow must immediately claim remaining READY steps.
	for _, typ := range []string{"peer", "missing"} {
		resp, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: typ, TaskVersion: 1})
		if err != nil || resp.GetTask().GetExecutionId() == "" {
			t.Fatalf("back-to-back pull %s = (%v, %v), want immediate claim", typ, resp, err)
		}
	}
	if err := c.checkInvariants(ctx); err != nil {
		t.Fatalf("storage invariants violated: %v", err)
	}
}

func TestPullSynchronousWaitingAndCancelBeforeSend(t *testing.T) {
	for _, outcome := range []string{"sent", "cancelled_before_send"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			assigned := make(chan *pb.AssignedTask, 1)
			send := make(chan struct{})
			c := transportClients(t, gatePullResponse(assigned, send))
			id := submit(t, ctx, c.pgDriver, "contract.chain")
			entered(t, ctx, c.pgDriver, id, "remote", workflow.Ready)
			call := func(callCtx context.Context, client pb.WorkerSchedulerClient, owner string) (*pb.PullTaskResponse, error) {
				return client.PullTask(callCtx, &pb.PullTaskRequest{InstanceId: owner, TaskType: "enrich", TaskVersion: 1})
			}
			beginPull, err := c.now(ctx)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { _, err := call(ctx, c.a, "A"); done <- err }()
			first := <-assigned
			if first.GetExecutionId() == "" {
				t.Fatalf("invalid grant: %v", first)
			}
			afterClaimTS, err := c.now(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if when := entered(t, ctx, c.pgDriver, id, "remote", workflow.Waiting); when < beginPull.UnixMicro() || when > afterClaimTS.UnixMicro() {
				t.Fatalf("WAITING entered at %d outside [%d, %d]", when, beginPull.UnixMicro(), afterClaimTS.UnixMicro())
			}
			if resp, err := call(ctx, c.b, "B"); err != nil || resp.GetTask() != nil {
				t.Fatalf("claimed step offered again: %v, %v", resp, err)
			}
			if outcome == "cancelled_before_send" {
				if err := c.Cancel(ctx, id); err != nil {
					t.Fatal(err)
				}
				close(send)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				_, err = c.b.ReportResult(ctx, &pb.CompleteRequest{
					InstanceId: "A", WorkflowId: id, StepName: first.StepName, ExecutionId: first.ExecutionId,
					Status: pb.CompletionStatus_COMPLETION_STATUS_FAILED,
				})
				if status.Code(err) != codes.FailedPrecondition {
					t.Fatalf("report after cancelling WAITING step: got %v, want FailedPrecondition", err)
				}
				return
			}
			close(send)
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			if seen, online, err := c.workerStatus(ctx, "A"); err != nil || online || !seen.IsZero() {
				t.Fatalf("sent pull unexpectedly registered worker: %v, seen %v online %t", err, seen, online)
			}
			if err := c.checkInvariants(ctx); err != nil {
				t.Fatalf("storage invariants violated: %v", err)
			}
		})
	}
}

func TestWorkerRequestsSurviveContextReplacementInterceptor(t *testing.T) {
	c := transportClients(t, grpc.UnaryInterceptor(func(_ context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(context.Background(), req)
	}))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id := submit(t, ctx, c.pgDriver, "contract.chain")
	entered(t, ctx, c.pgDriver, id, "remote", workflow.Ready)

	if _, err := c.a.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: "A"}); err != nil {
		t.Fatalf("heartbeat under replaced context failed: %v", err)
	}
	if seen, online, err := c.workerStatus(ctx, "A"); err != nil || !online || seen.IsZero() {
		t.Fatalf("heartbeat under replaced context worker status = (%v, %t, %v), want online", seen, online, err)
	}
	reply, err := c.a.PullTask(ctx, &pb.PullTaskRequest{InstanceId: "A", TaskType: "enrich", TaskVersion: 1})
	if err != nil || reply.GetTask().GetWorkflowId() != id {
		t.Fatalf("pull under replaced context = (%v, %v), want workflow %s", reply, err, id)
	}
	entered(t, ctx, c.pgDriver, id, "remote", workflow.Waiting)
}

func TestAmbiguousPullIsHeldUntilFirstReportDeadline(t *testing.T) {
	t.Parallel()
	failStatus := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err == nil {
			err = grpc.SetTrailer(ctx, metadata.Pairs("oversized-trailer", strings.Repeat("x", 32<<10)))
		}
		return resp, err
	}
	c := transportClients(t, grpc.UnaryInterceptor(failStatus))
	ctx, cancel := context.WithTimeout(context.Background(), 28*time.Second)
	defer cancel()
	id := submit(t, ctx, c.pgDriver, "contract.chain")
	entered(t, ctx, c.pgDriver, id, "remote", workflow.Ready)
	work := &pb.PullTaskRequest{InstanceId: "A", TaskType: "enrich", TaskVersion: 1}
	if _, err := c.a.PullTask(ctx, work); err == nil {
		t.Fatal("RPC succeeded despite oversized trailers")
	}
	entered(t, ctx, c.pgDriver, id, "remote", workflow.Waiting)
	work.InstanceId = "B"
	if resp, err := c.b.PullTask(ctx, work); err != nil || resp.GetTask() != nil {
		t.Fatalf("ambiguous grant released immediately: %v %v", resp, err)
	}
	time.Sleep(20 * time.Second)
	eventually(t, func() bool {
		resp, err := c.b.PullTask(ctx, work)
		return err == nil && resp.GetTask().GetWorkflowId() == id
	})
}

func TestEmptyPullLeavesExpiredGrantForMaintenance(t *testing.T) {
	t.Parallel()
	c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.chain")
	entered(t, ctx, c, id, "remote", workflow.Ready)
	stopMaintenance()
	old := pull(t, ctx, endpoints[0], "A", "enrich")
	entered(t, ctx, c, id, "remote", workflow.Waiting)
	time.Sleep(20 * time.Second)

	if got, err := endpoints[1].Pull(ctx, "B", "unmatched", 1); err != nil || got != nil {
		t.Fatalf("unmatched Pull returned %+v, %v", got, err)
	}
	assertSteps(t, ctx, c, id, workflow.Running, map[string]workflow.Status{"remote": workflow.Waiting, "after": workflow.Blocked})
	resumeMaintenance()
	entered(t, ctx, c, id, "remote", workflow.Ready)
	if reclaimed := pull(t, ctx, endpoints[1], "B", "enrich"); reclaimed.WorkflowID != id || reclaimed.ExecutionID == old.ExecutionID {
		t.Fatalf("expected new grant after maintenance, got %+v", reclaimed)
	}
}

func TestExpiredOwnerHeartbeatBeforeReassignment(t *testing.T) {
	t.Parallel()
	c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()
	id := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, id, "retry", workflow.Ready)
	stopMaintenance()
	first := pull(t, ctx, endpoints[0], "A", "retry")
	if lost, err := endpoints[0].Heartbeat(ctx, "A", first.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, id, "retry", workflow.Running)
	time.Sleep(20 * time.Second)
	if lost, err := endpoints[1].Heartbeat(ctx, "A", first.ExecutionID); err != nil || !slices.Equal(lost, []string{first.ExecutionID}) {
		t.Fatalf("heartbeat before reassignment: cancelled %v, err %v", lost, err)
	}
	resumeMaintenance()
	if next := pull(t, ctx, endpoints[1], "B", "retry"); next.WorkflowID != id || next.ExecutionID == first.ExecutionID {
		t.Fatalf("expected new execution after expiry, got %+v", next)
	}
}

func TestEmptyPullDoesNotKeepExpiredRunningTaskAlive(t *testing.T) {
	t.Parallel()
	c, endpoints := newWorkers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 35*time.Second)
	defer cancel()

	id := submit(t, ctx, c, "contract.parallel")
	entered(t, ctx, c, id, "retry", workflow.Ready)
	first := pull(t, ctx, endpoints[0], "A", "retry")
	if lost, err := endpoints[0].Heartbeat(ctx, "A", first.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, id, "retry", workflow.Running)

	// Continuously issue empty PullTask requests from instance A for >20s without Heartbeat.
	// Maintenance must still reclaim the RUNNING execution because PullTask does not renew worker_session.
	deadline := time.Now().Add(21 * time.Second)
	for time.Now().Before(deadline) {
		if w, err := endpoints[1].Pull(ctx, "A", "no-such-type", 1); err != nil || w != nil {
			t.Fatalf("empty pull = (%+v, %v), want (nil, nil)", w, err)
		}
		time.Sleep(time.Second)
	}
	entered(t, ctx, c, id, "retry", workflow.Ready)
	if next := pull(t, ctx, endpoints[1], "B", "retry"); next.WorkflowID != id || next.ExecutionID == first.ExecutionID {
		t.Fatalf("expected reclaimed step for B, got %+v", next)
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
	if lost, err := endpoints[0].Heartbeat(ctx, "A", oldWork.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("initial heartbeat: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, oldWF, "retry", workflow.Running)

	// Let instance A's worker_session expire without maintenance running.
	time.Sleep(20 * time.Second)

	// Returning instance A first pulls a brand-new task (WAITING), then heartbeats it.
	newWork := pull(t, ctx, endpoints[1], "A", "enrich")
	if newWork.WorkflowID != newWF {
		t.Fatalf("new pull workflow = %s, want %s", newWork.WorkflowID, newWF)
	}
	entered(t, ctx, c, newWF, "remote", workflow.Waiting)

	if lost, err := endpoints[1].Heartbeat(ctx, "A", newWork.ExecutionID); err != nil || len(lost) != 0 {
		t.Fatalf("returning heartbeat for new WAITING task: cancelled %v, err %v", lost, err)
	}
	entered(t, ctx, c, oldWF, "retry", workflow.Ready)
	entered(t, ctx, c, newWF, "remote", workflow.Running)
	resumeMaintenance()
}

type faultHeartbeatClient struct {
	pb.WorkerSchedulerClient
	armed             atomic.Bool
	outageUntil       atomic.Int64 // UnixNano; fail Heartbeat while time.Now().UnixNano() < outageUntil
	acceptedAt        atomic.Int64 // UnixNano; lower bound of when the initial RUNNING Heartbeat reached the server
	oldInstanceID     atomic.Pointer[string]
	recoveredEmptyAt  atomic.Int64 // UnixNano; first successful empty Heartbeat after outage
	recoveredInstance atomic.Pointer[string]
}

func (f *faultHeartbeatClient) Heartbeat(ctx context.Context, in *pb.HeartbeatRequest, opts ...grpc.CallOption) (*pb.HeartbeatResponse, error) {
	if until := f.outageUntil.Load(); until > 0 && time.Now().UnixNano() < until {
		return nil, status.Error(codes.Unavailable, "injected heartbeat outage")
	}
	triggerOutage := false
	if len(in.GetActiveExecutionIds()) > 0 && f.armed.CompareAndSwap(true, false) {
		// Delay forwarding the initial RUNNING Heartbeat by 500ms so the server's
		// 20s window starts ~500ms after the worker's 19s local lease anchor.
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
		inst := in.GetInstanceId()
		f.oldInstanceID.Store(&inst)
		f.acceptedAt.Store(beforeCall.UnixNano())
		// End the outage 18.8s after server acceptance (~19.3s after worker start):
		// safely past the worker's 19s local expiry, while leaving the +20s tick's
		// empty Heartbeat ~500ms inside the server's 20s window.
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
	c := transportClients(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	id := submit(t, ctx, c.pgDriver, "contract.parallel")
	entered(t, ctx, c.pgDriver, id, "retry", workflow.Ready)

	proxy := &faultHeartbeatClient{WorkerSchedulerClient: c.a}
	proxy.armed.Store(true)
	firstStarted := make(chan struct{}, 1)
	firstCancelled := make(chan struct{}, 1)
	var attempts atomic.Int32

	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- worker.Run(workerCtx, proxy, 2,
			worker.Handler{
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
			},
		)
	}()
	t.Cleanup(func() {
		stopWorker()
		select {
		case err := <-workerDone:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Errorf("worker shutdown: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("worker did not stop")
		}
	})

	<-firstStarted
	entered(t, ctx, c.pgDriver, id, "retry", workflow.Running)

	select {
	case <-firstCancelled:
	case <-ctx.Done():
		t.Fatal("timed out waiting for local heartbeat-loss cancellation")
	}

	// Verify an empty post-outage Heartbeat succeeded before the server's 20s window
	// elapsed and used a rotated instance ID so the old session stayed silent.
	eventually(t, func() bool { return proxy.recoveredEmptyAt.Load() != 0 })
	accepted := time.Unix(0, proxy.acceptedAt.Load())
	recoveredAt := time.Unix(0, proxy.recoveredEmptyAt.Load())
	if elapsed := recoveredAt.Sub(accepted); elapsed >= 20*time.Second {
		t.Fatalf("post-outage empty heartbeat arrived after server 20s window (%v)", elapsed)
	}
	if oldInst, newInst := *proxy.oldInstanceID.Load(), *proxy.recoveredInstance.Load(); newInst == "" || newInst == oldInst {
		t.Fatalf("post-outage empty heartbeat reused old instance ID: old=%q new=%q", oldInst, newInst)
	}

	// Because the old session must go silent after rotation, Scheduler must still reclaim
	// the old RUNNING task and the worker's new session must re-run retry to SUCCEEDED.
	reclaimCtx, cancelReclaim := context.WithTimeout(ctx, 10*time.Second)
	defer cancelReclaim()
	for {
		detail, err := c.Detail(reclaimCtx, id)
		if err == nil && slices.ContainsFunc(detail.Steps, func(s workflow.Step) bool {
			return s.Name == "retry" && s.Status == workflow.Succeeded
		}) {
			break
		}
		if reclaimCtx.Err() != nil {
			lastDetail, _ := c.Detail(ctx, id)
			t.Fatalf("retry step did not recover after 19s-20s heartbeat outage (orphaned RUNNING task): detail=%+v", lastDetail)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := c.checkInvariants(ctx); err != nil {
		t.Fatalf("storage invariants violated: %v", err)
	}
}

func TestCancelAndDeadlineCommitOrder(t *testing.T) {
	for _, tc := range []struct {
		order string
		want  workflow.Status
	}{
		{"cancel-first", workflow.Cancelled},
		{"deadline-first", workflow.Failed},
	} {
		t.Run(tc.order, func(t *testing.T) {
			t.Parallel()
			c, endpoints, stopMaintenance, resumeMaintenance := workersWithPausableMaintenance(t)
			ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
			defer cancel()
			id := submit(t, ctx, c, "contract.active-deadline")
			entered(t, ctx, c, id, "slow", workflow.Ready)
			stopMaintenance()
			work := pull(t, ctx, endpoints[0], "A", "enrich")
			if lost, err := endpoints[0].Heartbeat(ctx, "A", work.ExecutionID); err != nil || len(lost) != 0 {
				t.Fatalf("initial heartbeat: %v %v", lost, err)
			}
			time.Sleep(work.WorkflowRemaining + time.Millisecond)
			if tc.order == "cancel-first" {
				if err := c.Cancel(ctx, id); err != nil {
					t.Fatal(err)
				}
				resumeMaintenance()
			} else {
				resumeMaintenance()
				eventually(t, func() bool {
					r, err := c.GetResult(ctx, id)
					return err == nil && r.Status == workflow.Failed
				})
				if err := c.Cancel(ctx, id); err != nil {
					t.Fatal(err)
				}
			}
			if got := cancellationOrDeadlineResult(t, ctx, c, id); got != tc.want {
				t.Fatalf("%s: workflow status %s, want %s", tc.order, got, tc.want)
			}
			assertSteps(t, ctx, c, id, tc.want, map[string]workflow.Status{"slow": workflow.Cancelled})
			if lost, err := endpoints[1].Heartbeat(ctx, "A", work.ExecutionID); err != nil || !slices.Equal(lost, []string{work.ExecutionID}) {
				t.Fatalf("heartbeat after %s: %v %v", tc.order, lost, err)
			}
			if err := endpoints[1].Report(ctx, "A", work, workflow.Succeeded, nil, ""); !errors.Is(err, errExecutionLost) {
				t.Fatalf("result after %s: %v, want errExecutionLost", tc.order, err)
			}
		})
	}
}
