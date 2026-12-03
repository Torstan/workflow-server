package contract_test

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "workflowmvp/gen/workflow/worker"
	api "workflowmvp/tests/contract"
)

const crashSchemaEnv = "WORKFLOW_TEST_EXIT_BEFORE_PULL_SEND_SCHEMA"
const exitBeforeSend = 72

func TestSchedulerExitBeforePullResponse(t *testing.T) {
	if schema := os.Getenv(crashSchemaEnv); schema != "" {
		runSchedulerUntilGrant(t, schema)
		return
	}
	t.Parallel()
	client, survivor, schema := crashSurvivor(t)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	id := submit(t, ctx, client, "contract.parallel")
	ready := entered(t, ctx, client, id, "missing", api.StepReady)
	active := pull(t, ctx, survivor, "A", "peer")
	if revoked, err := survivor.Heartbeat(ctx, "A", active.ExecutionID); err != nil || len(revoked) != 0 {
		t.Fatalf("confirm A's running step: cancelled %v, err %v", revoked, err)
	}
	old, started := pullFromExitingScheduler(t, ctx, schema, id)
	if got := entered(t, ctx, client, id, "missing", api.StepReady); got != ready {
		t.Fatalf("unsent assignment changed READY entry time from %d to %d", ready, got)
	}

	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	observedReservation := false
	var replacement *api.Assignment
	for replacement == nil {
		if revoked, err := survivor.Heartbeat(ctx, "A", active.ExecutionID); err != nil || len(revoked) != 0 {
			t.Fatalf("heartbeat for A's other execution: cancelled %v, err %v", revoked, err)
		}
		work, err := survivor.Pull(ctx, "B", "missing", 1)
		if err != nil {
			t.Fatal(err)
		}
		// The server could not reserve the step before the client issued its request.
		if time.Since(started) < 20*time.Second {
			if work != nil {
				t.Fatalf("B received the unsent grant before its first-report deadline: %+v", work)
			}
			observedReservation = true
		}
		if work != nil {
			replacement = work
			break
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if !observedReservation || replacement.WorkflowID != id || replacement.StepName != "missing" ||
		replacement.ExecutionID == "" || replacement.ExecutionID == old.ExecutionID {
		t.Fatalf("B's takeover: observed reservation=%t, previous=%+v, new=%+v", observedReservation, old, replacement)
	}
	if err := survivor.Report(ctx, "A", old, api.StepSucceeded, nil, ""); !errors.Is(err, api.ErrExecutionLost) {
		t.Fatalf("late result for unsent execution: %v", err)
	}
	if err := survivor.Report(ctx, "B", *replacement, api.StepSucceeded, nil, ""); err != nil {
		t.Fatal(err)
	}
	entered(t, ctx, client, id, "missing", api.StepSucceeded)
}

func pullFromExitingScheduler(t *testing.T, ctx context.Context, schema, workflowID string) (api.Assignment, time.Time) {
	t.Helper()
	childCtx, stop := context.WithCancel(ctx)
	defer stop()
	cmd := exec.CommandContext(childCtx, os.Args[0], "-test.run=^"+t.Name()+"$")
	cmd.Env = append(os.Environ(), crashSchemaEnv+"="+schema)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stop()
		if cmd.ProcessState == nil {
			_ = cmd.Wait()
		}
		if t.Failed() {
			t.Logf("child Scheduler stderr: %s", &stderr)
		}
	}()
	events := bufio.NewReader(stdout)
	var address string
	if _, err := fmt.Fscanln(events, &address); err != nil {
		t.Fatalf("child Scheduler startup: %v", err)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	started := time.Now()
	resp, pullErr := pb.NewWorkerSchedulerClient(conn).PullTask(ctx, &pb.PullTaskRequest{
		InstanceId: "A", TaskType: "missing", TaskVersion: 1,
	})
	if pullErr == nil || resp.GetTask() != nil {
		t.Fatalf("A received a response from the exiting Scheduler: %v, %v", resp, pullErr)
	}
	var old api.Assignment
	if _, err := fmt.Fscanln(events, &old.WorkflowID, &old.StepName, &old.ExecutionID); err != nil {
		t.Fatalf("child exited without identifying its unsent grant: %v", err)
	}
	var exit *exec.ExitError
	if err := cmd.Wait(); !errors.As(err, &exit) || exit.ExitCode() != exitBeforeSend {
		t.Fatalf("child Scheduler termination: %v", err)
	}
	if old.WorkflowID != workflowID || old.StepName != "missing" || old.ExecutionID == "" {
		t.Fatalf("unexpected reserved assignment: %+v", old)
	}
	return old, started
}

func runSchedulerUntilGrant(t *testing.T, schema string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if _, err := fmt.Fprintln(os.Stdout, listener.Addr()); err != nil {
		t.Fatal(err)
	}
	crash := grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		response, err := handler(ctx, req)
		if err == nil && info.FullMethod == pb.WorkerScheduler_PullTask_FullMethodName {
			if task := response.(*pb.PullTaskResponse).GetTask(); task != nil {
				if _, err := fmt.Fprintln(os.Stdout, task.WorkflowId, task.StepName, task.ExecutionId); err != nil {
					return nil, err
				}
				os.Exit(exitBeforeSend)
			}
		}
		return response, err
	})
	serveCrashScheduler(t, listener, schema, crash)
}
