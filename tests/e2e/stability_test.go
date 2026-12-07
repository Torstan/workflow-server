package e2e_test

import (
	"context"
	"syscall"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/anypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow"
	"workflowmvp/workflow/worker"
)

func TestE2EWorkerNodeFailureTakeover(t *testing.T) {
	for _, mode := range []string{"sigkill", "freeze_resume"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			sys := startLocalCluster(t, 20*time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			gate, wAFinished := make(chan struct{}), make(chan struct{}, 1)
			wA := startWorkerProcess(t, "wA", sys.WorkerGRPCAddr(0), gate, func() {
				select {
				case wAFinished <- struct{}{}:
				default:
				}
			})
			id, err := sys.WorkflowAt(0).Create(ctx, workflow.CreateRequest{
				Type: "e2e." + mode, Version: 1, MaxConcurrency: 1, Timeout: 45 * time.Second,
				Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/e2e.In"}, ResultTaskKey: "job",
				Tasks: []workflow.TaskDefinition{{Key: "job", Type: "e2e.work", Version: 1, MaxAttempts: 2}},
			})
			if err != nil {
				t.Fatal(err)
			}

			waitStepStatus(t, ctx, sys.WorkflowAt(0), id, "job", workflow.Running)
			if mode == "sigkill" {
				wA.Kill()
			} else {
				wA.Signal(t, syscall.SIGSTOP)
			}
			close(gate)

			startWorker(t, sys.WorkerGRPCAddr(1), 1, worker.Handler{
				TaskType: "e2e.work", TaskVersion: 1,
				Execute: func(_ context.Context, _ *pb.AssignedTask) (*anypb.Any, error) {
					return &anypb.Any{TypeUrl: "type.googleapis.com/e2e.Worker", Value: []byte("wB")}, nil
				},
			})
			res := waitTerminal(t, ctx, sys.WorkflowAt(1), id)
			if res.Status != workflow.Succeeded || string(res.Output.Data) != "wB" {
				t.Fatalf("%s takeover result=%+v, want SUCCEEDED by wB", mode, res)
			}
			if mode == "freeze_resume" {
				wA.Signal(t, syscall.SIGCONT)
				select {
				case <-wAFinished:
				case <-time.After(5 * time.Second):
					t.Fatal("resumed worker wA did not finish")
				}
				time.Sleep(300 * time.Millisecond)
				if after, err := sys.WorkflowAt(0).GetResult(ctx, id); err != nil || after.Status != workflow.Succeeded || string(after.Output.Data) != "wB" {
					t.Fatalf("resumed worker mutated terminal result: after=%+v err=%v", after, err)
				}
			}
		})
	}
}

func TestE2ESchedulerFailover(t *testing.T) {
	t.Parallel()
	sys := startLocalCluster(t, 15*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()

	s1Started := make(chan struct{}, 1)
	h := worker.Handler{
		TaskType: "e2e.work", TaskVersion: 1,
		Execute: func(hctx context.Context, task *pb.AssignedTask) (*anypb.Any, error) {
			if task.StepName == "s1" {
				select {
				case s1Started <- struct{}{}:
				default:
				}
				select {
				case <-time.After(50 * time.Millisecond):
				case <-hctx.Done():
					return nil, hctx.Err()
				}
			}
			return &anypb.Any{TypeUrl: "type.googleapis.com/e2e.Out", Value: []byte("ok")}, nil
		},
	}
	stopW0 := startWorker(t, sys.WorkerGRPCAddr(0), 4, h)
	startWorker(t, sys.WorkerGRPCAddr(1), 4, h)

	ids := make([]string, 4)
	for i := range ids {
		id, err := sys.WorkflowAt(i%2).Create(ctx, workflow.CreateRequest{
			Type: "e2e.failover", Version: 1, MaxConcurrency: 2, Timeout: 35 * time.Second,
			Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/e2e.In"},
			Tasks: []workflow.TaskDefinition{
				{Key: "s1", Type: "e2e.work", Version: 1, MaxAttempts: 3},
				{Key: "s2", Type: "e2e.work", Version: 1, DependsOn: []string{"s1"}, MaxAttempts: 3},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	select {
	case <-s1Started:
	case <-ctx.Done():
		t.Fatal("timed out waiting for s1")
	}
	sys.StopInstance(0)
	stopW0()

	for _, id := range ids {
		if res := waitTerminal(t, ctx, sys.WorkflowAt(1), id); res.Status != workflow.Succeeded {
			t.Fatalf("workflow %s status = %s, want SUCCEEDED", id, res.Status)
		}
	}
}
