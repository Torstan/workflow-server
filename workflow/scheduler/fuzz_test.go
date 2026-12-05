package scheduler

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/internal/model"
)

func FuzzWorkerRPCValidation(f *testing.F) {
	f.Add("", "", int32(0), "id1", "id1", "wf", "step", "exec", int32(0), "", "err", false)
	f.Add("inst", "tp", int32(-1), "", "x", "", "step", "exec", int32(1), "", "msg", true)
	f.Add("inst", "tp", int32(1), "a", "a", "wf", "step", "exec", int32(2), "type.googleapis.com/x", "", true)

	f.Fuzz(func(t *testing.T, inst, taskType string, ver int32, id1, id2, wfID, step, execID string, st int32, typeURL, msg string, hasOut bool) {
		svc := &workerService{} // nil repo: invalid RPCs must be rejected before touching storage.

		// PullTask invalid boundary
		if inst == "" || taskType == "" || ver <= 0 {
			ctx := svc.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: pb.WorkerScheduler_PullTask_FullMethodName})
			_, err := svc.PullTask(ctx, &pb.PullTaskRequest{InstanceId: inst, TaskType: taskType, TaskVersion: ver})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("invalid PullTask(%q,%q,%d) returned %v, want InvalidArgument", inst, taskType, ver, err)
			}
		}

		// Heartbeat invalid boundary
		if inst == "" || id1 == "" || id2 == "" || id1 == id2 {
			ctx := svc.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: pb.WorkerScheduler_Heartbeat_FullMethodName})
			_, err := svc.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: inst, ActiveExecutionIds: []string{id1, id2}})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("invalid Heartbeat(%q,[%q,%q]) returned %v, want InvalidArgument", inst, id1, id2, err)
			}
		}

		// ReportResult invalid boundary
		var out *anypb.Any
		if hasOut {
			out = &anypb.Any{TypeUrl: typeURL, Value: []byte("v")}
		}
		cs := pb.CompletionStatus(st)
		invalidReport := inst == "" || execID == "" || wfID == "" || step == "" ||
			(cs != pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED && cs != pb.CompletionStatus_COMPLETION_STATUS_FAILED) ||
			(cs == pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED && (msg != "" || (hasOut && typeURL == ""))) ||
			(cs == pb.CompletionStatus_COMPLETION_STATUS_FAILED && hasOut)
		if invalidReport {
			_, err := svc.ReportResult(context.Background(), &pb.CompleteRequest{
				InstanceId: inst, WorkflowId: wfID, StepName: step, ExecutionId: execID,
				Status: cs, Output: out, ErrorMessage: msg,
			})
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("invalid ReportResult returned %v, want InvalidArgument", err)
			}
		}
	})
}

func FuzzSchedulerCreateValidation(f *testing.F) {
	f.Add(int64(0), int64(0), int64(0), int64(0), "tp", int64(1), int64(0), int64(1), "ALL_SUCCEEDED")
	f.Add(int64(1), int64(0), int64(math.MaxInt32)+1, int64(time.Second), "tp", int64(1), int64(0), int64(1), "")
	f.Add(int64(math.MinInt32)-1, int64(0), int64(1), int64(time.Second), " ", int64(0), int64(math.MaxInt32)+1, int64(math.MaxInt32)+1, "BAD")

	f.Fuzz(func(t *testing.T, wfVer, wfPrio, maxConc, timeoutNS int64, taskType string, taskVer, taskPrio, maxAtt int64, joinPolicy string) {
		s := &Scheduler{} // nil repo: every invalid input must be rejected before store call.
		invalid := timeoutNS <= 0 || maxConc <= 0 || maxConc > math.MaxInt32 ||
			wfVer < math.MinInt32 || wfVer > math.MaxInt32 ||
			wfPrio < math.MinInt32 || wfPrio > math.MaxInt32 ||
			strings.TrimSpace(taskType) == "" ||
			taskVer < 1 || taskVer > math.MaxInt32 ||
			taskPrio < math.MinInt32 || taskPrio > math.MaxInt32 ||
			maxAtt > math.MaxInt32 ||
			(joinPolicy != "" && joinPolicy != string(model.JoinPolicyAllSucceeded) && joinPolicy != string(model.JoinPolicyAllSettled))
		if !invalid {
			return
		}
		_, err := s.Create(context.Background(), CreateCommand{
			Type: "fuzz", Version: int(wfVer), Priority: int(wfPrio), MaxConcurrency: int(maxConc),
			Timeout: time.Duration(timeoutNS),
			Tasks: []TaskDefinition{{
				Key: "s0", Type: taskType, Version: int(taskVer), Priority: int(taskPrio),
				MaxAttempts: int(maxAtt), JoinPolicy: model.JoinPolicy(joinPolicy),
			}},
		})
		if err == nil {
			t.Fatalf("Create accepted invalid command (wfVer=%d maxConc=%d timeout=%d taskType=%q taskVer=%d maxAtt=%d policy=%q)",
				wfVer, maxConc, timeoutNS, taskType, taskVer, maxAtt, joinPolicy)
		}
	})
}
