package scheduler

import (
	"context"
	"math"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/internal/model"
)

func TestCreateRejectsInvalidCommandsBeforeStore(t *testing.T) {
	base := func() CreateCommand {
		return CreateCommand{
			Type:           "demo",
			Version:        1,
			MaxConcurrency: 1,
			Timeout:        time.Second,
			Tasks: []TaskDefinition{{
				Key:         "step-a",
				Type:        "work",
				Version:     1,
				JoinPolicy:  model.JoinPolicyAllSucceeded,
				MaxAttempts: 3,
			}},
		}
	}

	cases := []struct {
		name   string
		mutate func(*CreateCommand)
	}{
		{"non_positive_timeout", func(c *CreateCommand) { c.Timeout = 0 }},
		{"non_positive_max_concurrency", func(c *CreateCommand) { c.MaxConcurrency = 0 }},
		{"empty_tasks", func(c *CreateCommand) { c.Tasks = nil }},
		{"empty_task_type", func(c *CreateCommand) { c.Tasks[0].Type = "" }},
		{"blank_task_type", func(c *CreateCommand) { c.Tasks[0].Type = "   " }},
		{"zero_task_version", func(c *CreateCommand) { c.Tasks[0].Version = 0 }},
		{"negative_task_version", func(c *CreateCommand) { c.Tasks[0].Version = -1 }},
		{"invalid_join_policy", func(c *CreateCommand) { c.Tasks[0].JoinPolicy = "ANY_OF" }},
	}
	if math.MaxInt > math.MaxInt32 {
		overInt32 := int(int64(math.MaxInt32) + 1)
		underInt32 := int(int64(math.MinInt32) - 1)
		cases = append(cases,
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"workflow_version_above_int32", func(c *CreateCommand) { c.Version = overInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"workflow_version_below_int32", func(c *CreateCommand) { c.Version = underInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"workflow_priority_above_int32", func(c *CreateCommand) { c.Priority = overInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"workflow_priority_below_int32", func(c *CreateCommand) { c.Priority = underInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"max_concurrency_above_int32", func(c *CreateCommand) { c.MaxConcurrency = overInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"task_version_above_int32", func(c *CreateCommand) { c.Tasks[0].Version = overInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"task_priority_above_int32", func(c *CreateCommand) { c.Tasks[0].Priority = overInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"task_priority_below_int32", func(c *CreateCommand) { c.Tasks[0].Priority = underInt32 }},
			struct {
				name   string
				mutate func(*CreateCommand)
			}{"task_max_attempts_above_int32", func(c *CreateCommand) { c.Tasks[0].MaxAttempts = overInt32 }},
		)
	}

	s := &Scheduler{} // nil repo: validation must reject before touching PostgreSQL.
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cmd := base()
			tc.mutate(&cmd)
			if _, err := s.Create(context.Background(), cmd); err == nil {
				t.Fatal("Create accepted invalid command, want validation error")
			}
		})
	}
}

func TestWorkerRPCRejectsInvalidArgumentsBeforeStore(t *testing.T) {
	svc := &workerService{} // nil repo: invalid RPCs must be rejected before touching storage.
	pullCtx := svc.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: pb.WorkerScheduler_PullTask_FullMethodName})
	hbCtx := svc.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: pb.WorkerScheduler_Heartbeat_FullMethodName})

	for _, req := range []*pb.PullTaskRequest{
		{InstanceId: "", TaskType: "tp", TaskVersion: 1},
		{InstanceId: "w", TaskType: "", TaskVersion: 1},
		{InstanceId: "w", TaskType: "tp", TaskVersion: 0},
		{InstanceId: "w", TaskType: "tp", TaskVersion: -1},
	} {
		if _, err := svc.PullTask(pullCtx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("PullTask(%v) = %v, want InvalidArgument", req, err)
		}
	}

	for _, req := range []*pb.HeartbeatRequest{
		{InstanceId: ""},
		{InstanceId: "w", ActiveExecutionIds: []string{""}},
		{InstanceId: "w", ActiveExecutionIds: []string{"a", "a"}},
	} {
		if _, err := svc.Heartbeat(hbCtx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("Heartbeat(%v) = %v, want InvalidArgument", req, err)
		}
	}

	for _, req := range []*pb.CompleteRequest{
		{InstanceId: "", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_UNSPECIFIED},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, ErrorMessage: "msg"},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, Output: &anypb.Any{Value: []byte("v")}},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_FAILED, Output: &anypb.Any{TypeUrl: "type.googleapis.com/x"}},
	} {
		if _, err := svc.ReportResult(context.Background(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ReportResult(%v) = %v, want InvalidArgument", req, err)
		}
	}
}
