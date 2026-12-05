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
	type createCase struct {
		name   string
		mutate func(*CreateCommand)
	}
	cases := []createCase{
		{"non_positive_timeout", func(c *CreateCommand) { c.Timeout = 0 }},
		{"non_positive_max_concurrency", func(c *CreateCommand) { c.MaxConcurrency = 0 }},
		{"empty_tasks", func(c *CreateCommand) { c.Tasks = nil }},
		{"blank_task_type", func(c *CreateCommand) { c.Tasks[0].Type = "   " }},
		{"zero_task_version", func(c *CreateCommand) { c.Tasks[0].Version = 0 }},
		{"invalid_join_policy", func(c *CreateCommand) { c.Tasks[0].JoinPolicy = "ANY_OF" }},
	}
	if math.MaxInt > math.MaxInt32 {
		over, under := int(int64(math.MaxInt32)+1), int(int64(math.MinInt32)-1)
		cases = append(cases,
			createCase{"wf_version_over", func(c *CreateCommand) { c.Version = over }},
			createCase{"wf_version_under", func(c *CreateCommand) { c.Version = under }},
			createCase{"wf_priority_over", func(c *CreateCommand) { c.Priority = over }},
			createCase{"wf_priority_under", func(c *CreateCommand) { c.Priority = under }},
			createCase{"max_concurrency_over", func(c *CreateCommand) { c.MaxConcurrency = over }},
			createCase{"task_version_over", func(c *CreateCommand) { c.Tasks[0].Version = over }},
			createCase{"task_priority_over", func(c *CreateCommand) { c.Tasks[0].Priority = over }},
			createCase{"task_priority_under", func(c *CreateCommand) { c.Tasks[0].Priority = under }},
			createCase{"task_max_attempts_over", func(c *CreateCommand) { c.Tasks[0].MaxAttempts = over }},
		)
	}

	s := &Scheduler{} // nil repo: validation must reject before touching PostgreSQL.
	for _, tc := range cases {
		cmd := CreateCommand{
			Type: "demo", Version: 1, MaxConcurrency: 1, Timeout: time.Second,
			Tasks: []TaskDefinition{{Key: "s0", Type: "work", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 3}},
		}
		tc.mutate(&cmd)
		if _, err := s.Create(context.Background(), cmd); err == nil {
			t.Errorf("%s: Create accepted invalid command", tc.name)
		}
	}
}

func TestWorkerRPCRejectsInvalidArgumentsBeforeStore(t *testing.T) {
	svc := &workerService{}
	pullCtx := svc.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: pb.WorkerScheduler_PullTask_FullMethodName})
	hbCtx := svc.TagRPC(context.Background(), &stats.RPCTagInfo{FullMethodName: pb.WorkerScheduler_Heartbeat_FullMethodName})

	for _, req := range []*pb.PullTaskRequest{
		{TaskType: "tp", TaskVersion: 1},
		{InstanceId: "w", TaskVersion: 1},
		{InstanceId: "w", TaskType: "tp", TaskVersion: 0},
	} {
		if _, err := svc.PullTask(pullCtx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("PullTask(%v) = %v, want InvalidArgument", req, err)
		}
	}
	for _, req := range []*pb.HeartbeatRequest{
		{},
		{InstanceId: "w", ActiveExecutionIds: []string{""}},
		{InstanceId: "w", ActiveExecutionIds: []string{"a", "a"}},
	} {
		if _, err := svc.Heartbeat(hbCtx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("Heartbeat(%v) = %v, want InvalidArgument", req, err)
		}
	}
	for _, req := range []*pb.CompleteRequest{
		{WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e"},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, ErrorMessage: "msg"},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED, Output: &anypb.Any{Value: []byte("v")}},
		{InstanceId: "i", WorkflowId: "w", StepName: "s", ExecutionId: "e", Status: pb.CompletionStatus_COMPLETION_STATUS_FAILED, Output: &anypb.Any{TypeUrl: "type.googleapis.com/x"}},
	} {
		if _, err := svc.ReportResult(context.Background(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ReportResult(%v) = %v, want InvalidArgument", req, err)
		}
	}
}
