package scheduler

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	pb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow"
)

func TestCreateRejectsInvalidCommandsBeforeStore(t *testing.T) {
	type createCase struct {
		name   string
		mutate func(*workflow.CreateRequest)
	}
	cases := []createCase{
		{"non_positive_timeout", func(c *workflow.CreateRequest) { c.Timeout = 0 }},
		{"non_positive_max_concurrency", func(c *workflow.CreateRequest) { c.MaxConcurrency = 0 }},
		{"empty_tasks", func(c *workflow.CreateRequest) { c.Tasks = nil }},
		{"blank_task_type", func(c *workflow.CreateRequest) { c.Tasks[0].Type = "   " }},
		{"zero_task_version", func(c *workflow.CreateRequest) { c.Tasks[0].Version = 0 }},
		{"invalid_join_policy", func(c *workflow.CreateRequest) { c.Tasks[0].JoinPolicy = "ANY_OF" }},
		{"wf_type_too_long", func(c *workflow.CreateRequest) { c.Type = strings.Repeat("a", 65) }},
		{"result_task_key_too_long", func(c *workflow.CreateRequest) { c.ResultTaskKey = strings.Repeat("r", 129) }},
		{"task_key_too_long", func(c *workflow.CreateRequest) { c.Tasks[0].Key = strings.Repeat("k", 129) }},
		{"task_type_too_long", func(c *workflow.CreateRequest) { c.Tasks[0].Type = strings.Repeat("t", 65) }},
	}
	if math.MaxInt > math.MaxInt32 {
		over, under := int(int64(math.MaxInt32)+1), int(int64(math.MinInt32)-1)
		cases = append(cases,
			createCase{"wf_version_over", func(c *workflow.CreateRequest) { c.Version = over }},
			createCase{"wf_priority_under", func(c *workflow.CreateRequest) { c.Priority = under }},
			createCase{"max_concurrency_over", func(c *workflow.CreateRequest) { c.MaxConcurrency = over }},
			createCase{"task_version_over", func(c *workflow.CreateRequest) { c.Tasks[0].Version = over }},
			createCase{"task_max_attempts_over", func(c *workflow.CreateRequest) { c.Tasks[0].MaxAttempts = over }},
		)
	}

	s := &Scheduler{} // nil repo: validation must reject before touching PostgreSQL.
	for _, tc := range cases {
		cmd := workflow.CreateRequest{
			Type: "demo", Version: 1, MaxConcurrency: 1, Timeout: time.Second,
			Tasks: []workflow.TaskDefinition{{Key: "s0", Type: "work", Version: 1, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 3}},
		}
		tc.mutate(&cmd)
		if _, err := s.Create(context.Background(), cmd); !errors.Is(err, workflow.ErrInvalidWorkflow) {
			t.Errorf("%s: Create error = %v, want ErrInvalidWorkflow", tc.name, err)
		}
	}
	for _, cfg := range []RunConfig{{PollInterval: 0}, {PollInterval: -time.Millisecond}, {PollInterval: time.Second, WorkflowRetention: -time.Second}} {
		if err := s.Run(context.Background(), cfg); err == nil {
			t.Errorf("Run accepted invalid config %+v", cfg)
		}
	}
}

func TestWorkerRPCRejectsInvalidArgumentsBeforeStore(t *testing.T) {
	srv := &workerService{}
	ctx := context.Background()

	for _, req := range []*pb.PullTaskRequest{
		{TaskType: "tp", TaskVersion: 1},
		{InstanceId: "w", TaskVersion: 1},
		{InstanceId: "w", TaskType: "tp", TaskVersion: 0},
	} {
		if _, err := srv.PullTask(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("PullTask(%v) = %v, want InvalidArgument", req, err)
		}
	}
	for _, req := range []*pb.HeartbeatRequest{
		{},
		{InstanceId: "w", ActiveExecutionIds: []string{""}},
		{InstanceId: "w", ActiveExecutionIds: []string{"a", "a"}},
	} {
		if _, err := srv.Heartbeat(ctx, req); status.Code(err) != codes.InvalidArgument {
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
		if _, err := srv.ReportResult(ctx, req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("ReportResult(%v) = %v, want InvalidArgument", req, err)
		}
	}
}
