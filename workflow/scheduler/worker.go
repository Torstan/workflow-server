package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/scheduler/internal/store"
)

type workerService struct {
	pb.UnimplementedWorkerSchedulerServer
	repo *store.Postgres
}

// NewWorkerServer registers the worker protocol on a new gRPC server.
// The caller owns serving and shutting down the returned gRPC server.
// Global recovery requires Scheduler.Run on at least one Scheduler sharing the database.
func NewWorkerServer(s *Scheduler, opts ...grpc.ServerOption) *grpc.Server {
	server := grpc.NewServer(opts...)
	pb.RegisterWorkerSchedulerServer(server, &workerService{repo: s.repo})
	return server
}

func (s *workerService) PullTask(ctx context.Context, req *pb.PullTaskRequest) (*pb.PullTaskResponse, error) {
	receivedAt := time.Now()
	if req.GetInstanceId() == "" || req.GetTaskType() == "" || req.GetTaskVersion() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "instance_id, task_type and a positive task_version are required")
	}
	task, err := s.repo.ClaimTask(ctx, req, newID(), receivedAt)
	if err != nil {
		return nil, workerRPCError(ctx, err)
	}
	return &pb.PullTaskResponse{Task: task}, nil
}

func (s *workerService) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
	receivedAt := time.Now()
	if req.GetInstanceId() == "" {
		return nil, status.Error(codes.InvalidArgument, "instance_id is required")
	}
	seen := make(map[string]bool, len(req.ActiveExecutionIds))
	for _, id := range req.ActiveExecutionIds {
		if id == "" || seen[id] {
			return nil, status.Error(codes.InvalidArgument, "active_execution_ids must be nonempty and distinct")
		}
		seen[id] = true
	}
	cancelled, err := s.repo.Heartbeat(ctx, req, receivedAt)
	if err != nil {
		return nil, workerRPCError(ctx, err)
	}
	return &pb.HeartbeatResponse{CancelExecutionIds: cancelled}, nil
}

func (s *workerService) ReportResult(ctx context.Context, req *pb.CompleteRequest) (*emptypb.Empty, error) {
	if req.GetInstanceId() == "" || req.GetExecutionId() == "" || req.GetWorkflowId() == "" || req.GetStepName() == "" {
		return nil, status.Error(codes.InvalidArgument, "instance_id, execution_id, workflow_id and step_name are required")
	}
	switch req.Status {
	case pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED:
		if req.ErrorMessage != "" || (req.Output != nil && req.Output.TypeUrl == "") {
			return nil, status.Error(codes.InvalidArgument, "invalid success result")
		}
	case pb.CompletionStatus_COMPLETION_STATUS_FAILED:
		if req.Output != nil {
			return nil, status.Error(codes.InvalidArgument, "failed result cannot carry output")
		}
	default:
		return nil, status.Error(codes.InvalidArgument, "status must be SUCCEEDED or FAILED")
	}
	if err := s.repo.FinishExecution(ctx, req); err != nil {
		return nil, workerRPCError(ctx, err)
	}
	return &emptypb.Empty{}, nil
}

func workerRPCError(ctx context.Context, err error) error {
	switch {
	case errors.Is(err, store.ErrLeaseLost):
		return status.Error(codes.FailedPrecondition, store.ErrLeaseLost.Error())
	case errors.Is(err, store.ErrResultConflict):
		return status.Error(codes.AlreadyExists, store.ErrResultConflict.Error())
	case onlyContextError(ctx, err, context.Canceled):
		return status.FromContextError(context.Canceled).Err()
	case onlyContextError(ctx, err, context.DeadlineExceeded):
		return status.FromContextError(context.DeadlineExceeded).Err()
	default:
		slog.ErrorContext(ctx, "worker request failed", "err", err)
		return status.Error(codes.Unavailable, "scheduler storage unavailable")
	}
}

// GetWorkerStatus returns the last accepted request's receive time and current
// liveness from the shared database. Unknown instances have a zero receive time.
func (s *Scheduler) GetWorkerStatus(ctx context.Context, instanceID string) (time.Time, bool, error) {
	return s.repo.GetWorkerStatus(ctx, instanceID)
}
