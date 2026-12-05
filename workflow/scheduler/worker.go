package scheduler

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/scheduler/internal/store"
)

type workerService struct {
	pb.UnimplementedWorkerSchedulerServer
	repo *store.Postgres
}

// NewWorkerServer registers both the worker protocol and its transport events.
// The caller owns serving and shutting down the returned gRPC server.
// Unary interceptors must preserve request context values.
// Global recovery requires Scheduler.Run on at least one Scheduler sharing the database.
func NewWorkerServer(s *Scheduler, opts ...grpc.ServerOption) *grpc.Server {
	handler := &workerService{repo: s.repo}
	server := grpc.NewServer(append(opts, grpc.StatsHandler(handler))...)
	pb.RegisterWorkerSchedulerServer(server, handler)
	return server
}

type rpcKey struct{}

// grpc-go runs these unary server events and the handler in stream order.
type workerCall struct {
	received, sent                     time.Time
	instance, execution, sentExecution string
}

func (*workerService) TagRPC(ctx context.Context, rpc *stats.RPCTagInfo) context.Context {
	switch rpc.FullMethodName {
	case pb.WorkerScheduler_PullTask_FullMethodName, pb.WorkerScheduler_Heartbeat_FullMethodName:
		return context.WithValue(ctx, rpcKey{}, &workerCall{})
	default:
		return ctx
	}
}
func (*workerService) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (*workerService) HandleConn(context.Context, stats.ConnStats)                       {}

func (s *workerService) HandleRPC(ctx context.Context, event stats.RPCStats) {
	call, ok := ctx.Value(rpcKey{}).(*workerCall)
	if !ok {
		return
	}
	switch e := event.(type) {
	case *stats.InPayload:
		call.received = e.RecvTime
	case *stats.OutPayload:
		if response, ok := e.Payload.(*pb.PullTaskResponse); ok {
			call.sent = e.SentTime
			call.sentExecution = response.GetTask().GetExecutionId()
		}
	case *stats.End:
		if call.instance == "" {
			return
		}
		// The RPC context can already be cancelled. Record the send or release
		// only this reservation; the durable first-report deadline covers a crash.
		writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		var err error
		execution := call.execution
		if execution != "" && call.sentExecution != execution {
			// The outgoing message did not contain this reservation. An
			// interceptor can return an empty success after the grant.
			err = s.repo.ReleaseUnsent(writeCtx, call.instance, execution)
			execution = ""
		}
		if !call.sent.IsZero() && e.Error == nil {
			err = errors.Join(err, s.repo.FinishPull(writeCtx, call.instance, execution, call.received, call.sent))
		}
		if err != nil {
			slog.ErrorContext(writeCtx, "record pull transport outcome", "execution", call.execution, "err", err)
		}
	}
}

func requireWorkerCall(ctx context.Context) (*workerCall, error) {
	call, ok := ctx.Value(rpcKey{}).(*workerCall)
	if !ok {
		return nil, status.Error(codes.Internal, "worker transport context is missing")
	}
	return call, nil
}

func (s *workerService) PullTask(ctx context.Context, req *pb.PullTaskRequest) (*pb.PullTaskResponse, error) {
	if req.GetInstanceId() == "" || req.GetTaskType() == "" || req.GetTaskVersion() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "instance_id, task_type and a positive task_version are required")
	}
	call, err := requireWorkerCall(ctx)
	if err != nil {
		return nil, err
	}
	task, err := s.repo.ClaimTask(ctx, req, newID())
	if err != nil {
		return nil, workerRPCError(ctx, err)
	}
	call.instance, call.execution = req.InstanceId, task.GetExecutionId()
	return &pb.PullTaskResponse{Task: task}, nil
}

func (s *workerService) Heartbeat(ctx context.Context, req *pb.HeartbeatRequest) (*pb.HeartbeatResponse, error) {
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
	call, err := requireWorkerCall(ctx)
	if err != nil {
		return nil, err
	}
	cancelled, err := s.repo.Heartbeat(ctx, req, call.received)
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
