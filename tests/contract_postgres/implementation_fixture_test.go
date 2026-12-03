package contract_test

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"workflowmvp/business/app"
	"workflowmvp/business/demo"
	pb "workflowmvp/gen/workflow/worker"
	api "workflowmvp/tests/contract"
	"workflowmvp/workflow"
	pg "workflowmvp/workflow/integration/postgres"
	"workflowmvp/workflow/scheduler"
)

func newClient(t *testing.T) *pg.Driver {
	t.Helper()
	d := pg.New(newPool(t))
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	return d
}

func newWorkers(t *testing.T) (api.Client, [2]api.WorkerEndpoint) {
	t.Helper()
	d := newClient(t)
	var endpoints [2]api.WorkerEndpoint
	for i, s := range d.Schedulers {
		client, _ := connectWorker(t, s)
		endpoints[i] = workerEndpoint{rpc: client, scheduler: s}
	}
	return d, endpoints
}

func workflowQueryFixtures(t *testing.T) (func(int) *httptest.Server, api.WorkerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	wf := workflow.NewService(d.Schedulers[0])
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const inputType = "type.googleapis.com/demo.EnrichInput"
	id, err := wf.Create(ctx, workflow.CreateRequest{
		Type: "status-only", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: inputType},
		Tasks: []workflow.TaskDefinition{{Key: "work", Type: "status-only", Version: 1, InputTypeURL: inputType}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if cancelled, err := wf.Cancel(ctx, id); err != nil || !cancelled {
		t.Fatalf("cancel workflow without a result step: cancelled=%t, err=%v", cancelled, err)
	}
	client, _ := connectWorker(t, d.Schedulers[1])
	startHTTP := func(index int) *httptest.Server {
		business := app.New(workflow.NewService(d.Schedulers[index]))
		business.Register("demo.async", demo.AsyncBuilder{})
		handler := &app.HTTPServer{App: business, Watcher: app.NewCompletionWatcher(business, nil)}
		server := httptest.NewServer(handler.Handler())
		t.Cleanup(server.Close)
		return server
	}
	return startHTTP, workerEndpoint{rpc: client, scheduler: d.Schedulers[1]}, id
}

// workersWithPausableMaintenance keeps RPCs available while the maintenance drivers stop.
func workersWithPausableMaintenance(t *testing.T) (api.Client, [2]api.WorkerEndpoint, func(), func()) {
	t.Helper()
	pool := newPool(t)
	start := func() (*pg.Driver, func()) {
		d := pg.New(pool)
		stop := sync.OnceFunc(func() {
			if err := d.Close(); err != nil {
				t.Error(err)
			}
		})
		t.Cleanup(stop)
		return d, stop
	}
	d, stop := start()
	var endpoints [2]api.WorkerEndpoint
	for i, s := range d.Schedulers {
		client, _ := connectWorker(t, s)
		endpoints[i] = workerEndpoint{rpc: client, scheduler: s}
	}
	return d, endpoints, stop, func() { start() }
}

func connectWorker(t *testing.T, s *scheduler.Scheduler, opts ...grpc.ServerOption) (pb.WorkerSchedulerClient, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := scheduler.NewWorkerServer(s, opts...)
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
		if err := <-done; err != nil && err != grpc.ErrServerStopped {
			t.Error(err)
		}
	})
	// Advertise a finite trailer budget so the transport suite can exercise
	// a failed final status after a DATA frame has already been queued.
	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithMaxHeaderListSize(16<<10))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return pb.NewWorkerSchedulerClient(conn), server.GracefulStop
}

type workerEndpoint struct {
	rpc       pb.WorkerSchedulerClient
	scheduler *scheduler.Scheduler
}

func (e workerEndpoint) Pull(ctx context.Context, instance, taskType string, version int32) (*api.Assignment, error) {
	resp, err := e.rpc.PullTask(ctx, &pb.PullTaskRequest{InstanceId: instance, TaskType: taskType, TaskVersion: version})
	if err != nil || resp.GetTask() == nil {
		return nil, err
	}
	job := resp.Task
	return &api.Assignment{WorkflowID: job.WorkflowId, StepName: job.StepName, ExecutionID: job.ExecutionId,
		Input:             api.ProtoEnvelope{TypeURL: job.GetInput().GetTypeUrl(), Data: job.GetInput().GetValue()},
		WorkflowRemaining: time.Duration(job.WorkflowRemainingMs) * time.Millisecond}, nil
}

func (e workerEndpoint) Heartbeat(ctx context.Context, instance string, active ...string) ([]string, error) {
	resp, err := e.rpc.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: instance, ActiveExecutionIds: active})
	return resp.GetCancelExecutionIds(), err
}

func (e workerEndpoint) Report(ctx context.Context, instance string, work api.Assignment, result api.StepStatus, output *api.ProtoEnvelope, message string) error {
	req := &pb.CompleteRequest{InstanceId: instance, WorkflowId: work.WorkflowID, StepName: work.StepName, ExecutionId: work.ExecutionID, ErrorMessage: message}
	switch result {
	case api.StepSucceeded:
		req.Status = pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED
	case api.StepFailed:
		req.Status = pb.CompletionStatus_COMPLETION_STATUS_FAILED
	}
	if output != nil {
		req.Output = &anypb.Any{TypeUrl: output.TypeURL, Value: output.Data}
	}
	_, err := e.rpc.ReportResult(ctx, req)
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return api.ErrExecutionLost
	case codes.AlreadyExists:
		return api.ErrResultConflict
	default:
		return err
	}
}

func (e workerEndpoint) WorkerStatus(ctx context.Context, instance string) (time.Time, bool, error) {
	return e.scheduler.GetWorkerStatus(ctx, instance)
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	var token [8]byte
	if _, err := rand.Read(token[:]); err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("workflow_contract_%x", token)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	ddl, err := os.ReadFile("../../schema.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, string(ddl)); err != nil {
		t.Fatal(err)
	}
	return pool
}

// Transport tests hold a response at the real gRPC boundary and query shared
// instance status through the other scheduler.
type transportFixture struct {
	api.Client
	a, b         pb.WorkerSchedulerClient
	drainA       func()
	workerStatus func(context.Context, string) (time.Time, bool, error)
}

func transportClients(t *testing.T, options ...grpc.ServerOption) transportFixture {
	t.Helper()
	d := newClient(t)
	a, drain := connectWorker(t, d.Schedulers[0], options...)
	b, _ := connectWorker(t, d.Schedulers[1])
	return transportFixture{Client: d, a: a, b: b, drainA: drain, workerStatus: d.Schedulers[1].GetWorkerStatus}
}
