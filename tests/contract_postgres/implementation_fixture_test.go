package contract_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"workflowmvp/business/app"
	"workflowmvp/business/contract"
	"workflowmvp/business/demo"
	pb "workflowmvp/gen/workflow/worker"
	api "workflowmvp/tests/contract"
	"workflowmvp/workflow"
	pg "workflowmvp/workflow/integration/postgres"
	"workflowmvp/workflow/scheduler"
	"workflowmvp/workflow/worker"
)

func newClient(t *testing.T) *pg.Driver {
	t.Helper()
	return clientForPool(t, newPool(t))
}

func clientForPool(t *testing.T, pool *pgxpool.Pool) *pg.Driver {
	t.Helper()
	d := pg.New(pool)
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
	return d, workerEndpoints(t, d)
}

type twoStepFixture struct {
	service workflow.Service
	worker  api.WorkerEndpoint
	request workflow.CreateRequest
	id      string
}

func newTwoStepWorkflow(t *testing.T, ctx context.Context, serial bool) twoStepFixture {
	t.Helper()
	pool := newPool(t)
	s := scheduler.NewPostgres(pool)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.Run(runCtx, scheduler.RunConfig{PollInterval: 10 * time.Millisecond, ClaimBatch: 1}) }()
	t.Cleanup(func() {
		stop()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	})
	rpc, _ := connectWorker(t, s)
	service := workflow.NewService(s)

	const textType = "type.googleapis.com/google.protobuf.StringValue"
	request := workflow.CreateRequest{
		Type: "two-step", Version: 7, Priority: 11, MaxConcurrency: 2, Timeout: time.Minute,
		Input:         workflow.ProtoEnvelope{TypeURL: textType, Data: []byte("\x0a\x04seed")},
		Fallback:      workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.BoolValue", Data: []byte{8, 1}},
		ResultTaskKey: "second",
		Tasks: []workflow.TaskDefinition{
			{Key: "first", Type: "prepare", Version: 1, Priority: 3, MaxAttempts: 1},
			{Key: "second", Type: "publish", Version: 1, Priority: 5, MaxAttempts: 1},
		},
	}
	if serial {
		request.Tasks[1].DependsOn = []string{"first"}
	}
	id, err := service.Create(ctx, request)
	if err != nil || id == "" {
		t.Fatalf("create two-step workflow: id=%q err=%v", id, err)
	}
	return twoStepFixture{service: service, worker: workerEndpoint{rpc: rpc, scheduler: s}, request: request, id: id}
}

func (f twoStepFixture) terminalResult(t *testing.T, ctx context.Context) workflow.Result {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		r, err := f.service.GetResult(ctx, f.id)
		if err != nil {
			t.Fatal(err)
		}
		switch r.Status {
		case workflow.Succeeded, workflow.Failed, workflow.Cancelled:
			return r
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for workflow %s to finish: last status %s, %v", f.id, r.Status, ctx.Err())
		case <-tick.C:
		}
	}
}

func workerEndpoints(t *testing.T, d *pg.Driver) [2]api.WorkerEndpoint {
	t.Helper()
	var endpoints [2]api.WorkerEndpoint
	for i, s := range d.Schedulers {
		client, _ := connectWorker(t, s)
		endpoints[i] = workerEndpoint{rpc: client, scheduler: s}
	}
	return endpoints
}

type mergeSpec struct {
	allSettled     bool
	maxConcurrency int
	strictChildOnA bool
}

func mergeWorkflowInput() api.ProtoEnvelope {
	return api.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.WorkflowInput", Data: []byte("wf-seed")}
}

func mergeWorkflow(t *testing.T, ctx context.Context, spec mergeSpec) (api.Client, api.WorkerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	joinPolicy := workflow.JoinPolicyAllSucceeded
	if spec.allSettled {
		joinPolicy = workflow.JoinPolicyAllSettled
	}
	input := mergeWorkflowInput()
	tasks := []workflow.TaskDefinition{
		{Key: "A", Type: "fetch_a", Version: 1, MaxAttempts: 1},
		{Key: "B", Type: "fetch_b", Version: 1, MaxAttempts: 1},
		{Key: "C", Type: "merge", Version: 1, DependsOn: []string{"A", "B"}, JoinPolicy: joinPolicy, MaxAttempts: 1},
	}
	if spec.strictChildOnA {
		tasks = append(tasks, workflow.TaskDefinition{
			Key: "D", Type: "strict_d", Version: 1, DependsOn: []string{"A"}, JoinPolicy: workflow.JoinPolicyAllSucceeded, MaxAttempts: 1,
		})
	}
	id, err := workflow.NewService(d.Schedulers[0]).Create(ctx, workflow.CreateRequest{
		Type: "merge", Version: 1, MaxConcurrency: spec.maxConcurrency, Timeout: time.Minute,
		Input:         workflow.ProtoEnvelope{TypeURL: input.TypeURL, Data: input.Data},
		ResultTaskKey: "C",
		Tasks:         tasks,
	})
	if err != nil {
		t.Fatal(err)
	}
	rpc, _ := connectWorker(t, d.Schedulers[0])
	return d, workerEndpoint{rpc: rpc, scheduler: d.Schedulers[0]}, id
}

func createInvalidJoinPolicyWorkflow(t *testing.T, ctx context.Context, policy string) error {
	t.Helper()
	d := newClient(t)
	_, err := workflow.NewService(d.Schedulers[0]).Create(ctx, workflow.CreateRequest{
		Type: "invalid-join", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Input"},
		Tasks: []workflow.TaskDefinition{
			{Key: "A", Type: "fetch_a", Version: 1, JoinPolicy: workflow.JoinPolicy(policy)},
		},
	})
	return err
}

func createDependencyGraph(t *testing.T, ctx context.Context, dependencies [][]int) (api.Client, string, error) {
	t.Helper()
	d := newClient(t)
	const textType = "type.googleapis.com/google.protobuf.StringValue"
	request := workflow.CreateRequest{
		Type: "dependency-graph", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: textType},
	}
	for i, prerequisites := range dependencies {
		step := workflow.TaskDefinition{Key: fmt.Sprintf("step-%d", i), Type: "prepare", Version: 1}
		for _, prerequisite := range prerequisites {
			step.DependsOn = append(step.DependsOn, fmt.Sprintf("step-%d", prerequisite))
		}
		request.Tasks = append(request.Tasks, step)
	}
	id, err := workflow.NewService(d.Schedulers[0]).Create(ctx, request)
	return d, id, err
}

func isWorkflowNotFound(err error) bool {
	return errors.Is(err, workflow.ErrWorkflowNotFound)
}

func terminalFailureWorkflow(t *testing.T, ctx context.Context) (api.Client, [2]api.WorkerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	const textType = "type.googleapis.com/google.protobuf.StringValue"
	id, err := workflow.NewService(d.Schedulers[0]).Create(ctx, workflow.CreateRequest{
		Type: "terminal-siblings", Version: 1, MaxConcurrency: 3, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: textType}, ResultTaskKey: "failing",
		Tasks: []workflow.TaskDefinition{
			{Key: "completed", Type: "completed", Version: 1},
			{Key: "peer", Type: "peer", Version: 1},
			{Key: "failing", Type: "failing", Version: 1, DependsOn: []string{"completed"}, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return d, workerEndpoints(t, d), id
}

func workflowQueryFixtures(t *testing.T) (api.Client, func(int) *httptest.Server, api.WorkerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	wf := workflow.NewService(d.Schedulers[0])
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	const inputType = "type.googleapis.com/demo.EnrichInput"
	id, err := wf.Create(ctx, workflow.CreateRequest{
		Type: "status-only", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: inputType},
		Tasks: []workflow.TaskDefinition{{Key: "work", Type: "status-only", Version: 1}},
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
		handler := &app.HTTPServer{App: business}
		server := httptest.NewServer(handler.Handler())
		t.Cleanup(server.Close)
		return server
	}
	return d, startHTTP, workerEndpoint{rpc: client, scheduler: d.Schedulers[1]}, id
}

type workflowNotificationFixture struct {
	handler       http.Handler
	submit        func(context.Context, string) (string, error)
	cancel        func(context.Context, string) (bool, error)
	hasSubmission func(string) bool
	start         func()
	reads         func() int32
}

func newWorkflowNotificationFixture(t *testing.T) workflowNotificationFixture {
	t.Helper()
	service := &countedWorkflowReads{Service: workflow.NewService(scheduler.NewPostgres(newPool(t)))}
	business := app.New(service)
	business.Register("demo.async", demo.AsyncBuilder{})
	notifier := app.NewNotifier()
	t.Cleanup(notifier.Close)
	watcher := app.NewCompletionWatcher(business, notifier)
	watcher.Interval = 20 * time.Millisecond
	// The receiver intentionally fails an attempt to exercise retries.
	watcher.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	return workflowNotificationFixture{
		handler: (&app.HTTPServer{App: business}).Handler(),
		submit: func(ctx context.Context, target string) (string, error) {
			accepted, err := business.Submit(ctx, app.Request{
				Type:     "demo.async",
				Payload:  workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.EnrichInput"},
				Callback: contract.CallbackSpec{Kind: contract.CallbackHTTP, Target: target},
			})
			return accepted.WorkflowID, err
		},
		cancel: service.Cancel,
		hasSubmission: func(id string) bool {
			_, found := business.Submission(id)
			return found
		},
		start: func() {
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() {
				defer close(done)
				watcher.Run(ctx)
			}()
			t.Cleanup(func() {
				cancel()
				<-done
			})
		},
		reads: service.reads.Load,
	}
}

type countedWorkflowReads struct {
	workflow.Service
	reads atomic.Int32
}

func (s *countedWorkflowReads) Get(ctx context.Context, id string) (workflow.Info, error) {
	s.reads.Add(1)
	return s.Service.Get(ctx, id)
}

func (s *countedWorkflowReads) GetResult(ctx context.Context, id string) (workflow.Result, error) {
	s.reads.Add(1)
	return s.Service.GetResult(ctx, id)
}

func sendGRPCWorkflowNotification(ctx context.Context, target, method string, output *anypb.Any) error {
	notifier := app.NewNotifier()
	defer notifier.Close()
	callback := contract.CallbackSpec{Kind: contract.CallbackGRPC, Target: target, Method: method, Insecure: true}
	return notifier.Send(ctx, callback, "workflow-result", workflow.Result{
		Status: workflow.Succeeded,
		Output: workflow.ProtoEnvelope{TypeURL: output.GetTypeUrl(), Data: output.GetValue()},
	})
}

// Restore committed results from a database whose previous Scheduler deferred its report.
func restoredReportingWorkflows(t *testing.T, ctx context.Context) api.Client {
	t.Helper()
	pool := newPool(t)
	_, err := pool.Exec(ctx, `ALTER TABLE workflow ADD COLUMN IF NOT EXISTS report_next_at timestamptz;
		INSERT INTO workflow (id,workflow_type,workflow_version,status,input_type_url,input_data,
			result_type_url,result_data,fallback_type_url,fallback_data,deadline_at,report_next_at)
		SELECT id,'restore',1,'REPORTING','input','','result','saved','fallback','expired',
			now()+remaining,now()+interval '1 hour'
		FROM (VALUES ('ready',interval '1 day'),('expired',interval '-1 day'),('cancelled',interval '1 day')) AS w(id,remaining)`)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := scheduler.NewPostgres(pool).Cancel(ctx, "cancelled"); err != nil || !ok {
		t.Fatalf("cancel restored workflow: cancelled=%t, err=%v", ok, err)
	}
	return clientForPool(t, pool)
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
	return d, workerEndpoints(t, d), stop, func() { start() }
}

func serveWorker(t *testing.T, s *scheduler.Scheduler, opts ...grpc.ServerOption) (string, func()) {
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
	return listener.Addr().String(), server.GracefulStop
}

func connectWorker(t *testing.T, s *scheduler.Scheduler, opts ...grpc.ServerOption) (pb.WorkerSchedulerClient, func()) {
	t.Helper()
	address, drain := serveWorker(t, s, opts...)
	// Advertise a finite trailer budget so the transport suite can exercise
	// a failed final status after a DATA frame has already been queued.
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithMaxHeaderListSize(16<<10))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return pb.NewWorkerSchedulerClient(conn), drain
}

func receiptFixture(t *testing.T, intercept grpc.UnaryServerInterceptor) (api.Client, pb.WorkerSchedulerClient, string) {
	t.Helper()
	d := newClient(t)
	address, _ := serveWorker(t, d.Schedulers[0], grpc.UnaryInterceptor(intercept))
	second, _ := connectWorker(t, d.Schedulers[1])
	return d, second, address
}

func runReceiptWorker(ctx context.Context, address string) error {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	var calls atomic.Int32
	return worker.Run(ctx, pb.NewWorkerSchedulerClient(conn), 1, worker.Handler{
		TaskType: "retry", TaskVersion: 1,
		Execute: func(context.Context, *pb.AssignedTask) (*anypb.Any, error) {
			return nil, fmt.Errorf("receipt test handler call %d", calls.Add(1))
		},
	})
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
	var deps map[string]api.DependencyOutcome
	if len(job.GetDependencies()) > 0 {
		deps = make(map[string]api.DependencyOutcome, len(job.GetDependencies()))
		for key, outcome := range job.GetDependencies() {
			var st api.StepStatus
			switch outcome.GetStatus() {
			case pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED:
				st = api.StepSucceeded
			case pb.CompletionStatus_COMPLETION_STATUS_FAILED:
				st = api.StepFailed
			}
			dep := api.DependencyOutcome{Status: st, ErrorMessage: outcome.GetErrorMessage()}
			if outcome.GetOutput() != nil {
				dep.Output = &api.ProtoEnvelope{TypeURL: outcome.GetOutput().GetTypeUrl(), Data: outcome.GetOutput().GetValue()}
			}
			deps[key] = dep
		}
	}
	return &api.Assignment{WorkflowID: job.WorkflowId, StepName: job.StepName, ExecutionID: job.ExecutionId,
		WorkflowInput:     api.ProtoEnvelope{TypeURL: job.GetWorkflowInput().GetTypeUrl(), Data: job.GetWorkflowInput().GetValue()},
		Dependencies:      deps,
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

func crashSurvivor(t *testing.T) (api.Client, api.WorkerEndpoint, string) {
	t.Helper()
	pool := newPool(t)
	d := clientForPool(t, pool)
	rpc, _ := connectWorker(t, d.Schedulers[0])
	return d, workerEndpoint{rpc: rpc, scheduler: d.Schedulers[0]}, pool.Config().ConnConfig.RuntimeParams["search_path"]
}

// The parent owns the schema. This Scheduler must disappear without running cleanup.
func serveCrashScheduler(t *testing.T, listener net.Listener, schema string, option grpc.ServerOption) {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	driver := clientForPool(t, pool)
	if err := scheduler.NewWorkerServer(driver.Schedulers[0], option).Serve(listener); err != nil {
		t.Fatal(err)
	}
}
