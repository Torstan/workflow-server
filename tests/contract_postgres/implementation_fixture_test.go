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

	"github.com/jackc/pgx/v5"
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
	pg "workflowmvp/tests/internal/postgres"
	"workflowmvp/workflow"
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
	now     func(context.Context) (time.Time, error)
}

func newSingleScheduler(t *testing.T, ctx context.Context) (workflow.Service, api.WorkerEndpoint) {
	t.Helper()
	service, endpoint, _ := newSingleSchedulerWithClock(t, ctx)
	return service, endpoint
}

func newSingleSchedulerWithClock(t *testing.T, ctx context.Context) (workflow.Service, api.WorkerEndpoint, func(context.Context) (time.Time, error)) {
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
	now := func(ctx context.Context) (time.Time, error) {
		var ts time.Time
		err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&ts)
		return ts, err
	}
	return workflow.NewService(s), workerEndpoint{rpc: rpc, scheduler: s}, now
}

func twoStepRequest(serial bool) workflow.CreateRequest {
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
	return request
}

func newTwoStepWorkflow(t *testing.T, ctx context.Context, serial bool) twoStepFixture {
	t.Helper()
	service, worker, now := newSingleSchedulerWithClock(t, ctx)
	request := twoStepRequest(serial)
	id, err := service.Create(ctx, request)
	if err != nil || id == "" {
		t.Fatalf("create two-step workflow: id=%q err=%v", id, err)
	}
	return twoStepFixture{service: service, worker: worker, request: request, id: id, now: now}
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

func isDriverNoRows(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}

func createInvalidStepSpecWorkflow(ctx context.Context, service workflow.Service, taskType *string) (string, error) {
	req := twoStepRequest(false)
	if taskType == nil {
		req.Tasks = nil
	} else {
		req.Tasks = []workflow.TaskDefinition{{Key: "first", Type: *taskType, Version: 1}}
	}
	return service.Create(ctx, req)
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
				Callback: app.CallbackSpec{Kind: app.CallbackHTTP, Target: target},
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
	callback := app.CallbackSpec{Kind: app.CallbackGRPC, Target: target, Method: method, Insecure: true}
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
	a, b            pb.WorkerSchedulerClient
	drainA          func()
	workerStatus    func(context.Context, string) (time.Time, bool, error)
	now             func(context.Context) (time.Time, error)
	checkInvariants func(context.Context) error
}

func transportClients(t *testing.T, options ...grpc.ServerOption) transportFixture {
	t.Helper()
	pool := newPool(t)
	d := clientForPool(t, pool)
	a, drain := connectWorker(t, d.Schedulers[0], options...)
	b, _ := connectWorker(t, d.Schedulers[1])
	now := func(ctx context.Context) (time.Time, error) {
		var ts time.Time
		err := pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&ts)
		return ts, err
	}
	return transportFixture{
		Client: d, a: a, b: b, drainA: drain,
		workerStatus:    d.Schedulers[1].GetWorkerStatus,
		now:             now,
		checkInvariants: (&pbtFixture{pool: pool}).checkStorageInvariants,
	}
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

type claimRaceFixture struct {
	schedPool       *pgxpool.Pool
	adminPool       *pgxpool.Pool
	client          api.Client
	worker          api.WorkerEndpoint
	stopMaintenance func()
	id              string
}

func newClaimRaceFixture(t *testing.T, ctx context.Context) claimRaceFixture {
	t.Helper()
	adminPool := newPool(t)
	schema := adminPool.Config().ConnConfig.RuntimeParams["search_path"]
	cfg, err := pgxpool.ParseConfig(os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 1
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	schedPool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(schedPool.Close)

	d := pg.New(schedPool)
	stopOnce := sync.OnceFunc(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stopOnce)
	id, err := workflow.NewService(d.Schedulers[0]).Create(ctx, workflow.CreateRequest{
		Type: "claim-race", Version: 1, MaxConcurrency: 2, Timeout: time.Minute,
		Input:         workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Input", Data: []byte("seed")},
		ResultTaskKey: "C",
		Tasks: []workflow.TaskDefinition{
			{Key: "A", Type: "fetch_a", Version: 1, MaxAttempts: 1},
			{Key: "C", Type: "merge", Version: 1, DependsOn: []string{"A"}, MaxAttempts: 1},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rpc, _ := connectWorker(t, d.Schedulers[0])
	return claimRaceFixture{
		schedPool:       schedPool,
		adminPool:       adminPool,
		client:          d,
		worker:          workerEndpoint{rpc: rpc, scheduler: d.Schedulers[0]},
		stopMaintenance: stopOnce,
		id:              id,
	}
}

func (f claimRaceFixture) blockLeaseActivation(t *testing.T, ctx context.Context) func() {
	t.Helper()
	conn, err := f.adminPool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(ctx, `
		CREATE FUNCTION block_finite_lease() RETURNS trigger AS $$
		BEGIN
			PERFORM pg_advisory_xact_lock(999);
			RETURN NEW;
		END;
		$$ LANGUAGE plpgsql;
		CREATE TRIGGER test_block_finite_lease
		BEFORE UPDATE OF lease_expires_at ON task
		FOR EACH ROW
		WHEN (OLD.lease_expires_at = 'infinity' AND NEW.lease_expires_at IS NOT NULL AND isfinite(NEW.lease_expires_at))
		EXECUTE FUNCTION block_finite_lease();
		SELECT pg_advisory_lock(999);
	`); err != nil {
		conn.Release()
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock(999)")
			conn.Release()
		}
	}
	t.Cleanup(release)
	return release
}

func (f claimRaceFixture) waitLockWaiterCount(t *testing.T, ctx context.Context, want int) {
	t.Helper()
	eventually(t, func() bool {
		var count int
		err := f.adminPool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
			WHERE datname=current_database() AND state='active' AND wait_event_type='Lock' AND wait_event='advisory'`).Scan(&count)
		return err == nil && count >= want
	})
}

type reconcileRaceFixture struct {
	client     api.Client
	worker     api.WorkerEndpoint
	w1, w2     string
	lockW1     func() func()
	startMaint func()
}

func newReconcileRaceFixture(t *testing.T, ctx context.Context) reconcileRaceFixture {
	t.Helper()
	pool := newPool(t)
	s := scheduler.NewPostgres(pool)
	wf := workflow.NewService(s)
	createOne := func() string {
		id, err := wf.Create(ctx, workflow.CreateRequest{
			Type: "reconcile-race", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
			Input:         workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.Input"},
			ResultTaskKey: "step",
			Tasks:         []workflow.TaskDefinition{{Key: "step", Type: "work", Version: 1, MaxAttempts: 1}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	w1, w2 := createOne(), createOne()
	// Promote initial steps once before stopping maintenance so we can lock w1 before ReconcileWorkflows runs.
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- s.Run(runCtx, scheduler.RunConfig{PollInterval: 5 * time.Millisecond, ClaimBatch: 10}) }()
	stopped := false
	stopMaint := func() {
		if !stopped {
			stopped = true
			stop()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}
	}
	t.Cleanup(stopMaint)

	rpc, _ := connectWorker(t, s)
	endpoint := workerEndpoint{rpc: rpc, scheduler: s}
	client := workflowServiceClient{svc: wf}

	for _, id := range []string{w1, w2} {
		entered(t, ctx, client, id, "step", api.StepReady)
	}
	stopMaint()

	lockW1 := func() func() {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Exec(ctx, "SELECT id FROM workflow WHERE id=$1 FOR UPDATE", w1); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatal(err)
		}
		released := false
		release := func() {
			if !released {
				released = true
				_ = tx.Rollback(context.Background())
			}
		}
		t.Cleanup(release)
		return release
	}
	startMaint := func() {
		mCtx, mCancel := context.WithCancel(ctx)
		mDone := make(chan error, 1)
		go func() { mDone <- s.Run(mCtx, scheduler.RunConfig{PollInterval: 5 * time.Millisecond, ClaimBatch: 10}) }()
		t.Cleanup(func() {
			mCancel()
			if err := <-mDone; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		})
	}
	return reconcileRaceFixture{client: client, worker: endpoint, w1: w1, w2: w2, lockW1: lockW1, startMaint: startMaint}
}

type workflowServiceClient struct{ svc workflow.Service }

func (c workflowServiceClient) Submit(context.Context, api.SubmitRequest) (api.SubmitResponse, error) {
	return api.SubmitResponse{}, errors.New("unsupported")
}
func (c workflowServiceClient) GetWorkflow(ctx context.Context, id string) (api.WorkflowDetail, error) {
	d, err := c.svc.Detail(ctx, id)
	if err != nil {
		return api.WorkflowDetail{}, err
	}
	out := api.WorkflowDetail{ID: d.Info.ID, Status: api.WorkflowStatus(d.Info.Status), ErrorMessage: d.Info.ErrorMessage}
	for _, s := range d.Steps {
		out.Steps = append(out.Steps, api.StepInfo{
			Name: s.Name, Status: api.StepStatus(s.Status), Message: s.Message, StateChangedAtUnixMicro: s.StateChangedAtUnixMicro,
		})
	}
	return out, nil
}
func (c workflowServiceClient) GetResult(ctx context.Context, id string) (api.WorkflowResult, error) {
	r, err := c.svc.GetResult(ctx, id)
	return api.WorkflowResult{Status: api.WorkflowStatus(r.Status), Output: api.ProtoEnvelope{TypeURL: r.Output.TypeURL, Data: r.Output.Data}, ErrorMessage: r.ErrorMessage}, err
}
func (c workflowServiceClient) Cancel(ctx context.Context, id string) error {
	_, err := c.svc.Cancel(ctx, id)
	return err
}

type pbtStepSpec struct {
	Key, Type                 string
	Version, Priority, MaxAtt int
	DependsOn                 []string
	AllSettled                bool
}

type pbtDAGSpec struct {
	Priority, MaxConcurrency int
	Timeout                  time.Duration
	Input, Fallback          api.ProtoEnvelope
	ResultTaskKey            string
	Steps                    []pbtStepSpec
}

type pbtFixture struct {
	pool      *pgxpool.Pool
	clients   [2]api.Client
	endpoints [2]api.WorkerEndpoint
	wf        [2]workflow.Service
}

func newPBTFixture(t *testing.T) *pbtFixture {
	t.Helper()
	pool := newPool(t)
	d := clientForPool(t, pool)
	wf0, wf1 := workflow.NewService(d.Schedulers[0]), workflow.NewService(d.Schedulers[1])
	return &pbtFixture{pool: pool, clients: [2]api.Client{workflowServiceClient{wf0}, workflowServiceClient{wf1}},
		endpoints: workerEndpoints(t, d), wf: [2]workflow.Service{wf0, wf1}}
}

func (f *pbtFixture) createDAG(t *testing.T, ctx context.Context, schedIdx int, sp pbtDAGSpec) string {
	t.Helper()
	tasks := make([]workflow.TaskDefinition, len(sp.Steps))
	for i, s := range sp.Steps {
		p := workflow.JoinPolicyAllSucceeded
		if s.AllSettled {
			p = workflow.JoinPolicyAllSettled
		}
		tasks[i] = workflow.TaskDefinition{Key: s.Key, Type: s.Type, Version: s.Version, DependsOn: s.DependsOn,
			JoinPolicy: p, Priority: s.Priority, MaxAttempts: s.MaxAtt}
	}
	id, err := f.wf[schedIdx%2].Create(ctx, workflow.CreateRequest{
		Type: "pbt.random", Version: 1, Priority: sp.Priority, MaxConcurrency: sp.MaxConcurrency,
		Timeout: sp.Timeout, ResultTaskKey: sp.ResultTaskKey, Tasks: tasks,
		Input:    workflow.ProtoEnvelope{TypeURL: sp.Input.TypeURL, Data: sp.Input.Data},
		Fallback: workflow.ProtoEnvelope{TypeURL: sp.Fallback.TypeURL, Data: sp.Fallback.Data},
	})
	if err != nil {
		t.Fatalf("pbt createDAG: %v", err)
	}
	return id
}

// ageWorkerPrefix ages matching worker_session heartbeats and pending leases in global lock order.
func (f *pbtFixture) ageWorkerPrefix(ctx context.Context, ownerLike string, delta time.Duration) error {
	return pgx.BeginTxFunc(ctx, f.pool, pgx.TxOptions{}, func(tx pgx.Tx) error {
		us := delta.Microseconds()
		if _, err := tx.Exec(ctx, `UPDATE worker_session SET last_heartbeat_at=last_heartbeat_at-($2::bigint*interval '1 microsecond') WHERE instance_id LIKE $1`, ownerLike, us); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT id FROM workflow WHERE status='RUNNING' ORDER BY id FOR UPDATE`); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE task SET lease_expires_at=lease_expires_at-($2::bigint*interval '1 microsecond'),updated_at=updated_at-($2::bigint*interval '1 microsecond')
			WHERE lease_expires_at IS NOT NULL AND isfinite(lease_expires_at) AND lease_owner LIKE $1`, ownerLike, us)
		return err
	})
}

// checkStorageInvariants verifies 10 PostgreSQL conservation and DAG/D018 invariants in one REPEATABLE READ snapshot.
func (f *pbtFixture) checkStorageInvariants(ctx context.Context) error {
	checks := [][2]string{
		{"running_tasks_bounds", `SELECT count(*) FROM workflow WHERE running_tasks<0 OR running_tasks>max_concurrency`},
		{"running_tasks_conservation", `SELECT count(*) FROM (SELECT w.id FROM workflow w LEFT JOIN task t ON t.workflow_id=w.id
			GROUP BY w.id,w.running_tasks HAVING w.running_tasks<>count(t.id) FILTER (
			WHERE (t.status IN ('READY','WAITING') AND t.lease_expires_at IS NOT NULL) OR t.status='RUNNING')) b`},
		{"attempt_bounds", `SELECT count(*) FROM task WHERE attempt<0 OR attempt>max_attempts`},
		{"pending_lease_fields", `SELECT count(*) FROM task WHERE lease_expires_at IS NOT NULL AND (status NOT IN ('READY','WAITING') OR attempt>=max_attempts OR lease_owner IS NULL OR execution_id IS NULL)`},
		{"waiting_finite_lease", `SELECT count(*) FROM task WHERE status='WAITING' AND (lease_expires_at IS NULL OR NOT isfinite(lease_expires_at))`},
		{"running_lease_and_attempt", `SELECT count(*) FROM task WHERE status='RUNNING' AND (lease_expires_at IS NOT NULL OR attempt<1 OR lease_owner IS NULL OR execution_id IS NULL)`},
		{"terminal_wf_clean", `SELECT count(*) FROM workflow w WHERE w.status IN ('SUCCEEDED','FAILED','CANCELLED') AND (w.running_tasks<>0 OR EXISTS (SELECT 1 FROM task t WHERE t.workflow_id=w.id AND t.status NOT IN ('SUCCEEDED','FAILED','CANCELLED')))`},
		{"reporting_or_succeeded_settled", `SELECT count(*) FROM workflow w WHERE w.status IN ('REPORTING','SUCCEEDED') AND (w.running_tasks<>0 OR EXISTS (SELECT 1 FROM task t WHERE t.workflow_id=w.id AND t.status NOT IN ('SUCCEEDED','FAILED')))`},
		{"dag_join_policy", `SELECT count(*) FROM task t JOIN task_dependency d ON d.task_id=t.id JOIN task p ON p.id=d.depends_on_task_id
			WHERE t.status IN ('READY','WAITING','RUNNING','SUCCEEDED','FAILED') AND ((t.join_policy='ALL_SUCCEEDED' AND p.status<>'SUCCEEDED') OR (t.join_policy='ALL_SETTLED' AND p.status NOT IN ('SUCCEEDED','FAILED')))`},
		{"d018_failed_step_all_settled", `SELECT count(*) FROM task t JOIN workflow w ON w.id=t.workflow_id WHERE w.status IN ('RUNNING','REPORTING','SUCCEEDED') AND t.status='FAILED'
			AND (NOT EXISTS (SELECT 1 FROM task_dependency d WHERE d.depends_on_task_id=t.id) OR EXISTS (SELECT 1 FROM task_dependency d JOIN task c ON c.id=d.task_id WHERE d.depends_on_task_id=t.id AND c.join_policy<>'ALL_SETTLED'))`},
	}
	return pgx.BeginTxFunc(ctx, f.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		for _, c := range checks {
			var bad int
			if err := tx.QueryRow(ctx, c[1]).Scan(&bad); err != nil {
				return fmt.Errorf("invariant %s: %w", c[0], err)
			}
			if bad != 0 {
				return fmt.Errorf("storage invariant %q violated (%d rows)", c[0], bad)
			}
		}
		return nil
	})
}
