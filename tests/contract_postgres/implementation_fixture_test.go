package contract_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"sync"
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
	pg "workflowmvp/tests/internal/postgres"
	"workflowmvp/tests/pgtest"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

var (
	errExecutionLost  = errors.New("execution no longer owns this step")
	errResultConflict = errors.New("a different result was already accepted")
)

type depOutcome struct {
	Status       workflow.Status
	Output       *workflow.ProtoEnvelope
	ErrorMessage string
}

type assignment struct {
	WorkflowID, StepName, ExecutionID string
	WorkflowInput                     workflow.ProtoEnvelope
	Dependencies                      map[string]depOutcome
	WorkflowRemaining                 time.Duration
}

type workerEndpoint struct {
	rpc       pb.WorkerSchedulerClient
	scheduler *scheduler.Scheduler
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	return pgtest.NewPool(t, "workflow_contract", "../../schema.sql")
}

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

func newWorkers(t *testing.T) (*pg.Driver, [2]workerEndpoint) {
	t.Helper()
	d := newClient(t)
	return d, workerEndpoints(t, d)
}

func workerEndpoints(t *testing.T, d *pg.Driver) [2]workerEndpoint {
	t.Helper()
	var endpoints [2]workerEndpoint
	for i, s := range d.Schedulers {
		client, _ := connectWorker(t, s)
		endpoints[i] = workerEndpoint{rpc: client, scheduler: s}
	}
	return endpoints
}

func (e workerEndpoint) Pull(ctx context.Context, instance, taskType string, version int32) (*assignment, error) {
	resp, err := e.rpc.PullTask(ctx, &pb.PullTaskRequest{InstanceId: instance, TaskType: taskType, TaskVersion: version})
	if err != nil || resp.GetTask() == nil {
		return nil, err
	}
	job := resp.Task
	var deps map[string]depOutcome
	if len(job.GetDependencies()) > 0 {
		deps = make(map[string]depOutcome, len(job.GetDependencies()))
		for key, outcome := range job.GetDependencies() {
			var st workflow.Status
			switch outcome.GetStatus() {
			case pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED:
				st = workflow.Succeeded
			case pb.CompletionStatus_COMPLETION_STATUS_FAILED:
				st = workflow.Failed
			}
			dep := depOutcome{Status: st, ErrorMessage: outcome.GetErrorMessage()}
			if outcome.GetOutput() != nil {
				dep.Output = &workflow.ProtoEnvelope{TypeURL: outcome.GetOutput().GetTypeUrl(), Data: outcome.GetOutput().GetValue()}
			}
			deps[key] = dep
		}
	}
	return &assignment{
		WorkflowID: job.WorkflowId, StepName: job.StepName, ExecutionID: job.ExecutionId,
		WorkflowInput:     workflow.ProtoEnvelope{TypeURL: job.GetWorkflowInput().GetTypeUrl(), Data: job.GetWorkflowInput().GetValue()},
		Dependencies:      deps,
		WorkflowRemaining: time.Duration(job.WorkflowRemainingMs) * time.Millisecond,
	}, nil
}

func (e workerEndpoint) Heartbeat(ctx context.Context, instance string, active ...string) ([]string, error) {
	resp, err := e.rpc.Heartbeat(ctx, &pb.HeartbeatRequest{InstanceId: instance, ActiveExecutionIds: active})
	return resp.GetCancelExecutionIds(), err
}

func (e workerEndpoint) Report(ctx context.Context, instance string, work assignment, result workflow.Status, output *workflow.ProtoEnvelope, message string) error {
	req := &pb.CompleteRequest{InstanceId: instance, WorkflowId: work.WorkflowID, StepName: work.StepName, ExecutionId: work.ExecutionID, ErrorMessage: message}
	switch result {
	case workflow.Succeeded:
		req.Status = pb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED
	case workflow.Failed:
		req.Status = pb.CompletionStatus_COMPLETION_STATUS_FAILED
	}
	if output != nil {
		req.Output = &anypb.Any{TypeUrl: output.TypeURL, Value: output.Data}
	}
	_, err := e.rpc.ReportResult(ctx, req)
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return errExecutionLost
	case codes.AlreadyExists:
		return errResultConflict
	default:
		return err
	}
}

func (e workerEndpoint) WorkerStatus(ctx context.Context, instance string) (time.Time, bool, error) {
	return e.scheduler.GetWorkerStatus(ctx, instance)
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

type mergeSpec struct {
	allSettled     bool
	maxConcurrency int
	strictChildOnA bool
}

func mergeWorkflowInput() workflow.ProtoEnvelope {
	return workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/unregistered.WorkflowInput", Data: []byte("wf-seed")}
}

func mergeWorkflow(t *testing.T, ctx context.Context, spec mergeSpec) (*pg.Driver, workerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	joinPolicy := workflow.JoinPolicyAllSucceeded
	if spec.allSettled {
		joinPolicy = workflow.JoinPolicyAllSettled
	}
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
	id, err := d.Workflow.Create(ctx, workflow.CreateRequest{
		Type: "merge", Version: 1, MaxConcurrency: spec.maxConcurrency, Timeout: time.Minute,
		Input: mergeWorkflowInput(), ResultTaskKey: "C", Tasks: tasks,
	})
	if err != nil {
		t.Fatal(err)
	}
	rpc, _ := connectWorker(t, d.Schedulers[0])
	return d, workerEndpoint{rpc: rpc, scheduler: d.Schedulers[0]}, id
}

func createDependencyGraph(t *testing.T, ctx context.Context, dependencies [][]int) (*pg.Driver, string, error) {
	t.Helper()
	d := newClient(t)
	request := workflow.CreateRequest{
		Type: "dependency-graph", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"},
	}
	for i, prerequisites := range dependencies {
		step := workflow.TaskDefinition{Key: fmt.Sprintf("step-%d", i), Type: "prepare", Version: 1}
		for _, prerequisite := range prerequisites {
			step.DependsOn = append(step.DependsOn, fmt.Sprintf("step-%d", prerequisite))
		}
		request.Tasks = append(request.Tasks, step)
	}
	id, err := d.Workflow.Create(ctx, request)
	return d, id, err
}

func terminalFailureWorkflow(t *testing.T, ctx context.Context) (*pg.Driver, [2]workerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	id, err := d.Workflow.Create(ctx, workflow.CreateRequest{
		Type: "terminal-siblings", Version: 1, MaxConcurrency: 3, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/google.protobuf.StringValue"}, ResultTaskKey: "failing",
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

func workflowQueryFixtures(t *testing.T) (*pg.Driver, func(int) *httptest.Server, workerEndpoint, string) {
	t.Helper()
	d := newClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	id, err := d.Workflow.Create(ctx, workflow.CreateRequest{
		Type: "status-only", Version: 1, MaxConcurrency: 1, Timeout: time.Minute,
		Input: workflow.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.EnrichInput"},
		Tasks: []workflow.TaskDefinition{{Key: "work", Type: "status-only", Version: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Cancel(ctx, id); err != nil {
		t.Fatalf("cancel workflow without a result step: %v", err)
	}
	client, _ := connectWorker(t, d.Schedulers[1])
	startHTTP := func(index int) *httptest.Server {
		business := app.New(workflow.NewService(d.Schedulers[index]))
		business.Register("demo.async", demo.AsyncBuilder{})
		server := httptest.NewServer((&app.HTTPServer{App: business}).Handler())
		t.Cleanup(server.Close)
		return server
	}
	return d, startHTTP, workerEndpoint{rpc: client, scheduler: d.Schedulers[1]}, id
}

// workersWithPausableMaintenance keeps RPCs available while the maintenance drivers stop.
func workersWithPausableMaintenance(t *testing.T) (*pg.Driver, [2]workerEndpoint, func(), func()) {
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

type transportFixture struct {
	*pg.Driver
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
		Driver: d, a: a, b: b, drainA: drain,
		workerStatus:    d.Schedulers[1].GetWorkerStatus,
		now:             now,
		checkInvariants: (&pbtFixture{pool: pool}).checkStorageInvariants,
	}
}

func crashSurvivor(t *testing.T) (*pg.Driver, workerEndpoint, string) {
	t.Helper()
	pool := newPool(t)
	d := clientForPool(t, pool)
	rpc, _ := connectWorker(t, d.Schedulers[0])
	return d, workerEndpoint{rpc: rpc, scheduler: d.Schedulers[0]}, pgtest.SchemaOf(pool)
}

// The parent owns the schema. This Scheduler must disappear without running cleanup.
func serveCrashScheduler(t *testing.T, listener net.Listener, schema string, option grpc.ServerOption) {
	t.Helper()
	pool := pgtest.NewPoolInSchema(t, schema)
	driver := clientForPool(t, pool)
	if err := scheduler.NewWorkerServer(driver.Schedulers[0], option).Serve(listener); err != nil {
		t.Fatal(err)
	}
}

type claimRaceFixture struct {
	adminPool       *pgxpool.Pool
	client          *pg.Driver
	worker          workerEndpoint
	stopMaintenance func()
	id              string
}

func newClaimRaceFixture(t *testing.T, ctx context.Context) claimRaceFixture {
	t.Helper()
	adminPool := newPool(t)
	schedPool := pgtest.NewPoolInSchema(t, pgtest.SchemaOf(adminPool), func(cfg *pgxpool.Config) {
		cfg.MaxConns = 1
	})
	d := pg.New(schedPool)
	stopOnce := sync.OnceFunc(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(stopOnce)
	id, err := d.Workflow.Create(ctx, workflow.CreateRequest{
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
		adminPool: adminPool, client: d, worker: workerEndpoint{rpc: rpc, scheduler: d.Schedulers[0]},
		stopMaintenance: stopOnce, id: id,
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
	release := sync.OnceFunc(func() {
		_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock(999)")
		conn.Release()
	})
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
	client     workflow.Service
	worker     workerEndpoint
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
	startLoop := func() func() {
		runCtx, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- s.Run(runCtx, scheduler.RunConfig{PollInterval: 5 * time.Millisecond, ClaimBatch: 10}) }()
		stopOnce := sync.OnceFunc(func() {
			stop()
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		})
		t.Cleanup(stopOnce)
		return stopOnce
	}
	stopMaint := startLoop()
	rpc, _ := connectWorker(t, s)
	endpoint := workerEndpoint{rpc: rpc, scheduler: s}
	for _, id := range []string{w1, w2} {
		eventually(t, func() bool {
			d, err := wf.Detail(ctx, id)
			return err == nil && len(d.Steps) == 1 && d.Steps[0].Status == workflow.Ready
		})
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
		release := sync.OnceFunc(func() { _ = tx.Rollback(context.Background()) })
		t.Cleanup(release)
		return release
	}
	return reconcileRaceFixture{client: wf, worker: endpoint, w1: w1, w2: w2, lockW1: lockW1, startMaint: func() { startLoop() }}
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
	Input, Fallback          workflow.ProtoEnvelope
	ResultTaskKey            string
	Steps                    []pbtStepSpec
}

type pbtFixture struct {
	pool      *pgxpool.Pool
	endpoints [2]workerEndpoint
	wf        [2]workflow.Service
}

func newPBTFixture(t *testing.T) *pbtFixture {
	t.Helper()
	pool := newPool(t)
	d := clientForPool(t, pool)
	return &pbtFixture{
		pool:      pool,
		endpoints: workerEndpoints(t, d),
		wf:        [2]workflow.Service{workflow.NewService(d.Schedulers[0]), workflow.NewService(d.Schedulers[1])},
	}
}

func (f *pbtFixture) createDAG(t *testing.T, ctx context.Context, schedIdx int, sp pbtDAGSpec) string {
	t.Helper()
	tasks := make([]workflow.TaskDefinition, len(sp.Steps))
	for i, s := range sp.Steps {
		p := workflow.JoinPolicyAllSucceeded
		if s.AllSettled {
			p = workflow.JoinPolicyAllSettled
		}
		tasks[i] = workflow.TaskDefinition{
			Key: s.Key, Type: s.Type, Version: s.Version, DependsOn: s.DependsOn,
			JoinPolicy: p, Priority: s.Priority, MaxAttempts: s.MaxAtt,
		}
	}
	id, err := f.wf[schedIdx%2].Create(ctx, workflow.CreateRequest{
		Type: "pbt.random", Version: 1, Priority: sp.Priority, MaxConcurrency: sp.MaxConcurrency,
		Timeout: sp.Timeout, ResultTaskKey: sp.ResultTaskKey, Tasks: tasks,
		Input: sp.Input, Fallback: sp.Fallback,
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
