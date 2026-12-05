package store

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/internal/model"
)

type batchCounterTracer struct {
	batches atomic.Int32
}

func (b *batchCounterTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

func (*batchCounterTracer) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func (b *batchCounterTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	b.batches.Add(1)
	return ctx
}

func (*batchCounterTracer) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}

func (*batchCounterTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

func TestCreateWorkflowUsesSingleBatchAndPreservesValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tracer := &batchCounterTracer{}
	pool := newStoreTestPool(t, tracer)
	s := &Postgres{DB: pool}

	// Build a 10-step, 9-edge DAG and verify CreateWorkflow uses one pgx.Batch.
	tasks := make([]NewTask, 10)
	for i := range tasks {
		var deps []string
		if i > 0 {
			deps = []string{tasks[i-1].Key}
		}
		tasks[i] = NewTask{
			ID:          "task-" + string(rune('a'+i)),
			Key:         "step-" + string(rune('a'+i)),
			Type:        "tp",
			Version:     1,
			DependsOn:   deps,
			JoinPolicy:  model.JoinPolicyAllSucceeded,
			MaxAttempts: 1,
		}
	}
	tracer.batches.Store(0)
	err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-batch-ok", Type: "batch", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, 5*time.Second, tasks)
	if err != nil {
		t.Fatal(err)
	}
	if got := tracer.batches.Load(); got != 1 {
		t.Fatalf("CreateWorkflow batch count = %d, want 1", got)
	}

	// Invalid cases preserve D017 validation precedence and roll back workflow writes.
	invalidCases := []struct {
		name         string
		tasks        []NewTask
		notErrSubstr string
	}{
		{
			name:  "empty_task_key",
			tasks: []NewTask{{ID: "t-empty", Key: "", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1}},
		},
		{
			name: "duplicate_task_key",
			tasks: []NewTask{
				{ID: "t1", Key: "dup", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
				{ID: "t2", Key: "dup", Type: "tp", Version: 1, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			},
		},
		{
			name:  "unknown_dependency",
			tasks: []NewTask{{ID: "t1", Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"missing"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1}},
		},
		{
			name:         "self_dependency_precedes_cycle",
			tasks:        []NewTask{{ID: "t1", Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"k1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1}},
			notErrSubstr: "dependency cycle",
		},
		{
			name: "duplicate_dependency_precedes_cycle",
			tasks: []NewTask{
				{ID: "t1", Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"k2", "k2"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
				{ID: "t2", Key: "k2", Type: "tp", Version: 1, DependsOn: []string{"k1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			},
			notErrSubstr: "dependency cycle",
		},
		{
			name: "pure_cycle",
			tasks: []NewTask{
				{ID: "t1", Key: "k1", Type: "tp", Version: 1, DependsOn: []string{"k2"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
				{ID: "t2", Key: "k2", Type: "tp", Version: 1, DependsOn: []string{"k1"}, JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1},
			},
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			wid := "wf-invalid-" + tc.name
			err := s.CreateWorkflow(ctx, model.Workflow{
				ID: wid, Type: "batch", Version: 1, MaxConcurrency: 1,
				Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
			}, 5*time.Second, tc.tasks)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if tc.notErrSubstr != "" && strings.Contains(err.Error(), tc.notErrSubstr) {
				t.Fatalf("error %q should have preceded %q", err.Error(), tc.notErrSubstr)
			}
			var count int
			if qerr := pool.QueryRow(ctx, "SELECT count(*) FROM workflow WHERE id=$1", wid).Scan(&count); qerr != nil {
				t.Fatal(qerr)
			}
			if count != 0 {
				t.Fatalf("rolled back workflow %s still persisted (%d rows)", wid, count)
			}
		})
	}
}

func TestPruneExpiredWorkerSessionsAndReturningWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := newStoreTestPool(t, nil)
	s := &Postgres{DB: pool}

	var hasIdx bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_indexes
		WHERE schemaname = current_schema() AND tablename = 'worker_session' AND indexname = 'idx_worker_session_heartbeat'
	)`).Scan(&hasIdx); err != nil {
		t.Fatal(err)
	}
	if !hasIdx {
		t.Fatal("missing index idx_worker_session_heartbeat on worker_session")
	}

	if err := s.PruneExpiredWorkerSessions(ctx, 0); err == nil {
		t.Fatal("expected error for non-positive retention duration")
	}

	// Seed stale-idle (-25h), recent-idle (-1h), and stale-busy (-25h with a RUNNING task).
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "stale-idle"}, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: "recent-idle"}, time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := s.CreateWorkflow(ctx, model.Workflow{
		ID: "wf-busy", Type: "busy", Version: 1, MaxConcurrency: 1,
		Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
	}, time.Minute, []NewTask{{
		ID: "task-busy", Key: "step-busy", Type: "tp-busy", Version: 1,
		JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 1,
	}}); err != nil {
		t.Fatal(err)
	}
	if err := s.PromoteDependencies(ctx); err != nil {
		t.Fatal(err)
	}
	assigned, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{
		InstanceId: "stale-busy", TaskType: "tp-busy", TaskVersion: 1,
	}, "exec-busy")
	if err != nil || assigned == nil {
		t.Fatalf("ClaimTask = (%v, %v), want assigned task", assigned, err)
	}
	if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{
		InstanceId: "stale-busy", ActiveExecutionIds: []string{assigned.ExecutionId},
	}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE worker_session SET last_heartbeat_at = clock_timestamp() - interval '25 hours' WHERE instance_id = 'stale-busy'`); err != nil {
		t.Fatal(err)
	}

	if err := s.PruneExpiredWorkerSessions(ctx, 24*time.Hour); err != nil {
		t.Fatal(err)
	}

	seen, online, err := s.GetWorkerStatus(ctx, "stale-idle")
	if err != nil || !seen.IsZero() || online {
		t.Fatalf("pruned stale-idle status = (%v, %t, %v), want zero offline", seen, online, err)
	}
	for _, kept := range []string{"stale-busy", "recent-idle"} {
		seen, _, err := s.GetWorkerStatus(ctx, kept)
		if err != nil || seen.IsZero() {
			t.Fatalf("expected %s to remain after prune, got seen=%v err=%v", kept, seen, err)
		}
	}

	// Returning worker after prune or concurrent with pruning must never fail and must end online.
	for i := range 20 {
		workerID := fmt.Sprintf("race-worker-%d", i)
		if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: workerID}, time.Now().Add(-25*time.Hour)); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var pruneErr, hbErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			pruneErr = s.PruneExpiredWorkerSessions(ctx, 24*time.Hour)
		}()
		go func() {
			defer wg.Done()
			_, hbErr = s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: workerID}, time.Now())
		}()
		wg.Wait()
		if pruneErr != nil || hbErr != nil {
			t.Fatalf("concurrent prune/heartbeat failed: prune=%v hb=%v", pruneErr, hbErr)
		}
		_, online, err := s.GetWorkerStatus(ctx, workerID)
		if err != nil || !online {
			t.Fatalf("race-worker status = (online=%t, err=%v), want online", online, err)
		}
	}
}

func TestConcurrentReturningFinishPullAndPruneWithRunningTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool := newStoreTestPool(t, nil)
	s := &Postgres{DB: pool}

	// Race empty FinishPull (returning=true), Heartbeat, ReclaimExpiredTasks, and PruneExpiredWorkerSessions
	// on a 25-hour-old worker that still owns a RUNNING task: zero deadlocks, task must be reclaimed, worker ends online.
	for i := range 15 {
		wid := fmt.Sprintf("wf-prune-race-%d", i)
		tid := fmt.Sprintf("task-prune-race-%d", i)
		owner := fmt.Sprintf("prune-owner-%d", i)
		execID := fmt.Sprintf("exec-prune-race-%d", i)
		if err := s.CreateWorkflow(ctx, model.Workflow{
			ID: wid, Type: "prune-race", Version: 1, MaxConcurrency: 1,
			Input: model.ProtoEnvelope{TypeURL: "type.googleapis.com/demo.In"},
		}, time.Minute, []NewTask{{
			ID: tid, Key: "s0", Type: "tp-prune", Version: 1,
			JoinPolicy: model.JoinPolicyAllSucceeded, MaxAttempts: 2,
		}}); err != nil {
			t.Fatal(err)
		}
		if err := s.PromoteDependencies(ctx); err != nil {
			t.Fatal(err)
		}
		assigned, err := s.ClaimTask(ctx, &workerpb.PullTaskRequest{InstanceId: owner, TaskType: "tp-prune", TaskVersion: 1}, execID)
		if err != nil || assigned == nil {
			t.Fatalf("ClaimTask: %v, %v", assigned, err)
		}
		if _, err := s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: owner, ActiveExecutionIds: []string{execID}}, time.Now()); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, `UPDATE worker_session SET last_heartbeat_at=clock_timestamp()-interval '25 hours' WHERE instance_id=$1`, owner); err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		var errs [4]error
		var cancelled []string
		wg.Add(4)
		go func() { defer wg.Done(); errs[0] = s.FinishPull(ctx, owner, "", time.Now(), time.Now()) }()
		go func() { defer wg.Done(); errs[1] = s.PruneExpiredWorkerSessions(ctx, 24*time.Hour) }()
		go func() { defer wg.Done(); errs[2] = s.ReclaimExpiredTasks(ctx) }()
		go func() {
			defer wg.Done()
			cancelled, errs[3] = s.Heartbeat(ctx, &workerpb.HeartbeatRequest{InstanceId: owner, ActiveExecutionIds: []string{execID}}, time.Now())
		}()
		wg.Wait()
		for idx, err := range errs {
			if err != nil {
				t.Fatalf("iter %d goroutine %d failed: %v", i, idx, err)
			}
		}
		if len(cancelled) != 1 || cancelled[0] != execID {
			t.Fatalf("iter %d returning Heartbeat cancelled = %v, want [%s]", i, cancelled, execID)
		}
		var status string
		var runningTasks int
		if err := pool.QueryRow(ctx, `SELECT t.status,w.running_tasks FROM task t JOIN workflow w ON w.id=t.workflow_id WHERE t.id=$1`, tid).Scan(&status, &runningTasks); err != nil {
			t.Fatal(err)
		}
		if status != string(model.Ready) || runningTasks != 0 {
			t.Fatalf("iter %d task status=%s running_tasks=%d, want READY/0", i, status, runningTasks)
		}
		if _, online, err := s.GetWorkerStatus(ctx, owner); err != nil || !online {
			t.Fatalf("iter %d returning worker online=%t err=%v, want true", i, online, err)
		}
	}
}
