package store

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/types/known/anypb"

	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/internal/model"
)

var (
	ErrLeaseLost      = errors.New("execution no longer owns this step")
	ErrResultConflict = errors.New("a different result was already accepted")
)

const (
	faultInterval = "interval '20 seconds'"
	stateTimeSQL  = "(extract(epoch FROM clock_timestamp()) * 1000000)::bigint"

	claimWorkflowSQL = `SELECT w.id,w.input_type_url,w.input_data FROM workflow w WHERE w.status='RUNNING' AND w.deadline_at>clock_timestamp()
		AND w.running_tasks<w.max_concurrency AND EXISTS (SELECT 1 FROM task t WHERE t.workflow_id=w.id
		AND t.task_type=$1 AND t.task_version=$2 AND t.status='READY' AND t.lease_expires_at IS NULL AND t.attempt<t.max_attempts)
		ORDER BY w.priority DESC,w.last_scheduled_at NULLS FIRST,w.created_at,w.id LIMIT 1 FOR UPDATE OF w SKIP LOCKED`

	allSettledDownstreamSQL = `SELECT EXISTS (SELECT 1 FROM task_dependency WHERE depends_on_task_id=$1)
		AND NOT EXISTS (
			SELECT 1 FROM task_dependency d JOIN task child ON child.id=d.task_id
			WHERE d.depends_on_task_id=$1 AND child.join_policy<>'ALL_SETTLED'
		)`
)

// ClaimTask reserves one workflow slot, attaches workflow input and direct
// dependency outcomes, and commits WAITING with a finite first-report deadline
// in a single transaction before returning the assignment. Worker liveness is
// recorded only by Heartbeat.
func (s *Postgres) ClaimTask(ctx context.Context, req *workerpb.PullTaskRequest, executionID string) (*workerpb.AssignedTask, error) {
	var assigned *workerpb.AssignedTask
	err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var wid, inputType string
		var inputData []byte
		err := tx.QueryRow(ctx, claimWorkflowSQL, req.TaskType, req.TaskVersion).Scan(&wid, &inputType, &inputData)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		// Lock the candidate and read direct dependency outcomes before anchoring
		// the 20s first-report deadline so payload reads do not shrink the window.
		var taskID, taskKey string
		err = tx.QueryRow(ctx, `SELECT id,task_key FROM task
			WHERE workflow_id=$1 AND task_type=$2 AND task_version=$3
			AND status='READY' AND lease_expires_at IS NULL AND attempt<max_attempts
			ORDER BY priority DESC,created_at,id LIMIT 1 FOR UPDATE`,
			wid, req.TaskType, req.TaskVersion).Scan(&taskID, &taskKey)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		deps, err := loadTaskDependencies(ctx, tx, taskID)
		if err != nil {
			return err
		}
		var remainingMS int64
		err = tx.QueryRow(ctx, `WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at),
			claimed AS (
				UPDATE task t SET status='WAITING',lease_owner=$3,execution_id=$4,
				state_changed_at_us=(extract(epoch FROM observed.at)*1000000)::bigint,
				lease_expires_at=observed.at+`+faultInterval+`,updated_at=observed.at,
				result_type_url=NULL,result_data=NULL,error_message=NULL
				FROM workflow w,observed
				WHERE t.id=$1 AND t.status='READY' AND t.lease_expires_at IS NULL AND t.attempt<t.max_attempts
				AND w.id=$2 AND w.status='RUNNING' AND w.running_tasks<w.max_concurrency AND w.deadline_at>observed.at
				RETURNING t.workflow_id,greatest(0,floor(extract(epoch FROM (w.deadline_at-observed.at))*1000))::bigint AS remaining_ms
			) UPDATE workflow w SET running_tasks=running_tasks+1,last_scheduled_at=(SELECT at FROM observed)
			FROM claimed WHERE w.id=claimed.workflow_id
			RETURNING claimed.remaining_ms`,
			taskID, wid, req.InstanceId, executionID).Scan(&remainingMS)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		assigned = &workerpb.AssignedTask{
			WorkflowId:          wid,
			StepName:            taskKey,
			ExecutionId:         executionID,
			WorkflowInput:       &anypb.Any{TypeUrl: inputType, Value: inputData},
			WorkflowRemainingMs: remainingMS,
			Dependencies:        deps,
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return assigned, nil
}

func loadTaskDependencies(ctx context.Context, tx pgx.Tx, taskID string) (map[string]*workerpb.StepOutcome, error) {
	rows, err := tx.Query(ctx, `SELECT p.task_key,p.status,coalesce(p.result_type_url,''),p.result_data,coalesce(p.error_message,'')
		FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id
		WHERE d.task_id=$1`, taskID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var deps map[string]*workerpb.StepOutcome
	for rows.Next() {
		var key, st, outType, msg string
		var outData []byte
		if err := rows.Scan(&key, &st, &outType, &outData, &msg); err != nil {
			return nil, err
		}
		if deps == nil {
			deps = make(map[string]*workerpb.StepOutcome)
		}
		outcome := &workerpb.StepOutcome{ErrorMessage: msg}
		switch model.Status(st) {
		case model.Succeeded:
			outcome.Status = workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED
		case model.Failed:
			outcome.Status = workerpb.CompletionStatus_COMPLETION_STATUS_FAILED
		}
		if outType != "" || len(outData) > 0 {
			outcome.Output = &anypb.Any{TypeUrl: outType, Value: outData}
		}
		deps[key] = outcome
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return deps, nil
}

func elapsedMicros(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	d := time.Since(at)
	if d <= 0 {
		return 0
	}
	return d.Microseconds()
}

const (
	renewWorkerSessionSQL = `INSERT INTO worker_session(instance_id,last_heartbeat_at)
		SELECT $1,at FROM obs
		ON CONFLICT(instance_id) DO UPDATE SET
			last_heartbeat_at=CASE
				WHEN worker_session.last_heartbeat_at+` + faultInterval + `>clock_timestamp()
					THEN GREATEST(worker_session.last_heartbeat_at,EXCLUDED.last_heartbeat_at)
				ELSE worker_session.last_heartbeat_at
			END`

	confirmWaitingTaskSQL = `UPDATE task t SET status='RUNNING',attempt=attempt+1,lease_expires_at=NULL,
		state_changed_at_us=` + stateTimeSQL + `
		FROM active a WHERE t.id=a.id AND a.status='WAITING'
		AND t.status='WAITING' AND t.lease_owner=$1 AND t.execution_id=a.execution_id
		AND t.lease_expires_at>clock_timestamp()
		RETURNING t.execution_id`
)

// An instance row serializes renewal with expiry. A returning instance first
// relinquishes its previous RUNNING executions, then publishes its new heartbeat.
// Workflows needing writes are locked in ID order before any of their tasks.
func observeWorker(ctx context.Context, tx pgx.Tx, owner string, receivedAgeUS int64, executionIDs []string) error {
	var returning bool
	var observedAt time.Time
	// The RPC's receive time can predate a long-delayed success notification.
	// Upsert-lock in one statement so concurrent session pruning cannot delete
	// the row before we observe its previous heartbeat timestamp, and anchor
	// obs.at to transaction_timestamp() (now()) so row-lock waits cannot shift
	// the observation time forward.
	err := tx.QueryRow(ctx, `WITH obs AS MATERIALIZED (
		SELECT now()-($2::bigint*interval '1 microsecond') AS at
	) INSERT INTO worker_session(instance_id,last_heartbeat_at)
		SELECT $1,at FROM obs
		ON CONFLICT(instance_id) DO UPDATE SET last_heartbeat_at=worker_session.last_heartbeat_at
		RETURNING last_heartbeat_at+`+faultInterval+`<=clock_timestamp(),(SELECT at FROM obs)`,
		owner, receivedAgeUS).Scan(&returning, &observedAt)
	if err != nil {
		return err
	}
	if returning {
		if _, err = tx.Exec(ctx, `SELECT w.id FROM workflow w WHERE w.status='RUNNING' AND EXISTS (
			SELECT 1 FROM task t WHERE t.workflow_id=w.id AND t.lease_owner=$1 AND
			(t.status='RUNNING' OR (t.lease_expires_at IS NOT NULL AND t.execution_id=ANY($2::text[]))))
			ORDER BY w.id FOR UPDATE OF w`, owner, executionIDs); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT execution_id FROM task WHERE lease_owner=$1 AND status='RUNNING'
			ORDER BY workflow_id,id`, owner)
		if err != nil {
			return err
		}
		ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		for _, id := range ids {
			if err := expireExecution(ctx, tx, id, true); err != nil {
				return err
			}
		}
	} else if len(executionIDs) > 0 {
		if _, err = tx.Exec(ctx, `SELECT w.id FROM workflow w WHERE w.status='RUNNING' AND EXISTS (
			SELECT 1 FROM task t WHERE t.workflow_id=w.id AND t.lease_owner=$1
			AND t.lease_expires_at IS NOT NULL AND t.execution_id=ANY($2::text[]))
			ORDER BY w.id FOR UPDATE OF w`, owner, executionIDs); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `UPDATE worker_session SET last_heartbeat_at=$2 WHERE instance_id=$1 AND last_heartbeat_at<$2`, owner, observedAt)
	return err
}

func unacceptedExecutions(requested, valid []string) []string {
	accepted := make(map[string]bool, len(valid))
	for _, id := range valid {
		accepted[id] = true
	}
	var cancelled []string
	for _, id := range requested {
		if !accepted[id] {
			cancelled = append(cancelled, id)
		}
	}
	return cancelled
}

// Heartbeat handles healthy workers (both idle and active) in a single SQL
// statement while preserving worker_session -> workflow -> task lock order.
// Workers returning after >20s offline fall back to a transaction that reclaims
// old RUNNING tasks before advancing last_heartbeat_at.
func (s *Postgres) Heartbeat(ctx context.Context, req *workerpb.HeartbeatRequest, receivedAt time.Time) ([]string, error) {
	conn, err := s.DB.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	receivedAgeUS := elapsedMicros(receivedAt)
	if len(req.ActiveExecutionIds) == 0 {
		var returning bool
		err = conn.QueryRow(ctx, `WITH obs AS MATERIALIZED (
			SELECT now()-($2::bigint*interval '1 microsecond') AS at
		) `+renewWorkerSessionSQL+`
			RETURNING last_heartbeat_at+`+faultInterval+`<=clock_timestamp()`,
			req.InstanceId, receivedAgeUS).Scan(&returning)
		if err != nil || !returning {
			return nil, err
		}
		return s.heartbeatReturning(ctx, conn, req, receivedAt)
	}

	returning, valid, err := heartbeatActiveFastPath(ctx, conn, req.InstanceId, receivedAgeUS, req.ActiveExecutionIds)
	if err != nil {
		return nil, err
	}
	if returning {
		return s.heartbeatReturning(ctx, conn, req, receivedAt)
	}
	return unacceptedExecutions(req.ActiveExecutionIds, valid), nil
}

func heartbeatActiveFastPath(ctx context.Context, conn *pgxpool.Conn, owner string, receivedAgeUS int64, executionIDs []string) (bool, []string, error) {
	rows, err := conn.Query(ctx, `WITH obs AS MATERIALIZED (
			SELECT now()-($2::bigint*interval '1 microsecond') AS at
		), session AS (
			`+renewWorkerSessionSQL+`
			RETURNING last_heartbeat_at,last_heartbeat_at+`+faultInterval+`<=clock_timestamp() AS returning
		), locked_wf AS MATERIALIZED (
			SELECT w.id FROM workflow w
			WHERE w.status='RUNNING'
				AND EXISTS (SELECT 1 FROM session s WHERE NOT s.returning)
				AND EXISTS (
					SELECT 1 FROM task t
					WHERE t.workflow_id=w.id AND t.lease_owner=$1
						AND t.lease_expires_at IS NOT NULL AND t.execution_id=ANY($3::text[])
				)
			ORDER BY w.id FOR UPDATE OF w
		), active AS MATERIALIZED (
			SELECT t.id,t.execution_id,t.status
			FROM session s
			JOIN task t ON t.lease_owner=$1 AND t.execution_id=ANY($3::text[])
			JOIN workflow w ON w.id=t.workflow_id
			WHERE NOT s.returning
				AND w.status='RUNNING' AND w.deadline_at>clock_timestamp()
				AND s.last_heartbeat_at+`+faultInterval+`>clock_timestamp()
				AND (t.status='RUNNING' OR (t.status='WAITING' AND t.lease_expires_at>clock_timestamp()
					AND EXISTS (SELECT 1 FROM locked_wf lw WHERE lw.id=w.id)))
		), confirmed AS (`+confirmWaitingTaskSQL+`)
		SELECT s.returning,NULL::text AS execution_id FROM session s WHERE s.returning
		UNION ALL
		SELECT false,execution_id FROM confirmed
		UNION ALL
		SELECT false,execution_id FROM active WHERE status='RUNNING'`,
		owner, receivedAgeUS, executionIDs)
	if err != nil {
		return false, nil, err
	}
	defer rows.Close()
	var returning bool
	var valid []string
	for rows.Next() {
		var isReturning bool
		var execID *string
		if err := rows.Scan(&isReturning, &execID); err != nil {
			return false, nil, err
		}
		if isReturning {
			returning = true
		} else if execID != nil {
			valid = append(valid, *execID)
		}
	}
	if err := rows.Err(); err != nil {
		return false, nil, err
	}
	return returning, valid, nil
}

func (s *Postgres) heartbeatReturning(ctx context.Context, conn *pgxpool.Conn, req *workerpb.HeartbeatRequest, receivedAt time.Time) ([]string, error) {
	receivedAgeUS := elapsedMicros(receivedAt)
	var cancelled []string
	err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if err := observeWorker(ctx, tx, req.InstanceId, receivedAgeUS, req.ActiveExecutionIds); err != nil {
			return err
		}
		if len(req.ActiveExecutionIds) == 0 {
			return nil
		}
		rows, err := tx.Query(ctx, `WITH active AS (
			SELECT t.id,t.execution_id,t.status FROM task t JOIN workflow w ON w.id=t.workflow_id
			JOIN worker_session s ON s.instance_id=t.lease_owner
			WHERE t.lease_owner=$1 AND t.execution_id=ANY($2::text[]) AND w.status='RUNNING'
			AND w.deadline_at>clock_timestamp() AND s.last_heartbeat_at+`+faultInterval+`>clock_timestamp()
			AND (t.status='RUNNING' OR (t.status='WAITING' AND t.lease_expires_at>clock_timestamp()))
		), confirmed AS (`+confirmWaitingTaskSQL+`)
		SELECT execution_id FROM confirmed UNION ALL SELECT execution_id FROM active WHERE status='RUNNING'`,
			req.InstanceId, req.ActiveExecutionIds)
		if err != nil {
			return err
		}
		valid, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return err
		}
		cancelled = unacceptedExecutions(req.ActiveExecutionIds, valid)
		return nil
	})
	return cancelled, err
}

func (s *Postgres) GetWorkerStatus(ctx context.Context, instanceID string) (time.Time, bool, error) {
	var seen time.Time
	var online bool
	err := s.DB.QueryRow(ctx, `SELECT last_heartbeat_at,last_heartbeat_at+`+faultInterval+`>clock_timestamp()
		FROM worker_session WHERE instance_id=$1`, instanceID).Scan(&seen, &online)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	return seen, online, err
}

// execution is read after locking its workflow. The current row also serves as
// the result receipt until another claim overwrites its execution ID.
type execution struct {
	taskID, workflowID, step, owner string
	status                          model.Status
	attempt, maxAttempts            int
	pending, open, live             bool
	outputType                      *string
	output                          []byte
	message                         string
}

func currentExecution(ctx context.Context, tx pgx.Tx, id string) (execution, error) {
	var x execution
	err := tx.QueryRow(ctx, `SELECT t.id,t.workflow_id,t.task_key,t.lease_owner,t.status,t.attempt,t.max_attempts,
		t.lease_expires_at IS NOT NULL,w.status='RUNNING' AND w.deadline_at>clock_timestamp(),
		coalesce(t.lease_expires_at,s.last_heartbeat_at+`+faultInterval+`,'-infinity'::timestamptz)>clock_timestamp(),
		t.result_type_url,t.result_data,coalesce(t.receipt_error_message,t.error_message,'')
		FROM task t JOIN workflow w ON w.id=t.workflow_id LEFT JOIN worker_session s ON s.instance_id=t.lease_owner
		WHERE t.execution_id=$1`, id).Scan(&x.taskID, &x.workflowID, &x.step, &x.owner, &x.status, &x.attempt, &x.maxAttempts,
		&x.pending, &x.open, &x.live, &x.outputType, &x.output, &x.message)
	return x, err
}

func (s *Postgres) FinishExecution(ctx context.Context, req *workerpb.CompleteRequest) error {
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT instance_id FROM worker_session WHERE instance_id=$1 FOR UPDATE`, req.InstanceId); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `SELECT id FROM workflow WHERE id=$1 FOR UPDATE`, req.WorkflowId); err != nil {
			return err
		}
		x, err := currentExecution(ctx, tx, req.ExecutionId)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrLeaseLost
		}
		if err != nil {
			return err
		}
		if x.workflowID != req.WorkflowId || x.step != req.StepName || x.owner != req.InstanceId {
			return ErrLeaseLost
		}
		if !x.pending && x.status != model.Running {
			success := req.Status == workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED
			if (x.status == model.Succeeded) != success || x.message != req.ErrorMessage ||
				(x.outputType == nil) != (req.Output == nil) || (x.outputType != nil && *x.outputType != req.Output.GetTypeUrl()) ||
				!bytes.Equal(x.output, req.Output.GetValue()) {
				return ErrResultConflict
			}
			return nil
		}
		if !x.live || !x.open {
			return ErrLeaseLost
		}
		return x.finish(ctx, tx, req.ExecutionId, req, req.ErrorMessage)
	})
}

func settleAttempt(attempt, maxAttempts int, pending, reported, succeeded bool) (used int, next model.Status) {
	used = attempt
	if pending && reported {
		used++
	}
	if succeeded {
		return used, model.Succeeded
	}
	if used >= maxAttempts {
		return used, model.Failed
	}
	return used, model.Ready
}

// Only a worker result preserves a receipt. A timed-out reservation consumes
// no attempt, while a RUNNING execution already consumed its attempt on first report.
func (x execution) finish(ctx context.Context, tx pgx.Tx, id string, result *workerpb.CompleteRequest, message string) error {
	succeeded := result.GetStatus() == workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED
	attempt, next := settleAttempt(x.attempt, x.maxAttempts, x.pending, result != nil, succeeded)
	var outputType any
	if result.GetOutput() != nil {
		outputType = result.Output.TypeUrl
	}
	_, err := tx.Exec(ctx, `UPDATE task SET status=$2::varchar,attempt=$3,lease_expires_at=NULL,
		lease_owner=CASE WHEN $4 THEN lease_owner END,execution_id=CASE WHEN $4 THEN execution_id END,
		result_type_url=$5,result_data=$6,error_message=$7,
		state_changed_at_us=CASE WHEN status<>$2::varchar THEN `+stateTimeSQL+` ELSE state_changed_at_us END,
		completed_at=CASE WHEN $2::varchar IN ('SUCCEEDED','FAILED') THEN clock_timestamp() END
		WHERE execution_id=$1`, id, next, attempt, result != nil, outputType, result.GetOutput().GetValue(), nullstr(message))
	if err != nil {
		return err
	}
	if next == model.Failed {
		var handled bool
		err = tx.QueryRow(ctx, allSettledDownstreamSQL, x.taskID).Scan(&handled)
		if err != nil {
			return err
		}
		if !handled {
			return failWorkflow(ctx, tx, x.workflowID)
		}
	}
	_, err = tx.Exec(ctx, `UPDATE workflow SET running_tasks=running_tasks-1 WHERE id=$1`, x.workflowID)
	return err
}

func expireExecution(ctx context.Context, tx pgx.Tx, id string, wasRunning bool) error {
	x, err := currentExecution(ctx, tx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if x.open && !x.live {
		if wasRunning && x.status == model.Running {
			return x.finish(ctx, tx, id, nil, "worker heartbeat expired")
		}
		if !wasRunning && x.pending {
			return x.finish(ctx, tx, id, nil, "first task report not received")
		}
	}
	return nil
}

// Count work that can actually be locked against the batch limit. A busy
// workflow or instance cannot hide expired work in unrelated workflows.
func (s *Postgres) ReclaimExpiredTasks(ctx context.Context) error {
	for range 100 {
		err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
			var id string
			running := false
			// Pending grants expire independently on task.lease_expires_at even while
			// the instance stays online, so they only need the workflow lock.
			err := tx.QueryRow(ctx, `SELECT t.execution_id FROM workflow w JOIN task t ON t.workflow_id=w.id
				WHERE w.status='RUNNING' AND w.deadline_at>statement_timestamp()
				AND t.lease_expires_at<=statement_timestamp()
				ORDER BY t.lease_expires_at,t.id LIMIT 1 FOR UPDATE OF w SKIP LOCKED`).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				running = true
				// A confirmed execution serializes with renewal of its instance, then
				// with mutations of its workflow. Skip either when another writer owns it.
				err = tx.QueryRow(ctx, `SELECT t.execution_id FROM worker_session s JOIN task t ON t.lease_owner=s.instance_id
					JOIN workflow w ON w.id=t.workflow_id WHERE t.status='RUNNING' AND w.status='RUNNING'
					AND w.deadline_at>statement_timestamp() AND s.last_heartbeat_at<=statement_timestamp()-`+faultInterval+`
					ORDER BY s.last_heartbeat_at,t.id LIMIT 1 FOR UPDATE OF s,w SKIP LOCKED`).Scan(&id)
			}
			if err != nil {
				return err
			}
			return expireExecution(ctx, tx, id, running)
		})
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Postgres) PruneExpiredWorkerSessions(ctx context.Context, retention time.Duration) error {
	if retention <= 0 {
		return errors.New("worker session retention must be > 0")
	}
	retentionUS := retention.Microseconds()
	if retentionUS <= 0 {
		retentionUS = 1
	}
	_, err := s.DB.Exec(ctx, `WITH stale AS (
		SELECT s.instance_id FROM worker_session s
		WHERE s.last_heartbeat_at<=statement_timestamp()-($1::bigint*interval '1 microsecond')
		AND NOT EXISTS (
			SELECT 1 FROM task t WHERE t.lease_owner=s.instance_id AND t.status='RUNNING'
		)
		ORDER BY s.last_heartbeat_at,s.instance_id
		LIMIT 100
		FOR UPDATE OF s SKIP LOCKED
	) DELETE FROM worker_session s USING stale WHERE s.instance_id=stale.instance_id`, retentionUS)
	return err
}
