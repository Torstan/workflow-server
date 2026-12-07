package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"workflowmvp/workflow/internal/model"
)

// Postgres locks workflow rows before task rows when a transaction updates both.
type Postgres struct{ DB *pgxpool.Pool }
type NewTask struct {
	ID, Key, Type         string
	Version               int
	DependsOn             []string
	JoinPolicy            model.JoinPolicy
	Priority, MaxAttempts int
}

func (s *Postgres) CreateWorkflow(ctx context.Context, w model.Workflow, timeout time.Duration, tasks []NewTask) error {
	if timeout <= 0 {
		return errors.New("workflow timeout must be > 0")
	}
	timeoutUS := timeout.Microseconds()
	if timeoutUS <= 0 {
		timeoutUS = 1
	}
	batch := &pgx.Batch{}
	batch.Queue(`INSERT INTO workflow(id,workflow_type,workflow_version,priority,max_concurrency,status,input_type_url,input_data,fallback_type_url,fallback_data,deadline_at,result_task_key) VALUES($1,$2,$3,$4,$5,'RUNNING',$6,COALESCE($7,''::bytea),$8,$9,clock_timestamp()+($10::bigint*interval '1 microsecond'),$11)`,
		w.ID, w.Type, w.Version, w.Priority, w.MaxConcurrency, w.Input.TypeURL, w.Input.Data, nullstr(w.Fallback.TypeURL), nullbytes(w.Fallback.Data), timeoutUS, nullstr(w.ResultTaskKey))
	ids := make(map[string]string, len(tasks))
	for _, t := range tasks {
		if t.Key == "" {
			return errors.New("task key required")
		}
		if _, ok := ids[t.Key]; ok {
			return fmt.Errorf("duplicate task key %s", t.Key)
		}
		ids[t.Key] = t.ID
		batch.Queue(`INSERT INTO task(
			id,workflow_id,task_key,task_type,task_version,status,join_policy,priority,max_attempts
		) VALUES($1,$2,$3,$4,$5,'BLOCKED',$6,$7,$8)`,
			t.ID, w.ID, t.Key, t.Type, t.Version, t.JoinPolicy, t.Priority, t.MaxAttempts)
	}
	for _, t := range tasks {
		for _, p := range t.DependsOn {
			pid, ok := ids[p]
			if !ok {
				return fmt.Errorf("unknown dependency %s", p)
			}
			batch.Queue(`INSERT INTO task_dependency(task_id,depends_on_task_id) VALUES($1,$2)`, t.ID, pid)
		}
	}
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	if e = tx.SendBatch(ctx, batch).Close(); e != nil {
		return e
	}
	if e = validateAcyclic(tasks); e != nil {
		return e
	}
	return tx.Commit(ctx)
}
func nullstr(s string) any {
	if s == "" {
		return nil
	}
	return s
}
func nullbytes(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return b
}

// validateAcyclic runs after the task keys and dependency edges have been validated.
func validateAcyclic(tasks []NewTask) error {
	remaining := make(map[string]int, len(tasks))
	dependents := make(map[string][]string)
	ready := make([]string, 0, len(tasks))
	for _, task := range tasks {
		remaining[task.Key] = len(task.DependsOn)
		if len(task.DependsOn) == 0 {
			ready = append(ready, task.Key)
		}
		for _, prerequisite := range task.DependsOn {
			dependents[prerequisite] = append(dependents[prerequisite], task.Key)
		}
	}
	for i := 0; i < len(ready); i++ {
		for _, dependent := range dependents[ready[i]] {
			remaining[dependent]--
			if remaining[dependent] == 0 {
				ready = append(ready, dependent)
			}
		}
	}
	if len(ready) != len(tasks) {
		return errors.New("dependency cycle")
	}
	return nil
}

const (
	promoteEligibleTasksSQL = `SELECT t.id FROM workflow w JOIN task t ON t.workflow_id=w.id
		WHERE t.status='BLOCKED' AND w.status='RUNNING' AND w.deadline_at>clock_timestamp()
		AND NOT EXISTS (
			SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id
			WHERE d.task_id=t.id AND (
				(t.join_policy='ALL_SUCCEEDED' AND p.status<>'SUCCEEDED')
				OR (t.join_policy='ALL_SETTLED' AND p.status NOT IN ('SUCCEEDED','FAILED'))
			)
		)
		ORDER BY w.id,t.created_at,t.id LIMIT 100 FOR UPDATE OF w,t SKIP LOCKED`

	reconcileReadyWorkflowsSQL = `SELECT w.id FROM workflow w
		WHERE w.status='RUNNING' AND w.deadline_at>clock_timestamp()
		AND EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id)
		AND NOT EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED'))
		ORDER BY w.id LIMIT 100 FOR UPDATE OF w SKIP LOCKED`
)

func (s *Postgres) PromoteDependencies(ctx context.Context) error {
	_, err := s.DB.Exec(ctx, `WITH eligible AS (`+promoteEligibleTasksSQL+`) UPDATE task SET status='READY',state_changed_at_us=`+stateTimeSQL+`
		FROM eligible WHERE task.id=eligible.id`)
	return err
}

// Callers hold the workflow row (alias t is required). A READY step with an
// execution ID holds an accepted failure receipt. For other open steps the
// subquery returns no row, clearing all three receipt fields and revoking any
// active grant.
const cancelOpenStepsSetSQL = `status='CANCELLED',completed_at=clock_timestamp(),error_message=$1,
	state_changed_at_us=` + stateTimeSQL + `,lease_expires_at=NULL,
	(lease_owner,execution_id,receipt_error_message) = (
		SELECT t.lease_owner,t.execution_id,coalesce(t.error_message,'')
		WHERE t.status='READY' AND t.lease_expires_at IS NULL AND t.execution_id IS NOT NULL)`

func cancelOpenSteps(ctx context.Context, tx pgx.Tx, wid, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE task t SET `+cancelOpenStepsSetSQL+`
		WHERE workflow_id=$2 AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED')`, reason, wid)
	return err
}

func failWorkflow(ctx context.Context, tx pgx.Tx, wid string) error {
	if err := cancelOpenSteps(ctx, tx, wid, "workflow failed"); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `UPDATE workflow SET status='FAILED',running_tasks=0,error_message='task failed',
		completed_at=clock_timestamp() WHERE id=$1`, wid)
	return err
}

// ExpireWorkflows transitions up to 100 overdue workflows and their open steps
// in one statement. Locking and updating workflow before task preserves the
// workflow->task lock order and expires workflows with zero open tasks;
// statement_timestamp() with ORDER BY deadline_at LIMIT 100 keeps idx_workflow_deadline
// index range scans. Single-statement EPQ safety relies on tasks being created
// atomically with the workflow and terminal task states being irreversible.
func (s *Postgres) ExpireWorkflows(ctx context.Context) error {
	_, e := s.DB.Exec(ctx, `WITH locked AS (
			SELECT id FROM workflow
			WHERE status='RUNNING' AND deadline_at<=statement_timestamp()
			ORDER BY deadline_at LIMIT 100 FOR UPDATE SKIP LOCKED
		), expired AS (
			UPDATE workflow w SET status='FAILED',running_tasks=0,
				result_type_url=fallback_type_url,result_data=fallback_data,
				error_message=$1,completed_at=clock_timestamp()
			FROM locked WHERE w.id=locked.id
			RETURNING w.id
		) UPDATE task t SET `+cancelOpenStepsSetSQL+`
		FROM expired WHERE t.workflow_id=expired.id AND t.status NOT IN ('SUCCEEDED','FAILED','CANCELLED')`,
		"workflow deadline exceeded")
	return e
}

func (s *Postgres) ReconcileWorkflows(ctx context.Context) error {
	_, e := s.DB.Exec(ctx, `WITH ready AS (`+reconcileReadyWorkflowsSQL+`) UPDATE workflow w SET status='SUCCEEDED',
		completed_at=clock_timestamp(),
		(result_type_url,result_data)=(
			SELECT result_type_url,result_data FROM task
			WHERE workflow_id=w.id AND task_key=w.result_task_key AND status='SUCCEEDED'
		)
		FROM ready WHERE w.id=ready.id AND w.deadline_at>clock_timestamp()`)
	return e
}

// PruneCompletedWorkflows deletes up to 100 terminal workflows whose
// completed_at is older than retention; task and task_dependency rows are
// removed via ON DELETE CASCADE.
func (s *Postgres) PruneCompletedWorkflows(ctx context.Context, retention time.Duration) error {
	if retention <= 0 {
		return errors.New("workflow retention must be > 0")
	}
	retentionUS := retention.Microseconds()
	if retentionUS <= 0 {
		retentionUS = 1
	}
	_, err := s.DB.Exec(ctx, `WITH stale AS (
		SELECT w.id FROM workflow w
		WHERE w.completed_at IS NOT NULL
		AND w.completed_at<=statement_timestamp()-($1::bigint*interval '1 microsecond')
		ORDER BY w.completed_at,w.id
		LIMIT 100
		FOR UPDATE OF w SKIP LOCKED
	) DELETE FROM workflow w USING stale WHERE w.id=stale.id`, retentionUS)
	return err
}

func (s *Postgres) GetWorkflow(ctx context.Context, id string) (model.Workflow, error) {
	var w model.Workflow
	var resultType *string
	var resultData []byte
	e := s.DB.QueryRow(ctx, `SELECT id,workflow_type,workflow_version,status,
		result_type_url,result_data,deadline_at,COALESCE(error_message,'')
		FROM workflow WHERE id=$1`, id).Scan(
		&w.ID, &w.Type, &w.Version, &w.Status,
		&resultType, &resultData, &w.DeadlineAt, &w.ErrorMessage)
	if e != nil {
		return model.Workflow{}, e
	}
	if resultType != nil {
		w.Result.TypeURL = *resultType
		w.Result.Data = resultData
	}
	return w, nil
}

// CancelWorkflow cancels a running workflow and its open steps in one statement,
// preserving workflow->task lock order, zero-open-task cancellation, and the
// three-way return contract (ErrNoRows / false / true).
func (s *Postgres) CancelWorkflow(ctx context.Context, id string) (bool, error) {
	var cancelled bool
	e := s.DB.QueryRow(ctx, `WITH target AS (
			SELECT id,status FROM workflow WHERE id=$2 FOR UPDATE
		), cancelled_wf AS (
			UPDATE workflow w SET status='CANCELLED',running_tasks=0,error_message=$1,
				completed_at=clock_timestamp(),updated_at=clock_timestamp()
			FROM target WHERE w.id=target.id AND target.status='RUNNING'
			RETURNING w.id
		), cancelled_steps AS (
			UPDATE task t SET `+cancelOpenStepsSetSQL+`
			FROM cancelled_wf WHERE t.workflow_id=cancelled_wf.id AND t.status NOT IN ('SUCCEEDED','FAILED','CANCELLED')
		) SELECT status='RUNNING' FROM target`, "workflow cancelled", id).Scan(&cancelled)
	if e != nil {
		return false, e
	}
	return cancelled, nil
}

// WorkflowDetail reads both portions of the public detail from one snapshot
// via a single SQL statement, returning result_data only on the first row.
func (s *Postgres) WorkflowDetail(ctx context.Context, id string) (model.Workflow, []model.Step, error) {
	rows, err := s.DB.Query(ctx, `SELECT w.id,w.workflow_type,w.workflow_version,w.status,
		w.result_type_url,
		CASE WHEN row_number() OVER (ORDER BY t.created_at) = 1 THEN w.result_data END,
		w.deadline_at,COALESCE(w.error_message,''),
		t.task_key,t.status,COALESCE(t.error_message,''),t.state_changed_at_us
		FROM workflow w LEFT JOIN task t ON t.workflow_id=w.id
		WHERE w.id=$1 ORDER BY t.created_at`, id)
	if err != nil {
		return model.Workflow{}, nil, err
	}
	defer rows.Close()
	var w model.Workflow
	var steps []model.Step
	found := false
	for rows.Next() {
		var wid, wtype, wstatus, werr string
		var wver int
		var wdeadline time.Time
		var resultType *string
		var resultData []byte
		var stepName, stepStatus *string
		var stepMsg string
		var stepChangedAt *int64
		if err := rows.Scan(
			&wid, &wtype, &wver, &wstatus, &resultType, &resultData, &wdeadline, &werr,
			&stepName, &stepStatus, &stepMsg, &stepChangedAt,
		); err != nil {
			return model.Workflow{}, nil, err
		}
		if !found {
			found = true
			w = model.Workflow{
				ID: wid, Type: wtype, Version: wver, Status: model.Status(wstatus),
				DeadlineAt: wdeadline, ErrorMessage: werr,
			}
			if resultType != nil {
				w.Result.TypeURL = *resultType
				w.Result.Data = resultData
			}
		}
		if stepName != nil {
			steps = append(steps, model.Step{
				Name:                    *stepName,
				Status:                  model.Status(*stepStatus),
				Message:                 stepMsg,
				StateChangedAtUnixMicro: *stepChangedAt,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return model.Workflow{}, nil, err
	}
	if !found {
		return model.Workflow{}, nil, pgx.ErrNoRows
	}
	return w, steps, nil
}
