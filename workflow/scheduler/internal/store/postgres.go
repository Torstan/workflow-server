package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"workflow-server/workflow"
)

// Postgres locks workflow rows before task rows when a transaction updates both.
type Postgres struct{ DB *pgxpool.Pool }

type NewTask struct {
	ID string
	workflow.TaskDefinition
}

func (s *Postgres) CreateWorkflow(ctx context.Context, id string, c workflow.CreateRequest, tasks []NewTask) error {
	timeoutUS := max(int64(1), c.Timeout.Microseconds())
	batch := &pgx.Batch{}
	batch.Queue(`INSERT INTO workflow(id,workflow_type,workflow_version,priority,max_concurrency,status,input_type_url,input_data,fallback_type_url,fallback_data,deadline_at,result_task_key) VALUES($1,$2,$3,$4,$5,'RUNNING',$6,COALESCE($7,''::bytea),$8,$9,clock_timestamp()+($10::bigint*interval '1 microsecond'),$11)`,
		id, c.Type, c.Version, c.Priority, c.MaxConcurrency, c.Input.TypeURL, c.Input.Data, nullstr(c.Fallback.TypeURL), nullbytes(c.Fallback.Data), timeoutUS, nullstr(c.ResultTaskKey))
	ids := make(map[string]string, len(tasks))
	for _, t := range tasks {
		if t.Key == "" {
			return fmt.Errorf("%w: task key required", workflow.ErrInvalidWorkflow)
		}
		if _, ok := ids[t.Key]; ok {
			return fmt.Errorf("%w: duplicate task key %s", workflow.ErrInvalidWorkflow, t.Key)
		}
		ids[t.Key] = t.ID
		status := workflow.Ready
		if len(t.DependsOn) > 0 {
			status = workflow.Blocked
		}
		batch.Queue(`INSERT INTO task(
			id,workflow_id,task_key,task_type,task_version,status,join_policy,workflow_priority,priority,max_attempts
		) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
			t.ID, id, t.Key, t.Type, t.Version, status, t.JoinPolicy, c.Priority, t.Priority, t.MaxAttempts)
	}
	for _, t := range tasks {
		seenDeps := make(map[string]struct{}, len(t.DependsOn))
		for _, p := range t.DependsOn {
			pid, ok := ids[p]
			if !ok {
				return fmt.Errorf("%w: unknown dependency %s", workflow.ErrInvalidWorkflow, p)
			}
			if p == t.Key {
				return fmt.Errorf("%w: self dependency %s", workflow.ErrInvalidWorkflow, p)
			}
			if _, dup := seenDeps[p]; dup {
				return fmt.Errorf("%w: duplicate dependency %s on %s", workflow.ErrInvalidWorkflow, p, t.Key)
			}
			seenDeps[p] = struct{}{}
			batch.Queue(`INSERT INTO task_dependency(task_id,depends_on_task_id) VALUES($1,$2)`, t.ID, pid)
		}
	}
	if err := validateAcyclic(tasks); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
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

// validateAcyclic runs after task keys and dependency edges have been validated.
func validateAcyclic(tasks []NewTask) error {
	remaining := make(map[string]int, len(tasks))
	dependents := make(map[string][]string)
	ready := make([]string, 0, len(tasks))
	for _, task := range tasks {
		remaining[task.Key] = len(task.DependsOn)
		if len(task.DependsOn) == 0 {
			ready = append(ready, task.Key)
		}
		for _, pre := range task.DependsOn {
			dependents[pre] = append(dependents[pre], task.Key)
		}
	}
	for i := 0; i < len(ready); i++ {
		for _, dep := range dependents[ready[i]] {
			if remaining[dep]--; remaining[dep] == 0 {
				ready = append(ready, dep)
			}
		}
	}
	if len(ready) != len(tasks) {
		return fmt.Errorf("%w: dependency cycle", workflow.ErrInvalidWorkflow)
	}
	return nil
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

func failWorkflow(ctx context.Context, tx pgx.Tx, wid string) error {
	_, err := tx.Exec(ctx, `WITH failed AS (
			UPDATE workflow SET status='FAILED',running_tasks=0,error_message='task failed',
				completed_at=clock_timestamp() WHERE id=$2 RETURNING id
		) UPDATE task t SET `+cancelOpenStepsSetSQL+`
		FROM failed WHERE t.workflow_id=failed.id AND t.status NOT IN ('SUCCEEDED','FAILED','CANCELLED')`,
		"workflow failed", wid)
	return err
}

// ExpireWorkflows transitions up to 100 overdue workflows and their open steps
// in one statement. Locking and updating workflow before task preserves the
// workflow->task lock order and expires workflows with zero open tasks;
// statement_timestamp() with ORDER BY deadline_at LIMIT 100 keeps idx_workflow_deadline
// index range scans. Single-statement EPQ safety relies on tasks being created
// atomically with the workflow and terminal task states being irreversible.
func (s *Postgres) ExpireWorkflows(ctx context.Context) error {
	_, err := s.DB.Exec(ctx, `WITH locked AS (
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
	return err
}

// PruneCompletedWorkflows deletes up to 100 terminal workflows whose
// completed_at is older than retention; task and task_dependency rows are
// removed via ON DELETE CASCADE.
func (s *Postgres) PruneCompletedWorkflows(ctx context.Context, retention time.Duration) error {
	if retention <= 0 {
		return errors.New("workflow retention must be > 0")
	}
	_, err := s.DB.Exec(ctx, `WITH stale AS (
		SELECT w.id FROM workflow w
		WHERE w.completed_at IS NOT NULL
		AND w.completed_at<=statement_timestamp()-($1::bigint*interval '1 microsecond')
		ORDER BY w.completed_at,w.id
		LIMIT 100
		FOR UPDATE OF w SKIP LOCKED
	) DELETE FROM workflow w USING stale WHERE w.id=stale.id`, max(int64(1), retention.Microseconds()))
	return err
}

func (s *Postgres) GetWorkflow(ctx context.Context, id string) (workflow.Info, workflow.ProtoEnvelope, error) {
	var info workflow.Info
	var resultType *string
	var resultData []byte
	err := s.DB.QueryRow(ctx, `SELECT id,workflow_type,workflow_version,status,
		result_type_url,result_data,deadline_at,COALESCE(error_message,'')
		FROM workflow WHERE id=$1`, id).Scan(
		&info.ID, &info.Type, &info.Version, &info.Status,
		&resultType, &resultData, &info.DeadlineAt, &info.ErrorMessage)
	if err != nil {
		return workflow.Info{}, workflow.ProtoEnvelope{}, err
	}
	var out workflow.ProtoEnvelope
	if resultType != nil {
		out = workflow.ProtoEnvelope{TypeURL: *resultType, Data: resultData}
	}
	return info, out, nil
}

// CancelWorkflow cancels a running workflow and its open steps in one statement,
// preserving workflow->task lock order, zero-open-task cancellation, and the
// three-way return contract (ErrNoRows / false / true).
func (s *Postgres) CancelWorkflow(ctx context.Context, id string) (bool, error) {
	var cancelled bool
	err := s.DB.QueryRow(ctx, `WITH target AS (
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
	return cancelled, err
}

// WorkflowDetail reads workflow summary, steps, and direct DAG edges from one
// snapshot via a single SQL statement.
func (s *Postgres) WorkflowDetail(ctx context.Context, id string) (workflow.Detail, error) {
	rows, err := s.DB.Query(ctx, `SELECT w.id,w.workflow_type,w.workflow_version,w.status,
		w.deadline_at,COALESCE(w.error_message,''),
		t.task_key,t.task_type,t.task_version,t.status,t.attempt,t.max_attempts,
		COALESCE(t.error_message,''),t.result_type_url,t.result_data,
		t.state_changed_at_us,t.join_policy,
		COALESCE(ARRAY(
			SELECT up.task_key
			FROM task_dependency d
			JOIN task up ON up.id=d.depends_on_task_id
			WHERE d.task_id=t.id
			ORDER BY up.task_key
		),'{}'::text[])
		FROM workflow w LEFT JOIN task t ON t.workflow_id=w.id
		WHERE w.id=$1 ORDER BY t.created_at,t.task_key`, id)
	if err != nil {
		return workflow.Detail{}, err
	}
	defer rows.Close()
	var detail workflow.Detail
	found := false
	for rows.Next() {
		var info workflow.Info
		var stepName, stepType, stepStatus, stepResultType, stepJoinPolicy *string
		var stepVersion, stepAttempt, stepMaxAttempts *int
		var stepMsg string
		var stepResultData []byte
		var stepChangedAt *int64
		var stepDeps []string
		if err := rows.Scan(
			&info.ID, &info.Type, &info.Version, &info.Status, &info.DeadlineAt, &info.ErrorMessage,
			&stepName, &stepType, &stepVersion, &stepStatus, &stepAttempt, &stepMaxAttempts,
			&stepMsg, &stepResultType, &stepResultData, &stepChangedAt, &stepJoinPolicy, &stepDeps,
		); err != nil {
			return workflow.Detail{}, err
		}
		if !found {
			found = true
			detail.Info = info
		}
		if stepName != nil {
			if len(stepDeps) == 0 {
				stepDeps = nil
			}
			var output workflow.ProtoEnvelope
			if stepResultType != nil {
				output = workflow.ProtoEnvelope{TypeURL: *stepResultType, Data: stepResultData}
			}
			detail.Steps = append(detail.Steps, workflow.Step{
				Name:                    *stepName,
				Type:                    *stepType,
				Version:                 *stepVersion,
				Status:                  workflow.Status(*stepStatus),
				Attempt:                 *stepAttempt,
				MaxAttempts:             *stepMaxAttempts,
				Message:                 stepMsg,
				Output:                  output,
				DependsOn:               stepDeps,
				JoinPolicy:              workflow.JoinPolicy(*stepJoinPolicy),
				StateChangedAtUnixMicro: *stepChangedAt,
			})
		}
	}
	if err := rows.Err(); err != nil {
		return workflow.Detail{}, err
	}
	if !found {
		return workflow.Detail{}, pgx.ErrNoRows
	}
	return detail, nil
}

// ListWorkflows queries workflows ordered by (created_at DESC, id DESC) with optional
// status/type filters and keyset cursor pagination.
func (s *Postgres) ListWorkflows(ctx context.Context, status workflow.Status, workflowType string, cursorAt *time.Time, cursorID string, limit int) ([]workflow.ListItem, bool, error) {
	rows, err := s.DB.Query(ctx, `SELECT id,workflow_type,workflow_version,status,
		created_at,deadline_at,completed_at,COALESCE(error_message,'')
		FROM workflow
		WHERE ($1='' OR status=$1)
			AND ($2='' OR workflow_type=$2)
			AND ($3::timestamptz IS NULL OR (created_at,id)<($3,$4))
		ORDER BY created_at DESC,id DESC
		LIMIT $5`, string(status), workflowType, cursorAt, cursorID, limit+1)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	items := make([]workflow.ListItem, 0, min(limit, 32))
	hasMore := false
	for rows.Next() {
		var item workflow.ListItem
		if err := rows.Scan(
			&item.ID, &item.Type, &item.Version, &item.Status,
			&item.CreatedAt, &item.DeadlineAt, &item.CompletedAt, &item.ErrorMessage,
		); err != nil {
			return nil, false, err
		}
		if len(items) == limit {
			hasMore = true
			break
		}
		items = append(items, item)
	}
	return items, hasMore, rows.Err()
}

// RetryFailedStep atomically resets a FAILED step in a FAILED workflow to READY,
// restores cascade-CANCELLED steps according to their dependency readiness, and
// transitions the workflow back to RUNNING while preserving workflow->task lock order.
func (s *Postgres) RetryFailedStep(ctx context.Context, workflowID, stepKey string, timeout time.Duration) error {
	var timeoutUS int64
	if timeout > 0 {
		timeoutUS = max(int64(1), timeout.Microseconds())
	}
	return pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
		var wfStatus workflow.Status
		if err := tx.QueryRow(ctx, `SELECT status FROM workflow WHERE id=$1 FOR UPDATE`, workflowID).Scan(&wfStatus); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return workflow.ErrWorkflowNotFound
			}
			return err
		}
		if wfStatus != workflow.Failed {
			return fmt.Errorf("%w: workflow status is %s", workflow.ErrRetryConflict, wfStatus)
		}

		rows, err := tx.Query(ctx, `SELECT id,task_key,status FROM task WHERE workflow_id=$1 ORDER BY id FOR UPDATE`, workflowID)
		if err != nil {
			return err
		}
		var targetID string
		var targetStatus workflow.Status
		found := false
		for rows.Next() {
			var id, key string
			var st workflow.Status
			if err := rows.Scan(&id, &key, &st); err != nil {
				rows.Close()
				return err
			}
			if key == stepKey {
				targetID = id
				targetStatus = st
				found = true
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		if !found {
			return workflow.ErrStepNotFound
		}
		if targetStatus != workflow.Failed {
			return fmt.Errorf("%w: step %q status is %s", workflow.ErrRetryConflict, stepKey, targetStatus)
		}

		var otherFatalFailed bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM task t
			WHERE t.workflow_id=$1 AND t.id<>$2 AND t.status='FAILED'
				AND (
					NOT EXISTS (SELECT 1 FROM task_dependency d WHERE d.depends_on_task_id=t.id)
					OR EXISTS (SELECT 1 FROM task_dependency d JOIN task c ON c.id=d.task_id WHERE d.depends_on_task_id=t.id AND c.join_policy<>'ALL_SETTLED')
				)
		)`, workflowID, targetID).Scan(&otherFatalFailed); err != nil {
			return err
		}
		if otherFatalFailed {
			return fmt.Errorf("%w: another fatal failed step remains in workflow", workflow.ErrRetryConflict)
		}

		var settledDownstream bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (
			SELECT 1 FROM task_dependency d
			JOIN task c ON c.id=d.task_id
			WHERE d.depends_on_task_id=$1 AND c.status IN ('SUCCEEDED','FAILED')
		)`, targetID).Scan(&settledDownstream); err != nil {
			return err
		}
		if settledDownstream {
			return fmt.Errorf("%w: downstream step already settled for %q", workflow.ErrRetryConflict, stepKey)
		}

		if _, err := tx.Exec(ctx, `UPDATE workflow SET
			status='RUNNING',running_tasks=0,error_message=NULL,completed_at=NULL,
			result_type_url=NULL,result_data=NULL,updated_at=clock_timestamp(),
			deadline_at=CASE
				WHEN $2::bigint>0 THEN clock_timestamp()+($2::bigint*interval '1 microsecond')
				WHEN deadline_at>clock_timestamp() THEN deadline_at
				ELSE clock_timestamp()+GREATEST(deadline_at-created_at,interval '1 second')
			END
			WHERE id=$1`, workflowID, timeoutUS); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE task SET
			status=CASE WHEN id=$2 THEN 'READY' ELSE 'BLOCKED' END,
			max_attempts=CASE WHEN id=$2 THEN GREATEST(max_attempts,attempt)+1 ELSE GREATEST(max_attempts,attempt+1) END,
			lease_owner=NULL,execution_id=NULL,lease_expires_at=NULL,
			error_message=NULL,receipt_error_message=NULL,
			result_type_url=NULL,result_data=NULL,completed_at=NULL,
			state_changed_at_us=`+stateTimeSQL+`
			WHERE workflow_id=$1 AND (id=$2 OR status='CANCELLED')`, workflowID, targetID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE task t SET
			status='READY',state_changed_at_us=`+stateTimeSQL+`
			WHERE t.workflow_id=$1 AND t.status='BLOCKED'
				AND NOT EXISTS (
					SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id
					WHERE d.task_id=t.id AND (
						(t.join_policy='ALL_SUCCEEDED' AND p.status<>'SUCCEEDED')
						OR (t.join_policy='ALL_SETTLED' AND p.status NOT IN ('SUCCEEDED','FAILED'))
					)
				)`, workflowID)
		return err
	})
}
