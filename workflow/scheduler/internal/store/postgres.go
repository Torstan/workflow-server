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
		t.task_key,t.status,COALESCE(t.error_message,''),t.result_type_url,t.result_data,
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
		var stepName, stepStatus, stepResultType, stepJoinPolicy *string
		var stepMsg string
		var stepResultData []byte
		var stepChangedAt *int64
		var stepDeps []string
		if err := rows.Scan(
			&info.ID, &info.Type, &info.Version, &info.Status, &info.DeadlineAt, &info.ErrorMessage,
			&stepName, &stepStatus, &stepMsg, &stepResultType, &stepResultData, &stepChangedAt, &stepJoinPolicy, &stepDeps,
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
				Status:                  workflow.Status(*stepStatus),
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
