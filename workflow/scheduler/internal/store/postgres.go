package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"workflowmvp/workflow/internal/condition"
	"workflowmvp/workflow/internal/model"
	"workflowmvp/workflow/internal/protodata"
	"workflowmvp/workflow/internal/resolver"
)

// Postgres locks workflow rows before task rows when a transaction updates both.
type Postgres struct{ DB *pgxpool.Pool }
type NewTask struct {
	ID, Key, Type         string
	Version               int
	InputTypeURL          string
	Bindings              []model.Binding
	Condition             string
	Priority, MaxAttempts int
	DependsOn             []string
}

func (s *Postgres) CreateWorkflow(ctx context.Context, w model.Workflow, tasks []NewTask) error {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	if w.DeadlineAt.IsZero() {
		return errors.New("workflow deadline required")
	}
	_, e = tx.Exec(ctx, `INSERT INTO workflow(id,workflow_type,workflow_version,priority,max_concurrency,status,input_type_url,input_data,fallback_type_url,fallback_data,deadline_at,result_task_key) VALUES($1,$2,$3,$4,$5,'RUNNING',$6,COALESCE($7,''::bytea),$8,$9,$10,$11)`, w.ID, w.Type, w.Version, w.Priority, w.MaxConcurrency, w.Input.TypeURL, w.Input.Data, nullstr(w.Fallback.TypeURL), nullbytes(w.Fallback.Data), w.DeadlineAt, nullstr(w.ResultTaskKey))
	if e != nil {
		return e
	}
	ids := map[string]string{}
	for _, t := range tasks {
		if t.Key == "" {
			return errors.New("task key required")
		}
		if _, ok := ids[t.Key]; ok {
			return fmt.Errorf("duplicate task key %s", t.Key)
		}
		ids[t.Key] = t.ID
		b, _ := json.Marshal(t.Bindings)
		_, e = tx.Exec(ctx, `INSERT INTO task(
			id,workflow_id,task_key,task_type,task_version,status,input_type_url,input_bindings,condition,priority,max_attempts
		) VALUES($1,$2,$3,$4,$5,'BLOCKED',$6,$7,$8,$9,$10)`,
			t.ID, w.ID, t.Key, t.Type, t.Version, t.InputTypeURL, b, t.Condition, t.Priority, t.MaxAttempts)
		if e != nil {
			return e
		}
	}
	for _, t := range tasks {
		for _, p := range t.DependsOn {
			pid, ok := ids[p]
			if !ok {
				return fmt.Errorf("unknown dependency %s", p)
			}
			if _, e = tx.Exec(ctx, `INSERT INTO task_dependency(task_id,depends_on_task_id) VALUES($1,$2)`, t.ID, pid); e != nil {
				return e
			}
		}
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
func toAny(m proto.Message) (any, error) {
	b, e := protojson.Marshal(m)
	if e != nil {
		return nil, e
	}
	var v any
	e = json.Unmarshal(b, &v)
	return v, e
}
func sourceValue(src string, w proto.Message, outs map[string]proto.Message) (any, error) {
	taskKey, fields, ok := resolver.SplitPath(src)
	if !ok {
		return nil, fmt.Errorf("unsupported source %q", src)
	}
	if taskKey == "" {
		return protodata.Get(w, fields)
	}
	m := outs[taskKey]
	if m == nil {
		return nil, fmt.Errorf("task output %s not found", taskKey)
	}
	return protodata.Get(m, fields)
}

// resolveReadyStep evaluates the condition before preparing the step input.
// Invalid conditions and bindings fail this step and its workflow together.
func resolveReadyStep(cond condition.Expression, conditionKeys []string, inputType string, bindings []model.Binding, workflow model.ProtoEnvelope, outputs map[string]model.ProtoEnvelope) (model.Status, []byte, error) {
	wm, err := protodata.New(workflow)
	if err != nil {
		return model.Failed, nil, err
	}
	wv, err := toAny(wm)
	if err != nil {
		return model.Failed, nil, err
	}
	messages := make(map[string]proto.Message)
	values := make(map[string]any)
	for _, name := range conditionKeys {
		out, ok := outputs[name]
		if !ok || messages[name] != nil {
			continue
		}
		m, err := protodata.New(out)
		if err != nil {
			return model.Failed, nil, err
		}
		messages[name] = m
		values[name], err = toAny(m)
		if err != nil {
			return model.Failed, nil, err
		}
	}
	match, err := cond.Evaluate(resolver.Context{WorkflowInput: wv, TaskOutputs: values})
	if err != nil {
		return model.Failed, nil, fmt.Errorf("condition: %w", err)
	}
	if !match {
		return model.Skipped, nil, nil
	}
	for name, out := range outputs {
		if messages[name] != nil {
			continue
		}
		m, err := protodata.New(out)
		if err != nil {
			return model.Failed, nil, err
		}
		messages[name] = m
	}
	target, err := protodata.Empty(inputType)
	if err != nil {
		return model.Failed, nil, err
	}
	for _, b := range bindings {
		v, err := sourceValue(b.Source, wm, messages)
		if err != nil {
			return model.Failed, nil, fmt.Errorf("resolve protobuf input: %w", err)
		}
		if err := protodata.Set(target, b.Target, v); err != nil {
			return model.Failed, nil, fmt.Errorf("resolve protobuf input: %w", err)
		}
	}
	data, err := proto.Marshal(target)
	if err != nil {
		return model.Failed, nil, err
	}
	return model.Ready, data, nil
}

func readStepOutputs(ctx context.Context, tx pgx.Tx, wid string, keys []string, bindings []model.Binding) (map[string]model.ProtoEnvelope, error) {
	for _, binding := range bindings {
		if key, _, ok := resolver.SplitPath(binding.Source); ok && key != "" {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	rows, err := tx.Query(ctx, `SELECT task_key,coalesce(result_type_url,''),result_data FROM task
		WHERE workflow_id=$1 AND status='SUCCEEDED' AND task_key=ANY($2::text[])`, wid, keys)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	outputs := make(map[string]model.ProtoEnvelope)
	for rows.Next() {
		var key string
		var out model.ProtoEnvelope
		if err := rows.Scan(&key, &out.TypeURL, &out.Data); err != nil {
			return nil, err
		}
		outputs[key] = out
	}
	return outputs, rows.Err()
}

func (s *Postgres) PromoteDependencies(ctx context.Context) error {
	for range 100 {
		err := pgx.BeginFunc(ctx, s.DB, func(tx pgx.Tx) error {
			var id, wid, cond, inputType string
			var bindings []model.Binding
			var input model.ProtoEnvelope
			err := tx.QueryRow(ctx, `SELECT t.id,t.workflow_id,t.condition,t.input_type_url,t.input_bindings,w.input_type_url,w.input_data
				FROM workflow w JOIN task t ON t.workflow_id=w.id WHERE t.status='BLOCKED' AND w.status='RUNNING'
				AND w.deadline_at>clock_timestamp() AND NOT EXISTS (SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id
					WHERE d.task_id=t.id AND p.status NOT IN ('SUCCEEDED','SKIPPED'))
				ORDER BY t.created_at,t.id LIMIT 1 FOR UPDATE OF w,t SKIP LOCKED`).
				Scan(&id, &wid, &cond, &inputType, &bindings, &input.TypeURL, &input.Data)
			if err != nil {
				return err
			}
			expr, cause := condition.Tokenize(cond)
			state := model.Failed
			var data []byte
			if cause != nil {
				cause = fmt.Errorf("condition: %w", cause)
			} else {
				conditionKeys := expr.ReferencedTasks()
				outputs, err := readStepOutputs(ctx, tx, wid, conditionKeys, bindings)
				if err != nil {
					return err
				}
				state, data, cause = resolveReadyStep(expr, conditionKeys, inputType, bindings, input, outputs)
			}
			var message any
			if cause != nil {
				message = cause.Error()
			}
			_, err = tx.Exec(ctx, `UPDATE task SET status=$2::varchar,resolved_input_data=$3,error_message=$4,
				state_changed_at_us=`+stateTimeSQL+`,completed_at=CASE WHEN $2::varchar IN ('FAILED','SKIPPED') THEN clock_timestamp() END
				WHERE id=$1`, id, state, data, message)
			if err == nil && state == model.Failed {
				return failWorkflow(ctx, tx, wid)
			}
			return err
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

// Callers hold the workflow row. An unreserved READY step with an execution ID
// holds an accepted failure receipt. For other open steps the subquery returns
// no row, clearing all three receipt fields and revoking any active grant.
func cancelOpenSteps(ctx context.Context, tx pgx.Tx, wid, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE task t SET status='CANCELLED',completed_at=clock_timestamp(),error_message=$2,
		state_changed_at_us=`+stateTimeSQL+`,lease_expires_at=NULL,
		(lease_owner,execution_id,receipt_error_message) = (
			SELECT t.lease_owner,t.execution_id,coalesce(t.error_message,'')
			WHERE t.status='READY' AND t.lease_expires_at IS NULL AND t.execution_id IS NOT NULL)
		WHERE workflow_id=$1 AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED','SKIPPED')`, wid, reason)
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

func (s *Postgres) ExpireWorkflows(ctx context.Context) error {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	rows, e := tx.Query(ctx, `SELECT id FROM workflow WHERE status IN ('RUNNING','REPORTING')
		AND deadline_at<=clock_timestamp() ORDER BY id FOR UPDATE SKIP LOCKED`)
	if e != nil {
		return e
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return e
	}
	for _, id := range ids {
		if e = cancelOpenSteps(ctx, tx, id, "workflow deadline exceeded"); e != nil {
			return e
		}
		_, e = tx.Exec(ctx, `UPDATE workflow SET status='FAILED',running_tasks=0,result_type_url=fallback_type_url,result_data=fallback_data,error_message='workflow deadline exceeded',completed_at=now() WHERE id=$1`, id)
		if e != nil {
			return e
		}
	}
	return tx.Commit(ctx)
}
func (s *Postgres) ReconcileWorkflows(ctx context.Context) error {
	_, e := s.DB.Exec(ctx, `UPDATE workflow w SET status='REPORTING',
		(result_type_url,result_data)=(SELECT result_type_url,result_data FROM task WHERE workflow_id=w.id AND task_key=w.result_task_key)
		WHERE w.status='RUNNING' AND w.deadline_at>clock_timestamp()
		AND EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id)
		AND NOT EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id AND status NOT IN ('SUCCEEDED','SKIPPED'))`)
	return e
}
func (s *Postgres) CompleteReportingWorkflows(ctx context.Context, limit int) error {
	_, err := s.DB.Exec(ctx, `WITH ready AS (
		SELECT id FROM workflow WHERE status='REPORTING' AND deadline_at>statement_timestamp()
		ORDER BY updated_at LIMIT $1 FOR UPDATE SKIP LOCKED
	) UPDATE workflow w SET status='SUCCEEDED',completed_at=clock_timestamp()
		FROM ready WHERE w.id=ready.id AND w.deadline_at>clock_timestamp()`, limit)
	return err
}

const workflowQuery = `SELECT id,workflow_type,workflow_version,priority,max_concurrency,status,
		input_type_url,input_data,COALESCE(result_task_key,''),result_type_url,result_data,fallback_type_url,fallback_data,
		deadline_at,COALESCE(error_message,'')
		FROM workflow WHERE id=$1`

func (s *Postgres) GetWorkflow(ctx context.Context, id string) (model.Workflow, error) {
	return scanWorkflow(s.DB.QueryRow(ctx, workflowQuery, id))
}

func scanWorkflow(row pgx.Row) (model.Workflow, error) {
	var w model.Workflow
	var resultType, fallbackType *string
	var resultData, fallbackData []byte
	e := row.Scan(
		&w.ID, &w.Type, &w.Version, &w.Priority, &w.MaxConcurrency, &w.Status,
		&w.Input.TypeURL, &w.Input.Data, &w.ResultTaskKey, &resultType, &resultData, &fallbackType, &fallbackData,
		&w.DeadlineAt, &w.ErrorMessage)
	if e != nil {
		return model.Workflow{}, e
	}
	if resultType != nil {
		w.Result.TypeURL = *resultType
		w.Result.Data = resultData
	}
	if fallbackType != nil {
		w.Fallback.TypeURL = *fallbackType
		w.Fallback.Data = fallbackData
	}
	return w, nil
}

func (s *Postgres) CancelWorkflow(ctx context.Context, id string) (bool, error) {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return false, e
	}
	defer tx.Rollback(ctx)
	var status model.Status
	e = tx.QueryRow(ctx, `SELECT status FROM workflow WHERE id=$1 FOR UPDATE`, id).Scan(&status)
	if e != nil {
		return false, e
	}
	if status == model.Succeeded || status == model.Failed || status == model.Cancelled {
		return false, nil
	}
	e = cancelOpenSteps(ctx, tx, id, "workflow cancelled")
	if e != nil {
		return false, e
	}
	_, e = tx.Exec(ctx, `UPDATE workflow SET status='CANCELLED',running_tasks=0,error_message='workflow cancelled',
		completed_at=now(),updated_at=now() WHERE id=$1`, id)
	if e != nil {
		return false, e
	}
	return true, tx.Commit(ctx)
}

type StepView struct {
	Name                    string
	Status                  model.Status
	Message                 string
	StateChangedAtUnixMicro int64
}

// WorkflowDetail reads both portions of the public detail from one snapshot:
// concurrent terminal transitions may change the workflow and several steps.
func (s *Postgres) WorkflowDetail(ctx context.Context, id string) (model.Workflow, []StepView, error) {
	var w model.Workflow
	var steps []StepView
	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := pgx.BeginTxFunc(ctx, s.DB, opts, func(tx pgx.Tx) error {
		var err error
		w, err = scanWorkflow(tx.QueryRow(ctx, workflowQuery, id))
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT task_key,status,COALESCE(error_message,''),state_changed_at_us
			FROM task WHERE workflow_id=$1 ORDER BY created_at`, id)
		if err != nil {
			return err
		}
		steps, err = pgx.CollectRows(rows, pgx.RowToStructByPos[StepView])
		return err
	})
	if err != nil {
		return model.Workflow{}, nil, err
	}
	return w, steps, nil
}
