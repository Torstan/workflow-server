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
	"strings"
	"time"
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

func interval(d time.Duration) string { return fmt.Sprintf("%f seconds", d.Seconds()) }
func (s *Postgres) CreateWorkflow(ctx context.Context, w model.Workflow, tasks []NewTask) error {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return e
	}
	defer tx.Rollback(ctx)
	if w.DeadlineAt.IsZero() {
		return errors.New("workflow deadline required")
	}
	if w.MaxConcurrency <= 0 {
		w.MaxConcurrency = 1
	}
	_, e = tx.Exec(ctx, `INSERT INTO workflow(id,workflow_type,workflow_version,priority,max_concurrency,status,input_type_url,input_data,fallback_type_url,fallback_data,deadline_at,result_task_key) VALUES($1,$2,$3,$4,$5,'PENDING',$6,COALESCE($7,''::bytea),$8,$9,$10,$11)`, w.ID, w.Type, w.Version, w.Priority, w.MaxConcurrency, w.Input.TypeURL, w.Input.Data, nullstr(w.Fallback.TypeURL), nullbytes(w.Fallback.Data), w.DeadlineAt, nullstr(w.ResultTaskKey))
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
	if e = validateAcyclic(ctx, tx, w.ID); e != nil {
		return e
	}
	_, e = tx.Exec(ctx, `UPDATE workflow SET status='RUNNING' WHERE id=$1`, w.ID)
	if e != nil {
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
func validateAcyclic(ctx context.Context, tx pgx.Tx, w string) error {
	var c bool
	e := tx.QueryRow(ctx, `WITH RECURSIVE walk(node,path,cycle) AS (SELECT d.depends_on_task_id,ARRAY[d.task_id,d.depends_on_task_id],false FROM task_dependency d JOIN task t ON t.id=d.task_id WHERE t.workflow_id=$1 UNION ALL SELECT d.depends_on_task_id,w.path||d.depends_on_task_id,d.depends_on_task_id=ANY(w.path) FROM walk w JOIN task_dependency d ON d.task_id=w.node WHERE NOT w.cycle) SELECT EXISTS(SELECT 1 FROM walk WHERE cycle)`, w).Scan(&c)
	if e != nil {
		return e
	}
	if c {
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
	p := strings.Split(src, ".")
	if len(p) >= 3 && p[0] == "workflow" && p[1] == "input" {
		return protodata.Get(w, strings.Join(p[2:], "."))
	}
	if len(p) >= 4 && p[0] == "tasks" && p[2] == "output" {
		m := outs[p[1]]
		if m == nil {
			return nil, fmt.Errorf("task output %s not found", p[1])
		}
		return protodata.Get(m, strings.Join(p[3:], "."))
	}
	return nil, fmt.Errorf("unsupported source %q", src)
}

// resolveReadyStep evaluates the condition and bindings with only their referenced outputs.
// Invalid conditions and bindings fail this step and its workflow together.
func resolveReadyStep(cond, inputType string, bindings []model.Binding, workflow model.ProtoEnvelope, outputs map[string]model.ProtoEnvelope) (model.Status, []byte, error) {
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
	for name, out := range outputs {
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
	match, err := condition.Evaluate(cond, resolver.Context{WorkflowInput: wv, TaskOutputs: values})
	if err != nil {
		return model.Failed, nil, fmt.Errorf("condition: %w", err)
	}
	if !match {
		return model.Skipped, nil, nil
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

func (s *Postgres) PromoteDependencies(ctx context.Context) (int64, error) {
	var total int64
	for total < 100 {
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
			rows, err := tx.Query(ctx, `SELECT task_key,coalesce(result_type_url,''),result_data
				FROM task WHERE workflow_id=$1 AND status='SUCCEEDED'`, wid)
			if err != nil {
				return err
			}
			outputs := make(map[string]model.ProtoEnvelope)
			for rows.Next() {
				var taskKey string
				var out model.ProtoEnvelope
				if err := rows.Scan(&taskKey, &out.TypeURL, &out.Data); err != nil {
					rows.Close()
					return err
				}
				path := "tasks." + taskKey + ".output."
				referenced := strings.Contains(cond, "${"+path)
				for _, binding := range bindings {
					referenced = referenced || strings.HasPrefix(binding.Source, path)
				}
				if referenced {
					outputs[taskKey] = out
				}
			}
			if err := rows.Err(); err != nil {
				return err
			}
			state, data, cause := resolveReadyStep(cond, inputType, bindings, input, outputs)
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
			break
		}
		if err != nil {
			return total, err
		}
		total++
	}
	return total, nil
}

// All callers hold the workflow row. Closed tasks relinquish their executions,
// including their pending first report, in the same transaction as the workflow.
func cancelOpenSteps(ctx context.Context, tx pgx.Tx, wid, reason string) error {
	_, err := tx.Exec(ctx, `UPDATE task SET status='CANCELLED',completed_at=clock_timestamp(),error_message=$2,
		state_changed_at_us=`+stateTimeSQL+`,lease_owner=NULL,lease_expires_at=NULL,execution_id=NULL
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

func (s *Postgres) ExpireWorkflows(ctx context.Context) (int64, error) {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return 0, e
	}
	defer tx.Rollback(ctx)
	rows, e := tx.Query(ctx, `SELECT id FROM workflow WHERE status IN ('RUNNING','REPORTING')
		AND deadline_at<=clock_timestamp() ORDER BY id FOR UPDATE SKIP LOCKED`)
	if e != nil {
		return 0, e
	}
	ids, e := pgx.CollectRows(rows, pgx.RowTo[string])
	if e != nil {
		return 0, e
	}
	for _, id := range ids {
		if e = cancelOpenSteps(ctx, tx, id, "workflow deadline exceeded"); e != nil {
			return 0, e
		}
		_, e = tx.Exec(ctx, `UPDATE workflow SET status='FAILED',running_tasks=0,result_type_url=fallback_type_url,result_data=fallback_data,error_message='workflow deadline exceeded',completed_at=now() WHERE id=$1`, id)
		if e != nil {
			return 0, e
		}
	}
	if e = tx.Commit(ctx); e != nil {
		return 0, e
	}
	return int64(len(ids)), nil
}
func (s *Postgres) ReconcileWorkflows(ctx context.Context) error {
	_, e := s.DB.Exec(ctx, `UPDATE workflow w SET status='REPORTING',
		(result_type_url,result_data)=(SELECT result_type_url,result_data FROM task WHERE workflow_id=w.id AND task_key=w.result_task_key)
		WHERE w.status='RUNNING' AND w.deadline_at>clock_timestamp()
		AND EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id)
		AND NOT EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id AND status NOT IN ('SUCCEEDED','SKIPPED'))`)
	return e
}
func (s *Postgres) ClaimReports(ctx context.Context, owner string, limit int, lease time.Duration) ([]model.Workflow, error) {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return nil, e
	}
	defer tx.Rollback(ctx)
	rows, e := tx.Query(ctx, `WITH picked AS (SELECT id FROM workflow WHERE status='REPORTING' AND report_next_at<=now() AND deadline_at>now() AND (report_lease_expires_at IS NULL OR report_lease_expires_at<now()) ORDER BY updated_at FOR UPDATE SKIP LOCKED LIMIT $1) UPDATE workflow w SET report_lease_owner=$2,report_lease_expires_at=now()+$3::interval,report_attempt=report_attempt+1 FROM picked p WHERE w.id=p.id RETURNING w.id,w.workflow_type,w.workflow_version,w.status,COALESCE(w.result_type_url,''),COALESCE(w.result_data,''::bytea)`, limit, owner, interval(lease))
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []model.Workflow
	for rows.Next() {
		var w model.Workflow
		if e = rows.Scan(&w.ID, &w.Type, &w.Version, &w.Status, &w.Result.TypeURL, &w.Result.Data); e != nil {
			return nil, e
		}
		out = append(out, w)
	}
	if e = rows.Err(); e != nil {
		return nil, e
	}
	if e = tx.Commit(ctx); e != nil {
		return nil, e
	}
	return out, nil
}
func (s *Postgres) ReportSucceeded(ctx context.Context, id, owner string) error {
	tag, e := s.DB.Exec(ctx, `UPDATE workflow SET status='SUCCEEDED',completed_at=now(),report_lease_owner=NULL,report_lease_expires_at=NULL WHERE id=$1 AND status='REPORTING' AND report_lease_owner=$2`, id, owner)
	if e == nil && tag.RowsAffected() != 1 {
		return errors.New("report lease lost")
	}
	return e
}
func (s *Postgres) ReportFailed(ctx context.Context, id, owner string, cause error, base time.Duration) error {
	tag, e := s.DB.Exec(ctx, `UPDATE workflow SET report_error=$3,report_next_at=now()+$4::interval,report_lease_owner=NULL,report_lease_expires_at=NULL WHERE id=$1 AND status='REPORTING' AND report_lease_owner=$2`, id, owner, cause.Error(), interval(base))
	if e == nil && tag.RowsAffected() != 1 {
		return errors.New("report lease lost")
	}
	return e
}
func (s *Postgres) GC(ctx context.Context, succ, fail time.Time, batch int) (int64, error) {
	tag, e := s.DB.Exec(ctx, `DELETE FROM workflow WHERE id IN(SELECT id FROM workflow WHERE (status='SUCCEEDED' AND completed_at<$1) OR (status IN ('FAILED','CANCELLED') AND completed_at<$2) ORDER BY completed_at LIMIT $3)`, succ, fail, batch)
	return tag.RowsAffected(), e
}

const workflowQuery = `SELECT id,workflow_type,workflow_version,priority,max_concurrency,status,
		input_type_url,input_data,COALESCE(result_task_key,''),result_type_url,result_data,fallback_type_url,fallback_data,
		deadline_at,COALESCE(error_message,''),report_attempt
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
		&w.DeadlineAt, &w.ErrorMessage, &w.ReportAttempt)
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
	if errors.Is(e, pgx.ErrNoRows) {
		return false, e
	}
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
