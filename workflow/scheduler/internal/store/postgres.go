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
func (s *Postgres) PromoteDependencies(ctx context.Context) (int64, error) {
	var total int64
	for {
		tag, e := s.DB.Exec(ctx, `UPDATE task t SET status='CANCELLED',completed_at=now(),error_message='dependency failed or cancelled' WHERE t.status='BLOCKED' AND EXISTS(SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id WHERE d.task_id=t.id AND p.status IN ('FAILED','CANCELLED'))`)
		if e != nil {
			return total, e
		}
		n := tag.RowsAffected()
		total += n
		if n == 0 {
			break
		}
	}
	for i := 0; i < 100; i++ {
		tx, e := s.DB.Begin(ctx)
		if e != nil {
			return total, e
		}
		var id, wid, cond, inputType, wType string
		var bindingsRaw, wData []byte
		e = tx.QueryRow(ctx, `SELECT t.id,t.workflow_id,t.condition,t.input_type_url,t.input_bindings,w.input_type_url,w.input_data FROM task t JOIN workflow w ON w.id=t.workflow_id WHERE t.status='BLOCKED' AND w.status='RUNNING' AND NOT EXISTS(SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id WHERE d.task_id=t.id AND p.status NOT IN ('SUCCEEDED','SKIPPED')) ORDER BY t.created_at FOR UPDATE OF t SKIP LOCKED LIMIT 1`).Scan(&id, &wid, &cond, &inputType, &bindingsRaw, &wType, &wData)
		if errors.Is(e, pgx.ErrNoRows) {
			tx.Rollback(ctx)
			break
		}
		if e != nil {
			tx.Rollback(ctx)
			return total, e
		}
		wm, e := protodata.New(model.ProtoEnvelope{TypeURL: wType, Data: wData})
		if e != nil {
			tx.Rollback(ctx)
			return total, e
		}
		var bs []model.Binding
		if e = json.Unmarshal(bindingsRaw, &bs); e != nil {
			tx.Rollback(ctx)
			return total, e
		}
		outs := map[string]proto.Message{}
		rows, e := tx.Query(ctx, `SELECT task_key,COALESCE(result_type_url,''),result_data FROM task WHERE workflow_id=$1 AND status='SUCCEEDED'`, wid)
		if e != nil {
			tx.Rollback(ctx)
			return total, e
		}
		for rows.Next() {
			var k, tu string
			var d []byte
			if e = rows.Scan(&k, &tu, &d); e != nil {
				rows.Close()
				tx.Rollback(ctx)
				return total, e
			}
			needed := strings.Contains(cond, "${tasks."+k+".output.")
			for _, b := range bs {
				needed = needed || strings.HasPrefix(b.Source, "tasks."+k+".output.")
			}
			if !needed {
				continue
			}
			m, x := protodata.New(model.ProtoEnvelope{TypeURL: tu, Data: d})
			if x != nil {
				rows.Close()
				tx.Rollback(ctx)
				return total, x
			}
			outs[k] = m
		}
		rows.Close()
		wv, e := toAny(wm)
		if e != nil {
			tx.Rollback(ctx)
			return total, e
		}
		ov := map[string]any{}
		for k, m := range outs {
			ov[k], e = toAny(m)
			if e != nil {
				tx.Rollback(ctx)
				return total, e
			}
		}
		matched, ce := condition.Evaluate(cond, resolver.Context{WorkflowInput: wv, TaskOutputs: ov})
		if ce != nil {
			_, e = tx.Exec(ctx, `UPDATE task SET status='FAILED',error_message=$2,completed_at=now() WHERE id=$1`, id, "condition: "+ce.Error())
		} else if !matched {
			_, e = tx.Exec(ctx, `UPDATE task SET status='SKIPPED',completed_at=now() WHERE id=$1`, id)
		} else {
			target, x := protodata.Empty(inputType)
			if x != nil {
				e = x
			} else {
				for _, b := range bs {
					v, y := sourceValue(b.Source, wm, outs)
					if y != nil {
						e = y
						break
					}
					if y = protodata.Set(target, b.Target, v); y != nil {
						e = y
						break
					}
				}
				if e == nil {
					data, y := proto.Marshal(target)
					if y != nil {
						e = y
					} else {
						_, e = tx.Exec(ctx, `UPDATE task SET resolved_input_data=$2,status='READY' WHERE id=$1`, id, data)
					}
				}
			}
		}
		if e != nil {
			_, _ = tx.Exec(ctx, `UPDATE task SET status='FAILED',error_message=$2,completed_at=now() WHERE id=$1 AND status='BLOCKED'`, id, "resolve protobuf input: "+e.Error())
		}
		if e = tx.Commit(ctx); e != nil {
			return total, e
		}
		total++
	}
	return total, nil
}
func (s *Postgres) ExpireWorkflows(ctx context.Context) (int64, error) {
	tx, e := s.DB.Begin(ctx)
	if e != nil {
		return 0, e
	}
	defer tx.Rollback(ctx)
	rows, e := tx.Query(ctx, `SELECT id FROM workflow WHERE status IN ('RUNNING','REPORTING') AND deadline_at<=now() FOR UPDATE SKIP LOCKED`)
	if e != nil {
		return 0, e
	}
	var ids []string
	for rows.Next() {
		var id string
		rows.Scan(&id)
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		_, e = tx.Exec(ctx, `UPDATE task SET status='CANCELLED',completed_at=now(),error_message='workflow deadline exceeded',lease_owner=NULL,lease_expires_at=NULL WHERE workflow_id=$1 AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED','SKIPPED')`, id)
		if e != nil {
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
	_, e := s.DB.Exec(ctx, `UPDATE workflow w SET
 status=CASE WHEN x.has_failed THEN 'FAILED' WHEN x.all_done THEN 'REPORTING' ELSE 'RUNNING' END,
 error_message=CASE WHEN x.has_failed THEN 'task failed' ELSE w.error_message END,
 completed_at=CASE WHEN x.has_failed THEN now() ELSE w.completed_at END,
 result_type_url=CASE WHEN x.all_done THEN (SELECT result_type_url FROM task WHERE workflow_id=w.id AND task_key=w.result_task_key) ELSE w.result_type_url END,
 result_data=CASE WHEN x.all_done THEN (SELECT result_data FROM task WHERE workflow_id=w.id AND task_key=w.result_task_key) ELSE w.result_data END
 FROM (SELECT workflow_id,bool_or(status='FAILED') has_failed,bool_and(status IN ('SUCCEEDED','SKIPPED')) all_done FROM task GROUP BY workflow_id)x
 WHERE w.id=x.workflow_id AND w.status='RUNNING' AND (x.has_failed OR x.all_done)`)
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

func (s *Postgres) GetWorkflow(ctx context.Context, id string) (model.Workflow, error) {
	var w model.Workflow
	var resultType, fallbackType *string
	var resultData, fallbackData []byte
	e := s.DB.QueryRow(ctx, `SELECT id,workflow_type,workflow_version,priority,max_concurrency,status,
		input_type_url,input_data,result_task_key,result_type_url,result_data,fallback_type_url,fallback_data,
		deadline_at,COALESCE(error_message,''),report_attempt
		FROM workflow WHERE id=$1`, id).Scan(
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
	_, e = tx.Exec(ctx, `UPDATE task SET status='CANCELLED',completed_at=now(),error_message='workflow cancelled',
		lease_owner=NULL,lease_expires_at=NULL WHERE workflow_id=$1 AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED','SKIPPED')`, id)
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
	Name    string
	Status  model.Status
	Message string
}

func (s *Postgres) WorkflowSteps(ctx context.Context, wid string) ([]StepView, error) {
	rows, e := s.DB.Query(ctx, `SELECT task_key,status,COALESCE(error_message,'') FROM task WHERE workflow_id=$1 ORDER BY created_at`, wid)
	if e != nil {
		return nil, e
	}
	defer rows.Close()
	var out []StepView
	for rows.Next() {
		var v StepView
		if e = rows.Scan(&v.Name, &v.Status, &v.Message); e != nil {
			return nil, e
		}
		out = append(out, v)
	}
	return out, rows.Err()
}
