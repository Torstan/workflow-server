package contract_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	api "workflowmvp/tests/contract"
)

// Each SELECT names its field predicates so a failure identifies the table and column.
func (f twoStepFixture) checkStoredRow(t *testing.T, ctx context.Context, label, query string, args pgx.NamedArgs) map[string]any {
	t.Helper()
	rows, err := f.pool.Query(ctx, query, args)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	fields, err := pgx.CollectExactlyOneRow(rows, pgx.RowToMap)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	for column, matches := range fields {
		if matches != true {
			t.Errorf("%s.%s did not match (predicate %v, expected values %v)", label, column, matches, args)
		}
	}
	return fields
}

func (f twoStepFixture) databaseTime(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	var now time.Time
	if err := f.pool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		t.Fatal(err)
	}
	return now
}

func (f twoStepFixture) checkBeforeFirstPull(t *testing.T, ctx context.Context) {
	t.Helper()
	f.checkStoredRow(t, ctx, "workflow before first pull", `
		SELECT running_tasks = 0 AS running_tasks, last_scheduled_at IS NULL AS last_scheduled_at,
		       result_type_url IS NULL AS result_type_url, result_data IS NULL AS result_data,
		       completed_at IS NULL AS completed_at
		FROM workflow WHERE id = @id`, pgx.NamedArgs{"id": f.id})
}

func (f twoStepFixture) checkReservedFields(t *testing.T, ctx context.Context, r stepReport) {
	t.Helper()
	f.checkStoredRow(t, ctx, r.assignment.StepName+" before first heartbeat", `
		SELECT w.last_scheduled_at BETWEEN @start AND @finish AS last_scheduled_at,
		       t.attempt = 0 AS attempt,
		       t.lease_expires_at BETWEEN @start::timestamptz + interval '20 seconds'
		                              AND @finish::timestamptz + interval '20 seconds' AS lease_expires_at
		FROM workflow w JOIN task t ON t.workflow_id = w.id
		WHERE w.id = @id AND t.task_key = @key`, pgx.NamedArgs{
		"id": f.id, "key": r.assignment.StepName, "start": r.pullStarted, "finish": r.pullReturned,
	})
}

func (f twoStepFixture) checkRunningFields(t *testing.T, ctx context.Context, r stepReport, active int) {
	t.Helper()
	f.checkStoredRow(t, ctx, r.assignment.StepName+" while running", `
		SELECT w.running_tasks = @active AND w.running_tasks <= w.max_concurrency AS running_tasks,
		       w.completed_at IS NULL AS workflow_completed_at, t.status = 'RUNNING' AS status,
		       t.execution_id = @execution AS execution_id, t.lease_owner = @owner AS lease_owner,
		       t.attempt = 1 AS attempt, t.lease_expires_at IS NULL AS lease_expires_at,
		       t.completed_at IS NULL AS completed_at
		FROM workflow w JOIN task t ON t.workflow_id = w.id
		WHERE w.id = @id AND t.task_key = @key`, pgx.NamedArgs{
		"id": f.id, "key": r.assignment.StepName, "owner": r.owner, "execution": r.assignment.ExecutionID, "active": active,
	})
}

func (f twoStepFixture) checkTerminalFields(t *testing.T, ctx context.Context, reports [2]stepReport, steps map[string]api.StepInfo, terminal api.WorkflowResult) {
	t.Helper()
	def := f.request
	info, err := f.service.Get(ctx, f.id)
	if err != nil {
		t.Fatal(err)
	}
	const idPattern = "^[0-9a-f]{32}$"
	checked := make(map[string]map[string]any)
	observedAt := time.Now()
	// Read legacy fields through row JSON so the same checks run on schemas without those columns.
	checked["workflow"] = f.checkStoredRow(t, ctx, "workflow", `
		SELECT id = @id AND id ~ @idPattern AS id, workflow_type = @type AS workflow_type, workflow_version = @version AS workflow_version,
		       priority = @priority AS priority, max_concurrency = @slots AS max_concurrency, running_tasks = 0 AS running_tasks,
		       coalesce(to_jsonb(w)->'schedule_seq', '0'::jsonb) = '0'::jsonb AS schedule_seq,
		       last_scheduled_at BETWEEN @lastPullStarted AND @lastPullReturned AS last_scheduled_at,
		       status = @status AS status, input_type_url = @inputType AS input_type_url, input_data = @input AS input_data,
		       result_task_key = @resultKey AS result_task_key, result_type_url IS NOT DISTINCT FROM nullif(@resultType, '') AS result_type_url,
		       result_data IS NOT DISTINCT FROM @result::bytea AS result_data,
		       fallback_type_url = @fallbackType AS fallback_type_url, fallback_data = @fallback AS fallback_data,
		       deadline_at = @deadline AND deadline_at BETWEEN @earliestDeadline AND @latestDeadline AND deadline_at > completed_at AS deadline_at,
		       error_message IS NOT DISTINCT FROM nullif(@error, '') AS error_message, created_at BETWEEN @beforeCreate AND @afterCreate AS created_at,
		       updated_at = created_at AS updated_at,
		       completed_at BETWEEN created_at AND clock_timestamp() AS completed_at
		FROM workflow w`, pgx.NamedArgs{
		"id": f.id, "idPattern": idPattern, "type": def.Type, "version": def.Version, "priority": def.Priority, "slots": def.MaxConcurrency,
		"status": string(terminal.Status), "inputType": def.Input.TypeURL, "input": def.Input.Data, "resultKey": def.ResultTaskKey,
		"resultType": terminal.Output.TypeURL, "result": terminal.Output.Data, "fallbackType": def.Fallback.TypeURL,
		"fallback": def.Fallback.Data, "deadline": info.DeadlineAt, "error": terminal.ErrorMessage,
		"beforeCreate": f.beforeCreate, "afterCreate": f.afterCreate,
		"earliestDeadline": f.beforeCreate.Add(def.Timeout), "latestDeadline": f.afterCreate.Add(def.Timeout),
		"lastPullStarted": reports[1].pullStarted, "lastPullReturned": reports[1].pullReturned,
	})

	for i, r := range reports {
		step := def.Tasks[i]
		bindings, err := json.Marshal(step.Bindings)
		if err != nil {
			t.Fatal(err)
		}
		var output api.ProtoEnvelope
		if r.output != nil {
			output = *r.output
		}
		checked["task"] = f.checkStoredRow(t, ctx, "task "+step.Key, `
			SELECT (SELECT count(*) FROM task) = 2 AS row_count, id ~ @idPattern AS id, workflow_id = @id AS workflow_id,
			       task_key = @key AS task_key, task_type = @type AS task_type, task_version = @version AS task_version,
			       execution_id = @execution AND execution_id ~ @idPattern AS execution_id, status = @status AS status,
			       state_changed_at_us = @changed AND state_changed_at_us BETWEEN @createdUs
			           AND extract(epoch FROM greatest(clock_timestamp(), @observedAt::timestamptz)) * 1000000 AS state_changed_at_us,
			       input_type_url = @inputType AS input_type_url, input_bindings = @bindings::jsonb AS input_bindings,
			       condition = @condition AS condition, resolved_input_data = @input AS resolved_input_data,
			       to_jsonb(t)->>'result_task_key' IS NULL AS result_task_key,
			       result_type_url IS NOT DISTINCT FROM nullif(@outputType, '') AS result_type_url, result_data IS NOT DISTINCT FROM @output::bytea AS result_data,
			       priority = @priority AS priority, attempt = 1 AS attempt, max_attempts = @maxAttempts AS max_attempts,
			       lease_owner = @owner AS lease_owner, lease_expires_at IS NULL AS lease_expires_at,
			       error_message IS NOT DISTINCT FROM nullif(@error, '') AS error_message, receipt_error_message IS NULL AS receipt_error_message,
			       created_at BETWEEN @beforeCreate AND @afterCreate AS created_at,
			       updated_at BETWEEN @pullStarted AND @pullReturned AS updated_at,
			       to_jsonb(t)->>'started_at' IS NULL AS started_at,
			       completed_at BETWEEN created_at AND clock_timestamp() AS completed_at
			FROM task t WHERE task_key = @key`, pgx.NamedArgs{
			"id": f.id, "idPattern": idPattern, "key": step.Key, "type": step.Type, "version": step.Version, "execution": r.assignment.ExecutionID,
			"status": string(r.status), "changed": steps[step.Key].StateChangedAtUnixMicro, "inputType": step.InputTypeURL,
			"bindings": string(bindings), "condition": step.Condition, "input": r.assignment.Input.Data,
			"outputType": output.TypeURL, "output": output.Data, "priority": step.Priority, "maxAttempts": step.MaxAttempts,
			"owner": r.owner, "error": r.message, "beforeCreate": f.beforeCreate, "afterCreate": f.afterCreate,
			"createdUs": f.beforeCreate.UnixMicro(), "observedAt": observedAt, "pullStarted": r.pullStarted, "pullReturned": r.pullReturned,
		})

		checked["worker_session"] = f.checkStoredRow(t, ctx, "worker_session "+r.owner, `
			SELECT (SELECT count(*) FROM worker_session) = 2 AS row_count, instance_id = @owner AS instance_id,
			       last_heartbeat_at = @last AND last_heartbeat_at <= greatest(clock_timestamp(), @observedAt::timestamptz) AS last_heartbeat_at
			FROM worker_session WHERE instance_id = @owner`, pgx.NamedArgs{
			"owner": r.owner, "last": r.lastHeartbeat, "observedAt": observedAt,
		})
	}

	edges := len(def.Tasks[1].DependsOn)
	checked["task_dependency"] = f.checkStoredRow(t, ctx, "task_dependency", `
		SELECT count(*) = @edges AS row_count,
		       count(*) FILTER (WHERE task_id = (SELECT id FROM task WHERE task_key = 'second')) = @edges AS task_id,
		       count(*) FILTER (WHERE depends_on_task_id = (SELECT id FROM task WHERE task_key = 'first')) = @edges AS depends_on_task_id
		FROM task_dependency`, pgx.NamedArgs{"edges": edges})
	f.checkColumnCoverage(t, ctx, checked)
}

func (f twoStepFixture) checkColumnCoverage(t *testing.T, ctx context.Context, checked map[string]map[string]any) {
	t.Helper()
	rows, err := f.pool.Query(ctx, `
		SELECT table_name, column_name FROM information_schema.columns
		WHERE table_schema = current_schema() ORDER BY table_name, ordinal_position`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			t.Fatal(err)
		}
		if _, ok := checked[table][column]; !ok {
			t.Errorf("%s.%s has no field assertion", table, column)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}
