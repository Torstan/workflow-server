package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func seedExplainSchema(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	pool := newStoreTestPool(t, nil)
	_, err := pool.Exec(ctx, `
		INSERT INTO workflow(id, workflow_type, workflow_version, priority, max_concurrency, running_tasks, last_scheduled_at, status, input_type_url, input_data, result_task_key, deadline_at)
		SELECT
			lpad(to_hex(g), 32, '0'),
			'demo', 1, (g % 5), 2,
			CASE WHEN g <= 2000 THEN 1 ELSE 0 END,
			CASE WHEN g <= 1000 THEN NULL ELSE now() - (g || ' seconds')::interval END,
			CASE WHEN g <= 2000 THEN 'RUNNING' ELSE 'SUCCEEDED' END,
			'type.googleapis.com/demo.In', '\x01'::bytea, 'c',
			now() + interval '1 hour'
		FROM generate_series(1, 10000) g;

		INSERT INTO task(id, workflow_id, task_key, task_type, task_version, status, join_policy, priority, max_attempts, lease_owner)
		SELECT
			lpad(to_hex(g * 3 + k), 32, '0'),
			lpad(to_hex(g), 32, '0'),
			CASE k WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END,
			CASE k WHEN 0 THEN 'step_a' WHEN 1 THEN 'step_b' ELSE 'step_c' END,
			1,
			CASE
				WHEN g > 2000 THEN 'SUCCEEDED'
				WHEN k = 0 THEN 'RUNNING'
				WHEN k = 1 THEN 'READY'
				ELSE 'BLOCKED'
			END,
			'ALL_SETTLED',
			(g % 10), 3,
			CASE WHEN g <= 2000 AND k = 0 THEN 'worker-' || (g % 10) ELSE NULL END
		FROM generate_series(1, 10000) g, generate_series(0, 2) k;

		INSERT INTO task_dependency(task_id, depends_on_task_id)
		SELECT lpad(to_hex(g * 3 + 2), 32, '0'), lpad(to_hex(g * 3 + 0), 32, '0') FROM generate_series(1, 10000) g
		UNION ALL
		SELECT lpad(to_hex(g * 3 + 2), 32, '0'), lpad(to_hex(g * 3 + 1), 32, '0') FROM generate_series(1, 10000) g;
	`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, "VACUUM ANALYZE"); err != nil {
		t.Fatal(err)
	}
	return pool
}

func explainPlanText(t *testing.T, ctx context.Context, pool *pgxpool.Pool, sql string, args ...any) string {
	t.Helper()
	rows, err := pool.Query(ctx, "EXPLAIN "+sql, args...)
	if err != nil {
		t.Fatalf("explain %s: %v", sql, err)
	}
	defer rows.Close()
	var lines []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		lines = append(lines, line)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return strings.Join(lines, "\n")
}

func TestSchedulerQueryPlansUseIndexes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool := seedExplainSchema(t, ctx)

	t.Run("claim_workflow_avoids_sort", func(t *testing.T) {
		plan := explainPlanText(t, ctx, pool, claimWorkflowSQL, "step_b", 1)
		if strings.Contains(plan, "Sort") {
			t.Fatalf("ClaimTask plan unexpectedly sorts:\n%s", plan)
		}
	})

	t.Run("all_settled_downstream_avoids_seq_scan", func(t *testing.T) {
		plan := explainPlanText(t, ctx, pool, allSettledDownstreamSQL, "00000000000000000000000000000003")
		if strings.Contains(plan, "Seq Scan on task_dependency") {
			t.Fatalf("ALL_SETTLED check unexpectedly seq scans task_dependency:\n%s", plan)
		}
	})

	t.Run("reconcile_avoids_task_seq_scan", func(t *testing.T) {
		plan := explainPlanText(t, ctx, pool, reconcileReadyWorkflowsSQL)
		if strings.Contains(plan, "Seq Scan on task") {
			t.Fatalf("ReconcileWorkflows unexpectedly seq scans task:\n%s", plan)
		}
	})

	t.Run("promote_avoids_workflow_pkey_scan", func(t *testing.T) {
		plan := explainPlanText(t, ctx, pool, promoteEligibleTasksSQL)
		if strings.Contains(plan, "workflow_pkey") || strings.Contains(plan, "Seq Scan on workflow") || strings.Contains(plan, "Seq Scan on task") {
			t.Fatalf("PromoteDependencies scans historical rows:\n%s", plan)
		}
	})
}
