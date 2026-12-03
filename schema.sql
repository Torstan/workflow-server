CREATE TABLE IF NOT EXISTS workflow (
  id text PRIMARY KEY,
  workflow_type varchar(64) NOT NULL,
  workflow_version int NOT NULL,
  priority int NOT NULL DEFAULT 0,
  max_concurrency int NOT NULL DEFAULT 1 CHECK(max_concurrency > 0),
  running_tasks int NOT NULL DEFAULT 0 CHECK(running_tasks >= 0),
  schedule_seq bigint NOT NULL DEFAULT 0,
  last_scheduled_at timestamptz,
  status varchar(16) NOT NULL CHECK(status IN ('PENDING','RUNNING','REPORTING','SUCCEEDED','FAILED','CANCELLED')),
  input_type_url text NOT NULL,
  input_data bytea NOT NULL,
  result_task_key varchar(128),
  result_type_url text,
  result_data bytea,
  fallback_type_url text,
  fallback_data bytea,
  deadline_at timestamptz NOT NULL,
  error_message text,
  report_attempt int NOT NULL DEFAULT 0,
  report_next_at timestamptz NOT NULL DEFAULT now(),
  report_error text,
  report_lease_owner varchar(128),
  report_lease_expires_at timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz
);

CREATE TABLE IF NOT EXISTS task (
  id text PRIMARY KEY,
  workflow_id text NOT NULL REFERENCES workflow(id) ON DELETE CASCADE,
  task_key varchar(128) NOT NULL,
  task_type varchar(64) NOT NULL,
  task_version int NOT NULL,
  execution_id text,
  status varchar(16) NOT NULL CHECK(status IN ('BLOCKED','READY','RUNNING','WAITING','SUCCEEDED','FAILED','CANCELLED','SKIPPED')),
  state_changed_at_us bigint NOT NULL DEFAULT ((extract(epoch FROM clock_timestamp()) * 1000000)::bigint),
  input_type_url text NOT NULL,
  input_bindings jsonb NOT NULL DEFAULT '[]'::jsonb,
  condition text NOT NULL DEFAULT '',
  resolved_input_data bytea,
  result_task_key varchar(128),
  result_type_url text,
  result_data bytea,
  priority int NOT NULL DEFAULT 0, attempt int NOT NULL DEFAULT 0,
  max_attempts int NOT NULL DEFAULT 3 CHECK(max_attempts > 0),
  lease_owner text, lease_expires_at timestamptz,
  error_message text,
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), started_at timestamptz, completed_at timestamptz,
  UNIQUE(workflow_id, task_key)
);
CREATE TABLE IF NOT EXISTS task_dependency (
 task_id text NOT NULL REFERENCES task(id) ON DELETE CASCADE,
 depends_on_task_id text NOT NULL REFERENCES task(id) ON DELETE CASCADE,
 PRIMARY KEY(task_id,depends_on_task_id), CHECK(task_id<>depends_on_task_id)
);
CREATE INDEX IF NOT EXISTS idx_workflow_deadline ON workflow(deadline_at) WHERE status IN ('RUNNING','REPORTING');
CREATE INDEX IF NOT EXISTS idx_workflow_reporting ON workflow(report_next_at) WHERE status='REPORTING';

CREATE INDEX IF NOT EXISTS idx_workflow_schedule ON workflow(priority DESC,last_scheduled_at,created_at) WHERE status='RUNNING';

CREATE TABLE IF NOT EXISTS worker_session (
  instance_id text PRIMARY KEY,
  last_heartbeat_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_pull ON task(task_type,task_version,workflow_id,priority DESC) WHERE status='READY' AND lease_expires_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_execution ON task(execution_id) WHERE execution_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_task_first_report ON task(lease_expires_at) WHERE lease_expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_task_running_owner ON task(lease_owner) WHERE status='RUNNING';
