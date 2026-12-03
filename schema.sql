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
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), completed_at timestamptz
);

COMMENT ON COLUMN workflow.id IS
  '工作流主键，用于结果查询和步骤关联。调度器生成 32 个小写十六进制字符，数据库要求唯一且不可为 NULL。';
COMMENT ON COLUMN workflow.workflow_type IS
  '创建时记录的工作流业务类型，供详情查询识别。长度最多 64 个字符，不可为 NULL。';
COMMENT ON COLUMN workflow.workflow_version IS
  '创建时记录的工作流定义版本，供详情查询返回。取值为 -2147483648 至 2147483647 的整数，不可为 NULL。';
COMMENT ON COLUMN workflow.priority IS
  '工作流之间的领取优先级，值越大越优先。取值为 -2147483648 至 2147483647 的整数，默认 0，不可为 NULL。';
COMMENT ON COLUMN workflow.max_concurrency IS
  '单个工作流可以同时占用的执行名额上限，包含已预留、待首报和运行中的步骤。取值为 1 至 2147483647 的整数，默认 1，不可为 NULL。';
COMMENT ON COLUMN workflow.running_tasks IS
  '当前已占用的执行名额数。数据库允许 0 至 2147483647 的整数，默认 0，不可为 NULL。调度器在工作流事务内保证它不超过 max_concurrency。';
COMMENT ON COLUMN workflow.schedule_seq IS
  '工作流调度顺序的保留字段，当前领取排序使用 last_scheduled_at。取值为 -9223372036854775808 至 9223372036854775807 的整数，默认 0，不可为 NULL。';
COMMENT ON COLUMN workflow.last_scheduled_at IS
  '最近一次预留步骤的数据库时间，首次预留前为 NULL。同优先级时先选 NULL，再按时间从早到晚选择。';
COMMENT ON COLUMN workflow.status IS
  '工作流生命周期状态。必填，允许 PENDING（创建中）、RUNNING（运行中）、REPORTING（已汇总待结算）、SUCCEEDED（成功）、FAILED（失败）、CANCELLED（取消）。';
COMMENT ON COLUMN workflow.input_type_url IS
  '工作流原始输入的 protobuf 类型 URL，用于条件求值和字段绑定。不可为 NULL，调度时应能解析为已注册的消息类型。';
COMMENT ON COLUMN workflow.input_data IS
  '创建时提交的原始 protobuf 输入字节，类型由 input_type_url 指定。允许空字节串，不可为 NULL。';
COMMENT ON COLUMN workflow.result_task_key IS
  '指定提供工作流汇总结果的步骤名，按同一工作流的 task_key 查找。长度最多 128 个字符，NULL 表示没有指定结果步骤。';
COMMENT ON COLUMN workflow.result_type_url IS
  '已汇总结果或到期备用结果的 protobuf 类型 URL，供结果查询和通知使用。允许文本或 NULL，NULL 表示未保存结果类型。';
COMMENT ON COLUMN workflow.result_data IS
  '已汇总的步骤输出或到期备用结果的原始 protobuf 字节。允许空字节串或 NULL，消息类型由 result_type_url 指定。';
COMMENT ON COLUMN workflow.fallback_type_url IS
  '创建时指定的到期备用结果的 protobuf 类型 URL。允许文本或 NULL，NULL 表示未配置备用结果类型。';
COMMENT ON COLUMN workflow.fallback_data IS
  '工作流到期时使用的备用 protobuf 字节。创建时未提供字节或提供空字节串时存为 NULL。';
COMMENT ON COLUMN workflow.deadline_at IS
  '工作流的绝对截止时刻，用于限制领取、执行结算和成功收尾。必填时间戳，由提交时刻加正的超时长度计算。';
COMMENT ON COLUMN workflow.error_message IS
  '工作流失败或取消时的原因，供状态和结果查询。允许文本或 NULL，NULL 表示未记录原因。';
COMMENT ON COLUMN workflow.created_at IS
  '工作流创建时刻，参与领取排序。必填时间戳，默认取创建事务的 now()。';
COMMENT ON COLUMN workflow.updated_at IS
  '用于待结算工作流的批次排序。必填时间戳，默认取创建事务的 now()，当前仅在取消时显式更新。';
COMMENT ON COLUMN workflow.completed_at IS
  '工作流进入 SUCCEEDED、FAILED 或 CANCELLED 的时刻，供按完成时间清理。终态时为数据库时间戳，其他状态为 NULL。';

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
  receipt_error_message text,
  created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(), started_at timestamptz, completed_at timestamptz,
  UNIQUE(workflow_id, task_key)
);

COMMENT ON COLUMN task.id IS
  '步骤行主键，供内部查询、更新和依赖边引用。调度器生成 32 个小写十六进制字符，数据库要求唯一且不可为 NULL。';
COMMENT ON COLUMN task.workflow_id IS
  '步骤所属的工作流 ID。必填，必须引用已存在的 workflow.id，删除工作流会级联删除步骤。';
COMMENT ON COLUMN task.task_key IS
  '步骤在工作流内的名称，供依赖声明、字段绑定、结果选择及上报使用。长度最多 128 个字符，在同一工作流内唯一。调度器拒绝空字符串，数据库拒绝 NULL。';
COMMENT ON COLUMN task.task_type IS
  '步骤的业务类型，用来匹配 worker 的处理函数。数据库允许最多 64 个字符的非 NULL 文本，领取请求必须指定非空类型。';
COMMENT ON COLUMN task.task_version IS
  '步骤版本，与 task_type 一起匹配 worker。创建和领取要求 1 至 2147483647 的整数。数据库列为非 NULL 的 integer。';
COMMENT ON COLUMN task.execution_id IS
  '当前领取或仍保留结果回执的执行轮次 ID，用于识别迟到上报和同轮重报。每次领取生成 32 个小写十六进制字符。允许 NULL，非 NULL 值在表内唯一。';
COMMENT ON COLUMN task.status IS
  '步骤的调度和执行状态。必填，允许 BLOCKED（待准备）、READY（就绪）、WAITING（已发送待首报）、RUNNING（执行中）、SUCCEEDED（成功）、FAILED（失败）、CANCELLED（取消）、SKIPPED（跳过）。';
COMMENT ON COLUMN task.state_changed_at_us IS
  '步骤最近一次进入当前状态的时间，供详情查询。以 Unix 微秒表示，默认取数据库当前时间，不可为 NULL。存储范围为 -9223372036854775808 至 9223372036854775807。';
COMMENT ON COLUMN task.input_type_url IS
  '步骤输入的 protobuf 类型 URL，用于生成绑定后的输入并交给 worker 解码。不可为 NULL，绑定时应能解析为已注册的消息类型。';
COMMENT ON COLUMN task.input_bindings IS
  '工作流输入或上游输出到步骤输入字段的映射。运行时使用带 source 和 target 的 JSON 对象数组，默认 []。无绑定时也可存 JSON null，列不接受 SQL NULL。';
COMMENT ON COLUMN task.condition IS
  '依赖满足后求值的步骤运行条件，为假时跳过步骤。不可为 NULL，默认空字符串。空白表示没有条件，其余应为布尔表达式。';
COMMENT ON COLUMN task.resolved_input_data IS
  '绑定完成后交给 worker 的 protobuf 输入字节，领取和重试时复用。允许空字节串或 NULL，消息类型由 input_type_url 指定。';
COMMENT ON COLUMN task.result_task_key IS
  '步骤行上保留的结果步骤键，当前工作流汇总读取 workflow.result_task_key。允许最多 128 个字符的文本或 NULL，默认 NULL。';
COMMENT ON COLUMN task.result_type_url IS
  'worker 成功上报的输出类型 URL，供下游绑定、工作流汇总和同轮重报校验。有输出时为非空文本，无输出时为 NULL。';
COMMENT ON COLUMN task.result_data IS
  'worker 上报的原始 protobuf 输出字节，供下游绑定、工作流汇总和同轮重报校验。允许空字节串或 NULL，下一次领取时清空。';
COMMENT ON COLUMN task.priority IS
  '同一工作流内匹配相同类型和版本的就绪步骤的领取优先级，值越大越优先。取值为 -2147483648 至 2147483647 的整数，默认 0，不可为 NULL。';
COMMENT ON COLUMN task.attempt IS
  '已消耗的尝试次数，首次有效任务心跳或首报即结果时计一次。列为非 NULL 整数，默认 0。调度器保证取值为 0 至 max_attempts。';
COMMENT ON COLUMN task.max_attempts IS
  '步骤的总尝试上限，包含首次尝试。取值为 1 至 2147483647 的整数，默认 3，不可为 NULL。';
COMMENT ON COLUMN task.lease_owner IS
  '持有本次执行的 worker 实例 ID，已接受的结果回执也会保留该值。取领取请求中的非空 instance_id，NULL 表示未记录执行归属。';
COMMENT ON COLUMN task.lease_expires_at IS
  '待首报预留的截止时间。infinity 表示已预留但尚不可发送，有限时间戳表示 20 秒首报窗口的截止时刻，NULL 表示无待首报预留。已确认的执行按实例心跳判活。';
COMMENT ON COLUMN task.error_message IS
  '记录步骤准备失败、执行失败、回收或取消的原因，也用于比对同轮结果重报。允许文本或 NULL，NULL 表示未记录原因。';
COMMENT ON COLUMN task.receipt_error_message IS
  '工作流关闭时保留的本轮已接受失败原文，供重报比对。空字符串代表 worker 上报空消息，NULL 表示没有这种回执。';
COMMENT ON COLUMN task.created_at IS
  '步骤创建时刻，参与依赖推进、领取和详情排序。必填时间戳，默认取创建事务的 now()。';
COMMENT ON COLUMN task.updated_at IS
  '最近一次预留步骤的时刻，用于判断尚未写入有限首报截止的预留何时可回收。必填时间戳，默认取创建事务的 now()，预留时更新。';
COMMENT ON COLUMN task.started_at IS
  '旧版记录步骤首次启动的时刻。允许时间戳或 NULL，默认 NULL。当前调度器以 state_changed_at_us 记录进入当前状态的时刻。';
COMMENT ON COLUMN task.completed_at IS
  '步骤进入 SUCCEEDED、FAILED、CANCELLED 或 SKIPPED 的时刻。终态时为数据库时间戳，其他状态为 NULL。';

CREATE TABLE IF NOT EXISTS task_dependency (
 task_id text NOT NULL REFERENCES task(id) ON DELETE CASCADE,
 depends_on_task_id text NOT NULL REFERENCES task(id) ON DELETE CASCADE,
 PRIMARY KEY(task_id,depends_on_task_id), CHECK(task_id<>depends_on_task_id)
);

COMMENT ON COLUMN task_dependency.task_id IS
  '依赖边的下游步骤 ID。必填，必须引用已存在的 task.id。与 depends_on_task_id 一起唯一标识这条依赖。';
COMMENT ON COLUMN task_dependency.depends_on_task_id IS
  '依赖边的前置步骤 ID，该步骤成功或跳过后满足此依赖。必填，必须引用已存在的 task.id，且不能等于 task_id。调度器只在同一工作流内建立依赖。';

CREATE INDEX IF NOT EXISTS idx_workflow_deadline ON workflow(deadline_at) WHERE status IN ('RUNNING','REPORTING');
CREATE INDEX IF NOT EXISTS idx_workflow_completion ON workflow(updated_at) WHERE status='REPORTING';

CREATE INDEX IF NOT EXISTS idx_workflow_schedule ON workflow(priority DESC,last_scheduled_at,created_at) WHERE status='RUNNING';

CREATE TABLE IF NOT EXISTS worker_session (
  instance_id text PRIMARY KEY,
  last_heartbeat_at timestamptz NOT NULL
);

COMMENT ON COLUMN worker_session.instance_id IS
  'worker 进程的实例 ID，用于查询活跃状态和协调执行续期。接收非空文本，数据库主键保证唯一且不可为 NULL。worker SDK 由主机名、启动时的 Unix 微秒和随机数生成。';
COMMENT ON COLUMN worker_session.last_heartbeat_at IS
  '最近一次被接受的心跳或成功 Pull 的接收时刻，空 Pull 也计入。必填时间戳，只在接收时刻更晚时更新。满 20 秒未更新时，该实例的已确认执行可被回收。';

CREATE INDEX IF NOT EXISTS idx_task_pull ON task(task_type,task_version,workflow_id,priority DESC) WHERE status='READY' AND lease_expires_at IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS idx_task_execution ON task(execution_id) WHERE execution_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_task_first_report ON task(lease_expires_at) WHERE lease_expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_task_running_owner ON task(lease_owner) WHERE status='RUNNING';
