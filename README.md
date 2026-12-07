# Go Workflow V12

这是一个 Go 和 PostgreSQL 工作流引擎。业务方提交 DAG 后取得工作流 ID，随后可以按 ID 查询状态与终态结果或取消工作流。Scheduler 推进 DAG，自有 worker 通过 gRPC 领取步骤、上报心跳和最终结果。[业务接入指南](INTEGRATION.md) · [架构图](architecture.html) · [Pull 决策](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤) · [移除回调决策 D024](DECISIONS.md#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果)

## 运行后端

将 `DATABASE_URL` 指向空 PostgreSQL 数据库。在仓库根目录建表并启动后端。

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema.sql
go run ./cmd/app
```

后端使用必填的 `DATABASE_URL`（启动前执行 5 秒 `Ping` 探活；未在 DSN 中显式指定时，默认设置 `pool_max_conns=max(16,4*NumCPU)`、`statement_timeout=30s`、`lock_timeout=5s`、`idle_in_transaction_session_timeout=30s`）。业务 HTTP 监听 `HTTP_ADDR`（默认 `:8080`），worker gRPC 监听 `WORKER_GRPC_ADDR`（默认 `127.0.0.1:9090`），明文 gRPC 仅允许回环地址。可选 `WORKFLOW_RETENTION` 控制终态工作流保留期（默认 `168h` 即 7 天，设为 `0` 可关闭清理；超期清理后查询对应工作流 ID 返回 404）。另开终端启动订单示例 worker（或业务自研 worker）：

```bash
go run ./examples/order/worker -scheduler 127.0.0.1:9090 -slots 8
```

每个工作进程调用一次 `worker.Run` 注册全部 handler，每个槽位最多持有一次领取。部署多个 Scheduler 时，让它们连接同一 PostgreSQL，每个 worker 可以连接其中任一实例。

### 跨主机运行 worker

监听非回环地址必须启用双向 TLS（mTLS）。同时设置 `WORKER_GRPC_TLS_CERT`、`WORKER_GRPC_TLS_KEY` 和 `WORKER_GRPC_CLIENT_CA`，分别指定服务端证书、私钥和用于验证客户端证书的专用 Worker CA。后端拒绝明文非回环监听和不完整的 TLS 配置。三项齐全时，回环监听也可以启用 mTLS。以下示例在已设置 `DATABASE_URL` 的环境中启动后端。

```bash
WORKER_GRPC_ADDR=0.0.0.0:9090 \
  WORKER_GRPC_TLS_CERT=scheduler.pem \
  WORKER_GRPC_TLS_KEY=scheduler-key.pem \
  WORKER_GRPC_CLIENT_CA=worker-ca.pem \
  go run ./cmd/app
```

示例 worker 同时指定客户端证书、私钥和服务端 CA。`-scheduler` 中的主机名或 IP 必须与服务端证书中的主题备用名称（SAN）匹配。未配置证书时，仅应在回环地址使用明文连接。

```bash
go run ./examples/order/worker -scheduler scheduler.example.internal:9090 -slots 8 \
  -tls-cert worker.pem -tls-key worker-key.pem -tls-ca scheduler-ca.pem
```

受 Worker CA 信任的客户端可领取任意类型的就绪步骤。`instance_id` 用于标识进程及其执行归属，客户端证书用于认证连接。嵌入 Scheduler 的 Go 调用方通过 `NewWorkerServer` 的 gRPC options 配置传输凭据。[连接决策 D007](DECISIONS.md#d007-worker-grpc-跨主机连接使用双向-tls) · [同步领取决策 D023](DECISIONS.md#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交)

## 业务提交与结果

PostgreSQL 仅由调度服务进程（如 `cmd/app`）直接访问；外部业务调用方均通过 `POST /v1/workflows` 提交动态 DAG 并获取 `workflow_id`（完整可执行参考见 [业务接入指南](INTEGRATION.md) 与 [examples/order](examples/order)）。首步成功后，Scheduler 在下游领取时透传工作流输入与直接前置步骤结果，由下游 worker 直接解码处理。[汇聚与透传决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) · [DB 独占与 REST 收敛决策 D031](DECISIONS.md#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit)

下例通过 `POST /v1/workflows` 提交一个 2 步订单工作流（可直接由上方启动的 `examples/order/worker` 执行），其中 `input.payload` 是 JSON `{"order_id":"ord-1001","user_id":"usr-42","vip":true}` 经 Base64 编码的结果。

```bash
curl -i http://127.0.0.1:8080/v1/workflows \
  -H 'Content-Type: application/json' \
  -d '{
    "type":"order.pipeline","version":1,"max_concurrency":2,"timeout_ms":120000,
    "input":{"type_url":"type.googleapis.com/order.OrderRequestJSON","payload":"eyJvcmRlcl9pZCI6Im9yZC0xMDAxIiwidXNlcl9pZCI6InVzci00MiIsInZpcCI6dHJ1ZX0="},
    "result_task_key":"inventory",
    "tasks":[
      {"key":"validate","type":"order.validate","version":1,"max_attempts":2},
      {"key":"inventory","type":"order.inventory","version":1,"depends_on":["validate"],"max_attempts":3}
    ]
  }'
```

后端完成建图事务后返回 HTTP 202（带 `Cache-Control: no-store`），正文形如 `{"workflow_id":"…","status":"RUNNING"}`。业务方持久保存返回的 `workflow_id`，用它向任一连接同一 PostgreSQL 的后端定期查询。

```bash
curl -i "http://127.0.0.1:8080/v1/workflows/$WORKFLOW_ID"
```

查询返回 HTTP 200 和 JSON `workflow_id`、`status`，处理中只返回这两个字段。`SUCCEEDED`、`FAILED` 或 `CANCELLED` 表示可以停止轮询。成功或失败时若有输出，`result` 包含 `type_url` 和 Base64 编码的 `payload`。工作流到期可同时返回 fallback 和 `error_message`。取消时可返回原因。未知 ID 返回 404，存储异常返回 500。若需查询步骤级实时状态与完整 DAG 依赖边（`depends_on`、`join_policy`），可调用 `GET /v1/workflows/{id}/detail`；若需主动取消运行中的工作流及全部未完成步骤，可调用 `POST /v1/workflows/{id}/cancel`（返回 HTTP 200 与 `{"workflow_id","cancelled"}`，已终态幂等返回 `cancelled: false`，未知 ID 返回 404）；若需观测指定 Worker 实例活性，可调用 `GET /v1/workers/{instance_id}`（返回 HTTP 200 与 `{"instance_id","online","last_heartbeat_at"?}`，未知或已清理实例返回 `online: false` 并省略 `last_heartbeat_at`）。上述创建、查询与取消路由均携带 `Cache-Control: no-store`，存储异常返回脱敏 500；自建调度服务端进程组装仍可通过进程内 Go API 调用 `workflow.Service` 与 `Scheduler.GetWorkerStatus`。[查询决策 D009](DECISIONS.md#d009-业务方按工作流-id-查询状态和结果) · [workflow.Service](workflow/service.go)

业务 HTTP 面向可信调用方。部署时通过 `HTTP_ADDR` 或网络入口限制访问范围。跨信任边界需要由入口验证调用方身份和工作流归属。`POST /v1/workflows` 限制请求体上限为 4 MiB（超限返回 413），参数、长度或 DAG 校验失败返回 400，底层存储故障返回通用 500。

可使用订单示例 CLI 通过 HTTP 快速体验完整动态 DAG 编排、容错降级与状态查询（不依赖 `DATABASE_URL`，默认连接 `http://127.0.0.1:8080`，详见 [examples/order/pipeline-demo/main.go](examples/order/pipeline-demo/main.go)）：

```bash
go run ./examples/order/pipeline-demo
```

## Worker 执行与故障接管

| gRPC 方法 | 一次调用的作用 |
| --- | --- |
| `/workflow.worker.WorkerScheduler/PullTask` | 携带进程实例 ID、任务类型和版本。返回工作流原始输入、直接前置步骤的终态结果映射（`dependencies`）和剩余工作流时间；空响应为纯只读，不写入 `worker_session`。 |
| `/workflow.worker.WorkerScheduler/Heartbeat` | 独立协程每秒发送所有在途执行 ID（含空列表及等待结果回执的任务），是 `worker_session` 实例活性的唯一写入口。调度器只返回该批中应取消的 ID。 |
| `/workflow.worker.WorkerScheduler/ReportResult` | 提交本轮成功输出或失败原因。回执丢失可重报同一内容，下一次授予后旧执行失效。 |

创建工作流时要求至少包含一个步骤，每个步骤的业务类型非空且版本在 1 至 2147483647 之间（与 worker 的 `PullTask` 一致），同时工作流版本/优先级、步骤优先级、`max_concurrency` 与 `max_attempts` 均落在 PostgreSQL `int32` 合法范围内。任一字段越界或为空，创建会返回错误，整个 DAG 不入库。创建事务会拒绝有环的依赖图，回滚工作流、步骤和依赖边。工作流期限、心跳判活和状态时间戳统一以 PostgreSQL `clock_timestamp()` 为单一时钟源，嵌入运行维护循环时需配置正的 `PollInterval`。[建图决策 D017](DECISIONS.md#d017-创建事务中按提交图校验依赖环) · [时钟与边界决策 D020](DECISIONS.md#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) · [形式化验证边界 D021](DECISIONS.md#d021-聚焦高价值纯决策核的-gobra-验证并修复整数边界缺陷) · [单步收尾决策 D026](DECISIONS.md#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机)

首次领取在单个标准事务内先锁工作流与步骤、读取前置依赖，再同步写入 `WAITING` 与有限 20 秒首报期限并占用工作流名额（不写入 `worker_session`）。首个有效任务心跳记 `RUNNING` 并消耗一次尝试。worker 收到任务可立即运行，短任务可以用结果作首报。步骤详情的 `StateChangedAtUnixMicro` 只记录当前状态的进入时间。[同步领取决策 D023](DECISIONS.md#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) · [单写续活决策 D025](DECISIONS.md#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) · [单事务领取决策 D027](DECISIONS.md#d027-将-claimtask-收敛为先读后写的标准单事务并移除-infinity-预留与同步补偿)

领取后满 20 秒仍未收到首报，该执行可回收且次数不变，即使节点仍为其他任务发送心跳。已确认的执行按实例判活，距最后一次有效 `Heartbeat` 接收时间满 20 秒后可回收。实例在失联后恢复时，Scheduler 在首条 `Heartbeat` 中先回收该实例已到期的 `RUNNING` 执行，再更新实例活动时间。步骤业务失败或执行被回收后，有剩余次数就重新就绪。用尽次数则在同一事务让工作流失败并取消其他未完成步骤。

如果可重试失败已被接受、步骤尚未再次领取，取消工作流、工作流到期或其他步骤最终失败都会保留这次回执。原 worker 向任一 Scheduler 原样重报会得到 `OK`，更换失败文本或改报成功会得到 `AlreadyExists`。步骤详情仍显示关闭原因。关闭时尚未被接受的执行结果返回 `FailedPrecondition`。

全局回收由 Scheduler 的维护循环执行，后端默认每秒运行一轮。每个 PostgreSQL 数据库至少需要一个 Scheduler 运行维护循环。通过全局回收接管时，到达 20 秒门槛后，还需等待维护循环处理和下一次匹配的 Pull。[回收决策 D008](DECISIONS.md#d008-全局执行回收由-scheduler-维护循环触发)

worker 从头执行重试，业务 handler 应响应 context 取消。心跳协程以单协程巡检在途执行，收到服务端明确撤销或工作流到期时取消对应执行的 `execCtx` 并释放槽位；连续 `19` 秒未收到覆盖在途执行的心跳确认时，取消当前会话全部在途执行并轮换生成新 `instance_id`（旧会话彻底静默，确保服务端按 20 秒门槛回收旧 `RUNNING` 执行，新会话立即恢复拉取）。心跳正常或短时抖动（`< 19` 秒）期间，已产出的结果继续原样重报直到收到确定回执。涉及外部写入时按稳定的工作流 ID、步骤名和业务操作标识去重。任意 Scheduler 的 `GetWorkerStatus` 可以查询空闲和忙碌会话最后一次 `Heartbeat` 的接收时间及在线状态；维护循环定期清理离线超过 24 小时且无 `RUNNING` 任务的 `worker_session` 行（清理后查询返回未知离线状态）。实例 ID 包含主机名、会话创建 Unix 微秒和随机数。[协议](proto/workflow/worker/worker.proto) · [worker SDK](workflow/worker) · [D006](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤) · [D025](DECISIONS.md#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消)

## 工作流状态

- 新步骤以 `BLOCKED` 入库。默认汇聚策略 `ALL_SUCCEEDED` 在全部前置步骤成功后进入 `READY`；`ALL_SETTLED` 在全部前置步骤进入 `SUCCEEDED` 或 `FAILED` 终态后进入 `READY`，并接管其直接上游的失败（不因上游失败终止工作流）。领取时 Scheduler 原样透传工作流输入和直接前置结果。
- 主动取消会将工作流及未完成步骤设为 `CANCELLED`。工作流到达总期限时，未完成步骤也会取消，工作流进入 `FAILED` 并返回创建时配置的 fallback。
- 所有步骤进入终态后，Scheduler 在单条原子批处理中将仍未到期的工作流直接结算为 `SUCCEEDED`（写入处于 `SUCCEEDED` 的结果步骤输出与完成时间），调用方随时可通过工作流 ID 查询最终状态与输出。[单步收尾决策 D026](DECISIONS.md#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机) · [汇聚决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) · [事务和汇总](workflow/scheduler/internal/store/postgres.go)

### 升级失败回执存储

在升级任一 Scheduler 前，先在已有数据库执行以下语句。新建数据库直接使用 `schema.sql`。

```sql
ALTER TABLE task ADD COLUMN IF NOT EXISTS receipt_error_message text;
```

使用本仓库的单一后端程序时，停止所有旧实例再启动新版。若需要滚动升级，先单独发布读取新回执列的改动，等所有 `ReportResult` 接收端都能读取该列，再发布关闭事务的写入改动。回退写入逻辑时应保留兼容的读取逻辑，旧读取逻辑会把关闭原因当作原失败文本。旧版已清除的回执无法恢复。存量步骤的版本若为 0 或负数，需由业务方确定正确版本。[领取与回执决策 D006](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤)

### 升级仍有报告列或 `REPORTING` 状态的数据库

当前版本已移除 `REPORTING` 中间态与 `idx_workflow_completion`（[D026](DECISIONS.md#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机)）。如果旧库曾启用外部 Reporter 或包含遗留 `REPORTING` 行，请先停用旧实例并排空/结算存量 `REPORTING` 行，再按以下 SQL 清理历史报告列、移除 `idx_workflow_completion` 并收紧状态约束与到期索引（原报告列清理背景见 [D010](DECISIONS.md#d010-scheduler-在数据库内结束-reporting)）：

```sql
UPDATE workflow
  SET status='SUCCEEDED', completed_at=COALESCE(completed_at, clock_timestamp())
  WHERE status='REPORTING' AND deadline_at>clock_timestamp();
UPDATE workflow
  SET status='FAILED', running_tasks=0,
      result_type_url=fallback_type_url, result_data=fallback_data,
      error_message='workflow deadline exceeded', completed_at=COALESCE(completed_at, clock_timestamp())
  WHERE status='REPORTING' AND deadline_at<=clock_timestamp();

DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_completion;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_deadline_v2
  ON workflow(deadline_at) WHERE status='RUNNING';
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_deadline;
ALTER INDEX idx_workflow_deadline_v2 RENAME TO idx_workflow_deadline;

ALTER TABLE workflow
  DROP CONSTRAINT IF EXISTS workflow_status_check,
  ADD CONSTRAINT workflow_status_check CHECK (status IN ('RUNNING','SUCCEEDED','FAILED','CANCELLED')),
  DROP COLUMN IF EXISTS report_attempt,
  DROP COLUMN IF EXISTS report_next_at,
  DROP COLUMN IF EXISTS report_error,
  DROP COLUMN IF EXISTS report_lease_owner,
  DROP COLUMN IF EXISTS report_lease_expires_at;
```

### 升级调度与汇聚索引

已有数据库升级至当前版本时，按以下顺序补齐 `task.workflow_priority`、在线创建新索引并重建收紧后的调度与回收索引，避免阻塞读写：[D020](DECISIONS.md#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) · [D028](DECISIONS.md#d028-加固数据库连接池与启动探活收紧开放任务索引并按完成时间清理终态工作流) · [D029](DECISIONS.md#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收) · [D030](DECISIONS.md#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却)

```sql
-- 1. 升级实例前：先为 task 添加不可变 workflow_priority 列，按 workflow.id 升序分批幂等回填历史行（严格 workflow -> task 锁序，重复执行直至 UPDATE 0），再在线建立新版 idx_task_pull：
ALTER TABLE task ADD COLUMN IF NOT EXISTS workflow_priority int NOT NULL DEFAULT 0;
WITH batch AS (
  SELECT w.id, w.priority FROM workflow w
  WHERE EXISTS (SELECT 1 FROM task t WHERE t.workflow_id=w.id AND t.workflow_priority<>w.priority)
  ORDER BY w.id LIMIT 100 FOR UPDATE OF w SKIP LOCKED
)
UPDATE task t SET workflow_priority=b.priority
FROM batch b WHERE t.workflow_id=b.id AND t.workflow_priority<>b.priority;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_pull_v2
  ON task(task_type, task_version, workflow_priority DESC, created_at, priority DESC, id)
  WHERE status='READY' AND lease_expires_at IS NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_completed
  ON workflow(completed_at, id) WHERE completed_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_open_workflow_v2
  ON task(workflow_id) WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED');
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_first_report_v2
  ON task(lease_expires_at, id) WHERE lease_expires_at IS NOT NULL;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_running_owner_v2
  ON task(lease_owner, id) WHERE status='RUNNING';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_dependency_upstream
  ON task_dependency(depends_on_task_id, task_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_worker_session_heartbeat
  ON worker_session(last_heartbeat_at, instance_id);

-- 2. 滚动升级全部 Scheduler 实例至当前版本完毕后（若由 D028 及更早版本升级，先执行一次性幂等追平直至均为 UPDATE 0）：
WITH eligible AS (
  SELECT t.id FROM workflow w JOIN task t ON t.workflow_id=w.id
  WHERE t.status='BLOCKED' AND w.status='RUNNING' AND w.deadline_at>clock_timestamp()
    AND NOT EXISTS (
      SELECT 1 FROM task_dependency d JOIN task p ON p.id=d.depends_on_task_id
      WHERE d.task_id=t.id AND (
        (t.join_policy='ALL_SUCCEEDED' AND p.status<>'SUCCEEDED')
        OR (t.join_policy='ALL_SETTLED' AND p.status NOT IN ('SUCCEEDED','FAILED'))
      )
    )
  ORDER BY w.id, t.id
  FOR UPDATE OF w, t SKIP LOCKED
)
UPDATE task SET status='READY', state_changed_at_us=(extract(epoch FROM clock_timestamp()) * 1000000)::bigint
FROM eligible WHERE task.id=eligible.id;

WITH ready AS (
  SELECT w.id FROM workflow w
  WHERE w.status='RUNNING' AND w.deadline_at>clock_timestamp()
    AND EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id)
    AND NOT EXISTS (SELECT 1 FROM task WHERE workflow_id=w.id AND status NOT IN ('SUCCEEDED','FAILED','CANCELLED'))
  ORDER BY w.id
  FOR UPDATE OF w SKIP LOCKED
)
UPDATE workflow w SET status='SUCCEEDED',
  running_tasks=0,
  completed_at=clock_timestamp(),
  (result_type_url, result_data)=(
    SELECT result_type_url, result_data FROM task
    WHERE workflow_id=w.id AND task_key=w.result_task_key AND status='SUCCEEDED'
  )
FROM ready WHERE w.id=ready.id AND w.deadline_at>clock_timestamp();

-- 3. 再次按 workflow.id 分批幂等回填滚动升级窗口内旧实例新建的 task（重复执行直至 UPDATE 0），随后切换索引并移除不再使用的 idx_workflow_schedule 与 last_scheduled_at：
WITH batch AS (
  SELECT w.id, w.priority FROM workflow w
  WHERE EXISTS (SELECT 1 FROM task t WHERE t.workflow_id=w.id AND t.workflow_priority<>w.priority)
  ORDER BY w.id LIMIT 100 FOR UPDATE OF w SKIP LOCKED
)
UPDATE task t SET workflow_priority=b.priority
FROM batch b WHERE t.workflow_id=b.id AND t.workflow_priority<>b.priority;

DROP INDEX CONCURRENTLY IF EXISTS idx_task_pull;
ALTER INDEX idx_task_pull_v2 RENAME TO idx_task_pull;
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_schedule;
ALTER TABLE workflow DROP COLUMN IF EXISTS last_scheduled_at;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_open_workflow;
ALTER INDEX idx_task_open_workflow_v2 RENAME TO idx_task_open_workflow;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_first_report;
ALTER INDEX idx_task_first_report_v2 RENAME TO idx_task_first_report;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_running_owner;
ALTER INDEX idx_task_running_owner_v2 RENAME TO idx_task_running_owner;
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_running_id;
DROP INDEX CONCURRENTLY IF EXISTS idx_task_blocked;
```

## 验证

`make test` 启动 Docker PostgreSQL 17 并对全仓 Go 测试启用 vet 和 race 检测（包含真实 PostgreSQL 契约测试与状态机属性测试）。任一命令失败，或标准输出、标准错误中出现独立的大写 `ERROR` 标记，`make test` 返回非零退出码；全部通过且无此标记时返回 `0`。[测试体系收敛决策 D022](DECISIONS.md#d022-收敛测试体系移除内存假实现镜像与-gobra-形式化验证)

```bash
go test -race -count=1 ./...
go vet ./...
make test
```

### 跨实例查询验证

现有黑盒 E2E 测试从第一个 HTTP 入口提交三步动态 DAG（含 `ALL_SETTLED` 降级），关闭该入口后，从共享同一 PostgreSQL 的第二个实例领取步骤并查询原工作流 ID，同时验证跨实例详情、取消、非法成环拒绝与 Worker 在线观测。[跨实例用例](tests/e2e/generality_test.go)

按下文配置 `TEST_DATABASE_URL` 后，可单独运行该用例。

```bash
go test -race -count=1 ./tests/e2e -run '^TestE2EBusinessHTTP'
```

### 真实 PostgreSQL 调度器测试

`tests/contract_postgres` 运行两个真实 Scheduler，对每个测试创建独立 schema。测试账号需要在指定测试库内创建和删除 schema 的权限。

```bash
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:54329/workflow_test?sslmode=disable' \
  go test -race -count=1 ./tests/contract_postgres
```

未设置 `TEST_DATABASE_URL` 时，Go 会跳过 PostgreSQL 用例。也可运行 `bash tests/scripts/test-postgres-contract.sh`，由脚本以 Docker Compose 在本机端口 54329 启动 PostgreSQL 17、加载表结构并清理测试环境。[工作流契约](tests/contract_postgres/workflow_contract_test.go) · [Pull 契约](tests/contract_postgres/pull_contract_test.go) · [发送边界](tests/contract_postgres/pull_send_contract_test.go) · [随机状态机属性测试](tests/contract_postgres/stateful_pbt_test.go) · [跨实例查询](tests/contract_postgres/workflow_query_test.go)

如需对双 Scheduler 与真实 PostgreSQL 执行大规模随机化状态机压力探索，可运行 `make pbt`（默认 50 轮，可通过 `WORKFLOW_PBT_ROUNDS` 调整轮数或用 `WORKFLOW_PBT_SEED` 精确复现单组种子）。

### 黑盒契约 E2E 与实时性压测

`tests/e2e` 仅通过公开契约（`workflow.Service`、业务 HTTP `/v1/workflows*`、`WorkerScheduler` gRPC 及独立 OS 进程运行的真实 `workflow/worker.Run`）验证复杂 DAG 通用性（串行、宽并行、`MaxConcurrency`、`ALL_SUCCEEDED`/`ALL_SETTLED`、多版本路由与跨实例 HTTP 创建/查询/详情/取消闭环）、常态并发加速比与优先级效率，以及稳定性（三端边界防 Panic、错误重试与兄弟实时 `ctx` 取消、真实 20s 窗口下的 Worker `SIGKILL`/handler `panic`/`SIGSTOP` 脑裂恢复与双活 Scheduler 切换）。常规用例随 `make test` 自动执行（`-race` + 0 `ERROR` 日志门禁）。

如需在无 `-race` 失真条件下量化批量菱形 DAG 吞吐（`tasks/s`）与调度服务端步骤推进/RPC 延迟分位数（P50/P95/P99，与 `workflow/worker` 默认 1 秒空轮询休眠区分测量），可运行：

```bash
make e2e-perf
```

支持按需通过环境变量调整规模与阈值：`E2E_PERF_WORKFLOWS`（默认 80）、`E2E_PERF_WORKERS`（默认 4）、`E2E_PERF_MIN_TPS`（默认 40）、`E2E_PERF_MAX_HANDOFF_P95_MS`（默认 150）。

## Protobuf 代码生成

修改 `.proto` 后运行 `make proto`。仓库使用 `protoc-gen-go v1.36.11` 和 `protoc-gen-go-grpc v1.6.2` 生成 `gen/` 下的代码。新字段使用新编号。

后端开放业务 HTTP 工作流创建/查询/取消/Worker 活性观测，以及三个 worker gRPC 方法。进程内组装调用使用 `workflow.Service`。Scheduler 按二进制 `google.protobuf.Any` 透传工作流输入和上游结果，不依赖业务消息类型注册。`CompleteRequest` 使用字段 7 传递 worker 实例 ID。[Worker 协议消息](proto/workflow/worker/worker.proto) · [旧工作流声明退役决策 D014](DECISIONS.md#d014-退役未接线的-workflowapi-协议与-reporter-配置) · [透传决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) · [移除回调决策 D024](DECISIONS.md#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) · [DB 独占与 REST 收敛决策 D031](DECISIONS.md#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit)

## 当前实现边界

工作流、步骤、依赖和实例心跳全部持久化在 PostgreSQL；后端不维护进程内待通知回调记录，业务方按工作流 ID 向连接同一 PostgreSQL 的任一实例查询状态和终态结果。一个任务只保留当前轮的结果回执。[状态归属与决策记录](DECISIONS.md)
