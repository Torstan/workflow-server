# Go Workflow V12

这是一个 Go 和 PostgreSQL 工作流引擎。业务方提交 DAG 后取得工作流 ID，随后可以查询状态、取消工作流，并接收最终结果通知。Scheduler 推进 DAG，自有 worker 通过 gRPC 领取步骤、上报心跳和最终结果。[架构图](architecture.html) · [Pull 决策](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤)

## 运行后端

将 `DATABASE_URL` 指向空 PostgreSQL 数据库。在仓库根目录建表并启动后端。

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema.sql
go run ./cmd/app
```

后端使用必填的 `DATABASE_URL`。业务 HTTP 监听 `HTTP_ADDR`（默认 `:8080`），worker gRPC 监听 `WORKER_GRPC_ADDR`（默认 `127.0.0.1:9090`）。明文 gRPC 仅允许回环地址。另开终端启动支持下列两个 DAG 的示例 worker。

```bash
go run ./cmd/demo/pull-worker -scheduler 127.0.0.1:9090 -slots 2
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

示例 worker 同时指定客户端证书、私钥和服务端 CA。`-scheduler` 中的主机名或 IP 必须与服务端证书中的主题备用名称（SAN）匹配。未配置证书时，示例 worker 仅允许连接回环地址。

```bash
go run ./cmd/demo/pull-worker -scheduler scheduler.example.internal:9090 -slots 2 \
  -tls-cert worker.pem -tls-key worker-key.pem -tls-ca scheduler-ca.pem
```

受 Worker CA 信任的客户端可领取任意类型的就绪步骤。`instance_id` 用于标识进程及其执行归属，客户端证书用于认证连接。嵌入 Scheduler 的 Go 调用方通过 `NewWorkerServer` 的 gRPC options 配置传输凭据。自定义拦截器需保留请求 context 中的传输状态，Pull 和 Heartbeat 缺少该状态时返回 `Internal`。[连接决策 D007](DECISIONS.md#d007-worker-grpc-跨主机连接使用双向-tls) · [入口校验决策 D015](DECISIONS.md#d015-在字段绑定和服务入口报告可恢复错误)

## 业务提交与结果

| `POST /v1/submit` 的 `type` | 输入消息 | 步骤名与依赖 | 工作流到期返回的消息 |
| --- | --- | --- | --- |
| `demo.process` | `google.protobuf.StringValue` | `http → grpc` | `google.protobuf.StringValue`，值为 `fallback` |
| `demo.async` | `demo.EnrichInput` | `enrich → format` | `demo.WorkflowFallback` |

表中的业务类型和步骤名沿用提交及查询契约。每个 DAG 的总期限均为一分钟。首步成功后，Scheduler 在下游领取时透传工作流输入与首步结果，由下游 worker 直接解码处理。[业务定义](business/demo) · [汇聚与透传决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚)

提交工作流。下例的 `payload` 是 `StringValue("hello")` 的二进制 protobuf 经 Base64 编码的结果。

```bash
curl -i http://127.0.0.1:8080/v1/submit \
  -H 'Content-Type: application/json' \
  -d '{"type":"demo.process","type_url":"type.googleapis.com/google.protobuf.StringValue","payload":"CgVoZWxsbw=="}'
```

后端完成建图事务后返回 HTTP 202，正文形如 `{"WorkflowID":"…","Status":"SUBMITTED"}`。业务方持久保存返回的 `WorkflowID`，用它向任一连接同一 PostgreSQL 的后端定期查询。

```bash
curl -i "http://127.0.0.1:8080/v1/workflows/$WORKFLOW_ID"
```

查询返回 HTTP 200 和 JSON `workflow_id`、`status`，处理中只返回这两个字段。`SUCCEEDED`、`FAILED` 或 `CANCELLED` 表示可以停止轮询。成功或失败时若有输出，`result` 包含 `type_url` 和 Base64 编码的 `payload`。工作流到期可同时返回 fallback 和 `error_message`。取消时可返回原因。未知 ID 返回 404，存储异常返回 500。工作流详情和取消通过进程内 Go API 访问。[查询决策 D009](DECISIONS.md#d009-业务方按工作流-id-查询状态和结果) · [workflow.Service](workflow/service.go)

业务 HTTP 面向可信调用方。部署时通过 `HTTP_ADDR` 或网络入口限制访问范围。跨信任边界需要由入口验证调用方身份和工作流归属。

提交时可以附带合法的 `http`/`https` `callback_url`（格式或协议无效以及提交载荷校验失败返回 400，底层存储故障返回通用 500）。后端返回 202 前登记待通知 ID，工作流达到终态后向该地址发送 POST。请求头包含 `X-Workflow-ID`、`X-Workflow-Status` 和 `Content-Type: application/x-protobuf`，正文是二进制 `google.protobuf.Any`。HTTP 2xx 表示接收成功；遇到 `ErrWorkflowNotFound` 或永久性 HTTP 4xx（非 408/429）时立即清除登记，5xx/网络/408/429/gRPC 失败按指数退避（上限 30 秒）在默认最多 10 次后放弃并清理，单轮并发上限为 8。进程内配置也支持向外部 gRPC 接收器调用 `/workflow.worker.Callback/Report`。[通知实现](business/app/notifier.go)

嵌入 Go 业务服务时，为每个 `app.Service` 启动一个 `CompletionWatcher`。`Service.Submit` 在回调地址非空时自动登记，升级现有接线时可移除 `Track` 调用和 `HTTPServer.Watcher` 初始化。[通知归属决策 D013](DECISIONS.md#d013-每个业务服务由一个-completionwatcher-投递通知)

自带客户端可以用一次调用提交 `demo.async` 并监听最终通知。提交和等待结果共用 75 秒的默认期限，可通过 `-timeout` 调整。

```bash
go run ./cmd/demo/async-client
```

示例 worker 在线时，该命令先打印 `SUBMITTED`，随后打印 `status=SUCCEEDED` 和 `text="[grpc:hello-async]"`。没有匹配的 worker 时，到工作流期限后会收到 `FAILED` 和 fallback。部署在不同主机时，使用 `-listen` 和 `-callback-url` 指定后端可达的接收地址。[客户端参数与结果处理](cmd/demo/async-client/main.go)

## Worker 执行与故障接管

| gRPC 方法 | 一次调用的作用 |
| --- | --- |
| `/workflow.worker.WorkerScheduler/PullTask` | 携带进程实例 ID、任务类型和版本。返回工作流原始输入、直接前置步骤的终态结果映射（`dependencies`）和剩余工作流时间，成功的空响应也登记实例活动。 |
| `/workflow.worker.WorkerScheduler/Heartbeat` | 独立协程每秒发送所有在途执行 ID，包括等待结果回执的任务。调度器只返回该批中应取消的 ID。 |
| `/workflow.worker.WorkerScheduler/ReportResult` | 提交本轮成功输出或失败原因。回执丢失可重报同一内容，下一次授予后旧执行失效。 |

创建工作流时要求至少包含一个步骤，每个步骤的业务类型非空且版本在 1 至 2147483647 之间（与 worker 的 `PullTask` 一致），同时工作流版本/优先级、步骤优先级、`max_concurrency` 与 `max_attempts` 均落在 PostgreSQL `int32` 合法范围内。任一字段越界或为空，创建会返回错误，整个 DAG 不入库。创建事务会拒绝有环的依赖图，回滚工作流、步骤和依赖边。工作流期限、心跳判活和状态时间戳统一以 PostgreSQL `clock_timestamp()` 为单一时钟源，嵌入运行维护循环时需同时配置正的 `PollInterval` 与 `ClaimBatch`。[建图决策 D017](DECISIONS.md#d017-创建事务中按提交图校验依赖环) · [时钟与边界决策 D020](DECISIONS.md#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) · [形式化验证边界 D021](DECISIONS.md#d021-聚焦高价值纯决策核的-gobra-验证并修复整数边界缺陷)

首次领取先在数据库独占任务和工作流名额。非空响应进入 gRPC 本机发送队列且 RPC 成功结束时记 `WAITING`。首个有效任务心跳记 `RUNNING` 并消耗一次尝试。worker 收到任务可立即运行，短任务可以用结果作首报。步骤详情的 `StateChangedAtUnixMicro` 只记录当前状态的进入时间。

领取后满 20 秒仍未收到首报，该执行可回收且次数不变，即使节点仍为其他任务发送心跳。已确认的执行按实例判活，距最后一次有效 Pull 或 Heartbeat 的接收时间满 20 秒后可回收。实例在失联后恢复时，Scheduler 先处理该实例已到期的执行，再更新实例活动时间。步骤业务失败或执行被回收后，有剩余次数就重新就绪。用尽次数则在同一事务让工作流失败并取消其他未完成步骤。

如果可重试失败已被接受、步骤尚未再次领取，取消工作流、工作流到期或其他步骤最终失败都会保留这次回执。原 worker 向任一 Scheduler 原样重报会得到 `OK`，更换失败文本或改报成功会得到 `AlreadyExists`。步骤详情仍显示关闭原因。关闭时尚未被接受的执行结果返回 `FailedPrecondition`。

全局回收由 Scheduler 的维护循环执行，后端默认每秒运行一轮。每个 PostgreSQL 数据库至少需要一个 Scheduler 运行维护循环。通过全局回收接管时，到达 20 秒门槛后，还需等待维护循环处理和下一次匹配的 Pull。[回收决策 D008](DECISIONS.md#d008-全局执行回收由-scheduler-维护循环触发)

worker 从头执行重试，业务 handler 应响应 context 取消。连续 20 秒未收到覆盖该执行的心跳确认时，本地停止 handler。若任务仍归该实例，worker 会结算此次中断，已发送的结果继续原样重报。明确撤销或工作流到期后结束跟踪。涉及外部写入时按稳定的工作流 ID、步骤名和业务操作标识去重。任意 Scheduler 的 `GetWorkerStatus` 可以查询空闲和忙碌实例的最后接收时间及在线状态；维护循环定期清理离线超过 24 小时且无 `RUNNING` 任务的 `worker_session` 行（清理后查询返回未知离线状态）。实例 ID 包含主机名、进程启动 Unix 微秒和随机数。[协议](proto/workflow/worker/worker.proto) · [worker SDK](workflow/worker) · [D006](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤)

## 工作流状态

- 新步骤以 `BLOCKED` 入库。默认汇聚策略 `ALL_SUCCEEDED` 在全部前置步骤成功后进入 `READY`；`ALL_SETTLED` 在全部前置步骤进入 `SUCCEEDED` 或 `FAILED` 终态后进入 `READY`，并接管其直接上游的失败（不因上游失败终止工作流）。领取时 Scheduler 原样透传工作流输入和直接前置结果。
- 主动取消会将工作流及未完成步骤设为 `CANCELLED`。工作流到达总期限时，未完成步骤也会取消，工作流进入 `FAILED` 并返回创建时配置的 fallback。
- 所有步骤进入终态后，Scheduler 先提交处于 `SUCCEEDED` 的结果步骤输出和 `REPORTING`，再把仍有效的工作流结算为 `SUCCEEDED`。任一实例可接续收尾。配置了回调地址时，业务层在终态后投递通知。[收尾决策 D010](DECISIONS.md#d010-scheduler-在数据库内结束-reporting) · [汇聚决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) · [事务和汇总](workflow/scheduler/internal/store/postgres.go)

### 升级失败回执存储

在升级任一 Scheduler 前，先在已有数据库执行以下语句。新建数据库直接使用 `schema.sql`。

```sql
ALTER TABLE task ADD COLUMN IF NOT EXISTS receipt_error_message text;
```

使用本仓库的单一后端程序时，停止所有旧实例再启动新版。若需要滚动升级，先单独发布读取新回执列的改动，等所有 `ReportResult` 接收端都能读取该列，再发布关闭事务的写入改动。回退写入逻辑时应保留兼容的读取逻辑，旧读取逻辑会把关闭原因当作原失败文本。旧版已清除的回执无法恢复。存量步骤的版本若为 0 或负数，需由业务方确定正确版本。[领取与回执决策 D006](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤)

### 升级仍有报告列的数据库

如果曾启用 Scheduler 的外部 Reporter，先完成仍需送达的报告并停用旧 Reporter。在旧库为新版建立收尾索引，单独执行以下语句。它只索引 `REPORTING` 行，供维护循环按批结算。

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_completion
  ON workflow(updated_at) WHERE status='REPORTING';
```

完成上述回执列升级后，新版可以使用仍有报告列的旧表，并接续其中已汇总的工作流。所有旧后端退出后，执行以下 SQL 清理五列。PostgreSQL 会同时移除依赖 `report_next_at` 的旧报告索引。清理后如需回退旧程序，应先恢复旧表定义。[D010](DECISIONS.md#d010-scheduler-在数据库内结束-reporting)

```sql
ALTER TABLE workflow
  DROP COLUMN IF EXISTS report_attempt,
  DROP COLUMN IF EXISTS report_next_at,
  DROP COLUMN IF EXISTS report_error,
  DROP COLUMN IF EXISTS report_lease_owner,
  DROP COLUMN IF EXISTS report_lease_expires_at;
```

### 升级调度与汇聚索引

已有数据库升级至当前版本时，按以下顺序在线创建新索引并重建对齐 `NULLS FIRST` 的调度排序索引，避免阻塞读写：[D020](DECISIONS.md#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界)

```sql
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_schedule_v2
  ON workflow(priority DESC, last_scheduled_at ASC NULLS FIRST, created_at, id) WHERE status='RUNNING';
DROP INDEX CONCURRENTLY IF EXISTS idx_workflow_schedule;
ALTER INDEX idx_workflow_schedule_v2 RENAME TO idx_workflow_schedule;
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_running_id ON workflow(id) WHERE status='RUNNING';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_blocked ON task(workflow_id, created_at, id) WHERE status='BLOCKED';
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_open_workflow ON task(workflow_id) WHERE status NOT IN ('SUCCEEDED','FAILED');
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_dependency_upstream ON task_dependency(depends_on_task_id, task_id);
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_worker_session_heartbeat ON worker_session(last_heartbeat_at, instance_id);
```

## 验证

`make test` 先执行 Gobra，再对全仓 Go 测试启用 vet 和 race 检测，包含真实 PostgreSQL 契约测试。任一命令失败，或标准输出、标准错误中出现独立的大写 `ERROR` 标记，`make test` 返回 `2`。全部通过且无此标记时返回 `0`。

```bash
go test -race -count=1 ./...
go vet ./...
make verify-formal
```

### 纯决策核的形式化验证

`make verify-formal` 用 Gobra 在单个容器内验证带有 `// +gobra` 标记的 3 个生产直调纯函数，并启用 `--overflow --int32 --checkConsistency --onlyFilesWithHeader`。需要能运行 `linux/amd64` 容器的 Docker；首次运行会拉取固定摘要的官方镜像（Gobra `f9a0259` + Z3 `4.16.0`）。证明通过时输出 `Gobra found 0 errors across all verified packages`，失败时返回非零退出码。[验证命令](Makefile) · [形式化验证边界决策 D021](DECISIONS.md#d021-聚焦高价值纯决策核的-gobra-验证并修复整数边界缺陷)

当前纳入 Gobra 证明的生产函数包括：

- **步骤尝试结算**（[settlement.go](workflow/scheduler/internal/store/settlement.go)）：`settleAttempt`，证明尝试次数在 `0..maxAttempts`（`int32` 正数范围）内无溢出、首报即结果计次与超时回收不计次、以及成功/重试/最终失败的终态转换。
- **回调指数退避**（[backoff.go](business/app/backoff.go)）：`notifyBackoffNanos`，以纯数学递归规约与归纳引理证明循环终止、无 `int64` 溢出、结果严格落在 `[min(base, max), max]` 且对尝试次数单调不减。
- **Worker 剩余时长换算**（[duration.go](workflow/worker/duration.go)）：`remainingDurationNanos`，证明毫秒转纳秒对任意 `int64` 输入无乘法溢出，非正值归零、超大正值饱和截断至 `math.MaxInt64`。

数据库事务隔离、锁顺序、旧执行隔离和回执持久化由真实 PostgreSQL 契约测试覆盖。[Pull 契约](tests/contract_postgres/pull_contract_test.go) · [跨实例回执](tests/contract_postgres/pull_receipt_test.go)

### 跨实例查询验证

现有契约测试从第一个 HTTP 入口提交 `demo.async`，关闭该入口后，从共享同一 PostgreSQL 的第二个实例领取步骤并查询原工作流 ID。测试核对下游透传的依赖输出和查询返回的终态、结果类型及 protobuf 字节。[跨实例用例](tests/contract_postgres/workflow_query_test.go)

按下文配置 `TEST_DATABASE_URL` 后，可单独运行该用例。

```bash
go test -race -count=1 ./tests/contract_postgres -run '^TestWorkflowQueryAfterHTTPReplacement$'
```

### 真实 PostgreSQL 调度器测试

`tests/contract` 和 `tests/contract_postgres` 运行相同的公开行为断言。前者使用内存参考实现，后者运行两个真实 Scheduler，对每个测试创建独立 schema。测试账号需要在指定测试库内创建和删除 schema 的权限。

```bash
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:54329/workflow_test?sslmode=disable' \
  go test -race -count=1 ./tests/contract_postgres
```

未设置 `TEST_DATABASE_URL` 时，Go 会跳过 PostgreSQL 用例。也可运行 `bash tests/scripts/test-postgres-contract.sh`，由脚本以 Docker Compose 在本机端口 54329 启动 PostgreSQL 17、加载表结构并清理测试环境。[工作流契约](tests/contract/workflow_contract_test.go) · [Pull 契约](tests/contract/pull_contract_test.go) · [发送边界](tests/contract_postgres/pull_send_contract_test.go) · [随机状态机属性测试](tests/contract_postgres/stateful_pbt_test.go) · [跨实例查询](tests/contract_postgres/workflow_query_test.go) · [公开协议断言](tests/worker/surface_test.go)

如需对双 Scheduler 与真实 PostgreSQL 执行大规模随机化状态机压力探索，可运行 `make pbt`（默认 50 轮，可通过 `WORKFLOW_PBT_ROUNDS` 调整轮数或用 `WORKFLOW_PBT_SEED` 精确复现单组种子）。

## Protobuf 代码生成

修改 `.proto` 后运行 `make proto`。仓库使用 `protoc-gen-go v1.36.11` 和 `protoc-gen-go-grpc v1.6.2` 生成 `gen/` 下的代码。新字段使用新编号。

后端开放业务 HTTP 提交和查询，以及三个 worker gRPC 方法。进程内调用使用 `workflow.Service`。Scheduler 按二进制 `google.protobuf.Any` 透传工作流输入和上游结果，不依赖业务消息类型注册。`CompleteRequest` 使用字段 7 传递 worker 实例 ID。进程内配置的 gRPC 终态回调默认调用 `Callback.Report`。[通知与结果消息](proto/workflow/worker/worker.proto) · [旧工作流声明退役决策 D014](DECISIONS.md#d014-退役未接线的-workflowapi-协议与-reporter-配置) · [透传决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚)

## 当前实现边界

工作流、步骤、依赖和实例心跳持久化在 PostgreSQL。业务回调地址和待通知记录在进程内存中，后端重启会丢失待投递通知。终态工作流持续保存在 PostgreSQL 中。一个任务只保留当前轮的结果回执。[状态归属与通知决策](DECISIONS.md)
