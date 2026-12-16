# 仓库协作规则

本文件适用于本仓库的设计、编码、测试和代码审查。使用中文沟通；代码和协议名称沿用项目既有术语。

## 设计与编码依据

开始相关工作前，阅读并应用以下 skill；如果当前会话已提供完整内容，无需重复读取：

- [go-rules](../../../../.agents/skills/go-rules/SKILL.md)：Go 实现、错误处理、资源所有权、context、并发和测试。
- [karpathy-guidelines](../../../../.codex/skills/karpathy-guidelines/SKILL.md)：KISS、YAGNI、最小完整修改和可验证目标。
- [software-design-practice](../../../../.codex/skills/software-design-practice/SKILL.md)：模块职责、信息归属、对外契约和维护成本。

上述路径是本机 skill 位置；其他环境应查找同名 skill。不可用时说明限制，不假称已读取；本文件中的项目规则仍然适用。

用户当前要求、项目设计契约、已有公共 API 和 `go.mod` 约束优先于通用设计偏好。不要为了套用规则升级 Go、修改公共签名或增加框架。发生真实契约冲突时说明影响；仅对无法从上下文确定的行为取舍提问。

- 先理解相关实现、调用者、测试和失败路径，再确定可验证的目标。局部修改不要求另写架构方案。
- 只实现当前需求。优先具体类型或函数；仅在当前消费者确有需要时引入接口、抽象层和配置。
- 按职责、知识归属和生命周期组织代码，不按固定行数拆分，不机械增加 `common`、`shared` 或 `interfaces` 包。
- 只修改本次所需代码，清理本次改动造成的未使用内容；无关问题可指出，不顺带重构。
- 返回或处理有意义的错误，保持已承诺的错误识别语义；跨公共边界不要无意泄露内部驱动细节。
- 明确资源的获取、移交和释放责任。沿调用链传递 context，释放派生 context，确保 goroutine 有 owner、退出条件和可观察的完成方式。
- 共享可变状态必须有所有权或同步机制；按实际资源预算限制并发与队列，不用无限 goroutine 承接无界输入。
- 注释解释契约、不变量和原因。生成代码通过生成器更新，不手工修改。
- 用户只要求 review 时，默认不修改代码。发现应包含位置、触发条件、影响和最小建议；设计偏好与行为缺陷分开，没有实质问题时直接说明。

<!-- CODEGRAPH_START -->
## CodeGraph

当仓库根目录存在 `.codegraph/` 时，需要定位或理解代码，应先使用 CodeGraph，再按需要使用 `rg` 或读取未覆盖的文件：

- 优先调用 `codegraph_explore`，传入本仓库绝对路径 `projectPath`，在 query 中明确相关文件、符号或调用链问题。工具延迟加载时，先按名称发现工具。
- MCP 不可用时，可在仓库根目录执行 `codegraph explore "符号或问题"`。
- 利用返回的源码、调用链和依赖范围核对修改影响；已经返回的完整源码不重复读取。
- CodeGraph 不可用或结果不足时，说明限制并用 `rg`、文件读取及测试补足；Git 状态、diff 和非代码文档可直接读取。
- 根目录没有 `.codegraph/` 时跳过 CodeGraph。索引由用户决定，不擅自初始化、重建或提交 `.codegraph/`。
<!-- CODEGRAPH_END -->

## 目录职责与依赖方向

业务方经 `POST /v1/workflows` 提交工作流 DAG 并保存 `workflow_id`，经 `GET /v1/workflows/{id}` 查询状态和结果，经 `GET /v1/workflows/{id}/detail` 查询步骤状态与 DAG 拓扑，经 `POST /v1/workflows/{id}/cancel` 原子取消运行中工作流，或经 `GET /v1/workers/{instance_id}` 观测 Worker 在线活性。PostgreSQL 仅由调度服务进程（如 `cmd/app`）直接访问，外部业务调用方与自有 worker 均仅通过调度服务的 HTTP / gRPC 网络接口通信；进程内 `workflow.Service` 用于组装定制调度服务端进程与契约测试。自有 worker 通过 gRPC 独占领取步骤，每秒上报心跳并提交结果。[当前架构图](architecture.html) · [Pull 决策 D006](DECISIONS.md#d006-worker-通过-grpc-独占领取步骤) · [查询决策 D009](DECISIONS.md#d009-业务方按工作流-id-查询状态和结果) · [移除回调决策 D024](DECISIONS.md#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) · [DB 独占与 REST 收敛决策 D031](DECISIONS.md#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit)

- `business/app` 提供统一业务 HTTP 入口（`HTTPServer` 直接持有 `workflow.Service` 与可选 `WorkerStatusReader`）：`POST /v1/workflows` 接收动态 DAG JSON 定义（4 MiB 请求体上限，超限返回 413；JSON 非法、`timeout_ms` 非法或 `workflow.ErrInvalidWorkflow` 映射为 400；底层存储错误记日志并返回通用脱敏 500；成功后返回 `202` + `Cache-Control: no-store` + `{"workflow_id","status":"RUNNING"}`）；`cmd/app` 为 HTTP 服务设置 `ReadHeaderTimeout=5s`、`ReadTimeout=30s`、`IdleTimeout=60s`。结果查询调用 `workflow.Service.GetResult` 读取持久化状态和结果，详情查询（`GET /v1/workflows/{id}/detail`）调用 `workflow.Service.Detail` 在单次 SQL 快照内返回工作流摘要及含 `DependsOn`（有序直接依赖）、`JoinPolicy`、步骤持久化输出（`result`）与服务端本地微秒级 RFC3339 状态时间（`state_changed_at`）的步骤列表，主动取消（`POST /v1/workflows/{id}/cancel`）调用 `workflow.Service.Cancel` 原子取消运行中工作流及未完成步骤（返回 `200` + `{"workflow_id","cancelled"}`，未知 ID 返回 `404`），Worker 在线观测（`GET /v1/workers/{instance_id}`）经可选接口 `WorkerStatusReader`（在 `cmd/app` 注入 `*scheduler.Scheduler`）调用 `GetWorkerStatus` 返回 `online` 与 UTC `last_heartbeat_at`（未知或已清理实例返回 `200` + `online: false` 且省略时间），上述路由均可由连接同一 PostgreSQL 的任一后端处理。
- `cmd/app` 默认在 `127.0.0.1:9090` 提供 worker gRPC。跨主机连接要求双向 TLS，受专用 Worker CA 信任的客户端可领取任意类型的就绪步骤；启动监听前先完成本地配置校验与数据库连接池初始化（未显式配置时默认 `MaxConns=max(16,4*NumCPU)`、`statement_timeout=30s`、`lock_timeout=5s`、`idle_in_transaction_session_timeout=30s`）及 `5s` `Ping` 探活，并以默认 7 天（`168h`，可通过 `WORKFLOW_RETENTION=0` 关闭）配置终态工作流清理。任意服务组件异常退出或收到停机信号时，在单一 30 秒超时上下文内并行优雅关闭 gRPC（`context.AfterFunc` 兜底强停）与 HTTP 入口，待在途请求完成后再关闭连接池并以对应退出码退出。[连接决策 D007](DECISIONS.md#d007-worker-grpc-跨主机连接使用双向-tls) · [收敛决策 D026](DECISIONS.md#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机) · [韧性与清理决策 D028](DECISIONS.md#d028-加固数据库连接池与启动探活收紧开放任务索引并按完成时间清理终态工作流)
- Scheduler 独占 PostgreSQL 中的 `workflow`、`task`、`task_dependency` 和 `worker_session`。创建前校验非空步骤列表、步骤类型非空、字段长度（`workflow_type`/`task_type <= 64`、`task_key`/`result_task_key <= 128`）、每个步骤的版本与 `max_concurrency`/`max_attempts` 及整数版本/优先级均落在 PostgreSQL `int32` 合法范围内且 `JoinPolicy` 合法，且创建参数/引用/环校验错误均统一包装为 `ErrInvalidWorkflow`；`Scheduler.Run` 校验 `PollInterval > 0` 与 `WorkflowRetention >= 0`，每步维护均受 `30s` 单步超时约束。工作流总期限、心跳判活及状态时间统一以 PostgreSQL 数据库时钟为单一权威时钟源（`Heartbeat` 是 `worker_session` 唯一写入口，获取连接后计算单调经过时长并相对 `now()` 落库实例活性，失联超 20 秒回归时先回收旧 `RUNNING` 执行；期限、判活与 `WAITING` 进入时间使用 `clock_timestamp()`）。创建事务在完成参数、键唯一性、依赖引用与无环拓扑校验后以 `pgx.Batch` 原子写入 `RUNNING` 工作流、初始步骤（无依赖根步骤直接写入 `READY`，有依赖步骤写入 `BLOCKED`，并写入不可变 `workflow_priority` 副本）和依赖边；`Get`/`GetResult`/`Detail`/`Cancel` 对未知工作流统一返回 `ErrWorkflowNotFound`（不泄露 `pgx.ErrNoRows`）。步骤进入终态时：正常成功上报（`SUCCEEDED`）走单次 `pgx.Batch` 隐式事务（1 RTT，Prepared Statement，严格保序 `worker_session FOR SHARE -> workflow FOR UPDATE -> 单句成功结算 CTE`，确保持锁后以新鲜 Read Committed 快照观测同工作流并发分支完成），完成步骤结算、沿 `idx_task_dependency_upstream` 同步推进直接下游 `BLOCKED` 步骤为 `READY`，并在无剩余开放步骤且未过 `deadline_at` 时一步结算工作流为 `SUCCEEDED` 并写入结果与完成时间；失败上报与超时回收在已持 `workflow` 锁的事务内经 `execution.finishFailure` 完成重试、由 `ALL_SETTLED` 下游接管的 `FAILED` 推进或工作流级联关闭。维护循环收敛为纯时间驱动的 4 步：处理工作流总期限、以单条 1 RTT SQL 直接原子批量回收最多 100 条超时 `WAITING`（走 `idx_task_first_report(lease_expires_at,id)` 并按 `workflow.id` 升序 `FOR UPDATE SKIP LOCKED` 批写）并同句探查剩余配额的失联 `RUNNING`（走 `idx_task_running_owner(lease_owner,id)` 递归 Skip Scan + `worker_session_pkey` 点查绕过 24h 离线会话）再逐条主键 `FOR UPDATE SKIP LOCKED` 回收、按批清理离线超过 24 小时且无 `RUNNING` 任务的 `worker_session` 行，以及在配置 `WorkflowRetention > 0` 时按 `completed_at` 分批级联清理超期终态工作流。同一数据库至少需要一个运行中的维护循环。领取（`PullTaskImpl`）不写 `worker_session`（空拉纯只读），直接从 `task` 单表 `idx_task_pull(task_type, task_version, workflow_priority DESC, created_at, priority DESC, id)` 驱动并以单条自提交 Prepared SQL CTE（1 RTT，零重规划，不更新 `workflow` 索引列以保持 HOT Update）按 `workflow -> task` 锁序独占 READY 步骤及并发名额（极端并发下目标步骤已被领走时零写入重试避免假空拉），先物化读取直接前置步骤的终态、输出与错误消息，再以 `clock_timestamp()` 原子写入 `WAITING` 与有限 20 秒首报期限并向 worker 原样透传工作流原始输入和依赖结果（取消或失败时由 PostgreSQL 原生回滚释放，无 `'infinity'` 过渡态）。首个任务心跳记 RUNNING，首报即结果可直接结算。未首报和节点失联的回收门槛各为 20 秒。Worker SDK 使用按 handler 独立空拉冷却（20ms，冷态单探针防空轮询放大、热态允许空闲槽位并发拉取）、单层 `execCtx` 与 `heartbeat` 单协程巡检（本地 `18s` 失联阈值，1s 巡检在 `18s–19s` 内触发），到期或撤销时取消对应执行，连续失联触及本地阈值时取消当前会话全部在途执行并轮换新 `instance_id` 使旧会话彻底静默以便服务端回收。步骤最终失败时，当且仅当该步骤存在下游且所有直接下游均为 `ALL_SETTLED` 时不终止工作流，仅释放名额并交由下游汇聚；否则连同工作流取消或到期一起，在同一事务关闭未完成步骤，保留已接受且尚未被新领取取代的失败回执。到期的工作流返回创建时配置的 fallback。[建图决策 D017](DECISIONS.md#d017-创建事务中按提交图校验依赖环) · [汇聚与透传决策 D018](DECISIONS.md#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) · [回收决策 D008](DECISIONS.md#d008-全局执行回收由-scheduler-维护循环触发) · [时钟与边界决策 D020](DECISIONS.md#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) · [形式化验证边界 D021](DECISIONS.md#d021-聚焦高价值纯决策核的-gobra-验证并修复整数边界缺陷) · [同步领取决策 D023](DECISIONS.md#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) · [单写续活与单层取消 D025](DECISIONS.md#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) · [单步收尾与并行停机 D026](DECISIONS.md#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机) · [单事务领取收敛 D027](DECISIONS.md#d027-将-claimtask-收敛为先读后写的标准单事务并移除-infinity-预留与同步补偿) · [韧性与清理决策 D028](DECISIONS.md#d028-加固数据库连接池与启动探活收紧开放任务索引并按完成时间清理终态工作流) · [高活跃调优决策 D029](DECISIONS.md#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收) · [单表直拉与单句结算决策 D030](DECISIONS.md#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却) · [分层收敛与简化决策 D033](DECISIONS.md#d033-收口-workflow-契约分层统一-heartbeat-事务并精简-worker-与-http-样板)

使用、配置和验证见 [README.md](README.md)，架构硬约束见 [ARCHITECTURE.md](ARCHITECTURE.md)，状态归属与演进决策见 [DECISIONS.md](DECISIONS.md)。

| 位置 | 职责与约束 |
| --- | --- |
| `cmd/app` | 后端组装入口（HTTP 入口、内嵌 Web 控制台、Worker gRPC 服务与 Scheduler 维护循环）。 |
| `web` | 零构建内嵌 Web 控制台（`go:embed` 静态页 + 分层 SVG DAG 视图，直调同源 `/v1/workflows*`）。 |
| `examples/order` | [INTEGRATION.md](INTEGRATION.md) 对应的可执行订单业务接入示例（纯 HTTP 客户端、6 步动态 DAG 与 `ALL_SETTLED` 降级、`worker` 与无 DB 依赖的 `pipeline-demo` CLI）。 |
| `business/app` | 工作流创建（`POST /v1/workflows`）、列表分页（`GET /v1/workflows`）、状态/详情查询、主动取消、失败节点重试（`POST /v1/workflows/{id}/steps/{step_key}/retry`）、Worker 在线观测与可选静态 Web UI 挂载 HTTP 入口，直接通过公开 `workflow.Service` 使用引擎。 |
| `workflow` | 面向业务的零内部依赖 Workflow／Step 公共契约（`Service` 接口、类型与 sentinel 错误）及 protobuf 辅助入口。 |
| `workflow/scheduler`、`workflow/scheduler/internal/store` | `*scheduler.Scheduler`（直接实现 `workflow.Service`）、维护循环、worker gRPC 协议与 PostgreSQL 所有权事务。 |
| `workflow/worker` | worker SDK 的本地槽位、独立心跳、handler 取消与结果重报。 |
| `proto`、`gen` | 协议声明及生成代码。修改 `.proto` 后运行 `make proto`。 |
| `tests/contract_postgres` | 真实 PostgreSQL 双实例工作流与 Pull 行为契约、故障边界及随机状态机属性测试。[跨实例查询验证](README.md#跨实例查询验证) · [D022](DECISIONS.md#d022-收敛测试体系移除内存假实现镜像与-gobra-形式化验证) |
| `tests/e2e` | 仅依赖公开契约（HTTP `/v1/workflows*` / `workflow.Service` / gRPC / 多进程真实 `worker.Run`）的黑盒端到端套件，覆盖复杂 DAG 通用性、并行效率与压测（`make e2e-perf`）及边界防 Panic 与节点故障接管；唯一实现适配层收口在 `sut_postgres_test.go`。 |
| `tests/pgtest`、`tests/scripts` | 共享测试 schema 建池（`pgtest`）与 Docker 测试运行脚本。 |
| `schema.sql` | 首次建库的运行时数据库结构。 |

## 必须遵守的设计契约

工作前阅读 [ARCHITECTURE.md](ARCHITECTURE.md)。

1. 用户请求创建 Workflow。公开接口表达 Workflow／Step，数据库行 ID、持有者和锁细节属于 Scheduler。
2. 只有 Scheduler 所属代码访问工作流与步骤状态表并执行转换。依赖推进、失败接管和依赖结果透传由同一调度存储层处理。
3. 步骤声明业务类型、版本和 DAG 约束。工作流总期限和步骤的业务定义分别由其所属层维护。
4. 业务方使用工作流 ID 查询持久化状态和终态结果；后端不维护进程内易失回调队列。修改公开协议要同步调用方、生成代码、测试与文档。

## 测试与验证

- 提交代码前，在仓库根目录执行 `make test`。
- 测试依赖 contract，验证可观察行为，不复制生产算法，不以私有字段、SQL 布局或内部调用顺序固定实现。
- 行为契约测试集中在 `tests/contract_postgres`，通过公开 `workflow` API 与生成 protobuf gRPC 客户端驱动双实例 PostgreSQL Scheduler；夹具接线与存储不变量校验放在 `implementation_fixture_test.go` 中。[D022](DECISIONS.md#d022-收敛测试体系移除内存假实现镜像与-gobra-形式化验证)
- 按风险选测试层级：纯函数、入口参数校验和错误映射用对应包的表驱动单测覆盖，不为此启动 PostgreSQL schema、子进程或完整 `worker.Run`；事务、锁竞争、跨实例回收和状态守恒由 `tests/contract_postgres` 与 `TestStatefulPBT` 覆盖。
- 复用既有测试夹具：需要临时测试 schema 时统一使用 `tests/pgtest`，不在各包复制建库与清库逻辑；包内单测复用同包 helper/stub，避免在多个子用例重复搭建相同测试服务。
- 同步退场过时测试：架构收敛、功能移除或新增更强不变量覆盖时，同步删除或合并已被替代的旧单点场景与孤立夹具，避免测试只增不减。
- 控制验证手段维护税：不引入无持续运行机制的 Fuzz、脆弱的 `EXPLAIN` 文本断言、生成代码逐字段反射、内存假引擎镜像或演示程序编译测试；确需引入新验证工具链须先有明确的风险覆盖缺口证据。
- 契约变更先定义测试；修复缺陷优先验证用例在修复前失败、修复后通过。只有公开契约有意调整时，才相应修改测试预期。
- 普通包级测试遵循已有位置；跨模块、协议和集成测试遵循上述目录。纯文档或无行为修改不补机械测试。
- Go 修改执行 `gofmt` 和相关包测试；共享协议或跨包影响扩大验证范围，并发改动按风险运行 race。使用真实边界测试验证网络和数据库行为，不以 mock 通过替代。
- 按改动范围选择命令，不对每次局部修改机械执行全部检查：

  ```bash
  go test ./...
  go vet ./...
  # 使用允许创建、删除测试 schema 的数据库；设置 TEST_DATABASE_URL 后运行：
  go test -race ./tests/contract_postgres -count=1
  git diff --check
  ```

- PG 测试环境按 README 和 `tests/scripts/test-postgres-contract.sh` 配置。未配置数据库导致的跳过不算 PG 验证通过。
- 交付说明行为变化、实际执行的验证和剩余限制；区分未运行、环境阻塞与已有失败。测试通过后仅在有新改动或未解决风险时重复验证。
