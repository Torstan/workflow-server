# 架构决策

以下记录追溯已采纳的决策。当前运行路径和限制见[架构图](architecture.html)，接口归属及测试约束见[架构约束](ARCHITECTURE.md)。

## D001 调度状态由 Scheduler 持有

2026-12-06 修订。状态与事务的归属继续适用。下文描述的派发、步骤回调和租约恢复在 [D005](#d005-分两步替换步骤执行机制) 第一步移除。
2026-12-07 修订。[D031](#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit) 将状态归属进一步收紧到进程部署边界：PostgreSQL 仅由调度服务进程直接访问，外部业务调用方与 Worker 均通过调度服务网络接口通信，进程内 `workflow.Service` 仅作为定制调度服务端进程的组装 API 与测试夹具入口。

**状态归属已采纳。** 业务层提交 Workflow，公开 Go API 提供 Workflow／Step 语义。只有 Scheduler 所属代码读写 PostgreSQL 的工作流、步骤和依赖表。原实现中，步骤回调适配器校验消息形状后调用 Scheduler，由后者按 workflow → task 的顺序加锁，验证工作流状态、步骤状态、执行 ID 和期限。回调提交当前步骤，后续调度轮询推进下游。

创建、领取、回调、取消和超时共用状态转换规则，可在事务中处理并发写入。若允许业务入口或 callback handler 持有表和写入规则，多处实现都需维护同一锁顺序。现有边界见初版 `86418b6`、异步锁与期限修正 `50097af` 和包边界调整 `ce4fa61`。[Scheduler](workflow/scheduler/scheduler.go) · [Postgres Store](workflow/scheduler/internal/store/postgres.go) · [独立契约](tests/contract/workflow_contract_test.go)

拆分或转移状态所有权会同时影响公开接口、存量状态、事务和契约测试。新增写入方或更换持久化实现时，需重新验证取消、租约恢复和迟到回调的并发结果。[PostgreSQL 契约验证](README.md#真实-postgresql-调度器测试)

## D002 Worker 派发与步骤回调用统一的 protobuf 契约

2026-12-06 修订。[D005](#d005-分两步替换步骤执行机制) 第一步取代本决策的主动派发、接受和完成回调契约。以下是当时选择两阶段协议的依据。

**旧执行协议已被 D005 取代。** `de87ec6` 用 `ExecuteRequest`、`ExecuteResponse` 和 `CompleteRequest` 统一 HTTP 与 gRPC。异步接受通过 `Accepted` 表达，身份和回调地址由消息携带，完成时回传同一组标识。HTTP 使用二进制 protobuf，gRPC 使用生成的服务。后来 [D003](#d003-protobuf-使用无版本后缀的命名空间) 替换了原决策中的 `v1` 命名空间。[现存的通知与结果消息](proto/workflow/worker/worker.proto)

显式消息可以共用字段校验，接受响应也有独立类型。此前依赖 transport metadata、特殊 `Any.TypeUrl` 和 JSON 步骤回调，继续兼容这些格式会保留两套身份与接受语义。后端和 worker 需同步升级。当时的网络接线及失败场景由 worker 和 callback 契约覆盖，旧用例可在版本 `9efe842` 中查阅。

恢复旧协议或支持混合部署会涉及两端适配、旧执行标识识别和交叉版本验证。需要独立升级后端与 worker 时，应重新决定兼容窗口。[替换范围](#d005-分两步替换步骤执行机制)

## D003 Protobuf 使用无版本后缀的命名空间

2026-12-06 修订。命名空间继续适用。旧步骤方法和执行器配置的生命周期见 [D005](#d005-分两步替换步骤执行机制)。业务 gRPC 声明的移除见 [D011](#d011-移除未接入后端的业务-grpc-声明)。

**已采纳，当前生成代码及调用方已使用新命名。** `d5b29e6` 移除 proto 包、Go 生成目录和 RPC 方法路径中的 `v1`，采用 `demo`、`workflow.worker` 等包名。这样 proto 声明、Go 导入、完整 RPC 方法和业务消息名沿用同一套命名。这一选择替换 [D002](#d002-worker-派发与步骤回调用统一的-protobuf-契约) 中的原命名。保留旧命名可兼容既有类型 URL 和 RPC 路径。[Worker 协议](proto/workflow/worker/worker.proto) · [示例消息](proto/demo/demo.proto)

后端、worker 与客户端需一起升级。存量 `Any.type_url` 和步骤执行器配置中的旧 RPC 方法名不会自动迁移。若需继续执行或解析旧工作流，须处理存量值。需要跨版本互操作或恢复旧数据时，重新核对命名兼容和迁移方案。[代码生成与升级约束](README.md#protobuf-代码生成)

## D004 业务层按终态投递最终结果

**业务通知已采纳。2026-12-03 由 [D010](#d010-scheduler-在数据库内结束-reporting) 替代可选 Scheduler Reporter 的成功收尾职责。** 工作流终态由 Scheduler 持久化。提供 `callback_url` 时，业务层保存地址和待处理工作流 ID，`CompletionWatcher` 经公开 Go API 读取终态及结果后调用 `Notifier`。业务接收器失败时，调用方仍可通过 [D009](#d009-业务方按工作流-id-查询状态和结果) 查询。[后端组装](cmd/app/main.go) · [CompletionWatcher](business/app/completion.go) · [Notifier](business/app/notifier.go)

原方案还允许配置 runtime `Reporter`，由调度器在汇报成功后标记 `SUCCEEDED`，当时的默认后端未启用该选项。当前业务回调在 2xx 后清理内存记录，失败在后续扫描重试。后端重启会丢失这些记录。若要求跨重启或跨实例恢复投递，需决定投递状态的持久化归属、与终态提交的关系，以及重复通知的确认方式。[调度运行时](workflow/scheduler/runtime/engine.go) · [当前实现边界](README.md#当前实现边界)

2026-12-06 更新回调登记入口和 watcher 归属，见 [D013](#d013-每个业务服务由一个-completionwatcher-投递通知)。
2026-12-06 补充，[D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 为回调投递增加有界并发、指数退避、永久失败与上限淘汰策略。
2026-12-06 替代，[D024](#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) 因进程内内存登记存在重启丢通知风险，已移除业务层主动回调机制，结果统一由主调按工作流 ID 查询持久化状态。

## D005 分两步替换步骤执行机制

**已采纳，2026-12-02。两个阶段均已实施。** 系统尚未上线。第一步删除 LOCAL 插件、SYNC／ASYNC 选择、按地址主动派发、步骤完成回调及其重试和步骤超时。步骤定义只描述业务工作和 DAG。旧执行机制横跨定义、运行时、网络协议和表结构。拆成两个可验证的改动，能先证明 Scheduler 停止执行，再单独验证 worker 接手与故障恢复。首次建库直接使用本阶段的 schema。

第一步的运行边界是工作流可提交、查询、取消。Scheduler 继续检查依赖、条件、输入，处理工作流总期限、fallback 及结果汇总。已准备好的业务步骤保持 READY，依赖它的步骤保持 BLOCKED。业务层的提交类型、最终结果通知及其重试独立于步骤执行，沿用 [D004](#d004-业务层按终态投递最终结果)。包括名为 `demo.async` 的业务提交类型，其名称用于选择输入消息和 DAG。步骤执行标识、尝试上限、工作流并发等共用数据与最终业务通知协议保留。

第二步引入 worker 领取、任务心跳、结果上报及失联接管。阶段一的中间版本不能运行业务 handler。恢复旧方式需要同时恢复原协议、运行时、表字段及 worker，旧实现可在本决策前的仓库版本查到。[D001](#d001-调度状态由-scheduler-持有) · [D002](#d002-worker-派发与步骤回调用统一的-protobuf-契约)

第一步的同一组断言已在内存和 PostgreSQL 17 双 Scheduler 上验证就绪等待、取消、总期限 fallback 和整条 DAG 条件跳过。实际后端也验证了两个示例返回 202，随后向业务接收器投递各自的期限失败结果。[工作流契约](tests/contract/workflow_contract_test.go) · [公开协议契约](tests/worker/surface_test.go)

第二步的运行契约见 [D006](#d006-worker-通过-grpc-独占领取步骤)。

## D006 Worker 通过 gRPC 独占领取步骤

**已采纳并实施，2026-12-02。** 沿用 D001 的 Scheduler 状态所有权、D003 的协议命名和 D004 的最终业务通知。Worker 每次为一个空槽按类型和版本拉取一项工作。Scheduler 在 PostgreSQL 事务内独占 task，写进程实例 ID、新执行 ID，同时占用工作流名额。PostgreSQL 在预留提交后紧接着采集数据库时间，设定首报截止，随后服务端才可发包。发送期间其他 Scheduler 也不能把该步骤授予另一个 worker。

非空 Pull 响应进入 grpc-go 本机发送队列且服务端该 RPC 成功结束，才记录 WAITING，进入时间取此次发送事件的 Unix 微秒。数据库中的预留能识别比发送记录先到的有效首报。迟到的记录不得覆盖 RUNNING、终态或新轮次。Worker 收到任务立即执行，由独立协程每秒用 Heartbeat 上报完整的在途执行 ID。第一条有效任务心跳转 RUNNING 并计一次，首报即结果也只计一次。每次真正进入状态只保留当前进入时间。

领取提交后满 20 秒没有该任务的首报，即使实例在线也可回收该任务，消耗零次尝试。确认后的执行按实例的最后有效心跳接收时刻判活，满 20 秒失联。全局扫描由 [D008](#d008-全局执行回收由-scheduler-维护循环触发) 的维护循环触发。成功 Pull（含空结果）也以请求接收时刻登记实例。实例心跳保存在共享 worker_session，空闲实例可从任一 Scheduler 查询。重新领取使用新执行 ID，旧执行收到取消指令，外部操作按稳定的工作流、步骤和业务操作键去重。

可重试的业务失败立即重新就绪。已确认的失联执行在回收时根据剩余次数决定是否重新就绪。次数耗尽时工作流立即失败并同事务取消其他未完成步骤。沿用工作流总期限和到期 fallback。ReportResult 复用 CompleteRequest，增加 instance_id。当前 task 行保留最近已接受的结果，支持相同回执重放，后继领取覆盖该回执。跨轮历史、额外确认 RPC 和独立队列表均不在本阶段范围。如需跨轮回执或改变故障判定，需重新评估持久化和两端协议。

| 持久化事实 | 当前表示 |
| --- | --- |
| 实例在线时间 | `worker_session(instance_id, last_heartbeat_at)`。只推进时间，空闲实例也有记录。 |
| 所有权与首报 | 复用 `task.lease_owner`、`execution_id` 和 `lease_expires_at`。提交与设截止之间以 PostgreSQL 的 `infinity` 表示尚不可发送。首报心跳清空该截止。 |
| 当前步骤状态 | `status` 与 `state_changed_at_us` 一起更新。重复心跳或结果重放保留原时间。 |
| 名额、次数与回执 | 复用 `workflow.running_tasks`、`task.attempt/max_attempts` 及当前任务行的类型、结果字节和错误消息。 |

worker 的业务执行和结果回执各有明确的结束条件。失去心跳回执满 20 秒后停止 handler。即便空槽成功 Pull 使该实例仍在线，worker 也保留待结算的执行，报告本轮中断或重发已发送的原始结果，直到收到确定答复、撤销或达到工作流期限。

工作流详情在同一 PostgreSQL 快照中读工作流和步骤，从而可以观察到最终失败与兄弟步骤取消的一致结果。业务 handler 在整个进程中共用一份在途执行列表。[协议](proto/workflow/worker/worker.proto) · [数据库结构](schema.sql) · [独占与回收事务](workflow/scheduler/internal/store/pull.go) · [公开契约](tests/contract/pull_contract_test.go) · [gRPC 发送边界](tests/contract_postgres/pull_send_contract_test.go)

实际验证使用 PostgreSQL 18.4、两个 Scheduler 和独立 worker 进程。暂停 A 后，B 在最后一次有效心跳后约 20.1 秒开始执行。A 恢复后停止旧 handler，旧结果得到 `FailedPrecondition`，工作流保留 B 的输出。另在空槽持续 Pull、心跳回执丢失时验证了本地 handler 按时停止、网络恢复后按剩余次数结算。两个业务示例均收到成功终态通知。[SDK 契约](workflow/worker/worker_test.go) · [发送、失败和不确定投递](tests/contract_postgres/pull_send_contract_test.go)

独立复核由未参与实现的审查者 `pull_independent_review` 完成，结论为通过。复核覆盖发送内容与 WAITING 匹配、提交前后暂停、双实例锁竞争、失败详情的一致快照，以及 worker 完全或部分断联后的结算和旧轮隔离。

Worker 连接的部署与认证边界见 [D007](#d007-worker-grpc-跨主机连接使用双向-tls)。
2026-12-06 修订，[D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 将心跳与创建期限统一为 PostgreSQL `clock_timestamp()` 单一权威时钟源。
2026-12-06 修订，[D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 将 `WAITING` 状态与 `worker_session` 活性登记由 `*stats.End` 异步 `FinishPull` 改为在 `ClaimTask` 内同步提交，部分替代本决策中发送入队后记录 `WAITING` 与未发立即释放的传输边界契约。
2026-12-06 修订，[D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 移除 `PullTask` 对 `worker_session` 的活性写入并将 Worker SDK 简化为单层 `execCtx` 与 `heartbeat` 单协程巡检，部分替代本决策中“成功 Pull 也登记实例在线”与“心跳失联后仍保留待结算执行上报中断”的契约。
2026-12-06 修订，[D027](#d027-将-claimtask-收敛为先读后写的标准单事务并移除-infinity-预留与同步补偿) 将 `ClaimTask` 收敛为先读依赖、最后写 `WAITING` 与 20 秒有限首报期限的标准单事务，移除 `task.lease_expires_at='infinity'` 过渡态、batch 内显式 `COMMIT` 与未发释放补偿。

**2026-12-06 补充，已实施。** 旧版在关闭工作流时会清除已接受的可重试失败回执。关闭事务现在保留该轮执行 ID、实例和失败原文，用可空的 `task.receipt_error_message` 区分原文与步骤详情的关闭原因。空字符串也是有效原文。仍在执行的步骤撤销授予。新领取继续覆盖旧轮回执。数据库先加列，所有重报接收端支持读取原文后再启用新的关闭写入。已被旧版清除的回执无法回填。[升级和回退顺序](README.md#升级失败回执存储)

创建工作流时，每个步骤的版本必须在 worker 协议可表达的正 `int32` 范围内。旧版允许版本为 0 或负数的步骤进入就绪状态。由创建入口拒绝整个无效 DAG，避免替业务方猜测 handler 的版本。存量步骤的版本若为 0 或负数，由业务方确定正确版本。

同一组回归用例在修复前失败，修复后通过。PostgreSQL 17.12 上，旧版写入的可重试失败经加列和新版取消后，原文重报成功，改报关闭原因得到 `AlreadyExists`。旧读取逻辑会误认关闭原因，仅升级读取逻辑的实例能正确处理这两种重报。`make test` 通过。独立审查者 `receipt_compat_review` 核对了事务、回执身份、版本边界和升级回退，结论为通过。[回执回归](tests/contract_postgres/pull_contract_test.go) · [版本边界回归](tests/contract_postgres/two_step_workflow_test.go)

## D007 Worker gRPC 跨主机连接使用双向 TLS

**已采纳，2026-12-02。** [D006](#d006-worker-通过-grpc-独占领取步骤) 的三个 RPC 能读取业务输入和写入步骤结果。默认全网卡明文监听时，能连接的对端可自行声明 worker 身份。`cmd/app` 默认在 `127.0.0.1:9090` 监听，本机示例可使用明文。监听非回环地址前必须配置服务端证书、私钥和专用 Worker CA。Scheduler 在 TLS 握手中验证 worker 证书，worker 验证 Scheduler 证书和目标名称。

专用 Worker CA 的签发范围就是 Worker RPC 的授权范围。获准连接的 worker 共用这三个 RPC，`instance_id` 继续标识进程实例。握手统一保护三个 RPC，部署方负责分发和管理证书。仅依赖监听地址会限制跨主机使用，单靠网络隔离也无法由后端验证客户端身份。恢复跨主机明文会重新暴露业务输入和执行结果的写入入口。若需按业务类型或租户授权，须重新确定证书身份与步骤权限如何关联。[运行配置](README.md#运行后端)

已实施。真实进程验证了默认回环监听和非回环明文拒绝启动。合成证书的真实 gRPC 握手验证了受信 worker 可调用，缺少证书、异 CA 证书、明文和服务端 SAN 不匹配均被拒绝。独立复核 `/root/contracts` 通过，覆盖服务端监听、双端证书校验和嵌入 API 兼容性。[启动回归用例](cmd/app/main_test.go)

## D008 全局执行回收由 Scheduler 维护循环触发

**已采纳并实施，2026-12-02。** [D006](#d006-worker-通过-grpc-独占领取步骤) 的全局回收曾在维护循环和每次 `PullTask` 中运行。空 Pull 同步检查两类到期执行后才查找匹配任务。含 10,000 个活跃执行的本地 PostgreSQL 对照中，移出全局回收使每次空 Pull 的数据库语句从 12 条降至 8 条，中位延迟从 1.86 ms 降至 0.15 ms。

由现有 Scheduler 维护循环独立触发全局扫描。`PullTask` 查找匹配的就绪步骤，成功空 Pull 仍登记实例活动。保留实例恢复时在续期前处理该实例的旧执行，以及确认未发出时立即释放授予。20 秒仍是允许全局回收的最早时刻。实际接管取决于维护周期、积压、锁竞争和下一次匹配的 Pull。共享数据库至少要有一个健康的维护循环。

保留 Pull 同步回收可以由请求推动接管，但空轮询会放大全局数据库工作。若积压下的接管延迟超出部署要求，先测量维护吞吐和锁等待，再评估回收批次或周期。回退只需恢复同步触发点。[维护循环](workflow/scheduler/runtime/engine.go) · [领取与回收](workflow/scheduler/internal/store/pull.go)

在 PostgreSQL 18.4 和真实 gRPC 上，旧实现的空 Pull 把无关的过期预留从 WAITING 改为 READY。修复后，恢复维护循环前步骤保持 WAITING。恢复后无需再次 Pull 即可观察到 READY。另用 121 个到期执行验证了默认一秒周期下前 100 项和剩余 21 项分别在两轮维护中恢复。现有双 Scheduler 契约和全量 race 测试通过。独立复核 `/root/contracts` 通过，覆盖回收触发点和测试资源清理。[回归用例](tests/contract_postgres/pull_send_contract_test.go)

2026-12-06 修订，[D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 移除 `PullTask` 中的 `worker_session` 写入，空 Pull 变为纯只读查询，失联实例恢复前的旧执行回收统一由 `Heartbeat` 触发。

## D009 业务方按工作流 ID 查询状态和结果

**已采纳并实施，2026-12-03。** 数小时的 CPU 或 GPU 工作流即使已经提交结果，后端重启也会丢掉 [D004](#d004-业务层按终态投递最终结果) 的待通知记录。业务方持久保存 `POST /v1/submit` 返回的 `WorkflowID`，用 `GET /v1/workflows/{id}` 轮询。任一连接同一 PostgreSQL 的后端均通过 `workflow.Service.GetResult` 读取一次工作流状态和汇总结果。查询使用 `200` 返回 `workflow_id` 和 `status`，工作流达到终态时可返回 `result`（`type_url` 和 Base64 `payload`）或 `error_message`。失败时可同时返回原因与 fallback，取消时返回状态与已有原因。工作流不存在返回 `404`，存储异常返回通用 `500`。

`callback_url` 可省略，此时提交只需持久化工作流。提供回调的调用方继续使用 D004 的尽力投递，查询也适用于这些工作流。复用已有状态和结果，轮询成本由调用方频率决定。持久化回调队列需要额外的投递状态和重试协调；业务可接受轮询延迟时，直接查询已提交结果即可。此接口沿用可信业务 HTTP 边界。跨信任边界部署需要认证和工作流归属校验。存储结构和执行恢复规则保持现有契约。回退时查询方需要切到支持该接口的后端，已存工作流无需迁移。

在 PostgreSQL 18.4 的 HTTP 和 gRPC 回归用例中，旧后端对已知 ID 返回 404。修复后，第二个实例可查询运行中状态和 Worker 已提交的原始结果。补充验证无结果步骤的已存工作流从 HTTP 500 修复为 HTTP 200。强制终止真实后端进程并重启后，同一 ID 返回相同终态和 protobuf 字节。原回调客户端成功收到通知。全仓 race 测试和 `go vet` 通过，独立复核 `/root/worker` 覆盖了查询、旧回调兼容、无结果步骤的记录和架构边界。[HTTP 实现](business/app/http.go) · [回归用例](tests/contract_postgres/workflow_query_test.go)

2026-12-07 修订。[D031](#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit) 以通用动态创建接口 `POST /v1/workflows` 替代原模板提交接口 `POST /v1/submit`，查询与取消接口保持不变。

## D010 Scheduler 在数据库内结束 REPORTING

**已采纳并实施，2026-12-03。** [D004](#d004-业务层按终态投递最终结果) 的可选 Scheduler Reporter 曾允许外部接收器决定工作流何时成功。旧版默认后端未配置该接收器，仍需领取报告、写租约并确认成功。现在由 Scheduler 完成数据库内的状态转换，业务层继续在终态后按回调地址投递，[D009](#d009-业务方按工作流-id-查询状态和结果) 的查询读取同一份结果。

所有步骤成功或跳过后，先将选定结果与 `REPORTING` 一起提交。维护循环再将仍处于 `REPORTING` 且尚未到期的工作流置为 `SUCCEEDED`，写入完成时间。另一实例可从已提交的 `REPORTING` 续办。取消或到期仍可在两次提交之间生效，到期使用创建时配置的 fallback。

移除外部报告、领取次数、失败原因、重试时刻、报告租约及其专用索引。新代码可读取仍有旧报告列的数据库。启用过外部报告的部署应先完成仍需送达的报告，再切换维护实例。旧后端退出后可清理五列。清理后回退旧程序需要恢复旧列、默认值及索引，历史领取次数和报告错误无法从工作流结果还原。若将来要求工作流成功前必须取得外部确认，再决定其交付和恢复契约。[旧库升级](README.md#升级仍有报告列或-reporting-状态的数据库) · [存量工作流回归](tests/contract_postgres/workflow_query_test.go)

收尾沿用每轮批量上限与跳过已锁行的行为，按 `updated_at` 索引待结算的 `REPORTING` 行。PostgreSQL 17.12 在一万条运行中工作流、零条待收尾工作流的实测中，删除旧索引后按全表筛选，使用新局部索引后只命中一个共享缓冲页。Reporter 的 Go 兼容配置随后在 [D014](#d014-退役未接线的-workflowapi-协议与-reporter-配置) 退役。

旧实现在恢复测试中一直等待原报告重试时刻。新实现在同一用例中返回已保存的成功结果、到期 fallback 和取消结果。两个真实后端共享 PostgreSQL 17.12，按旧库升级步骤删列前后，业务回调与跨实例查询均返回相同的结果字节。`make test` 通过。独立复核 `report_retirement_review` 通过，双连接实测覆盖取消和成功收尾分别先持锁的顺序，并核对了升级后的数据与索引。

2026-12-06 替代，[D026](#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机) 移除 `REPORTING` 中间态、`CompleteReportingWorkflows`、`idx_workflow_completion` 与 `RunConfig.ClaimBatch`，改为由 `ReconcileWorkflows` 单条原子 SQL 直接将未到期工作流结算为 `SUCCEEDED`。

## D011 移除未接入后端的业务 gRPC 声明

**已采纳并实施，2026-12-03。** 原 `business.api.BackendService` 和 `business.api.ResultReceiver` 只有 protobuf 声明和生成的消息类型。默认后端的业务提交和查询走 HTTP，仓内调用方使用这些 HTTP 路由。移除 `proto/business/api/backend.proto`、生成包 `workflowmvp/gen/business/api` 和对应生成入口。运行中的协议见 [D009 的业务查询](#d009-业务方按工作流-id-查询状态和结果) 和 [D004 的终态通知](#d004-业务层按终态投递最终结果)。

仓外如果使用已删除的 proto 生成代码或导入生成包，需要固定旧版本或迁移到实际提供的接口。继续分发声明可以兼容这些调用方，代价是保留后端尚未提供的服务契约。若今后有明确的业务 gRPC 需求，再确定 RPC 语义和部署兼容要求。需要回退声明时，可以从 Git 恢复 proto、生成包与生成入口。

在隔离目录运行 `make proto`，生成结果与当前 `gen/` 逐字节一致。`make test` 通过，公开协议用例覆盖 WorkerScheduler 和终态通知方法。独立复核 `compatibility_review` 核对了删除范围、生成入口、运行中的协议和待通知记录的登记行为，复核通过。仓外调用情况仍待核对。[公开协议用例](tests/worker/surface_test.go) · [业务回调回归](tests/contract_postgres/workflow_notification_test.go)

## D012 业务层复用工作流载荷与结果

**已采纳并实施，2026-12-03。** `workflow` 持有提交载荷和工作流结果的 Go 类型。业务提交直接使用 `workflow.ProtoEnvelope`，通知直接传递 `workflow.Result`，回调配置继续由 `business/contract.CallbackSpec` 表达。独立的业务结果结构会重复维护工作流状态和载荷类型，并要求提交、构建与通知逐层转换。HTTP 投递按 [D004](#d004-业务层按终态投递最终结果) 编码 `Any`，进程内配置的 gRPC 投递使用 gRPC 的消息编码。查询继续读取 [D009](#d009-业务方按工作流-id-查询状态和结果) 的持久化结果。

2026-12-06 修订。[D019](#d019-收敛历史残留包死字段与跨层重复类型) 将 `CallbackKind`、`CallbackSpec` 并入 `business/app`，移除独立的 `business/contract` 包。

这次移除重复的业务 Go 类型，调整 `app.Request.Payload` 的类型以及 `Service.Submission` 和 `Notifier.Send` 的签名。仓内调用方同步迁移。依赖原类型的仓外 Go 调用方可以固定旧版本，或改用 `workflow` 类型和 `CallbackSpec`。保留独立模型的理由应来自实际的业务结果语义，例如回调需要额外的业务数据。若需回退，可从 Git 恢复这些 Go 类型和调用点。

`make test` 通过。回归覆盖 HTTP 通知重试与清理、跨实例查询以及 gRPC 默认和自定义方法收到的 `Any`。示例客户端用例核对提交载荷、类型 URL 和省略的 `request_id` 字段。独立复核 `compatibility_review` 核对 Go 类型迁移、HTTP 和 gRPC 消息及两个 demo 的输入边界，复核通过。仓外 Go 使用情况仍待核对。[通知回归](tests/contract_postgres/workflow_notification_test.go) · [示例客户端用例](cmd/demo/async-client/main_test.go)

## D013 每个业务服务由一个 CompletionWatcher 投递通知

**已采纳并实施，2026-12-04。** 业务进程为每个 `app.Service` 运行一个 `CompletionWatcher`。提交成功且有回调地址时，`Service.Submit` 按工作流 ID 保存回调配置。该 watcher 扫描服务内的待通知记录。沿用 [D004](#d004-业务层按终态投递最终结果) 的终态投递、失败重试和成功清理，以及 [D012](#d012-业务层复用工作流载荷与结果) 的载荷与结果类型。[提交服务](business/app/service.go) · [通知扫描](business/app/completion.go)

此前 HTTP 入口在登记后还要调用 `Track` 选择 watcher，Go 调用方漏调时会留下待通知记录。仓内后端只运行一个 watcher，因此去掉二次登记与每条记录上的 watcher 列表。Go 调用方升级时移除 `Track` 调用和 `HTTPServer.Watcher` 初始化，为服务启动一个 watcher。需要按接收方隔离投递时，再决定分配和去重规则。回退涉及恢复 HTTP 接线和 Go 调用点。

在真实 PostgreSQL 的 race 回归中，直接 Go 提交用例由等待回调超时转为收到对应工作流的回调并清除登记。HTTP 用例验证了 202 前登记、失败后重试以及每次投递只读取一次结果。默认和自定义 gRPC 回调仍收到原始 `Any`。[通知回归](tests/contract_postgres/workflow_notification_test.go)

2026-12-06 修订，[D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 将 `CompletionWatcher` 串行扫描调整为单轮有界并发与失败退避淘汰，并增加回调 URL 入口校验与连接生命周期上限。
2026-12-06 替代，[D024](#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) 移除 `CompletionWatcher`、`Notifier` 及内存待通知登记。

## D014 退役未接线的 workflow.api 协议与 Reporter 配置

**已采纳并实施，2026-12-04。** `workflow.api.WorkflowService` 在当前后端没有注册，仓内生成包只用于旧步骤声明的描述符断言。移除该 proto、生成包和生成入口。按 [D010](#d010-scheduler-在数据库内结束-reporting) 已退役的 Reporter 同时移除 `RunConfig.Owner`、`LeaseDuration` 和 `ReportRetry`。现有调用通过公开 Go 工作流 API、业务 HTTP 和 worker gRPC 完成。[后端组装](cmd/app/main.go) · [维护配置](workflow/scheduler/runtime/engine.go)

继续分发这些声明会保留一套后端未提供的服务和失效配置。已确认可以调整 Go 与 Proto 源码兼容性。原生成包的消费者可固定旧版本，或改用实际提供的接口。配置调用方可去掉废弃字段。若后续需要工作流 gRPC 服务，先确定其兼容契约。回退可从 Git 恢复声明与生成入口。

隔离运行 `make proto` 后，保留的生成文件逐字节一致。公开契约用例验证了 WorkerScheduler 的三个 RPC 和 `Callback.Report`。[公开协议断言](tests/worker/surface_test.go)

独立复核 `compatibility_review` 核对了 D013 的回调接线与通知契约、D014 的接口退役与重新生成，以及 Scheduler 的创建和回滚行为。代码复核通过。受控 PostgreSQL 用例在基线 `844bc5c` 和当前版本都复现了回收事务取消时的 TCP 写超时日志。最后一次 `make test` 通过，覆盖全仓 Go race 与 vet、真实 PostgreSQL 契约和 Gobra 证明。

## D015 在字段绑定和服务入口报告可恢复错误

**已采纳并实施，2026-12-04。** Protobuf 绑定由 `protodata` 校验字段形状并按目标位宽转换数值。路径中间只允许单值消息，来源可读取列表末端。map 来源、未知枚举编号、超出目标数值范围和没有类型的空消息返回错误。有效标量及已知枚举沿用现有转换。Scheduler 经 [D001](#d001-调度状态由-scheduler-持有) 的事务记录绑定失败，步骤和工作流进入 `FAILED`，其他未完成步骤被取消。如果业务需要 map 范围内的访问或未知枚举透传，再明确路径和转换契约。[Protobuf 绑定](workflow/internal/protodata/protodata.go) · [输入准备](workflow/scheduler/internal/store/postgres.go)

沿用 [D006](#d006-worker-通过-grpc-独占领取步骤) 的收发事件和锁顺序。Pull 与 Heartbeat 在访问存储前确认请求带有传输事件状态。丢弃原请求 context 的拦截器收到 gRPC `Internal`，该次请求没有领取或续期副作用。`Scheduler.Run` 在轮询间隔非正时返回配置错误，沿用 [D013](#d013-每个业务服务由一个-completionwatcher-投递通知) 的 watcher 在间隔非正时记录配置错误并结束运行。Go 调用方继续使用现有签名和配置字段。回退会重新暴露上述 panic 或数值溢出。[worker 接线](workflow/scheduler/worker.go) · [维护循环](workflow/scheduler/runtime/engine.go) · [通知扫描](business/app/completion.go)

新增用例在原实现上复现了 panic 和越界写入，修复后通过。真实 PostgreSQL 的定向回归确认未知枚举和数值溢出提交为失败状态，同一个 Scheduler 随后还能领取输入绑定正确的工作流。Pull 和 Heartbeat 缺少上下文时返回 `Internal`，有效 worker 仍能领取原步骤。`make test` 通过，覆盖 Go race、vet、真实 PostgreSQL 契约和 Gobra。[字段回归](workflow/internal/protodata/protodata_test.go) · [Worker RPC 回归](tests/contract_postgres/pull_send_contract_test.go)

2026-12-06 修订，已采纳并实施。直接按 32 位解析十进制文本会改变有效 `double` 来源在舍入中点的绑定结果，与保留既有转换的要求冲突。`float` 目标恢复按 64 位解析再窄化。有限值窄化为无穷时返回范围错误，合法值仍用 `ValueOfFloat32` 写入，保留动态消息所需的精确类型。舍入中点回归由写入 `1.0000001192092896` 修复为写入 `1`，动态消息写入和越界用例通过。`protodata` 与 Scheduler 相关包通过 race 和 vet。[转换实现](workflow/internal/protodata/protodata.go) · [舍入回归](workflow/internal/protodata/protodata_test.go)

2026-12-06 修订。[D018](#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) 移除调度侧字段反射绑定，部分替代本决策中 `protodata.Get`/`Set` 转换契约；服务入口校验与 `Marshal`/`New` 契约继续适用。同日 [D019](#d019-收敛历史残留包死字段与跨层重复类型) 将 `protodata.Marshal`/`New` 直接内联进 [protobuf.go](workflow/protobuf.go)。
2026-12-06 修订。[D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 移除 `grpc.StatsHandler` 传输上下文依赖，替代本决策中 Pull/Heartbeat 校验传输上下文返回 `Internal` 的约束。

## D016 由条件分词结果确定输出引用

**已采纳并实施，2026-12-04。** Scheduler 复用同一次条件分词来收集输出引用和求值。引号内的 `${...}` 是字符串字面量。原先按子串识别引用，会尝试解码未被引用的空输出，并将可就绪的步骤记为失败。Scheduler 在现有维护事务内批量读取真实引用或输入绑定所需的上游输出。条件引用直接查找 ProtoJSON 视图中的值，沿用比较规则和 [D001](#d001-调度状态由-scheduler-持有) 的失败事务。绑定沿用 [D015](#d015-在字段绑定和服务入口报告可恢复错误) 的 protobuf 字段路径。回退会重新暴露字面量引发的失败，无需迁移持久化的条件或表结构。[条件解析](workflow/internal/condition/condition.go) · [维护事务](workflow/scheduler/internal/store/postgres.go)

两步测试通过公开接口证明串行依赖、并行执行、绑定输入和终态结果。首报期限与独占名额由已有 PostgreSQL 专项用例覆盖。逐列约束应由实际的存储不变量或迁移契约驱动。[两步行为测试](tests/contract_postgres/two_step_workflow_test.go) · [并发名额](tests/contract_postgres/pull_send_contract_test.go) · [首报期限](tests/contract_postgres/pull_crash_test.go)

真实 PostgreSQL 回归中，带引号的字面量用例在基线使下游进入 `FAILED`，修复后进入 `READY` 并可领取。缺少真正引用的输出仍导致失败，正常输出比较仍可就绪。四个两步场景在简化前后均通过。`make test` 通过，覆盖全仓 race、vet、真实 PostgreSQL 契约和 Gobra。[条件回归](tests/contract_postgres/step_condition_test.go)

**2026-12-06 修订，已采纳并实施。** 依赖满足后，Scheduler 沿用一次批查读取条件和绑定所需的上游输出。条件求值只将自身引用的上游输出转成 ProtoJSON。条件为假时写入 `SKIPPED`。条件为真后才解码仅供绑定使用的输出并准备步骤输入。条件求值失败和需要绑定时的输入准备失败沿用原事务处理。工作流输入校验和持久化格式沿用现有契约。回退会重新暴露条件为假时的绑定解码错误。[步骤准备](workflow/scheduler/internal/store/postgres.go)

PostgreSQL 17.12 和真实 gRPC 的同一用例中，上游成功且没有输出，条件为假的下游由 `FAILED` 改为 `SKIPPED`，工作流最终成功。条件为真时，缺少绑定输出仍使步骤失败，合法输出绑定后由 worker 收到对应字节。[条件回归](tests/contract_postgres/step_condition_test.go)

2026-12-06 修订。[D018](#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) 移除调度侧条件求值与 `SKIPPED` 状态，替代本决策。

## D017 创建事务中按提交图校验依赖环

**已采纳并实施，2026-12-04。** 旧版 Scheduler 用递归 SQL 枚举依赖路径查找环。无环的汇合图也可能产生大量路径，使创建事务用尽 PostgreSQL 临时文件预算。Scheduler 继续在同一事务内写入工作流、步骤和依赖边，先由现有步骤校验和数据库约束处理无效键及依赖，再根据本次提交的边按顺序移除入度为零的步骤。未处理完的步骤表示有环，沿用 `dependency cycle` 错误并回滚。校验时间和内存随步骤数与边数线性增长。

将验环放在依赖写入之后，保留未知依赖、重复依赖、自依赖与环同时出现时的错误顺序。依赖边继续用于维护循环推进流程。回退可恢复原 SQL，无需迁移表结构。若允许在创建事务内从提交以外的来源补充依赖边，须重新确定验环使用的图。[调度状态归属 D001](#d001-调度状态由-scheduler-持有) · [建图事务](workflow/scheduler/internal/store/postgres.go) · [建图回归](tests/contract_postgres/create_workflow_test.go)

PostgreSQL 17.12 在 128 MiB 临时文件上限下，旧实现创建 38 步汇合图时触及上限。新实现在相同限制下创建成功，查询可见全部步骤。环与未知依赖在改动前后均返回原错误，按返回的工作流 ID 查询均得到工作流不存在。包含本次两项改动的 `make test` 通过。[建图回归](tests/contract_postgres/create_workflow_test.go)

## D018 调度器透传原始依赖结果并用单开关 JoinPolicy 管理汇聚

**已采纳并实施，2026-12-05。** 系统尚未上线，无需保持旧版字段绑定与条件求值兼容。为同时支持完整结构化合并（`ALL_OF`）和降级/尽最大努力合并（`ALL_SETTLED`），并降低引擎长期复杂度：

- **数据流去反射透传**：移除步骤级的 `InputTypeURL`、`Bindings`、`Condition`、`SKIPPED` 状态，删除 `workflow/internal/condition`、`workflow/internal/resolver` 和 `protodata.Get`/`Set` 字段反射层（部分替代 [D015](#d015-在字段绑定和服务入口报告可恢复错误)，替代 [D016](#d016-由条件分词结果确定输出引用)）。演进 [D006](#d006-worker-通过-grpc-独占领取步骤) 的 `AssignedTask` 协议：将单 `input` 替换为 `workflow_input`（工作流原始 `Any`）和 `map<string, StepOutcome> dependencies`（按 `DependsOn` 的上游 `step_key` 索引，携带 `CompletionStatus`、`output` 和 `error_message`）。Scheduler 不再依赖业务 Protobuf 注册表，由 Worker 用 Go 强类型代码完成结构解包、分支判断与合并。
- **单开关汇聚控制流**：在 `TaskDefinition` 与 `task` 表引入唯一的 `JoinPolicy`（默认 `ALL_SUCCEEDED`，可选 `ALL_SETTLED`），不引入额外的 `OnFailure` 开关。当步骤最终失败（上报或租约回收耗尽重试）时，**当且仅当该步骤存在下游且所有直接依赖它的下游均为 `ALL_SETTLED`**，才不终止工作流，仅标记本步骤 `FAILED` 并归还 `running_tasks` 名额；否则立即 `failWorkflow`。`PromoteDependencies` 简化为单条纯 SQL 批量推进；`ReconcileWorkflows` 在所有步骤进入终态（`SUCCEEDED`/`FAILED`）时收尾，并仅取 `status='SUCCEEDED'` 的结果步骤输出。
- **替代方案与取舍**：曾评估保留 `Bindings` 并叠加 `OnFailure`、`Binding.Optional`、`tasks.<key>.status`、条件短路求值及 `protodata.Set` 复杂类型反射，但会显著抬高调度状态机与反射维护成本；也评估过为依赖增加别名映射 `Inputs`，当前优先保持零额外字段，直接以 `step_key` 索引。
- **回退成本与重审条件**：改动覆盖 `worker.proto`、`schema.sql`、公开 Go API、Scheduler 存储与测试夹具；上线前可通过版本控制回退，上线后需协调两端协议与表结构迁移。若未来出现以下需求，重新评估扩展：(1) 多步子链（如 `A1 -> A2 -> C(ALL_SETTLED)`）需要整条分支容错；(2) 同一 Worker handler 需跨不同 DAG 复用且无法统一上游 `step_key`（可增加纯字符串别名映射）；(3) 单步需要跨超大载荷传输（应改为外部存储传引用）；(4) 确实需要在调度侧零派发跳过步骤。[Worker 协议](proto/workflow/worker/worker.proto) · [数据库结构](schema.sql) · [依赖推进](workflow/scheduler/internal/store/postgres.go) · [领取与结算](workflow/scheduler/internal/store/pull.go)

协议契约用例 `TestAssignedTaskAndStepOutcomeFields` 在修改 `.proto` 前按预期失败，重新生成协议并完成实现后通过。真实 PostgreSQL 契约测试验证了未注册业务 Protobuf 类型的完整合并（`ALL_SUCCEEDED`）、失败快速终止、`ALL_SETTLED` 降级合并（失败不取消兄弟步骤、并发名额归还、失败回执幂等与冲突重报、双分支全失败终止工作流、混合下游 fail-fast）及非法 `JoinPolicy` 拒绝。全仓 `make test`（Gobra 0 errors、Go race/vet、真实 PostgreSQL 契约测试及 0 ERROR 日志门禁）通过；独立只读复核针对 `ClaimTask` 依赖读取合并进同批 `pgx.Batch` 与失败释放预留提出修复建议并已完成复核。[协议断言](tests/worker/surface_test.go) · [汇聚与降级契约](tests/contract_postgres/merge_and_settled_test.go)

2026-12-06 修订，[D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 将 `ClaimTask` 依赖读取移入预留提交前事务以收窄提交后持锁窗口，并在 `SendBatch` 出错时无条件释放未发送预留。

## D019 收敛历史残留包、死字段与跨层重复类型

**已采纳并实施，2026-12-05。** [D010](#d010-scheduler-在数据库内结束-reporting)、[D012](#d012-业务层复用工作流载荷与结果)、[D014](#d014-退役未接线的-workflowapi-协议与-reporter-配置)、[D015](#d015-在字段绑定和服务入口报告可恢复错误) 与 [D018](#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) 陆续收敛引擎后，仓内仍残留若干仅剩单一薄封装的包、跨层重复定义及无运行时消费的历史字段。系统尚未上线，为降低认知与同步维护成本：

- **消除薄中转包与假公开入口**：将 `workflow/internal/protodata` 内联回 [workflow/protobuf.go](workflow/protobuf.go)；将 `workflow/scheduler/runtime` 合并入 `workflow/scheduler/maintenance.go`（直接导出 `scheduler.RunConfig` 与 `(*Scheduler).Run`），并取消导出不可外部构造的 `scheduler.New(*store.Postgres)`，保留 `scheduler.NewPostgres`。
- **消除三层重复 DTO 与多余列读取**：在 [workflow/internal/model/model.go](workflow/internal/model/model.go) 集中定义 `TaskDefinition` 与 `Step`，由 `workflow` 和 `scheduler` 以 type alias 暴露并删除 `store.StepView` 及逐层拷贝循环；移除未使用的 `model.Workflow.RunningTasks`，收窄 `workflowQuery` 为仅读取 `Get` / `GetResult` / `Detail` 实际消费的 8 列。
- **清理死字段、不可达状态、微型包与测试边界倒置**：从 `httpSubmit`、`app.Request`、`workflow.CreateRequest`、`tests/contract.SubmitRequest` 移除跨四层静默丢弃的 `RequestID`（HTTP JSON 仍默认忽略未声明字段）；从 [proto/demo/demo.proto](proto/demo/demo.proto) 移除零引用的 `FormatInput` 并重新生成 `gen/demo`；从 Go 与 [schema.sql](schema.sql) 移除不可达状态 `PENDING`；将 16 行的 `business/contract` 并入 [business/app/callback.go](business/app/callback.go)；将仅服务于契约夹具的 PostgreSQL 测试驱动迁至 `tests/internal/postgres`，解除 `workflow/` 对 `tests/contract` 的反向依赖；删除三个历史空目录。
- **局部健壮性修复**：`CompletionWatcher` 统一 `Log == nil` 时的 `slog.Default()` 兜底；`demo.Builder.Build` 改为与 `AsyncBuilder` 一致透传 `r.Payload` 并检查 `MarshalMessage` 错误。
- **替代方案与暂留边界**：曾评估一并移除单实现接口 `scheduler.API` 与生产零调用的 `workflow.Service.Get`，当前暂保留这两个公开契约不变，仅用别名消除内部拷贝；曾评估保留 `RequestID`、`workflow/scheduler/runtime` 或 `business/contract` 以维持源码级向后兼容，但当前系统未上线且死字段易误导幂等语义，优先清理。
- **回退成本与重审条件**：改动只涉及 Go 源码包路径/类型与未上线的演示 proto 及 `schema.sql` 约束，上线前可通过版本控制回退。若未来出现以下需求，再重新引入对应边界：(1) 业务接入需要幂等键（重新设计持久化 `request_id` 唯一约束与冲突语义）；(2) 多状态创建流或独立回调契约包被多业务域共享；(3) `scheduler.API` 确认无多实现需求时再评估收口。

`CompletionWatcher` 空 logger 回归用例先确认修复前 panic、修复后通过。`make proto` 仅更新 `gen/demo/demo.pb.go`；`tests/contract` 与 `tests/contract_postgres` 的三份共享契约文件逐字一致；全仓 `make test`（Gobra `0 errors`、`go vet`、全仓 `go test -race -count=1`、Docker PostgreSQL 17 契约测试及 0 `ERROR` 日志门禁）通过；`architecture.html` 经本地静态服务与浏览器核验全部 SVG 与链接渲染无重叠。独立只读审查（`76fa2e99-377e-4f4f-993a-72653860483a`）核对了改动边界、依赖方向、契约一致性与 `workflowQuery` 窄化安全性，未发现 P0–P3 缺陷。[Protobuf 入口](workflow/protobuf.go) · [维护循环](workflow/scheduler/maintenance.go) · [回调配置](business/app/callback.go)

## D020 统一数据库时钟源、修复领取依赖一致性与调度/回调边界

**已采纳，2026-12-05。** 针对多实例部署与真实 PostgreSQL 压测暴露的跨时钟域偏移、领取批处理竞态、热路径扫描、回调队头阻塞与边界校验缺口，确立以下决策：

- **单一数据库时钟源**：所有调度期限、租约判活与步骤状态时间统一以 PostgreSQL 数据库时钟为准（部分修订 [D006](#d006-worker-通过-grpc-独占领取步骤)）。`CreateWorkflow` 传递正 `Timeout` 并在 SQL 内以 `clock_timestamp()` 计算 `deadline_at`；`Heartbeat` 与 `FinishPull` 在获取数据库连接后用 Go 单调时钟计算年龄 `max(0, time.Since(...))`，在 SQL 内相对事务起始时间 `now()` 计算 `now() - age` 写入 `worker_session.last_heartbeat_at` 与 `WAITING` 的 `state_changed_at_us`（租约与期限判活仍用 `clock_timestamp()`），既消除跨主机墙钟偏移引起的误回收、心跳忽略和状态时间戳倒置，又避免连接池或行锁等待将接收/发送时刻向后推移。替代方案是强制外部 NTP 监控或 DB 往返采样时钟，但会增加外部运维假设或额外延迟。
- **领取依赖读收窄与未发释放**：在 `pgx.SendBatch` 单 `Sync` 管线下第 3/4 条共享隐式事务；将 `ClaimTask` 读取直接前置依赖的 `SELECT` 移入 `batch` 中 `COMMIT` 之前（补充 [D018](#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚)），把提交后的 `observed.at` 窗口收窄为仅写入有限 `lease_expires_at`，避免依赖载荷读取拉长提交后持锁时间并兼容非管线模式；一旦发出 `SendBatch` 失败，无论 `assigned` 是否已扫描，一律调用幂等 `ReleaseUnsent` 避免预留与并发名额卡死 20 秒。
- **索引对齐与有界批处理收尾**：将 `idx_workflow_schedule` 对齐为 `(priority DESC, last_scheduled_at ASC NULLS FIRST, created_at, id) WHERE status='RUNNING'`，补充 `idx_workflow_running_id`、`idx_task_blocked`、`idx_task_open_workflow` 与 `idx_task_dependency_upstream` 索引，并将 `ReconcileWorkflows` 改为与 [D010](#d010-scheduler-在数据库内结束-reporting) 一致的按 `workflow.id` 排序的 `LIMIT 100 FOR UPDATE OF w SKIP LOCKED` 批处理，消除历史全表扫描及单行锁阻塞整轮维护的问题。既有库升级需使用 `CREATE INDEX CONCURRENTLY` 补齐索引。
- **回调有界并发、指数退避淘汰与入口边界**：在保留 [D004](#d004-业务层按终态投递最终结果) 与 [D013](#d013-每个业务服务由一个-completionwatcher-投递通知) 内存登记语义的前提下，`Service.Submit` 校验 HTTP 回调地址合法性；`CompletionWatcher` 每轮将全部到期且未在途的工作流入队，由跨 tick 共享的有界 worker 池（默认最大并发 `8`）投递消除队头阻塞与活跃任务饿死，对 `ErrWorkflowNotFound` 与永久性 HTTP 4xx（非 408/429）立即 `Forget`，对 5xx/网络/408/429/gRPC 失败按基数 `Interval`、上限 `30s` 指数退避并在默认连续 `10` 次失败后放弃并清理；`Notifier` 排空有界 HTTP 响应体复用连接并对 gRPC 连接缓存限制容量（上限 `64`）与关闭后拒绝复用。`Scheduler.Run` 校验 `ClaimBatch > 0`，`Scheduler.Create` 校验非空 `Tasks` 与非空 `TaskDefinition.Type`，Worker SDK 以单探测令牌协调多槽位空闲轮询，`POST /v1/submit` 区分参数错误（400）与存储故障（500），`cmd/app` 在异常退出时返回非零退出码。
- **P3 边界与长期生命周期补充（2026-12-05）**：`CreateWorkflow` 改为预校验后通过单次 `pgx.Batch` 写入工作流、步骤与依赖边（维持 [D017](#d017-创建事务中按提交图校验依赖环) 错误顺序）；新增 `idx_worker_session_heartbeat(last_heartbeat_at, instance_id)` 并由维护循环每轮以 `LIMIT 100 FOR UPDATE OF s SKIP LOCKED` 清理离线超过 `24h` 且无 `RUNNING` 任务的旧会话，同时将 `observeWorker` 改为单句原子 upsert 加锁防恢复竞态；`Scheduler.Get`/`Detail`/`Cancel` 统一将 `pgx.ErrNoRows` 映射为纯 `ErrWorkflowNotFound`；业务 HTTP 为 `POST /v1/submit` 设置 `4 MiB` 请求体上限（超限返回 `413`），`cmd/app` 为 `http.Server` 配置 `ReadHeaderTimeout=5s`、`ReadTimeout=30s`、`IdleTimeout=60s`。
- **回退与重审条件**：上述改动均可在上线前通过版本控制回退；若未来要求失败回调永不放弃并跨进程持久重试，或单轮百级以上慢回调场景需要动态扩缩并发，再重新评估持久化回调队列表与独立投递池。
- **2026-12-06 修订**：[D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 移除异步 `FinishPull`，`WAITING` 时间戳改由 `ClaimTask` 第二阶段直接取 PostgreSQL `clock_timestamp()`，`worker_session` 活性登记合并入 `ClaimTask` 第一阶段（沿用获取连接后计算单调年龄并相对 `now()` 落库的策略）；[D024](#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) 移除本决策中关于回调 URL 校验、`CompletionWatcher` 有界并发退避投递与 `Notifier` 连接缓存的部分（保留其余数据库时钟、领取、索引与入口边界）；[D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 进一步移除 `ClaimTask` 中的 `worker_session` 活性登记，仅由 `Heartbeat` 写入实例活性；[D026](#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机) 移除 `Scheduler.Run` 的 `ClaimBatch` 配置字段与校验；[D027](#d027-将-claimtask-收敛为先读后写的标准单事务并移除-infinity-预留与同步补偿) 移除 `ClaimTask` 的单 Batch 显式 `COMMIT` 两段管线与 `releaseUnsent`，改为标准单事务先读依赖、最后写入 `WAITING` 与有限 20 秒租约。
- **2026-12-07 修订**：[D029](#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收) 将依赖推进与工作流成功收尾内联至 `CreateWorkflow` / `execution.finish`，移除 `PromoteDependencies`、`ReconcileWorkflows` 及对应 `idx_task_blocked`、`idx_workflow_running_id` 索引，并收紧 `idx_workflow_schedule` 为 `WHERE status='RUNNING' AND running_tasks<max_concurrency`；[D030](#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却) 进一步移除 `workflow.last_scheduled_at` 与 `idx_workflow_schedule`，改为 `task` 单表 `idx_task_pull` 直拉，并由 Worker SDK 按 handler 空拉冷却替代单令牌热态串行拉取。

## D021 聚焦高价值纯决策核的 Gobra 验证并修复整数边界缺陷

**2026-12-06 修订：** Gobra 形式化验证工具链已由 [D022](#d022-收敛测试体系移除内存假实现镜像与-gobra-形式化验证) 退役，本决策修复的两处生产整数边界校验/截断（`Scheduler.Create` 的 PostgreSQL `int32` 上下界校验与 `workflow/worker` 的 `WorkflowRemainingMs` 饱和截断）继续保留并改由纯 Go 边界单测守护。

**已采纳并实施，2026-12-05。** 在评估扩展 Gobra 形式化验证的收益与维护税后，确立以下收敛边界：

- **只对生产直调、具真实算术/循环/状态不变量风险的精简纯核启用 Gobra**：`make verify-formal` 统一启用 `--overflow --int32 --checkConsistency --onlyFilesWithHeader`，单容器验证 3 个生产直调纯函数（约 115 行总代码）：`settleAttempt`（步骤尝试次数与终态结算）、`notifyBackoffNanos`（回调指数退避循环防 `int64` 溢出与归纳单调性证明）、`remainingDurationNanos`（工作流剩余毫秒换算防 `int64` 乘法溢出）。
- **明确不引入高样板税的非运行时模型与薄封装**：曾试行将 `pull.go`/`worker.go`/`notifier.go`/`scheduler.go` 拆分为 16 个薄决策函数并附加非生产调用的 `stepLeaseState` 抽象模型与 `witness*()` 样板（约 +1000 行生产文件改动），复盘显示约 60–70% 为形式化脚手架而 SQL 事务、锁顺序与并发竞态仍不在 Gobra 视野内，维护成本与收益失衡，故收敛回上述 3 个高 ROI 核；数据库事务与跨实例并发继续由 `tests/contract_postgres`（及后续可扩展的真实 PG 状态机属性测试）守护。
- **修复两处明确暴露的整数边界缺陷**：(1) [Scheduler.Create](workflow/scheduler/scheduler.go) 补齐 `workflow.Version`、`workflow.Priority`、`MaxConcurrency`、`task.Priority`、`task.MaxAttempts` 的 PostgreSQL `int32` 上下界校验，打通创建入口与 `settleAttempt` 的 `maxAttempts <= 2147483647` 前置契约；(2) [workflow/worker](workflow/worker/worker.go) 通过 `remainingDurationNanos` 将超出 `math.MaxInt64/1_000_000` 的 `WorkflowRemainingMs` 饱和截断至 `math.MaxInt64` 纳秒，消除溢出回绕为负时长导致的静默丢任务缺陷。
- **回退与重审条件**：回退仅需撤销两处边界校验/截断及新增的 2 个精简 `.go` 文件与 `Makefile` 参数，不影响协议与表结构。仅当新增复杂纯算法（如自定义调度配额、位运算/图算法）且算术/循环证明收益显著高于维护成本时，再按 `// +gobra` 纳入验证；对于 SQL 与分布式时序缺陷，优先投入真实 PostgreSQL 属性测试与故障注入。

两处边界修复均先经 TDD 红灯用例复现（`TestCreateRejectsOutOfInt32BoundsBeforeStore`、`TestWorkerClampsOverflowingWorkflowRemainingMs`），修复后转绿；`make verify-formal` 在 3 个包输出 `Gobra found 0 errors across all verified packages` 且 3/3 变异检验精准检出注入缺陷；全仓 `make test`（Gobra、`go vet`、全仓 `go test -race -count=1`、Docker PostgreSQL 17 契约与执行计划测试及 0 `ERROR` 日志门禁）通过。

## D022 收敛测试体系、移除内存假实现镜像与 Gobra 形式化验证

**已采纳并实施，2026-12-05。** 全仓测试与测试基础设施代码曾膨胀至 8,074 行（约为手写生产代码的 2.7 倍），其中包含不触碰生产代码的内存假调度器、逐字复制的双份契约套件、照抄生产分支的 Fuzz 测试、碎片化 Gobra 注解文件与重复测试夹具。为降低长期维护与运行成本，同时保持真实 PostgreSQL 并发、协议与业务契约防线：

- **退役内存假实现镜像，统一由真实 PostgreSQL 承担行为契约验证**：移除不执行任何生产代码的 `tests/internal/runtime` 与逐字镜像 `tests/contract`（修订 [ARCHITECTURE.md](ARCHITECTURE.md) 规则 6–7）。`tests/contract_postgres` 直接面向公开 `workflow` Go API 与 `gen/workflow/worker` gRPC 契约运行双活 Scheduler 测试，并保留随机状态机属性测试 [TestStatefulPBT](tests/contract_postgres/stateful_pbt_test.go) 与 10 条 `REPEATABLE READ` 存储不变量校验；三处重复的测试 schema 建池逻辑统一收敛至零生产依赖的 [tests/pgtest](tests/pgtest/pool.go)。
- **退役 Gobra 验证工具链并保留边界修复**：部分替代 [D021](#d021-聚焦高价值纯决策核的-gobra-验证并修复整数边界缺陷)，移除 `Makefile` 中的 `verify-formal` Docker 步骤与 3 个碎片文件，将 `notifyBackoffNanos`、`settleAttempt`、`remainingDurationNanos`（共 37 行纯逻辑）内联回各自唯一调用方，改用确定性 Go 边界单测覆盖，保留 D021 引入的两处生产整数防溢出/校验逻辑。
- **删除低价值与跨层重复测试**：移除照抄生产条件或仅跑固定种子的 Fuzz 测试、未上线期的生成代码逐字段反射测试、演示程序现场编译测试、脆弱的 `EXPLAIN` 字符串执行计划测试、历史遗留两步测试、子进程回执重放测试及 `workflow/worker` 重复随机 mock，将其覆盖的唯一确定性边界合并至对应包单测与真实 PG 契约用例。
- **替代方案与重审条件**：曾评估保留内存参考实现以在无 Docker 环境运行行为契约，但内存假实现无法验证任何生产代码且带来双份逐字同步税，本机与 CI 均已具备 Docker PostgreSQL 17 能力；若未来引入除 PostgreSQL 之外的第二套持久化调度实现，或系统上线后需跨版本锁定 Protobuf wire 兼容性，再按实际契约引入共享后端契约套件或 `buf breaking` 检查。回退可从 Git 恢复已删测试文件与 `Makefile` 目标。

测试与测试基础设施代码由 8,074 行净降至 4,933 行（全仓净减 3,320+ 行），生产代码零导入 `tests/`。全仓 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all` 与 0 `ERROR` 日志门禁）及定向回归通过；独立只读审查（`39ed806f-49d1-40da-b5fd-af5d0cb3f3e4`）核对三处内联生产函数逐字节等价性、核心契约迁移覆盖、依赖边界与文档链接，结论为通过。

## D023 将 PullTask 的 WAITING 与 worker 活性记录改为同步提交

**已采纳并实施，2026-12-06。** 原 [D006](#d006-worker-通过-grpc-独占领取步骤) 通过 `grpc.StatsHandler` 在 `PullTask` 响应进入发送队列并结束（`*stats.End`）后异步调用 `FinishPull` 写入 `WAITING` 与 `worker_session`。该设计存在两项高成本问题：(1) 服务端需维护 `StatsHandler`、`workerCall` 上下文状态机、迟到 `FinishPull` 覆写保护与拦截器上下文校验（[D015](#d015-在字段绑定和服务入口报告可恢复错误)）；(2) `FinishPull` 在响应发出后异步对 `workflow` 行加 `FOR UPDATE OF w`，与同一工作流背靠背发起的下一次 `PullTask`（`FOR UPDATE OF w SKIP LOCKED`）发生锁竞争，导致单工作流多并行步骤拉取被误判为空。

- **同步提交 `worker_session` 与 `WAITING`**：移除 `grpc.StatsHandler` 状态机与 `FinishPull` 方法。`PullTask` 与 `Heartbeat` 在入口采集单调参考时刻；`ClaimTask` 在第一阶段事务内调用 `observeWorker` 同步登记/推进 `worker_session.last_heartbeat_at`（含失联超 20 秒回归实例的旧 `RUNNING` 回收；空 Pull 在此单事务直接提交返回），在第二阶段紧随 `COMMIT` 写入有限 20 秒 `lease_expires_at` 时同步将步骤置为 `status='WAITING'` 并以 PostgreSQL `clock_timestamp()` 记录 `state_changed_at_us`。锁序严格保持 `worker_session` → `workflow`（按 ID 排序或 `SKIP LOCKED`）→ `task`。
- **契约与替代范围**：部分替代 [D006](#d006-worker-通过-grpc-独占领取步骤)（`WAITING` 由“入队发送成功后记录”调整为“`ClaimTask` 授予并设有限首报期限时同步记录”）、[D015](#d015-在字段绑定和服务入口报告可恢复错误)（移除 `PullTask`/`Heartbeat` 对隐藏传输上下文的 `Internal` 校验，替换 `ctx` 的拦截器不再破坏调用）与 [D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界)（`FinishPull` 时钟锚点改由 `ClaimTask` 承担）。保留 D006 的 20 秒首报超时零尝试消耗回收、D020 的 PostgreSQL 单一时钟源与 `SendBatch` 异常时的 `releaseUnsent` 即时释放；若响应在 `ClaimTask` 提交后因拦截器阻断、传输错误或进程崩溃未送达，任务以 `WAITING` 状态保持 20 秒后自动回收。
- **替代方案与取舍**：曾评估保留异步 `FinishPull` 并去掉其非回归态的 `workflow` 行锁以维持原 D006 传输边界语义，但仍需保留 `StatsHandler`、多一笔数据库事务及迟到 `FinishPull` 竞态分支；在当前系统未上线且无需区分“已授予未入队”与“已入队待首报”的前提下，同步提交整体复杂度最低。
- **回退成本与重审条件**：仅涉及 `workflow/scheduler/worker.go`、`workflow/scheduler/internal/store/pull.go` 及对应契约测试，不涉及 `.proto` 或表结构变更，可通过版本控制回退。若未来业务监控强依赖精确区分“调度已分配但未写入本机 TCP 发送缓冲”与“已发出待首报”，再重新评估传输层事件回调或显式确认协议。

新增同步契约回归 `TestPullCommitsWaitingAndWorkerStatusSynchronously` 先红后绿，`tests/e2e` 单工作流 4 并行任务加速用例通过；全仓 `make test`（Docker PG17、`-race`、`-vet=all` 与 0 `ERROR` 日志门禁）及 `make e2e-perf`（`230.4 tasks/s`，handoff `p95=5.137ms`）通过；独立只读审查（`da002319-29dc-40bc-a5d6-a7f1464de2db`）核对并发锁序、错误取消路径、测试契约隔离、文档一致性与改动范围，并确认遗留文档项修复完成。[Worker RPC 入口](workflow/scheduler/worker.go) · [领取与结算事务](workflow/scheduler/internal/store/pull.go) · [同步领取契约](tests/contract_postgres/pull_send_contract_test.go)

2026-12-06 修订，[D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 移除 `ClaimTask` 第一阶段的 `worker_session` 活性写入，保留本决策中同步提交 `WAITING` 与移除 `FinishPull` 的全部设计。
2026-12-06 修订，[D027](#d027-将-claimtask-收敛为先读后写的标准单事务并移除-infinity-预留与同步补偿) 进一步将同步提交 `WAITING` 收敛为标准单事务，移除 batch 内显式 `COMMIT`、`'infinity'` 预留与 `releaseUnsent`。

## D024 移除业务层进程内主动回调通知并统一按工作流 ID 查询结果

**已采纳并实施，2026-12-06。** 原业务层（[D004](#d004-业务层按终态投递最终结果)、[D013](#d013-每个业务服务由一个-completionwatcher-投递通知) 及 [D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界)）在 `app.Service` 进程内存中保存待通知回调配置，由 `CompletionWatcher` 轮询 `workflow.Service.GetResult` 后经 `Notifier` 投递 HTTP/gRPC 通知。由于待通知记录仅驻留内存，后端重启、实例替换或故障切换会直接丢失未送达通知，且引入了额外的动态协程池、重试退避状态机、gRPC 连接缓存及已弃用的 `Callback.Report` RPC。

- **移除业务层内存回调与废弃回调协议**：删除 `business/app/callback.go`、`completion.go`、`notifier.go`、`Service` 内存 `submissions`、`httpSubmit.CallbackURL` 与 `cmd/app` 的 watcher/notifier 接线；同步从 [proto/workflow/worker/worker.proto](proto/workflow/worker/worker.proto) 移除已弃用的 `service Callback` 并重新生成 `gen/workflow/worker/*`；示例客户端 [cmd/demo/async-client/main.go](cmd/demo/async-client/main.go) 改为提交后轮询 `GET /v1/workflows/{id}`。工作流状态与终态结果统一由主调方通过 `GET /v1/workflows/{id}` 或 Go API `workflow.Service.GetResult` 读取 PostgreSQL 持久化记录（沿用 [D009](#d009-业务方按工作流-id-查询状态和结果)）。
- **契约与替代范围**：替代 [D004](#d004-业务层按终态投递最终结果) 与 [D013](#d013-每个业务服务由一个-completionwatcher-投递通知)；部分替代 [D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 中关于回调校验、有界并发投递、退避淘汰与 `Notifier` 连接缓存的部分（保留 D020 的数据库单一时钟源、领取与索引优化、会话清理、4 MiB 提交体上限与错误映射）；移除 [D014](#d014-退役未接线的-workflowapi-协议与-reporter-配置) 保留至今的 `Callback.Report` 协议声明。
- **替代方案与重审条件**：曾评估将回调任务持久化到 PostgreSQL 独立 outbox 表以支持跨重启投递，但会引入新的持久化表、跨实例投递租约、幂等去重键与死信策略，超出当前需求。在系统尚未上线的前提下直接移除不严谨的内存回调，回退可从 Git 恢复相关 Go 文件与 proto 声明。若未来确需可靠异步推送，须先明确持久化通知存储归属、至少一次投递的幂等契约与失败处置规则后再行设计。

`make proto`、`go vet ./...`、`go build ./...` 与全仓 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all` 与 0 `ERROR` 日志门禁，含跨实例 HTTP 提交/查询回归 `TestE2EBusinessHTTPSubmitAndQuery`）均通过；`architecture.html` 经本地静态服务与浏览器核验 5 项导航、锚点与 SVG 渲染无遮挡；独立只读审查（`31ad7c75-4944-4afb-bc2e-7ef6f84fae2d`）核对代码、proto 生成、测试、文档与 D023 保留边界，已按其反馈修正 `DECISIONS.md` 段落归属及 3 处代码/测试细节并复验通过。[业务服务](business/app/service.go) · [业务 HTTP 路由](business/app/http.go) · [示例轮询客户端](cmd/demo/async-client/main.go) · [Worker 协议](proto/workflow/worker/worker.proto) · [跨实例查询 E2E](tests/e2e/generality_test.go)

2026-12-07 修订。[D031](#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit) 移除 `POST /v1/submit` 及服务端 `business/app.Builder` 注册层，统一为 `POST /v1/workflows` 创建与既有查询/取消 HTTP 接口。

## D025 收口 worker_session 为 Heartbeat 唯一写入口并简化 Worker SDK 为单层取消

**已采纳并实施，2026-12-06。** 原 [D006](#d006-worker-通过-grpc-独占领取步骤) 与 [D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 允许 `PullTask`（含空拉）与 `Heartbeat` 同时写入 `worker_session.last_heartbeat_at`。该双写活性通道导致两项高维护成本：(1) 当 `Heartbeat` 失联超 20 秒但空闲槽位仍在空拉 `PullTask` 时，PostgreSQL 仍将实例视为在线而不会回收 `RUNNING` 任务，迫使 Worker SDK 引入双层取消（`workCtx` / `reportCtx`）并在超时后伪造 `FAILED("worker heartbeat confirmation expired")` 持续重试上报；(2) Worker SDK 为每个在途执行挂载异步 `time.AfterFunc` 定时器，与 `heartbeat` 协程在 `r.mu` 下抢锁竞争 `leaseEnds` / `Reset`，同时空 `PullTask` 每次都开启写事务与 `Heartbeat` 竞争 `worker_session` 行锁。

- **服务端收口 `Heartbeat` 为 `worker_session` 唯一写入口**：移除 `store.Postgres.ClaimTask` 中的 `observeWorker` 调用与 `receivedAt` 参数。空 `PullTask` 退化为纯只读查询（零写入、零 `worker_session` 行锁）；非空 `PullTask` 仍同步提交 `status='WAITING'` 与有限 20 秒 `task.lease_expires_at`（首报即结果时 `FinishExecution` 通过 `coalesce(t.lease_expires_at, ...)` 判活，不依赖 `worker_session`）。Worker 进程本就每秒发送 `Heartbeat`（含空列表），空闲与忙碌实例在线状态均由 `Heartbeat` 统一维护；失联超 20 秒回归时，首条 `Heartbeat` 的 `observeWorker` 仍只回收旧的 `status='RUNNING'` 执行，不误伤新领取的 `WAITING` 步骤。
- **Worker SDK 收敛为单层 `execCtx`、`heartbeat` 单协程巡检与本地到期会话轮换**：移除每任务异步 `time.AfterFunc` 定时器、`workCtx` / `reportCtx` 拆分、`canReport` 与超时伪造 `FAILED` 上报分支。每个在途执行只持有单一 `execCtx`（带工作流总期限）与 `leaseEnds`（本地阈值 `localLossTimeout = lossTimeout - heartbeatInterval = 19s`），`leaseEnds` 的推进与超时判断全部收口在唯一的 `heartbeat` 协程内执行。`Heartbeat` 成功确认且未命中 `CancelExecutionIds` 时直接按 `start + 19s` 续期（不误杀跨过旧 `leaseEnds` 的慢回包）；当任意活跃执行触及本地 `19s` 失联阈值时，在锁内取消当前会话全部在途执行并轮换生成新的 `instance_id`（同时丢弃轮换前在途 `PullTask` 返回的旧会话任务），使旧 `instance_id` 彻底静默，从而在 `[19s, 20s)` 断联恢复与临界超时（Two Generals）场景下均保证服务端 20 秒后可靠回收全部旧 `RUNNING` 任务，新会话可立即拉取新任务；短时抖动（`< 19s`）或 `Heartbeat` 正常而 `ReportResult` 临时失败时，仍保持原样重报原始结果。保留 `r.probe` 单令牌空拉流控。
- **契约与替代范围**：部分替代 [D006](#d006-worker-通过-grpc-独占领取步骤)、[D008](#d008-全局执行回收由-scheduler-维护循环触发)、[D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 与 [D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 中关于 `PullTask` 登记/刷新 `worker_session`、进程永久复用同一 `instance_id` 及 Worker 心跳失联后仍保留待结算执行上报中断的契约；不改变 `.proto` 线协议、`schema.sql` 表结构、20 秒服务端回收门槛及 `PullTask` 同步提交 `WAITING` 的既有保证。
- **替代方案与取舍**：曾评估 (1) 仅移除 Worker 侧 `time.AfterFunc` 而保留双层取消与空 `PullTask` 续活，实现零契约改动，但会继续保留双写活性通道带来的双层 Context 状态机、伪造失败上报及空拉数据库写锁开销；(2) 在 `HeartbeatRequest` 与 `worker_session` 引入单调序号由服务端按快照直接回收未上报 `RUNNING` 任务，可固定 `instance_id` 但需修改 `.proto` 与表结构。在系统尚未上线且 `instance_id` 本为 SDK 内部会话标识的前提下，采用会话轮换 + 单写续活整体复杂度最低且零协议迁移成本。
- **回退成本与重审条件**：仅涉及 `workflow/scheduler/worker.go`、`workflow/scheduler/internal/store/pull.go`、`workflow/worker/worker.go` 及对应测试/文档（含 `schema.sql` 列注释），可通过版本控制回退，无协议与数据迁移成本。若未来存在不发送 `Heartbeat`、仅通过 `PullTask` 维持长任务在线的异构客户端，或外部运维强依赖进程在长断联后仍复用原 `instance_id`，再重新评估协议级单调序号方案。

新增/更新的 TDD 红灯回归（`TestPullTaskDoesNotBlockOnWorkerSessionLockAndCommitsWaiting`、`TestWorkerCancelsAndReleasesSlotsOnHeartbeatLoss` 与复现 `[19s, 20s)` 孤儿任务窗口的真实 PostgreSQL 用例 `TestWorkerHeartbeatOutageRecoveryDoesNotOrphanRunningTask`）均先复现失败、修复后转绿；补充 `TestEmptyPullDoesNotKeepExpiredRunningTaskAlive`、`TestReturningWorkerPullBeforeHeartbeatReclaimsOldRunningOnly` 与 `TestWorkerRenewsOnSlowHeartbeatReplyCrossingPreviousLease`，全仓 `gofmt`、`go vet ./...` 与 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres`、`tests/e2e` 与 0 `ERROR` 日志门禁）通过；独立只读审查（`8ab50ef0-5594-4dc9-925b-58e946e93468`）首轮检出本地到期复用 `instance_id` 的 P1 孤儿任务风险及 `schema.sql` 注释残留，完成会话轮换修复、真实 PG 回归与注释更新后二次复核通过。[领取与心跳事务](workflow/scheduler/internal/store/pull.go) · [Worker SDK](workflow/worker/worker.go) · [双实例契约回归](tests/contract_postgres/pull_send_contract_test.go) · [锁独立性回归](workflow/scheduler/worker_clock_test.go)

2026-12-07 修订：[D030](#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却) 将 Worker SDK 的 `r.probe` 单探测令牌演进为按 handler 独立空拉冷却（冷态单探针 `probing`、热态允许空闲槽位并发拉取与 `wake` 广播唤醒），保留 `Heartbeat` 唯一写入口、单层 `execCtx` 与本地 19 秒失联轮换契约。

## D026 移除 REPORTING 过渡态与 ClaimBatch 并收敛后端并行优雅停机

**已采纳并实施，2026-12-06。** 在 [D010](#d010-scheduler-在数据库内结束-reporting) 移除外部 Scheduler Reporter、[D014](#d014-退役未接线的-workflowapi-协议与-reporter-配置) 退役 Reporter 配置以及 [D024](#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) 移除业务层内存回调之后，维护循环仍串行执行两步无外部副作用的数据库收尾：`ReconcileWorkflows` 先以 `LIMIT 100` 将全终态工作流写入 `REPORTING`，紧接着 `CompleteReportingWorkflows` 再以 `RunConfig.ClaimBatch`（后端默认 `10`）将其置为 `SUCCEEDED`。这一空转中间态迫使公开模型、`schema.sql`（CHECK 约束与专用索引 `idx_workflow_completion`）、`ExpireWorkflows`、维护配置及测试夹具均需额外维护 `REPORTING`。同时，[cmd/app/main.go](cmd/app/main.go) 在优雅停机时各自独立维护两套 30 秒计时器并串行执行 `workerServer.GracefulStop()` 与 `srv.Shutdown(sctx)`，导致 gRPC 排水期间 HTTP 仍继续接受新提交，且长 gRPC 排水会耗尽 HTTP 的停机预算。

- **单步原子结算工作流并移除 `REPORTING` 与 `ClaimBatch`**：`store.Postgres.ReconcileWorkflows` 沿用按 `workflow.id` 排序的 `LIMIT 100 FOR UPDATE OF w SKIP LOCKED` 批处理，在单条 `UPDATE` 中直接写入 `status='SUCCEEDED'`、`completed_at=clock_timestamp()` 以及处于 `SUCCEEDED` 的结果步骤输出（保留 `w.deadline_at>clock_timestamp()` 守卫）。删除 `CompleteReportingWorkflows`、`workflow.Reporting`、`model.Reporting`、`RunConfig.ClaimBatch` 与 [schema.sql](schema.sql) 中的 `REPORTING` 约束值及 `idx_workflow_completion` 索引（`idx_workflow_deadline` 与 `ExpireWorkflows` 收敛为仅匹配 `status='RUNNING'`）。维护循环由 6 步收敛为 5 步，保留 `RunConfig{PollInterval}` 结构体签名。
- **后端统一停机上下文并并行关闭入口**：[cmd/app/main.go](cmd/app/main.go) 抽取局部 `start` 闭包消除三处重复协程启动样板，并将优雅停机收口至单一 30 秒 `sctx` 配合 `context.AfterFunc(sctx, workerServer.Stop)`，并行执行 `workerServer.GracefulStop()` 与 `httpServer.Shutdown(sctx)`（`Shutdown` 超时或失败时记日志并 `Close()` 兜底），全部完成后再 `serving.Wait()` 并释放数据库连接池。
- **契约与替代范围**：替代 [D010](#d010-scheduler-在数据库内结束-reporting) 中关于先提交 `REPORTING` 再二阶段结算 `SUCCEEDED` 及 `idx_workflow_completion` 的设计；部分修订 [D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 中关于 `Scheduler.Run` 校验 `ClaimBatch > 0` 的条款（保留 `ReconcileWorkflows` 有界批处理与其余索引/时钟边界）。保留工作流状态查询、总期限 fallback 与单协程串行维护循环不变。
- **替代方案与重审条件**：曾评估将 `PromoteDependencies` 与 `ReconcileWorkflows` 进一步内联到 `CreateWorkflow` 和 `execution.finish` 写事务中以缩减为 3 步纯时间维护，但这会把 `BLOCKED -> READY` 规则拆散到两处并拉长热路径 `worker_session -> workflow` 持锁时间，在未实测 `PollInterval` 步间延迟成为瓶颈前不实施；亦评估在 `cmd/app` 引入 `golang.org/x/sync/errgroup`，但因 `http.Server`/`grpc.Server` 不接受 `ctx` 无法消除停机监听块且会新增直接依赖，故未采用。系统尚未上线，回退可通过版本控制恢复；若存量测试/预发库已存在 `REPORTING` 行，升级前须先排空或一次性结算后再收紧约束与删索引。若未来重新要求工作流成功前必须取得外部确认握手，再按真实持久化交付协议设计状态机。

先红后绿回归 `TestReconcileWorkflowsCompletesDirectlyToSucceeded`（改前停留在 `REPORTING` 且 `completed_at=<nil>`，改后一步结算为 `SUCCEEDED` 并写入结果与完成时间）与 `TestShutdownServersDrainsConcurrentlyAndEnforcesSingleTimeout`（改前 gRPC 排水期间 HTTP 仍接受新请求，改后并发停服且受单一超时强停），并补充 `TestMainExitsZeroOnSIGTERM`；全仓 `gofmt`、`go vet ./...`、`git diff --check` 与 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres`、`tests/e2e` 与 0 `ERROR` 日志门禁）通过；独立只读审查（`e03655cc-c4af-440d-a279-fd70a61de890`）确认 D026 生产代码无 P0/P1 缺陷，已按其反馈补齐 `README.md` 升级 SQL 的 `workflow_status_check` 约束收紧、修复 D010 锚点断链并清理 `cmd/app/main_test.go` 冗余桩方法与并发断言后复验通过。[维护循环](workflow/scheduler/maintenance.go) · [汇总事务](workflow/scheduler/internal/store/postgres.go) · [后端启停](cmd/app/main.go) · [数据库结构](schema.sql)

2026-12-07 修订：[D029](#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收) 触发本决策重审条件，将 `PromoteDependencies` 与 `ReconcileWorkflows` 内联至 `CreateWorkflow` / `execution.finish` 写事务并移出维护循环，保留移除 `REPORTING`、`ClaimBatch` 与后端并行优雅停机的全部设计。

## D027 将 ClaimTask 收敛为先读后写的标准单事务并移除 infinity 预留与同步补偿

**已采纳并实施，2026-12-06。** 在 [D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 移除异步 `FinishPull` 与 [D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 移除 `ClaimTask` 中的 `observeWorker` 后，`store.Postgres.ClaimTask` 成为调度存储层唯一保留“偏精巧事务编排”的路径：它在同一 `pgx.Batch` 内手塞显式 `COMMIT` 将 `lease_expires_at='infinity'` 预留与有限 20 秒 `WAITING` 租约拼成两段管线，并依赖 `PgConn().TxStatus() != 'I'` 探测与两处 `context.WithoutCancel(ctx) + 2s` 同步补偿（`defer tx.Rollback` 与 `releaseUnsent`）。复盘显示该编排存在四项稳定性隐患：(1) 绕过 `pgx.Tx` 状态机并在扩展协议管线中夹带显式 `COMMIT`，与事务级连接池（如 PgBouncer）、代理及驱动升级耦合脆弱；(2) `'infinity'` 概念泄漏至 `Heartbeat`、`currentExecution`、`ReclaimExpiredTasks` 及存储不变量，令 `READY` 带有“已占名额未发包”的隐藏子状态；(3) 数据库变慢导致大量 `PullTask` 超时取消时，每个失败调用都用 `WithoutCancel(2s)` 强行续命回滚并额外抢占新连接写入 `releaseUnsent`，在过载期放大故障；(4) 每次领取需加锁两次 `workflow` 行并自造提交后锁间隙，且第二段隐式事务本身仍需 WAL `COMMIT`，并不能隔离底层存储刷盘卡顿。

- **收敛为先读后写的标准单事务（`pgx.BeginFunc`）**：`ClaimTask` 在单个标准事务内按 `workflow -> task` 锁序执行：(1) `claimWorkflowSQL` 锁定 1 条满足条件的工作流并取回原始输入（空拉直接返回 `nil`，保持零写入）；(2) 锁定最高优先级 `READY` 候选步骤；(3) 在 `loadTaskDependencies` 中读取全部直接前置步骤的终态、输出与错误消息（确保大依赖载荷读取不占用 20 秒首报窗口）；(4) 最后通过单条带 `observed.at = clock_timestamp()` 的 CTE 原子将步骤置为 `status='WAITING'` 与 `lease_expires_at = observed.at + 20s` 并递增 `workflow.running_tasks`，随后标准 `COMMIT`。
- **彻底清理 `'infinity'` 特判与补偿路径**：删除 `claimTask` 拆分、`batch.Queue("COMMIT")`、`PgConn().TxStatus()` 探针、`releaseUnsent` 及两处 `WithoutCancel(2s)`；收紧 `Heartbeat`（直接匹配 `t.status='WAITING'`）、`currentExecution`（移除 `IS DISTINCT FROM 'infinity'`）、`ReclaimExpiredTasks`（移除 `OR (lease_expires_at='infinity' ...)`，待首报回收直接走 `idx_task_first_report` 索引范围扫描）及存储不变量（`running_tasks` 严格等于 `WAITING` + `RUNNING` 数量，`lease_expires_at IS NOT NULL` 严格限定为 `WAITING` 且有限时间戳）。
- **契约与替代范围**：部分替代 [D006](#d006-worker-通过-grpc-独占领取步骤)、[D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 与 [D023](#d023-将-pulltask-的-waiting-与-worker-活性记录改为同步提交) 中关于 `lease_expires_at='infinity'` 不可发送预留、单 Batch 显式 `COMMIT` 与 `SendBatch` 失败时立即 `releaseUnsent` 的实现契约。保留 [D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 空拉纯只读不写 `worker_session`、PostgreSQL 单一时钟源、返回前同步提交 `WAITING` 与 20 秒首报超时零尝试消耗回收、以及 `.proto` 线协议和 `schema.sql` 表结构/索引零破坏性变更。`COMMIT` 前的任何失败或 `ctx` 取消由 PostgreSQL 原生 ACID 回滚立即释放；仅在 `COMMIT` 包已离网卡、等待回包的亚毫秒窗口内 `ctx` 恰好取消时，退守 20 秒由 `ReclaimExpiredTasks` 回收（与 gRPC 传输层不确定投递语义一致）。
- **替代方案与重审条件**：曾评估 (1) 保持现状；(2) 拆成两次标准 `pgx.BeginFunc` 去掉 `batch.Queue("COMMIT")` 但保留 `'infinity'` 与 `releaseUnsent`。前者保留全部协议耦合与雪崩写放大风险，后者保留全仓 `'infinity'` 泄漏与双次锁竞争。在系统追求简单稳定的前提下，标准单事务整体复杂度最低且实测吞吐与延迟更优。回退可通过版本控制恢复，无协议与 DDL 迁移成本；若未来确有外部场景要求把数秒级慢提交与首报窗口解耦，应先从存储 I/O 与大载荷外置治理入手，再评估显式两阶段协议。

先红后绿回归 `TestClaimTaskRollsBackSingleTransactionOnCancel`（在旧实现上因写入 `'infinity'` 触发红灯，重构后 0.13s 转绿并验证取消阻塞单事务后立即回滚释放及收紧后的存储不变量）；全仓 `gofmt`、`go vet ./...`、`make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres` 含 `TestStatefulPBT`、`tests/e2e` 与 0 `ERROR` 日志门禁）及 `make e2e-perf`（`922.0 tasks/s`，Pull RTT `p50=1.122ms / p95=1.61ms`，handoff `p95=5.754ms`）均通过；`architecture.html` 经本地静态服务与浏览器核验通过；独立只读审查（`0b6f6a28-88b2-4df4-ada6-3179bd16f244`）核对锁序、单事务取消回滚、`'infinity'` 清理、存储不变量、D026 兼容性与文档锚点，结论为通过，并按其 P3 建议补齐取消后等待锁等待者归零的断言并复跑验证通过。[领取与心跳事务](workflow/scheduler/internal/store/pull.go) · [单事务取消回滚回归](tests/contract_postgres/pull_claim_race_test.go) · [存储不变量](tests/contract_postgres/implementation_fixture_test.go) · [数据库结构](schema.sql)

2026-12-07 修订：[D029](#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收) 进一步将 `ClaimTask` 由显式多句 `pgx.BeginFunc` 事务收敛为单句自提交 SQL CTE + `pgx.QueryExecModeExec`（空拉与命中均降为 1 RTT 且消除 Generic Plan 退化），保留移除 `'infinity'`、依赖先读及取消回滚语义。

## D028 加固数据库连接池与启动探活、收紧开放任务索引并按完成时间清理终态工作流

**已采纳并实施，2026-12-07。** 针对长期运行与生产启动韧性审查发现的三类数据库运维风险：(1) `cmd/app` 使用 `pgxpool.New` 默认小连接池且启动不做数据库探活，维护循环各步无单步超时兜底；(2) `idx_task_open_workflow` 未排除 `CANCELLED` 终态，导致取消/超时步骤永久膨胀局部索引；(3) 终态 `workflow`/`task`/`task_dependency` 及大二进制载荷无清理机制，表与统计直方图随历史积累持续膨胀并劣化查询计划。确立以下决策：

- **连接池护栏、启动探活与维护单步超时（A1）**：[cmd/app/main.go](cmd/app/main.go) 在本地配置与 TLS 校验后通过 `pgxpool.ParseConfig` 初始化连接池，仅对 `DATABASE_URL` 未显式指定的项设置安全默认值（`MaxConns = max(16, 4*NumCPU)`、`statement_timeout=30s`、`lock_timeout=5s`、`idle_in_transaction_session_timeout=30s`），并在启动 HTTP/gRPC 监听前执行 `5s` `pool.Ping` 探活，不可达即非零退出；[maintenance.go](workflow/scheduler/maintenance.go) 为每步维护派生 `30s` 超时上下文，单步超时按 `ERROR` 记录且不阻塞其余步骤。
- **收紧 `idx_task_open_workflow` 并补齐存储不变量（A2）**：将 [schema.sql](schema.sql) 中的 `idx_task_open_workflow` 谓词收紧为 `WHERE status NOT IN ('SUCCEEDED','FAILED','CANCELLED')`，同步 [ReconcileWorkflows](workflow/scheduler/internal/store/postgres.go) 查询谓词，并在 [implementation_fixture_test.go](tests/contract_postgres/implementation_fixture_test.go) 增加 `running_wf_no_cancelled_tasks` 存储不变量校验（`RUNNING` 工作流不允许存在 `CANCELLED` 步骤）。存量库升级按 [README.md](README.md) 使用 `CREATE INDEX CONCURRENTLY` 在线重建。
- **终态工作流按 `completed_at` 定期级联清理（A3）**：在 [schema.sql](schema.sql) 新增局部索引 `idx_workflow_completed ON workflow(completed_at, id) WHERE completed_at IS NOT NULL`；新增 `store.Postgres.PruneCompletedWorkflows`，以单条 `LIMIT 100 FOR UPDATE OF w SKIP LOCKED` 按 `(completed_at, id)` 批量删除超期终态工作流（依托 `ON DELETE CASCADE` 级联清理 `task` 与 `task_dependency`）。`scheduler.RunConfig.WorkflowRetention` 默认 `0`（嵌入调用方默认不自动删除，负值拒绝启动）；`cmd/app` 默认配置为 `168h`（7 天），可通过 `WORKFLOW_RETENTION` 覆盖（`0` 关闭，负值或非法格式拒绝启动）。超期清理为不可逆删除，清理后 `GET /v1/workflows/{id}`、`GetResult` 与 `Detail` 返回 `404` / `ErrWorkflowNotFound`（补充 [D009](#d009-业务方按工作流-id-查询状态和结果) 的查询保留窗口边界）。
- **替代方案与重审条件**：曾评估将 `WorkflowRetention` 在 `cmd/app` 也默认设为 `0`（需运维手工开启），但默认不清理会导致生产库表与统计信息静默膨胀；当前采用“`cmd/app` 默认 7 天、`WORKFLOW_RETENTION=0` 可关闭、嵌入 `RunConfig` 默认 0 保持向后兼容”的折中方案。若未来需要长期合规审计或冷热分层查询，再评估归档表或按时间分区替代直接删除。回退可通过版本控制恢复代码并设 `WORKFLOW_RETENTION=0`，已删除的历史终态行无法还原。[后端入口](cmd/app/main.go) · [维护循环](workflow/scheduler/maintenance.go) · [存储清理](workflow/scheduler/internal/store/postgres.go) · [数据库结构](schema.sql)

先红后绿回归 `TestMainRejectsUnreachableDatabase` 与 `TestMainRejectsInvalidWorkflowRetention`（改前均因未拦截而超时挂起，改后 0.01–0.02s 报错退出），并补充 `TestParsePoolConfigAndRetention`、`TestPruneCompletedWorkflows` 与 `running_wf_no_cancelled_tasks` 存储不变量；全仓 `gofmt`、`go vet ./...`、`git diff --check` 与 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres` 含 `TestStatefulPBT`、`tests/e2e` 与 0 `ERROR` 日志门禁）全部通过；PostgreSQL 17 `EXPLAIN (ANALYZE, BUFFERS)`（10 万 `workflow` + 20 万 `task` + 10 万 `task_dependency`）验证 `ReconcileWorkflows` 命中收紧后的 `idx_task_open_workflow`，`PruneCompletedWorkflows` 命中 `idx_workflow_completed`（0 命中 `0.009 ms` / 3 页 buffer，100 条级联删除 `2.480 ms`）。独立只读审查（`1b16190a-de7b-41ad-932e-64ffb3ba1e67`）首轮检出 `pool.Ping` 前提前绑定 gRPC 端口与 `hasDSNParam` 解析边界两项 P2，按反馈拆分为 `prepareWorkerListener` + `pgx.ParseConfig` / `strings.EqualFold` 并补齐单测，复跑 `./cmd/app` 与 `./workflow/scheduler/...`（Docker PG17 + `-race -vet=all`）通过，独立复核二次结论为通过。

## D029 写时推进依赖与结算工作流、收敛 ClaimTask 单句 CTE 及无锁探针批量回收

**已采纳并实施，2026-12-07。** 在 5 万活跃工作流规模下，现有调度 SQL 暴露四项结构性放大：(1) `PromoteDependencies` 每轮维护全扫活跃 `BLOCKED` 任务做跨表 `NOT EXISTS`（5 万条 0 命中实测 509 ms / 65 万页 buffer）；(2) `ReconcileWorkflows` 每轮全扫活跃 `RUNNING` 工作流探测 `idx_task_open_workflow`（5 万条 0 命中实测 151 ms / 20 万页 buffer）；(3) `ClaimTask` 在 `pgx` 默认 Prepared Statement 第 6 次执行切入 Generic Plan 后空拉退化为全扫 5 万 `RUNNING` 工作流（91.6 ms，慢 4,100 倍），空拉多出 `BEGIN`/`COMMIT` 2 RTT，且高积压排序携带 `input_data` 并因冗余 `attempt<max_attempts` 无法走 Index-Only Scan；(4) `ReclaimExpiredTasks` 因索引缺排序第二列 `id`、跨表排序、`statement_timestamp()` 估算失真及 24h 离线 `worker_session` 堆积导致单次 `LIMIT 1` Hash 全部 5 万工作流并被外层 `for range 100` 放大百倍，0 超时亦固定耗 4 RTT。确立以下决策：

- **写时同步推进与直接结算，移除全量轮询步骤**：`CreateWorkflow` 将无依赖根步骤直接写入 `READY`（有依赖步骤写为 `BLOCKED`）；`execution.finish` 在已持 `workflow FOR UPDATE` 锁（且 `FinishExecution` 已降级 `worker_session` 为 `FOR SHARE`）的前提下，通过单次 `pgx.Batch` 原子执行步骤更新、沿 `idx_task_dependency_upstream` 仅检查直接下游 `BLOCKED` 节点推进 `READY`，并在 `next == SUCCEEDED` 且 `idx_task_open_workflow` 无剩余开放步骤且未过 `deadline_at` 时一步结算工作流为 `SUCCEEDED` 并写入结果与 `completed_at`。移除 `PromoteDependencies`、`ReconcileWorkflows` 及不再有消费者的 `idx_task_blocked`、`idx_workflow_running_id`，维护循环收敛为 4 步纯时间维护（`ExpireWorkflows`、`ReclaimExpiredTasks`、`PruneExpiredWorkerSessions`、`PruneCompletedWorkflows`）。
- **收敛 `ClaimTask` 为单句自提交 CTE + `pgx.QueryExecModeExec` + 路线 2-1 减负**：将 `ClaimTask` 收敛为单条 SQL CTE（`locked_wf -> locked_task -> deps -> observed -> claimed -> updated_wf`），保留严格 `workflow -> task` 锁序、依赖读取先于 `clock_timestamp()` 锚定及单语句取消回滚，空拉与命中均降为 1 RTT；通过单语句级 `pgx.QueryExecModeExec` 强制 Custom Plan 根除 Generic Plan 空拉退化；将 `idx_workflow_schedule` 收紧为 `WHERE status='RUNNING' AND running_tasks<max_concurrency`，将 `input_type_url`/`input_data` 移出排序阶段，并在 `EXISTS` 中移除冗余的 `t.attempt<t.max_attempts`（同步补充 `ready_attempt_bounds` 存储不变量）。
- **分离 `ReclaimExpiredTasks` 探针与加锁回收**：将 `idx_task_first_report` 补齐为 `(lease_expires_at, id) WHERE lease_expires_at IS NOT NULL`，将 `idx_task_running_owner` 补齐为 `(lease_owner, id) WHERE status='RUNNING'`；先以 1 条无事务只读 SQL（1 RTT、不 Join `workflow`）批量捞取最多 100 条超时候选（`WAITING` 走 `idx_task_first_report` 范围扫描，`RUNNING` 走 `idx_task_running_owner` 递归 Index Skip Scan 仅探测实际持有 `RUNNING` 任务的 `lease_owner`，彻底绕过 24h 历史离线会话），0 超时直接返回；有候选时再逐条开小事务按 `worker_session -> workflow` 锁序做主键点查 `FOR UPDATE SKIP LOCKED` 并调用 `expireExecution` 二次校验。
- **契约与替代范围**：部分替代 [D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界)、[D026](#d026-移除-reporting-过渡态与-claimbatch-并收敛后端并行优雅停机)（重审条件已由 5 万活跃实测触发）与 [D027](#d027-将-claimtask-收敛为先读后写的标准单事务并移除-infinity-预留与同步补偿) 中关于独立维护步推进/收尾、`ClaimTask` 显式多句事务与 `idx_task_blocked`/`idx_workflow_running_id` 索引的约定；保留 [D006](#d006-worker-通过-grpc-独占领取步骤)、[D018](#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚)、[D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 与 [D028](#d028-加固数据库连接池与启动探活收紧开放任务索引并按完成时间清理终态工作流) 的全部对外契约与公平调度顺序（`last_scheduled_at NULLS FIRST`）。工作流末步骤在 `deadline_at` 前成功上报后立即进入 `SUCCEEDED`，不再存在“全步骤成功但工作流停留 `RUNNING` 等待维护收尾”的中间窗口。
- **替代方案与重审条件**：(1) 曾评估在 `workflow`/`task` 增加 `pending_deps`/`open_tasks` 反范式计数列以保留维护循环，但引入冗余状态漂移面且仍存在 `0~1000ms` 步间轮询延迟，不如直接写时推进/结算简洁可靠；(2) `ClaimTask` 高积压 + 极端任务类型倾斜下，当前路线 2-1 保留零新列/零新表与严格 `last_scheduled_at` 公平契约，若后续实测在极端类型倾斜场景下跨表排序仍成为瓶颈，再在“同优先级按 `task` 冗余不可变 `workflow_priority` 做 FIFO（调整轮转公平契约）”与“引入按 `(workflow_id, task_type, task_version)` 聚合的可调度投影表”之间重审；(3) `ReclaimExpiredTasks` 的 `idx_task_running_owner` Skip Scan 复杂度为 $O(\text{持有 RUNNING 任务的活跃 worker 实例数})$，若未来单库并发在线 worker 实例数达到万级再评估为 `worker_session` 增加局部活跃索引标记。存量库由旧版（D028 及之前）前向升级至 D029 时，须在全部 Scheduler 实例切换完毕后、删除 `idx_workflow_running_id`/`idx_task_blocked` 前按 [README.md](README.md#升级调度与汇聚索引) 执行一次性幂等追平 SQL，推进旧实例遗留的就绪 `BLOCKED` 步骤并结算已全终态的 `RUNNING` 工作流；回退可通过版本控制恢复代码及索引定义，无协议变更与数据丢失风险。[存储事务](workflow/scheduler/internal/store/postgres.go) · [领取与回收](workflow/scheduler/internal/store/pull.go) · [维护循环](workflow/scheduler/maintenance.go) · [数据库结构](schema.sql)

先红后绿回归 `TestWriteTimePromotionAndReconciliation`（改前 `CreateWorkflow` 将无依赖根步骤写为 `BLOCKED` 导致红灯，改后全链路无维护循环即完成推进与收尾）与 `TestReclaimExpiredTasksBatchAndOfflineSessionNoise`，补充 `ready_attempt_bounds` 存储不变量；全仓 `gofmt`、`go vet ./...`、`make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres` 含 `TestStatefulPBT`、`tests/e2e` 与 0 `ERROR` 日志门禁）及 `make e2e-perf`（吞吐 `1202.4 tasks/s`，handoff `p95=933µs`，Pull RTT `p50=720µs / p95=954µs`，Report RTT `p50=773µs / p95=1.188ms`）通过；Docker PostgreSQL 17 5 万活跃工作流 + 5 万历史离线会话 + 2 万匹配 READY `EXPLAIN (ANALYZE, BUFFERS)` 实测：写时推进 `0.072 ms`（38 页 buffer）、写时结算 `0.106 ms`（25 页 buffer）、`ClaimTask` 空拉 `0.061 ms`（3 页 buffer，1 RTT）、2 万 READY 命中 `0.241 ms`（192 页 buffer，零全量 Sort）、`ReclaimExpiredTasks` 0 超时 `0.177 ms`（313 页 buffer，1 RTT，零 `Seq Scan`）、批量 `WAITING` 探针 `0.043 ms`、批量 `RUNNING` 探针 `0.267 ms`（`worker_session_pkey` 点查）。独立只读审查（`c64d7db1-6e9d-413d-b874-3618b24bf5cf`）确认核心生产代码与锁序/MVCC 无缺陷，首轮检出 P1（旧库前向升级至 D029 缺在途工作流一次性幂等追平 SQL）、P2（`architecture.html` 图 1 维护循环边标签残留）及 P3（空/失败 `ResultTaskKey` 与锁定失效 `worker_session` 跳过测试）；按反馈全部补齐并重跑 `./workflow/scheduler/internal/store`（Docker PG17 + `-race -vet=all`）通过，二次复核结论为通过。

2026-12-07 修订：进一步将 `ReclaimExpiredTasks` 中的 `WAITING` 首报超时批量回收直接并入首条 `reclaimWaitingAndProbeRunningSQL`（按 `ORDER BY w.id FOR UPDATE OF w SKIP LOCKED` 锁去重工作流，以 `idx_task_execution` + `coalesce(t.lease_expires_at,'infinity'::timestamptz)<=clock_timestamp()` 点查批量回退 `READY` 并按工作流聚合扣减 `running_tasks`，`waiting_candidates < 100` 时同句探查剩余配额的失联 `RUNNING` 候选），同时将 `expireExecution` 收敛为 `expireRunningExecution`（保留 `RUNNING` 逐条主键锁事务复用 `execution.finish` 唯一规则 owner）。5 万活跃工作流 + 5 万离线会话 PG17 `EXPLAIN (ANALYZE, BUFFERS)` 实测：0 过期 `0.266 ms`（1 RTT，零 XID/零写），单句原子批量回收 100 条 `WAITING` + 100 条 `workflow` 仅 `3.557 ms`（1 RTT / 1 次提交），5 个失联 worker `RUNNING` 探针 `0.283 ms`；新增 `TestReclaimWaitingBatchMultiStepMixedQuotaAndRace`（同工作流多条 `WAITING` 精确扣减、30 `WAITING` + 80 `RUNNING` 混合配额及跨边界高并发 EPQ 竞态）与全仓 `make test` 均通过；独立只读复核（`d4503dac-693c-4bca-9145-5e5f6edb2ccd`）核对锁序、EPQ 并发安全、0 过期零写与文档一致性结论为通过，并已吸收其两项 P3 建议（补 `coalesce` 索引意图注释与跨 `+2ms` 边界叠加兄弟 `ClaimTask` 的 EPQ 竞态测试）后复跑 `./workflow/scheduler/internal/store` 通过。

2026-12-07 修订：[D030](#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却) 触发本决策重审条件 (2)，移除 `workflow.last_scheduled_at`、`idx_workflow_schedule` 与 `ClaimTask` 的 `pgx.QueryExecModeExec`，改为 `task` 单表 `idx_task_pull` 直拉（冗余不可变 `workflow_priority`）并恢复 Prepared Statement；保留写时推进与结算以及 `ReclaimExpiredTasks` 单句批量回收设计。

## D030 单表索引直拉 ClaimTask、单句成功结算与 Worker 按类型空拉冷却

**已采纳并实施，2026-12-07。** 针对 `make e2e-perf`（400 工作流 / 16 workers）`pg_stat_statements`（含 `track_planning=on`）与 `EXPLAIN (ANALYZE, BUFFERS)` 实测暴露的四项吞吐上限瓶颈：(1) `claimTaskSQL` 跨表驱动（先扫 `workflow` 再 `EXISTS(task)`）在某 `task_type` 空拉时扫遍全部活跃工作流，且新 schema 统计信息缺失时退化为 `Join Filter: (w.id = t.workflow_id)`，400 个工作流在 0.87s 内产生 576 万页逻辑读（占 PG 总耗时 ~85%）；(2) 为躲 Generic Plan 退化强制 `pgx.QueryExecModeExec` 导致 7 层 CTE 每次重规划消耗 0.27–0.29 ms，且 `workflow.last_scheduled_at` 位于 `idx_workflow_schedule` 索引键中导致每次领取破坏 HOT Update 并加剧索引页争用；(3) `FinishExecution` 走显式事务需 4 次 DB RTT（`BEGIN` → 读锁批 → 写批 → `COMMIT`）；(4) Worker SDK 跨 handler 严格轮转制造约 46% 无效空拉 RPC，且单 `r.probe` 令牌将热态 `PullTask` 串行化为每进程并发度 1。确立以下决策：

- **移除 `last_scheduled_at` 跨表轮转，改为 `task` 单表 `idx_task_pull` 直拉与 Prepared Statement**：删除 [schema.sql](schema.sql) 中 `workflow.last_scheduled_at` 列及 `idx_workflow_schedule` 索引（`workflow.running_tasks ± 1` 无索引列受影响，转为 PostgreSQL 堆内 HOT Update）；在 `task` 表新增创建后永不修改的 `workflow_priority int NOT NULL DEFAULT 0`（`CreateWorkflow` 写入 `w.Priority`，并补充 `task_workflow_priority_match` 存储不变量）；重构 `idx_task_pull` 为 `(task_type, task_version, workflow_priority DESC, created_at, priority DESC, id) WHERE status='READY' AND lease_expires_at IS NULL`。`claimTaskSQL` 直接从 `idx_task_pull` 驱动并与 `workflow` 主键点查连接（过滤 `RUNNING`、未过期、未满配额），仅对 `workflow` 加 `FOR UPDATE OF w SKIP LOCKED`，再在 `locked_task` 通过 `CROSS JOIN LATERAL` + `coalesce(t.lease_expires_at,'-infinity'::timestamptz)='-infinity'::timestamptz` 强制走 `task_pkey` 点查复核 `READY` 并 `FOR UPDATE OF t`（防止未 `ANALYZE` 新表退化为 `idx_task_pull` 全扫，严格保持 `workflow -> task` 锁序并省去二次索引扫描）；若极端并发下锁到 `w` 但目标 `task` 已被并发领走提交，返回 `retry=true` 且零写入释锁由 Go 原地重试（上限 8 次）避免假空拉；同时移除 `pgx.QueryExecModeExec` 恢复 Prepared Statement 缓存消除重规划开销。
- **收敛 `FinishExecution` 成功热路径为 1 RTT 管线隐式事务**：对 `req.Status == SUCCEEDED` 路径，在单次 `s.DB.SendBatch`（1 次 `Sync` 构成 PostgreSQL 扩展协议原子隐式事务，1 RTT，Prepared Statement）内依次排队 `worker_session FOR SHARE` → `workflow FOR UPDATE` → 单句成功结算 CTE（`finishSucceededAfterLockSQL`）。将锁语句与结算 CTE 分为同批独立语句，确保 PostgreSQL 在拿到 `workflow FOR UPDATE` 锁后为结算 CTE 获取新鲜的 Read Committed 快照，从而观测到等锁期间同工作流并发分支已提交的终态；在结算 CTE 同句快照内，依赖推进显式排除 `p.id <> u.task_id`，工作流收尾显式排除 `id <> u.task_id`，且当 `w.result_task_key = o.task_key` 时直接写入本次输出；非可结算态零写入返回当前行状态交由 Go 复用既有 `ErrLeaseLost` / 幂等 `nil` / `ErrResultConflict` 判定。低频 `FAILED` 异常路径保留 `pgx.BeginFunc` 清晰分支。
- **Worker SDK 按 handler 空拉冷却与热态并发拉取**：[worker.go](workflow/worker/worker.go) 用轻量锁维护每个 handler 的 `empty`、`probing` 与 `cooldownUntil` 状态替代单一 `r.probe` 令牌。某 handler 空拉后仅冷却自身 `emptyPollInterval (20ms)`，冷却期内跳过它转拉其他未冷却 handler（消除多阶段 DAG 交替空拉），冷却到期后仅允许 1 个槽位探活（保持空队列 O(handlers) 频控）；命中后立即切回热态，允许所有空闲槽位并发发起 `PullTask` 并唤醒休眠中的空闲槽位。
- **契约与替代范围**：部分替代 [D020](#d020-统一数据库时钟源修复领取依赖一致性与调度回调边界) 与 [D029](#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收)（触发其重审条件 (2)）中关于 `workflow.last_scheduled_at NULLS FIRST` 轮转公平、`idx_workflow_schedule`、`ClaimTask` 的 `pgx.QueryExecModeExec` 及 Worker 单探测令牌热态串行拉取的约定。调度顺序调整为：高 `workflow.priority` 优先，同 `workflow.priority` 下按 `task.created_at ASC, task.priority DESC, task.id`（老工作流 FIFO，同工作流内高步骤优先级优先）；对外 Go/HTTP/gRPC 协议、`worker_session -> workflow -> task` 锁序、依赖透传、20 秒回收与 `ALL_SUCCEEDED`/`ALL_SETTLED` 语义均保持不变。
- **替代方案与重审条件**：(1) 曾评估保留 `last_scheduled_at` 公平并采用“递归 Skip Scan ≤64 点查 + ≥65 回退 `idx_workflow_schedule`”的双分支方案或独立可调度投影表，前者仍保留跨表热点索引写放大与复杂双分支，后者引入第 5 张表及 6 个写路径的状态同步负担；经确认业务无需同优先级严格 `last_scheduled_at` 轮转后，单表直拉结构最简且性能最高。(2) 单表直拉的已知边界是“单个高优先级工作流配极低 `max_concurrency`（如 1）同时含上千条同类型 `READY` 根步骤”时扫描需跳过该满配额工作流的就绪步骤；若未来出现该负载形态或业务重新要求同优先级跨工作流轮转公平，再重审按工作流聚合的可调度投影表。存量库前向升级须按 [README.md](README.md#升级调度与汇聚索引) 补齐 `task.workflow_priority`、按 `workflow.id` 分批回填历史行并在线切换索引后再停写 `last_scheduled_at` 并删除旧索引/旧列；回退可通过版本控制恢复代码及索引。[领取与结算事务](workflow/scheduler/internal/store/pull.go) · [创建事务](workflow/scheduler/internal/store/postgres.go) · [Worker SDK](workflow/worker/worker.go) · [数据库结构](schema.sql)

先红后绿回归 `TestPullOrdersSamePriorityFIFOAndStepPriority`（改前因 `last_scheduled_at NULLS FIRST` 选中新工作流导致红灯，改后按同优先级 FIFO 与步骤优先级通过）与 `TestWorkerPerHandlerCooldownAndConcurrentHotPull`（改前空 handler 被交替轮询 19 次且热态 `PullTask` 串行超时，改后转绿）；补充 `task_workflow_priority_match` 存储不变量及 `TestClaimQuotaSkipConcurrentAndSingleStatementFinishSucceeded`（覆盖满配额跳过、并发争抢、20 轮并发钻石分支汇聚、`ResultTaskKey` 等于/不等于当前步/为空/指向失败步及 `QueryExecModeSimpleProtocol` 回退）。全仓 `gofmt`、`go vet ./...`、`git diff --check`、`make test`（Docker PG17 + `-race -vet=all` + `tests/contract_postgres` 含 `TestStatefulPBT` + `tests/e2e` + 0 `ERROR` 日志门禁）及 `make e2e-perf`（默认 80 wf / 4 workers 由 `1,456.9 tasks/s` / `220ms` 提升至 `2,761.5 tasks/s` / `116ms`，handoff `p50` 由 `664µs` 降至 `368µs`，Pull/Report RTT `p50` 由 `666µs / 751µs` 降至 `369µs / 382µs`；400 wf / 8 workers 达 `3,781.9 tasks/s`，1000 wf / 16 workers 达 `4,635.7 tasks/s` 且 400 wf 逻辑读由 576 万页降至 35.9 万页、-93.8%）全部通过；Docker PG17 5 万活跃工作流（未 `ANALYZE` + `plan_cache_mode=force_generic_plan`）`EXPLAIN (ANALYZE, BUFFERS)` 实测 `claimTaskSQL` 空拉 `0.010 ms`（3 页 buffer）、2 万 READY 命中 `0.218 ms`（53 页 buffer，零重规划/零全扫）；`architecture.html` 经本地静态服务与浏览器核验全部 5 张 SVG 与 4 处 D030 链接渲染无遮挡。独立只读复核（`02aeb748-31ea-4dbd-a205-f448ff78a046`）首轮检出 `README.md` 回填 SQL 无界锁序（P1）、`worker.go` `probing` 归属竞态（P1）、`SimpleProtocol` 回退（P2）及注释/测试细节（P3），全部修复并复跑受影响测试与 `make e2e-perf` 通过后，二次复核结论为通过。

## D031 确立调度服务独占数据库边界并以 POST /v1/workflows 替代 POST /v1/submit

**已采纳并实施，2026-12-07。** 原业务 HTTP 入口只提供基于服务端静态注册 `business/app.Builder` 的 `POST /v1/submit`，缺少通过网络提交动态 DAG 的能力，迫使 `examples/order/pipeline-demo` 及动态编排调用方直接持有 `DATABASE_URL`、自建 `pgxpool`（漏掉 [D028](#d028-加固数据库连接池与启动探活收紧开放任务索引并按完成时间清理终态工作流) 连接池超时加固）并在客户端进程内实例化 `scheduler.NewPostgres`。这使数据库凭据、连接池预算与 [D029](#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收)/[D030](#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却) 的表结构滚动升级锁步扩散到业务调用方进程。确立以下决策：

- **进程级 DB 独占边界**：PostgreSQL 仅由调度服务进程直接访问；所有业务调用方与 Worker 进程均通过调度服务网络接口通信。进程内 `workflow.NewService(scheduler.NewPostgres(pool))` 明确收敛为定制调度服务端进程（与 `cmd/app` 同级）的组装 API 及集成测试夹具，不再作为外部客户端直连 DB 的接入模式。
- **以 `POST /v1/workflows` 替代 `POST /v1/submit` 并移除 `Builder` 注册层**：删除 `POST /v1/submit`、`business/app/service.go`（`Service`/`Builder`/`Request`/`Accepted`/`ErrInvalidRequest`）与 `examples/order/builder.go`；`business/app.HTTPServer` 直接持有 `workflow.Service`，新增 `POST /v1/workflows`（4 MiB 上限、单 JSON 校验、`snake_case` 字段、毫秒整数 `timeout_ms`，成功返回 `202` + `Cache-Control: no-store` + `{"workflow_id","status":"RUNNING"}`），与既有 `GET /v1/workflows/{id}`、`/detail`、`POST /v1/workflows/{id}/cancel`、`GET /v1/workers/{instance_id}` 构成统一无业务耦合的 REST 契约。`examples/order/pipeline-demo` 改为纯 HTTP 客户端（`-server` 默认 `WORKFLOW_SERVER_URL` / `http://127.0.0.1:8080`），移除 `DATABASE_URL` 依赖。
- **统一输入校验错误契约 `ErrInvalidWorkflow`**：在 `store`/`scheduler`/`workflow` 导出同一 `ErrInvalidWorkflow` sentinel，包装全部创建参数、字段长度（对齐 `schema.sql` `varchar(64)`/`varchar(128)`）与 DAG 拓扑校验错误（保持 [D017](#d017-创建事务中按提交图校验依赖环) 错误顺序），供 `POST /v1/workflows` 严格以 `errors.Is` 映射为 HTTP `400`，其余数据库故障统一记日志并返回脱敏 `500`。
- **契约与替代范围**：深化 [D001](#d001-调度状态由-scheduler-持有) 为进程级独占边界；替换 [D009](#d009-业务方按工作流-id-查询状态和结果) 与 [D024](#d024-移除业务层进程内主动回调通知并统一按工作流-id-查询结果) 中原 `POST /v1/submit` 提交入口；不改变 Worker gRPC 协议、PostgreSQL 表结构及既有查询/取消/观测 HTTP 路由。
- **替代方案、回退与重审条件**：曾评估 (1) 同时保留 `POST /v1/submit` 与 `POST /v1/workflows`，但会并存两套提交入口与 PascalCase/snake_case 响应风格，系统尚未上线直接收敛最简；(2) 仅沿用 `Builder` + `POST /v1/submit`，会迫使动态 DAG 业务把代码编译进调度服务二进制或继续直连 DB；(3) 恢复 [D014](#d014-退役未接线的-workflowapi-协议与-reporter-配置) 退役的业务控制面 gRPC，会引入双套远程协议且与 Worker 专用 CA（[D007](#d007-worker-grpc-跨主机连接使用双向-tls)）信任边界冲突。回退可通过版本控制恢复，无数据迁移成本；若未来存在高频大载荷 Protobuf 提交对 Base64 体积或强类型 RPC 有实测诉求，或需要在调度入口对动态 DAG 步数/边数增加独立配额限制，再重新评估控制面 gRPC 或入口配额策略。[HTTP 路由](business/app/http.go) · [创建校验](workflow/scheduler/scheduler.go) · [示例客户端](examples/order/pipeline-demo/main.go)

先红后绿回归 `TestCreateRejectsInvalidCommandsBeforeStore`（覆盖超长字段与 `ErrInvalidWorkflow`）、`TestHTTPWorkflowCreateValidationAndErrorMapping`（覆盖 `/v1/submit` 404、`POST /v1/workflows` 字段透传、202 + `no-store`、400/405/413/脱敏 500）与 `TestCreateWorkflowRejectsInvalidGraphsAndRollsBack`（覆盖环/未知/空键/重键/自依赖/重复依赖均返回 `ErrInvalidWorkflow` 且不落库）；更新黑盒 E2E `TestE2EBusinessHTTPCreateAndQuery`（双活后端 + 独立 Worker，覆盖 `POST /v1/workflows` 动态 3 步 `ALL_SETTLED` DAG、跨实例查询/详情/取消、非法成环 400 及 `/v1/submit` 404）。全仓 `gofmt`、`go vet ./...`、`go build ./...`、`git diff --check` 与 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres` 含 `TestStatefulPBT`、`tests/e2e` 与 0 `ERROR` 日志门禁）全部通过；`architecture.html` 经本地静态服务与浏览器核验全部 5 项视图与导航锚点无遮挡（首轮检出图 1 `cmd/app 进程` 标签与 Worker 蓝线重叠，拆分至底边后复验通过）。独立只读复核（`e42b286b-1f4f-4f30-a498-034a8bb6de12`）核对生产代码、导入边界、D017 错误顺序、测试与文档，结论为通过（无 P0/P1 缺陷），并已修复其指出的 `README.md` `curl` 示例载荷/步骤对齐（P2）及 3 处 P3 文档/注释细节。[HTTP 路由](business/app/http.go) · [HTTP 单测](business/app/http_test.go) · [跨实例 E2E](tests/e2e/generality_test.go)

## D032 详情接口收敛为本地微秒 RFC3339 时间戳并暴露步骤持久化输出

**已采纳并实施，2026-12-07。** `GET /v1/workflows/{id}/detail` 原先将 `task.state_changed_at_us` 直接暴露为原始整数 `state_changed_at_unix_micro`，与同响应的 `deadline_at`（RFC3339）不一致且不利于排障直读微秒级执行先后；同时各步骤成功输出（`task.result_type_url`、`task.result_data`）虽已落库但未在 `Detail` 查询返回，排障分析各步成功/失败需直查数据库。确立以下决策：

- **HTTP 详情时间收敛为等宽微秒本地 RFC3339（`state_changed_at`）**：PostgreSQL `task.state_changed_at_us`（`bigint`）与 Go `workflow.Step.StateChangedAtUnixMicro`（`int64`）保持不变（零数据库迁移、零写路径改动、无跨时区绝对时刻歧义）；HTTP 表现层（[business/app/http.go](business/app/http.go)）以 `"state_changed_at"`（格式 `2006-01-02T15:04:05.000000Z07:00`，固定 6 位小数微秒 + 服务端本地时区偏移）替换 `"state_changed_at_unix_micro"`，既与 `deadline_at` 风格一致，又消除 `RFC3339Nano` 裁零造成的列宽不齐。
- **在 `Detail` 单快照查询中暴露步骤输出，通用引擎不打业务载荷日志**：在 `model.Step` 新增 `Output ProtoEnvelope`（通过 `workflow.Step`/`scheduler.Step` type alias 透出），`store.Postgres.WorkflowDetail` 同步读取 `t.result_type_url, t.result_data`；HTTP `steps[]` 复用既有 `httpResult`（`{"type_url","payload":"<base64>"}`、`omitempty`），仅在步骤有输出时返回，不解码业务 Protobuf 载荷，失败/取消步骤继续通过 `message` 返回原因。每步执行摘要日志归属业务 Worker 侧（在 [examples/order/worker/main.go](examples/order/worker/main.go) 以 handler 装饰器输出带 `[STEP_SUMMARY]` 公共前缀、本地微秒时钟、耗时与安全截断载荷/原因的摘要行，便于按前缀或 `workflow=<id>` 检索），不污染通用调度器与 Worker SDK 热路径及 0-`ERROR` 测试门禁。
- **契约与替代方案、回退与重审条件**：调整 `GET /v1/workflows/{id}/detail` 的 HTTP JSON 字段（移除 `state_changed_at_unix_micro`，新增 `state_changed_at` 与 `result`），不影响 `POST /v1/workflows`、`GET /v1/workflows/{id}`、Worker gRPC 协议及 DB 表结构；回退仅需还原对应代码，无数据迁移成本。曾评估：(1) HTTP 同时保留 `state_changed_at` 与 `state_changed_at_unix_micro`——系统尚未上线直接收敛单字段最简（沿用 [D031](#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit) 原则）；(2) 默认不返回步骤 `result` 而要求 `?include_results=true`——因 `detail` 已明确定位为非高频排障读入口（高频轮询走 `GET /v1/workflows/{id}`），当前暂不预建查询参数开关，若未来出现单工作流大步数×大载荷导致 `detail` 响应体或内存成为实测瓶颈，再引入 `?include_results=false` 或单步结果查询端点。[HTTP 路由](business/app/http.go) · [存储详情查询](workflow/scheduler/internal/store/postgres.go) · [示例 Worker](examples/order/worker/main.go)

## D033 收口 workflow 契约分层、统一 Heartbeat 事务并精简 Worker 与 HTTP 样板

**已采纳并实施，2026-12-09。** 针对生产代码复杂度与过度设计审查发现的六类结构冗余：(1) `workflow/internal/model`、`workflow/{types,service}.go`、`scheduler.API` 与 `scheduler.CreateCommand`/`Detail` 构成四层薄转发与镜像类型，且 [D022](#d022-收敛测试体系移除内存假实现镜像与-gobra-形式化验证) 移除内存假实现后 `scheduler.API` 仅余单一实现（触发 [D019](#d019-收敛历史残留包死字段与跨层重复类型) 重审条件 3）；(2) 低频 1 Hz 的 `store.Postgres.Heartbeat` 维护三套并行 SQL 路径并重复 3 遍加锁/确认语句；(3) Worker SDK 持有可推导状态 `handlerState.empty`、存在 `time.After` 泄漏的重复休眠函数、对不可达 `crypto/rand.Read` 错误产生 5 处重复分支，并在 1s 巡检外叠加次级 `leaseTimer` 状态机；(4) `business/app/http.go` 重复定义 `httpEnvelope`/`httpResult` 与 `httpCreateTask` 拷贝循环，各 handler 重复 `no-store`/错误日志/404/500 样板（且 `getWorkflow` 遗漏 500 日志）；(5) `cmd/internal/workertls` 仅剩 `cmd/app` 单一调用方；(6) `examples/order` 保留 D031 后已零调用的 `SubmitDynamicOrderDAG`/`InspectAndCancelIfNeeded` 与 4 份重复 HTTP 客户端样板。确立以下决策：

- **零内部依赖的 `workflow` 契约包与直接实现**：删除 `workflow/internal/model`（含废弃 `// +gobra` 标签）、`workflow.NewService`、`scheduler.API`、`scheduler.CreateCommand`、`scheduler.Detail` 及三层错误重导出；合并 `workflow/types.go` 与 `workflow/service.go` 为单一 [workflow/workflow.go](workflow/workflow.go)（`TaskDefinition` 附带兼容 `json` tag），由 `*scheduler.Scheduler` 直接实现 `workflow.Service`（编译期断言保底），`store` 直接使用 `workflow` 类型并移除 `WorkflowDetail` 未被消费的 `w.result_data` 窗口查询。删除仅单调用方的 `cmd/internal/workertls` 并内联至 [cmd/app/main.go](cmd/app/main.go)。
- **收敛 `Heartbeat` 为单一 `pgx.BeginFunc` 事务**：删除 `heartbeatActiveFastPath`、`heartbeatReturning`、`observeWorker` 与 `renewWorkerSessionSQL` 重复分支，统一在单事务内按 `worker_session -> workflow(ID 升序) -> task` 锁序完成 upsert-lock、回归失联 `RUNNING` 回收与 `WAITING -> RUNNING` 确认（持锁后以新鲜 Read Committed 快照执行确认查询）；完整保留 [D029](#d029-写时推进依赖与结算工作流收敛-claimtask-单句-cte-及无锁探针批量回收)/[D030](#d030-单表索引直拉-claimtask单句成功结算与-worker-按类型空拉冷却) 的 `PullTaskImpl`、`FinishExecution(SUCCEEDED)` 与 `ReclaimExpiredTasks` 热路径 SQL。
- **精简 Worker SDK 与 HTTP/示例样板**：移除 `handlerState.empty`、合并 `waitOrWake`/`pause` 为 `waitCtx`（消除 `time.After` 泄漏）、取消 `newInstanceID` 不可达错误返回；移除次级 `leaseTimer` + `earliestLeaseLocked`，将 `localLossTimeout` 收敛为 `lossTimeout - 2*heartbeatInterval`（`18s`），确保 1s 心跳巡检在 `18s–19s` 内先于服务端 20s 门槛完成本地取消与 `instance_id` 轮换。`business/app/http.go` 统一 `httpEnvelope`、`writeJSON`/`writeServiceError` 与 `no-store` 包装（补齐 `getWorkflow` 500 日志）；`examples/order` 删除零调用的 `SubmitDynamicOrderDAG`/`InspectAndCancelIfNeeded` 并抽取 `doJSON`。
- **契约、替代范围与回退**：关闭并替代 [D019](#d019-收敛历史残留包死字段与跨层重复类型) 中暂留 `scheduler.API` 与 `workflow/internal/model` 的过渡约定，微调 [D025](#d025-收口-worker_session-为-heartbeat-唯一写入口并简化-worker-sdk-为单层取消) 本地失联阈值由 `19s` 变为 `18s`（1s 巡检于 `18s–19s` 触发）；所有外部 HTTP / gRPC / PostgreSQL 线契约与存储结构 100% 保持不变。无数据迁移成本，回退仅需版本控制还原源码。[公共契约](workflow/workflow.go) · [调度器](workflow/scheduler/scheduler.go) · [存储事务](workflow/scheduler/internal/store/pull.go) · [Worker SDK](workflow/worker/worker.go) · [HTTP 入口](business/app/http.go)

本次精简将核心生产 Go 代码由 2,788 行降至 2,270 行（净减 518 行，-18.6%），手写 `examples/order` 由 844 行降至 604 行（净减 240 行，-28.4%），合计减少 758 行；`gofmt -l .`、`go vet ./...`、`go build ./...`、`git diff --check`、全量 `make test`（Docker PostgreSQL 17、`-race`、`-vet=all`、`tests/contract_postgres` 含 `TestStatefulPBT` 与 `TestWorkerHeartbeatOutageCancelsAndRecovers`、`tests/e2e` 与 0-`ERROR` 日志门禁）及 `make e2e-perf`（80 wf / 4 workers 吞吐 `4,344.9 tasks/s`，handoff `p50=265µs / p95=582µs`，Pull/Report RTT `p50=265µs / 277µs`）均全部通过；独立只读审查（`4f8c0bc9-74c6-46b9-8a70-1c281cf31146`）核对契约、锁序/MVCC、Worker SDK 并发安全与文档链接，结论为通过（无 P0–P2 缺陷），并已吸收其 P3 建议在 `business/app/http_test.go` 补充 `nil` 载荷序列化 `""` 回归断言后复跑 `./business/app` 通过。

## D034 增加零构建内嵌 Web 控制台、工作流列表分页与失败节点原地重试

**已采纳，2026-12-16。** 为支持在浏览器中直接访问 `workflow-server` 创建工作流、查看实时执行 DAG 图、主动取消以及对失败节点发起原地重试，在保持 [D001](#d001-调度状态由-scheduler-持有) 与 [D031](#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit) 数据库独占边界的前提下，确立以下决策：

- **零构建内嵌静态 Web 控制台（`web/`）**：采用原生 HTML5/CSS3/ES Modules + 自研分层 SVG DAG 渲染器，通过 `//go:embed` 打包进 `web.Handler()` 并由 `cmd/app` 同源挂载在 `GET /` 与 `GET /assets/*`（不劫持未知 `/v1/*` 的 404 语义）。单二进制启动即可访问，零 Node/npm 构建依赖、零外网 CDN 依赖、零跨域配置。
- **工作流列表游标分页（`GET /v1/workflows`）**：新增 `workflow.Service.List` 与 `idx_workflow_created ON workflow(created_at DESC, id DESC)` 索引，支持按 `status`/`type` 筛选与 `(created_at_us, id)` base64url 游标分页；同时在 `Detail` 单快照查询中补充返回 `type`/`version`/`attempt`/`max_attempts`，供 DAG 节点卡片与详情抽屉直接展示。
- **失败节点原地重试（`POST /v1/workflows/{id}/steps/{step_key}/retry`）**：调整 `ARCHITECTURE.md` 规则 1，在继续禁止直接 `CreateTask`/`RunTask` 的前提下，允许对 `FAILED` 工作流中的 `FAILED` 步骤发起工作流作用域内的原地重试。事务严格遵循 `workflow (FOR UPDATE) -> task (FOR UPDATE)` 锁序：校验不存在其他违反 [D018](#d018-调度器透传原始依赖结果并用单开关-joinpolicy-管理汇聚) 的致命失败步骤后，将工作流恢复为 `RUNNING`（清空旧 `completed_at`/`error_message`/`result`，按可选 `timeout_ms` 或原时长顺延已过期 `deadline_at`），将目标失败步骤重置为 `READY` 并递增 `max_attempts = GREATEST(max_attempts, attempt) + 1`，将被级联 `CANCELLED` 的未完成步骤恢复为 `BLOCKED`/`READY`（并保证 `max_attempts = GREATEST(max_attempts, attempt + 1)` 满足 `ready_attempt_bounds` 不变量，防止并行取消任务卡死），已 `SUCCEEDED` 步骤保留持久化输出不重跑。清空被重置步骤的 `execution_id`/`lease_owner`，确保旧 Worker 迟到上报被安全拒绝。
- **延期决策（暂停与恢复 `PAUSED`）**：用户确认本期暂不支持暂停/恢复功能，避免提前引入 `PAUSED` 状态与超时冻结复杂度；若后续出现长耗时人工审批或流量挂起需求，再单独定义软/硬暂停与 `deadline_at` 冻结契约。
- **替代方案、回退与重审条件**：曾评估 (1) 引入 React + Vite + React Flow 独立前端工程，但会为纯 Go 仓库增加 Node 构建链与双服务部署复杂度；(2) 前端克隆原 DAG 重新提交而非原地重试，但会重复执行已成功的昂贵上游步骤。若后续 Web 控制台演进为复杂多租户编排器或需要可视化拖拽连线编辑器，可随时将 `web/` 替换为独立前端构建产物并复用同一组 `/v1/workflows*` REST 契约。[公开契约](workflow/workflow.go) · [存储事务](workflow/scheduler/internal/store/postgres.go) · [HTTP 入口](business/app/http.go) · [内嵌 Web 控制台](web/embed.go)
