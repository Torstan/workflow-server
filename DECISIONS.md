# 架构决策

以下记录追溯已采纳的决策。当前运行路径和限制见[架构图](architecture.html)，接口归属及测试约束见[架构约束](ARCHITECTURE.md)。

## D001 调度状态由 Scheduler 持有

2026-12-02 修订。状态与事务的归属继续适用。下文描述的派发、步骤回调和租约恢复在 [D005](#d005-分两步替换步骤执行机制) 第一步移除。

**状态归属已采纳。** 业务层提交 Workflow，公开 Go API 提供 Workflow／Step 语义。只有 Scheduler 所属代码读写 PostgreSQL 的工作流、步骤和依赖表。原实现中，步骤回调适配器校验消息形状后调用 Scheduler，由后者按 workflow → task 的顺序加锁，验证工作流状态、步骤状态、执行 ID 和期限。回调提交当前步骤，后续调度轮询推进下游。

创建、领取、回调、取消和超时共用状态转换规则，可在事务中处理并发写入。若允许业务入口或 callback handler 持有表和写入规则，多处实现都需维护同一锁顺序。现有边界见初版 `86418b6`、异步锁与期限修正 `50097af` 和包边界调整 `ce4fa61`。[Scheduler](workflow/scheduler/scheduler.go) · [Postgres Store](workflow/scheduler/internal/store/postgres.go) · [独立契约](tests/contract/workflow_contract_test.go)

拆分或转移状态所有权会同时影响公开接口、存量状态、事务和契约测试。新增写入方或更换持久化实现时，需重新验证取消、租约恢复和迟到回调的并发结果。[PostgreSQL 契约验证](README.md#真实-postgresql-调度器测试)

## D002 Worker 派发与步骤回调用统一的 protobuf 契约

2026-12-02 修订。[D005](#d005-分两步替换步骤执行机制) 第一步取代本决策的主动派发、接受和完成回调契约。以下是当时选择两阶段协议的依据。

**旧执行协议已被 D005 取代。** `de87ec6` 用 `ExecuteRequest`、`ExecuteResponse` 和 `CompleteRequest` 统一 HTTP 与 gRPC。异步接受通过 `Accepted` 表达，身份和回调地址由消息携带，完成时回传同一组标识。HTTP 使用二进制 protobuf，gRPC 使用生成的服务。后来 [D003](#d003-protobuf-使用无版本后缀的命名空间) 替换了原决策中的 `v1` 命名空间。[现存的通知与结果消息](proto/workflow/worker/worker.proto)

显式消息可以共用字段校验，接受响应也有独立类型。此前依赖 transport metadata、特殊 `Any.TypeUrl` 和 JSON 步骤回调，继续兼容这些格式会保留两套身份与接受语义。后端和 worker 需同步升级。当时的网络接线及失败场景由 worker 和 callback 契约覆盖，旧用例可在版本 `9efe842` 中查阅。

恢复旧协议或支持混合部署会涉及两端适配、旧执行标识识别和交叉版本验证。需要独立升级后端与 worker 时，应重新决定兼容窗口。[替换范围](#d005-分两步替换步骤执行机制)

## D003 Protobuf 使用无版本后缀的命名空间

2026-12-02 修订。命名空间继续适用。旧步骤方法和执行器配置的生命周期见 [D005](#d005-分两步替换步骤执行机制)。

**已采纳，当前生成代码及调用方已使用新命名。** `d5b29e6` 移除 proto 包、Go 生成目录和 RPC 方法路径中的 `v1`，采用 `demo`、`workflow.worker` 等包名。这样 proto 声明、Go 导入、完整 RPC 方法和业务消息名沿用同一套命名。这一选择替换 [D002](#d002-worker-派发与步骤回调用统一的-protobuf-契约) 中的原命名。保留旧命名可兼容既有类型 URL 和 RPC 路径。[Worker 协议](proto/workflow/worker/worker.proto) · [示例消息](proto/demo/demo.proto)

后端、worker 与客户端需一起升级。存量 `Any.type_url` 和步骤执行器配置中的旧 RPC 方法名不会自动迁移。若需继续执行或解析旧工作流，须处理存量值。需要跨版本互操作或恢复旧数据时，重新核对命名兼容和迁移方案。[代码生成与升级约束](README.md#protobuf-代码生成)

## D004 业务层按终态投递最终结果

**已采纳，当前 HTTP 提交与结果通知已接线。** 工作流终态由 Scheduler 持久化。业务层保存提交方的 `callback_url` 和待处理工作流 ID，`CompletionWatcher` 经公开 Go API 读取终态及结果后调用 `Notifier`。这让业务接收器的失败只影响通知。runtime 的可选 `Reporter` 在 `cmd/app` 中未接线，调度器可以自行结束 `REPORTING`。[后端组装](cmd/app/main.go) · [CompletionWatcher](business/app/completion.go) · [Notifier](business/app/notifier.go)

另一条已有路径是配置 runtime `Reporter`，由调度器在汇报成功后标记 `SUCCEEDED`。当前示例将最终结果投递作为独立的业务流程，在 2xx 后清理内存记录，失败在后续扫描重试。后端重启会丢失这些记录。若要求跨重启或跨实例恢复投递，需决定投递状态的持久化归属、与终态提交的关系，以及重复通知的确认方式。[调度运行时](workflow/scheduler/runtime/engine.go) · [当前实现边界](README.md#当前实现边界)

## D005 分两步替换步骤执行机制

**已采纳，2026-12-02。第一步已实施。** 系统尚未上线。第一步删除 LOCAL 插件、SYNC／ASYNC 选择、按地址主动派发、步骤完成回调及其重试和步骤超时。步骤定义只描述业务工作和 DAG。旧执行机制横跨定义、运行时、网络协议和表结构。拆成两个可验证的改动，能先证明 Scheduler 停止执行，再单独验证 worker 接手与故障恢复。首次建库直接使用本阶段的 schema。

第一步的运行边界是工作流可提交、查询、取消。Scheduler 继续检查依赖、条件、输入，处理工作流总期限、fallback 及结果汇总。已准备好的业务步骤保持 READY，依赖它的步骤保持 BLOCKED。业务层的提交类型、最终结果通知及其重试独立于步骤执行，沿用 [D004](#d004-业务层按终态投递最终结果)。包括名为 `demo.async` 的业务提交类型，其名称用于选择输入消息和 DAG。步骤执行标识、尝试上限、工作流并发等共用数据与最终业务通知协议保留。

第二步单独实施 worker 领取、任务心跳、结果上报及失联接管。届时以真实 worker、两个 Scheduler 和 PostgreSQL 验证并发、重试和租约。第一步期间需要运行业务 handler 的部署须等第二步完成。恢复旧方式需要同时恢复原协议、运行时、表字段及 worker，旧实现可在本决策前的仓库版本查到。[D001](#d001-调度状态由-scheduler-持有) · [D002](#d002-worker-派发与步骤回调用统一的-protobuf-契约)

第一步的同一组断言已在内存和 PostgreSQL 17 双 Scheduler 上验证就绪等待、取消、总期限 fallback 和整条 DAG 条件跳过。实际后端也验证了两个示例返回 202，随后向业务接收器投递各自的期限失败结果。[工作流契约](tests/contract/workflow_contract_test.go) · [公开协议契约](tests/worker/surface_test.go)
