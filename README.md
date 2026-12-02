# Go Workflow V12

这是一个 Go 和 PostgreSQL 工作流引擎。业务方提交 DAG 后取得工作流 ID，随后可以查询状态、取消工作流，并接收最终结果通知。当前是替换步骤执行机制的第一步。Scheduler 准备好业务步骤后将它留在 `READY`，worker 领取在第二步实现。[架构图](architecture.html) · [分步决策](DECISIONS.md#d005-分两步替换步骤执行机制)

## 运行后端

将 `DATABASE_URL` 指向空 PostgreSQL 数据库。在仓库根目录建表并启动后端。

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema.sql
go run ./cmd/app
```

后端使用必填的 `DATABASE_URL` 和可选的 `HTTP_ADDR`（默认 `:8080`）。它在同一进程运行 HTTP 业务提交、Scheduler 维护与最终通知。建表文件用于首次部署。

## 业务提交与结果

| `POST /v1/submit` 的 `type` | 输入消息 | 步骤名与依赖 | 工作流到期返回的消息 |
| --- | --- | --- | --- |
| `demo.process` | `google.protobuf.StringValue` | `http → grpc` | `google.protobuf.StringValue`，值为 `fallback` |
| `demo.async` | `demo.EnrichInput` | `enrich → format` | `demo.WorkflowFallback` |

表中的业务类型和步骤名沿用提交及查询契约。每个 DAG 的总期限均为一分钟。首步完成准备后保持就绪，下游继续等待依赖。[业务定义](business/demo)

先启动提交方的 HTTP 结果接收器，再提交请求。下例的 `payload` 是 `StringValue("hello")` 的二进制 protobuf 经 Base64 编码的结果。

```bash
curl -i http://127.0.0.1:8080/v1/submit \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"example-1","type":"demo.process","type_url":"type.googleapis.com/google.protobuf.StringValue","payload":"CgVoZWxsbw==","callback_url":"http://127.0.0.1:8085/result"}'
```

后端完成建图事务并登记待通知 ID 后返回 HTTP 202，正文形如 `{"WorkflowID":"…","Status":"SUBMITTED"}`。`request_id` 当前仅作业务标识。工作流详情、结果和取消通过进程内 Go API 访问。[workflow.Service](workflow/service.go)

业务接收器收到 `POST callback_url`。请求头包含 `X-Workflow-ID`、`X-Workflow-Status` 和 `Content-Type: application/x-protobuf`，正文是二进制 `google.protobuf.Any`。HTTP 2xx 表示接收成功。投递失败时业务层保留记录，在后续扫描重试。进程内配置也支持向外部 gRPC 接收器调用 `/workflow.worker.Callback/Report`。[通知实现](business/app/notifier.go)

自带客户端可以用一次调用提交 `demo.async` 并监听最终通知。提交和等待结果共用 75 秒的默认期限，可通过 `-timeout` 调整。

```bash
go run ./cmd/demo/async-client
```

在当前阶段，该命令先打印 `SUBMITTED`，约一分钟后收到 `FAILED` 和 fallback 类型，按客户端约定以非零状态退出。部署在不同主机时，使用 `-listen` 和 `-callback-url` 指定后端可达的接收地址。[客户端参数与结果处理](cmd/demo/async-client/main.go)

## Scheduler 当前负责的状态

- 新步骤以 `BLOCKED` 入库。Scheduler 检查依赖、求值条件并绑定 protobuf 输入。条件为真且绑定成功则进入 `READY`，条件为假则进入 `SKIPPED`。跳过的步骤可以满足下游依赖。条件或字段绑定出错可使步骤进入 `FAILED`。
- 主动取消会将工作流及未完成步骤设为 `CANCELLED`。工作流到达总期限时，未完成步骤也会取消，工作流进入 `FAILED` 并返回创建时配置的 fallback。
- 当所有步骤均已跳过时，工作流也能经 `REPORTING` 汇总成功。当前后端由业务层通知提交方，调度器的可选工作流 Reporter 未接线。[调度维护](workflow/scheduler/runtime/engine.go) · [事务和汇总](workflow/scheduler/internal/store/postgres.go)

## 验证

```bash
go test -race -count=1 ./...
go vet ./...
```

### 真实 PostgreSQL 调度器测试

`tests/contract` 和 `tests/contract_postgres` 运行相同的公开行为断言。前者使用内存参考实现，后者运行两个真实 Scheduler，对每个测试创建独立 schema。测试账号需要在指定测试库内创建和删除 schema 的权限。

```bash
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:54329/workflow_test?sslmode=disable' \
  go test -race -count=1 ./tests/contract_postgres
```

未设置 `TEST_DATABASE_URL` 时，Go 会跳过 PostgreSQL 用例。也可运行 `bash tests/scripts/test-postgres-contract.sh`，由脚本以 Docker Compose 在本机端口 54329 启动 PostgreSQL 17、加载表结构并清理测试环境。[共享断言](tests/contract/workflow_contract_test.go) · [公开协议断言](tests/worker/surface_test.go)

## Protobuf 代码生成

修改 `.proto` 后运行 `make proto`。仓库使用 `protoc-gen-go v1.36.11` 和 `protoc-gen-go-grpc v1.6.2` 生成 `gen/` 下的代码。步骤定义已保留删除字段的编号和名称。新字段使用新编号。

[Workflow 协议](proto/workflow/api/workflow.proto) 和[业务协议](proto/business/api/backend.proto) 同时包含声明与消息。当前后端的网络入口是业务 HTTP 提交。字段绑定使用已注册的业务消息类型。`workflow.worker` 中保留最终通知 RPC 和步骤结果载荷的字段定义。[通知与结果消息](proto/workflow/worker/worker.proto)

## 当前实现边界

工作流、步骤和依赖持久化在 PostgreSQL。业务回调地址和待通知记录在进程内存中，后端重启会丢失待投递通知。终态工作流的自动清理尚未接线。步骤领取、心跳和结果上报属于第二步。[状态归属与通知决策](DECISIONS.md)
