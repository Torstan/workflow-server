# 业务接入指南

本指南面向接入 **Workflow Server** 调度服务的业务研发与运维同学，完整说明如何定义并提交工作流、查询执行进展与终态结果、开发与部署 Worker 服务，以及如何利用调度器的 DAG 编排、容错汇聚、多版本路由和并发控制等能力。

> 架构硬约束见 [ARCHITECTURE.md](ARCHITECTURE.md)，底层实现与运维升级细节见 [README.md](README.md)，设计决策见 [DECISIONS.md](DECISIONS.md)，交互式架构图见 [architecture.html](architecture.html)。

---

## 1. 接入全景与核心优势

业务接入只需要关注三个角色：**提交/查询方**、**调度后端（Scheduler + PostgreSQL）** 和 **业务 Worker 进程**。

```mermaid
flowchart LR
  Caller["业务调用方\nHTTP 客户端 / Go 服务"] -- "1. 提交工作流，拿到 WorkflowID\n2. 按 WorkflowID 查询进展/结果" --> Backend["调度后端\ncmd/app 或嵌入服务"]
  Backend -- "事务持久化 DAG / 步骤状态 / 终态结果" --> PG[("PostgreSQL")]
  Worker["业务 Worker 集群\nworkflow/worker SDK 或原生 gRPC"] -- "gRPC (跨主机强制 mTLS)\nPullTask / Heartbeat / ReportResult" --> Backend
```

### 为什么好用且灵活？

- **载荷无关，业务完全解耦**：Scheduler 以 `ProtoEnvelope` / `google.protobuf.Any` 透传工作流输入和上游步骤输出，**不需要**在调度器中注册业务 Protobuf 类型；业务甚至可以用自定义 `TypeURL` 封装 JSON 等任意二进制字节。
- **一次提交，灵活编排 DAG**：单次创建即可声明串行、扇出并行、菱形汇聚拓扑，原生支持：
  - 工作流级并发上限（`MaxConcurrency`）与总超时兜底（`Timeout` + `Fallback`）
  - 工作流/步骤双层调度优先级（`Priority`，值越大越优先，同优先级按公平轮转调度）
  - 步骤级重试（`MaxAttempts`）与多版本路由灰度（`TaskType` + `Version`）
  - 单开关汇聚策略（`ALL_SUCCEEDED` 严格成功 vs `ALL_SETTLED` 容错降级）
- **极简 Worker SDK，托管全部分布式脏活**：业务只需编写一个 `func(ctx, *AssignedTask) (*anypb.Any, error)` 交给 `worker.Run`，SDK 自动负责多槽位并发拉取、每秒心跳续约、失联防脑裂（本地 18 秒自熔断并轮换 `instance_id`、服务端 20 秒回收）、同工作流兄弟任务实时取消以及结果幂等重报。
- **无状态水平扩展**：全部状态持久化在 PostgreSQL，无进程内易失回调队列；业务方保存 `WorkflowID` 后可向连接同一数据库的**任意后端实例**查询结果，Scheduler 与 Worker 均可独立扩缩容。

---

## 2. 5 分钟本地快速跑通

用仓库自带的 [examples/order](examples/order) 运行 6 步订单流水线。以下命令均在仓库根目录执行，假设 PostgreSQL 已在 `127.0.0.1:5432` 启动。

**终端 A · 初始化数据库并启动后端**

示例默认用当前系统用户名登录 PostgreSQL。如果遇到 `role "postgres" does not exist`，请使用实例已有的登录角色。若角色名与系统用户名不同，在终端 A 中执行 `export PGUSER='实际角色名'`。如果实例要求密码，请为该角色配置 PostgreSQL 密码文件。

先确认登录角色。若提示 `database "workflow" does not exist`，用有建库权限的角色执行下面的 `createdb`。已有 `workflow` 专用空库可跳过这一步。

```bash
psql -h 127.0.0.1 -p 5432 -d postgres -c 'SELECT current_user'
createdb -h 127.0.0.1 -p 5432 workflow
```

在空库中执行一次 `schema.sql`，成功后启动后端（默认 HTTP `:8080`，Worker gRPC `127.0.0.1:9090`）。

```bash
export DATABASE_URL='postgres://127.0.0.1:5432/workflow?sslmode=disable'
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 --single-transaction -f schema.sql && \
go run ./cmd/app
```

**终端 B · 启动订单 Worker**。`-fail-coupon` 让优惠券步骤失败，以演示下游的 `ALL_SETTLED` 降级。

```bash
go run ./examples/order/worker -scheduler 127.0.0.1:9090 -slots 8 -fail-coupon
```

**终端 C · 提交订单并查看结果**。示例程序通过 HTTP 连接调度后端（默认 `http://127.0.0.1:8080`，可用 `-server` 或 `WORKFLOW_SERVER_URL` 指定），不依赖 `DATABASE_URL`。

```bash
go run ./examples/order/pipeline-demo
```

正常情况下，终端 C 会先输出 `SUBMITTED workflow=<id>`，随后打印各步骤的 `status` / `policy` / `deps` 与最终 `TERMINAL status=SUCCEEDED` 输出。

### 内嵌 Web 控制台（`http://127.0.0.1:8080/`）

启动 `cmd/app` 后，直接在浏览器访问 **`http://127.0.0.1:8080/`** 即可使用零构建内嵌的 Web 控制台（单二进制同源托管，无额外前端构建或跨域配置）：

![Workflow Server Web 控制台](docs/web-console.png)

- **工作流列表与检索**：左侧按状态（`RUNNING` / `SUCCEEDED` / `FAILED` / `CANCELLED`）、`workflow type` 筛选及游标分页，并支持输入 `Workflow ID` 直达。
- **动态创建工作流**：点击右上角 **`+ 新建 Workflow`**，支持表单与 JSON 模式编辑，内置 `examples/order` 6 步订单流水线模板。
- **实时 DAG 图与步骤详情**：中央画布展示分层 SVG DAG（支持拖拽缩放、状态着色、`ALL_SETTLED` 标识与运行中自动轮询）；点击任意节点可在右侧查看尝试次数、依赖关系、错误信息与 `result` 载荷。
- **主动取消与失败节点原地重试**：运行中支持一键取消工作流；工作流 `FAILED` 时支持在失败节点上发起原地重试，恢复未完成下游并保留已成功节点输出。

也可以通过 `curl` 体验统一 HTTP 接口：

```bash
# 分页查询工作流列表（支持 status / type / limit / cursor）
curl -s "http://127.0.0.1:8080/v1/workflows?limit=20"

# 按返回的 WorkflowID 查询状态与终态结果
curl -s "http://127.0.0.1:8080/v1/workflows/<WorkflowID>"

# 查询步骤级实时进展与完整 DAG 依赖边
curl -s "http://127.0.0.1:8080/v1/workflows/<WorkflowID>/detail"

# 主动取消运行中的工作流及未完成步骤
curl -s -X POST "http://127.0.0.1:8080/v1/workflows/<WorkflowID>/cancel"

# 对 FAILED 工作流中的失败步骤发起原地重试并续跑（可选 {"timeout_ms":90000}）
curl -s -X POST "http://127.0.0.1:8080/v1/workflows/<WorkflowID>/steps/<StepKey>/retry"

# 查询指定 Worker 实例在线状态与最近心跳时间
curl -s "http://127.0.0.1:8080/v1/workers/<InstanceID>"
```

相关源码见 [cmd/app/main.go](cmd/app/main.go)、[examples/order/worker/main.go](examples/order/worker/main.go) 和 [examples/order/pipeline-demo/main.go](examples/order/pipeline-demo/main.go)。

---

## 3. 架构边界与接入方式

PostgreSQL 仅由调度服务进程（如 `cmd/app`）直接访问；外部业务调用方与 Worker 进程均通过调度服务网络接口通信，不持有 `DATABASE_URL`（[D031](DECISIONS.md#d031-确立调度服务独占数据库边界并以-post-v1workflows-替代-post-v1submit)）。

| 维度                 | 业务调用方（推荐：统一 HTTP REST 接口）                                       | 自建/定制调度服务端进程（进程内组装 `workflow.Service`）                                                                                                             |
| -------------------- | ----------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 适用场景             | 跨语言业务服务、按请求动态编排 DAG、前端查询实时 DAG 与运维观测（零 DB 依赖） | 需要自行组装调度服务进程（与 `cmd/app` 同级，内置 `Scheduler.Run` 与 Worker gRPC 服务）                                                                            |
| 创建工作流           | `POST /v1/workflows`（JSON 动态 DAG 定义 + Base64 载荷）                    | `wf.Create(ctx, workflow.CreateRequest{...})`                                                                                                                        |
| 分页列表查询         | `GET /v1/workflows`（支持 `status`/`type`/`limit`/`cursor`）                | `wf.List(ctx, workflow.ListRequest{...})`                                                                                                                            |
| 查询状态与结果       | `GET /v1/workflows/{id}`                                                    | `wf.Get` / `wf.GetResult`                                                                                                                                          |
| 步骤级实时进展与 DAG | `GET /v1/workflows/{id}/detail`                                             | `wf.Detail(ctx, id)` 返回每个步骤状态、类型/版本、尝试次数、前置依赖（`DependsOn`）、汇聚策略（`JoinPolicy`）、步骤输出（`result`）与状态变更时间（`state_changed_at`） |
| 主动取消工作流       | `POST /v1/workflows/{id}/cancel` 原子取消工作流及未完成步骤                 | `wf.Cancel(ctx, id)` 原子取消工作流及未完成步骤                                                                                                                      |
| 失败节点原地重试     | `POST /v1/workflows/{id}/steps/{step_key}/retry` 原地重试失败节点并续跑     | `wf.RetryStep(ctx, id, stepKey, req)` 重置失败节点与被级联取消的下游，已成功节点不重跑                                                                               |
| Web 控制台           | 浏览器直连 `http://<HTTP_ADDR>/`（`cmd/app` 通过 `go:embed` 同源托管）      | 嵌入 `app.HTTPServer{WebUI: web.Handler()}`                                                                                                                          |
| Worker 在线观测      | `GET /v1/workers/{instance_id}` 查询最近心跳时间与在线状态                  | `sched.GetWorkerStatus(ctx, instanceID)`                                                                                                                             |

---

## 4. 定义与提交任务

### 4.1 通过 `POST /v1/workflows` 动态提交 DAG（标准业务接入）

- **请求方法与路径**：`POST /v1/workflows`，`Content-Type: application/json`，请求体上限 **4 MiB**（超限返回 `413`）。
- **核心请求体字段**（全 `snake_case`，与 `workflow.CreateRequest` 一一对应）：
  - `type`、`version`、`priority`：工作流类型（最长 64 字符）、版本与调度优先级（默认 `0`，须在 `int32` 范围内）。
  - `max_concurrency`：**必填**，单工作流最大并发执行槽位数（`1..2147483647`）。
  - `timeout_ms`：**必填**，工作流总超时毫秒数（`> 0` 且在 `time.Duration` 范围内）。
  - `input` / `fallback`：可选，形如 `{"type_url": "...", "payload": "<标准Base64>"}`；`input` 透传给每个步骤，`fallback` 在工作流超时失败时写入终态结果。
  - `result_task_key`：可选（最长 128 字符），成功收尾时将该步骤输出写入工作流终态结果。
  - `tasks`：**必填**，非空步骤数组，每项包含 `key`、`type`、`version`（`>= 1`）、可选 `depends_on`、`join_policy`（默认 `"ALL_SUCCEEDED"`，可选 `"ALL_SETTLED"`）、`priority`、`max_attempts`（`<= 0` 默认 `3`）。
- **响应语义**（响应带 `Cache-Control: no-store`）：
  - `202 Accepted`：DAG 已事务持久化，返回 `{"workflow_id":"<32位十六进制ID>","status":"RUNNING"}`。
  - `400 Bad Request`：JSON 非法、存在尾随数据、`timeout_ms` 非法，或参数/长度/依赖引用/环校验失败（`workflow.ErrInvalidWorkflow`）。
  - `413 Request Entity Too Large`：请求体超过 4 MiB。
  - `405 Method Not Allowed`：请求方法不是 `POST`。
  - `500 Internal Server Error`：后端存储写入失败（错误细节仅记录在服务端日志，不泄露给调用方）。

Go 客户端调用示例（完整源码见 [examples/order/http_client.go](examples/order/http_client.go) 与 [examples/order/pipeline-demo/main.go](examples/order/pipeline-demo/main.go)）：

```go
def, err := order.BuildDynamicOrderDAG(&orderpb.OrderRequest{
	OrderId: "ord-1001",
	UserId:  "usr-42",
	Vip:     true,
})
if err != nil {
	return err
}
workflowID, err := order.CreateWorkflow(ctx, "http://127.0.0.1:8080", def)
```

> 业务方拿到 `workflow_id` 后应立即持久化，后续即可凭该 ID 向连接同一 PostgreSQL 的任意后端查询进展或终态结果。

---

### 4.2 动态 DAG 编排示例（6 步订单履约与 `ALL_SETTLED` 降级）

下面以一个「订单履约与风控流水线」展示如何用一次创建请求组合**串行 + 扇出并行 + 容错降级（`ALL_SETTLED`）+ 多版本灰度路由 + 并发限流 + 超时兜底**。业务调用方先用 `BuildDynamicOrderDAG` 构造 `workflow.CreateRequest`，再通过 `order.CreateWorkflow` 经 `POST /v1/workflows` 提交给调度后端（自建调度服务端进程内亦可直接调用 `wf.Create`）：

```mermaid
flowchart LR
  validate["validate\n(order.validate v1)"]
  inventory["inventory\n(order.inventory v1)"]
  pricing["pricing\n(order.pricing v2 灰度)"]
  coupon["coupon\n(order.coupon v1 可降级)"]
  aggregate["aggregate\nJoinPolicy: ALL_SETTLED"]
  dispatch["dispatch\nJoinPolicy: ALL_SUCCEEDED\n(ResultTaskKey)"]

  validate --> inventory
  validate --> pricing
  validate --> coupon
  inventory --> aggregate
  pricing --> aggregate
  coupon --> aggregate
  aggregate --> dispatch
```

完整源码见 [examples/order/proto/order.proto](examples/order/proto/order.proto)、[examples/order/pipeline.go](examples/order/pipeline.go) 与 [examples/order/http_client.go](examples/order/http_client.go)，配套可执行演示程序见 [examples/order/pipeline-demo/main.go](examples/order/pipeline-demo/main.go)（先启动 `cmd/app` 与 `go run ./examples/order/worker -fail-coupon`，再执行 `go run ./examples/order/pipeline-demo` 即可端到端体验 `ALL_SETTLED` 降级链路）：

```go
package order

import (
	"errors"
	"fmt"
	"time"

	"workflow-server/examples/order/orderpb"
	"workflow-server/workflow"
)

func BuildDynamicOrderDAG(req *orderpb.OrderRequest) (workflow.CreateRequest, error) {
	if req == nil {
		return workflow.CreateRequest{}, errors.New("order request is required")
	}
	// Scheduler 载荷无关透传 TypeURL + Data 字节；业务侧推荐由自有 .proto 定义强类型契约，
	// 使用 workflow.MarshalMessage 序列化，确保跨服务与多版本演进具备编译期静态校验。
	inputEnv, err := workflow.MarshalMessage(req)
	if err != nil {
		return workflow.CreateRequest{}, fmt.Errorf("marshal order request: %w", err)
	}
	fallbackEnv, err := workflow.MarshalMessage(&orderpb.OrderFallback{
		Status: "degraded",
		Reason: "workflow timeout",
	})
	if err != nil {
		return workflow.CreateRequest{}, fmt.Errorf("marshal order fallback: %w", err)
	}

	priority := 10
	if req.GetVip() {
		priority = 100 // VIP 订单优先被空闲 Worker 领取
	}

	return workflow.CreateRequest{
		Type:           "order.pipeline",
		Version:        1,
		Priority:       priority,
		MaxConcurrency: 2, // 即使 3 个并行分支同时就绪，单工作流最多占用 2 个执行名额
		Timeout:        90 * time.Second,
		Input:          inputEnv,
		Fallback:       fallbackEnv,
		ResultTaskKey:  "dispatch", // 终态时将 dispatch 的输出写入工作流结果；留空则仅返回终态状态
		Tasks: []workflow.TaskDefinition{
			{
				Key:         "validate",
				Type:        "order.validate",
				Version:     1,
				MaxAttempts: 2,
			},
			{
				Key:         "inventory",
				Type:        "order.inventory",
				Version:     1,
				DependsOn:   []string{"validate"},
				Priority:    20, // 同工作流内优先于低优先级兄弟步骤领取
				MaxAttempts: 3,
			},
			{
				Key:         "pricing",
				Type:        "order.pricing",
				Version:     2, // 仅由声明 TaskVersion=2 的新版 Worker 领取，天然支持灰度
				DependsOn:   []string{"validate"},
				Priority:    10,
				MaxAttempts: 3,
			},
			{
				Key:         "coupon",
				Type:        "order.coupon",
				Version:     1,
				DependsOn:   []string{"validate"},
				MaxAttempts: 1, // 非核心优惠券校验：失败 1 次即终态，交给下游 ALL_SETTLED 降级
			},
			{
				Key:         "aggregate",
				Type:        "order.aggregate",
				Version:     1,
				DependsOn:   []string{"inventory", "pricing", "coupon"},
				JoinPolicy:  workflow.JoinPolicyAllSettled, // 上游全部终态（成功或失败）即可触发，不因 coupon 失败终止工作流
				MaxAttempts: 2,
			},
			{
				Key:         "dispatch",
				Type:        "order.dispatch",
				Version:     1,
				DependsOn:   []string{"aggregate"},
				JoinPolicy:  workflow.JoinPolicyAllSucceeded, // 汇聚后必须严格成功
				MaxAttempts: 3,
			},
		},
	}, nil
}
```

> **关于 `ALL_SETTLED` 的关键行为契约**：
>
> - 当某个步骤耗尽 `MaxAttempts` 最终失败时，**当且仅当**该步骤存在直接下游，且**所有**直接下游均声明 `JoinPolicyAllSettled` 时，工作流不会终止，而是释放并发名额并由下游接管；
> - 否则，该步骤最终失败会在同一事务内将整个工作流置为 `FAILED`，并立即取消其他所有未完成的兄弟步骤。

---

### 4.3 `CreateRequest` 与 `TaskDefinition` 字段约束速查

创建工作流在单个 PostgreSQL 事务中原子写入并执行无环校验，任一校验失败都会回滚整个 DAG：

| 层级               | 字段                       | 约束与默认行为                                                                                |
| ------------------ | -------------------------- | --------------------------------------------------------------------------------------------- |
| `CreateRequest`  | `Type`                   | 业务工作流类型标识，最长 64 字符                                                              |
| `CreateRequest`  | `Version` / `Priority` | 须在 PostgreSQL `int32` 范围内；`Priority` 越大越优先，默认 `0`                         |
| `CreateRequest`  | `MaxConcurrency`         | **必填**，须在 `1..2147483647` 之间，限制单工作流同时占用的执行槽位上限               |
| `CreateRequest`  | `Timeout`                | **必填**，须 `> 0`，以 PostgreSQL 时钟计算绝对截止时间 `deadline_at`                |
| `CreateRequest`  | `Input`                  | 工作流原始输入（`ProtoEnvelope`），每个步骤领取时原样透传                                   |
| `CreateRequest`  | `Fallback`               | 可选，工作流超时进入 `FAILED` 时自动写入工作流结果                                          |
| `CreateRequest`  | `ResultTaskKey`          | 可选，最长 128 字符；成功收尾时将该步骤的输出作为工作流终态输出                               |
| `CreateRequest`  | `Tasks`                  | **必填**，至少 1 个步骤，依赖边不得指向未知 `Key` 且整图不得有环                      |
| `TaskDefinition` | `Key`                    | **必填**，非空、最长 128 字符、同工作流内唯一                                           |
| `TaskDefinition` | `Type`                   | **必填**，非空（去除空白后非空）、最长 64 字符，用于与 Worker 路由匹配                  |
| `TaskDefinition` | `Version`                | **必填**，须在 `1..2147483647` 之间，与 Worker 声明的 `TaskVersion` 精确匹配        |
| `TaskDefinition` | `DependsOn`              | 直接前置步骤的 `Key` 列表；无依赖的根步骤入库即 `READY`，有依赖步骤入库为 `BLOCKED`     |
| `TaskDefinition` | `JoinPolicy`             | 留空默认 `ALL_SUCCEEDED`；可选 `ALL_SETTLED`                                              |
| `TaskDefinition` | `Priority`               | 须在 `int32` 范围内，默认 `0`（工作流内竞争名额时值越大越优先）                           |
| `TaskDefinition` | `MaxAttempts`            | `<= 0` 默认 `3`，上限 `2147483647`；仅当步骤进入 `RUNNING` 或首报即结果时消耗尝试次数 |

---

## 5. 查询进展、获取结果与主动取消

### 5.1 通过 HTTP 查询状态与终态结果

接口：`GET /v1/workflows/{id}`（响应自带 `Cache-Control: no-store`，可向共享同一 PostgreSQL 的任意后端发起查询）。

- **运行中（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "status": "RUNNING"
  }
  ```
- **执行成功且配置了 `ResultTaskKey`（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "status": "SUCCEEDED",
    "result": {
      "type_url": "type.googleapis.com/order.v1.DispatchResult",
      "payload": "<Base64编码的Protobuf二进制字节>"
    }
  }
  ```
- **超时失败且配置了 `Fallback`（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "status": "FAILED",
    "error_message": "workflow deadline exceeded",
    "result": {
      "type_url": "type.googleapis.com/order.v1.OrderFallback",
      "payload": "CghkZWdyYWRlZBIQd29ya2Zsb3cgdGltZW91dA=="
    }
  }
  ```
- **主动取消（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "status": "CANCELLED",
    "error_message": "workflow cancelled"
  }
  ```
- **其他状态码**：`404 Not Found` 表示工作流 ID 不存在或已超过保留期（`WORKFLOW_RETENTION`）被清理；`500` 表示数据库查询异常。

Go 轮询并解码 Protobuf 结果示例（完整源码见 [examples/order/http_client.go](examples/order/http_client.go)）：

```go
package order

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

type QueryResponse struct {
	WorkflowID   string `json:"workflow_id"`
	Status       string `json:"status"`
	ErrorMessage string `json:"error_message"`
	Result       *struct {
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"` // Go encoding/json 会自动解码 Base64 字符串为 []byte
	} `json:"result"`
}

func WaitResult(ctx context.Context, baseURL, workflowID string, interval time.Duration, out proto.Message) (QueryResponse, error) {
	if interval <= 0 {
		return QueryResponse{}, errors.New("poll interval must be > 0")
	}
	url := strings.TrimRight(baseURL, "/") + "/v1/workflows/" + workflowID
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		cur, err := queryWorkflowOnce(ctx, url, workflowID)
		if err != nil {
			return QueryResponse{}, err
		}
		switch cur.Status {
		case "SUCCEEDED":
			if out != nil && cur.Result != nil {
				env := &anypb.Any{TypeUrl: cur.Result.TypeURL, Value: cur.Result.Payload}
				if err := env.UnmarshalTo(out); err != nil {
					return cur, fmt.Errorf("unmarshal result (%s): %w", cur.Result.TypeURL, err)
				}
			}
			return cur, nil
		case "FAILED", "CANCELLED":
			return cur, nil // 终态停止轮询；超时失败时 cur.Result 可能携带 Fallback
		}

		select {
		case <-ctx.Done():
			return QueryResponse{}, ctx.Err()
		case <-ticker.C:
		}
	}
}
```

### 5.2 通过 HTTP 查询步骤级进展与完整 DAG

接口：`GET /v1/workflows/{id}/detail`（响应自带 `Cache-Control: no-store`，可向共享同一 PostgreSQL 的任意后端发起查询）。该接口在单次数据库快照内返回工作流摘要以及全部步骤的当前状态、有序直接前置依赖（`depends_on`）与汇聚策略（`join_policy`），**不依赖外部静态模板即可渲染任意静态或动态 DAG**。

> **选型建议**：常规终态轮询优先使用轻量接口 `GET /v1/workflows/{id}`（仅单行主键点查 `workflow` 表）；页面展示进度、排障或绘制实时 DAG 时再调用 `GET /v1/workflows/{id}/detail`。

- **查询成功（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "type": "order.fulfillment",
    "version": 1,
    "status": "RUNNING",
    "deadline_at": "2026-12-07T06:05:00Z",
    "steps": [
      {
        "name": "coupon",
        "status": "FAILED",
        "message": "coupon service timeout",
        "depends_on": ["validate"],
        "join_policy": "ALL_SUCCEEDED",
        "state_changed_at": "2026-12-07T06:00:02.800000+08:00"
      },
      {
        "name": "inventory",
        "status": "RUNNING",
        "depends_on": ["validate"],
        "join_policy": "ALL_SUCCEEDED",
        "state_changed_at": "2026-12-07T06:00:02.100000+08:00"
      },
      {
        "name": "validate",
        "status": "SUCCEEDED",
        "result": {
          "type_url": "type.googleapis.com/order.v1.ValidateResult",
          "payload": "CAESCG9yZC0xMDAx"
        },
        "depends_on": [],
        "join_policy": "ALL_SUCCEEDED",
        "state_changed_at": "2026-12-07T06:00:01.200000+08:00"
      },
      {
        "name": "aggregate",
        "status": "BLOCKED",
        "depends_on": ["coupon", "inventory"],
        "join_policy": "ALL_SETTLED",
        "state_changed_at": "2026-12-07T06:00:00.000000+08:00"
      }
    ]
  }
  ```
- **字段与状态码约定**：
  - `steps` 按 `(created_at, task_key)` 稳定排序；无前置依赖的根步骤 `depends_on` 固定序列化为 `[]`（不会为 `null`），多依赖步骤的 `depends_on` 按步骤名升序排列。
  - `state_changed_at` 为固定 6 位小数微秒、携带服务端本地时区偏移的 RFC3339 时间戳（如 `2026-12-07T06:00:01.200000+08:00`；服务端处于 UTC 时输出 `Z`），既直观反映微秒级执行先后，又可被标准 RFC3339 解析器无损还原。
  - `result` 复用 `GET /v1/workflows/{id}` 的 `{"type_url","payload"}`（Base64）契约，仅在步骤成功并上报输出时出现；未完成或失败/取消步骤省略 `result`，失败/取消原因在 `message` 字段返回。业务侧按对应 `.proto`（如 [examples/order/proto/order.proto](examples/order/proto/order.proto)）通过 `anypb.Any.UnmarshalTo`、`workflow.NewMessage` 或 `order.PrintWorkflowDetail` / `order.FormatPayload` 解码展示；若业务使用 UTF-8/JSON 载荷，也可在终端按时间排序并用 `jq` 解码排查：
    ```bash
    curl -s "http://127.0.0.1:8080/v1/workflows/$WF_ID/detail" \
      | jq '.steps | sort_by(.state_changed_at) | map({name, status, state_changed_at, message, result: (.result.payload? | if . then @base64d else null end)})'
    ```
  - 可用两趟遍历直接生成前端图库（React Flow / Dagre / Cytoscape / ECharts 等）所需的节点与有向边：每个 `step` 作为节点（`id = step.name`，按 `step.status` 着色、按 `step.join_policy` 标注汇聚规则、按 `step.message` / `step.result` 展示结果或失败原因）；对每个 `dep ∈ step.depends_on` 生成一条有向边 `dep -> step.name`。
  - `404 Not Found` 表示工作流 ID 不存在或已超过保留期被清理；`500` 表示数据库查询异常（错误细节仅记录在服务端日志，不向响应体泄露）。

### 5.3 通过 HTTP 主动取消工作流

接口：`POST /v1/workflows/{id}/cancel`（无需请求体，响应自带 `Cache-Control: no-store`，可向共享同一 PostgreSQL 的任意后端发起调用）。底层直接调用 `workflow.Service.Cancel`，在单条 SQL 事务内原子将运行中的工作流及全部未完成步骤置为 `CANCELLED`；正在执行中的 Worker 会在下一次 `Heartbeat` 收到取消指令并中止 `ctx`。

- **成功取消运行中工作流（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "cancelled": true
  }
  ```
- **工作流已处于终态（`SUCCEEDED` / `FAILED` / `CANCELLED`），幂等无状态变更（HTTP 200）**：
  ```json
  {
    "workflow_id": "a1b2c3d4e5f6...",
    "cancelled": false
  }
  ```
- **其他状态码**：`404 Not Found` 表示工作流 ID 不存在或已超过保留期被清理；`405 Method Not Allowed` 表示请求方法不是 `POST`；`500` 表示数据库操作异常（错误细节仅记录在服务端日志）。

### 5.4 通过 HTTP 观测 Worker 在线状态

接口：`GET /v1/workers/{instance_id}`（响应自带 `Cache-Control: no-store`，可向共享同一 PostgreSQL 的任意后端查询；自建组装 `app.HTTPServer` 时需通过 `WorkerStatus: sched` 注入后启用，`cmd/app` 默认启用）。底层直接调用 `sched.GetWorkerStatus`，实时查询 `worker_session` 表中该实例最近一次被接受的 `Heartbeat` 时间与 20 秒活性判定。

- **在线 Worker（HTTP 200）**：
  ```json
  {
    "instance_id": "worker-host-1796594400000000-a1b2c3d4",
    "online": true,
    "last_heartbeat_at": "2026-12-07T06:05:00.123456Z"
  }
  ```
- **曾上报心跳但已失联（距上次心跳满 20 秒且尚未超过 24 小时清理期，HTTP 200）**：
  ```json
  {
    "instance_id": "worker-host-1796594400000000-a1b2c3d4",
    "online": false,
    "last_heartbeat_at": "2026-12-07T06:04:00.123456Z"
  }
  ```
- **未知实例、仅做过空拉或离线超 24 小时已被清理（HTTP 200）**：
  ```json
  {
    "instance_id": "unknown-worker",
    "online": false
  }
  ```
- **字段与状态码约定**：
  - `last_heartbeat_at` 统一以 UTC RFC3339 时间戳序列化；未知或已清理实例省略该字段，调用方可根据该字段是否存在区分「从未上报/已清理」与「曾上报但已失联」。
  - `405 Method Not Allowed` 表示请求方法不是 `GET`/`HEAD`；`500` 表示数据库查询异常（错误细节仅记录在服务端日志）。

### 5.5 自建调度服务端进程内的 Go API（`workflow.Service`）

若需自建调度服务端进程（与 `cmd/app` 同级，直接管理 PostgreSQL 连接池与 `Scheduler.Run`），`scheduler.NewPostgres(pool)` 返回的 `*scheduler.Scheduler` 直接实现进程内 `workflow.Service` 接口（见 [workflow/workflow.go](workflow/workflow.go)）：

- `Get(ctx, id)`：返回工作流摘要（状态、`DeadlineAt`、`ErrorMessage`）。
- `GetResult(ctx, id)`：返回终态状态、输出 `ProtoEnvelope` 与 `ErrorMessage`。
- `Detail(ctx, id)`：在单次数据库快照内同时返回工作流摘要和**全部步骤的当前状态**（`BLOCKED` / `READY` / `WAITING` / `RUNNING` / `SUCCEEDED` / `FAILED` / `CANCELLED`）、有序直接前置依赖（`DependsOn`，根步骤为 `nil`）、汇聚策略（`JoinPolicy`）、步骤输出（`Output`，`ProtoEnvelope`）、步骤消息及最近一次状态变更时间（`StateChangedAtUnixMicro`），适合 DAG 可视化渲染、进度条展示和排障。HTTP 侧对应 `GET /v1/workflows/{id}/detail`（时间戳以服务端本地微秒级 RFC3339 字段 `state_changed_at` 返回）。
- `Cancel(ctx, id)`：原子取消运行中的工作流及全部未完成步骤，返回 `(true, nil)`；若工作流已处于终态则返回 `(false, nil)`。

所有方法在遇到未知或已过期清理的工作流 ID 时，均统一返回 `workflow.ErrWorkflowNotFound`：

```go
var wf workflow.Service = scheduler.NewPostgres(pool)

detail, err := wf.Detail(ctx, workflowID)
if errors.Is(err, workflow.ErrWorkflowNotFound) {
	return fmt.Errorf("workflow %s does not exist or has been pruned", workflowID)
}
if err != nil {
	return err
}
if cancelNow && detail.Info.Status == workflow.Running {
	cancelled, err := wf.Cancel(ctx, workflowID)
	if err != nil {
		return err
	}
	fmt.Printf("Cancel requested: transitioned=%v\n", cancelled)
}
```

---

## 6. 开发与部署 Worker 服务

### 6.1 使用 Go Worker SDK 快速开发（推荐）

`workflow/worker` SDK 把拉取轮询、槽位并发控制、独立心跳协程、失联自熔断、同工作流兄弟取消与结果幂等重报全部封装在 `worker.Run` 中。业务只需关注三件事：

1. **解析输入与直接前置依赖**：`task.GetWorkflowInput()` 为工作流原始输入；`task.GetDependencies()[stepKey]` 为直接前置步骤的终态 `StepOutcome`（包含 `Status`、`Output`、`ErrorMessage`）。
2. **响应 `ctx.Done()`**：工作流取消、到期、兄弟失败、本地心跳连续 18 秒失联（1s 巡检在 18–19 秒内触发）或进程收到停机信号时，`ctx` 会被立即取消，Handler 应尽快停止下游调用并返回。
3. **外部副作用做幂等**：遇到节点宕机或网络分区，步骤会在 20 秒后由其他 Worker 重试；对外写入（扣库存、发通知、写账单等）应以 `workflow_id + step_name + 业务操作标识` 作为幂等键。

完整可执行 Worker 源码见 [examples/order/worker/main.go](examples/order/worker/main.go) 与 [examples/order/handlers.go](examples/order/handlers.go)（覆盖 4.2 全部 6 个步骤）：

```bash
# 本地启动完整订单 Worker（加 -fail-coupon 可演示 ALL_SETTLED 容错降级）
go run ./examples/order/worker -scheduler 127.0.0.1:9090 -slots 8 -fail-coupon

# 另开终端通过 HTTP 提交 4.2 动态订单流水线并打印步骤详情与终态输出（无需 DATABASE_URL）
go run ./examples/order/pipeline-demo
```

核心启动与 Handler 注册结构（`examples/order/worker/main.go` 与 `examples/order/handlers.go` 节选）：

```go
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"workflow-server/examples/order"
	workerpb "workflow-server/gen/workflow/worker"
	"workflow-server/workflow/worker"
)

func main() {
	schedulerAddr := flag.String("scheduler", getenv("SCHEDULER_ADDR", "127.0.0.1:9090"), "Scheduler gRPC address")
	slots := flag.Int("slots", 8, "maximum concurrent task slots")
	failCoupon := flag.Bool("fail-coupon", false, "force order.coupon to fail to demonstrate ALL_SETTLED degradation")
	certFile := flag.String("tls-cert", os.Getenv("WORKER_TLS_CERT"), "worker client TLS certificate PEM")
	keyFile := flag.String("tls-key", os.Getenv("WORKER_TLS_KEY"), "worker client TLS private key PEM")
	caFile := flag.String("tls-ca", os.Getenv("SCHEDULER_TLS_CA"), "scheduler server TLS CA PEM")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := dialScheduler(*schedulerAddr, *certFile, *keyFile, *caFile)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	// 单进程可注册多个 TaskType / TaskVersion，最多同时并发执行 slots 个任务
	handlers := order.PipelineHandlers(*failCoupon)
	if err := worker.Run(ctx, workerpb.NewWorkerSchedulerClient(conn), *slots, handlers...); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}
```

其中 `ALL_SETTLED` 汇聚步骤在 [examples/order/handlers.go](examples/order/handlers.go) 中的实现要点（上游依赖按强类型 Protobuf 解码，输出经 `anypb.New` 封装）：

```go
// ALL_SETTLED 汇聚步骤：上游某个分支失败时不会被中止，可检查每个前置步骤的终态决定如何降级
func handleAggregate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	deps := task.GetDependencies()

	// 核心依赖（inventory / pricing）必须成功且符合静态 Protobuf 契约
	var inv orderpb.InventoryResult
	if err := decodeRequiredDep(deps, "inventory", &inv); err != nil {
		return nil, err
	}
	var pricing orderpb.PricingResult
	if err := decodeRequiredDep(deps, "pricing", &pricing); err != nil {
		return nil, err
	}

	out := &orderpb.AggregateResult{
		Inventory: &inv,
		Pricing:   &pricing,
	}
	// 非核心依赖（coupon）允许降级
	if c := deps["coupon"]; c != nil && c.GetStatus() == workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		var coupon orderpb.CouponResult
		if err := unmarshalAny(c.GetOutput(), &coupon); err != nil {
			return nil, fmt.Errorf("decode coupon output: %w", err)
		}
		out.CouponApplied = true
		out.Coupon = &coupon
	}
	return anypb.New(out)
}
```

> **提示**：
>
> - `worker.Run` 内部空拉轮询由所有空闲槽位共享一个探测令牌（空转间隔 20ms，请求复杂度为 `O(handlers)` 而非 `O(slots × handlers)`），且空拉在服务端是纯只读查询，不会写入 `worker_session`。
> - 单个 Handler 的 `Execute` 返回 `nil` error 即上报 `SUCCEEDED`，返回非 `nil` error 即上报 `FAILED`（其 `err.Error()` 写入失败原因）；SDK 会在暂态网络错误时原样重报直到收到确定回执。

---

### 6.2 非 Go 语言接入 Worker（原生 gRPC 协议契约）

如果业务 Worker 使用 Java、Python、Rust 等语言实现，可直接基于 [proto/workflow/worker/worker.proto](proto/workflow/worker/worker.proto) 生成客户端代码并实现以下 3 个 RPC：

| RPC 方法                          | 调用时机与核心契约                                                                                                                                                                                                                                                                                         |
| --------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `PullTask(PullTaskRequest)`     | 携带 `instance_id`、`task_type`、`task_version`（`> 0`）。有任务时返回 `AssignedTask`（含 `execution_id`、`workflow_input`、`workflow_remaining_ms`、`dependencies`）；无任务时返回空响应。领取后进入 `WAITING`，**20 秒内**须发心跳或直接上报结果，否则被回收且不消耗重试次数。 |
| `Heartbeat(HeartbeatRequest)`   | 独立线程/协程**每秒**上报当前 `instance_id` 与全部在途 `active_execution_ids`（包括空闲时的空列表和等待 `ReportResult` 回执的执行）。首个心跳将步骤置为 `RUNNING` 并消耗 1 次尝试。服务端返回 `cancel_execution_ids`，客户端须立即取消对应执行。                                           |
| `ReportResult(CompleteRequest)` | 上报 `SUCCEEDED`（可附带 `output`，`error_message` 须为空）或 `FAILED`（`output` 须为空）。遇到暂态错误可原样重报：`OK` / `FailedPrecondition`（租约已失）表示可结束重试，`AlreadyExists` 表示同一执行曾接受过冲突结果。                                                                   |

自研非 Go Worker 必须遵守的安全边界：

1. **实例级失联防脑裂**：若连续 `< 20s`（Go SDK 采用 `18s` 阈值配合 1s 巡检，在 `18s–19s` 内触发）未收到覆盖在途执行的有效 `Heartbeat` 确认，立即取消本地全部在途任务，并**轮换生成新的 `instance_id`**，使旧会话彻底静默以便服务端按 20 秒门槛回收旧任务。
2. **工作流剩余时间限制**：结合 `workflow_remaining_ms` 为本地执行设置截止时间，超时即中止。

---

### 6.3 生产部署与安全配置

#### 1. 调度后端（`cmd/app`）环境变量

| 环境变量                  | 必填         | 默认值             | 说明                                                                                                                                                                                                   |
| ------------------------- | ------------ | ------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `DATABASE_URL`          | **是** | —                 | PostgreSQL 连接串；启动前执行 5 秒 `Ping` 探活。未显式配置时默认 `pool_max_conns=max(16, 4*NumCPU)`、`statement_timeout=30s`、`lock_timeout=5s`、`idle_in_transaction_session_timeout=30s`。 |
| `HTTP_ADDR`             | 否           | `:8080`          | 业务 HTTP 监听地址（内置 `ReadHeaderTimeout=5s`、`ReadTimeout=30s`、`IdleTimeout=60s`）。                                                                                                        |
| `WORKER_GRPC_ADDR`      | 否           | `127.0.0.1:9090` | Worker gRPC 监听地址；**非回环地址强制要求启用 mTLS**，否则拒绝启动。                                                                                                                            |
| `WORKER_GRPC_TLS_CERT`  | 跨主机必填   | —                 | Scheduler gRPC 服务端证书文件路径（PEM），其 SAN 须匹配 Worker 连接时使用的主机名或 IP。                                                                                                               |
| `WORKER_GRPC_TLS_KEY`   | 跨主机必填   | —                 | Scheduler gRPC 服务端私钥文件路径（PEM）。                                                                                                                                                             |
| `WORKER_GRPC_CLIENT_CA` | 跨主机必填   | —                 | 验证 Worker 客户端证书的专用 Worker CA 文件路径（PEM）。                                                                                                                                               |
| `WORKFLOW_RETENTION`    | 否           | `168h`（7 天）   | 终态工作流按 `completed_at` 级联清理的保留期；设为 `0` 关闭自动清理。                                                                                                                              |

#### 2. 跨主机 mTLS 部署示例

启动调度后端（监听非回环地址必须配齐三项 TLS 文件）：

```bash
export DATABASE_URL='postgres://workflow:secret@pg.internal:5432/workflow?sslmode=require'
export HTTP_ADDR='10.0.1.10:8080'
export WORKER_GRPC_ADDR='0.0.0.0:9090'
export WORKER_GRPC_TLS_CERT='/etc/workflow/tls/scheduler.pem'
export WORKER_GRPC_TLS_KEY='/etc/workflow/tls/scheduler-key.pem'
export WORKER_GRPC_CLIENT_CA='/etc/workflow/tls/worker-ca.pem'
export WORKFLOW_RETENTION='168h'

./app
```

启动跨主机 Worker（以 `examples/order/worker` 为例，自研 Worker 同样加载三份证书文件）：

```bash
go run ./examples/order/worker \
  -scheduler scheduler.example.internal:9090 \
  -slots 16 \
  -tls-cert /etc/workflow/tls/worker.pem \
  -tls-key /etc/workflow/tls/worker-key.pem \
  -tls-ca /etc/workflow/tls/scheduler-ca.pem
```

> **安全边界提示**：
>
> - **Worker gRPC**：受 `WORKER_GRPC_CLIENT_CA` 信任的任意客户端证书均可领取任意类型的就绪步骤，请使用**专用 Worker CA**，不要与泛用企业根 CA 混用。
> - **业务 HTTP**：`POST /v1/workflows`、`GET /v1/workflows/{id}`、`GET /v1/workflows/{id}/detail`、`POST /v1/workflows/{id}/cancel` 和 `GET /v1/workers/{instance_id}` 面向可信调用方；跨信任边界暴露时，应在网关层增加身份认证、租户隔离和工作流归属校验（尤其需保护 `POST /v1/workflows`、`POST /v1/workflows/{id}/cancel` 写操作与运维观测接口）。

#### 3. 高可用、扩缩容与优雅停机

- **多活 Scheduler 部署**：将多个 `cmd/app` 实例指向同一个 PostgreSQL 即可实现高可用，前面挂普通 L4/L7 负载均衡供 HTTP 和 Worker gRPC 接入。至少保持一个实例运行维护循环（`cmd/app` 默认内置 `Scheduler.Run`，每秒推进到期工作流、超时执行回收、24h 离线会话清理及超期工作流清理）。
- **按业务拆分 Worker 池与灰度发布**：
  - 可以为 CPU 密集型与 IO 密集型步骤部署不同 Worker 集群，分别注册各自的 `TaskType` 和合适的 `slots`；
  - 升级某个步骤逻辑时，先部署注册 `TaskVersion: 2` 的新 Worker 集群，再逐步将新提交工作流中该步骤的 `Version` 切到 `2`，待旧版本存量在途任务结束后下线 `v1` Worker，实现零中断灰度。
- **优雅停机**：向 `cmd/app` 发送 `SIGINT`/`SIGTERM` 时，会在单一 30 秒超时窗口内并行排空 HTTP 与 gRPC 在途请求后再关闭数据库连接池；向 Worker 发送 `SIGINT`/`SIGTERM` 时，会取消 `ctx` 并等待所有槽位退出后再结束进程。
- **嵌入自建调度服务**：若业务不使用 `cmd/app` 而自行组装进程，需在进程内同时启动 `sched.Run(ctx, scheduler.RunConfig{PollInterval: time.Second, WorkflowRetention: ...})` 与 `scheduler.NewWorkerServer(sched, grpcOpts...)`（具体参考 [cmd/app/main.go](cmd/app/main.go)）。

---

## 7. 上线前检查清单与常见排障

### 上线前检查清单

- [ ] **幂等设计**：所有会修改外部状态的 Worker Handler 均已按 `(WorkflowId, StepName, 业务操作)` 实现幂等。
- [ ] **取消响应**：所有长耗时 IO / RPC 均传递了 `Execute` 收到的 `ctx`，能在超时、取消或失联熔断时快速退出。
- [ ] **超时与兜底**：工作流 `Timeout` 合理覆盖最慢关键路径及重试次数；需要降级响应的业务已配置 `Fallback`。
- [ ] **并发预算**：单工作流 `MaxConcurrency` 与 Worker 集群总 `slots` 匹配，避免单个大 DAG 饿死其他业务或超出下游依赖限流。
- [ ] **传输与入口安全**：跨主机 Worker 已启用专用 CA 签发的 mTLS，业务 HTTP 入口已受内网隔离或网关鉴权保护。
- [ ] **数据保留策略**：确认默认 7 天 `WORKFLOW_RETENTION` 是否满足业务查询窗口，必要时调大或设为 `0` 关闭自动清理。

### 常见问题速查

| 现象                                              | 常见原因                                                                                             | 排查方向                                                                                                                         |
| ------------------------------------------------- | ---------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------- |
| 步骤长期停在 `READY`，无人执行                  | Worker 未注册匹配的 `TaskType` + `TaskVersion`，或所有槽位已占满，或 `MaxConcurrency` 已达上限 | 用 `wf.Detail` 确认步骤状态；核对 `TaskDefinition.Type`/`Version` 与 Worker `Handler` 精确一致；检查 Worker 连接与日志。 |
| 调度后端或 Worker 跨主机启动报错                  | 非回环地址未完整配置三项 TLS 文件，或证书 SAN 与连接地址不匹配                                       | 同时配置 Cert / Key / CA；确认服务端证书 SAN 包含 Worker 连接用的域名或 IP。                                                     |
| 查询工作流返回 `404` / `ErrWorkflowNotFound`  | `WorkflowID` 拼写错误，或工作流进入终态已超过 `WORKFLOW_RETENTION` 被维护循环清理                | 核对工作流 ID 与是否命中 `WORKFLOW_RETENTION` 清理周期。                                                                       |
| 某步骤失败后同工作流其他步骤突然收到 `ctx` 取消 | 该步骤耗尽 `MaxAttempts` 且下游未全部声明 `ALL_SETTLED`，触发工作流原子失败                      | 这是预期防浪费行为；若希望非核心分支失败后继续执行，请将其下游步骤设为 `JoinPolicy: workflow.JoinPolicyAllSettled`。           |
| 业务接口偶发重复执行                              | Worker 节点宕机、进程被杀或心跳失联超 20 秒，服务端自动回收并派发给其他 Worker 重试                  | 属于 at-least-once 故障接管语义，确保 Handler 外部副作用幂等即可。                                                               |
