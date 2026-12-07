# 业务接入指南

本指南面向接入 **Go Workflow V12** 调度服务的业务研发与运维同学，完整说明如何定义并提交工作流、查询执行进展与终态结果、开发与部署 Worker 服务，以及如何利用调度器的 DAG 编排、容错汇聚、多版本路由和并发控制等能力。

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
- **极简 Worker SDK，托管全部分布式脏活**：业务只需编写一个 `func(ctx, *AssignedTask) (*anypb.Any, error)` 交给 `worker.Run`，SDK 自动负责多槽位并发拉取、每秒心跳续约、失联防脑裂（本地 19 秒自熔断并轮换 `instance_id`、服务端 20 秒回收）、同工作流兄弟任务实时取消以及结果幂等重报。
- **无状态水平扩展**：全部状态持久化在 PostgreSQL，无进程内易失回调队列；业务方保存 `WorkflowID` 后可向连接同一数据库的**任意后端实例**查询结果，Scheduler 与 Worker 均可独立扩缩容。

---

## 2. 5 分钟本地快速跑通

在正式接入自有业务前，可先用仓库自带的 `demo.async` 示例跑通完整链路：

```bash
# 1. 初始化 PostgreSQL 表结构（需指向空库）
export DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/workflow?sslmode=disable'
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema.sql

# 2. 终端 A：启动调度后端（默认 HTTP :8080，Worker gRPC 127.0.0.1:9090）
go run ./cmd/app

# 3. 终端 B：启动示例 Worker（注册 demo_http / demo_grpc / enrich / format）
go run ./cmd/demo/pull-worker -scheduler 127.0.0.1:9090 -slots 2

# 4. 终端 C：提交 demo.async 并自动轮询至终态
go run ./cmd/demo/async-client -text "hello" -suffix "-world"
```

正常情况下，终端 C 会先输出 `SUBMITTED workflow=<id>`，随后输出：

```text
RESULT workflow=<id> status=SUCCEEDED type=demo.FormatOutput text="[grpc:hello-world]"
```

也可以直接用 `curl` 提交内置的 `demo.process`（`payload` 为 `StringValue("hello")` 的 Base64 编码）并查询结果：

```bash
# 提交任务（返回 HTTP 202 和 WorkflowID）
curl -s http://127.0.0.1:8080/v1/submit \
  -H 'Content-Type: application/json' \
  -d '{"type":"demo.process","type_url":"type.googleapis.com/google.protobuf.StringValue","payload":"CgVoZWxsbw=="}'

# 按返回的 WorkflowID 轮询状态与终态结果
curl -s "http://127.0.0.1:8080/v1/workflows/<WorkflowID>"

# 查询步骤级实时进展与完整 DAG 依赖边
curl -s "http://127.0.0.1:8080/v1/workflows/<WorkflowID>/detail"

# 主动取消运行中的工作流及未完成步骤
curl -s -X POST "http://127.0.0.1:8080/v1/workflows/<WorkflowID>/cancel"

# 查询指定 Worker 实例在线状态与最近心跳时间
curl -s "http://127.0.0.1:8080/v1/workers/<InstanceID>"
```

相关演示源码见 [cmd/app/main.go](cmd/app/main.go)、[cmd/demo/pull-worker/main.go](cmd/demo/pull-worker/main.go) 和 [cmd/demo/async-client/main.go](cmd/demo/async-client/main.go)。

---

## 3. 选择业务接入模式

根据团队技术栈与控制粒度，可以选择以下两种模式之一（两者底层共享同一套 PostgreSQL 数据模型，可混合使用）：

| 维度 | 模式 A：统一 HTTP 入口（`cmd/app` + `business/app.Builder`） | 模式 B：进程内嵌入 Go API（`workflow.Service`） |
| --- | --- | --- |
| 适用场景 | 跨语言调用方、多业务共用统一调度网关、前端查询实时 DAG 与运维观测 | Go 业务服务需要按请求动态拼装 DAG 或进程内直接调用 |
| 提交方式 | `POST /v1/submit`（JSON + Base64 Protobuf） | `wf.Create(ctx, workflow.CreateRequest{...})` |
| 查询状态与结果 | `GET /v1/workflows/{id}` | `wf.Get` / `wf.GetResult` |
| 步骤级实时进展与 DAG | `GET /v1/workflows/{id}/detail` | `wf.Detail(ctx, id)` 返回每个步骤状态、前置依赖（`DependsOn`）、汇聚策略（`JoinPolicy`）与状态变更时间 |
| 主动取消工作流 | `POST /v1/workflows/{id}/cancel` 原子取消工作流及未完成步骤 | `wf.Cancel(ctx, id)` 原子取消工作流及未完成步骤 |
| Worker 在线观测 | `GET /v1/workers/{instance_id}` 查询最近心跳时间与在线状态 | `sched.GetWorkerStatus(ctx, instanceID)` |

---

## 4. 定义与提交任务

### 4.1 模式 A：注册业务 `Builder` 并通过 HTTP 提交

#### 第一步：在后端注册业务 DAG 构建器

实现 `business/app.Builder` 接口，把业务请求转换成 `workflow.CreateRequest`（参考 [business/demo/async_builder.go](business/demo/async_builder.go)）：

```go
package order

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/types/known/wrapperspb"
	"workflowmvp/business/app"
	"workflowmvp/workflow"
)

type FulfillBuilder struct{}

func (FulfillBuilder) Build(_ context.Context, r app.Request) (workflow.CreateRequest, error) {
	// 可按需校验输入消息类型；如果业务希望完全透传，也可只校验 r.Payload.TypeURL
	msg, err := workflow.NewMessage(r.Payload)
	if err != nil {
		return workflow.CreateRequest{}, err
	}
	if _, ok := msg.(*wrapperspb.StringValue); !ok {
		return workflow.CreateRequest{}, fmt.Errorf("order.fulfill requires google.protobuf.StringValue")
	}

	fallback, err := workflow.MarshalMessage(wrapperspb.String("order_timeout_fallback"))
	if err != nil {
		return workflow.CreateRequest{}, err
	}

	return workflow.CreateRequest{
		Type:           "order.fulfill",
		Version:        1,
		Priority:       10,
		MaxConcurrency: 2,
		Timeout:        2 * time.Minute,
		Input:          r.Payload,
		Fallback:       fallback,
		ResultTaskKey:  "dispatch",
		Tasks: []workflow.TaskDefinition{
			{Key: "validate", Type: "order_validate", Version: 1, MaxAttempts: 3},
			{Key: "dispatch", Type: "order_dispatch", Version: 1, MaxAttempts: 3, DependsOn: []string{"validate"}},
		},
	}, nil
}
```

在 [cmd/app/main.go](cmd/app/main.go)（或自建组装入口）中注册：

```go
business := app.New(wf)
business.Register("order.fulfill", order.FulfillBuilder{})
```

#### 第二步：调用 `POST /v1/submit` 提交任务

- **请求方法与路径**：`POST /v1/submit`，`Content-Type: application/json`，请求体上限 **4 MiB**（超限返回 `413`）。
- **请求体字段**：
  - `type`：在后端注册的业务请求类型（如 `"order.fulfill"`）。
  - `type_url`：业务输入消息的 Protobuf Type URL（如 `"type.googleapis.com/google.protobuf.StringValue"`）。
  - `payload`：业务输入二进制经标准 Base64 编码的字符串（在 Go 中可直接用 `[]byte` 序列化为 Base64）。
- **响应语义**：
  - `202 Accepted`：DAG 已事务持久化，返回 `{"WorkflowID":"<32位十六进制ID>","Status":"SUBMITTED"}`（注意提交响应字段为 **PascalCase**）。
  - `400 Bad Request`：JSON 非法、未知 `type` 或 `Builder.Build` 校验失败。
  - `413 Request Entity Too Large`：请求体超过 4 MiB。
  - `500 Internal Server Error`：后端存储写入失败。

Go 调用示例：

```go
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
)

func SubmitOrder(ctx context.Context, baseURL string, input proto.Message) (string, error) {
	env, err := anypb.New(input)
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(struct {
		Type    string `json:"type"`
		TypeURL string `json:"type_url"`
		Payload []byte `json:"payload"`
	}{
		Type:    "order.fulfill",
		TypeURL: env.GetTypeUrl(),
		Payload: env.GetValue(),
	})
	if err != nil {
		return "", err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/submit", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("submit failed: status=%d body=%q", resp.StatusCode, msg)
	}
	var accepted struct {
		WorkflowID string `json:"WorkflowID"`
		Status     string `json:"Status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&accepted); err != nil {
		return "", err
	}
	return accepted.WorkflowID, nil
}
```

> 业务方拿到 `WorkflowID` 后应立即持久化，后续即可凭该 ID 查询进展或终态结果。

---

### 4.2 模式 B：进程内 Go API 动态编排复杂 DAG（灵活性示例）

当 Go 业务服务希望**按请求动态构造 DAG**，或需要主动取消（`Cancel`）及进程内直接调用能力时，直接初始化 `scheduler.NewPostgres(pool)` 与 `workflow.NewService(sched)` 即可提交。

下面以一个「订单履约与风控流水线」展示如何用一次 `Create` 调用组合**串行 + 扇出并行 + 容错降级（`ALL_SETTLED`）+ 多版本灰度路由 + 并发限流 + 超时兜底**：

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

```go
package orderflow

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"workflowmvp/workflow"
	"workflowmvp/workflow/scheduler"
)

type OrderRequest struct {
	OrderID string `json:"order_id"`
	UserID  string `json:"user_id"`
	VIP     bool   `json:"vip"`
}

func SubmitDynamicOrderDAG(ctx context.Context, pool *pgxpool.Pool, req OrderRequest) (string, error) {
	wf := workflow.NewService(scheduler.NewPostgres(pool))

	// Scheduler 透传任意 TypeURL + Data 字节，既可用标准 Protobuf（workflow.MarshalMessage），
	// 也可以用自定义 TypeURL 透传 JSON 等结构化字节。
	rawInput, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	fallbackBytes := []byte(`{"status":"degraded","reason":"workflow timeout"}`)

	priority := 10
	if req.VIP {
		priority = 100 // VIP 订单优先被空闲 Worker 领取
	}

	return wf.Create(ctx, workflow.CreateRequest{
		Type:           "order.pipeline",
		Version:        1,
		Priority:       priority,
		MaxConcurrency: 2, // 即使 3 个并行分支同时就绪，单工作流最多占用 2 个执行名额
		Timeout:        90 * time.Second,
		Input: workflow.ProtoEnvelope{
			TypeURL: "type.googleapis.com/order.OrderRequestJSON",
			Data:    rawInput,
		},
		Fallback: workflow.ProtoEnvelope{
			TypeURL: "type.googleapis.com/order.FallbackJSON",
			Data:    fallbackBytes,
		},
		ResultTaskKey: "dispatch", // 终态时将 dispatch 的输出写入工作流结果；留空则仅返回终态状态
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
	})
}
```

> **关于 `ALL_SETTLED` 的关键行为契约**：
> - 当某个步骤耗尽 `MaxAttempts` 最终失败时，**当且仅当**该步骤存在直接下游，且**所有**直接下游均声明 `JoinPolicyAllSettled` 时，工作流不会终止，而是释放并发名额并由下游接管；
> - 否则，该步骤最终失败会在同一事务内将整个工作流置为 `FAILED`，并立即取消其他所有未完成的兄弟步骤。

---

### 4.3 `CreateRequest` 与 `TaskDefinition` 字段约束速查

创建工作流在单个 PostgreSQL 事务中原子写入并执行无环校验，任一校验失败都会回滚整个 DAG：

| 层级 | 字段 | 约束与默认行为 |
| --- | --- | --- |
| `CreateRequest` | `Type` | 业务工作流类型标识，最长 64 字符 |
| `CreateRequest` | `Version` / `Priority` | 须在 PostgreSQL `int32` 范围内；`Priority` 越大越优先，默认 `0` |
| `CreateRequest` | `MaxConcurrency` | **必填**，须在 `1..2147483647` 之间，限制单工作流同时占用的执行槽位上限 |
| `CreateRequest` | `Timeout` | **必填**，须 `> 0`，以 PostgreSQL 时钟计算绝对截止时间 `deadline_at` |
| `CreateRequest` | `Input` | 工作流原始输入（`ProtoEnvelope`），每个步骤领取时原样透传 |
| `CreateRequest` | `Fallback` | 可选，工作流超时进入 `FAILED` 时自动写入工作流结果 |
| `CreateRequest` | `ResultTaskKey` | 可选，最长 128 字符；成功收尾时将该步骤的输出作为工作流终态输出 |
| `CreateRequest` | `Tasks` | **必填**，至少 1 个步骤，依赖边不得指向未知 `Key` 且整图不得有环 |
| `TaskDefinition` | `Key` | **必填**，非空、最长 128 字符、同工作流内唯一 |
| `TaskDefinition` | `Type` | **必填**，非空（去除空白后非空）、最长 64 字符，用于与 Worker 路由匹配 |
| `TaskDefinition` | `Version` | **必填**，须在 `1..2147483647` 之间，与 Worker 声明的 `TaskVersion` 精确匹配 |
| `TaskDefinition` | `DependsOn` | 直接前置步骤的 `Key` 列表；无依赖的根步骤入库即 `READY`，有依赖步骤入库为 `BLOCKED` |
| `TaskDefinition` | `JoinPolicy` | 留空默认 `ALL_SUCCEEDED`；可选 `ALL_SETTLED` |
| `TaskDefinition` | `Priority` | 须在 `int32` 范围内，默认 `0`（工作流内竞争名额时值越大越优先） |
| `TaskDefinition` | `MaxAttempts` | `<= 0` 默认 `3`，上限 `2147483647`；仅当步骤进入 `RUNNING` 或首报即结果时消耗尝试次数 |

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
      "type_url": "type.googleapis.com/demo.FormatOutput",
      "payload": "ChNbZ3JwYzpoZWxsby1hc3luY10="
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
      "type_url": "type.googleapis.com/demo.WorkflowFallback",
      "payload": "CgZGQUlMRUQSGGFzeW5jIGRlbW8gZGlkIG5vdCBjb21wbGV0ZQ=="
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

Go 轮询并解码 Protobuf 结果示例（参考 [cmd/demo/async-client/main.go](cmd/demo/async-client/main.go)）：

```go
package client

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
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
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/workflows/"+workflowID, nil)
		if err != nil {
			return QueryResponse{}, err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return QueryResponse{}, err
		}
		var cur QueryResponse
		decodeErr := json.NewDecoder(resp.Body).Decode(&cur)
		resp.Body.Close()

		if resp.StatusCode == http.StatusNotFound {
			return QueryResponse{}, fmt.Errorf("workflow %s not found", workflowID)
		}
		if resp.StatusCode != http.StatusOK || decodeErr != nil {
			return QueryResponse{}, fmt.Errorf("query status=%d err=%v", resp.StatusCode, decodeErr)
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
        "state_changed_at_unix_micro": 1796594402800000
      },
      {
        "name": "inventory",
        "status": "RUNNING",
        "depends_on": ["validate"],
        "join_policy": "ALL_SUCCEEDED",
        "state_changed_at_unix_micro": 1796594402100000
      },
      {
        "name": "validate",
        "status": "SUCCEEDED",
        "depends_on": [],
        "join_policy": "ALL_SUCCEEDED",
        "state_changed_at_unix_micro": 1796594401200000
      },
      {
        "name": "aggregate",
        "status": "BLOCKED",
        "depends_on": ["coupon", "inventory"],
        "join_policy": "ALL_SETTLED",
        "state_changed_at_unix_micro": 1796594400000000
      }
    ]
  }
  ```
- **字段与状态码约定**：
  - `steps` 按 `(created_at, task_key)` 稳定排序；无前置依赖的根步骤 `depends_on` 固定序列化为 `[]`（不会为 `null`），多依赖步骤的 `depends_on` 按步骤名升序排列。
  - 可用两趟遍历直接生成前端图库（React Flow / Dagre / Cytoscape / ECharts 等）所需的节点与有向边：每个 `step` 作为节点（`id = step.name`，按 `step.status` 着色、按 `step.join_policy` 标注汇聚规则、按 `step.message` 展示失败/取消原因）；对每个 `dep ∈ step.depends_on` 生成一条有向边 `dep -> step.name`。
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

### 5.5 通过进程内 Go API 查询步骤级实时进展与取消工作流

`workflow.Service` 提供以下接口（见 [workflow/service.go](workflow/service.go)）：
- `Get(ctx, id)`：返回工作流摘要（状态、`DeadlineAt`、`ErrorMessage`）。
- `GetResult(ctx, id)`：返回终态状态、输出 `ProtoEnvelope` 与 `ErrorMessage`。
- `Detail(ctx, id)`：在单次数据库快照内同时返回工作流摘要和**全部步骤的当前状态**（`BLOCKED` / `READY` / `WAITING` / `RUNNING` / `SUCCEEDED` / `FAILED` / `CANCELLED`）、有序直接前置依赖（`DependsOn`，根步骤为 `nil`）、汇聚策略（`JoinPolicy`）、步骤消息及最近一次状态变更时间（`StateChangedAtUnixMicro`），适合 DAG 可视化渲染、进度条展示和排障。HTTP 侧对应 `GET /v1/workflows/{id}/detail`。
- `Cancel(ctx, id)`：原子取消运行中的工作流及全部未完成步骤，返回 `(true, nil)`；若工作流已处于终态则返回 `(false, nil)`。

所有方法在遇到未知或已过期清理的工作流 ID 时，均统一返回 `workflow.ErrWorkflowNotFound`：

```go
package inspector

import (
	"context"
	"errors"
	"fmt"
	"time"

	"workflowmvp/workflow"
)

func InspectAndCancelIfNeeded(ctx context.Context, wf workflow.Service, workflowID string, cancelNow bool) error {
	detail, err := wf.Detail(ctx, workflowID)
	if errors.Is(err, workflow.ErrWorkflowNotFound) {
		return fmt.Errorf("workflow %s does not exist or has been pruned", workflowID)
	}
	if err != nil {
		return err
	}

	fmt.Printf("Workflow %s [%s] status=%s deadline=%s\n",
		detail.Info.ID, detail.Info.Type, detail.Info.Status, detail.Info.DeadlineAt.Format(time.RFC3339))
	for _, step := range detail.Steps {
		changedAt := time.UnixMicro(step.StateChangedAtUnixMicro).UTC().Format(time.RFC3339)
		fmt.Printf("  - step=%-12s status=%-10s policy=%-13s deps=%v changed_at=%s msg=%q\n",
			step.Name, step.Status, step.JoinPolicy, step.DependsOn, changedAt, step.Message)
	}

	if cancelNow && detail.Info.Status == workflow.Running {
		cancelled, err := wf.Cancel(ctx, workflowID)
		if err != nil {
			return err
		}
		fmt.Printf("Cancel requested: transitioned=%v\n", cancelled)
	}
	return nil
}
```

---

## 6. 开发与部署 Worker 服务

### 6.1 使用 Go Worker SDK 快速开发（推荐）

`workflow/worker` SDK 把拉取轮询、槽位并发控制、独立心跳协程、失联自熔断、同工作流兄弟取消与结果幂等重报全部封装在 `worker.Run` 中。业务只需关注三件事：

1. **解析输入与直接前置依赖**：`task.GetWorkflowInput()` 为工作流原始输入；`task.GetDependencies()[stepKey]` 为直接前置步骤的终态 `StepOutcome`（包含 `Status`、`Output`、`ErrorMessage`）。
2. **响应 `ctx.Done()`**：工作流取消、到期、兄弟失败、本地心跳连续 19 秒失联或进程收到停机信号时，`ctx` 会被立即取消，Handler 应尽快停止下游调用并返回。
3. **外部副作用做幂等**：遇到节点宕机或网络分区，步骤会在 20 秒后由其他 Worker 重试；对外写入（扣库存、发通知、写账单等）应以 `workflow_id + step_name + 业务操作标识` 作为幂等键。

完整 Worker 示例（展示普通步骤、多版本注册以及 `ALL_SETTLED` 容错汇聚步骤）：

```go
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/anypb"

	workerpb "workflowmvp/gen/workflow/worker"
	"workflowmvp/workflow/worker"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	conn, err := dialScheduler(
		os.Getenv("SCHEDULER_ADDR"), // 例如 "127.0.0.1:9090" 或 "scheduler.internal:9090"
		os.Getenv("WORKER_TLS_CERT"),
		os.Getenv("WORKER_TLS_KEY"),
		os.Getenv("SCHEDULER_TLS_CA"),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	// 单进程可注册多个 TaskType / TaskVersion，最多同时并发执行 slots 个任务
	err = worker.Run(ctx, workerpb.NewWorkerSchedulerClient(conn), 8,
		worker.Handler{TaskType: "order.validate", TaskVersion: 1, Execute: handleValidate},
		worker.Handler{TaskType: "order.pricing", TaskVersion: 2, Execute: handlePricingV2},
		worker.Handler{TaskType: "order.aggregate", TaskVersion: 1, Execute: handleAggregate},
	)
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func handleValidate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	// 1. 外部调用务必透传 ctx，并利用 WorkflowId + StepName 构造幂等键
	idempotencyKey := task.GetWorkflowId() + ":" + task.GetStepName()
	_ = idempotencyKey

	// 2. 读取工作流原始输入（标准 Protobuf 可用 task.GetWorkflowInput().UnmarshalTo(&msg)）
	raw := task.GetWorkflowInput().GetValue()
	if len(raw) == 0 {
		return nil, errors.New("empty order input")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	out, _ := json.Marshal(map[string]any{"valid": true})
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.ValidateOutJSON", Value: out}, nil
}

func handlePricingV2(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, _ := json.Marshal(map[string]any{"amount_cents": 19900, "engine": "v2"})
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.PricingOutJSON", Value: out}, nil
}

// ALL_SETTLED 汇聚步骤：上游某个分支失败时不会被中止，可检查每个前置步骤的终态决定如何降级
func handleAggregate(ctx context.Context, task *workerpb.AssignedTask) (*anypb.Any, error) {
	deps := task.GetDependencies()

	// 核心依赖必须成功
	if dep := deps["pricing"]; dep == nil || dep.GetStatus() != workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		return nil, fmt.Errorf("pricing branch failed: %s", dep.GetErrorMessage())
	}

	// 非核心依赖（coupon）允许降级
	couponApplied := false
	if c := deps["coupon"]; c != nil && c.GetStatus() == workerpb.CompletionStatus_COMPLETION_STATUS_SUCCEEDED {
		couponApplied = true
	} else if c != nil {
		log.Printf("workflow=%s coupon degraded: %s", task.GetWorkflowId(), c.GetErrorMessage())
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out, _ := json.Marshal(map[string]any{
		"pricing":        json.RawMessage(deps["pricing"].GetOutput().GetValue()),
		"coupon_applied": couponApplied,
	})
	return &anypb.Any{TypeUrl: "type.googleapis.com/order.AggregateOutJSON", Value: out}, nil
}

func dialScheduler(addr, certFile, keyFile, caFile string) (*grpc.ClientConn, error) {
	if certFile == "" && keyFile == "" && caFile == "" {
		// 仅限本机回环地址使用明文连接
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(caFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("invalid scheduler CA pem")
	}
	return grpc.NewClient(addr, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
		RootCAs:      pool,
	})))
}
```

> **提示**：
> - `worker.Run` 内部空拉轮询由所有空闲槽位共享一个探测令牌（空转间隔 20ms，请求复杂度为 `O(handlers)` 而非 `O(slots × handlers)`），且空拉在服务端是纯只读查询，不会写入 `worker_session`。
> - 单个 Handler 的 `Execute` 返回 `nil` error 即上报 `SUCCEEDED`，返回非 `nil` error 即上报 `FAILED`（其 `err.Error()` 写入失败原因）；SDK 会在暂态网络错误时原样重报直到收到确定回执。

---

### 6.2 非 Go 语言接入 Worker（原生 gRPC 协议契约）

如果业务 Worker 使用 Java、Python、Rust 等语言实现，可直接基于 [proto/workflow/worker/worker.proto](proto/workflow/worker/worker.proto) 生成客户端代码并实现以下 3 个 RPC：

| RPC 方法 | 调用时机与核心契约 |
| --- | --- |
| `PullTask(PullTaskRequest)` | 携带 `instance_id`、`task_type`、`task_version`（`> 0`）。有任务时返回 `AssignedTask`（含 `execution_id`、`workflow_input`、`workflow_remaining_ms`、`dependencies`）；无任务时返回空响应。领取后进入 `WAITING`，**20 秒内**须发心跳或直接上报结果，否则被回收且不消耗重试次数。 |
| `Heartbeat(HeartbeatRequest)` | 独立线程/协程**每秒**上报当前 `instance_id` 与全部在途 `active_execution_ids`（包括空闲时的空列表和等待 `ReportResult` 回执的执行）。首个心跳将步骤置为 `RUNNING` 并消耗 1 次尝试。服务端返回 `cancel_execution_ids`，客户端须立即取消对应执行。 |
| `ReportResult(CompleteRequest)` | 上报 `SUCCEEDED`（可附带 `output`，`error_message` 须为空）或 `FAILED`（`output` 须为空）。遇到暂态错误可原样重报：`OK` / `FailedPrecondition`（租约已失）表示可结束重试，`AlreadyExists` 表示同一执行曾接受过冲突结果。 |

自研非 Go Worker 必须遵守的安全边界：
1. **实例级失联防脑裂**：若连续 `< 20s`（推荐 `19s`）未收到覆盖在途执行的有效 `Heartbeat` 确认，立即取消本地全部在途任务，并**轮换生成新的 `instance_id`**，使旧会话彻底静默以便服务端按 20 秒门槛回收旧任务。
2. **工作流剩余时间限制**：结合 `workflow_remaining_ms` 为本地执行设置截止时间，超时即中止。

---

### 6.3 生产部署与安全配置

#### 1. 调度后端（`cmd/app`）环境变量

| 环境变量 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `DATABASE_URL` | **是** | — | PostgreSQL 连接串；启动前执行 5 秒 `Ping` 探活。未显式配置时默认 `pool_max_conns=max(16, 4*NumCPU)`、`statement_timeout=30s`、`lock_timeout=5s`、`idle_in_transaction_session_timeout=30s`。 |
| `HTTP_ADDR` | 否 | `:8080` | 业务 HTTP 监听地址（内置 `ReadHeaderTimeout=5s`、`ReadTimeout=30s`、`IdleTimeout=60s`）。 |
| `WORKER_GRPC_ADDR` | 否 | `127.0.0.1:9090` | Worker gRPC 监听地址；**非回环地址强制要求启用 mTLS**，否则拒绝启动。 |
| `WORKER_GRPC_TLS_CERT` | 跨主机必填 | — | Scheduler gRPC 服务端证书文件路径（PEM），其 SAN 须匹配 Worker 连接时使用的主机名或 IP。 |
| `WORKER_GRPC_TLS_KEY` | 跨主机必填 | — | Scheduler gRPC 服务端私钥文件路径（PEM）。 |
| `WORKER_GRPC_CLIENT_CA` | 跨主机必填 | — | 验证 Worker 客户端证书的专用 Worker CA 文件路径（PEM）。 |
| `WORKFLOW_RETENTION` | 否 | `168h`（7 天） | 终态工作流按 `completed_at` 级联清理的保留期；设为 `0` 关闭自动清理。 |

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

启动跨主机 Worker（以示例 Worker 为例，自研 Worker 同样加载三份证书文件）：

```bash
./pull-worker \
  -scheduler scheduler.example.internal:9090 \
  -slots 16 \
  -tls-cert /etc/workflow/tls/worker.pem \
  -tls-key /etc/workflow/tls/worker-key.pem \
  -tls-ca /etc/workflow/tls/scheduler-ca.pem
```

> **安全边界提示**：
> - **Worker gRPC**：受 `WORKER_GRPC_CLIENT_CA` 信任的任意客户端证书均可领取任意类型的就绪步骤，请使用**专用 Worker CA**，不要与泛用企业根 CA 混用。
> - **业务 HTTP**：`POST /v1/submit`、`GET /v1/workflows/{id}`、`GET /v1/workflows/{id}/detail`、`POST /v1/workflows/{id}/cancel` 和 `GET /v1/workers/{instance_id}` 面向可信调用方；跨信任边界暴露时，应在网关层增加身份认证、租户隔离和工作流归属校验（尤其需保护 `POST /v1/workflows/{id}/cancel` 写操作与运维观测接口）。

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

| 现象 | 常见原因 | 排查方向 |
| --- | --- | --- |
| 步骤长期停在 `READY`，无人执行 | Worker 未注册匹配的 `TaskType` + `TaskVersion`，或所有槽位已占满，或 `MaxConcurrency` 已达上限 | 用 `wf.Detail` 确认步骤状态；核对 `TaskDefinition.Type`/`Version` 与 Worker `Handler` 精确一致；检查 Worker 连接与日志。 |
| 调度后端或 Worker 跨主机启动报错 | 非回环地址未完整配置三项 TLS 文件，或证书 SAN 与连接地址不匹配 | 同时配置 Cert / Key / CA；确认服务端证书 SAN 包含 Worker 连接用的域名或 IP。 |
| 查询工作流返回 `404` / `ErrWorkflowNotFound` | `WorkflowID` 拼写错误，或工作流进入终态已超过 `WORKFLOW_RETENTION` 被维护循环清理 | 核对工作流 ID 与是否命中 `WORKFLOW_RETENTION` 清理周期。 |
| 某步骤失败后同工作流其他步骤突然收到 `ctx` 取消 | 该步骤耗尽 `MaxAttempts` 且下游未全部声明 `ALL_SETTLED`，触发工作流原子失败 | 这是预期防浪费行为；若希望非核心分支失败后继续执行，请将其下游步骤设为 `JoinPolicy: workflow.JoinPolicyAllSettled`。 |
| 业务接口偶发重复执行 | Worker 节点宕机、进程被杀或心跳失联超 20 秒，服务端自动回收并派发给其他 Worker 重试 | 属于 at-least-once 故障接管语义，确保 Handler 外部副作用幂等即可。 |
