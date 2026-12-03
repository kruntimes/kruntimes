# Session Operation 流式事件

## 背景

早期的 `ExecuteSessionOperation` 是 unary request。这适合短命令和原子文件 mutation，但 interactive
Runtime 的一次 operation 可能要经过多次 model request 和 tool call 才产生最终回答。在完整 operation
返回前，caller 无法得知 Session 是否仍在工作。

本设计为单个 Session operation 增加通用、有序的实时事件流。它不是 agent 专用 API：Runtime 可将它用于
  command output、progress reporting 或 interactive agent turn。旧 unary operation API 已移除。

## 目标

- 在 operation 运行时向 caller 提供 accepted、progress、output、terminal result 和 error event。
- 保留 owner runtimed 的 FIFO queue，以及既有 cancellation、authorization、assignment fencing 与
  operation timeout 语义。
- Runtime Server 与 runtimed port 保持私有；聚合 Session API 是唯一公开 data-plane endpoint。
- 使用同时适合 browser 和 CLI、并能使用 bearer authentication 的流式 transport。
- 限制每个 Runtime-emitted event 的大小，且不引入无界 event buffer。

## 首次交付的非目标

- Runtime Pod 丢失后的 durable event retention 或 replay。
- client disconnect 后的 durable operation replay。live operation 可以在 connection 关闭后继续，
但仍受其普通 timeout 与 Session lease 约束；disconnected client 没有 retained event cursor。
- Runtime 定义的 interactive user input 或 approval。双工流已经承载 `open`、`submit`、`cancel` 与
  `heartbeat` frame，但任意 Runtime-specific user input 仍是单独的 protocol extension。
- 将高频 event 写入 `Run.status`、Kubernetes Events 或 container logs。runtimed structured log 仍是
  audit path。

durable operation record、idempotent turn submission 和 cursor-based replay 继续由
[#36](https://github.com/kruntimes/kruntimes/issues/36) 跟踪。实时流刻意作为这些能力的兼容基础，不能过早
宣称已经解决 recovery semantics。

## API

Runtime gRPC contract 为每个 Session connection 暴露一条持久双工流：

```proto
rpc StreamSessionOperation(stream SessionOperationInput)
    returns (stream SessionOperationEvent);
```

client 的第一条 message 必须是 `open`，把流绑定到一个 Session assignment。后续 message 提交
operation、取消 active operation，或续租：

```proto
message SessionOperationInput {
  oneof input {
    SessionOperationOpen open = 1;
    SessionOperationRequest submit = 2;
    SessionOperationCancel cancel = 3;
    SessionOperationHeartbeat heartbeat = 4;
  }
}

message SessionOperationOpen { SessionIdentity identity = 1; }
message SessionOperationCancel { string operation_id = 1; }
message SessionOperationHeartbeat {}
```

`SessionOperationEvent` 具有每个 operation 严格递增的 sequence number、`operation_id` envelope，以及
`oneof` payload：

- `opened`：stream-level 确认事件，sequence 为 0，携带 server-observed lease timestamp；不暴露给公开
  WebSocket；
- `accepted`：owner runtimed 已将 operation admission 到 FIFO queue；
- `output`：command Runtime 的有界 `stdout` 或 `stderr` bytes；
- `progress`：Runtime 定义的有界 event（`text_delta`、`tool_call_started`、
  `tool_call_finished` 或 `status`），包括 typed kind、可选 tool identity 和 JSON payload；
- `completed`：适用时，command 的 terminal result；
- `failed`：terminal 的 gRPC-compatible code 与安全 message。

由 owner runtimed 而非 transport 分配 operation sequence 并持久化 event。它在跨 operation 复用的
per-Session stream 上转发 Runtime Server event，因此 cancel 与 heartbeat 不会拆掉通道。Runtime Server
在它发出的每个 event 上回显 submit 的 idempotency key 作为 `operation_id`。非 owner Runtime Pod 转发
整条双工流给 owner，而不是逐 operation 转发。

一条流同一时刻只承载一个 in-flight operation；terminal event 之前第二次 `submit` 是 protocol error。
queue rejection、timeout、cancellation 或 Runtime Server operation error 都是 terminal `failed` event，
流保持打开以处理下一个 operation。malformed frame、缺少 `open` 或非法 cancel 会终止流。

client 可以 attach 到一个已存在的 operation，而不是提交新 work。它发送带 operation 的 idempotency key、
`after_sequence`、且没有 operation payload 的 `submit`。owner runtimed 附着到该 operation 的 retained
journal，重放 cursor 之后的 retained event，然后继续跟随 live event。attach 绝不会 submit 到 Runtime
Server，也绝不会重新执行该 operation。terminal journal 只在配置的 retention 窗口内保留；TTL 或数量
清理之后，attach 会返回 `NotFound`。

聚合 Session API 通过只读 HTTP 提供 journal 历史。两个 endpoint 都使用指定 Run 的
`runs/session` `get` 权限。聚合 API 通过 Runtime Service 调用内部 `SessionHistory` gRPC 服务。
收到请求的 runtimed 校验 Run assignment 后读取持久化的 journal。

| 相对于 Session endpoint 的路径 | 返回内容 |
| --- | --- |
| `GET /operations?limit=16&pageToken=…` | 一页仍保留的 Operation，包含列出时的最后事件序号。 |
| `GET /operations/events?operationID=…&afterSequence=…&throughSequence=…` | 一页序号大于下界且不超过上界的事件。 |

可以将列出时的 `lastSequence` 作为 `throughSequence`，给仍在运行的 Operation 固定回放上界。
`krt session attach --history=all` 在读取新输入前调用这两个 endpoint。Session WebSocket 提供实时执行。

```text
wss://<kubernetes-api>/apis/sessions.kruntimes.io/v1alpha1/namespaces/{namespace}/runs/{name}/session
Upgrade: websocket
```

WebSocket JSON protocol 不变：`send`、`cancel`、`heartbeat` frame 会被翻译成对应的 gRPC input frame。
打开 WebSocket 会打开一条 gRPC stream 并发送 `open`；dataplane 等到 `opened` 后再处理后续 frame。
这取代了原先每 operation dial 与每 connection 调用 lease RPC 的行为。lease 续租使用 `heartbeat`
input frame；stream 的 `open` 记录初始的 server-observed heartbeat。

heartbeat frame 不携带 client timestamp。owner 更新自己的 server-observed lease state，并把 frame 转发给
Runtime Server，由后者记录自己的 timestamp。heartbeat 与 operation activity 相互独立：idle Session 只有在
heartbeat 持续到达时才存活，长时间 operation 本身不会续租。

cancellation 按 operation 生效。`cancel` frame 标识 active operation；owner 只取消该 operation，流仍可用，
operation 以 `failed` event 结束。operation timeout 和 caller cancellation 会以 cancel frame 传播到
Runtime Server，以保持共享 Session stream 健康。

HTTP representation 使用小写 protocol value：output 的 `stream` 为 `stdout` 或 `stderr`；progress 的
`kind` 为 `status`、`text_delta`、`tool_call_started` 或 `tool_call_finished`。二进制 `data` field 使用标准
JSON base64 string。

## SDK Session connection

SDK 是 agent sandbox API，而不是 HTTP transport wrapper。Go 与 Python 都只暴露一套 Session
connection model：

```text
Runtime.AcquireSandbox (create Session Run) -> assigned Runtime Pod
-> Sandbox.OpenSession -> Send / Receive / Cancel -> Session.Close
-> Sandbox.Release (stop/delete Session Run)
```

`Sandbox` 是 SDK object，它的唯一 Session 由一个 session-mode Run 表示。`AcquireSandbox` 创建
该 Run，并在成功完成 scheduling 与 registration 后才返回 active Sandbox。此版本每个 Sandbox 只支持
一个 Session。

capacity 在 `AcquireSandbox` 创建 Run 并由 scheduler 分配给 Runtime Pod 时原子地获得。`OpenSession`
只会打开到该 Ready Session 的 streaming connection，不会创建 Run 或改变 capacity。

公开的 data-plane vocabulary 与 transport 无关：

| 操作 | 含义 |
| --- | --- |
| `Send` | 提交一个 Session operation 并返回其 operation ID |
| `Receive` | 接收下一个有序 event，其中包含 operation ID |
| `Cancel` | 请求取消一个已提交 operation |
| `Session.Close` | 只关闭 streaming connection |
| `ReleaseSandbox` | 停止 Session、等待 cleanup，然后删除其 Session Run |
| `RunCommand` / `run_command` | 打开 connection、带增量输出执行一条 command，然后关闭 connection |
| `WriteFile` / `write_file` 及其他 file helper | 打开 connection、提交一次 file mutation，然后关闭 connection |

SDK 不暴露 `Stream`、`Attach`、`StreamWebSocket`、NDJSON 或 WebSocket 名称。其内部维护一个持久、
已认证的双向 WebSocket connection。client message 携带 operation request 或 cancellation；server
message 携带有序的 `SessionOperationEvent` 及 operation ID。upgrade 后的 API error 会转换为 typed
SDK transport error，而不是普通 event。

command 与 file helper 是上述 connection operation 之上的薄层。每个 helper 通过 `OpenSession` 打开
自己的 connection、用 `Send` 只提交一个 operation、消费有序 event，并且只关闭该 connection。helper
绝不 release Session Run，绝不在 transport 结果不确定后 replay operation，并让 operation failure、
caller cancellation 与 transport failure 保持为可区分的 typed error。interactive 的多 operation 工作
继续使用显式的 `Send`/`Receive`/`Cancel` connection。

由 Kubernetes REST configuration 构造的 SDK 会把 Session WebSocket 建立到 Kubernetes 聚合 Session
API：`/apis/sessions.kruntimes.io/v1alpha1/namespaces/{namespace}/runs/{name}/session`，并在 upgrade
时使用其中的 TLS CA bundle、可选的 client certificate/key 以及 Kubernetes REST 认证 wrapper
（包括轮换的 token file 和 exec credential）。SDK 不读取 `Run.status.endpoint`，也不使用
Console 或 Runtime Pod port-forward。WebSocket upgrade 由 SDK 内部管理；仅有 HTTP
`RoundTripper` 无法完成 WebSocket upgrade，因此 SDK 不暴露单独的自定义 transport hook。

首个版本不会在 transport failure 后自动 retry 或 replay operation；此时 operation outcome 未知，caller
可以在 Session lease 到期前打开新 connection 并读取 Session state。durable operation replay 不属于该
live-connection contract。

## Lifecycle、cancellation 与边界

kube-apiserver 认证 caller，并授权目标 Session Run 的
`sessions.kruntimes.io/runs/session` `get` 权限。`Cancel`、Run extension API shutdown、Immediate
Session termination 和 effective operation timeout 会取消 active Runtime Server operation 并释放 queue entry。
关闭 SDK Session connection 会关闭双工 operation stream。当前版本还会取消 active operation 并释放其
queue entry；它不会 release Session capacity，也不会绕过 Session lease。owner runtimed 继续强制
operation timeout 与 Session lease。`Drain` 允许已 admission 的 operation 完成，并像现在一样拒绝新的
operation。未来版本可能改为只 detach event consumer 而不取消已 admission 的 work。

runtimed 限制每个 Runtime-emitted event，并直接转发 event，而不累计无界 response buffer。超限或 malformed
event 会以 resource-limit failure 结束 operation。Runtime 提供的 progress 不能包含 credential、command stdin
或无界 tool output。已有 response-size limit 继续约束 terminal command result 和每条 API JSON line。

## 兼容性与 rollout

这是 breaking 的 Runtime gRPC 变更：`StreamSessionOperation` 现在是双工流，所有 Runtime Server 都必须实现
新的 input frame 与 `opened` event。built-in Runtime image 与 runtimed 一起更新；custom Runtime Server 必须
基于新 contract 重新构建。公开的 Session WebSocket 与 SDK API 不变。原先文档中的 unary
`RenewSessionLease` RPC 已移除；lease 续租由 `heartbeat` frame 承载。

Go 与 Python Session SDK 暴露 `AcquireSandbox`、`OpenSession`、`Send`、`Receive`、`Cancel`、
`Session.Close` 与 `Sandbox.Release`，而不是 transport-specific streaming helper；此外还在这套
connection 之上提供一次性的 `RunCommand` 与 file helper。Console 为 agent turn 打开
Session connection 并逐步渲染 event。
