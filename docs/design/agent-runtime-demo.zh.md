# Pi Agent Runtime Demo

状态：**Demo；不是 built-in Runtime contract**

## 状态

Pi Agent Runtime 是 [`demo/pi-agent-runtime`](../../demo/pi-agent-runtime/README.md)
中的 **demo Runtime**。它不是 built-in Runtime contract，也不做兼容性承诺。它使用
[#33](https://github.com/kruntimes/kruntimes/issues/33) 跟踪的 additive、runtime-neutral 的
`RegisterSessionRequest.metadata` contract，并建立在
[Agent Sandbox 的 Session Mode](session-mode.md) 与
[Session Operation 流式事件](session-operation-streaming.md) 之上。

## 目标

展示一个 warm Runtime pool 可以把多种不同的 agent 当作数据来服务：调用方通过公开的 Run
annotation 提供 agent 的 system prompt，Runtime 在该 Session Run 的生命周期内把每个 turn 转发给
一个 Pi SDK session。因此单个 Runtime image 就能服务所有由 prompt 定义的 agent，而无需重新构建。

该 demo 不能让 kruntimes 本身变成 agent framework，不能让调用方添加 tools、MCP servers、network
targets 或 credentials，也不能声称 model-generated text 运行在 sandbox 中。

## Session API

Runtime 实现 `SessionRuntime` 扩展。`RegisterSession` 注册一个 Session Run。双向
`StreamSessionOperation` 通过 `open`/`opened` 将连接绑定到该 assignment，之后处理
`submit`、`cancel` 和 `heartbeat` 帧。
该 Runtime 不支持 `ReadSessionFile` 与 `ListSessionFiles`，调用会以 `PERMISSION_DENIED` 失败；
agent 没有 file API。

一个 turn 使用固定 command envelope：

```json
{
  "command": {
    "argv": ["kruntime-agent", "message"],
    "stdin": "<UTF-8 消息的 base64 编码>"
  }
}
```

Runtime 将 stdin 作为非空 UTF-8 文本读取，上限为 32 KiB。调用方未提供 idempotency key 时，
Session API 会生成 operation ID。owner runtimed 在 FIFO
admission 后添加 `accepted` 事件，并串行化 turns，因此一个 Session Run 仍然是公开的 identity、
authorization、workspace、lease、cancellation 与 cleanup 单位。Runtime 在进度和终态事件中回传
提交时的 operation ID。成功时发出 `completed`，exit code 为 `0`，并在 `stdout` 中返回有界的
JSON `AgentTurn`：

```json
{
  "operationID": "...",
  "text": "<final assistant text>",
  "events": [{"type": "...", "timestamp": "..."}]
}
```

Runtime 会拒绝 `shell`、其它任何 argv form、per-command environment override、working-directory
override，以及所有 file operation。错误通过 stream 返回，且绝不包含 credentials。

## 调用方提供的 system prompt

每个 Run 通过公开 metadata 携带自己的 agent definition：

```yaml
metadata:
  annotations:
    kruntimes.io/system-prompt: |
      You are a concise issue-triage assistant. You cannot call GitHub or any
      other tool, so reason only over the text the caller sends.
```

contract 如下：

- key 是 `kruntimes.io/system-prompt`。value 是 UTF-8 text，会 trim，最大 64 KiB；Runtime 在
  registration 期间拒绝超限的 value。
- runtimed 已经把每个 Run annotation 复制到 `RegisterSessionRequest.metadata`。Runtime 只读取自己的
  key，并忽略未知 key。不需要增加 Run API 字段，也不需要修改 extension API endpoint。
- prompt 在首次 registration 时被 pin，并保持到该 Session 的生命周期结束。同一 identity 用不同
  prompt 重新 register 会以 `FAILED_PRECONDITION` 失败；用相同 prompt 重新 register 是 idempotent
  的。Run 进入 `Ready` 后再修改 annotation 不会生效，因此应在创建 Run 时原子地设置，而不是先创建
  再 patch。
- annotation 缺失或为空时，使用 Runtime 的 `KRUNTIME_DEFAULT_SYSTEM_PROMPT` environment variable，
  再退回到 built-in default prompt。default 属于 image configuration，不是调用方输入。
- annotation 是公开 Run metadata，绝不是 secret channel。任何能读 Run 的人都能读到 prompt，
  runtimed 也会一并复制无关 annotation，例如 `kubectl.kubernetes.io/last-applied-configuration`。
  不要在 annotation 中放 credentials；prompt 较大时应使用 `kubectl apply --server-side`，避免
  client-side `last-applied` metadata 膨胀。

## Agent engine 与状态

Runtime 通过一个很薄的 `AgentEngine` adapter 封装 [Pi SDK](https://pi.dev/docs/latest/sdk)。
adapter 在第一个 turn 时按 Run UID 创建一个 Pi session，并在后续 turns 复用。创建 session 时使用
pinned system prompt 与显式空 tool list，因此 built-in file、shell、edit、search 与 network tools
都不可用，restore 的 transcript 也无法重新启用它们。

model 选择与 provider credential 属于 Runtime Pod 配置：`KRUNTIME_PI_MODEL` 选择
`provider/model`，Pi SDK 解析对应 provider 的 credential environment variable。这两个值都不会出现
在 `Run.spec`、command stdin、prompt 或 Runtime logs 中。

Pi 会话保存在 Runtime 内存中，生命周期与 Session 一致。在 journal 保留期内，调用方可以复用相同
idempotency key 提交同一个 operation，由 runtimed 的 journal 去重。新的 operation ID 会开始新一轮，
即使与此前的文本相同。Runtime stdout 输出以 Run UID 和 operation ID 为 key 的结构化 JSON 审计记录，
可通过普通 Run log path 获取。

另一个 SDK 可以实现相同的 local adapter，而无需修改 Run、extension API、runtimed 或
`SessionRuntime` protobuf。

## 安全边界

该 demo 刻意反转了之前示例中"调用方不能提供 prompt"的立场。Runtime 现在是 prompt passthrough：
调用方选择 agent 的行为，但这个选择是 text，而不是 capability。

- **Tools 仍由 administrator 控制。** 调用方不能添加 tools、MCP servers、network targets 或
  command shape。该 demo 固定的 tool set 为空；如果某个 deployment 需要添加 tools，它必须在
  Runtime image 中完成，并由 admin 承担相应权限。
- **Credentials 只留在 Pod 中。** provider credential 只通过专用 `envFrom` Secret 注入。由于 agent
  没有 tools 且 Runtime 拒绝 shell 与 file operation，调用方无法通过 turn 读取 credential。
- **Prompt 是公开的，不是 secret。** 任何能读 Run 的人，以及每个收到其 registration metadata 的
  Runtime，都能看到该 annotation。不要在 prompt 中放 credentials 或私有数据。
- **没有 sandbox。** Pi 只运行 model-generated text；该 trusted-workload demo 不是面向不可信调用方
  的隔离边界。prompt injection 仅由空 tool set 约束，而不是由安全边界约束。
- **Session 隔离来自 runtimed。** runtimed 的 exclusive session claim 会把一个 Session Run fence 到
  一个 assigned Runtime Pod 与一个 owner runtimed，这也是这里唯一的 cross-session isolation 保证。
  该 demo 设置 `capacity.resources.runs: "1"`，因此一个活跃 Session 独占一个 Pod；如果 Runtime
  配置了更多 Run slot，一个 Pod 可能承载并发 Sessions，它们之间没有额外隔离。

Runtime Pod template 仍负责 image pinning、ServiceAccount、resource limits、security context，以及
到 model provider 的 NetworkPolicy egress 等部署期事项。

## 实时进度

每轮发送生成状态和分批的 UTF-8 `text_delta` 进度事件。调用方可在该轮完成前收到首段文本。
runtimed 为事件分配序号，写入 journal 后再转发。Runtime 将流式文本限制在 32 KiB，将终态 JSON
限制在 6 KiB，以适配 journal 的容量。流中只包含面向用户的回复，Pi 推理内容和 provider
诊断信息留在 Runtime 内部。该 demo 的 tool list 为空。

取消帧会中止对应的 Pi 请求。Runtime 等该轮退出后发出失败事件，随后同一连接可以提交下一轮。
关闭 Runtime 流也会中止该连接上正在执行的轮次。
