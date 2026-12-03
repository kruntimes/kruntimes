# Session Operation Streaming

## Context

Session operations are public only through the persistent WebSocket. Each
`send` frame is backed by the private streaming RPC below; unary and NDJSON
operation endpoints have been removed.

This design adds a generic, ordered live event stream for one Session operation.
It is not an agent-specific API: Runtimes may use it for command output,
progress reporting, or interactive agent turns.

## Goals

- Let a caller receive accepted, progress, output, terminal-result, and error
  events as an operation runs.
- Preserve the owner runtimed's FIFO queue and existing cancellation,
  authorization, assignment fencing, and operation timeout semantics.
- Keep Runtime Server and runtimed ports private; the aggregated Session API is
  the only public data-plane endpoint.
- Use browser- and CLI-friendly streaming transports that work with bearer
  authentication.
- Bound every Runtime-emitted event without introducing an unbounded event
  buffer.

## Non-goals for the first delivery

- Durable event retention or replay after a Runtime Pod is lost.
- Durable operation replay after a client disconnect. A live operation may
  continue after its connection closes, subject to its ordinary timeout and the
  Session lease, but the disconnected client has no retained event cursor.
- Runtime-defined interactive input or approval. The duplex stream carries
  `open`, `submit`, `cancel`, and `heartbeat` frames, but arbitrary
  Runtime-specific user input remains a separate protocol extension.
- Persisting high-frequency events in `Run.status`, Kubernetes Events, or
  container logs. Runtimed structured logs remain the audit path.

Durable operation records, idempotent turn submission, and cursor-based replay
remain tracked by [#36](https://github.com/kruntimes/kruntimes/issues/36). The
live stream is deliberately a compatible foundation for those additions rather
than claiming to solve recovery semantics prematurely.

## API

The Runtime gRPC contract exposes one persistent duplex stream per Session
connection:

```proto
rpc StreamSessionOperation(stream SessionOperationInput)
    returns (stream SessionOperationEvent);
```

The first client message must be `open`, which binds the stream to one Session
assignment. Later messages submit an operation, cancel the active operation, or
renew the lease:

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

`SessionOperationEvent` carries a per-operation strictly increasing sequence
number, an `operation_id` envelope, and a `oneof` payload:

- `opened`: stream-level confirmation with sequence zero and the
  server-observed lease timestamp; it is not exposed on the public WebSocket;
- `accepted`: the owner runtimed admitted the operation to its FIFO queue;
- `output`: bounded `stdout` or `stderr` bytes for a command Runtime;
- `progress`: a Runtime-defined, bounded event (`text_delta`,
  `tool_call_started`, `tool_call_finished`, or `status`), with a typed kind,
  optional tool identity, and JSON payload;
- `completed`: the same bounded `SessionCommandResult` returned by the terminal
  command result, when applicable;
- `failed`: a terminal gRPC-compatible code and safe message.

The owner runtimed—not the transport—assigns operation sequences and persists
events. It forwards Runtime Server events on a per-Session stream that is reused
across operations, so cancellation and heartbeats do not tear down the channel.
The Runtime Server echoes the submitted idempotency key as `operation_id` on
every event it emits. A non-owner Runtime Pod forwards the complete duplex
stream to the owner rather than forwarding each operation separately.

A stream carries one in-flight operation at a time; a second `submit` before the
terminal event is a protocol error. A queue rejection, timeout, cancellation, or
Runtime Server operation error is a terminal `failed` event and leaves the
stream open for the next operation. Malformed frames, a missing `open`, or an
invalid cancel terminate the stream.

A client can attach to an existing operation instead of submitting new work. It
sends `submit` with the operation's idempotency key, `after_sequence`, and no
operation payload. The owner runtimed attaches to the operation's retained
journal, replays retained events strictly after the cursor, and then follows
live events. Attaching never submits to the Runtime Server and never re-executes
the operation. Terminal journals are retained only for the configured retention
window. After TTL or count pruning, attaching returns `NotFound`.

The aggregated Session API also serves journal history over read-only HTTP. Both
routes use the named Run's `runs/session` `get` permission. The API calls the
internal `SessionHistory` gRPC service on the Runtime Service. The receiving
runtimed validates the Run assignment and reads the persisted journal directly.

| Route relative to the Session endpoint | Result |
| --- | --- |
| `GET /operations?limit=16&pageToken=…` | One page of retained operations with the last event sequence seen in the listing. |
| `GET /operations/events?operationID=…&afterSequence=…&throughSequence=…` | One page of events after the lower bound and through the upper bound. |

Use the listing's `lastSequence` as `throughSequence` to keep replay bounded
while an operation continues. `krt session attach --history=all` uses these
routes before reading new input. The Session WebSocket serves live execution.

```text
wss://<kubernetes-api>/apis/sessions.kruntimes.io/v1alpha1/namespaces/{namespace}/runs/{name}/session
Upgrade: websocket
```

The WebSocket JSON protocol is unchanged: `send`, `cancel`, and `heartbeat`
frames are translated to the corresponding gRPC input frames. Opening the
WebSocket opens one gRPC stream and sends `open`; the dataplane waits for
`opened` before processing further frames. This replaces the former per-
operation dial and per-connection lease RPC. Lease renewal uses the `heartbeat`
input frame; the stream `open` records the initial server-observed heartbeat.

A heartbeat frame carries no client timestamp. The owner updates its
server-observed lease state and forwards the frame to the Runtime Server, which
records its own timestamp. Heartbeats are independent of operation activity: an
idle Session stays alive only while heartbeats arrive, and a long-running
operation does not renew the lease by itself.

Cancellation is per operation. The `cancel` frame identifies the active
operation; the owner cancels only that operation, the stream remains usable, and
the operation ends with a `failed` event. Operation timeout and caller
cancellation are propagated to the Runtime Server as a cancel frame so the
shared Session stream stays healthy.

The HTTP representation uses lower-case protocol values: output `stream` is
`stdout` or `stderr`; progress `kind` is `status`, `text_delta`,
`tool_call_started`, or `tool_call_finished`. Binary `data` fields are standard
JSON base64 strings.

## SDK session connection

The SDK is an agent-sandbox API, not an HTTP transport wrapper. It exposes one
Session connection model in both Go and Python:

```text
Runtime.AcquireSandbox (create Session Run) -> assigned Runtime Pod
-> Sandbox.OpenSession -> Send / Receive / Cancel -> Session.Close
-> Sandbox.Release (stop/delete Session Run)
```

`Sandbox` is the SDK object and its one Session is represented by one
session-mode Run. `AcquireSandbox` creates that Run and waits for successful
scheduling plus registration before returning an active Sandbox. A Sandbox
supports exactly one Session in this version.

Capacity is acquired atomically when `AcquireSandbox` creates the Run and the
scheduler assigns it to a Runtime Pod. `OpenSession` only opens a streaming
connection to that ready Session; it never creates a Run or changes capacity.

The public data-plane vocabulary is transport-independent:

| Operation | Meaning |
| --- | --- |
| `Send` | submit one Session operation and return its operation ID |
| `Receive` | receive the next ordered event, including its operation ID |
| `Cancel` | request cancellation of one submitted operation |
| `Session.Close` | close only the streaming connection |
| `ReleaseSandbox` | stop the Session, wait for cleanup, then delete its Session Run |
| `RunCommand` / `run_command` | open a connection, execute one command with incremental output, and close the connection |
| `WriteFile` / `write_file` and the other file helpers | open a connection, submit one file mutation, and close the connection |

The SDK does not expose `Stream`, `Attach`, `StreamWebSocket`, NDJSON, or
WebSocket names. Internally it maintains a persistent, authenticated,
bidirectional WebSocket connection. Client messages carry an operation request
or cancellation; server messages carry the ordered `SessionOperationEvent` and
its operation ID. An aggregated API error after upgrade is surfaced as a typed SDK
transport error rather than as an event.

The command and file helpers are a thin layer over those connection operations.
Each helper opens its own connection through `OpenSession`, submits exactly one
operation with `Send`, consumes the ordered events, and closes only that
connection. A helper never releases the Session Run, never replays an operation
after an uncertain transport outcome, and keeps an operation failure, a caller
cancellation, and a transport failure distinguishable as typed errors.
Interactive multi-operation work keeps the explicit `Send`/`Receive`/`Cancel`
connection.

SDK constructors derived from a Kubernetes REST configuration open the Session
WebSocket against the Kubernetes aggregated Session API at
`/apis/sessions.kruntimes.io/v1alpha1/namespaces/{namespace}/runs/{name}/session`,
using its TLS CA bundle, optional client certificate/key, and Kubernetes REST
authentication wrappers (including rotating token files and exec credentials)
for the upgrade. The SDK does not read `Run.status.endpoint` and does not use
Console or Runtime Pod port-forwards. It manages the WebSocket upgrade
internally; an HTTP `RoundTripper` alone cannot upgrade a WebSocket, so the SDK
does not expose a separate custom transport hook.

The first version does not automatically retry or replay an operation after a
transport failure. The operation outcome is then unknown; the caller may open a
new connection before the Session lease expires and inspect Session state.
Durable operation replay is separate from this live-connection contract.

## Lifecycle, cancellation, and bounds

kube-apiserver authenticates the caller and authorizes `get` on
`sessions.kruntimes.io/runs/session` for the target Session Run. `Cancel`,
Run extension API shutdown, immediate Session termination, and the
effective operation timeout cancel an active Runtime Server operation and free
the queue entry. Closing the SDK Session connection closes the duplex operation
stream. In this version it also cancels the active operation and releases its
queue entry; it does not release Session capacity or bypass the Session lease.
The owner runtimed continues to enforce the operation timeout and Session lease.
A future version may detach the event consumer without cancelling admitted work.
`Drain` accepts an already admitted operation and rejects new ones as it does
today.

Runtimed limits each Runtime-emitted event. It forwards events directly rather
than accumulating an unbounded response buffer. An over-limit or malformed
event terminates the operation with a resource-limit failure. Runtime-provided
progress must not contain credentials, command stdin, or unbounded tool output.
The existing response-size limit continues to apply to terminal command
results and each API JSON line.

## Compatibility and rollout

This is a breaking Runtime gRPC change: `StreamSessionOperation` is now a
duplex stream, and every Runtime Server must implement the new input frames and
the `opened` event. Built-in Runtime images are updated together with runtimed;
a custom Runtime Server must be rebuilt against the new contract. The public
Session WebSocket and SDK APIs are unchanged. The previously documented unary
`RenewSessionLease` RPC was removed; lease renewal is carried by `heartbeat`
frames.

The Go and Python Session SDKs expose `AcquireSandbox`, `OpenSession`, `Send`,
`Receive`, `Cancel`, `Session.Close`, and `Sandbox.Release` rather than
transport-specific streaming helpers, plus one-shot `RunCommand` and file
helpers layered on them. Console proxies the browser Session connection for
agent turns and renders events incrementally.
