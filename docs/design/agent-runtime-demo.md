# Pi Agent Runtime Demo

Status: **Demo; not a built-in Runtime contract**

## Status

The Pi Agent Runtime is a **demo Runtime** in
[`demo/pi-agent-runtime`](../../demo/pi-agent-runtime/README.md). It is not a
built-in Runtime contract and makes no compatibility promise. It uses the
additive, runtime-neutral `RegisterSessionRequest.metadata` contract tracked in
[#33](https://github.com/kruntimes/kruntimes/issues/33), and builds on
[Session Mode for Agent Sandboxes](session-mode.md) and
[Session Operation Streaming](session-operation-streaming.md).

## Goal

Show that one warm Runtime pool can serve many different agents as data: the
caller supplies the agent's system prompt through a public Run annotation, and
the Runtime forwards every turn to a Pi SDK session for the lifetime of the
Session Run. A single Runtime image therefore serves every prompt-defined agent
without being rebuilt.

The demo must not turn kruntimes into an agent framework, let callers add tools,
MCP servers, network targets, or credentials, or claim that model-generated text
is sandboxed.

## Session API

The Runtime implements the `SessionRuntime` extension. `RegisterSession`
registers one Session Run. The duplex `StreamSessionOperation` binds the
connection to that assignment with `open`/`opened`, then handles `submit`,
`cancel`, and `heartbeat` frames.
`ReadSessionFile` and `ListSessionFiles` are not supported by this Runtime and
fail with `PERMISSION_DENIED`; the agent has no file API.

A turn uses one fixed command envelope:

```json
{
  "command": {
    "argv": ["kruntime-agent", "message"],
    "stdin": "<base64 of the UTF-8 message>"
  }
}
```

The Runtime reads stdin as non-empty UTF-8 text, up to 32 KiB. The Session API
generates an operation ID when the caller leaves the idempotency key empty.
The owner runtimed adds the `accepted` event after FIFO admission
and serializes turns, so one Session Run remains the public unit of identity,
authorization, workspace, lease, cancellation, and cleanup. The Runtime echoes
the submitted operation ID on every progress and terminal event. A successful
turn emits `completed` with exit code `0` and a bounded JSON `AgentTurn` in
`stdout`:

```json
{
  "operationID": "...",
  "text": "<final assistant text>",
  "events": [{"type": "...", "timestamp": "..."}]
}
```

The Runtime rejects `shell`, every other argv form, per-command environment
overrides, a working-directory override, and all file operations. Errors are
reported on the stream and never contain credentials.

## Caller-supplied system prompt

Each Run carries its agent definition as public metadata:

```yaml
metadata:
  annotations:
    kruntimes.io/system-prompt: |
      You are a concise issue-triage assistant. You cannot call GitHub or any
      other tool, so reason only over the text the caller sends.
```

The contract is:

- The key is `kruntimes.io/system-prompt`. The value is UTF-8 text, trimmed, and
  at most 64 KiB; the Runtime rejects an oversized value during registration.
- runtimed already copies every Run annotation into
  `RegisterSessionRequest.metadata`. The Runtime reads only its own key and
  ignores unknown keys. No Run API field or extension API endpoint changes.
- The prompt is pinned at first registration and lives for the Session's
  lifetime. Re-registering the same identity with a different prompt fails with
  `FAILED_PRECONDITION`; re-registering with the same prompt is idempotent.
  Changing the annotation after the Run is `Ready` has no effect, so set it
  atomically when creating the Run instead of creating and then patching it.
- An absent or empty annotation selects the Runtime's
  `KRUNTIME_DEFAULT_SYSTEM_PROMPT` environment variable, then a built-in default
  prompt. The default is image configuration, not caller input.
- Annotations are public Run metadata, never a secret channel. Anyone who can
  read the Run can read the prompt, and runtimed copies unrelated annotations
  as well, including `kubectl.kubernetes.io/last-applied-configuration`. Never
  put credentials in an annotation, and use `kubectl apply --server-side` for a
  large prompt so client-side `last-applied` metadata does not balloon.

## Agent engine and state

The Runtime wraps the [Pi SDK](https://pi.dev/docs/latest/sdk) in a small
`AgentEngine` adapter. The adapter creates one Pi session per Run UID on the
first turn and reuses it for later turns. It creates that session with the
pinned system prompt and an explicit empty tool list, so built-in file, shell,
edit, search, and network tools are unavailable and a restored transcript cannot
re-enable them.

Model selection and the provider credential are Runtime Pod configuration:
`KRUNTIME_PI_MODEL` selects a `provider/model`, and the Pi SDK resolves the
provider's credential environment variable. Neither value appears in
`Run.spec`, command stdin, the prompt, or Runtime logs.

The Pi conversation lives in the Runtime's memory for the Session lifetime.
Runtimed's operation journal handles deduplication when a caller resubmits
the same operation with the same idempotency key within its retention window.
A new operation ID starts a new turn even if the text matches an earlier turn.
Runtime stdout emits structured JSON audit records keyed by Run UID and
operation ID, available through the normal Run log path.

Another SDK can implement the same local adapter without changing a Run, the
extension API, runtimed, or the `SessionRuntime` protobuf.

## Security boundary

This demo deliberately reverses the previous example's stance that callers
cannot provide prompts. The Runtime is now a prompt passthrough: the caller
chooses the agent's behavior, but that choice is text, not a capability.

- **Tools stay administrator-controlled.** Callers cannot add tools, MCP
  servers, network targets, or command shapes. This demo's fixed tool set is
  empty; a deployment that adds tools does so in the Runtime image and owns
  their authority.
- **Credentials stay in the Pod.** The provider credential is injected only
  through a dedicated `envFrom` Secret. Because the agent has no tools and the
  Runtime rejects shell and file operations, a caller cannot read the credential
  through a turn.
- **Prompts are public, not secret.** The annotation is visible to anyone who
  can read the Run and to every Runtime that receives its registration metadata.
  Do not put credentials or private data in a prompt.
- **There is no sandbox.** Pi runs model-generated text; this trusted-workload
  demo is not an isolation boundary for untrusted callers. Prompt injection is
  constrained only by the empty tool set, not by a security boundary.
- **Session isolation comes from runtimed.** runtimed's exclusive session claim
  fences a Session Run to one assigned Runtime Pod and one owner runtimed, and
  that claim is the only cross-session isolation guarantee here. The demo sets
  `capacity.resources.runs: "1"` so one active Session owns a Pod; a Runtime
  configured with more Run slots can host concurrent Sessions in one Pod without
  additional isolation between them.

The Runtime Pod template keeps image pinning, ServiceAccount, resource limits,
security context, and NetworkPolicy egress to the model provider as
deployment-time concerns.

## Live progress

Each turn emits a generation status and batched UTF-8 `text_delta` progress
events. The first delta is available before the turn completes. Runtimed assigns
sequence numbers and journals these events before forwarding them. The Runtime
limits streamed text to 32 KiB and terminal JSON to 6 KiB to fit the journal.
The stream carries user-visible replies. Pi reasoning and provider diagnostics
stay out of the events. This demo has an empty tool list.

A cancel frame aborts the matching Pi request. The Runtime waits for the turn
to settle before emitting the terminal failure and accepting another turn on
that connection. Closing the Runtime stream also aborts its active turn.
