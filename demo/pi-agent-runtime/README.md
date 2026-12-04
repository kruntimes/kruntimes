# Pi Agent Runtime Demo

This demo runs a **generic** agent Runtime built on the
[Pi SDK](https://pi.dev/docs/latest/sdk). The Runtime is not tied to one task:
each caller supplies the agent's system prompt through a public Run
annotation, and the Runtime forwards messages to a Pi session for the lifetime
of that Session Run. It never calls a model-provider HTTP API itself and it
exposes **no tools** — no files, no shell, no network, no MCP.

```mermaid
flowchart LR
  U[Caller] --> X[Aggregated Run extension API]
  X --> R[Session Run]
  R --> A[Pi Agent Runtime]
  A --> M[Model provider]
```

The demo shows one platform capability: a Session Run can carry its own agent
behavior as data (`kruntimes.io/system-prompt`), so a single warm Runtime pool
serves many different prompt-driven agents without rebuilding the Runtime image.

## Start in kind

From the repository root, create the kind cluster, deploy the platform, and
load the demo image:

```bash
make e2e-setup
make docker-build-pi-agent-runtime build-cli
kind load docker-image kruntimes-pi-agent-runtime:latest --name kruntimes-e2e
```

Create the Runtime credentials. Model selection and the provider credential are
Runtime Pod configuration; callers never receive them. The Runtime reads
`KRUNTIME_PI_MODEL` as `provider/model` and lets the Pi SDK resolve the provider
credential. This example uses `deepseek/deepseek-flash` and
`DEEPSEEK_API_KEY`:

```bash
kubectl create secret generic pi-agent-credentials \
  --from-literal=KRUNTIME_PI_MODEL=deepseek/deepseek-flash \
  --from-literal=DEEPSEEK_API_KEY="$DEEPSEEK_API_KEY"
```

For another provider, set its model and credential variable in the same Secret.

Deploy the Runtime pool using the local image:

```bash
kubectl apply --server-side -f demo/pi-agent-runtime/runtime.yaml
```

Create one Session Run. Its annotation is the entire agent definition for this
session:

```bash
RUN_NAME=$(kubectl create -f demo/pi-agent-runtime/run.yaml -o jsonpath='{.metadata.name}')
kubectl wait --for=jsonpath='{.status.phase}'=Ready "run/$RUN_NAME" --timeout=180s
```

Open an interactive Session with the current `krt` CLI:

```bash
./bin/krt session attach "$RUN_NAME" --input stdin --show-events -- kruntime-agent message
```

Type one question per line and press Enter. The CLI prints reply text as it
arrives. The prompt and conversation stay with the Session Run across turns
and connections. To send one turn from a script:

```bash
printf '%s\n' 'Suggest labels for an issue about a CLI crash.' |
  ./bin/krt session attach "$RUN_NAME" --input stdin --show-events -- kruntime-agent message
```

Python SDK callers can pass UTF-8 bytes as `Command.stdin` and use
`sandbox.run_command(..., on_progress=callback)` to receive `text_delta` events.
The completed command returns a JSON turn result with `operationID` in
`result.stdout`.

The Runtime emits JSON audit records keyed by Run UID and operation ID.
Runtimed also records the terminal reply through the normal command output
log path. Streamed reply text and terminal results can be retained in the
Session operation journal.

```bash
./bin/krt logs "$RUN_NAME"
```

## How the system prompt reaches the Runtime

1. The caller creates the Session Run with
   `metadata.annotations["kruntimes.io/system-prompt"]`.
2. runtimed copies every Run annotation into
   `RegisterSessionRequest.metadata`; the Runtime receives it during
   `RegisterSession`.
3. The Runtime validates the value (UTF-8, at most 64 KiB), pins it on the local
   Session entry, and uses it as the Pi session system prompt when the first
   turn creates that session.

The annotation is public Run metadata, not a secret channel. Anyone who can read
the Run can read the prompt, and runtimed copies all annotations — including
unrelated ones such as `kubectl.kubernetes.io/last-applied-configuration`. Never
put credentials in annotations. Because client-side `kubectl apply` stores the
whole object in the last-applied annotation, use `--server-side` for large
prompts as shown above.

## Boundaries

- **Generic by prompt, fixed by deployment.** Callers control the system prompt,
  never the Runtime image, tools, MCP servers, network targets, or credentials.
  This demo's tool allowlist is empty; a Pi session is created with explicit
  `tools: []` so a stored transcript cannot re-enable built-in tools.
- **Prompt pinning.** The Runtime reads the annotation at registration and pins
  it per session. Changing the annotation after the Run is `Ready` has no
  effect, and re-registering with a different prompt is rejected. Set the
  annotation atomically when creating the Run; do not create-then-patch, or the
  registration may observe a cached Run without it.
- **Credentials stay in the Pod.** The provider credential is injected only
  through a dedicated `envFrom` Secret. The Runtime rejects shell commands,
  arbitrary argv, and all Session file operations, so a caller cannot read the
  credential through the agent.
- **Trusted workload.** The Pi session runs model-generated text only; Pi has no
  sandbox, and this demo is not a security boundary for untrusted callers. A
  Runtime used for sessions should be configured with `runs: "1"`: a Session is
  an exclusive Runtime Pod reservation.
- **Bounded streaming.** Each turn emits a status, batched reply text, and a
  terminal result. Live text is capped at 32 KiB. The terminal JSON is capped
  at 6 KiB and sets `truncated: true` when shortened. The Runtime streams public
  reply text and a generation status. Cancelling a turn stops the Pi request
  and allows another turn on the same Session connection.

## Cleanup

Delete the Session Run, Runtime pool, and credentials when finished:

```bash
kubectl delete "run/$RUN_NAME" --ignore-not-found
kubectl delete -f demo/pi-agent-runtime/runtime.yaml --ignore-not-found
kubectl delete secret pi-agent-credentials --ignore-not-found
```
