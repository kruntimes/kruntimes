# Changelog

All notable changes to kruntimes are recorded here.

This project follows Semantic Versioning while the public API remains
`v1alpha1`. During `v0.x`, breaking API or behavior changes can still happen,
but each release note must call them out explicitly.

## Unreleased

### Changed

- Session operations now use one persistent duplex `StreamSessionOperation`
  Runtime RPC per Session connection. The WebSocket `send`, `cancel`, and
  `heartbeat` frames map to `open`/`submit`/`cancel`/`heartbeat` input frames,
  the owner runtimed reuses one Runtime Server stream per Session, and
  cancellation applies to one operation without closing the stream. Custom
  Runtime Servers must implement the new duplex contract. Removed the unary
  `ExecuteSessionOperation` RPC and the `operations:execute`, `operations:stream`,
  and operation-resume HTTP endpoints.
- Renamed the Session operation cursor from `resume_after_sequence` to
  `after_sequence`. Attaching to an existing operation replays its retained
  journal and then follows live events; it never re-executes the operation.
- Shared the Session connection frame/event contract and aggregated API path
  patterns in `api/runextensionapi`. The SDK's `OperationEvent` accepted and
  completed payloads are now named types; the wire JSON is unchanged.
- Removed the unused unary `RenewSessionLease` RPC. Session leases are renewed
  by `heartbeat` input frames on `StreamSessionOperation`;
  `SessionStatus.last_lease_heartbeat_unix_nano` remains for recovery.
- Replaced Session `idleTimeoutSeconds` with opt-in `leaseTimeoutSeconds`.
  Leases are renewed by explicit connection heartbeats; existing manifests
  using idle timeout must be migrated.
- Go and Python sandbox SDKs now submit `Operation` values via `OpenSession`
  and `Send`/`Receive`. Removed the unary one-shot mutation endpoints and
  stream/resume helpers; callers must migrate. The Python SDK requires
  `websocket-client`.

### Added

- Added terminal Session operation journal retention controls
  (`--session-journal-terminal-ttl`, `--session-journal-max-terminal-per-run`,
  and `--session-journal-gc-interval`, exposed under `runtimed.session`).
  Non-terminal journals are never pruned; zero values disable the limits.
- Added the `RuntimeAccepted` Run condition for one-shot Runtime dispatch.
- Added one-shot sandbox SDK command and file helpers (`RunCommand`,
  `WriteFile`, `CreateDirectory`, `DeleteFile`, `RenameFile`, and their Python
  snake_case equivalents). Each helper opens a short-lived Session connection,
  delivers incremental output and progress, and never replays an operation after
  an uncertain transport outcome.

## 0.0.5 - 2026-09-21

### Added

- Added experimental `Workflow`, `WorkflowRun`, `Action`, and
  `PersistentWorkspace` APIs with reusable Actions, job workspaces, artifact
  transfer, execution snapshots, cancellation, and terminal aggregation.
- Added experimental Function and Session Run modes, built-in Bash/Python
  Runtime Server support, lifecycle controls, and Runtime Gateway operations.
- Added the Kubernetes aggregated Run log API, `krt logs` support, and a
  Dashboard with Runtime, Run, WorkflowRun, log, theme, and authenticated-user
  views.
- Added Runtime Pod readiness visibility, resource-aware scheduling, affinity,
  reservations, and scheduler framework metrics.
- Added Go and Python sandbox SDKs, the Kubernetes diagnosis-agent demo, and a
  CI-style WorkflowRun demo.
- Added `krt version` to print the CLI version, commit, and build timestamp.
- Added a GitHub Benchmark workflow that runs the default hot-path benchmark in
  the same kind-based environment as E2E.
- Added documentation site theme controls for light, dark, and system
  preference modes.

### Changed

- Improved benchmark correctness by separating execution latency from
  end-to-end backlog latency and preventing capacity probe Runs from
  contaminating measured samples.
- Changed default benchmark parameters to a no-sleep hot-path case with enough
  Runtime capacity for all Runs.
- Stabilized Run input semantics so `source.inline` executes as a standalone
  script, while `entrypoint` and `args` apply only to non-inline execution
  paths.
- Updated the default Helm application images to `0.0.5`.

### Fixed

- Reaped orphaned Bash Runtime children and preserved executable artifact
  inputs.
- Added a release preflight that rejects chart `appVersion` drift before a tag
  is created, and documented GitHub Container Registry package access checks.

## 0.0.3 - 2026-07-01

### Changed

- Renamed published container image packages to remove the redundant
  `kruntimes-` prefix. New images are published as `scheduler`, `controller`,
  `runtimed`, `bash-runtime`, and `python-runtime` under
  `ghcr.io/kruntimes/`.
- Updated Helm chart defaults to use the published `ghcr.io/kruntimes/*`
  image repositories directly.

## 0.0.2 - 2026-06-30

### Added

- Initial release process documentation for SemVer tags, changelog entries, and
  release notes.
- Release preflight, artifact verification, and failed-release handling
  guidance.
- GitHub Actions release workflow for multi-platform `krt` CLI binaries with
  checksums and provenance attestations.
- Kubernetes, Helm, Go, Python, and `krt` release artifact compatibility
  matrix.
- Operations guide covering installation, upgrade, uninstall,
  troubleshooting, backup, and restore procedures.
- Custom Runtime development guide covering Runtime Server protocol semantics,
  Runtime CRD template ownership, capacity, and compatibility expectations.
- GitHub Actions release workflow for publishing Helm OCI charts to GitHub
  Container Registry.
- GitHub Pages custom domain configuration for `https://kruntimes.io/`.

### Changed

- Decoupled Helm chart package versions from kruntimes application versions
  while keeping chart `appVersion` aligned with release tags.
- Improved release image build performance with BuildKit cache reuse and native
  cross-compilation for Go-based multi-architecture images.
