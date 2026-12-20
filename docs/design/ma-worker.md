# Design: `ma-worker` — Reference Environment Worker

- **Status**: Accepted; implemented (local, Docker/Podman container, and Kubernetes Pod sandbox providers)
- **Scope**: Official-protocol reference worker and `Sandbox` execution (development local
  provider plus production container and Kubernetes Pod providers).
- **Related**: [ADR 0001](../adr/0001-official-worker-compatibility.md),
  [ADR 0003](../adr/0003-tenancy-and-auth.md),
  [ADR 0006](../adr/0006-deployment-and-sandbox-isolation.md),
  [Harness design](ma-harness.md).

## 1. Boundary

`ma-worker` is the worker half of Runtide's official Environment Worker protocol. It does not call
a model and never writes `agent.*` events. It:

1. polls one environment for work with the environment service key;
2. decodes the poll-only `secret` and obtains the claim-bound `sessions_token`;
3. acknowledges the work item, starts heartbeating, and keeps the lease alive;
4. retrieves the claimed session and hydrates attached files, declared custom skills (the
   deduplicated union of coordinator and resolved multiagent roster skills for multiagent
   sessions), and attached memory stores into its sandbox workspace;
5. streams the session event log from the server (with replay/resume);
6. executes open built-in `agent.tool_use` calls (`bash`, `read`, `write`, `edit`, `glob`, `grep`)
   through a `Sandbox` trait and submits `user.tool_result` events with deterministic event IDs;
   `agent.tool_use` events for server-executed `web_fetch`/`web_search` (ADR 0044) and the
   server-internal `delegate_to_agent` orchestration tool (ADR 0045) are ignored and never
   dispatched to the sandbox;
7. stops tool execution and cleans up when the server reports `stopping`/`stopped`, when its token
   is fenced (`412`) or revoked, or when the worker process shuts down.

Custom tools, MCP tools, provider credentials, model context, and `requires_action` state remain
outside the worker. MCP execution stays on the server harness; GitHub repository cloning and
read-write memory write-back with CAS preconditions are implemented, so the worker hydrates
attached `github_repository` resources, and attached `memory_store` resources are hydrated
read-only unless the resource is `read_write`.

## 2. Crate shape

`crates/ma-worker` is a separate crate with no dependency on `ma-server`, `ma-store`, or provider
types. Its library splits into:

- `config`: `WorkerConfig` (base URL, environment id/key, worker id, work root, poll/heartbeat
  settings, tool limits).
- `client`: typed `WorkerClient` over the official HTTP surfaces. Environment key auth is used for
  poll/ack; both carry the `anthropic-worker-id` header so the claim is fenced to the polling worker
  id. The claim-bound session token is used for session reads, SSE, hydration reads,
  heartbeat/stop, and tool-result writes. Every request carries the required beta/version headers.
- `sandbox`: `Sandbox` trait (`write_file`, `execute`, `cleanup`, read-only roots) plus
  `LocalSandbox`, `ContainerSandbox`, and `KubernetesPodSandbox` providers (see §4).
- `worker`: poll/claim/heartbeat/stream/execute lifecycle and deterministic event handling.
- binary `ma-worker`: CLI flags (`--base-url`, `--environment-id`, `--environment-key-file` or
  `--environment-key` / `MA_WORKER_ENVIRONMENT_KEY` (prefer file or env over argv),
  `--worker-id`, `--work-root`, `--heartbeat-ttl-seconds`, `--heartbeat-interval-seconds`,
  `--poll-block-ms`, `--reclaim-older-than-ms`, `--keep-workdirs`, `--bash-timeout-ms`,
  `--max-output-bytes`, `--max-search-results`, `--deployment-profile`, `--sandbox-provider`).
  `--environment-key-file` rejects symlinks and non-regular files and, on Unix, requires mode
  `0600` or stricter (`mode & 0o077 == 0`).
  `MA_DEPLOYMENT_PROFILE`, `MA_SANDBOX_PROVIDER`, and `MA_WORKER_ID` provide env defaults (the
  `--worker-id` flag wins over `MA_WORKER_ID`); the profile defaults to `production` and
  `production` + `local` is refused at startup with no warning override (ADR 0006/0009).
  Development runs pass `MA_DEPLOYMENT_PROFILE=development` or `--deployment-profile development`.
  Worker identity is validated as a container-label value (non-empty, <=256 bytes, no
  whitespace/control characters). Without `MA_WORKER_ID`/`--worker-id` each process generates a
  random `ma-worker-<uuid>` identity: unique among live workers, but a restarted process gets a new
  identity and cannot reconcile session containers left by a crashed predecessor. Concurrent live
  workers must use distinct identities; a stable identity reused after restart lets startup
  orphan reconciliation remove that worker's stale labeled containers.

A worker process hosts `MA_WORKER_CONCURRENCY` independent claim/run slots (default `1`); each
slot claims its own work item with a slot-distinct worker id, creates and cleans up its own
sandbox, and polls again after its session work ends. A session work item spans the session
lifetime, not a single model turn: `session.status_idle` (`end_turn`) does not end the worker; a
later turn on the same session reuses the already-claimed work item. An idle session keeps
occupying its slot until the session is archived, terminated, or its work is otherwise stopped.

## 3. Event and tool semantics

- The worker opens `GET /v1/sessions/{id}/events/stream` with `Last-Event-ID: <cursor>` starting at
  `0`, so replay and reconnects are resumable from committed events. Live preview frames
  (`event_start`, `event_delta`) are ignored; only canonical committed frames are processed.
- Before streaming, the worker fetches the current session event tip. Replay applies historical
  events to the tool state without executing; once the tip is reached, remaining open calls are
  executed in event order. A reconnect resumes from the last successfully applied sequence and
  never re-executes a settled historical call.
- `evaluated_permission = "ask"` calls wait for a matching `user.tool_confirmation` with
  `result = "allow"`; a deny never executes and is settled by the server. Auto-allowed calls execute
  immediately. Scheduling is per thread: an unconfirmed `ask` call blocks only later calls carrying
  the same `session_thread_id` (primary calls without the field share the primary scope), so a
  blocked child never head-of-line blocks another child or the primary thread.
- Results are posted as `user.tool_result` with a deterministic `id` derived from the canonical
  `tool_use_id` (`sevt_` + SHA-256 prefix), so retry after a lost response is idempotent. The
  worker echoes `session_thread_id` from a cross-posted child tool-use event when present; the
  server also routes omitted fields by tool-call id for unmodified official workers. Tool output
  is normalized (empty output becomes `(no output)`, oversized output is truncated) and bounded by
  `max_output_bytes`; permanent 4xx rejections terminate the work rather than retrying forever.
- A stale token (`401`/`403`/`404`/`412`) aborts the session work and cleans up the sandbox; the
  worker never retries with a stale claim.

## 4. Sandbox providers

### 4.1 Local sandbox (`MA_SANDBOX_PROVIDER=local`, development only)

`LocalSandbox` is development/test execution; it is not a production security boundary (see
the container provider in §4.2). Tools run with the worker's OS uid, so a sandboxed process can still observe
same-uid host state; do not run the local sandbox against untrusted code outside development. It is
rooted at a fresh per-claim private directory (`<work_root>/work-<hash>-<claim-id>`, mode `0700`)
and removed on cleanup unless `--keep-workdirs` is set; hydrated/created files are mode `0600`.
Each claim uses its own directory, and creation refuses an existing root instead of deleting it, so
multiple workers sharing `--work-root` never remove another claim's active sandbox. Cleanup removes
only the root this sandbox created. `Sandbox::capabilities()` reports
`SandboxCapabilities::local()` (`LocalProcess` isolation, no read-only mount, resource-limit, or
egress enforcement, process-tree cleanup only), and `is_production_ready()` is false.

- Path inputs are parsed lexically under the root: leading `/` is session-absolute under the work
  root and parent traversal is rejected. On Unix, built-in file tools traverse one path component at
  a time with `openat(O_NOFOLLOW)` anchored at a root directory descriptor, without
  canonicalize-and-reopen, so symlink components, intermediate directory swaps, and replaced mount
  targets cannot redirect reads, writes, edits, searches, or removal outside the sandbox. File opens
  require regular files with `O_NOFOLLOW | O_NONBLOCK`; reads are bounded to 10 MiB before
  allocation (`take(10 MiB + 1)`). The sandbox conformance suite covers symlink escapes, cleanup
  ownership/idempotency, cancellation/process-tree teardown, and fail-closed capability reporting.
  Remaining limits are shell-level: a same-UID shell can `chmod` read-only mounts, open network
  connections, exceed CPU/memory/disk/process limits beyond the bash timeout and output cap, create
  hard links to readable files, or leave the sandbox process group with `setsid`.
- `bash`: `/bin/bash -c` with a sanitized environment (`HOME`/`TMPDIR` inside the sandbox, no
  inherited worker env), cwd at the work root, process-group execution, `timeout_ms` (bounded), and
  cancellation via a stop watch. The configured default `bash_timeout_ms` is validated to
  `1..=600000` and clamped in the sandbox before computing deadlines. Timeout/cancel and normal
  shell exit kill remaining members of the process group; stdout/stderr readers are bounded and
  covered by the same deadline. Non-zero exit is an error tool result.
- `read`: UTF-8 text file with optional 1-based inclusive `view_range`; binary, non-regular
  (including FIFOs), oversized, and missing files are error results; reads are bounded (2,000 lines
  / 50 KiB first page, with a truncation notice).
- File tool execution is raced against the stop watch in the worker so cancellation is responsive
  even while a file tool is pending.
- `write` / `edit`: confined file writes; `edit` requires a unique match unless `replace_all`.
- `glob` / `grep`: recursive confined walking, deterministic sorted output, bounded result count;
  `grep` uses the Rust `regex` crate and skips binary files.

Tool behavior and limits follow opencode's tool semantics where practical, but the implementation
is independent Rust; Runtide does not embed the Bun/TypeScript opencode runtime for the reference
worker.

### 4.2 Container sandbox (`MA_SANDBOX_PROVIDER=container`, production provider)

`ContainerSandbox` keeps the confined host-side workspace (file tools and mount bookkeeping run on
the host through the `LocalSandbox` confinement rules) and runs one persistent session container
per claimed work item, reused across `bash` tool calls:

- containers carry `runtide.managed`, `runtide.worker_id`, `runtide.work_id`, and
  `runtide.claim_generation` labels; only an exact active claim is reused, stale generations are
  removed and never adopted, and foreign/unmanaged containers are left untouched;
- the workspace is bind-mounted read-write at `/workspace`; registered read-only roots (read-only
  memory mounts) are copied to a sealed mirror and bind-mounted read-only beneath `/workspace`;
- networking is disabled (`--network none`), and CPU, memory, PID, and storage-quota limits are
  passed to the runtime;
- the container runs as the worker UID/GID with all capabilities dropped, `no-new-privileges`, and
  a read-only root filesystem; the runtime inherits only `PATH` and the container receives a fixed
  environment;
- each bash command runs through an in-container `exec` wrapper that records its process-tree root;
  timeout or cancellation kills only that process tree and keeps the healthy container;
- work completion, server stop, lease loss, idle reclamation, the per-worker container cap, and
  worker shutdown force-remove containers within the bounded cleanup timeout; containers left by a
  crashed worker are reconciled by labels before new work is claimed when the same stable worker
  identity (`MA_WORKER_ID`) runs again on the host runtime (other worker identities are foreign and
  untouched), and runtime-unavailable probes fail closed.

When the runtime is `docker` (default) and a local Docker daemon socket is reachable, commands run
through the Docker HTTP API via `bollard`; otherwise the configured runtime CLI performs
create/start/exec/inspect/list/remove. `podman` and absolute runtime paths always use the CLI.
Missing local images are pulled like `docker run` does.
`Sandbox::capabilities()` reports `SandboxCapabilities::container()` (container isolation,
read-only mounts, resource limits, egress control, process-tree cleanup), and
`is_production_ready()` is true; the production deployment profile refuses the local provider.

### 4.3 Kubernetes Pod sandbox (`MA_SANDBOX_PROVIDER=kubernetes`, production provider)

`KubernetesPodSandbox` keeps the same host-side confined workspace and mount bookkeeping and runs
`bash` inside one persistent Pod per claimed work item through a pluggable `PodRuntime` seam; the
real runtime talks to the Kubernetes API over HTTPS with the mounted ServiceAccount token and CA
bundle, creating/removing a Pod plus a per-Pod deny-all `NetworkPolicy` and executing through the
`pods/exec` `v4.channel.k8s.io` WebSocket subresource. Pods carry the same ADR 0040 claim labels,
reuse, orphan/idle/quota cleanup, and bounded removal semantics, mount only their own workdir and
sealed read-only mirrors by `subPath` from a shared PVC or node `hostPath` volume, and run with
the hardened Pod/container security contexts and fixed environment. The provider supports `none`
egress only; `proxied` egress is rejected fail-closed. It requires the deployment acknowledgement
for per-Pod PID/disk quota and NetworkPolicy enforcement and exposes `SandboxCapabilities::container()`.
Offline conformance uses a fake `PodRuntime` and a local HTTP/WebSocket API double; the target
cluster gate is ignored and manual (`docs/adr/0043-kubernetes-pod-sandbox-backend.md`).

## 5. Hydration

Hydration writes through the `Sandbox` trait, so the same flow applies to both providers; in the
container provider the hydrated host workdir is bind-mounted into each command container. After the
session is fetched and before tool execution:

- `file` resources: download `/v1/files/{file_id}/content` and write to the resource `mount_path`
  relative to the sandbox root.
- custom skills declared in the session agent snapshot: for multiagent coordinator sessions,
  collect the deduplicated union across `agent.skills` and resolved
  `agent.multiagent.agents[].skills`; a `skill_id` mapped to conflicting versions, or two skills
  resolving to the same target directory, fails hydration closed. Fetch version metadata and zip
  content, validate the zip, strip the archive's raw top-level directory (matching metadata
  `directory`), sanitize the final directory name, and extract under
  `<root>/skills/<sanitized-directory>/`. Built-in/non-custom skill entries are skipped. Unmodified
  official SDK/CLI workers hydrate only top-level `session.agent.skills`.
- attached memory stores: list memories through the session token, convert each relative memory
  `path` to a file under the resource `mount_path` directory, and write its content. `read_write`
  mounts write sandbox changes back after each completed tool call and on clean session end or
  graceful stop with CAS preconditions (a conflict blocks further sync for that mount and surfaces
  as a tool or final-sync error); read-only mounts deny write/edit tools and are mounted read-only
  in the container provider.
- `github_repository` resources: clone the HTTPS repository (development profile also permits HTTP
  loopback fixtures) into the resource `mount_path` using the active credential from the
  session-token-only `POST /v1/runtide/session-resources/{resource_id}/git-credential` extension;
  branch and commit checkouts are validated during hydration. Authenticated in-sandbox
  `git push`/`fetch` is not supported.

Hydration failures abort the work with a logged error and cleanup; the worker does not execute tools
against a partially hydrated workspace silently.

## 6. Tests

- `ma-worker` unit tests: local sandbox tools, path/symlink confinement, per-claim root ownership
  and cleanup, FIFO/oversized-file rejection, `edit` uniqueness, glob/grep behavior, bash
  environment sanitization, timeout/process-group kill, cancellation, and tool-cancellation
  responsiveness; skill zip extraction strips the raw top-level directory; CLI key-file validation;
  ack worker-id fence header; and provider config Debug redaction.
- `ma-worker` container sandbox tests: image/runtime/limit validation, runtime argument generation
  with limits and read-only mounts, bind-mount path validation, fake-runtime execution and file
  tools on the host workdir, timeout/cancel container removal, API config mapping to the CLI
  contract, API client probe selection/caching, capability reporting, and an ignored end-to-end
  Docker API test (`docker_api_backend_runs_bash_end_to_end`) that runs against a live Docker
  daemon in CI.
- `ma-server` worker integration test with a real socket server, mock provider harness, and
  `ma-worker`: session → work claim/ack/heartbeat → streamed `agent.tool_use` bash → worker executes
  → `user.tool_result` → canonical `agent.tool_result` → final model step → idle; plus file, custom
  skill, and memory hydration proof read through a bash tool, stop/cleanup behavior, hydration
  failure cleanup, shared work-root separation across workers, replay without duplicate execution,
  and idempotent repeated deterministic tool-result event ids. Multiagent coverage runs a
  coordinator delegating to an `always_ask` child and an `always_allow` child in one turn, proving
  the allow child executes and settles through the primary stream while the ask child waits for
  `user.tool_confirmation` without head-of-line blocking and shared session work stays live.

- Official worker compatibility smokes in `compat/worker` run the Python/TypeScript/Go
  `EnvironmentWorker` helpers and the `ant` CLI against the local server with a deterministic mock
  Anthropic Messages provider; they verify host tool execution, tool-result submission, and final
  agent output without a real Anthropic account.
