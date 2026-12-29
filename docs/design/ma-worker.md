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
2. decodes the poll-only `secret` and obtains the claim-bound `sessions_token` (plus the
   optional internal `claim_generation` hint; ADR 0055);
3. acknowledges the work item, starts heartbeating, and keeps the lease alive;
4. retrieves the claimed session and hydrates attached files, declared custom skills (the
   deduplicated union of primary agent and resolved predefined roster skills from
   `agent.multiagent.subagents.predefined_agents[].skills` for `multiagent_20261001` sessions), and
   attached memory stores into its sandbox workspace;
5. streams the session event log from the server (with replay/resume);
6. executes open built-in `agent.tool_use` calls (`bash`, `read`, `write`, `edit`, `glob`, `grep`)
   through a `Sandbox` trait and submits `user.tool_result` events with deterministic event IDs;
   `agent.tool_use` events for server-executed `web_fetch`/`web_search` (ADR 0044) and the
   server-internal multiagent orchestration tools (`list_agents`, `send_to_agent`,
   `spawn_inline_agent`; ADR 0072) are ignored and never dispatched to the sandbox;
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

A worker process hosts one shared attachment manager, one global FIFO execution-permit scheduler,
and one poll/claim loop; claim, acknowledgement, and heartbeat all use the process `worker_id`.
`MA_WORKER_CONCURRENCY` (default `1`) sizes the execution permit pool, not the number of live
Sessions: a permit is held only while an execution unit is using the sandbox runtime (initial
sandbox admission and hydration, re-admission/rehydration, replay/tool batches, result posting,
and the unit's memory sync). Model waits, HITL waits, open SSE streams, and attachments waiting
behind a permit hold no permit and park without pinning execution capacity.

`MA_WORKER_MAX_ATTACHMENTS` bounds live attachments (including reservations for in-flight claims,
attachments waiting for initial admission, parked attachments, and attachments in cleanup). It
defaults to `max(8, MA_WORKER_CONCURRENCY)` and is clamped to a finite configured provider session
container/Pod cap with a startup warning when unset; an explicit value below concurrency or above
the provider cap fails startup, as does an unset default whose clamp would fall below concurrency.
One poll/claim loop reserves only an attachment-capacity slot before polling and never holds an
execution permit; accepted claims bind the reservation and enter `initial_admission_waiting`
before acknowledgement. A session work item spans the session lifetime, not a single model turn:
`session.status_idle` (`end_turn` or `requires_action`) parks the attachment while keeping its
claim, sandbox handle, SSE cursor, and heartbeat. Phase 1 has no logical idle eviction: parked
attachments remain counted against `MA_WORKER_MAX_ATTACHMENTS` until archive, termination,
deletion, lease loss, worker stop, or shutdown cleanup.

## 3. Event and tool semantics

- The worker opens `GET /v1/sessions/{id}/events/stream` with `Last-Event-ID: <cursor>` starting at
  `0`, so replay and reconnects are resumable from committed events. Live preview frames
  (`event_start`, `event_delta`) are ignored; only canonical committed frames are processed.
- Before streaming, the worker fetches the current session event tip. Replay applies historical
  events to the tool state without executing; once the tip is reached, remaining open calls are
  executed in event order. A reconnect resumes from the last successfully applied sequence and
  never re-executes a settled historical call. When the poll secret advertises claim generation
  greater than 1 (a reclaimed work item), calls left unsettled in replayed history are suppressed
  rather than executed: they belong to an earlier claim generation and are closed by server
  recovery with the outcome-unknown result, while events after the replay tip still execute
  normally. Generation 1 and hint-less secrets keep the existing replay behavior (ADR 0055).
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
  Once stop is requested, a completed tool result is not discarded: the worker sends one bounded
  best-effort flush under the same deterministic event id (an in-flight POST gets a bounded grace
  period, and stop before or during retry backoff sends one bounded attempt); success, timeout, or
  a stale-claim rejection both leave the stopped claim non-fatal. Stop-cancelled memory write-back
  never rewrites the genuine tool output into a memory error (ADR 0055).
- A stale token (`401`/`403`/`404`/`412`) aborts the session work and cleans up the sandbox; the
  worker never retries with a stale claim (a bounded stop-time result flush treats it as a
  best-effort warning instead of a fatal result).

## 4. Sandbox providers

### 4.1 Local sandbox (`MA_SANDBOX_PROVIDER=local`, development only)

`LocalSandbox` is development/test execution; it is not a production security boundary (see
the container provider in §4.2). Tools run with the worker's OS uid, so a sandboxed process can still observe
same-uid host state; do not run the local sandbox against untrusted code outside development. It is
rooted at a fresh per-claim private directory (`<work_root>/work-<hash>-<claim-id>`, mode `0700`)
and removed on cleanup unless `--keep-workdirs` is set; hydrated/created files are mode `0600`.
Each claim uses its own directory, and creation refuses an existing root instead of deleting it, so
multiple workers sharing `--work-root` never remove another claim's active sandbox. Cleanup removes
only the root this sandbox created. With `--keep-workdirs` unset, the worker also reclaims orphaned
`work-*` and `.ma-worker-ro-*` entries under `--work-root`: at startup when they are older than the
heartbeat lease TTL and predate process start, and on each idle-reaper tick when they are older than
one hour and not a live claim's work prefix; symlinks and unrelated entries are never touched.
`Sandbox::capabilities()` reports
`SandboxCapabilities::local()` (`LocalProcess` isolation, no read-only mount, resource-limit, or
egress enforcement, process-tree cleanup only), and `is_production_ready()` is false.

- Workspace paths share one logical root, `/workspace`, across every provider. Built-in file tools
  accept workspace-relative paths or `/workspace/...` paths; any other absolute path (for example
  `/tmp/test.txt`) is an error and is never mapped under the work root. `..`, NUL, and the root
  itself are rejected for `read`/`write`/`edit` (and `write_file`); `glob`/`grep` accept
  `/workspace` as the search root. Resource and mount bookkeeping paths are API-absolute logical
  paths: `/workspace/repo`, `/repo`, and `repo` all normalize to the canonical root-relative display
  `repo`, `/data/a.txt` normalizes to `data/a.txt`, and parent traversal is rejected.
- On Unix, built-in file tools traverse one path component at a time with `openat(O_NOFOLLOW)`
  anchored at a root directory descriptor, without canonicalize-and-reopen, so symlink components,
  intermediate directory swaps, and replaced mount targets cannot redirect reads, writes, edits,
  searches, or removal outside the sandbox. File opens require regular files with
  `O_NOFOLLOW | O_NONBLOCK`; reads are bounded to 10 MiB before allocation (`take(10 MiB + 1)`).
  The sandbox conformance suite covers symlink escapes, cleanup ownership/idempotency,
  cancellation/process-tree teardown, and fail-closed capability reporting. Remaining limits are
  shell-level: a same-UID shell can `chmod` read-only mounts, open network connections, exceed
  CPU/memory/disk/process limits beyond the bash timeout and output cap, create hard links to
  readable files, or leave the sandbox process group with `setsid`. The local provider has no
  filesystem isolation: bash can still access host absolute paths such as `/tmp` and `~`.
- `bash`: one lazy `/bin/bash --noprofile --norc` persistent shell per sandbox/claim with pipes
  (no PTY) and a sentinel protocol on fds 30/31 (per-call random nonce, `eval`, `</dev/null`) so
  cwd, environment, and background jobs persist across calls while each call gets its exact exit
  code and bounded stdout/stderr (tail truncation applies, and a truncated result spills the
  captured raw stdout/stderr bytes to `.tmp/bash-output-*.log`, separating non-empty streams with an
  ASCII stderr boundary line; the model-facing text stays lossy UTF-8). The sanitized environment
  baseline is `PATH`, `HOME`, `PWD`, `TMPDIR`, `TERM=dumb`, `PS1=`, `PS2=`, and `HISTFILE=` with no
  inherited worker credentials. Before each local-provider call, complete `/workspace` path tokens
  (`/workspace` and `/workspace/...`, bounded by shell separators, whitespace, quotes, `=`, `:`,
  `(`, `{`, `[`, `,`, backticks, and `${name...}` `#`/`%` removal operators, and terminated by
  closing `)`, `}`, and `]` among the existing boundaries) are rewritten to the actual sandbox root
  while `/workspaces` and `/workspace2` are left untouched; if the root path contains characters
  that are not safe to insert into an unquoted shell word, commands containing `/workspace` tokens
  are rejected instead of quoted. The shell runs in its own process group with an unreaped group
  anchor and a watchdog that kills the group when the worker's stdin closes; teardown disarms and
  reaps the watchdog before closing its stdin so a stale process-group id cannot be signalled.
  `timeout_ms` defaults to the
  validated `bash_timeout_ms` (`1..=600000`); timeout, cancellation, process exit, or transport
  loss kills the shell/background jobs (including Linux `setsid` descendants) and marks the shell
  gone, so later calls are refused until `restart: true` (`restart: true` with an empty command
  returns `bash session restarted`; with a command it starts a fresh shell in the original
  workdir/environment first). Cleanup kills any live shell and drops the sandbox. Non-zero exit is
  an error tool result.
- `read`: UTF-8 text file with optional 1-based inclusive `view_range`; binary, non-regular
  (including FIFOs), oversized, and missing files are error results; reads are bounded (2,000 lines
  / 50 KiB first page, with a truncation notice).
- File tool execution is raced against the stop watch in the worker so cancellation is responsive
  even while a file tool is pending.
- `write` / `edit`: confined file writes; `edit` requires a unique match unless `replace_all`.
- `glob` / `grep`: recursive confined walking, bounded result count. `glob` returns matching paths
  newest-first by file modification time with lexical-path tie-breaking; `grep` returns matches in
  lexical path order and uses the Rust `regex` crate, skipping binary files.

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
  memory mounts) are resolved through the same workspace logical path normalization (so
  `/workspace/repo` becomes `/workspace/repo`, never `/workspace/workspace/repo`), copied to a
  sealed mirror, and bind-mounted read-only beneath `/workspace`; container `bash` commands are not
  rewritten and use the native `/workspace` working directory;
- `none` egress uses `--network none` with no proxy or CA environment; `proxied` egress
  (ADR 0040/0042/0051) attaches a per-session internal network, pins DNS to `127.0.0.1`, and
  injects only `HTTPS_PROXY`/`https_proxy` (plus `HTTP_PROXY`/`http_proxy` only when the
  development-only plaintext opt-in is enabled) and the public CA trust variables
  `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`,
  `CURL_CA_BUNDLE`, and `PIP_CERT` pointing at the read-only `/run/runtide/ca.pem`; the container
  root filesystem stays read-only and the system trust store is not modified;
- CPU, memory, PID, and storage-quota limits are passed to the runtime;
- the container runs as the worker UID/GID with all capabilities dropped, `no-new-privileges`, and
  a read-only root filesystem; the runtime inherits only `PATH` and the container receives a fixed
  environment;
- bash uses one long-lived interactive `docker exec -i` (or Docker API exec with
  `attach_stdin: true`) per claim; the launcher records its pid file and `exec`s
  `/bin/bash --noprofile --norc`, and cwd/environment/background jobs persist across calls;
  timeout, cancellation, exit, restart, or cleanup kills the shell process tree and background
  jobs through the existing pid-file kill exec while keeping the healthy container. A shell that
  times out, is cancelled, exits, or loses its exec stream is gone and calls are refused until
  `restart: true`; claim cleanup kills the shell before removing the container. An exec-start
  failure removes the container only after inspect proves it is missing, stopped, or no longer
  matches the claim labels; transient runtime or transport errors keep the healthy container and
  its tracking so the next bash call retries exec;
- work completion, server stop, lease loss, idle reclamation, the per-worker container cap, and
  worker shutdown force-remove containers within the bounded cleanup timeout; containers left by a
  crashed worker are reconciled by labels before new work is claimed when the same stable worker
  identity (`MA_WORKER_ID`) runs again on the host runtime (other worker identities are foreign and
  untouched), and runtime-unavailable probes fail closed. Force-removal counts only a 404 as gone
  and retries transient removal/inspect failures within the bounded cleanup timeout; a create
  cancelled by timeout is removed and verified gone before provision tracking is released, and
  egress network removal retries until the cleanup bound. A proxied container whose egress proxy
  listener is no longer running is rebuilt rather than reused, and the session proxy listener
  retries transient accept failures with bounded backoff instead of stopping. Session containers
  and Pods carry a
  provider instance identity (Docker container ID, Kubernetes Pod UID plus generation, or local
  workdir identity) captured at admission. Idle reclamation reports
  `(work_id, claim_generation, session_id, instance_identity)` to the worker attachment manager;
  only an exact live-attachment match marks that binding missing. Before each execution unit the
  worker verifies provider presence/identity and hydration markers; a missing, replaced, or
  partially hydrated sandbox triggers full re-admission and idempotent rehydration (resources,
  memory stores, skills, read-only mounts) under the same claim. Out-of-band deletion is detected
  the same way, while a sandbox failure during an already executing tool is returned as the normal
  tool failure/result error and is not automatically replayed.

When the runtime is `docker` (default) and a local Docker daemon socket is reachable, commands run
through the Docker HTTP API via `bollard`; otherwise the configured runtime CLI performs
create/start/exec/inspect/list/remove. `podman` and absolute runtime paths always use the CLI.
Missing local images are pulled like `docker run` does before the bounded create/start step; the
Docker API pull stream uses an independent idle-progress budget renewed by each progress event,
the CLI pull has its own longer timeout, and the Kubernetes Pod runtime allows a longer
create-and-start wait covering image pull and readiness.
`Sandbox::capabilities()` reports `SandboxCapabilities::container()` (container isolation,
read-only mounts, resource limits, egress control, process-tree cleanup), and
`is_production_ready()` is true; the production deployment profile refuses the local provider.

### 4.3 Kubernetes Pod sandbox (`MA_SANDBOX_PROVIDER=kubernetes`, production provider)

`KubernetesPodSandbox` keeps the same host-side confined workspace and mount bookkeeping and runs
`bash` inside one persistent Pod per claimed work item through a pluggable `PodRuntime` seam; the
real runtime talks to the Kubernetes API over HTTPS with the mounted ServiceAccount token and CA
bundle, creating/removing a Pod plus a per-Pod deny-all `NetworkPolicy` and executing `bash` in
one long-lived per-claim shell through the `pods/exec` `v4.channel.k8s.io` WebSocket subresource
(`stdin=true`, channel-0 client frames; the launcher records its pid file for the existing in-Pod
kill exec). A dropped/closed WebSocket marks the shell gone without silent reconnect; timeout,
cancellation, exit, or restart kills the shell/background jobs with the healthy Pod kept, and
claim cleanup kills the shell before removing the Pod. Pods carry the same ADR 0040 claim labels,
reuse, orphan/idle/quota cleanup, and bounded removal semantics, mount only their own workdir and
sealed read-only mirrors by `subPath` from a shared PVC or node `hostPath` volume (mount paths use
the same normalized workspace logical root, so `/workspace/repo` never renders as
`/workspace/workspace/repo`), and run with the hardened Pod/container security contexts and fixed
environment. Pod shell commands use the native `/workspace` working directory and are not
rewritten. The provider supports `none` egress only; `proxied` egress is rejected fail-closed. It
requires the deployment acknowledgement for per-Pod PID/disk quota and NetworkPolicy enforcement
and exposes `SandboxCapabilities::container()`. Offline conformance uses a fake `PodRuntime` and a
local HTTP/WebSocket API double; the target cluster gate is ignored and manual
(`docs/adr/0043-kubernetes-pod-sandbox-backend.md`).

## 5. Hydration

Hydration writes through the `Sandbox` trait, so the same flow applies to all providers; in the container provider the hydrated
host workdir is bind-mounted into the claim's session container. After the session is fetched and
before tool execution:

- `file` resources: download `/v1/files/{file_id}/content` and write to the resource `mount_path`
  resolved through the workspace logical path (API `/workspace/repo/a.txt` and `/data/a.txt` write
  to `repo/a.txt` and `data/a.txt` under the root; `/workspace` never becomes a duplicate
  `workspace/` directory).
- custom skills declared in the session agent snapshot (custom-only hydration): for
  `multiagent_20261001` sessions, collect the deduplicated union across `agent.skills` and
  resolved `agent.multiagent.predefined_agents[].skills`; a `skill_id` mapped to conflicting
  versions, or two skills resolving to the same target directory, fails hydration closed. Fetch
  version metadata and zip
  content, validate the zip, strip the archive's raw top-level directory (matching metadata
  `directory`), sanitize the final directory name, and extract under
  `<root>/skills/<sanitized-directory>/`. Built-in `type: anthropic` entries are skipped without
  fetching a version or content and emit a debug log containing only the `skill_id`; malformed
  entries without a `skill_id` are also skipped. Unmodified official SDK/CLI workers hydrate only
  top-level `session.agent.skills`.
- attached memory stores: list memories through the session token, convert each relative memory
  `path` to a file under the resource `mount_path` directory, and write its content. `read_write`
  mounts write sandbox changes back after each completed tool call and on clean session end or
  graceful stop with CAS preconditions. A conflict is scoped to the conflicting path and surfaces
  as a tool or final-sync error on every sync while leaving that path's server content untouched;
  unrelated paths keep syncing and later syncs retry the conflicting path. A deleted mount root
  directory is recreated before each sync so local deletions propagate and new files upload;
  read-only mounts deny write/edit tools and are mounted read-only in the container provider.
- `github_repository` resources: clone the HTTPS repository (development profile also permits HTTP
  loopback fixtures) into the resource `mount_path` using the active credential from the
  session-token-only `POST /v1/runtide/session-resources/{resource_id}/git-credential` extension;
  branch and commit checkouts are validated during hydration. Authenticated in-sandbox
  `git push`/`fetch` is not supported.

Resource mount paths are validated to the same canonical workspace view used by hydration when
resources are attached: the `/workspace` root, the reserved internal roots `skills` and `.tmp`,
and overlapping paths after `/workspace` alias stripping and case folding (for example `/data`
with `/workspace/data`, or `/A` with `/a`) are rejected at the API/store boundary before
persistence.

Hydration failures abort the work with a logged error and cleanup; the worker does not execute tools
against a partially hydrated workspace silently. Successful hydration writes a marker file
(`.tmp/.runtide-hydrated`); re-admission removes the prior mount targets and skills tree and
reconciles the desired session state without duplicating read-only mounts. Cleanup failures enter a
visible `CleanupFailed` state that retains attachment capacity and retries with bounded exponential
backoff up to a fixed attempt limit; once the limit is reached the worker records the failure
metric, logs a warning with the work id and work root, and releases attachment capacity as
best-effort cleanup so a permanently failing cleanup cannot hold capacity or close the poll gate
indefinitely. Provider `NotFound`/already-absent cleanup is an idempotent success. While the claim
is still active and not server-stopped, heartbeat continues during cleanup and failed force-stop
requests retry with bounded backoff until the stop is accepted or the lease stops being
authoritative.

## 6. Worker presence and launch attribution

`ma-worker` sends `anthropic-worker-id` on `work.poll` and `work.<id>.ack`; `ma-worker` does not
send the optional `x-runtide-launch-request-id`, `x-runtide-worker-type`,
`x-runtide-sandbox-provider`, or `x-runtide-runtime-version` headers in this build, and none is
required by the pinned protocol. The launcher hands a launch-bound environment credential
(`ma_env_...` issued for one launch) to the worker through the per-launch `0600` file named by
`--environment-key-file` (or a profile-mounted credential path). The server resolves the credential's
`launch_request_id` from `environment_keys.launch_request_id`; a `work.poll` carrying that credential
and `anthropic-worker-id` records worker presence, marks the launch `online`, sets
`first_online_at`, and resets `consecutive_failures`. A poll without `anthropic-worker-id`, a poll
with a manual environment key, and per-work heartbeat/stream/stop calls never advance launch state.
Idle workers keep polling when no work is queued, so launch presence is reachable without any
Session existing.

The server also accepts the four optional `x-runtide-*` poll headers from compatible workers for
observability: `x-runtide-launch-request-id` must match the credential's launch metadata (a mismatch
is logged and ignored while the credential remains authoritative), and the worker-type,
sandbox-provider, and runtime-version headers are recorded as bounded observed labels (over-long or
non-printable values are dropped). `worker-status` reports observed workers and labels when present;
`ma-worker` itself does not report them.

## 7. Tests

- `ma-worker` unit tests: local sandbox tools, path/symlink confinement, per-claim root ownership
  and cleanup, FIFO/oversized-file rejection, `edit` uniqueness, glob/grep behavior, persistent
  bash cwd/env/background-job reuse, `restart`, Gone-until-restart, fake-sentinel rejection,
  environment sanitization, timeout/process-group kill, cancellation, and tool-cancellation
  responsiveness; skill zip extraction strips the raw top-level directory; CLI key-file validation;
  ack worker-id fence header; and provider config Debug redaction.
- `ma-worker` container sandbox tests: image/runtime/limit validation, runtime argument generation
  with limits and read-only mounts, bind-mount path validation, fake-runtime execution and file
  tools on the host workdir, persistent shell state/restart/Gone and timeout/cancel process-tree
  cleanup, API config mapping to the CLI contract (including interactive stdin), API client probe
  selection/caching, capability reporting, and an ignored end-to-end Docker API test
  (`docker_api_backend_runs_bash_end_to_end`) that runs against a live Docker daemon in CI.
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
