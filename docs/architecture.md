# Architecture

This document describes what the repository contains today. Work that is not built lives only in
[`roadmap.md`](roadmap.md).

## Components

```mermaid
flowchart LR
    Client[HTTP client] -->|REST| Server[ma-server]
    Server --> Api[ma-api wire types]
    Server --> Domain[ma-domain identity/state]
    Server --> Store[ma-store]
    Store --> PG[(Postgres)]
    Store --> Blob[(Local or S3 blob store)]
    Store --> KMS[KMS trait]
```

| Crate               | Role                                                                 |
| ------------------- | -------------------------------------------------------------------- |
| `crates/ma-tls`     | Shared rustls `ring` crypto-provider initialization (`ensure_crypto_provider`) used by store, harness, server, and worker libraries/binaries. |
| `crates/ma-api`     | Wire-level JSON types: `ApiError` / `ErrorEnvelope`, prefixed identifiers (`new_id`), `ListResponse`, request DTOs and validation (`agents`, `environments`, `files`, `memory_stores`, `skills`, `vaults`, `sessions`, `work`, `deployments`, `dreams`, `tunnels`, `user_profiles`, `complete`), cron/timezone scheduling, constants (`MANAGED_AGENTS_BETA`, `DREAMING_BETA`, `MCP_TUNNELS_BETA`, `SUPPORTED_ANTHROPIC_VERSION`). |
| `crates/ma-domain`  | Pure types: `SessionStatus` and `WorkState` transition rules; `WorkspaceId`, `Principal`, `Scope`, `Binding`, `AuthContext`; shared `net::is_global_ip` for outbound URL guards. No I/O. |
| `crates/ma-store`   | Postgres pools (handler pool + idempotency lock pool), migrations, resource/work/credential queries, harness persistence/leases, audit log, idempotency locks, `BlobStore` on the `object_store` crate (local filesystem + S3-compatible), `Kms` trait + local KMS, AES-256-GCM envelope helpers. |
| `crates/ma-harness` | Provider-neutral harness core: canonical event builders, model context derivation, tool policy, MCP Streamable HTTP client and tool registration, retries, provider port, executable `HarnessDriver`/`HarnessHost` pluggable contract (ADR 0036), built-in `NativeHarnessDriver` (`native@1`) with layered context compaction checkpoints (ADR 0039), `HarnessRegistry`, and the optional `local-runner` embedded host/runner feature (ADR 0039). |
| `crates/ma-provider` | Provider routing and Anthropic Messages adapter over pinned `opencode-ai`, plus the configured Anthropic-compatible Models and legacy complete API clients. |
| `crates/ma-server`  | axum application: typed config with optional `runtide.toml` file and `config check`/`doctor` diagnostics, request pipeline (pre-auth rate limit, body limit, strict headers, credential dispatch, idempotency, no-store), HTTP handlers across all 14 implemented resource groups (including dreams/tunnels/user_profiles/complete), MCP runtime/vault resolver and OAuth refresh service, server-side web tool runtime (`web_fetch`/`web_search`, ADR 0044), deployment scheduler, harness scheduler, SSE streaming (shared per-session fan-out + LISTEN/NOTIFY wakeups + polling fallback + local lossy preview frames), `/healthz`, `/readyz`, `migrate`/`bootstrap` and admin HTTP client subcommands. |
| `crates/ma-worker`  | Separate official-protocol reference worker binary/library: poll/claim/heartbeat/stop, session event streaming, hydration of files/skills/memory stores/GitHub repositories, memory write-back, and `Sandbox` tools with local (development), container, and Kubernetes Pod (production) providers (persistent claim-labeled session containers/Pods; read-only resources mirrored outside the writable workdir). |

Dependency rule: `ma-api`, `ma-domain`, and `ma-tls` are leaves; `ma-store` depends on `ma-domain` and
`ma-tls`; `ma-harness` owns provider-neutral model/stream types (ADR 0035) and depends on
`ma-api`, `ma-domain`, `ma-tls`, plus the pinned `rmcp` transport; `ma-provider` depends on
`ma-harness` and encapsulates `opencode-ai`; `ma-server` depends on `ma-api`,
`ma-domain`, `ma-tls`, `ma-store`, `ma-harness`, and `ma-provider` (with no direct `opencode-ai` dependency);
`ma-worker` depends on `ma-api`, `ma-domain`, `ma-tls`, and HTTP/transport crates (no server, store,
harness, or provider dependency).

## ACP Lane A harness bridge

`ma-harness::acp` provides `AcpBridgeDriver`, a Lane A executable `HarnessDriver` and standard
Zed ACP v1 client (JSON-RPC 2.0, ADR 0037) that can drive upstream agents such as `opencode acp`,
`claude-code-acp`, `codex-acp`, and `gemini --experimental-acp`. Each `execute_step` renders the
system instructions, memory stores, and canonical `DriverStepInput.events` into a deterministic
full replay prompt and, when the trailing events are purely `user.message`, an incremental delta
prompt. A fresh ACP session (and ephemeral one-shot mode) runs `initialize` (integer
`protocolVersion: 1`, no client fs/terminal capabilities) once per process → `session/new` (`cwd`,
`mcpServers: []`) → `session/prompt` (camelCase `sessionId`, text content blocks); a live clean
pooled binding for the same Runtide session reuses its `acp_session_id` and sends only the
incremental prompt. The transport parses standard `session/update` notifications
(`agent_message_chunk` / `agent_thought_chunk` become previews; `tool_call` / `tool_call_update`
are recorded as structured diagnostics; `plan` and unknown updates are ignored).
`PromptResponse.stopReason` is mapped to provider-neutral finish reasons, with unknown values
mapped to `Other` rather than failing the session.

While a prompt is active, the stdio transport services agent-to-client requests immediately:
`session/request_permission` is answered with a standard `RequestPermissionResponse` selected by
`permission_mode` (`deny` default fail-closed, or explicit `allow_once`; no matching option returns
`cancelled`), and any other reverse request (for example `fs/*` or `terminal/*`) receives JSON-RPC
error `-32601` so the agent never hangs. Cancellation sends standard `session/cancel` with camelCase
`sessionId` and invalidates the pooled session binding; normal completion in ephemeral mode closes
the one-shot process without sending cancellation, while a pooled process stays alive and retains
its session binding until TTL/close/crash invalidation. Streamed deltas emit
`HarnessHost::emit_preview` events, and lease renewal, `user.interrupt` polling, bounded retries,
and step timeouts run around every transport.

Transports:

- `stdio`: persistent multiplexed process pool by default. Pool keys include workspace id, driver
  id/version, command/args, absolute `cwd`, permission mode, and an env-config digest; processes are
  never shared across workspaces unless `shared_trusted_execution_domain: true` explicitly declares
  one trusted execution domain. Each process runs standard `initialize` once and multiplexes up to
  `max_sessions_per_process` (default 16) ACP sessions across `max_processes` (default 1) processes
  per key. Capacity allocation is deterministic: reuse a live Runtide session binding first (only
  when the agent snapshot model matches and the incremental prompt is available), then an existing
  process with a free session slot, then evict the least-recently-used idle binding on that process
  key, then spawn up to `max_processes`, and finally queue on a capacity notification until a slot
  frees or the step deadline expires. Successful prompts keep an in-memory
  `runtide_session_id -> (process_id, acp_session_id)` binding for `idle_ttl_seconds` (default 300);
  every abnormal finish (timeout, `session/cancel`, protocol/transport error, partial-output
  failure, TTL eviction, process crash, or explicit pool close) invalidates the binding, and the
  next request transparently opens a fresh `session/new` with the full deterministic replay prompt.
  The read/write pump routes responses by JSON-RPC id, `session/update` notifications and reverse
  `session/request_permission` requests by `params.sessionId`, serializes outbound frames with
  monotonically increasing ids, fails only sessions attached to a crashed process, and keeps
  `AcpStepStream::cancel`/`close` scoped to one `acp_session_id` (`session/cancel` + state cleanup,
  never killing sibling sessions). `ephemeral: true` or `max_sessions_per_process: 0` falls back to
  one subprocess per step. Stdio always uses `env_clear()` with only configured/allowlisted env,
  bounded 4 MiB frames, redacted bounded stderr, `.kill_on_drop(true)`, and `AbortOnDrop` guards.
  `PooledStdioAcpTransport::close_pool()`/`AcpTransport::shutdown` explicitly stops and reaps all
  processes; otherwise idle processes are reaped by the idle TTL.
- `http`: POSTs JSON-RPC with HTTPS/SSRF validation, resolution checks, redirects disabled, bounded
  responses, and an optional redacted `SecretString` bearer token.

Standard model selection and observability:

- When `agent_snapshot.model` is a non-empty model id and `session/new` advertises a standard
  `Model`-category (or id `model`) `select` config option containing that value, Runtide sends the
  stable `session/set_config_option` request before `session/prompt`. Agents that omit the option
  or answer `-32601`/another JSON-RPC error keep their default model with a debug log; no vendor
  model naming is assumed and the session never aborts for model negotiation.
- Standard `usage_update.used`/`size` are context-window occupancy only and are exposed as
  `AcpContextUsage { used_tokens, window_tokens }` diagnostics; they are never mapped to
  `ModelUsage.input_tokens` or added to the usage ledger/token budgets. When `session/prompt`
  returns an optional `usage` extension object (`inputTokens`, `outputTokens`, and optional
  `cachedReadTokens`/`cachedWriteTokens`), Runtide maps those counts into `ModelUsage` and records
  them through the normal attempt, session-usage, and usage-ledger flow; absent or unknown usage
  remains `None`.
- Standard `tool_call`/`tool_call_update` updates are projected into structured acp-scoped
  `AcpToolCallObservation` diagnostics (id, title, name, kind, status, started/terminal pairing,
  raw input/output presence, content item count) and debug tracing. They are never projected into
  canonical `agent.tool_use`/`agent.mcp_tool_use` or result events, so canonical tool calls always
  stay paired and never trigger `MissingToolResult`; the official event wire shape is unchanged.

Generic ACP smoke and standalone runners:

- `scripts/smoke-acp.sh` is a vendor-neutral manual smoke for any local standard ACP v1 harness,
  parameterized by `ACP_HARNESS_ID`, `ACP_COMMAND`, `ACP_ARGS`, `ACP_CWD`, `ACP_ENV_ALLOWLIST`,
  `ACP_PERMISSION_MODE`, and pool settings. It verifies harness listing, agent creation/harness
  binding, two `user.message` rounds, mid-turn `user.interrupt`, event stream replay, and zero
  residual child processes in ephemeral mode; `--print-config` emits the matching
  `MA_ACP_HARNESSES_JSON`. Pooled mode (the server default) intentionally keeps idle children
  until `idle_ttl_seconds` (default 300) or server shutdown, so immediate zero residual processes
  after a script finishes is not the default behavior: use `ephemeral: true` /
  `max_sessions_per_process: 0`, or explicitly call `PooledStdioAcpTransport::close_pool()` /
  `AcpTransport::shutdown`.
- Production isolation: run each external ACP harness as its own independent runner container/Pod
  (its own filesystem, uid, CPU/memory limits, egress policy, and no control-plane database/KMS
  access), and connect the control plane over `HttpAcpTransport` (HTTPS with a bearer token, or an
  in-Pod sidecar bound to loopback when stdio is preferred). The control plane keeps scheduling,
  event log, and tool policy; the runner only hosts the ACP Agent. Typical stdio templates:

```json
[
  {"id":"codex","version":1,"description":"Codex ACP","transport":{"type":"stdio","command":"/usr/local/bin/codex-acp","args":[],"cwd":"/workspace","env_allowlist":["HOME","PATH"],"permission_mode":"deny","max_processes":1,"max_sessions_per_process":16,"idle_ttl_seconds":300}},
  {"id":"claude-code","version":1,"description":"Claude Code ACP","transport":{"type":"stdio","command":"/usr/local/bin/claude-code-acp","args":[],"cwd":"/workspace","env_allowlist":["HOME","PATH"],"permission_mode":"allow_once"}},
  {"id":"omp","version":1,"description":"OMP ACP","transport":{"type":"stdio","command":"/usr/local/bin/omp","args":["acp"],"cwd":"/workspace","env_allowlist":["HOME","PATH"],"permission_mode":"deny"}},
  {"id":"opencode","version":1,"description":"OpenCode ACP","transport":{"type":"stdio","command":"/usr/local/bin/opencode","args":["acp"],"cwd":"/workspace","env_allowlist":["HOME","PATH"],"permission_mode":"deny"}},
  {"id":"gemini","version":1,"description":"Gemini CLI ACP","transport":{"type":"stdio","command":"/usr/local/bin/gemini","args":["--experimental-acp"],"cwd":"/workspace","env_allowlist":["HOME","PATH"],"permission_mode":"deny"}}
]
```

ACP default capabilities are honest and fail-closed: `server_loop: true`, `interrupt: true`; all of
`worker_tool_dispatch`, `steering`, `custom_tools`, `tool_confirmation`, `mcp_tools`, `subagents`,
and `compaction` are `false` because standard ACP agents execute their own internal tool loop.
Configuration rejects attempts to enable unsupported capability flags. Agents using
`agent_toolset_20260401`, `always_ask`, custom tools, or MCP toolsets remain on another capable
harness (such as `native@1`).

`MA_ACP_HARNESSES_JSON` configures 0..N drivers (`id`, `version`, `description`, `transport`,
`capabilities`); `ma-server` registers them alongside `native@1` at startup through
`harness::registry_loader`. `stdio` requires an absolute `cwd` and command (production additionally
requires `MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true`); `http` `cwd` defaults to `/` and production
requires HTTPS public endpoints, rejecting private/localhost hosts. Example local development
configuration:

```json
[
  {
    "id": "opencode",
    "version": 1,
    "description": "OpenCode ACP agent",
    "transport": {
      "type": "stdio",
      "command": "/usr/local/bin/opencode",
      "args": ["acp"],
      "cwd": "/workspace",
      "env_allowlist": ["HOME", "PATH"],
      "permission_mode": "deny"
    }
  },
  {
    "id": "claude-code",
    "version": 1,
    "description": "Claude Code ACP adapter",
    "transport": {
      "type": "stdio",
      "command": "/usr/local/bin/claude-code-acp",
      "args": [],
      "cwd": "/workspace",
      "env_allowlist": ["HOME", "PATH"],
      "permission_mode": "allow_once"
    }
  }
]
```

## Multiagent coordinator and session threads

ADR 0045 defines the `coordinator` multiagent topology on `native@1` (`HarnessCapabilities::subagents`
is `true`; ACP and other drivers declaring `subagents: false` reject multiagent sessions at session
creation). Agent create/update validates the roster shape and resolves `{type:"agent",id}`/string and
`{type:"self"}` entries against workspace agent versions in one transaction, locking referenced rows
deterministically (`FOR KEY SHARE`, plus `FOR UPDATE` on the coordinator during updates) and
persisting only versioned `{type:"agent",id,version}` references. An update that omits `multiagent`
keeps the previous resolved roster (including a frozen `self` version); unresolved legacy rosters
remain readable but fail closed at session creation, as do archived/missing/nested members,
mixed-harness rosters, and conflicting roster skill versions. Session creation re-resolves the roster
into full `SessionThreadAgent` definitions in `sessions.agent_snapshot.multiagent` (using the
session-effective coordinator snapshot for `self`, including `agent_with_overrides`) while
`SessionThread.agent` strips `multiagent`. Coordinator and roster snapshots that declare the reserved
`delegate_to_agent` name as a custom tool or MCP toolset configuration fail closed at session
creation and on session tool updates.

Threads are durable rows in `session_threads` (one primary thread plus spawned children with
monotonic `spawn_seq`, `parent_thread_id`, `spawn_tool_use_id`, status, agent snapshot, internal
`stop_reason`, cumulative `usage`, timing `stats`, and `archived_at`). `GET /v1/sessions/{id}/threads`
lists the primary first, then children in ascending `spawn_seq` with an opaque cursor; get, archive,
thread events, and thread streams render `SessionThread` without internal fields. Archiving a child
thread requires write, rejects archived sessions, cancels its active run/tool calls, settles the
parent delegation call with an error result, wakes the waiting parent, emits a cross-posted
`session.thread_status_terminated`, freezes duration stats, and is idempotent; archiving the primary
thread returns `409 conflict_error`; session archive/termination cancels active thread runs and
terminates every non-terminated child thread—including idle and `requires_action` children—emitting
one `session.thread_status_terminated` per child (archived children are already terminated and
receive no second event), while session deletion removes the session and its cascaded thread/run
rows.

One session log stores thread events once with `session_events.primary_visible` set at insert.
Primary/session reads and SSE return rows where `primary_visible = true`; child reads/streams return
rows owned by that thread. Child `agent.tool_use`, `agent.mcp_tool_use` (when `ask`),
`agent.custom_tool_use`, status events, tool results, and routed settle events are visible on the
primary stream; the primary projection adds `session_thread_id` to cross-posted child tool-use
events while child views omit it, and the stored child payload is never mutated. Child messages,
thinking, MCP results, errors, spans, and child-directed `user.*` events other than settles stay on
the child stream. Routed child settle events (`user.tool_confirmation`, `user.tool_result`,
`user.custom_tool_result`) accept optional `session_thread_id` (matching official write schemas),
resolve the owning thread from `harness_tool_calls` when omitted, are stored with
`primary_visible = true` and `session_thread_id` in both views, and reject missing/archived/mismatched
targets fail-closed. `user.interrupt` with `session_thread_id` targets one thread; without it, a
single broadcast interrupt is stored on the primary thread and observed by every active non-archived
thread run; targeted interrupts on an idle `requires_action` thread preserve the existing no-op
behavior.

`native@1` exposes the server-internal `delegate_to_agent` tool only on a coordinator's primary
thread when capabilities declare `subagents: true`. Delegation validation runs before the atomic
mixed-call commit; invalid calls settle as error tool results without spawning. One transaction
persists the model output, tool-use events, built-in/custom/MCP/web/subagent tool-call rows, spawned
child rows/runs, and official thread lifecycle/message events; a failed commit rolls back completely.
Each child is a durable `harness_runs` row with its own lease/epoch fencing, snapshot, and thread
event context, capped by `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` (1-25, default 8) and
`MA_MULTIAGENT_MAX_THREADS_PER_SESSION` (1-1000, default 64). Parent mixed-call turns park in the
highest-priority wait state (`waiting_confirmation` > `waiting_custom_tool` > `waiting_worker` >
`waiting_thread`), release their lease, and settle each call independently, starting the next model
step only after every call is terminal. Child completion emits idle/status/message events, wakes the
parent, and settles the delegation tool result with the child's final text (bounded to 64 KiB);
child failures emit child-stream errors and settle the parent call with a bounded error without
terminating the parent. Recovery resolves open delegation calls from durable child state, and a
parent lease loss never cancels children.

All threads share the session environment, worker sandbox, attached resources, and vault
credentials. `environment_work` is owned by the session aggregate: the first built-in call from any
thread creates/reuses it and automatic stop is suppressed while another non-archived thread still
needs work. `ma-worker` executes built-in tool calls from cross-posted child events, blocks an
unconfirmed `always_ask` call only for its own `session_thread_id`, and echoes `session_thread_id`
on `user.tool_result` while servers also route results by tool-call id when it is omitted. Worker
hydration loads the deduplicated union of coordinator and resolved roster custom skills and fails
closed on version or directory conflicts; unmodified official Python/TypeScript/Go and `ant`
workers hydrate only top-level `session.agent.skills`. Thread `status`/`usage`/`stats` are updated
from harness commits for both primary and child threads; usage snapshots cumulative model attempts
on first idle/transition, `stats` is null before the first status transition, `startup_seconds`
records elapsed time from thread creation to the primary thread's first `running` transition (and
`0` for child threads, which start immediately), and archived or terminated child stats freeze
`duration_seconds` and `active_seconds`. Session usage aggregates all attempts; workspace budget
exhaustion terminates active child threads and settles their parent calls with a budget error while
the session pauses at `budget_reached`.

## Server-side web tools

`agent_toolset_20260401` includes `web_fetch` and `web_search` alongside the six worker sandbox
tools (ADR 0044). The server harness executes them in-process: it never dispatches them to
`environment_work` or a worker sandbox, and workers ignore `agent.tool_use` events for those tool
names. Calls use canonical `agent.tool_use`/`agent.tool_result` events and persist
`harness_tool_calls` rows with family `web` (`work_id` always null).

`web_fetch` fetches one HTTP(S) URL with a 2048-character URL limit, manual redirects bounded by
`MA_WEB_FETCH_MAX_REDIRECTS` (default 3, maximum 10), a total operation timeout of
`MA_WEB_TIMEOUT_SECONDS` (default 30), and chunked body reads truncated at
`MA_WEB_FETCH_MAX_BYTES` (default 1 MiB). Every hop resolves the host with a bounded timeout,
rejects embedded credentials, and pins the client to addresses checked by
`ma_domain::net::is_global_ip`; in the `production` profile non-global addresses are rejected
unless the host is in `MA_WEB_ALLOWED_HOSTS`. Text-like content types only are accepted; results
include final URL, status, content type, truncation flag, and body. `web_search` posts
`{"query", "max_results"}` JSON to the configured `MA_WEB_SEARCH_ENDPOINT` (Tavily-compatible
`results` response) with optional `Authorization: Bearer` from `MA_WEB_SEARCH_API_KEY`, returning
up to five canonical `search_result` content blocks. In production the search endpoint must use
HTTPS. An unset search endpoint fails closed with a typed `web_search_error: unavailable` tool
result. Failed web calls always return an `agent.tool_result` error (`is_error: true`) formatted
`web_fetch_error: <code>: <message>` or `web_search_error: <code>: <message>` using official
error-code spellings; credentials and upstream response bodies are never included.

`always_allow` web calls commit a `dispatched` call row before the request and execute under lease
and interrupt fencing; `always_ask` calls park as `pending_confirmation`/`requires_action` and are
revalidated against the current agent snapshot when confirmed. Lease loss leaves the call
dispatched and recovery closes it with the standard unknown-outcome error; interrupts close open
web calls with the standard interrupted result. Managed Agents usage events have no web-request
counter fields, so no synthetic usage is recorded.

## Request pipeline

All `/v1/**` API routes pass through a pre-authentication limiter
(`MA_AUTH_RATE_LIMIT_PER_MINUTE`, `MA_AUTH_MAX_CONCURRENT`) that rejects excess requests with
`429 rate_limit_error` and `Retry-After` before credential extraction; `/healthz`, `/readyz`, and
`/metrics` are exempt so API bursts or shared SNAT peer IPs cannot trigger probe failures. The
limiter keeps one in-memory token bucket per TCP peer IP (`ConnectInfo`) per server replica with
bounded per-entry eviction (idle refilled buckets first, then the least-depleted bucket). The
bucket key is only the
TCP peer IP: client-supplied headers such as `X-Forwarded-For` are ignored, and PROXY protocol
headers are not parsed or accepted, so ingress header forwarding does not change the bucket key.
Only an L4 path that preserves the client source address gives each client its own bucket. The
Helm chart renders `server.service.type` (default `ClusterIP`) and templates
`server.service.externalTrafficPolicy` for `LoadBalancer`/`NodePort` Services. Those types default
to `externalTrafficPolicy: Cluster` and SNATs unless the values set it to `Local`;
`externalTrafficPolicy` is applied only to `NodePort`/`LoadBalancer` Services. Use an L4 path that
preserves the client source address (the client TCP connection terminates at the pod). Setting
`externalTrafficPolicy: Local` on an L7 ingress controller's own Service does not change the peer
IP `ma-server` sees. Direct L4 traffic must also be admitted by `networkPolicy.server.ingressFrom`
(the default admits same-namespace worker pods and the `ingress-nginx` namespace), for example by
adding a selector or `ipBlock`; when `networkPolicy.enabled` is true (the default), the server
NetworkPolicy drops direct L4 traffic otherwise. On cloud load balancers using pod-target modes,
the node/pod firewall or security group must allow the preserved client source address. Otherwise,
behind ingress, ClusterIP, load balancers, or SNAT, all clients share the peer IP and therefore
one bucket per replica.
`MA_AUTH_RATE_LIMIT_PER_MINUTE` (default `600`/minute) is therefore sized for the aggregate
request rate behind those hops as the primary control. Tracked client buckets are
bounded by the compile-time constant `MAX_TRACKED_CLIENTS=4096` (not configurable via env or Helm
values); at capacity the server drops idle buckets that have refilled to capacity, then evicts one
least-depleted bucket, preserving active throttling state. Every `/v1/**` request then
passes through `ma-server::middleware::api_pipeline` and receives `Cache-Control: no-store` and
`Pragma: no-cache`:

1. Body is buffered with a hard size cap (`MA_MAX_BODY_BYTES`, default 10 MiB); overflow returns
   `413 request_too_large`.
2. Managed Agents headers are validated: `anthropic-beta` must include
   `managed-agents-2026-04-01` on Managed Agents routes; `mcp-tunnels-2026-06-22` on tunnel routes;
   `dreaming-2026-04-21` or `managed-agents-2026-04-01` on dream routes; memory-store routes also
   accept `agent-memory-2026-07-22`; Files/Skills/Models/User profiles/Complete routes accept the
   official SDK's omitted header (ADR 0012, ADR 0029). Admin extension paths under
   `/v1/runtide/admin/**` are exempt; `anthropic-version`, when present, must be `2023-06-01` or
   `2026-10-21`.
3. Credentials dispatch by prefix and route family (ADR 0010): workspace API keys
   (`x-api-key` or Bearer `ma_key_...`), environment service keys (Bearer `ma_env_...`, only on
   their environment's work queue/claim routes), and claim-bound session tokens (Bearer `ma_st_...`,
   only on worker-reachable session routes plus the claim's heartbeat/stop). Work retrieve/update
   (`/work/{work_id}`) use workspace API keys; list/poll/stats/ack/heartbeat/stop use environment
   keys, with heartbeat/stop also accepting the bound session token. Malformed credential shapes
   are rejected before database lookup. Missing/invalid credentials return `401 authentication_error`;
   valid credentials outside scope return `403`. When `anthropic-workspace-id` is present it must
   equal the credential's workspace, otherwise `404 not_found_error`.
4. Handlers require the matching scope (`workspace_read`, `workspace_write`, `workspace_admin`,
   `environment_work`, or `session_claimed`).
5. Write requests with `Idempotency-Key` acquire a Postgres advisory lock on the dedicated lock pool
   (`MA_IDEMPOTENCY_LOCK_CONNECTIONS`), replay a matching stored response, return `409` for a
   payload mismatch, or execute and store the response (status < 500) for 24 hours.

## HTTP surface

| Area | Routes |
| --- | --- |
| Probes | `GET /healthz` (200 `{"status":"ok"}`), `GET /readyz` (200 ready; 503 `api_error` when the database is unreachable or schema is behind) |
| Agents | `POST/GET /v1/agents`, `GET/POST /v1/agents/{id}`, `POST /v1/agents/{id}/archive`, `GET /v1/agents/{id}/versions` |
| Environments | `POST/GET /v1/environments`, `GET/POST/DELETE /v1/environments/{id}`, `POST /v1/environments/{id}/archive` |
| Files | `POST/GET /v1/files` (multipart field `file`), `GET/DELETE /v1/files/{id}`, `GET /v1/files/{id}/content` |
| Memory stores | `POST/GET /v1/memory_stores`, `GET/POST/DELETE /v1/memory_stores/{id}`, `POST /v1/memory_stores/{id}/archive`, `POST/GET /v1/memory_stores/{id}/memories`, `GET/POST/DELETE /v1/memory_stores/{id}/memories/{memory_id}`, `GET /v1/memory_stores/{id}/memory_versions`, `GET /v1/memory_stores/{id}/memory_versions/{version_id}`, `POST .../redact` |
| Skills | `POST/GET /v1/skills` (multipart `files` + optional `display_title`), `GET/DELETE /v1/skills/{id}`, `POST/GET /v1/skills/{id}/versions`, `GET/DELETE /v1/skills/{id}/versions/{version}`, `GET .../content` (zip) |
| Vaults | `POST/GET /v1/vaults`, `GET/POST/DELETE /v1/vaults/{id}`, `POST /v1/vaults/{id}/archive`, `POST/GET /v1/vaults/{id}/credentials`, `GET/POST/DELETE /v1/vaults/{id}/credentials/{credential_id}`, `POST .../archive`, `POST .../mcp_oauth_validate` |
| Models | `GET /v1/models`, `GET /v1/models/{model_id}` (provider proxy; `?beta=true` accepted) |
| Deployments | `POST/GET /v1/deployments`, `GET/POST /v1/deployments/{id}`, `POST .../archive`, `POST .../pause`, `POST .../unpause`, `POST .../run` |
| Deployment runs | `GET /v1/deployment_runs`, `GET /v1/deployment_runs/{id}` |
| Dreams | `POST/GET /v1/dreams`, `GET /v1/dreams/{id}`, `POST /v1/dreams/{id}/cancel`, `POST /v1/dreams/{id}/archive` |
| Tunnels | `POST/GET /v1/tunnels`, `GET /v1/tunnels/{id}`, `POST .../archive`, `POST .../reveal_token`, `POST .../rotate_token`, `POST/GET .../certificates`, `GET .../certificates/{certificate_id}`, `POST .../certificates/{certificate_id}/archive` |
| User profiles | `POST/GET /v1/user_profiles`, `GET/POST /v1/user_profiles/{id}`, `POST /v1/user_profiles/{id}/enrollment_url` |
| Legacy completions | `POST /v1/complete` (configured provider proxy; streaming rejected) |
| Sessions | `POST/GET /v1/sessions` (list accepts `deployment_id`), `GET/POST/DELETE /v1/sessions/{id}`, `POST /v1/sessions/{id}/archive`, `POST/GET /v1/sessions/{id}/events`, `GET /v1/sessions/{id}/events/stream` |
| Session resources | `POST/GET /v1/sessions/{id}/resources`, `GET/POST/DELETE /v1/sessions/{id}/resources/{resource_id}` |
| Session threads | `GET /v1/sessions/{id}/threads`, `GET /v1/sessions/{id}/threads/{thread_id}`, `POST .../archive`, `GET .../events`, `GET .../stream` |
| Environment work | `GET /v1/environments/{id}/work`, `GET .../work/stats`, `GET .../work/poll`, `GET/POST .../work/{work_id}`, `POST .../work/{work_id}/ack`, `POST .../heartbeat`, `POST .../stop` |
| Admin extension | `GET/POST(/PATCH) /v1/runtide/admin/workspaces`, `GET/POST/DELETE /v1/runtide/admin/api_keys[/{id}]`, `GET/POST /v1/runtide/admin/environments/{id}/keys`, `DELETE .../keys/{key_id}`, `GET /v1/runtide/admin/harnesses`, `GET/PUT /v1/runtide/admin/workspaces/harness`, `GET/PUT /v1/runtide/admin/agents/{id}/harness` |
| Unknown / wrong method | `404 not_found_error` / `405 invalid_request_error` in the error envelope |

Every non-2xx response uses `ma_api::ApiError::envelope`. Internal error details are logged via
`tracing` and never returned to callers.

## Persistence, blobs, and secrets

- `ma-server migrate` applies pending migrations from `migrations/` and exits; the serving process
  migrates at startup only with `MA_AUTO_MIGRATE=true` (default `false`). `/readyz` compares the
  full embedded migration set (version, order, and checksum) against `_sqlx_migrations` and fails
  while any migration is missing, unsuccessful, out of order, or checksum-mismatched.
- `ma-server validate-constraints` runs `ALTER TABLE ... VALIDATE CONSTRAINT` for every `NOT VALID`
  foreign key in the current schema inside one transaction and exits; it fails without validating
  any constraint when a legacy row still violates one.
- Tables: `idempotency_keys`, `workspaces`, `api_keys`, `audit_log`, `agents`, `agent_versions`,
  `environments`, `files`, `memory_stores`, `memories`, `memory_versions`, `skills`,
  `skill_versions`, `vaults`, `credentials`, `workspace_data_keys`, `workspace_data_key_versions`, `sessions`,
  `session_threads`, `session_events`, `session_resources`, `environment_work`,
  `environment_work_workers`, `session_tokens`, `environment_keys`, `harness_runs`,
  `harness_model_attempts`, `harness_tool_calls`, `event_outbox`, `deletion_tombstones`,
  `principals`, `principal_roles`, `workspace_limits`, `workspace_rate_windows`, `usage_ledger`,
  `model_prices`, `organizations`, `deployments`, `deployment_resource_secrets`,
  `deployment_runs`, `dreams`, `tunnels`, `tunnel_certificates`, `user_profiles`, and
  `user_profile_enrollment_urls`. Archiving or terminating a
  session stops its active work and revokes its session tokens in the same transaction. Every workspace-owned table
  carries `workspace_id` and queries filter by it. Migration `0011_workspace_referential_integrity.sql`
  adds `workspace_id` foreign keys to `workspaces(id)` with `ON DELETE CASCADE` and composite
  `(workspace_id, id)` parent keys with `(workspace_id, ...)` child foreign keys so Postgres rejects
  cross-workspace parent-child references. Those foreign keys are added `NOT VALID`, so legacy
  orphan rows are not revalidated while all new inserts and updates are enforced. Migrations
  `0014_rls_and_identity.sql`, `0015_operations.sql`, and `0022_multiversion_dek.sql` enable and
  force PostgreSQL row-level security on workspace-owned tables with policies keyed on
  `current_setting('app.workspace_id', true)`. In `MA_DATABASE_POOL_MODE=direct` (default), request
  handlers run inside a task-local workspace context applied by the primary pool's `before_acquire`
  hook, while `MA_DATABASE_POOL_MODE=transaction_pooler` (ADR 0034) disables prepared-statement
  caches and session-scoped pool hooks, scopes every workspace query with transaction-local
  `set_config('app.workspace_id', ..., true)` via `Store::begin_scoped_tx`/`Store::scoped_conn`,
  and routes `LISTEN`/`NOTIFY` over a direct `MA_DATABASE_LISTEN_URL` connection. Privileged
  background workers (outbox, retention, dead-worker recovery, maintenance) use
  `MA_DATABASE_BACKGROUND_URL` (required in production; development falls back to `MA_DATABASE_URL`)
  under a separate BYPASSRLS role with RLS pool hooks disabled and a lazy lock pool. The background
  role bypasses RLS by design; the application role must be non-owner and non-BYPASSRLS for RLS to
  confine requests, migrate with `MA_DATABASE_MIGRATE_URL`, and be granted `EXECUTE` on the four
  security-definer pre-context auth helpers (the migration grants a role named `runtide_app` when
  present). OIDC subject mappings are workspace-scoped by migration
  `0021_oidc_principal_workspace_scope.sql`; new principals start as read-only viewers and
  existing mappings keep their managed roles. Tunnel connector tokens are encrypted with the
  workspace DEK/AAD; enrollment URL tokens are stored only as SHA-256 hashes. Expired `idempotency_keys` rows are deleted in
  bounded `FOR UPDATE SKIP LOCKED` batches by a background maintenance task started by `ma-server`
  (every 5 minutes while serving, stopping on shutdown), and expired `stopping` environment work is
  finalized by the background reaper every 5 seconds in workspace-scoped batches. Legacy
  single-column foreign keys covered by the composite workspace foreign keys are removed by
  migrations `0043`-`0046`, and audited index additions/redundancy removals are governed by
  migrations `0024`-`0042` (ADR 0038). Canonical session events are mirrored to a transactional `event_outbox` by a background worker, and retention sweeps mark and physically purge expired sessions/events under workspace policy overrides with deletion tombstones recorded for restore reconciliation.
- Blobs: `BlobStore` is implemented on the `object_store` crate as `LocalBlobStore` (development,
  `object_store::local::LocalFileSystem`) and `S3BlobStore` (`object_store::aws::AmazonS3` against
  an S3-compatible endpoint, path-style with `allow_http` only for loopback development endpoints;
  production requires an `https` endpoint without credentials/query/fragment). Object
  keys are `<workspace_id>/<sha256>/<record_id>` so deleting one record never removes bytes
  another record still references. Uploaded files and skill zip bundles share this store.
- Credentials: each workspace gets a 32-byte DEK wrapped by the `Kms` trait with active metadata in
  `workspace_data_keys` (`encryption_version`, `kek_id`, `kek_version`, `dek_version`, `status`,
  `wrapped_dek`, and timestamps) and multi-version history in `workspace_data_key_versions`
  (ADR 0033, migration `0022_multiversion_dek.sql`). Encrypted rows in `credentials`,
  `session_resources`, `deployment_resource_secrets`, and `tunnels` record their `*_dek_version`,
  enabling zero-downtime two-phase DEK rotation (`begin_rotate_workspace_dek`, bounded
  `FOR UPDATE SKIP LOCKED` re-encryption batches that skip credentials with live OAuth refresh
  leases, and `retire_workspace_dek_version`) while older ciphertexts remain readable. Unwrapped
  DEKs are held in a bounded, zeroizing in-process TTL cache (`MA_DEK_CACHE_TTL_SECONDS`, default
  `120`, `0` disables caching) so KMS HTTP calls stay outside open database transactions. Local
  development uses `LocalKms` derived from `MA_KMS_MASTER_KEY`; the `production` deployment profile
  requires `MA_KMS_PROVIDER=vault` with Vault Transit settings (`MA_VAULT_ADDR`,
  `MA_VAULT_TOKEN`, `MA_VAULT_TRANSIT_KEY`, optional `MA_VAULT_NAMESPACE`). `VaultTransitKms`
  rejects non-loopback plaintext `http://` addresses and retries transient transport/429/5xx
  failures with bounded backoff. Auth payloads are encrypted with AES-256-GCM using AAD
  `workspace_id:credential_id:auth` and responses expose only non-secret fields; OAuth refresh
  and live validation use an owner-fenced credential lease and CAS persistence (ADR 0030). Workspace,
  environment, and session credentials are stored as SHA-256 hashes; environment/session tokens are
  never returned after issuance.
- `ma-server bootstrap --workspace-name <name> [--admin]` creates or finds the workspace, issues one
  API key (plaintext printed once), and records audit entries. `api-key`, `env-key`, and `workspace`
  subcommands call the `/v1/runtide/admin/**` HTTP API with an admin key (`--api-key`/`MA_API_KEY`,
  `--base-url`/`MA_BASE_URL`). Admin CLI credentials never fall back to model-provider
  `ANTHROPIC_*` variables, redirects are disabled, and plaintext `http` is accepted only for
  loopback URLs.
- Backup and restore use the scripts and runbook in [`backup-restore.md`](backup-restore.md):
  `scripts/backup-lib.sh`, `scripts/backup-postgres.sh`, `scripts/backup-set.sh`,
  `scripts/verify-backup-set.sh`, `scripts/restore-postgres.sh`, `scripts/restore-drill.sh` (JSON
  evidence report/RPO/RTO), `scripts/pitr-archive.sh`, `scripts/pitr-basebackup.sh`, and
  `scripts/pitr-restore.sh` cover custom-format dumps, backup sets with manifest/blob/KMS
  references, checksum verification, tombstone reconciliation, a temporary-database restore drill,
  WAL archiving, and PITR staging. Kubernetes templates are under `deploy/backup/`. Target-topology
  scheduling, WAL archive offsite copy, blob-store and KMS-material backup, and the production
  RPO/RTO verification remain deployment-operator responsibilities.

## Configuration

`ma-server` loads configuration with this precedence: built-in defaults < declarative config file <
`MA_*` environment variables < explicit CLI flags (currently the global `--config <path>` flag
selects the file; there are no per-setting CLI flags). The config file is optional: `--config <path>`
overrides `MA_CONFIG_FILE`, which overrides `runtide.toml` in the working directory. An absent
default file is ignored; a file selected by `--config` or `MA_CONFIG_FILE` must exist and parse.
The selected file must be a regular file (symlinks are rejected). Because it may contain secrets,
restrict it to mode `0600`; group/other-accessible permissions produce a warning in development and
are rejected under `deployment_profile = "production"`.

The file is a flat TOML subset: top-level `key = value` entries with `#` comments, an optional UTF-8
BOM, and quoted string,
boolean, integer, or float values. Table headers and arrays are rejected. Keys map one-to-one onto
the `MA_*` variables below; file values use the same parsing, validation, and deployment-profile
checks as environment values, and secrets are never logged or printed.

| Config-file key | Environment variable |
| --- | --- |
| `database_url` | `MA_DATABASE_URL` |
| `database_background_url` | `MA_DATABASE_BACKGROUND_URL` |
| `database_migrate_url` | `MA_DATABASE_MIGRATE_URL` |
| `database_listen_url` | `MA_DATABASE_LISTEN_URL` |
| `database_pool_mode` | `MA_DATABASE_POOL_MODE` |
| `retention_interval_seconds` | `MA_RETENTION_INTERVAL_SECONDS` |
| `bind_addr` | `MA_BIND_ADDR` |
| `auto_migrate` | `MA_AUTO_MIGRATE` |
| `lock_connections` | `MA_IDEMPOTENCY_LOCK_CONNECTIONS` |
| `max_connections` | `MA_DATABASE_MAX_CONNECTIONS` |
| `database_acquire_timeout_ms` | `MA_DATABASE_ACQUIRE_TIMEOUT_MS` |
| `max_body_bytes` | `MA_MAX_BODY_BYTES` |
| `kms_provider` | `MA_KMS_PROVIDER` |
| `kms_master_key` | `MA_KMS_MASTER_KEY` |
| `vault_addr` | `MA_VAULT_ADDR` |
| `vault_token` | `MA_VAULT_TOKEN` |
| `vault_transit_key` | `MA_VAULT_TRANSIT_KEY` |
| `vault_namespace` | `MA_VAULT_NAMESPACE` |
| `dek_cache_ttl_seconds` | `MA_DEK_CACHE_TTL_SECONDS` |
| `deployment_profile` | `MA_DEPLOYMENT_PROFILE` |
| `blob_backend` | `MA_BLOB_BACKEND` |
| `blob_dir` | `MA_BLOB_DIR` |
| `s3_endpoint` | `MA_S3_ENDPOINT` |
| `s3_bucket` | `MA_S3_BUCKET` |
| `s3_region` | `MA_S3_REGION` |
| `s3_access_key_id` | `MA_S3_ACCESS_KEY_ID` |
| `s3_secret_access_key` | `MA_S3_SECRET_ACCESS_KEY` |
| `server_base_url` | `MA_SERVER_BASE_URL` (falls back to `MA_BASE_URL`) |
| `model_provider` | `MA_MODEL_PROVIDER` |
| `anthropic_api_key` | `MA_ANTHROPIC_API_KEY` (environment fallback `ANTHROPIC_API_KEY`) |
| `anthropic_base_url` | `MA_ANTHROPIC_BASE_URL` (environment fallback `ANTHROPIC_BASE_URL`) |
| `harness_lease_ttl_seconds` | `MA_HARNESS_LEASE_TTL_SECONDS` |
| `harness_max_model_attempts` | `MA_HARNESS_MAX_MODEL_ATTEMPTS` |
| `harness_model_timeout_seconds` | `MA_HARNESS_MODEL_TIMEOUT_SECONDS` |
| `harness_concurrency` | `MA_HARNESS_CONCURRENCY` |
| `mcp_allowed_hosts` | `MA_MCP_ALLOWED_HOSTS` |
| `oidc_issuer` | `MA_OIDC_ISSUER` |
| `oidc_audience` | `MA_OIDC_AUDIENCE` |
| `oidc_jwks_uri` | `MA_OIDC_JWKS_URI` |
| `oidc_workspace_claim` | `MA_OIDC_WORKSPACE_CLAIM` |
| `oidc_roles_claim` | `MA_OIDC_ROLES_CLAIM` |
| `oidc_subject_claim` | `MA_OIDC_SUBJECT_CLAIM` |
| `log_format` | `MA_LOG_FORMAT` |
| `metrics_token` | `MA_METRICS_TOKEN` |
| `otel_exporter_otlp_endpoint` | `MA_OTEL_EXPORTER_OTLP_ENDPOINT` |
| `otel_service_name` | `MA_OTEL_SERVICE_NAME` |
| `otel_sample_rate` | `MA_OTEL_SAMPLE_RATE` |
| `auth_rate_limit_per_minute` | `MA_AUTH_RATE_LIMIT_PER_MINUTE` |
| `auth_max_concurrent` | `MA_AUTH_MAX_CONCURRENT` |
| `acp_harnesses_json` | `MA_ACP_HARNESSES_JSON` |
| `acp_allow_stdio_in_production` | `MA_ACP_ALLOW_STDIO_IN_PRODUCTION` |
| `web_allowed_hosts` | `MA_WEB_ALLOWED_HOSTS` |
| `web_timeout_seconds` | `MA_WEB_TIMEOUT_SECONDS` |
| `web_fetch_max_bytes` | `MA_WEB_FETCH_MAX_BYTES` |
| `web_fetch_max_redirects` | `MA_WEB_FETCH_MAX_REDIRECTS` |
| `web_search_endpoint` | `MA_WEB_SEARCH_ENDPOINT` |
| `web_search_api_key` | `MA_WEB_SEARCH_API_KEY` |
| `multiagent_max_concurrent_threads` | `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` |
| `multiagent_max_threads_per_session` | `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` |

Example `runtide.toml`:

```toml
deployment_profile = "development"
database_url = "postgres://runtide:runtide@localhost:5432/runtide"
bind_addr = "127.0.0.1:8080"
max_connections = 10
kms_provider = "local"
blob_backend = "local"
blob_dir = "./data/blobs"
```

Validate effective configuration without requiring database connectivity:

```bash
ma-server config check [--explain] [--config <path>]
```

`config check` loads defaults, the selected config file, and the environment, runs
`validate_runtime()`, and prints every effective setting with its source (`default`, `file`, `env`,
or `cli`) while redacting secret values as `<redacted>`/`<unset>`. `--explain` adds setting
descriptions, precedence and security warnings, and remediation text for invalid values; the command
exits nonzero when configuration cannot be loaded or fails runtime validation.

Run one-shot diagnostics without mutating state:

```bash
ma-server doctor [--json] [--config <path>]
```

`doctor` validates configuration and checks the local blob directory's existence and permissions
(without creating it), configured blob backend settings (local or S3 client construction), KMS
settings (local master key or Vault Transit client construction), Postgres connectivity, and schema
readiness against `_sqlx_migrations`. Text output prints `PASS`/`WARN`/`FAIL`/`SKIP` rows with
actionable remediation; `--json` emits `{ "ok": bool, "checks": [...] }`. Output is secret-safe and
the command exits nonzero when any check fails.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `MA_CONFIG_FILE` | no | `runtide.toml` if present | Optional path to the declarative TOML configuration file; overridden by `--config <path>` |
| `MA_DATABASE_URL` | yes | — | Primary Postgres connection string (application role) |
| `MA_DATABASE_BACKGROUND_URL` | production | primary URL | Privileged/BYPASSRLS connection string for outbox, retention, maintenance, and dead-worker recovery; required in production |
| `MA_DATABASE_MIGRATE_URL` | migrate/validate | primary URL | Privileged schema-owner/BYPASSRLS connection string for `ma-server migrate` and `validate-constraints` |
| `MA_RETENTION_INTERVAL_SECONDS` | no | `300` | Retention/tombstone sweep interval in seconds |
| `MA_BIND_ADDR` | no | `127.0.0.1:8080` | HTTP listen address |
| `MA_SERVER_BASE_URL` | no | `http://127.0.0.1:8080` (or `MA_BASE_URL` fallback) | Public base URL for absolute server URLs (for example user-profile enrollment links); https required in production |
| `MA_AUTH_RATE_LIMIT_PER_MINUTE` / `MA_AUTH_MAX_CONCURRENT` | no | `600` / `128` | Pre-authentication request budget per TCP peer IP per server replica for `/v1/**` routes (probes exempt; size for aggregate traffic behind ingress/SNAT) and global concurrent authentication-attempt budget |
| `MA_DEPLOYMENT_PROFILE` | no | `production` | `production` requires Vault Transit KMS + S3 blobs (server) and container or kubernetes sandbox + https worker URL (worker) with a unique worker identity (`MA_WORKER_ID`/`--worker-id`, stable per worker for crash reconciliation), plus https for server base URL/OIDC/S3/OTLP, a separate background DB role, and `MA_AUTO_MIGRATE=false`; `development` allows local providers and loopback HTTP |
| `MA_SANDBOX_PROVIDER` | no | `local` | Worker sandbox provider: `container` or `kubernetes` required in production, `local` allowed only with `development` |
| `MA_SANDBOX_CONTAINER_IMAGE` / `MA_SANDBOX_CONTAINER_RUNTIME` / `MA_SANDBOX_CONTAINER_CPUS` / `MA_SANDBOX_CONTAINER_MEMORY_MB` / `MA_SANDBOX_CONTAINER_PIDS_LIMIT` / `MA_SANDBOX_CONTAINER_DISK_MB` / `MA_SANDBOX_CONTAINER_EGRESS` | container or kubernetes | — / `docker` / `1.0` / `512` / `256` / `1024` / `none` | Container sandbox image/runtime selector (`docker` uses the Docker API socket; `podman`/absolute path invokes the CLI) and shared resource limits (CPU, memory, PID, storage quota; also used by the Kubernetes provider). Egress mode (`none` or `proxied`; `proxied` is container-only) |
| `MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST` / `MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP` / `MA_SANDBOX_CONTAINER_EGRESS_*_TIMEOUT_SECONDS` / `MA_SANDBOX_CONTAINER_EGRESS_MAX_*` / `MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS` / `MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT` / `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED` | proxied | empty / `false` / `5` / `10` / `120` / `32` / `32768` / `16777216` / `67108864` / `86400` / `3128` / `false` | Proxied egress exact `host[:port]` allowlist, development-only plaintext HTTP opt-in, bounded proxy timeouts/concurrency/header and body sizes, ephemeral CA lifetime, fixed gateway listener port (`>= 1024`), and ADR 0042 host/network firewall acknowledgement required when `proxied`; validated at startup |
| `MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS` / `MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS` / `MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS` | no | `8` / `1800` / `10` | Persistent session container/Pod lifecycle bounds: per-worker cap, idle reclamation timeout, and force-removal cleanup timeout (validated at startup; shared by container and kubernetes providers) |
| `MA_SANDBOX_KUBERNETES_IMAGE` / `MA_SANDBOX_KUBERNETES_NAMESPACE` / `MA_SANDBOX_KUBERNETES_API_URL` / `MA_SANDBOX_KUBERNETES_TOKEN_FILE` / `MA_SANDBOX_KUBERNETES_CA_CERT_FILE` / `MA_SANDBOX_KUBERNETES_WORK_VOLUME` / `MA_SANDBOX_KUBERNETES_NODE_NAME` / `MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED` | kubernetes | — / — / `https://kubernetes.default.svc` / `/var/run/secrets/kubernetes.io/serviceaccount/token` / `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` / — / — / `false` | Kubernetes Pod sandbox provider (ADR 0043): image, sandbox namespace, `https` API URL (production), per-request ServiceAccount token file, CA bundle, shared work volume (`pvc:<claim>` or `hostPath:<absolute path>`), worker node pinning for `hostPath`, and required PID/disk/NetworkPolicy enforcement acknowledgement. `proxied` egress is rejected; the worker creates per-Pod deny-all NetworkPolicies |
| `MA_AUTO_MIGRATE` | no | `false` | Apply migrations at startup (development only) |
| `MA_DATABASE_MAX_CONNECTIONS` | no | `10` | Primary Postgres connection pool size per server replica |
| `MA_DATABASE_ACQUIRE_TIMEOUT_MS` | no | `5000` | Postgres pool acquire timeout in milliseconds |
| `MA_DATABASE_POOL_MODE` | no | `direct` | Postgres pool topology: `direct` (direct Postgres with RLS pool hooks) or `transaction_pooler` (PgBouncer transaction pooling: prepared-statement cache disabled, transaction-local `set_config`, dedicated `MA_DATABASE_LISTEN_URL`) |
| `MA_DATABASE_LISTEN_URL` | transaction_pooler | primary/background URL | Direct Postgres connection string dedicated to `LISTEN`/`NOTIFY`; required when `MA_DATABASE_POOL_MODE=transaction_pooler` |
| `MA_IDEMPOTENCY_LOCK_CONNECTIONS` | no | `4` | Separate advisory-lock pool size |
| `MA_MAX_BODY_BYTES` | no | `10485760` | Request body size cap |
| `MA_KMS_PROVIDER` | no | `local` | `vault` required in production; `local` development-only |
| `MA_KMS_MASTER_KEY` | local KMS | — | Dev KMS master secret (required when `MA_KMS_PROVIDER=local`) |
| `MA_VAULT_ADDR` / `MA_VAULT_TOKEN` / `MA_VAULT_TRANSIT_KEY` / `MA_VAULT_NAMESPACE` | vault KMS | — / — / — / empty | Vault Transit address (`https` required in production; loopback-only `http` in dev; no embedded credentials/query/fragment), token, transit key name, and optional namespace |
| `MA_DEK_CACHE_TTL_SECONDS` | no | `120` | TTL in seconds for the bounded in-process zeroizing DEK cache (`0` disables caching) |
| `MA_BLOB_BACKEND` | no | `local` | `local` or `s3`; `s3` required in production |
| `MA_BLOB_DIR` | no | `./data/blobs` | Local blob root |
| `MA_S3_ENDPOINT` / `MA_S3_BUCKET` / `MA_S3_REGION` / `MA_S3_ACCESS_KEY_ID` / `MA_S3_SECRET_ACCESS_KEY` | s3 backend | — / — / `us-east-1` / — / — | S3-compatible store settings; https required in production, plaintext http accepted only for loopback development endpoints; endpoint rejects embedded credentials/query/fragment |
| `MA_LOG_FORMAT` | no | `text` | Structured logging format: `text` or `json`; both redact sensitive field names (server and worker) |
| `MA_METRICS_TOKEN` | no | — | Optional bearer token protecting `GET /metrics` |
| `MA_OTEL_EXPORTER_OTLP_ENDPOINT` / `MA_OTEL_SERVICE_NAME` / `MA_OTEL_SAMPLE_RATE` | no | — / `ma-server` / `1.0` | Optional OTLP/HTTP JSON root-span exporter, service name, and sample rate (`0.0..=1.0`); https required in production when set; endpoint rejects embedded credentials/query/fragment |
| `MA_OIDC_ISSUER` / `MA_OIDC_AUDIENCE` / `MA_OIDC_JWKS_URI` | no | — | OIDC/JWT bearer authentication; all three must be set together; production requires https issuer and JWKS; issuer/JWKS reject embedded credentials/query/fragment; tokens require the signed workspace claim and new principals start as viewers (mappings are workspace-scoped) |
| `MA_OIDC_WORKSPACE_CLAIM` / `MA_OIDC_ROLES_CLAIM` / `MA_OIDC_SUBJECT_CLAIM` | no | `workspace_id` / `roles` / `sub` | OIDC claim names |
| `RUST_LOG` | no | `info` | `tracing-subscriber` filter directive |
| `MA_BASE_URL` / `MA_API_KEY` | CLI | `http://127.0.0.1:8080` / — | Defaults for `ma-server api-key`, `env-key`, `workspace` admin HTTP commands; model-provider `ANTHROPIC_*` fallback is not used, redirects are disabled, and non-loopback URLs must use `https` |
| `MA_MODEL_PROVIDER` | no | `anthropic` | Default provider for bare model ids |
| `MA_ANTHROPIC_API_KEY` | model calls | — | Server-side Anthropic API key (`ANTHROPIC_API_KEY` also accepted); missing key fails model requests cleanly |
| `MA_ANTHROPIC_BASE_URL` | no | `https://api.anthropic.com` | Anthropic Messages base URL (`ANTHROPIC_BASE_URL` also accepted); must use https in production, plaintext http is allowed only for loopback outside production, and rejects embedded credentials/query/fragment |
| `MA_HARNESS_LEASE_TTL_SECONDS` | no | `30` | Harness run lease TTL |
| `MA_HARNESS_MAX_MODEL_ATTEMPTS` | no | `3` | Maximum model attempts per step |
| `MA_HARNESS_MODEL_TIMEOUT_SECONDS` | no | `300` | Per-attempt model timeout |
| `MA_HARNESS_CONCURRENCY` | no | `4` | Concurrent harness run workers |
| `MA_ACP_HARNESSES_JSON` | no | empty | JSON array of standard Zed ACP v1 harness drivers (id, version, description, transport with absolute stdio `cwd`, `permission_mode` deny/allow_once, optional pool settings `max_processes` default 1, `max_sessions_per_process` default 16 (`0` = ephemeral), `idle_ttl_seconds` default 300, `ephemeral` default false, `shared_trusted_execution_domain` default false, capabilities); stdio env is explicit or selected via `env_allowlist`; production HTTP URLs require HTTPS and reject loopback/private/link-local hosts |
| `MA_ACP_ALLOW_STDIO_IN_PRODUCTION` | no | `false` | Explicit operator opt-in for stdio ACP commands in the `production` deployment profile; commands and `cwd` must be absolute paths |
| `MA_MCP_ALLOWED_HOSTS` | no | empty | Optional comma-separated allowlist of MCP hostnames permitted to resolve to loopback, link-local, or private addresses in the `production` deployment profile; HTTPS is still required |
| `MA_WEB_ALLOWED_HOSTS` | no | empty | Optional comma-separated allowlist of `web_fetch`/`web_search` target hostnames permitted to resolve to non-global addresses in the `production` deployment profile |
| `MA_WEB_TIMEOUT_SECONDS` | no | `30` | Per-operation timeout in seconds for `web_fetch` and `web_search` (must be positive) |
| `MA_WEB_FETCH_MAX_BYTES` | no | `1048576` | Maximum response bytes read for one `web_fetch` request; larger bodies are truncated and flagged (must be positive) |
| `MA_WEB_FETCH_MAX_REDIRECTS` | no | `3` | Maximum redirects followed by one `web_fetch` request (0-10); each hop is revalidated |
| `MA_WEB_SEARCH_ENDPOINT` | no | — | Tavily-compatible JSON endpoint for `web_search`; unset fails closed with `unavailable`; production requires https and rejects embedded credentials/query/fragment |
| `MA_WEB_SEARCH_API_KEY` | no | — | Optional bearer key for the search endpoint (secret; never logged or emitted in events) |
| `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` | no | `8` | Maximum unsettled active child delegations per multiagent session (`1-25`, ADR 0045) |
| `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` | no | `64` | Maximum total child threads created over a multiagent session's lifetime (`1-1000`, archived/terminated children still count, ADR 0045) |
| `MA_WORKER_ENVIRONMENT_KEY` | worker CLI | — | Environment service key for `ma-worker` when `--environment-key-file` is not used |
| `MA_WORKER_ID` | no | random per process | Stable worker identity (unique among concurrently live workers; `--worker-id` takes precedence). A stable identity reused after restart lets startup reconciliation remove that worker's stale session containers; empty/omitted is unique live but cannot reconcile a crashed prior process |
| `MA_WORKER_CONCURRENCY` | no | `1` | Concurrent work slots inside one `ma-worker` process; each slot creates and cleans up its own claim-labeled sandbox and session container |
| `MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS` | no | `15` | Worker session event stream connect handshake timeout in seconds (must be positive) |
| `MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS` | no | `60` | Worker session event stream idle read timeout between frames in seconds (must be positive) |
| `MA_WORKER_PROBE_ADDR` | no | empty (disabled) | Worker HTTP probe/metrics listener address (`/healthz`, `/readyz`, `/metrics`); the listener has no bearer token, so bind it only to loopback or a network where ingress to that port is restricted (Helm admits scrapers via `networkPolicy.worker.probeIngressFrom`) |

Production code reads `std::env::var` only in typed configuration modules — `ma-server::config`
(including `MA_CONFIG_FILE` and the config-file log format lookup) and `ma-worker::config`
(`MA_DEPLOYMENT_PROFILE`, `MA_SANDBOX_PROVIDER`, and stream timeout settings) — plus the
`ma-worker` CLI boundary for `MA_WORKER_ENVIRONMENT_KEY`; database tests read
their required test variables with a file-level clippy allow. `scripts/check-env-example.sh`
(run in CI) verifies that `MA_*`, `ANTHROPIC_*`, `ENV_` constants, and direct `std::env::var`
variable names are documented in `.env.example`.

Session control-plane surfaces (sessions, append-only events, SSE streams, threads, resources), the
self-hosted environment work queue (claims, leases, stop lifecycle, poll-only base64url
`sessions_token` secret, env keys, admin credential routes, CLI wrappers), the native
server-side harness (`harness_runs`/`harness_model_attempts`/`harness_tool_calls` projections,
fenced commits, provider adapter over `opencode-ai`, scheduler, SSE preview frames, and
server-side `web_fetch`/`web_search` execution per ADR 0044, and multiagent coordinator
threads/delegation per ADR 0045), the
reference worker (`ma-worker`: official protocol client, resumable event streaming, hydration,
local/container/Kubernetes sandbox tools, heartbeat/stop/cleanup), and MCP/resource mounting
(Streamable HTTP execution with vault credentials, worker GitHub clone/checkout through the
session-token credential extension, and memory write-back with CAS preconditions) are implemented.
Their execution contract is defined in [ADR 0001](adr/0001-official-worker-compatibility.md),
[`docs/design/ma-harness.md`](design/ma-harness.md),
[`docs/design/ma-worker.md`](design/ma-worker.md), and
[ADR 0013](adr/0013-mcp-and-resource-mounting.md).
