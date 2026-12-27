# Architecture

This document describes what the repository contains today. Work that is not built lives only in
[`roadmap.md`](roadmap.md).

## Components

```mermaid
flowchart LR
    Client[HTTP client] -->|REST| Server[ma-server]
    Launcher[ma-worker-launcher] -->|/internal/launcher/**| Server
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
| `crates/ma-probe`   | Shared lightweight HTTP/1.1 probe/metrics listener server (bounded request reading, timeouts, connection limit, GET/HEAD handling, response framing) used by `ma-worker` and `ma-worker-launcher` route callbacks. |
| `crates/ma-api`     | Wire-level JSON types: `ApiError` / `ErrorEnvelope`, prefixed identifiers (`new_id`), `ListResponse`, request DTOs and validation (`agents`, `environments`, `files`, `memory_stores`, `skills`, `vaults`, `sessions`, `work`, `deployments`, `dreams`, `tunnels`, `user_profiles`, `complete`), shared media source validation/limits and base64 helpers (ADR 0046), cron/timezone scheduling, constants (`MANAGED_AGENTS_BETA`, `DREAMING_BETA`, `MCP_TUNNELS_BETA`, `SUPPORTED_ANTHROPIC_VERSION`). |
| `crates/ma-domain`  | Pure types: `SessionStatus` and `WorkState` transition rules; `WorkspaceId`, `Principal`, `Scope`, `Binding`, `AuthContext`; shared `net::is_global_ip` for outbound URL guards. No I/O. |
| `crates/ma-store`   | Postgres pools (handler pool + idempotency lock pool), migrations, resource/work/credential queries, harness persistence/leases, audit log, idempotency locks, `BlobStore` on the `object_store` crate (local filesystem + S3-compatible), `Kms` trait + local KMS, AES-256-GCM envelope helpers. |
| `crates/ma-harness` | Provider-neutral harness core: canonical event builders, model context derivation with ordered multimodal text/image/document projection and deterministic placeholders (ADR 0046), outcome active-state/evidence/feedback and strict evaluation-span helpers (ADR 0047), tool policy, MCP Streamable HTTP client and tool registration (media-aware content mapping), retries, provider port, executable `HarnessDriver`/`HarnessHost` pluggable contract (ADR 0036) with workspace-scoped media file resolution, built-in `NativeHarnessDriver` (`native@1`) with layered context compaction checkpoints (ADR 0039), `HarnessRegistry`, and the optional `local-runner` embedded host/runner feature (ADR 0039). |
| `crates/ma-provider` | Provider routing and Anthropic Messages adapter over pinned `opencode-ai` (agent model `effort`/`speed` propagation through typed `AnthropicOptions`, text, image/document media parts with document title/context/citations, and rich tool results, ADR 0046), multi-provider profile configuration and routing (ADR 0057), and the configured Anthropic-compatible/OpenAI-compatible Models and legacy complete API clients. |
| `crates/ma-server`  | axum application: typed config with optional `runtide.toml` file and `config check`/`doctor` diagnostics, request pipeline (pre-auth rate limit, body limit, strict headers, credential dispatch, idempotency, no-store), HTTP handlers across all 14 implemented resource groups (including dreams/tunnels/user_profiles/complete), MCP runtime/vault resolver and OAuth refresh service, server-side web tool runtime (`web_fetch`/`web_search`, ADR 0044), outcome evaluation judge loop with rubric resolution and recovery (ADR 0047, ADR 0063), deployment scheduler, dream executor (ADR 0062), harness scheduler, SSE streaming (shared per-session fan-out + LISTEN/NOTIFY wakeups + polling fallback + local lossy preview frames), `/healthz`, `/readyz`, `migrate`/`bootstrap` and admin HTTP client subcommands. |
| `crates/ma-worker`  | Separate official-protocol reference worker binary/library: poll/claim/heartbeat/stop, session event streaming, hydration of files/skills/memory stores/GitHub repositories, memory write-back, and `Sandbox` tools with local (development), container, and Kubernetes Pod (production) providers (persistent claim-labeled session containers/Pods; persistent bash shell per claim via `bash`/`restart` per ADR 0050; read-only resources mirrored outside the writable workdir). |
| `crates/ma-worker-launcher` | Separate environment worker auto-launch reconciler binary/library: `runtide-launcher.toml`/`MA_LAUNCHER_*` configuration, `ma_lau_...` credential file loading, internal `/internal/launcher/**` client, `local-process` and `external-spec` providers, reconcile/adoption/lease-renewal/reaper loop, per-launch work root, and `/healthz`/`/metrics` probe listener. It holds no Workspace data and caches no resource content; its only local state is the work root (default `/var/lib/runtide/launcher`, a writable volume when the container root filesystem is read-only), and launch thresholds stay on the server. |

Dependency rule: `ma-api`, `ma-domain`, `ma-tls`, and `ma-probe` are leaves; `ma-store` depends on
`ma-domain` and `ma-tls`; `ma-harness` owns provider-neutral model/stream types (ADR 0035) and
depends on `ma-api`, `ma-domain`, `ma-tls`, plus the pinned `rmcp` transport; `ma-provider` depends
on `ma-harness` and encapsulates `opencode-ai`; `ma-server` depends on `ma-api`, `ma-domain`,
`ma-tls`, `ma-store`, `ma-harness`, and `ma-provider` (with no direct `opencode-ai` dependency);
`ma-worker` depends on `ma-api`, `ma-domain`, `ma-tls`, `ma-probe`, and HTTP/transport crates (no
server, store, harness, or provider dependency); `ma-worker-launcher` depends on `ma-api`,
`ma-domain`, `ma-tls`, `ma-probe`, and HTTP/transport crates (`reqwest`, `tokio`, `toml`, `serde`,
`secrecy`, `thiserror`, `clap`, `tracing`, `anyhow`) with no dependency on `ma-server`, `ma-store`,
`ma-worker`, or provider crates.

## Multimodal content projection (ADR 0046)

`user.message` and tool results may carry ordered `text`, `image`, and `document` blocks. The
HTTP boundary validates base64, MIME types (`image/png`, `image/jpeg`/`image/jpg`, `image/gif`,
`image/webp`; documents `application/pdf` and `text/plain`), credential-free HTTP(S) URLs, and
media limits (5 MiB per image, 32 MiB per document or content array, 100 media blocks per content
array), while canonical events and SSE preserve accepted blocks verbatim. Projection maps blocks
to provider-neutral `TextPart`/`ImagePart`/`DocumentPart` content in original order and keeps
rich tool-result content; unknown or malformed stored blocks, redacted markers, unavailable files,
oversized files, and unsupported provider formats become deterministic text placeholders, never
JSON dumps. Media-only messages and rich results receive a deterministic text placeholder
(`(see attached image)`, `(see attached document)`, or `(see attached content)`). Text-only
projection bytes and prompt-cache prefixes stay unchanged; budgeting charges fixed media token
estimates and truncation only applies to text, never base64 payloads.

For `native@1`, the server host resolves `source.type = "file"` blocks in the active post-checkpoint
thread events with a workspace-scoped `files` lookup plus `BlobStore` read and inline-encodes base64
before the provider request; missing,
unreadable, oversized, or cross-workspace files become `[image|document: file <id> unavailable]`
placeholders. Runtide does not fetch URL media itself: validated HTTP(S) URLs are handed to the
configured Anthropic-compatible provider. `ma-provider` maps images/documents to `opencode-ai`
media parts, passes document `title`/`context`/`citations` through Anthropic native metadata, and
maps rich tool results to SDK tool-result content parts; unsupported media or unresolved files
degrade to explicit placeholders rather than being dropped. MCP `ContentBlock::Image` and embedded
image resources become canonical image blocks, while audio, resource links, non-image binary
resources, and unknown MCP blocks become short text placeholders and `structured_content` keeps
its empty-content JSON fallback. Compaction transcripts and ACP prompts render deterministic media
placeholders and never echo base64.

## Outcome evaluation (ADR 0047)

`user.define_outcome` is an actionable primary-thread event that wakes the harness run and records
a `pending` `sessions.outcome_evaluations` row. The active outcome and its next 0-indexed iteration
are derived from the canonical event log; a new client `user.message` or a primary/broadcast
`user.interrupt` before an iteration starts supersedes it without emitting spans (`user.interrupt`
leaves the old row at its last value, while a non-feedback `user.message` or a newer
`user.define_outcome` converges non-terminal aggregate rows to terminal `interrupted` as described
below), while server-written feedback messages with the exact
`<outcome_feedback iteration="N">...</outcome_feedback>` envelope do not supersede it.

At the primary thread's end-of-turn the server harness evaluates the active outcome in the same
claimed run/turn while the session stays `running`. The end-of-turn model output and the start/
ongoing spans commit atomically: `span.outcome_evaluation_start`, immediately one
`span.outcome_evaluation_ongoing`, then after judging `span.outcome_evaluation_end` linked by
`outcome_evaluation_start_id` and carrying `result`, `explanation`, and mandatory aggregate `usage`.
The same transaction projects `sessions.outcome_evaluations` (`pending` after definition, `running`
when a primary model request starts for the active `pending`/`needs_revision` outcome, `evaluating`
on start/ongoing spans, then the verdict; `completed_at` only for terminal
`satisfied`/`max_iterations_reached`/`failed`/`interrupted`; `needs_revision` stays non-terminal).
`max_iterations` defaults to 3 and clamps to 20; a `needs_revision` on the last allowed cycle
becomes terminal `max_iterations_reached` and settles idle `end_turn` directly (no separate
acknowledgment turn). A superseded outcome emits no end span, but a non-feedback `user.message`
or a new `user.define_outcome` converges every older non-terminal aggregate row to terminal
`interrupted` (explanation `outcome evaluation superseded by newer user input`, `completed_at` at
the superseding event) while keeping a newly defined outcome row open, so the aggregate never
stays stuck `evaluating` and `has_open_outcome` no longer treats it as active.

The judge calls the primary thread's agent snapshot model through the existing provider resolver
(inheriting its `model.effort` / `model.speed` options) with a claims-are-not-proof/untrusted-tool-data system prompt, strict `{"result": "satisfied" |
"needs_revision", "explanation": "..."}` validation, up to the workspace's effective
`harness_max_model_attempts` attempts (default 3), and the effective
`harness_model_timeout_seconds` per attempt with merged usage.
Evidence comes from primary-visible canonical events (including cross-posted child tool/thread
clues), redacted (secret/token/password/authorization/authentication/credential/cookie/api-key
keys and auth segments, plus bearer/key-prefixed values), bounded to 50,000 characters, and
flagged incomplete/failed so incomplete or error evidence can never satisfy; historical failures
stay sticky across the session trajectory. Judge explanations are trimmed and capped at 4,096
characters on end spans, aggregates, and feedback. Text rubrics use inline content; file rubrics resolve lazily per
iteration through workspace-scoped file metadata and `BlobStore` (failures yield a `failed` verdict
with a sanitized reason). Judge usage is recorded on the end span and in `usage_ledger` under a
deterministic synthetic `matt_outcome_<start id suffix>` attempt key and sums reported usage from
failed or interrupted judge attempts across retries; `sessions.usage` and thread usage continue to
aggregate harness model attempts only. A model attempt that fails, times out, or is interrupted
commits the provider usage accumulated so far once in its attempt row, `span.model_request_end`,
session usage delta, and ledger entry; retries record each attempt's own share, and crash
recovery of an in-flight attempt keeps zero usage. The per-attempt timeout bounds provider
connection and stream waits while event application is bounded by host I/O with the outer
driver-step watchdog as crash fallback; multi-chunk compaction summary failures remain outside
this accounting. Workspace budget checks include pending model and judge usage and take precedence
over revision.

A non-terminal `needs_revision` commits its end span plus a server-written feedback `user.message`
atomically, then the harness runs the revision model turn with that feedback in context before the
next evaluation. Evaluation is skipped while any session tool call (including parked children) is
open and resumes when the settling result arrives. Primary interrupts during judging end the cycle
`interrupted` with the accumulated judge usage; before a start span they emit no span. Execution
loss during evaluation does not synthesize an `interrupted` end: a recovered primary run whose
newest start span is unsettled for the active outcome re-enters evaluation with a new
start/ongoing cycle, judge, and normal end/ledger, while an explicit pending `user.interrupt`
closes the newest lost start as the terminal `interrupted` end with zero usage. Lease epoch
fencing rejects stale-owner commits and repeated recovery passes do not re-enter settled outcomes
(ADR 0063).

## Context compaction and usage anchors

Provider-reported usage anchors are reused only for a request whose rendered system prompt and
exposed tool catalog match the anchored attempt's request manifest. The manifest records a
system-prompt SHA-256, tool count, and deterministic tools SHA-256 over tool name, description,
and canonically ordered `input_schema`; a missing manifest or any mismatch (memory-store or skill
attachment changes the system prompt, MCP tools are added or removed, or a tool schema changes)
discards the anchor and budgeting prices the full prompt locally. Anchors that started before the
latest checkpoint boundary are discarded as before. The manifest remains internal attempt
telemetry and adds no canonical event or wire fields.

Compaction summaries keep `user.define_outcome` definitions (description plus rubric text, or a
`[rubric file: <file_id>]` pointer for file rubrics) and child delegation prompts
(`agent.thread_message_received` without `from_agent_name`) in the summarizer transcript under
`Outcome` and `Delegated Task` sections; child result messages with `from_agent_name` stay
excluded to avoid duplicating the delegation tool result. `user.define_outcome` is eligible as a
safe-boundary start alongside `user.message` and model request spans. Checkpoint reconstruction
also deterministically re-injects the latest active primary-thread outcome definition when its
definition was summarized before the boundary and is still active (user-message supersession,
interrupts, and terminal evaluation results exclude it), and the latest child-thread delegated
task prompt summarized before the boundary. Re-injected messages follow the summary and precede
the kept suffix, so usage-anchor prefix counts include them and content already in the suffix is
never duplicated.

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
(`agent_message_chunk` / `agent_thought_chunk` become previews; official `agent.thinking` previews
are start-only while readable thought content previews only under the opt-in
`runtide.thinking` extension; `tool_call` / `tool_call_update` are recorded as structured
diagnostics; `plan` and unknown updates are ignored).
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
`HarnessHost::emit_preview` events; lease renewal, `user.interrupt` polling, and bounded retries
run around every transport. Optional thinking-content extension (ADR 0059): `native@1` and ACP
drivers extract readable text only from normalized reasoning blocks, excluding encrypted payloads,
signatures, cache markers, native metadata, and opaque/redacted blocks. `MA_THINKING_CONTENT_ENABLED`
(default `false`) and `MA_THINKING_CONTENT_MAX_BYTES` (default `65536`, range `1024..=1048576`) are
the deployment defaults for the `thinking_content_enabled` and `thinking_content_max_bytes`
workspace runtime settings, parsed and validated at the server/CLI config boundary. Workspaces may
override both at runtime via the unified Runtide extension
`GET/PATCH /v1/runtide/runtime-settings` (persisted in `workspace_runtime_settings` with RLS and
audit). Each harness model step and server-executed tool/multiagent operation reads the workspace
override row from Postgres once (an indexed primary-key lookup, not cached across steps) and
snapshots effective values; before each harness model step the server snapshots the effective
`ThinkingContentPolicy` for that step's previews and canonical commit. Official
`agent.thinking` canonical events and previews stay content-free and start-only for every driver
(the server preview filter rejects `agent.thinking` content deltas). When enabled, a successful
model step commits one server-generated `runtide.thinking` event per completed readable block
(`type`, `id`, `processed_at`, `text`, `truncated`) after `agent.thinking` and before
`agent.message`/tool-use events in the same canonical commit, with UTF-8-safe truncation on copies
and no events from retries, failures, or interrupted attempts. Extension previews reuse existing
`event_start`/`event_delta` frames under `runtide.thinking` with `content.type = "thinking"` and
per-block canonical ids, are emitted only while enabled for connections requesting
`event_deltas[]=runtide.thinking`, and never enter the event log. `runtide.thinking` is excluded
from model-context projection, compaction summaries, retry/replay provider state, and budget/token
accounting; tracing records only metadata (never thinking text); workspace RLS, thread-local
visibility, replay, idempotency, retention, and server-only event generation apply unchanged. Each attempt runs two independently timed phases using the driver's
`turn_timeout_seconds` (default 300), never the model `step_timeout`: setup (`initialize`,
`session/new`, optional model selection) runs under one hard deadline and may be retried with
bounded backoff on timeout or retryable transport errors, while the prompt phase (`session/prompt`
dispatch and stream consumption) starts a fresh deadline. Once the prompt frame may have been
dispatched, any timeout, transport/stream error, unexpected stream end, or non-retryable dispatch
failure is terminal and reports `ACP prompt outcome unknown`; the driver cleans up the stream with
a bounded best-effort `session/cancel` and close, and never opens a new session or replays the
prompt automatically. Only failures proven to occur before the prompt frame is sent (pool capacity
or dead-entry checks and a closed-stdio send) remain retryable setup failures. One-shot stdio
`open` compatibility wrapper (used by direct transport clients and tests) enforces one shared
timeout across setup and prompt write, while the driver always uses the separated `open_session`
and `start_prompt` phases with independent deadlines. Stream cleanup bounds `session/cancel` before
closing and killing the child (2-second reap wait)
so a child that stops reading stdin cannot stall cleanup or lease renewal.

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
  frees or the setup turn deadline expires. Prompts are dispatched only by the stream's
  `start_prompt` phase; closing or dropping a stream before dispatch releases only its reservation
  and capacity slot without writing a binding or leaving active/pending state. Successful prompts
  keep an in-memory `runtide_session_id -> (process_id, acp_session_id)` binding for
  `idle_ttl_seconds` (default 300); every abnormal finish (timeout, `session/cancel`,
  protocol/transport error, partial-output failure, TTL eviction, process crash, or explicit pool
  close) invalidates the binding, and the next explicit step transparently opens a fresh
  `session/new` with the full deterministic replay prompt (an already-dispatched prompt failure is
  terminal for that step and is never replayed automatically).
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
  model naming is assumed and the session never aborts for model negotiation. Only the model id
  is propagated over ACP; agent `model.effort` and `model.speed` are not mapped to ACP config
  options.
- Standard `usage_update.used`/`size` are context-window occupancy only and are exposed as
  `AcpContextUsage { used_tokens, window_tokens }` diagnostics; they are never mapped to
  `ModelUsage.input_tokens` or added to the usage ledger/token budgets. When `session/prompt`
  returns an optional `usage` extension object (`inputTokens`, `outputTokens`, and optional
  `cachedReadTokens`/`cachedWriteTokens`), Runtide maps those counts into `ModelUsage` and records
  them through the normal attempt, session-usage, and usage-ledger flow; per the ACP schema
  `inputTokens` includes the cached counts, so `ModelUsage.input_tokens` stores the non-cached
  remainder and cache read/write stay separate. Absent or unknown usage remains `None`.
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
`capabilities`, and optional top-level `turn_timeout_seconds`, default 300, between 1 and
315360000 seconds (10 years));
`ma-server` registers them alongside `native@1` at startup through `harness::registry_loader`.
`stdio` requires an absolute `cwd` and command (production additionally requires
`MA_ACP_ALLOW_STDIO_IN_PRODUCTION=true`); `http` `cwd` defaults to `/` and production requires
HTTPS public endpoints, rejecting private/localhost hosts. Example local development configuration:

```json
[
  {
    "id": "opencode",
    "version": 1,
    "description": "OpenCode ACP agent",
    "turn_timeout_seconds": 300,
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

## Malformed tool arguments

When a provider stream reports tool input that is not valid JSON, `native@1` and the embedded
local runner record the call as canonical `agent.tool_use` with `{}` input and
`evaluated_permission: "deny"`, paired with an error `agent.tool_result` (`is_error: true`).
The error text names the tool and carries only a parser summary (for example the serde error
location); provider raw argument bytes are never echoed into the error text, persisted events, or
subsequent model requests. Malformed-argument error text is capped at 2 KiB of valid UTF-8 with
deterministic middle truncation and an explicit `[... truncated N of M bytes ...]` marker before
the canonical event is written. Both the embedded local runner and the server harness apply the
same cap before persisting driver-supplied error text. Normal tool calls, successful results,
canonical event schemas, and
the existing 64 KiB model-projection tool-result truncation are unchanged.

## Multiagent orchestration (`multiagent_20261001`) and session threads

ADR 0045 and ADR 0072 define `multiagent_20261001` subagent orchestration on `native@1`
(`HarnessCapabilities::subagents` is `true`; ACP and other drivers declaring `subagents: false`
reject non-null `multiagent` sessions at session creation). Agent create/update accepts only
`multiagent_20261001` (rejecting legacy `coordinator` with `400`), enforces strict fail-closed
gates for `workflows` (must be `{"type": "disabled"}`) and `advisor` (defaults to `disabled`,
rejects `enabled`), applies layered update merging in `ma-domain::multiagent`, and resolves
`subagents.predefined_agents` entries (`string`, `{type:"agent",id,version?}`, `{type:"self"}`)
against workspace agent versions in one transaction (`FOR KEY SHARE` in sorted id order, plus
`FOR UPDATE` on the primary agent during updates). Historical legacy `coordinator` agent versions
stay readable on `GET` but fail closed at session creation, harness admission, and any update that
omits `multiagent`. Session creation expands `subagents.predefined_agents` into full
`SessionThreadAgent` definitions in `sessions.agent_snapshot.multiagent` (using the
session-effective snapshot for `self`, including `agent_with_overrides`) while
`SessionThread.agent` stores either a saved `"agent"` (without `multiagent`) or an `"inline"`
thread agent (without `id`/`version`/`multiagent`), alongside `workflow_run_id: null`. Agent
create/update and session tool overrides/updates strictly reject duplicate toolsets, duplicate
custom or toolset config names, custom tool names colliding with the eight built-in tools or
reserved orchestration tools (`list_agents`, `send_to_agent`, `spawn_inline_agent`), MCP configs
or discovered MCP tools whose raw or `{server}_{tool}` flattened name matches a reserved
orchestration tool, and custom names outside `[A-Za-z0-9_-]{1,128}` with `400 invalid_request_error`.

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
rows after recording one `session.deleted` sentinel in `session_deleted_events` (same transaction,
`seq = max + 1`, `LISTEN/NOTIFY`, no outbox row) that terminates active session and thread SSE
streams; post-delete reads and stream reconnects remain `404 not_found_error` (ADR 0048).

`UpdateSession` appends one `session.updated` event on the primary thread in the same transaction as
any actual `title`, `metadata`, or agent `tools`/`mcp_servers` change (changed fields only, mirrored
to `event_outbox` and announced via `LISTEN/NOTIFY`); no-op, rejected, unauthorized, conflicting, and
archived-session updates emit no event. One session log stores thread events once with
`session_events.primary_visible` set at insert.
Primary/session reads and SSE return rows where `primary_visible = true`; child reads/streams return
rows owned by that thread. Session/thread SSE catch-up and fan-out reads also merge the
`session_deleted_events` sentinel (`thread_id = NULL`, `primary_visible = true`,
`type = session.deleted`, ordered by `seq`) so active streams observe deletion on either view and
close after writing the final frame; `max_session_event_seq` and stream cursor resolution still
require the session row and return `404` after deletion. Child `agent.tool_use`, `agent.mcp_tool_use` (when `ask`),
`agent.custom_tool_use`, status events, tool results, and routed settle events are visible on the
primary stream; the primary projection adds `session_thread_id` to cross-posted child tool-use
events while child views omit it, and the stored child payload is never mutated. Child messages,
thinking (including `runtide.thinking`), MCP results, errors, spans, and child-directed `user.*`
events other than settles stay on the child stream. Routed child settle events (`user.tool_confirmation`, `user.tool_result`,
`user.custom_tool_result`) accept optional `session_thread_id` (matching official write schemas),
resolve the owning thread from `harness_tool_calls` when omitted, are stored with
`primary_visible = true` and `session_thread_id` in both views, and reject missing/archived/mismatched
targets fail-closed. `user.interrupt` with `session_thread_id` targets one thread; without it, a
single broadcast interrupt is stored on the primary thread and observed by every active non-archived
thread run. An interrupt against an idle `requires_action` session or thread wakes the parked run
and settles it by closing every unresolved open call with an error result (a dispatched MCP call
receives the outcome-unknown result, ADR 0056; other calls receive the interrupted error result),
stopping dispatched work, and transitioning the session to idle `end_turn` (a targeted child thread
terminates); normal-idle interrupts remain no-ops.

`native@1` exposes server-internal orchestration tools (`list_agents`, `send_to_agent`, and—when
`inline_agents` is enabled—`spawn_inline_agent`) only on a multiagent session's primary thread
when `subagents` is enabled and capabilities declare `subagents: true`. `list_agents` executes
synchronously before delegation planning without parking the parent thread (bounded to 100
non-archived child threads / 64 KiB JSON). `send_to_agent` spawns a predefined agent (`agent_id`)
or resumes an existing idle, non-archived child thread (`session_thread_id`), and
`spawn_inline_agent` spawns a `type: "inline"` child thread inheriting primary model, system
(unless overridden), tools, MCP servers, skills, and execution identity. Validation runs before
the atomic mixed-call commit; invalid calls settle as error tool results without spawning. One
transaction persists the model output, tool-use events, built-in/custom/MCP/web/subagent tool-call
rows, spawned/resumed child rows/runs (`ChildThreadDispatch`), and official thread
lifecycle/message events (`session.thread_created` carries `workflow_run_id: null`); a failed
commit rolls back completely. Each child is a durable `harness_runs` row with its own lease/epoch
fencing, snapshot, and thread event context, capped by the workspace's effective
`multiagent_max_concurrent_threads` (1-25, default `MA_MULTIAGENT_MAX_CONCURRENT_THREADS=8`) and
`multiagent_max_threads_per_session` (1-1000, default `MA_MULTIAGENT_MAX_THREADS_PER_SESSION=64`;
`Resume` counts only against concurrent threads). Child `web_fetch`/`web_search` calls enforce
layered host-level domain rules against the primary agent snapshot. Parent mixed-call turns park
in the highest-priority wait state (`waiting_confirmation` > `waiting_custom_tool` >
`waiting_worker` > `waiting_thread`), release their lease, and settle each call independently,
starting the next model step only after every call is terminal. Child completion emits
idle/status/message events, wakes the parent, and settles the orchestration tool result with
round-scoped (`e.seq > call_seq`) bounded JSON (`session_thread_id`, `agent_name`, `result`,
`<= 64 KiB`); child failures emit child-stream errors and settle the parent call with a bounded
error without terminating the parent. Harness admission validates `session.agent_snapshot` for
both primary and child runs plus child `ThreadAgent` validity. Recovery resolves open delegation calls from durable child state, and a
parent lease loss never cancels children. Before a parent parks on active children, recovery makes
each child run runnable with a bounded retry that logs warnings; if a child still cannot be woken,
the recovery pass fails and the run stays reclaimable after lease expiry instead of parking the
parent permanently on an unclaimable child. A background compensation sweep discovers only
workspaces with at least one actionable non-runnable parked run using the same durable-state
predicate as its update, then sweeps each workspace in its own scoped transaction with bounded
oldest-first batches (`FOR UPDATE SKIP LOCKED`; 100 runs per batch, up to 10 batches per workspace
per tick). Actionable runs are `waiting_worker` claims that stopped, changed generation, or lost
their heartbeat lease (live heartbeats are never woken), `waiting_thread` parents whose delegated
children are all terminal with no active child run (child `idle` `requires_action` waits stay
parked), and `waiting_custom_tool`/`waiting_confirmation` runs whose `waiting_custom_result` call
has its canonical `user.custom_tool_result` event (the custom branch is state-gated so it never
wakes or relabels `waiting_worker`/`waiting_thread` runs). One workspace failing is isolated, and
normal idempotent recovery settles each woken run.

For threads with MCP servers, the server harness freezes the exposure baseline and ordered active
deferred tool state in `harness_mcp_tool_state` (`mode`, per-server classification, deferred
summary, `active_tools`, baseline fingerprint, revision; migration
`0051_harness_mcp_tool_state.sql`). Agent `tools`/`mcp_servers` snapshot updates reset the session's
state in the same transaction, a fingerprint mismatch recomputes the baseline with an empty active
set, and compaction clears active deferred tools in the checkpoint commit. When a server is
deferred, the thread's model request includes internal `search_mcp_tools` and `select_mcp_tools`
tools executed synchronously by the server harness without worker dispatch or confirmation: calls
are recorded as canonical `agent.tool_use`/`agent.tool_result` with `evaluated_permission: "allow"`
and completed `harness_tool_calls` rows with family `builtin`, and a successful selection persists
`active_tools` in the same `HarnessCommit`. Calls to inactive deferred MCP tools fail closed with a
select-first error; active and eager MCP tools keep the existing canonical
`agent.mcp_tool_use`/`agent.mcp_tool_result` handling. `native@1` advertises
`mcp_tool_exposure`; ACP and the embedded local runner stay eager-only. Transient MCP discovery
failures (connection, timeout, DNS, transport) degrade only the affected server: the harness
commits a non-terminal `session.error` (`mcp_connection_failed_error`, `retry_status: {"type":
"retrying"}`, `mcp_server_name`) and continues the step with the remaining servers, retrying
discovery on the next step/turn so recovered tools reappear automatically. Incomplete discovery
never persists a new `harness_mcp_tool_state` baseline (a matching existing baseline remains
applied; otherwise the step uses available eager tools). Authentication, OAuth definitive refresh,
URL/SSRF/credential policy, configuration, and `MA_MCP_*` limit failures remain terminal (ADR 0054).

MCP tool-call failures are classified at the dispatch boundary (ADR 0056). URL, argument,
credential, and initialization failures before `tools/call` and authentication failures (`401`/`403`)
keep their typed error results; failures after `tools/call` dispatch is attempted (timeout,
transport, service, protocol) and interrupts or recovery of dispatched MCP calls without a
canonical result are outcome-unknown and close the call with an error `agent.mcp_tool_result`
whose text is exactly the shared `UNKNOWN_TOOL_RESULT` constant. The harness derives a same-input
retry gate from the thread's canonical `agent.mcp_tool_use`/`agent.mcp_tool_result` events keyed by
`(mcp_server_name, raw tool name, canonical input)` (object key order insensitive, array order
sensitive; latest result wins). An `always_allow` MCP call matching a key whose latest result is
outcome-unknown is evaluated as `ask` and parks through the existing
`pending_confirmation`/`requires_action` flow; confirmations execute once through the existing
revalidation path. A known result from an `allow` evaluation, or an `ask` evaluation with a
matching `user.tool_confirmation` decision, clears the gate; synthetic `deny` results (policy deny,
deferred/inactive tool, invalid input) and an interrupted unconfirmed parked ask do not clear it.
A second identical allowed call in the same model batch is also escalated to `ask`. Canonical
events, public wire fields, and the database schema are unchanged.

All threads share the session environment, worker sandbox, attached resources, and vault
credentials. `environment_work` is owned by the session aggregate: the first built-in call from any
thread creates/reuses it and automatic stop is suppressed while another non-archived thread still
needs work. `ma-worker` executes built-in tool calls from cross-posted child events, blocks an
unconfirmed `always_ask` call only for its own `session_thread_id`, and echoes `session_thread_id`
on `user.tool_result` while servers also route results by tool-call id when it is omitted. A
stopped Runtide worker flushes an already-completed tool result with one bounded best-effort POST
under the deterministic result event id (treating a stale-claim rejection as a warning rather than
a fatal result) and keeps the genuine tool output when stop cancels memory write-back. The
server's poll `secret` carries an internal `claim_generation` hint inside its opaque JSON payload;
when a reclaimed claim (generation greater than 1) replays history, open built-in calls left by the
earlier claim are not executed and are closed by server recovery with the outcome-unknown result,
while live calls arriving after the replay execute normally. Public Work fields, canonical events,
and the database schema are unchanged (ADR 0055). Worker
hydration is custom-only: it loads the deduplicated union of primary agent and resolved predefined roster custom
skills, skips `type: anthropic` entries (logged with only the `skill_id`), and fails closed on
version or directory conflicts; unmodified official Python/TypeScript/Go and `ant` workers hydrate
only top-level `session.agent.skills`. For `native@1`, each thread's step system
prompt also appends its own resolved custom-skill catalog (`<available_skills>` with name,
description, and `skills/<sanitized-directory>/SKILL.md`) so primary and child threads announce
only their own skills; ACP drivers do not receive this catalog and keep their own skill handling. Thread `status`/`usage`/`stats` are updated
from harness commits for both primary and child threads; usage snapshots cumulative model attempts
on first idle/transition, `stats` is null before the first status transition, `startup_seconds`
records elapsed time from thread creation to the primary thread's first `running` transition (and
`0` for child threads, which start immediately), and archived or terminated child stats freeze
`duration_seconds` and `active_seconds`. Session `stats.duration_seconds` runs from `created_at`
to `archived_at` once archived (otherwise now); session `stats.active_seconds` accumulates only
`running` intervals—idle, `requires_action`, `rescheduling`, and terminated time are excluded—
counting multiagent sessions by the session-running union rather than summing per-thread active
time. Every session status transition settles active time atomically in one SQL statement, archive
closes a running interval without changing `status`, termination and archive freeze the value, and
responses add the live running delta clamped to `min(now, archived_at)` and non-negative. Sessions
created before migration `0050_session_active_seconds.sql` default to `0.0` with no historical
backfill. Session usage aggregates all attempts; workspace budget
exhaustion terminates active child threads and settles their parent calls with a budget error while
the session pauses at `budget_reached`. Provider and ACP usage adapters normalize cache-inclusive
input totals to non-cached `input_tokens` plus separate cache read/write counters, so session usage,
usage ledger rows, cost reports, and monthly budgets count each token once; context-window usage
anchors continue to sum all input components as the prompt total.

## Server-side web tools

`agent_toolset_20260401` includes `web_fetch` and `web_search` alongside the six worker sandbox
tools (ADR 0044). The server harness executes them in-process: it never dispatches them to
`environment_work` or a worker sandbox, and workers ignore `agent.tool_use` events for those tool
names. The worker sandbox `bash` tool is a persistent per-claim shell with optional `restart`
(ADR 0050); cwd, environment, and background jobs persist across calls within one claim, and a
gone shell rejects further calls until `restart: true`. Calls use canonical `agent.tool_use`/`agent.tool_result` events and persist
`harness_tool_calls` rows with family `web` (`work_id` always null).

`web_fetch` fetches one HTTP(S) URL with a 2048-character URL limit, manual redirects bounded by
the workspace's effective `web_fetch_max_redirects` (deployment default
`MA_WEB_FETCH_MAX_REDIRECTS=3`, maximum 10), a total operation timeout of effective
`web_timeout_seconds` (deployment default `MA_WEB_TIMEOUT_SECONDS=30`), and chunked body reads
truncated at effective `web_fetch_max_bytes` (deployment default `MA_WEB_FETCH_MAX_BYTES=1 MiB`). Every hop resolves the host with a bounded timeout,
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

All `/v1/**` API routes, the two public user-profile enrollment routes, and the internal
`/internal/launcher/**` routes pass through a pre-authentication limiter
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
`Pragma: no-cache`. The public user-profile enrollment routes do not enter `api_pipeline`: they
require no API key, beta, version, or Workspace headers, consume the same pre-authentication
token bucket and global concurrent budget before database work, and also receive
`Cache-Control: no-store` and `Pragma: no-cache`. The internal launcher routes
(`/internal/launcher/**`) are merged outside the `/v1` nest and likewise do not enter
`api_pipeline`: they need no beta, version, or Workspace headers, reject every method/path pair
outside the closed four-operation set with `404 not_found_error`, authenticate only
`Authorization: Bearer ma_lau_...` against startup-loaded constant-time-compared SHA-256 digests
(`401 authentication_error` + `launcher_unauthorized`, with `ma_key_`/`ma_env_`/`ma_st_` rejected
and no matching-credential hint), require JSON content type on POST, attach the credential label as
the launcher transaction GUC, and set `Cache-Control: no-store`/`Pragma: no-cache` on every
response. `MA_WORKER_LAUNCH_ENABLED=false` returns `409 conflict_error` + `launch_disabled` after
authentication. The launcher lane is non-Workspace and isolated by its five narrow RLS policies
rather than Workspace credentials or the human/Workspace isolation guard:

1. Every request carries a hard body size cap (`MA_MAX_BODY_BYTES`, default 10 MiB); overflow
   returns `413 request_too_large`. The body is buffered only after the checks below have admitted
   the request, so requests that rate limiting, header validation, authentication, or authorization
   rejects are answered without the server reading their bodies.
2. Managed Agents headers are validated: `anthropic-beta` must include
   `managed-agents-2026-04-01` on Managed Agents routes; `mcp-tunnels-2026-06-22` on tunnel routes;
   `dreaming-2026-04-21` or `managed-agents-2026-04-01` on dream routes; memory-store routes also
   accept `agent-memory-2026-07-22`; Files/Skills/Models/User profiles/Complete routes accept the
   official SDK's omitted header (ADR 0012, ADR 0029). Admin extension paths under
   `/v1/runtide/admin/**` are exempt; the non-admin Runtide extension
   `/v1/runtide/runtime-settings` follows the normal Managed Agents beta requirement;
   `anthropic-version`, when present, must be `2023-06-01` or `2026-10-21`.
3. Credentials dispatch by prefix and route family (ADR 0010): workspace API keys
   (`x-api-key` or Bearer `ma_key_...`), human OIDC bearers, environment service keys (Bearer
   `ma_env_...`, only on their environment's work queue/claim routes), and claim-bound session
   tokens (Bearer `ma_st_...`, only on worker-reachable session routes plus the claim's
   heartbeat/stop). Work retrieve/update (`/work/{work_id}`) use workspace API keys; list/poll/stats/ack/heartbeat/stop use environment
   keys, with heartbeat/stop also accepting the bound session token. Read-only admin visibility of
   the environment work list and stats uses the admin route family
   (`/v1/runtide/admin/environments/{id}/work` and `/work/stats`, workspace admin credentials only)
   and never exposes the worker poll secret or poll/ack/heartbeat/stop control endpoints; the
   worker transport remains environment-key (or claim-bound session-token for heartbeat/stop)
   exclusive. Malformed credential shapes
   are rejected before database lookup. Missing/invalid credentials return `401 authentication_error`;
   valid credentials outside scope return `403`. Workspace API keys keep the fixed Workspace
   binding: `anthropic-workspace-id` mismatch returns `404 not_found_error`. Human OIDC resolves a
   global user and then selects a Workspace from the non-authorizing `x-runtide-workspace-id`
   selector or the verified workspace claim default, verifies active membership (`403
   workspace_not_accessible` otherwise), and applies the archived-Workspace gate (`403
   workspace_archived` for normal data/admin routes after membership is established;
   `GET /v1/runtide/workspaces` and active-member `GET /v1/runtide/context` are read-only archive
   exceptions). OIDC `anthropic-workspace-id` is only an assertion; mismatch returns `403
   workspace_not_accessible` and a missing selection returns `400 workspace_selection_required`.
   User-level routes (`/v1/runtide/workspaces`, invitation lookup/accept) use a separate OIDC-only
   lane with no Workspace binding; `GET /v1/runtide/context` accepts OIDC or a Workspace API key.
4. Handlers require the matching scope (`workspace_read`, `workspace_write`, `workspace_admin`,
   `environment_work`, or `session_claimed`).
5. Write requests with `Idempotency-Key` run short transactions on the dedicated lock pool
   (`MA_IDEMPOTENCY_LOCK_CONNECTIONS`) to replay a matching live response, return `409` for a
   payload mismatch or a concurrent in-progress claim that does not finish within the 5-second wait
   bound, or claim the key with a 60-second leased in-progress marker (encoded with status `0` and
   a JSON token as the body, renewed every 15 seconds while the handler runs). The handler runs
   without holding a lock-pool connection; requests with a status below `500` finalize the row with
   a 24-hour expiry, `5xx` responses and unstorable bodies release the claim immediately so retries
   execute, and abandoned claims expire with the lease and are replaced on the next claim.

The legacy `POST /v1/complete` route uses the same workspace monthly token-budget check as the
harness, run after request validation and before the provider call; a reached budget returns
`429 rate_limit_error` without contacting the provider. After a valid provider response it records
one `usage_ledger` row (`session_id` `sys:v1/complete`, attempt id `compl_<workspace id>_<upstream
completion id>`, provider id `anthropic`, response model) priced through workspace `model_prices`.
Provider `usage` is used when present and valid, with omitted recognized fields recorded as `0`;
missing or malformed usage falls back to estimating the prompt and completion tokens with the
shared text estimator and a warning limited to status and response keys. Ledger writes are
best-effort after the response is produced: write failures log an error and still return the
unchanged completion response. The sentinel session appears in admin usage-report `by_session` rows
without affecting session usage fields. Budget `429` responses follow the shared idempotency
pipeline and are replayed under the same `Idempotency-Key` until the stored record expires.

## Multi-provider model catalog (ADR 0057, with catalog discovery amendment)

`MA_MODEL_PROVIDERS_JSON` is a JSON array of provider profiles (`id`, `protocol`, optional
`base_url`, mutually exclusive `api_key`/`api_key_env`, `list_models`, explicit `models`, and an
optional `catalog` block) injected as one `ProviderConfig` into both the harness `ProviderRouter`
and `AppState.models`. `protocol` is `anthropic` or `openai-compatible` (`openai` alias). When the
variable is unset, the existing `MA_MODEL_PROVIDER`/`MA_ANTHROPIC_API_KEY`/`MA_ANTHROPIC_BASE_URL`
(and `ANTHROPIC_*` aliases) configuration builds one `anthropic` profile; `MA_MODEL_PROVIDER` must
always name a profile in the effective set. Profile ids are unique `[A-Za-z0-9._-]+` strings and
must not consist only of dots (`.`/`..`), base URLs follow the outbound URL policy (no
credentials/query/fragment; https in production; loopback http only outside production),
`api_key_env` resolves a deployment-defined variable (for example `MA_OPENAI_API_KEY`) during
config loading, and missing key material is allowed for anonymous profiles. Debug output and
config reports redact keys.

Each profile may add an optional `catalog` block to decouple Models API discovery from the
inference protocol: `catalog.protocol` (`anthropic` or `openai-compatible`), optional
`catalog.base_url` (inherits the profile base URL), optional `catalog.api_key` or
`catalog.api_key_env` (mutually exclusive; omitted inherits the profile key), optional
`catalog.list_models` (inherits the profile flag), and optional openai-compatible `catalog.path`
(`/`-prefixed, no query/fragment/whitespace/empty or dot segments). When `catalog.base_url` points
at a host different from the inference profile's host, set `catalog.api_key` or
`catalog.api_key_env` explicitly so the inference credential is not sent to a third-party host;
omitting both inherits the profile key. Top-level `models` remains the explicit operator fallback
catalog. Without `catalog`, discovery uses the profile's protocol, base URL, key, and
`list_models` exactly as before, and legacy configuration remains unchanged.

`GET /v1/models` and `GET /v1/models/{model_id}` keep the pinned OpenAPI envelope, `ModelInfo`
required fields, single-segment retrieve path, and optional `beta=true` behavior; they add an
optional `provider=<id>` query parameter (empty or duplicate -> `400`, unknown ->
`404 not_found_error` `model provider not found`, omitted -> default provider). Other unknown query
parameters remain `400`. The `anthropic` catalog adapter keeps native `/v1/models` cursor envelopes
and model objects unchanged when `list_models=true` (forwarding `before_id`/`after_id`/`limit`/`beta`
and sending `x-api-key`/`anthropic-version` when configured), and uses explicit `models` when the
effective `list_models=false` or the native endpoint returns `404`/`405`/`501`; authentication,
rate-limit, 5xx, network, timeout, redirect, oversized, and malformed failures never fall back. The
`openai-compatible` catalog adapter normalizes the base URL (trimming trailing `/`) and queries an
explicit `catalog.path` when set, `<base>/models` when the base path ends in `/v1`, and otherwise
tries `<base>/v1/models` then `<base>/models`, continuing only on `404`/`405`/`501`. It sends
`Accept: application/json` and `Authorization: Bearer <key>` only when a key is set; it accepts
`data[]` (preferred when a response carries both `data` and `models`), `models[]`, and `models`
maps (object, string, or `null` values; string values are display names, with blank strings and
`null` falling back to the id), and applies the same explicit fallback rules; without explicit
models, unsupported endpoints return route-specific `404` errors (`model provider does not support
listing models` for list, `model not found` for retrieve). Normalized catalogs sort and deduplicate
by id, preserve provider-local ids without `/`, map `display_name`/`name` to `display_name`
(otherwise the id), preserve valid RFC3339 timestamps and otherwise use `1970-01-01T00:00:00Z`, set
Anthropic-only metadata (`max_input_tokens`, `max_tokens`, `capabilities`) to `null`, and include
`allowed_fallback_models: null` only when `beta=true`. Normalized lists paginate locally with
`before_id`/`after_id`/`limit` (1..=1000, default 20); unknown cursors return `400`.

Catalog resolution layer order is live provider-native discovery, fresh in-process cache, negative
unsupported marker, last-good revalidation, then explicit `models`. Successful non-empty discovered
normalized catalogs are cached in process for 5 minutes per provider id in a bounded 64-entry table;
native Anthropic passthrough is not cached and explicit `models` fallbacks are derived per request
without overwriting the discovered last-good entry. Expired last-good entries are retained and
revalidated with `If-None-Match` when an `ETag` was captured; `304 Not Modified` refreshes the TTL
and returns the last-good catalog. Failures and empty lists never overwrite last-good; an empty
successful response serves the existing last-good catalog when present and otherwise returns an
empty envelope, without fabricating model ids. Explicit `models` fallback does not overwrite a
discovered last-good entry. When native list discovery returns unsupported statuses (`404`/`405`/`501`)
for every candidate, the provider is marked unsupported for a bounded 60-second TTL in a separate
bounded 64-entry marker table; single-resource retrieve requests never set this marker (an Anthropic
retrieve `404`/`405`/`501`, such as a missing model, and an OpenAI-compatible candidate chain
triggered by retrieve follow retrieve fallback rules without marking the provider). Within that TTL
list and get skip upstream discovery and serve explicit `models` directly (or the route-specific
`404` without explicit models). The marker is cleared by successful list discovery or revalidation
and is never set for authentication, permission, rate-limit, 5xx, network, timeout, redirect,
oversized, or malformed-response failures. Each upstream Models request has a 10-second
per-request timeout (each candidate is bounded independently, so the automatic two-candidate
OpenAI-compatible chain can take up to about 20 seconds in the worst case) and a 2 MiB streamed
response limit with redirects disabled. Multiple `anthropic` profiles can route inference by
configured id prefix; `openai-compatible` profiles are catalog-only and reject inference with a
non-retryable configuration failure. Catalog protocol `openai-compatible` only describes model-list
discovery and does not enable OpenAI inference (neither Responses nor Chat Completions); Gemini,
Bedrock, and Vertex native APIs are not implemented. `POST /v1/complete` keeps legacy Anthropic
default-provider semantics.

## Dream execution (ADR 0062)

Dreams are executed by a background worker in `ma-server` on the existing background store and
`ProviderRouter`; no Managed Agents session, environment worker, or sandbox is created. A tick
claims runnable dreams (`pending`, or `running` whose lease expired) per workspace oldest-first in unarchived
workspaces with `FOR UPDATE SKIP LOCKED`, up to the concurrency-bound batch, and atomically sets
`status = running`, lease owner/expiry, `claim_generation + 1`, `attempt_count + 1`, and
`started_at = COALESCE(started_at, now)`. Renewals require the live owner/generation and an
unexpired lease; terminal writes verify the same fence inside the transaction so a stale owner,
canceled dream, or archived workspace cannot overwrite results or leave output rows. Expired
running dreams at 3 attempts fail closed as `dream_execution_exhausted`.

After renewing the claimed lease and before reading any input content, building the prompt, or
calling the model, the executor re-evaluates authorization for the Dream's recorded creator under
the process isolation profile and current facts (no cached decision): a human creator must still
be an active Workspace member (membership not removed and `principals.disabled_at IS NULL`) with
`view` on every input; a service-account creator must not be disabled and must have `view` on
every input; a Dream with a null creator is allowed only when every input resource is owner-null.
A failed re-check writes the fenced terminal failure in one transaction: status `failed`, error
type `dream_authorization_failed`, zero usage, empty outputs, and one `dream.use` denial audit
with `reason = authorization_revoked`, `execution_identity = dream_executor`, and
`isolation_action = access_denied`; no input is read and no model is called. A lost lease or
canceled Dream abandons the attempt without writing that failure or audit. Once the re-check
passes, the in-flight job completes under the normal lease and cancellation rules. Ticks skip
claiming while the process isolation guard is not `Matched` (the database marker is stale,
unavailable, or unconfirmed), and an already claimed lease is abandoned before lease renewal or
re-check; no inputs are read, no model is called, and no result or audit is written until a
matching marker is observed again.

Execution then re-validates and reads declared memory-store memories and primary-visible session events
in deterministic bounded pages (50,000 characters total, 4,000 per item, 200 items per source,
truncated with markers) and fails closed for missing/archived inputs before calling the model.
The workspace monthly token budget is checked first (`dream_budget_exceeded`). The configured model
is called with no tools and 4096 output tokens under the existing lease TTL, timeout, retry, and
concurrency settings; lease/cancel checks run before attempts, during stream waits/collection, and
between retries.

Successful output is written atomically with the fenced dream completion: a new workspace memory
store named `Dream <dream_id>` with description `Consolidated output of dream <dream_id>`,
metadata `{"dream_id":"<dream_id>"}`, one `/dream.md` memory, and one `created` version. The new
store inherits the Dream's owner pair current at completion and `created_by_principal_id`, never
the executor; an owner-null Dream produces an owner-null store. The dream
gets `outputs = [{"type":"memory_store","memory_store_id":"<id>"}]`, cumulative usage, `completed`
status, `ended_at`, and a `dream.complete` audit. Empty or oversized output fails with
`dream_output_empty`/`dream_output_too_large`; provider failures fail `dream_model_error`; failed
dreams keep empty outputs and a bounded sanitized `DreamError`. Usage is also written to
`usage_ledger` with sentinel `session_id = sys:v1/dreams` and deterministic attempt id
`dream_<dream_id>_<claim_generation>`; ledger failures are logged without changing the dream.
`POST /v1/dreams/{id}/cancel` and workspace archive clear leases; archiving a workspace cancels all
non-terminal dreams in the same transaction. The pinned response shape and null `session_id` are
unchanged.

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
| Models | `GET /v1/models`, `GET /v1/models/{model_id}` (provider profile proxy/normalization; `?beta=true` and `?provider=<id>` accepted) |
| Deployments | `POST/GET /v1/deployments`, `GET/POST /v1/deployments/{id}`, `POST .../archive`, `POST .../pause`, `POST .../unpause`, `POST .../run` |
| Deployment runs | `GET /v1/deployment_runs`, `GET /v1/deployment_runs/{id}` |
| Dreams | `POST/GET /v1/dreams`, `GET /v1/dreams/{id}`, `POST /v1/dreams/{id}/cancel`, `POST /v1/dreams/{id}/archive` |
| Tunnels | `POST/GET /v1/tunnels`, `GET /v1/tunnels/{id}`, `POST .../archive`, `POST .../reveal_token`, `POST .../rotate_token`, `POST/GET .../certificates`, `GET .../certificates/{certificate_id}`, `POST .../certificates/{certificate_id}/archive`; control-plane resources and credentials only, with no connector or data-plane runtime |
| User profiles | `POST/GET /v1/user_profiles`, `GET/POST /v1/user_profiles/{id}`, `POST /v1/user_profiles/{id}/enrollment_url`; public `GET /user-profiles/enrollment/{token}` (pending minimal context, read-only) and `POST /user-profiles/enrollment/{token}/complete` (single-use atomic completion with `user_profile.enrollment.complete` audit); no API key/beta, shared pre-auth limiter, `Cache-Control: no-store`, uniform `404 not_found_error` for unknown/malformed/expired/consumed/archived tokens |
| Legacy completions | `POST /v1/complete` (configured provider proxy with `usage_ledger` accounting and monthly budget precheck; streaming rejected) |
| Sessions | `POST/GET /v1/sessions` (list accepts `deployment_id`), `GET/POST/DELETE /v1/sessions/{id}`, `POST /v1/sessions/{id}/archive`, `POST/GET /v1/sessions/{id}/events`, `GET /v1/sessions/{id}/events/stream` |
| Session resources | `POST/GET /v1/sessions/{id}/resources`, `GET/POST/DELETE /v1/sessions/{id}/resources/{resource_id}` |
| Session threads | `GET /v1/sessions/{id}/threads`, `GET /v1/sessions/{id}/threads/{thread_id}`, `POST .../archive`, `GET .../events`, `GET .../stream` |
| Runtime settings (Runtide extension) | `GET/PATCH /v1/runtide/runtime-settings` (workspace read/write; returns `values`/`defaults`/`overrides` for all 21 workspace-overridable keys; PATCH applies a key subset, `null` clears to the deployment default, and validates types/ranges/enums/cross-field constraints; includes the ADR 0059 `thinking_content_enabled`/`thinking_content_max_bytes` keys and applies to the next harness step/tool operation) |
| Environment work | `GET /v1/environments/{id}/work`, `GET .../work/stats`, `GET .../work/poll`, `GET/POST .../work/{work_id}`, `POST .../work/{work_id}/ack`, `POST .../heartbeat`, `POST .../stop` |
| Environment worker (Runtide extension) | `PUT /v1/runtide/environments/{id}/worker-desired-state` (`workspace_write` + `ResourceWrite`), `GET /v1/runtide/environments/{id}/worker-status` (`ResourceRead`), `POST /v1/runtide/environments/{id}/worker-retry` (`ResourceWrite`); additive extension routes with desired-state/revision writes, launch status and observed-worker projection, admission caps/queue/churn-rate errors, audit actions, and `409 worker_launch_disabled` on writes when `MA_WORKER_LAUNCH_ENABLED=false` |
| Internal launcher (non-Workspace backend API) | `POST /internal/launcher/claims`, `POST /internal/launcher/launches/{launch_request_id}/reports`, `POST /internal/launcher/launches/{launch_request_id}/credentials`, `GET /internal/launcher/snapshot`; bearer `ma_lau_...` only, no beta/version headers, `Cache-Control: no-store` on every response, closed operation set (`404 not_found_error` without a code for unknown paths/methods), and coded errors `launcher_unauthorized` (401), `launch_disabled` (409), `launch_not_found` (404), `launch_lease_lost` / `launch_not_claimable` / `launch_state_conflict` (409), and `launch_event_invalid` (400); lease TTL is server-issued, reports cover `worker_started`/`adopted`/`progress`/`worker_failed`/`release`/`stopped`, credential calls revoke-then-issue with plaintext returned once, and snapshots use an opaque keyset cursor with `limit` clamped `1..=500` |
| Admin extension | Canonical contract in [`admin-api.md`](admin-api.md): `GET/PATCH /v1/runtide/admin/workspaces`, `GET/POST /v1/runtide/admin/api_keys`, `DELETE .../api_keys/{key_id}`, `GET/POST /v1/runtide/admin/environments/{id}/keys`, `DELETE .../keys/{key_id}`, `GET /v1/runtide/admin/audit_log`, `GET/POST /v1/runtide/admin/principals`, `DELETE .../principals/{principal_id}`, `GET/POST .../roles`, `DELETE .../roles/{role}`, `POST .../api_keys`, `GET/PUT /v1/runtide/admin/limits`, `GET /v1/runtide/admin/model_prices`, `GET/PUT/DELETE /v1/runtide/admin/model_prices/{provider_id}/{model}`, `GET /v1/runtide/admin/usage`, `GET /v1/runtide/admin/harnesses`, `GET/PUT /v1/runtide/admin/workspaces/harness`, `GET/PUT /v1/runtide/admin/agents/{id}/harness`, `GET /v1/runtide/admin/environments/{id}/work`, `GET .../work/stats` |
| Unknown / wrong method | `404 not_found_error` / `405 invalid_request_error` in the error envelope |

`GET/PUT /v1/runtide/admin/limits` includes `max_active_workers`, the per-Workspace active
auto-launched worker cap (`null` uses the deployment default; `0` rejects new running transitions).
`GET /v1/runtide/context` capabilities include `worker_launch: {"enabled": <bool>}`.

`GET /metrics` exposes the implemented server-side worker-launch series:
`runtide_launcher_operations_total{operation,outcome}` for the four internal launcher
operations, `runtide_worker_launch_requests_total{route,outcome}` for the three extension routes,
`runtide_worker_launch_admission_total{outcome}` (`allowed`, `quota`, `queue`, `rate_limited`,
`contended`, `disabled`), `runtide_worker_launch_claims_total{outcome}` (`claimed`, `empty`,
`no_headroom`, `unauthorized`), `runtide_worker_launch_report_total{event,outcome}`,
`runtide_worker_launch_credentials_total{action}` (`issue`, `revoke` from the credential endpoint),
`runtide_worker_launch_transitions_total{from,to}` (only transitions observed from claim/report
results: `requested`→`provisioning` and active→`failed`), and the
`runtide_worker_launch_backoff_seconds` histogram (computed delays on non-terminal `worker_failed`
reports). When `MA_WORKER_LAUNCH_ENABLED=true`, the scrape also queries the launcher lane for
`runtide_worker_launch_active` and `runtide_worker_launch_state{state}` gauges (counting current
launches only). `runtide_worker_launch_presence_expired_total` is not emitted because the server
background presence-sweep loop is not wired yet; transitions from extension writes, presence,
archive, retry, and supersede are likewise not instrumented. Structured launcher logs carry
workspace/environment/launch ids, operation, lease generation, and outcome, never credential or
lease-token material; path-supplied launch ids are validated and bounded before logging.

No session-scoped output artifact route (`/v1/sessions/{id}/outputs`) or sandbox
`/mnt/session/outputs` capture path is exposed. Current file/artifact surfaces are Files for direct
client upload/download, session resources for mounted files (`/mnt/session/uploads/*`, input) and
`read_write` memory-store mounts whose agent-generated files write back to the memory store,
session events for content blocks referencing Files via `BlobStore`, and dream completion writing
a new memory store at `/dream.md`.

Every non-2xx response uses `ma_api::ApiError::envelope`. Internal error details are logged via
`tracing` and never returned to callers.

## Persistence, blobs, and secrets

- `ma-server migrate` applies pending migrations from `migrations/` and exits; the serving process
  migrates at startup only with `MA_AUTO_MIGRATE=true` (default `false`). `/readyz` compares the
  full embedded migration set (version, order, and checksum) against `_sqlx_migrations` and fails
  while any migration is missing, unsuccessful, out of order, or checksum-mismatched. Migration
  scripts that copy legacy forced-RLS workspace rows (for example
  `0053_workspace_runtime_settings.sql`) require `MA_DATABASE_MIGRATE_URL` to connect as the table
  owner (or a member of the owner role), a superuser, or a role with `BYPASSRLS`; the migration
  raises an error instead of silently copying zero rows and verifies every copied row before
  committing.
- `ma-server migrate` runs pending migrations first and then, only when OIDC is configured
  (`MA_OIDC_ISSUER`), compares distinct stored `user_identities.issuer` values with the configured
  issuer after ASCII-space trimming and trailing-`/` removal (the same normalization is applied to
  the configured issuer at load and verification). A mismatch exits non-zero with
  `OIDC issuer preflight failed`; preflight is skipped when OIDC is disabled. Because migrations
  commit before preflight runs, migration 0054 (and 0056) may already be recorded when preflight
  fails; do not start the server with mismatched issuers, align the configuration or stored
  identities, and re-run `ma-server migrate`.
- `ma-server validate-constraints` runs `ALTER TABLE ... VALIDATE CONSTRAINT` for every `NOT VALID`
  foreign key in the current schema inside one transaction and exits; it fails without validating
  any constraint when a legacy row still violates one.
- Tables: `idempotency_keys`, `workspaces`, `api_keys`, `audit_log`, `agents`, `agent_versions`,
  `environments`, `files`, `memory_stores`, `memories`, `memory_versions`, `skills`,
  `skill_versions`, `vaults`, `credentials`, `workspace_data_keys`, `workspace_data_key_versions`, `sessions`,
  `session_threads`, `session_events`, `session_deleted_events`, `session_resources`, `environment_work`,
  `environment_work_workers`, `environment_worker_desired_state`, `environment_worker_launches`,
  `workspace_rate_lane_windows`, `session_tokens`, `environment_keys`, `harness_runs`,
  `harness_model_attempts`, `harness_tool_calls`, `harness_mcp_tool_state`, `event_outbox`, `deletion_tombstones`,
  `principals`, `principal_roles`, `users`, `user_identities`, `workspace_memberships`,
  `workspace_invitations`, `workspace_limits`, `workspace_rate_windows`,
  `workspace_runtime_settings`, legacy `workspace_thinking_content` (retained for one release after
  migration `0053_workspace_runtime_settings.sql` and removed in a later release), `usage_ledger`,
  `model_prices`, `organizations`, `deployments`, `deployment_resource_secrets`,
  `deployment_runs`, `dreams`, `tunnels`, `tunnel_certificates`, `user_profiles`, and
  `user_profile_enrollment_urls`. Environment worker desired-state, launch, and churn-lane tables
  use forced workspace RLS; `environment_keys.launch_request_id` records launch-bound credentials,
  `environment_work_workers` carries optional launch attribution and self-reported labels,
  `workspace_limits.max_active_workers` overrides the deployment active-worker cap, and
  Environment/Workspace archive transitions update the desired-state archive gate while
  terminalizing and revoking launch state. The internal launcher lane runs under
  transaction-local `app.launcher_id` and five narrow permissive policies: launch rows for
  claims/reports, read-only desired state, launch-bound `environment_keys` only (manual keys are
  invisible), read-only `environment_work_workers` presence, and insert-only `audit_log`; the
  launcher GUC is set only by `Store::begin_launcher_tx`. Launcher credentials (`ma_lau_...`) are
  deployment configuration rather than database state: `ma-server` hashes the values accepted from
  `MA_WORKER_LAUNCH_CREDENTIAL_FILE` (or the development-only inline source) at startup and keeps
  only digests and stable labels in memory, while `ma-worker-launcher` reads its own plaintext
  credential file and keeps only per-launch local work-root files (`credential`, `provider.json`,
  `state.json`) with no Workspace data or durable launch state. Archiving or terminating a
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
  background workers (outbox, retention, harness/work reaping, maintenance, deployments, dream
  execution) use `MA_DATABASE_BACKGROUND_URL` (required in production; development falls back to `MA_DATABASE_URL`)
  under a separate BYPASSRLS role with RLS pool hooks disabled and a lazy lock pool. The background
  role bypasses RLS by design; the application role must be non-owner and non-BYPASSRLS for RLS to
  confine requests, migrate with `MA_DATABASE_MIGRATE_URL`, and be granted `EXECUTE` on the
  security-definer pre-context auth helpers plus the narrow global identity-resolution and
  current-workspace member-list helpers (the migration grants a role named `runtide_app` when
  present). Migration `0054_identity_workspace_membership.sql` adds global `users`/`user_identities`
  tables with no direct application-role or background-role DML and workspace-owned
  `workspace_memberships`/`workspace_invitations` tables with forced RLS. Migration
  `0055_identity_workspace_m2.sql` adds the narrow cross-Workspace membership-list and invitation
  lookup security-definer functions; the migration conditionally grants EXECUTE only to a role
  named `runtide_app`, so a differently named application role must be granted EXECUTE on both
  functions manually (matching `docs/production-validation.md`). Migration
  `0057_user_profile_enrollment_consumption.sql` adds `user_profile_enrollment_urls.consumed_at`
  and narrow token-hash lookup/completion security-definer functions for the public enrollment
  routes, which check the profile exists and the Workspace is unarchived and write the completion
  audit row atomically; it grants EXECUTE to the migration role and to `runtide_app` when present,
  so a differently named application role needs explicit grants on both functions. Migration
  `0058_dream_executor_leases.sql` adds internal dream execution columns (`started_at`,
  `lease_owner`, `lease_expires_at`, `claim_generation`, `attempt_count`), non-negative checks,
  and a partial claim index; the server background dream executor uses these for
  `FOR UPDATE SKIP LOCKED` claims and generation fencing (ADR 0062). Migration
  `0056_identity_workspace_m3.sql` reconciles mapped
  `kind='user'` principals created by the legacy OIDC JIT helper after 0054 into deterministic
  global users, identities, and memberships (preserving roles, keys, audit history, disabled
  state, and existing memberships; failing loudly on duplicates/collisions) and then drops and
  revokes `runtide_oidc_principal(text,text,text,text,text)`, which no longer exists. OIDC first
  login creates only the global user and identity mapping; Workspace access is authorized by an
  active membership and its `principal_roles`, and OIDC role claims never grant roles. Tunnel
  connector tokens are encrypted with the
  workspace DEK/AAD; enrollment URL tokens are stored only as SHA-256 hashes with a 24-hour expiry,
  consumed at most once via `POST /user-profiles/enrollment/{token}/complete` (which sets
  `consumed_at` and writes the `user_profile.enrollment.complete` audit row in one statement), and
  neither expired nor consumed rows are pruned automatically by the server. `GET` enrollment
  lookups are read-only. Expired `idempotency_keys` rows are deleted in
  bounded `FOR UPDATE SKIP LOCKED` batches by a background maintenance task started by `ma-server`
  (every 5 minutes while serving, stopping on shutdown), and expired `stopping` environment work is
  finalized by the background reaper every 5 seconds in workspace-scoped batches. Work-stop and
  reaper finalization persist the stopped row before waking the session run; a wake failure warns
  without rolling back the stopped row or skipping remaining reaper rows, and the compensation
  sweep re-wakes the run later. Legacy
  single-column foreign keys covered by the composite workspace foreign keys are removed by
  migrations `0043`-`0046`, and audited index additions/redundancy removals are governed by
  migrations `0024`-`0042` (ADR 0038). Canonical session events are mirrored to a transactional `event_outbox` by a background worker, and retention sweeps mark and physically purge expired sessions/events under workspace policy overrides with deletion tombstones recorded for restore reconciliation. `session_deleted_events` sentinel rows survive the session hard-delete cascade, are purged in bounded batches by `sweep_retention` after the workspace `session_events_days` retention window, and are removed with `session`/`session_events` tombstones by `replay_deletion_tombstones` and restore reconciliation (ADR 0048). The same bounded sweep deletes idle `environment_work_workers` rows (default 7 days after last poll), `session_tokens` belonging to terminal `stopped` work once both the work's terminal timestamp (`COALESCE(stopped_at, updated_at)`) and any `revoked_at` are older than the token window (default 7 days), and terminal `stopped` `environment_work` rows (default 30 days after stop), using the per-workspace `environment_work_worker_days`, `session_token_days`, and `environment_work_days` overrides. Non-terminal work (`queued`, `starting`, `active`, `stopping`) and its tokens are never deleted by retention; each sweep class is individually bounded by the batch limit, and while eligible tokens are pruned before terminal work deletion, cascade from terminal work deletion can additionally remove that work's remaining tokens. Queue retention windows must exceed the longest running work lifetime and stopping grace. Migrations `0059`-`0060` add concurrent indexes matching the idle-worker and terminal-work cuts and drive terminal-work token cleanup through `session_tokens_work_idx`.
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
  subcommands call the canonical `/v1/runtide/admin/**` HTTP API (see [`admin-api.md`](admin-api.md))
  with an admin key (`--api-key`/`MA_API_KEY`, `--base-url`/`MA_BASE_URL`). `workspace update-name`
  uses `PATCH /v1/runtide/admin/workspaces`; `--workspace-id` is a client-side assertion against
  `GET /v1/runtide/admin/workspaces`, not a path segment. Admin CLI credentials never fall back to
  model-provider `ANTHROPIC_*` variables, redirects are disabled, and plaintext `http` is accepted
  only for loopback URLs.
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
`MA_*` environment variables < explicit CLI flags (the global `--config <path>` flag selects the
file and the global `--allow-isolation-profile-relaxation` flag applies only to the serve startup
path; there are no per-setting CLI flags). The config file is optional: `--config <path>`
overrides `MA_CONFIG_FILE`, which overrides `runtide.toml` in the working directory. An absent
default file is ignored; a file selected by `--config` or `MA_CONFIG_FILE` must exist and parse.
The selected file must be a regular file (symlinks are rejected). Because it may contain secrets,
restrict it to mode `0600`; group/other-accessible permissions produce a warning in development and
are rejected under `deployment_profile = "production"`.

The file is a flat TOML subset: top-level `key = value` entries with `#` comments, an optional UTF-8
BOM, and quoted string, boolean, integer, or float values. Table headers and arrays are rejected.
Keys map one-to-one onto the `MA_*` variables below; file values use the same parsing, validation,
and deployment-profile checks as environment values, and secrets are never logged or printed.

### Deployment isolation profile

`MA_ISOLATION_PROFILE` (config key `isolation_profile`) is deployment startup configuration, not a
Workspace runtime setting and not changeable through any API, PATCH route, header, or harness
setting. Values are `workspace_shared` (default, rank 0), `owner_scoped` (rank 1), and
`owner_scoped_strict` (rank 2). An unset value resolves to `workspace_shared`; an invalid value fails
configuration loading, startup, `config check`, and `doctor` for every deployment profile. `config
check` prints the effective value with its source and `doctor` prints it in the `config` check.

`ma-server` reconciles the local profile with the single-row deployment-global
`deployment_isolation_profile` marker at startup using the application database role: a missing
marker is inserted with the local profile; a stricter local profile atomically advances the marker
under a row lock and records `previous_profile`/`recorded_at`; an equal profile continues; a weaker
local profile refuses startup unless the global `--allow-isolation-profile-relaxation` flag is
supplied, in which case the marker records `previous_profile`, `relaxed_at`, and `recorded_at` and
emits a structured operational log (relaxation is not written to workspace-scoped `audit_log`).
Concurrent startups serialize on the marker row and never regress it during normal tightening. The
marker table has no RLS, is owned by the migration role, grants the runtime roles only `SELECT`,
`INSERT`, and `UPDATE`, and restored backup/PITR markers follow the same startup comparison.

Each serving process runs a background heartbeat (2-second interval, 5-second read timeout) using
the background database role and caches the latest observation in a process-level guard owned by
`AppState`. A confirmed stricter marker (`local < marker`) becomes stale immediately: `/readyz`
returns `503`, `runtide_isolation_profile_matches_db_marker` becomes `0`, and protected human and
Workspace API-key `/v1/**` requests (business, admin, extension, and new SSE opening requests) fail
closed with `503 api_error` and `error.details.error_code = "isolation_profile_stale"`. A confirmed
weaker marker (`local > marker`, for example an external database change) becomes unavailable
immediately with `isolation_profile_unavailable` and an operational log. Marker read failures never
fail open: one transient failure retains the previous matching observation within the grace window,
while two consecutive failures or 15 seconds without a successful matching read (whichever comes
first) fail closed as `isolation_profile_unavailable` until a successful read confirms a match.
Worker environment-key routes, session-token routes, public enrollment routes, `/healthz`, and
`/metrics` are exempt from the extra guard; authentication failures still return their normal
errors before the guard is evaluated. `/readyz` is not exempt from the guard: it returns 503 when
the guard is stale or unavailable and drains the replica from load balancing. `/healthz` stays
`{"status":"ok"}` and leaks no profile. `/readyz` includes `isolation_profile` when ready;
`/metrics` exposes
`runtide_isolation_profile{profile="..."} 1` and `runtide_isolation_profile_matches_db_marker`.
`GET /v1/runtide/context` capabilities include `isolation_profile`,
`isolation_read_path_enforced` (`true`), `sees_others_resources` (`true` for
`workspace_shared`, `false` for `owner_scoped` and `owner_scoped_strict`), and
`worker_launch` (`{"enabled": <bool>}`, no profile list). A cached matching
observation also fails closed when no successful marker read has occurred for the grace window, so
a dead heartbeat task cannot fail open.

The marker heartbeat uses the background database role (`MA_DATABASE_BACKGROUND_URL`, or
`MA_DATABASE_URL` when unset). If that role is unavailable or cannot read the marker, `/readyz`
drains after the grace window and protected human/Workspace-key requests fail closed with
`isolation_profile_unavailable`; exempt environment-key/session-token data-plane traffic, public
enrollment, and operational probes keep their own capability/claim and database-failure semantics
without receiving the additional isolation guard error.

Current behavior scope: marker reconciliation, startup relaxation rules, the heartbeat fail-closed
guard, readiness, metrics, context capabilities, and owner-scoped authorization for all five
privacy resource families are enforced. Every authenticated human or Workspace API-key request
builds a request subject context (primary principal, `workspace_members` only for active human
members, Workspace role, credential scopes, optional break-glass context). OIDC request
authorization reuses the enabled `kind = "user"` principal and active membership that
authentication validated earlier in the same request (the global user id is deterministic from
the normalized issuer and subject); Workspace API-key authentication returns the key context,
archived state, bound principal id and kind, and human membership activity in its single
pre-context security-definer lookup, and request authorization reuses those same-request facts
without another query. No authorization decision is cached across requests. Session routes
(`list`, `get`, events, SSE open/replay, threads, thread events and streams, session resources),
file routes (`list`, metadata, content, delete), memory store routes (stores, memories, memory
versions), dream routes (`list`, `get`, cancel, archive), and deployment routes (`list`, `get`,
update, archive, pause, unpause, run, deployment-run list/get) use the shared domain policy
provider and the single `ma-store` `AccessScope` compiler for list pushdown and scoped point
reads/mutations.
Memory versions reuse the parent memory store predicate; deployment runs reuse the parent
deployment predicate; worker environment-key routes and claim-bound session-token/git-credential
routes keep their capability and claim semantics unchanged. Ownership, grants, implicit admin
override (`owner_scoped`), and explicit break-glass headers (`owner_scoped_strict`) never raise the
Workspace RBAC role; invisible or cross-Workspace resources return `404 not_found_error`, and
visible resources lacking an action return `403 permission_error`. Structured authorization audit
covers override, break-glass, grant allow, visible denials, and one list row per request for
override or grant-backed lists; owner self-access, owner-null normal access, and invisible `404`
probes are not audited. Session archive/delete, file delete, memory store archive/delete, dream
archive, and deployment archive revoke active grants in the same transaction. Sharing, transfer, and
claim run on the literal `/v1/runtide/{sessions,files,memory_stores,dreams,deployments}/{id}/shares`,
`.../shares/{grant_id}`, `.../transfer`, and `.../claim` routes through the same policy provider
(`share` and `claim` actions), the same grantee/role/expiry validation, the
`workspaces -> invitations -> memberships -> principals -> resource rows -> resource_grants` lock
order, and the 64-per-resource/256-per-grantee active-grant limits; `GET /v1/runtide/context`
publishes the matching `sharing` capability block. Member removal and principal disablement revoke
both directions of grants in the same transaction and leave the owned resources orphaned with their
original owner pair.

Dream creation validates `view` on every referenced input memory store and session through the
shared policy provider before persisting the Dream (invisible inputs `404`, visible lacking action
`403`, visible archived memory stores keep `400`, no row/work on failure). The Dream executor
re-checks the recorded creator after renewing its lease and before reading input content or
calling the model (active non-disabled human member / non-disabled service account with `view` on
every input; null creator only over owner-null inputs); a denial writes the fenced `failed`
transition, zero usage, empty outputs, and `authorization_revoked` `dream_executor` audit in one
transaction. A completed Dream's output memory store inherits the Dream's current owner pair and
`created_by_principal_id`, and a deployment run session inherits the deployment's owner pair and
`created_by_principal_id` rather than the scheduler or invoking actor; owner-null parents produce
owner-null children, and executors/schedulers/workers never become owners.

Session creation and resource attachment validate each file and memory-store target against the
caller (file and `read_only` memory mounts require `view`; `read_write` and default memory mounts
require `use`; invisible targets are `404`, visible targets lacking the action are `403`, and
rejected requests create no session or resource row), and deployment resource configuration
validates the same targets on create and resource replacement. In owner-scoped profiles session
resource lists, point reads, and embedded session `resources` arrays require independent target
`view` for file and memory-store attachments: hidden attachments are filtered, point reads return
`404`, and GitHub repository attachments follow session visibility. Target grants take effect
immediately and session grants never cascade. Files and memory stores created for a session inherit
the session's owner pair and recorded creator through the store-layer
`session_artifact_attribution` helper; workers, Dream executors, and schedulers never become
owners; owner-null sessions produce owner-null artifacts; and writes into an existing shared memory
store with `use` keep the store's owner and creator unchanged. Worker environment-key routes and
claim-bound session-token raw hydration keep their existing capability and claim semantics in every
profile, including full session attachment hydration. Accepted boundaries: already-open SSE streams
are not proactively terminated on grant revocation or member removal (revocation is
request-granularity for new requests, reconnects, and list/get); there is no session-scoped output
artifact route; sharing a session does not cascade grants to attached resources; background
execution re-checks use the recorded principal without key-level provenance; and existing
attachments stay claim-bound until removed. Default `workspace_shared` behavior and wire output are
unchanged.

The following 21 keys are deployment defaults and can be overridden per workspace at runtime
through `GET/PATCH /v1/runtide/runtime-settings`: `thinking_content_enabled`,
`thinking_content_max_bytes`, `harness_max_model_attempts`, `harness_model_timeout_seconds`,
`multiagent_max_concurrent_threads`, `multiagent_max_threads_per_session`,
`mcp_discovery_timeout_seconds`, `mcp_max_list_pages`, `mcp_max_tools`, `mcp_max_cursor_bytes`,
`mcp_max_tool_name_bytes`, `mcp_max_tool_schema_bytes`, `mcp_max_catalog_bytes`,
`mcp_max_page_response_bytes`, `mcp_max_description_chars`, `mcp_load_mode`,
`mcp_max_eager_tools`, `mcp_max_eager_catalog_bytes`, `web_timeout_seconds`,
`web_fetch_max_bytes`, and `web_fetch_max_redirects`. Overrides are stored in
`workspace_runtime_settings` with forced workspace RLS and audited updates; omitted keys follow
the deployment defaults. Numeric bounds are inclusive and match the runtime-settings API: see
[`compatibility.md`](compatibility.md) for the per-key minimum and maximum values. The same bounds
apply to deployment `MA_*` configuration, and stored out-of-range overrides fail closed. Each
harness model step or server-executed tool/multiagent operation reads the override row once from
Postgres (an indexed primary-key lookup, not cached across steps). Workspace
`harness_model_timeout_seconds` overrides apply to harness model attempts, harness MCP tool calls,
and harness-side MCP OAuth refreshes (clamped to the 10-second OAuth outbound ceiling); the HTTP
`POST /v1/vaults/{vault_id}/credentials/{credential_id}/mcp_oauth_validate` route keeps the
deployment-default OAuth timeout. `MA_WEB_ALLOWED_HOSTS`, `MA_WEB_SEARCH_ENDPOINT`,
`MA_WEB_SEARCH_API_KEY`, `MA_MCP_ALLOWED_HOSTS`, `MA_MCP_SERVER_POLICIES_JSON`, and the MCP
list-cache settings remain deployment-wide (per-server MCP policies keep precedence over
workspace defaults).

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
| `database_statement_timeout_ms` | `MA_DATABASE_STATEMENT_TIMEOUT_MS` |
| `database_idle_in_transaction_session_timeout_ms` | `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` |
| `database_max_lifetime_ms` | `MA_DATABASE_MAX_LIFETIME_MS` |
| `max_body_bytes` | `MA_MAX_BODY_BYTES` |
| `kms_provider` | `MA_KMS_PROVIDER` |
| `kms_master_key` | `MA_KMS_MASTER_KEY` |
| `vault_addr` | `MA_VAULT_ADDR` |
| `vault_token` | `MA_VAULT_TOKEN` |
| `vault_transit_key` | `MA_VAULT_TRANSIT_KEY` |
| `vault_namespace` | `MA_VAULT_NAMESPACE` |
| `dek_cache_ttl_seconds` | `MA_DEK_CACHE_TTL_SECONDS` |
| `deployment_profile` | `MA_DEPLOYMENT_PROFILE` |
| `isolation_profile` | `MA_ISOLATION_PROFILE` |
| `blob_backend` | `MA_BLOB_BACKEND` |
| `blob_dir` | `MA_BLOB_DIR` |
| `s3_endpoint` | `MA_S3_ENDPOINT` |
| `s3_bucket` | `MA_S3_BUCKET` |
| `s3_region` | `MA_S3_REGION` |
| `s3_access_key_id` | `MA_S3_ACCESS_KEY_ID` |
| `s3_secret_access_key` | `MA_S3_SECRET_ACCESS_KEY` |
| `server_base_url` | `MA_SERVER_BASE_URL` (falls back to `MA_BASE_URL`) |
| `enrollment_base_url` | `MA_ENROLLMENT_BASE_URL` (falls back to `server_base_url`) |
| `model_provider` | `MA_MODEL_PROVIDER` |
| `model_providers_json` | `MA_MODEL_PROVIDERS_JSON` |
| `anthropic_api_key` | `MA_ANTHROPIC_API_KEY` (environment fallback `ANTHROPIC_API_KEY`) |
| `anthropic_base_url` | `MA_ANTHROPIC_BASE_URL` (environment fallback `ANTHROPIC_BASE_URL`) |
| `harness_lease_ttl_seconds` | `MA_HARNESS_LEASE_TTL_SECONDS` |
| `harness_max_model_attempts` | `MA_HARNESS_MAX_MODEL_ATTEMPTS` |
| `harness_model_timeout_seconds` | `MA_HARNESS_MODEL_TIMEOUT_SECONDS` |
| `harness_concurrency` | `MA_HARNESS_CONCURRENCY` |
| `thinking_content_enabled` | `MA_THINKING_CONTENT_ENABLED` |
| `thinking_content_max_bytes` | `MA_THINKING_CONTENT_MAX_BYTES` |
| `mcp_allowed_hosts` | `MA_MCP_ALLOWED_HOSTS` |
| `mcp_discovery_timeout_seconds` | `MA_MCP_DISCOVERY_TIMEOUT_SECONDS` |
| `mcp_max_list_pages` | `MA_MCP_MAX_LIST_PAGES` |
| `mcp_max_tools` | `MA_MCP_MAX_TOOLS` |
| `mcp_max_cursor_bytes` | `MA_MCP_MAX_CURSOR_BYTES` |
| `mcp_max_tool_name_bytes` | `MA_MCP_MAX_TOOL_NAME_BYTES` |
| `mcp_max_tool_schema_bytes` | `MA_MCP_MAX_TOOL_SCHEMA_BYTES` |
| `mcp_max_catalog_bytes` | `MA_MCP_MAX_CATALOG_BYTES` |
| `mcp_max_page_response_bytes` | `MA_MCP_MAX_PAGE_RESPONSE_BYTES` |
| `mcp_max_description_chars` | `MA_MCP_MAX_DESCRIPTION_CHARS` |
| `mcp_list_cache_ttl_seconds` | `MA_MCP_LIST_CACHE_TTL_SECONDS` |
| `mcp_list_cache_max_bytes` | `MA_MCP_LIST_CACHE_MAX_BYTES` |
| `mcp_list_cache_max_entries` | `MA_MCP_LIST_CACHE_MAX_ENTRIES` |
| `mcp_load_mode` | `MA_MCP_LOAD_MODE` |
| `mcp_max_eager_tools` | `MA_MCP_MAX_EAGER_TOOLS` |
| `mcp_max_eager_catalog_bytes` | `MA_MCP_MAX_EAGER_CATALOG_BYTES` |
| `mcp_server_policies_json` | `MA_MCP_SERVER_POLICIES_JSON` |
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
| `worker_launch_enabled` | `MA_WORKER_LAUNCH_ENABLED` |
| `worker_launch_credential_file` | `MA_WORKER_LAUNCH_CREDENTIAL_FILE` |
| `worker_launch_credential` | `MA_WORKER_LAUNCH_CREDENTIAL` |
| `worker_launch_default_profile` | `MA_WORKER_LAUNCH_DEFAULT_PROFILE` |
| `worker_launch_max_active_per_workspace` | `MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` |
| `worker_launch_global_cap` | `MA_WORKER_LAUNCH_GLOBAL_CAP` |
| `worker_launch_queue_cap` | `MA_WORKER_LAUNCH_QUEUE_CAP` |
| `worker_launch_failure_threshold` | `MA_WORKER_LAUNCH_FAILURE_THRESHOLD` |
| `worker_launch_backoff_initial_ms` | `MA_WORKER_LAUNCH_BACKOFF_INITIAL_MS` |
| `worker_launch_backoff_max_ms` | `MA_WORKER_LAUNCH_BACKOFF_MAX_MS` |
| `worker_launch_lease_seconds` | `MA_WORKER_LAUNCH_LEASE_SECONDS` |
| `worker_launch_presence_timeout_seconds` | `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` |
| `worker_launch_sweep_seconds` | `MA_WORKER_LAUNCH_SWEEP_SECONDS` |
| `worker_launch_sweep_batch` | `MA_WORKER_LAUNCH_SWEEP_BATCH` |
| `worker_launch_change_limit_per_minute` | `MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` |
| `worker_launch_history_retention_days` | `MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS` |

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
settings (local master key or Vault Transit client construction), worker auto-launch configuration
summary (enabled/disabled, default profile, caps), Postgres connectivity, and schema readiness
against `_sqlx_migrations`. Text output prints `PASS`/`WARN`/`FAIL`/`SKIP` rows with
actionable remediation; `--json` emits `{ "ok": bool, "checks": [...] }`. Output is secret-safe and
the command exits nonzero when any check fails.

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `MA_CONFIG_FILE` | no | `runtide.toml` if present | Optional path to the declarative TOML configuration file; overridden by `--config <path>` |
| `MA_DATABASE_URL` | yes | — | Primary Postgres connection string (application role) |
| `MA_DATABASE_BACKGROUND_URL` | production | primary URL | Privileged/BYPASSRLS connection string for outbox, retention, maintenance, and harness/work reaping; required in production |
| `MA_DATABASE_MIGRATE_URL` | migrate/validate | primary URL | Privileged schema-owner/BYPASSRLS connection string for `ma-server migrate` and `validate-constraints` |
| `MA_RETENTION_INTERVAL_SECONDS` | no | `300` | Retention/tombstone sweep interval in seconds |
| `MA_BIND_ADDR` | no | `127.0.0.1:8080` | HTTP listen address |
| `MA_SERVER_BASE_URL` | no | `http://127.0.0.1:8080` (or `MA_BASE_URL` fallback) | Public base URL for absolute server URLs (for example user-profile enrollment links); https required in production |
| `MA_ENROLLMENT_BASE_URL` | no | resolved `MA_SERVER_BASE_URL` | Public base URL for user-profile enrollment links; falls back to the resolved server base URL when unset or blank; same http(s)/credentials/query/fragment rules and https required in production |
| `MA_AUTH_RATE_LIMIT_PER_MINUTE` / `MA_AUTH_MAX_CONCURRENT` | no | `600` / `128` | Pre-authentication request budget per TCP peer IP per server replica for `/v1/**` routes and public user-profile enrollment routes (probes exempt; size for aggregate traffic behind ingress/SNAT) and global concurrent authentication-attempt budget |
| `MA_DEPLOYMENT_PROFILE` | no | `production` | `production` requires Vault Transit KMS + S3 blobs (server) and container or kubernetes sandbox + https worker URL (worker) with a unique worker identity (`MA_WORKER_ID`/`--worker-id`, stable per worker for crash reconciliation), plus https for server and enrollment base URLs/OIDC/S3/OTLP, a separate background DB role, and `MA_AUTO_MIGRATE=false`; `development` allows local providers and loopback HTTP |
| `MA_ISOLATION_PROFILE` | no | `workspace_shared` | Deployment isolation profile: `workspace_shared`, `owner_scoped`, or `owner_scoped_strict`; valid in every deployment profile, validated at startup/config load, compared with the deployment-global database marker, and gated at runtime by the heartbeat fail-closed guard (see Deployment isolation profile above); lowering below the marker requires `--allow-isolation-profile-relaxation` on serve |
| `MA_SANDBOX_PROVIDER` | no | `local` | Worker sandbox provider: `container` or `kubernetes` required in production, `local` allowed only with `development` |
| `MA_SANDBOX_CONTAINER_IMAGE` / `MA_SANDBOX_CONTAINER_RUNTIME` / `MA_SANDBOX_CONTAINER_CPUS` / `MA_SANDBOX_CONTAINER_MEMORY_MB` / `MA_SANDBOX_CONTAINER_PIDS_LIMIT` / `MA_SANDBOX_CONTAINER_DISK_MB` / `MA_SANDBOX_CONTAINER_EGRESS` | container or kubernetes | — / `docker` / `1.0` / `512` / `256` / `1024` / `none` | Container sandbox image/runtime selector (`docker` uses the Docker API socket; `podman`/absolute path invokes the CLI) and shared resource limits (CPU, memory, PID, storage quota; also used by the Kubernetes provider). Egress mode (`none` or `proxied`; `proxied` is container-only) |
| `MA_SANDBOX_CONTAINER_EGRESS_ALLOWLIST` / `MA_SANDBOX_CONTAINER_EGRESS_ALLOW_HTTP` / `MA_SANDBOX_CONTAINER_EGRESS_*_TIMEOUT_SECONDS` / `MA_SANDBOX_CONTAINER_EGRESS_MAX_*` / `MA_SANDBOX_CONTAINER_EGRESS_CA_VALIDITY_SECONDS` / `MA_SANDBOX_CONTAINER_EGRESS_PROXY_PORT` / `MA_SANDBOX_CONTAINER_EGRESS_HOST_GATEWAY_FIREWALL_ACKNOWLEDGED` | proxied | empty / `false` / `5` / `10` / `120` / `32` / `32768` / `16777216` / `67108864` / `86400` / `3128` / `false` | Proxied egress exact `host[:port]` allowlist, development-only plaintext HTTP opt-in, bounded proxy timeouts/concurrency/header and body sizes, ephemeral CA lifetime, fixed gateway listener port (`>= 1024`), and ADR 0042 host/network firewall acknowledgement required when `proxied`; validated at startup. Proxied containers receive `HTTPS_PROXY`/`https_proxy` (plus plaintext `HTTP_PROXY`/`http_proxy` only when `ALLOW_HTTP` is enabled) and the read-only public CA path via `SSL_CERT_FILE`, `GIT_SSL_CAINFO`, `NODE_EXTRA_CA_CERTS`, `REQUESTS_CA_BUNDLE`, `CURL_CA_BUNDLE`, and `PIP_CERT` (ADR 0051); `none` egress receives neither and the system trust store is unchanged |
| `MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS` / `MA_SANDBOX_CONTAINER_SESSION_IDLE_TIMEOUT_SECONDS` / `MA_SANDBOX_CONTAINER_SESSION_CLEANUP_TIMEOUT_SECONDS` | no | `8` / `1800` / `10` | Persistent session container/Pod lifecycle bounds: per-worker cap, idle reclamation timeout, and force-removal cleanup timeout (validated at startup; shared by container and kubernetes providers) |
| `MA_SANDBOX_KUBERNETES_IMAGE` / `MA_SANDBOX_KUBERNETES_NAMESPACE` / `MA_SANDBOX_KUBERNETES_API_URL` / `MA_SANDBOX_KUBERNETES_TOKEN_FILE` / `MA_SANDBOX_KUBERNETES_CA_CERT_FILE` / `MA_SANDBOX_KUBERNETES_WORK_VOLUME` / `MA_SANDBOX_KUBERNETES_NODE_NAME` / `MA_SANDBOX_KUBERNETES_QUOTA_ENFORCEMENT_ACKNOWLEDGED` | kubernetes | — / — / `https://kubernetes.default.svc` / `/var/run/secrets/kubernetes.io/serviceaccount/token` / `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt` / — / — / `false` | Kubernetes Pod sandbox provider (ADR 0043): image, sandbox namespace, `https` API URL (production), per-request ServiceAccount token file, CA bundle, shared work volume (`pvc:<claim>` or `hostPath:<absolute path>`), worker node pinning for `hostPath`, and required PID/disk/NetworkPolicy enforcement acknowledgement. `proxied` egress is rejected; the worker creates per-Pod deny-all NetworkPolicies |
| `MA_AUTO_MIGRATE` | no | `false` | Apply migrations at startup (development only) |
| `MA_DATABASE_MAX_CONNECTIONS` | no | `10` | Primary Postgres connection pool size per server replica |
| `MA_DATABASE_ACQUIRE_TIMEOUT_MS` | no | `5000` | Postgres pool acquire timeout in milliseconds |
| `MA_DATABASE_STATEMENT_TIMEOUT_MS` | no | `120000` | Per-statement timeout applied to primary and lock pool connections, in milliseconds (`1..=3600000`); bounds one running SQL statement |
| `MA_DATABASE_IDLE_IN_TRANSACTION_SESSION_TIMEOUT_MS` | no | `300000` | Idle-in-transaction session timeout applied to primary and lock pool connections, in milliseconds (`1..=3600000`); terminates a transaction left idle between statements |
| `MA_DATABASE_MAX_LIFETIME_MS` | no | `1800000` | Maximum lifetime of pooled Postgres connections on both pools, in milliseconds (`1..=86400000`); pooled sessions are recycled after this lifetime |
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
| `MA_OIDC_ISSUER` / `MA_OIDC_AUDIENCE` / `MA_OIDC_JWKS_URI` | no | — | OIDC/JWT bearer authentication; all three must be set together; production requires https issuer and JWKS; issuer/JWKS reject embedded credentials/query/fragment; the configured issuer is normalized with ASCII-space trim and trailing-`/` removal; first login creates only a global user/identity (no Workspace, principal, membership, or viewer); Workspace-selected routes require active membership via the `x-runtide-workspace-id` selector or verified workspace claim default, with `anthropic-workspace-id` as an assertion only; OIDC role claims never grant roles |
| `MA_OIDC_WORKSPACE_CLAIM` / `MA_OIDC_ROLES_CLAIM` / `MA_OIDC_SUBJECT_CLAIM` | no | `workspace_id` / `roles` / `sub` | OIDC claim names (`roles` is retained for configuration compatibility and never grants Workspace authorization) |
| `RUST_LOG` | no | `info` | `tracing-subscriber` filter directive |
| `MA_BASE_URL` / `MA_API_KEY` | CLI | `http://127.0.0.1:8080` / — | Defaults for `ma-server api-key`, `env-key`, `workspace` admin HTTP commands; model-provider `ANTHROPIC_*` fallback is not used, redirects are disabled, and non-loopback URLs must use `https` |
| `MA_MODEL_PROVIDER` | no | `anthropic` | Default provider for bare model ids; must exist in the effective `MA_MODEL_PROVIDERS_JSON` profiles (or the legacy `anthropic` profile) |
| `MA_MODEL_PROVIDERS_JSON` | no | — | JSON array of provider profiles (`id`, `protocol` `anthropic`/`openai-compatible`, optional `base_url`, mutually exclusive `api_key`/`api_key_env`, `list_models` default `true`, explicit `models`, optional `catalog` block with `protocol`, inherited `base_url`/`api_key`/`api_key_env`/`list_models`, and openai-compatible `path` with no empty/dot segments); `api_key_env` names a deployment-defined environment variable; profile and catalog base URLs follow the outbound URL policy (https in production, loopback http only outside production, no credentials/query/fragment); when a catalog base URL targets a different host than inference, set a catalog-specific key explicitly instead of inheriting the inference key |
| `MA_ANTHROPIC_API_KEY` | model calls | — | Server-side Anthropic API key (`ANTHROPIC_API_KEY` also accepted); missing key fails model requests cleanly |
| `MA_ANTHROPIC_BASE_URL` | no | `https://api.anthropic.com` | Anthropic Messages base URL (`ANTHROPIC_BASE_URL` also accepted) when `MA_MODEL_PROVIDERS_JSON` is unset; must use https in production, plaintext http is allowed only for loopback outside production, and rejects embedded credentials/query/fragment |
| `MA_HARNESS_LEASE_TTL_SECONDS` | no | `30` | Harness run lease TTL |
| `MA_HARNESS_MAX_MODEL_ATTEMPTS` | no | `3` | Maximum model attempts per step (`1-10`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_HARNESS_MODEL_TIMEOUT_SECONDS` | no | `300` | Per-attempt model timeout in seconds (`1-3600`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_HARNESS_CONCURRENCY` | no | `4` | Concurrent harness run workers |
| `MA_THINKING_CONTENT_ENABLED` | no | `false` | Deployment-default enablement for the opt-in Runtide thinking-content extension (ADR 0059): persists readable reasoning as `runtide.thinking` canonical events and streams it as `event_deltas[]=runtide.thinking` previews; each workspace can override enablement at runtime through `GET/PATCH /v1/runtide/runtime-settings`; disabled preserves the official contract with no extension events or previews |
| `MA_THINKING_CONTENT_MAX_BYTES` | no | `65536` | Deployment-default maximum UTF-8 bytes of readable thinking text persisted per block and streamed per preview block (`1024..=1048576`); longer blocks persist the largest valid UTF-8 prefix with `truncated: true`; workspace-overridable through `/v1/runtide/runtime-settings` |
| `MA_ACP_HARNESSES_JSON` | no | empty | JSON array of standard Zed ACP v1 harness drivers (id, version, description, optional top-level `turn_timeout_seconds` default 300, range 1..=315360000 for independent setup/prompt deadlines, transport with absolute stdio `cwd`, `permission_mode` deny/allow_once, optional pool settings `max_processes` default 1, `max_sessions_per_process` default 16 (`0` = ephemeral), `idle_ttl_seconds` default 300, `ephemeral` default false, `shared_trusted_execution_domain` default false, capabilities); stdio env is explicit or selected via `env_allowlist`; production HTTP URLs require HTTPS and reject loopback/private/link-local hosts |
| `MA_ACP_ALLOW_STDIO_IN_PRODUCTION` | no | `false` | Explicit operator opt-in for stdio ACP commands in the `production` deployment profile; commands and `cwd` must be absolute paths |
| `MA_MCP_ALLOWED_HOSTS` | no | empty | Optional comma-separated allowlist of MCP hostnames permitted to resolve to loopback, link-local, or private addresses in the `production` deployment profile; HTTPS is still required |
| `MA_MCP_DISCOVERY_TIMEOUT_SECONDS` | no | `30` | Single overall MCP tool discovery deadline in seconds covering connection initialization and all pages (`1-300`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_LIST_PAGES` | no | `64` | Maximum MCP `tools/list` pages requested per server (`1-1024`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_TOOLS` | no | `2048` | Maximum MCP tools accepted per server before discovery fails closed (`1-65536`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_CURSOR_BYTES` | no | `65536` | Maximum MCP `nextCursor` size in UTF-8 bytes (`1-1048576`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_TOOL_NAME_BYTES` | no | `256` | Maximum MCP tool name size in UTF-8 bytes; overlong names fail discovery rather than being renamed (`1-4096`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_TOOL_SCHEMA_BYTES` | no | `65536` | Maximum compact serialized MCP tool input-schema size in bytes (`1-16777216`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_CATALOG_BYTES` | no | `4194304` | Maximum accumulated compact MCP catalog size in bytes per server (`1-33554432`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_PAGE_RESPONSE_BYTES` | no | `8388608` | Maximum raw MCP page JSON/SSE response size in bytes enforced before parsing (`1-67108864` and at least `MA_MCP_MAX_CATALOG_BYTES`, workspace-overridable through `/v1/runtide/runtime-settings`); the effective transport cap is `max(MA_MCP_MAX_PAGE_RESPONSE_BYTES, 2 * MA_MCP_MAX_CATALOG_BYTES)` |
| `MA_MCP_MAX_DESCRIPTION_CHARS` | no | `2048` | Maximum sanitized MCP tool description length in Unicode characters before accounting (`1-65536`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_LIST_CACHE_TTL_SECONDS` | no | `60` | Successful MCP discovery cache TTL in seconds (`0` disables caching; must be non-negative); entries are scoped by workspace, canonical URL, credential binding, and token fingerprint |
| `MA_MCP_LIST_CACHE_MAX_BYTES` | no | `67108864` | Global MCP discovery cache weight cap in bytes with LRU eviction (must be positive); weight is catalog bytes plus fixed per-entry/per-tool structural overhead and entries larger than the cap are not cached |
| `MA_MCP_LIST_CACHE_MAX_ENTRIES` | no | `256` | Global MCP discovery cache entry cap with LRU eviction (must be positive) |
| `MA_MCP_LOAD_MODE` | no | `auto` | Default MCP exposure mode: `auto`, `essential`, or `discoverable` |
| `MA_MCP_MAX_EAGER_TOOLS` | no | `24` | Auto-group eager MCP tool-count threshold (`1-1024`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_MAX_EAGER_CATALOG_BYTES` | no | `32768` | Auto-group eager MCP catalog-byte threshold (`1-16777216`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_MCP_SERVER_POLICIES_JSON` | no | `{}` | JSON object of per-server MCP overrides keyed by canonical server URL; accepted keys are `load_mode`, `max_tools`, `max_catalog_bytes`, and `list_cache_ttl_secs` (`0` disables caching for that server); unknown keys, invalid modes/values, non-HTTP(S) URLs, and duplicate canonical keys are rejected |
| `MA_WEB_ALLOWED_HOSTS` | no | empty | Optional comma-separated allowlist of `web_fetch`/`web_search` target hostnames permitted to resolve to non-global addresses in the `production` deployment profile |
| `MA_WEB_TIMEOUT_SECONDS` | no | `30` | Per-operation timeout in seconds for `web_fetch` and `web_search` (`1-300`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_WEB_FETCH_MAX_BYTES` | no | `1048576` | Maximum response bytes read for one `web_fetch` request; larger bodies are truncated and flagged (`1-16777216`, workspace-overridable through `/v1/runtide/runtime-settings`) |
| `MA_WEB_FETCH_MAX_REDIRECTS` | no | `3` | Maximum redirects followed by one `web_fetch` request (0-10, workspace-overridable through `/v1/runtide/runtime-settings`); each hop is revalidated |
| `MA_WEB_SEARCH_ENDPOINT` | no | — | Tavily-compatible JSON endpoint for `web_search`; unset fails closed with `unavailable`; production requires https and rejects embedded credentials/query/fragment |
| `MA_WEB_SEARCH_API_KEY` | no | — | Optional bearer key for the search endpoint (secret; never logged or emitted in events) |
| `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` | no | `8` | Maximum unsettled active child delegations per multiagent session (`1-25`, ADR 0045) |
| `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` | no | `64` | Maximum total child threads created over a multiagent session's lifetime (`1-1000`, archived/terminated children still count, ADR 0045) |
| `MA_WORKER_LAUNCH_ENABLED` / `MA_WORKER_LAUNCH_DEFAULT_PROFILE` | no | `false` / `default` | Enable the Environment worker auto-launch extension write routes and internal `/internal/launcher/**` API, and use the default launcher profile for `PUT` requests omitting `profile`; the read route, launcher authentication, and `capabilities.worker_launch` remain available while disabled |
| `MA_WORKER_LAUNCH_CREDENTIAL_FILE` / `MA_WORKER_LAUNCH_CREDENTIAL` | no | — / — | Accepted launcher credentials: preferred regular, non-symlink file with mode `0600` or stricter containing one plaintext `ma_lau_...` or `sha256:<64 hex>` value per line (blank lines skipped, malformed/duplicate lines and permissive modes fail startup), or a development-only single inline credential rejected in production; startup keeps only SHA-256 digests plus stable labels (`default`, `credential-2`, ...), and at least one source is required when `MA_WORKER_LAUNCH_ENABLED=true` |
| `MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` / `MA_WORKER_LAUNCH_GLOBAL_CAP` / `MA_WORKER_LAUNCH_QUEUE_CAP` | no | `8` / `32` / `128` | Default per-Workspace active auto-launched worker cap (zero allowed; overridden by `workspace_limits.max_active_workers`), deployment-wide active cap enforced at claim time, and global `requested` backlog bound |
| `MA_WORKER_LAUNCH_FAILURE_THRESHOLD` / `MA_WORKER_LAUNCH_BACKOFF_INITIAL_MS` / `MA_WORKER_LAUNCH_BACKOFF_MAX_MS` | no | `5` / `1000` / `600000` | Server-owned crash-loop failure threshold (`>=1`), initial retry delay, and delay ceiling (`>= initial`) |
| `MA_WORKER_LAUNCH_LEASE_SECONDS` / `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` | no | `60` / `30` | Claim lease TTL (clamped `15..=900`) and online presence staleness bound; startup/config load rejects `LEASE_SECONDS < 2 * PRESENCE_TIMEOUT_SECONDS` naming both variables |
| `MA_WORKER_LAUNCH_SWEEP_SECONDS` / `MA_WORKER_LAUNCH_SWEEP_BATCH` / `MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` / `MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS` | no | `15` / `200` / `20` / `30` | Presence sweep cadence/batch bounds (parsed; the background sweep loop is not wired in this build), per-Workspace churn-lane limit across Environment create/delete and desired-state/retry writes (independent of `requests_per_minute`), and terminal launch/revoked launch-credential retention window in days |
| `MA_WORKER_ENVIRONMENT_KEY` | worker CLI | — | Environment service key for `ma-worker` when `--environment-key-file` is not used |
| `MA_WORKER_ID` | no | random per process | Stable worker identity (unique among concurrently live workers; `--worker-id` takes precedence). A stable identity reused after restart lets startup reconciliation remove that worker's stale session containers; empty/omitted is unique live but cannot reconcile a crashed prior process |
| `MA_WORKER_CONCURRENCY` | no | `1` | Concurrent sandbox execution units per `ma-worker` process (global FIFO execution permit pool); one process hosts a shared attachment manager, one poll/claim loop, and the process `worker_id` |
| `MA_WORKER_MAX_ATTACHMENTS` | no | `max(8, MA_WORKER_CONCURRENCY)`, clamped to a finite provider cap | Maximum live session attachments per `ma-worker` process, including attachments waiting for admission or a permit and poll capacity reservations; parked attachments hold no execution permit but consume worker memory, disk, sandbox/Pod quota, SSE connections, and heartbeats. Explicit values below concurrency or above the shared `MA_SANDBOX_CONTAINER_SESSION_MAX_CONTAINERS` provider cap fail startup; an unset default above the provider cap is clamped with a warning (startup fails if the clamp would fall below concurrency) |
| `MA_WORKER_STREAM_CONNECT_TIMEOUT_SECONDS` | no | `15` | Worker session event stream connect handshake timeout in seconds (must be positive) |
| `MA_WORKER_STREAM_IDLE_TIMEOUT_SECONDS` | no | `60` | Worker session event stream idle read timeout between frames in seconds (must be positive) |
| `MA_WORKER_PROBE_ADDR` | no | empty (disabled) | Worker HTTP probe/metrics listener address (`/healthz`, `/readyz`, `/metrics`); the listener has no bearer token, so bind it only to loopback or a network where ingress to that port is restricted (Helm admits scrapers via `networkPolicy.worker.probeIngressFrom`) |
| `MA_LAUNCHER_CONFIG_FILE` / `MA_LAUNCHER_API_URL` / `MA_LAUNCHER_ID` / `MA_LAUNCHER_CREDENTIAL_FILE` / `MA_LAUNCHER_WORKER_BINARY` / `MA_LAUNCHER_WORK_ROOT` | launcher | `runtide-launcher.toml` (when present) / — / hostname / — / `/usr/local/bin/ma-worker` / `/var/lib/runtide/launcher` | `ma-worker-launcher` configuration for the TOML file (also `--config <path>`), server base URL (https unless loopback), claim lease owner label, plaintext `ma_lau_...` credential file (regular non-symlink, mode `0600` or stricter, exactly one line), `local-process` worker executable, and per-launch work-root directory. Precedence is `--config`, then environment, then file, then defaults. |
| `MA_LAUNCHER_RECONCILE_SECONDS` / `MA_LAUNCHER_CLAIM_BATCH` / `MA_LAUNCHER_MAX_CONCURRENT` / `MA_LAUNCHER_ONLINE_TIMEOUT_SECONDS` / `MA_LAUNCHER_REAPER_BATCH` / `MA_LAUNCHER_SHUTDOWN_GRACE_SECONDS` / `MA_LAUNCHER_DEFAULT_PROFILE` / `MA_LAUNCHER_PROBE_ADDR` | launcher | `5` / `4` / `8` / `120` / `32` / `30` / `default` / empty (disabled) | Reconcile period, claims per iteration (`1..=8`), local concurrent-launch cap, presence wait, reaper bound, shutdown release window, informational default profile (must exist in the configured `[[profiles]]`; the server's `MA_WORKER_LAUNCH_DEFAULT_PROFILE` must also exist there), and optional `/healthz`/`/metrics` probe listener (an explicit empty value disables a file-configured `probe_addr`). Launcher profiles themselves are TOML `[[profiles]]` tables only; no `MA_LAUNCHER_*` override adds or edits a profile. |

`ma-server config check` reports the launcher credential file path (or unset), the redacted inline
credential source, and the accepted launcher credential count; `ma-server doctor` augments the
`worker_launch` check with accepted credential count, current launch counts by state, and stuck
`requested`/`cleanup_required` counts when the database and schema checks pass, without printing
credential material. Both stuck windows use the configured lease TTL (`MA_WORKER_LAUNCH_LEASE_SECONDS`).
Workspaces at cap is not reported in this build because the launcher lane cannot read
`workspace_limits`; that statistic is deferred to sweep/ops wiring.

Production code reads `std::env::var` only in typed configuration modules — `ma-server::config`
(including `MA_CONFIG_FILE` and the config-file log format lookup), `ma-worker::config`
(`MA_DEPLOYMENT_PROFILE`, `MA_SANDBOX_PROVIDER`, and stream timeout settings), and
`ma-worker-launcher::config` (its single `env_lookup` boundary for `MA_LAUNCHER_*`) — plus the
`ma-worker` CLI boundary for `MA_WORKER_ENVIRONMENT_KEY`; database tests read
their required test variables with a file-level clippy allow. `scripts/check-env-example.sh`
(run in CI) verifies that `MA_*`, `ANTHROPIC_*`, `ENV_` constants, and direct `std::env::var`
variable names are documented in `.env.example`.

Session control-plane surfaces (sessions, append-only events, SSE streams, threads, resources), the
self-hosted environment work queue (claims, leases, stop lifecycle, poll-only base64url
`sessions_token` secret with internal `claim_generation` hint, env keys, admin credential and
read-only work-queue routes,
CLI wrappers), the Environment worker auto-launch storage, extension API, internal launcher API,
and `ma-worker-launcher` reconciler binary
(`/v1/runtide/environments/{id}/worker-*`, desired state, launch projection, admission caps,
churn lane, `max_active_workers`, and `capabilities.worker_launch`; `/internal/launcher/**`
claims/reports/credentials/snapshot, file-backed launcher credential digests, launcher-lane RLS,
server metrics, and audit), the native
server-side harness (`harness_runs`/`harness_model_attempts`/`harness_tool_calls` projections,
fenced commits, provider adapter over `opencode-ai`, scheduler, SSE preview frames, and
server-side `web_fetch`/`web_search` execution per ADR 0044, and `multiagent_20261001` subagent
threads/orchestration per ADR 0045 and ADR 0072), the
reference worker (`ma-worker`: official protocol client, resumable event streaming, bounded
stop-time result flush and reclaimed-claim replay suppression (ADR 0055), hydration,
local/container/Kubernetes sandbox tools including persistent per-claim bash/`restart` (ADR 0050),
heartbeat/stop/cleanup), and MCP/resource mounting
(Streamable HTTP execution with vault credentials, worker GitHub clone/checkout through the
session-token credential extension, and memory write-back with CAS preconditions) are implemented.
Their execution contract is defined in [ADR 0001](adr/0001-official-worker-compatibility.md),
[`docs/design/ma-harness.md`](design/ma-harness.md),
[`docs/design/ma-worker.md`](design/ma-worker.md),
[`docs/design/environment-worker-launch.md`](design/environment-worker-launch.md), and
[ADR 0013](adr/0013-mcp-and-resource-mounting.md).
