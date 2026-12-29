# Harness architecture

Reference detail for the server-side harness, drivers, orchestration, and tool execution. See [`architecture.md`](../architecture.md) for the component overview.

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
`user.interrupt` before an iteration starts supersedes it without emitting spans (a primary
`user.interrupt`, a non-feedback `user.message`, or a newer `user.define_outcome` converges
non-terminal aggregate rows to terminal `interrupted` as described below), while server-written
feedback messages with the exact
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
acknowledgment turn). A superseded or interrupted outcome emits no end span, but a non-feedback
`user.message` or a new `user.define_outcome` converges every older non-terminal aggregate row to
terminal `interrupted` (explanation `outcome evaluation superseded by newer user input`,
`completed_at` at the superseding event) while keeping a newly defined outcome row open, and a
primary `user.interrupt` converges every non-terminal row to terminal `interrupted` (explanation
`outcome evaluation interrupted by user`, `completed_at` at the interrupt event), so the aggregate
never stays stuck `evaluating` and `has_open_outcome` no longer treats it as active.

The judge calls the primary thread's agent snapshot model through the existing provider resolver
(inheriting its `model.effort` / `model.speed` options) with a claims-are-not-proof/untrusted-tool-data system prompt, strict `{"result": "satisfied" |
"needs_revision", "explanation": "..."}` validation, a fixed 4 attempts (initial attempt plus up
to 3 retries, independent of `harness_max_model_attempts`), and the effective
`harness_model_timeout_seconds` per attempt with merged usage; timeout, interrupt polling, and
lease renewal guard both provider stream establishment and stream collection.
Evidence comes from primary-visible canonical events (including cross-posted child tool/thread
clues and client-executed `user.tool_result`/`user.custom_tool_result` results), redacted
(secret/token/password/authorization/authentication/credential/cookie/api-key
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

The summarizer transcript strips prior thinking blocks, middle-truncates each tool result and
tool-call input to 2 KiB, and escapes boundary tags so conversation text cannot close prompt
sections.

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
snapshots effective values; unknown keys, null entries, and out-of-range stored values are ignored
with a warning on read paths so GET, PATCH, and harness steps continue, and PATCH rewrites the row
from the valid overrides plus the request body. Before each harness model step the server snapshots
the effective `ThinkingContentPolicy` for that step's previews and canonical commit. Official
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
`FOR UPDATE` on the primary agent during updates). Legacy `coordinator` rows are removed at
`0.3.0`: migration `0080_legacy_coordinator_cleanup.sql` rewrites stored coordinator
configurations and session snapshots to `multiagent_20261001` with `subagents`, `workflows`, and
`advisor` disabled (ADR 0074), and no coordinator decode branch remains — a stored configuration
still carrying the legacy shape fails closed at session creation, harness admission, and any
update that omits `multiagent`. Session creation expands `subagents.predefined_agents` into full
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

