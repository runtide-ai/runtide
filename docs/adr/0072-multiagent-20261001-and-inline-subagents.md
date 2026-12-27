# ADR 0072: `multiagent_20261001` configuration, inline subagents, and orchestration tools

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0004](0004-events-and-state.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0044](0044-server-side-web-tools.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [ADR 0068](0068-upstream-drift-fail-closed-wire-additions.md), [`docs/design/multiagent-20261001.md`](../design/multiagent-20261001.md), [`docs/compatibility.md`](../compatibility.md), [`docs/design/ma-harness.md`](../design/ma-harness.md)
- **Amends**: [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md) (replaces the `coordinator` wire configuration, `delegate_to_agent` tool surface, and `/agent/multiagent/agents` snapshot shape while retaining ADR 0045's per-thread durable `harness_runs`, event projection, fencing, and Environment Work execution model), [ADR 0068](0068-upstream-drift-fail-closed-wire-additions.md) (implements the `multiagent_20261001` configuration and inline subagent slice previously listed under Non-goals while keeping `workflows` and `advisor` fail-closed; tightens clause 4 so `web_search` path suffixes fail closed with `400` until path-prefix enforcement is implemented instead of being accepted and stripped to host-only matching)

## Context

[ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md) implemented the pinned
`coordinator` multiagent topology (`{"type":"coordinator","agents":[...]}`) with a single
one-shot `delegate_to_agent` tool. Upstream Claude Managed Agents—documented in the official
Managed Agents guides ([Multiagent Orchestration](https://platform.claude.com/docs/en/managed-agents/multiagent-orchestration),
[Session Threads](https://platform.claude.com/docs/en/managed-agents/session-threads),
[Workflow Runs](https://platform.claude.com/docs/en/managed-agents/workflow-runs), and the
[Beta API Reference](https://platform.claude.com/docs/en/api/beta)) and typed in
`anthropic-sdk-python` (`BetaManagedAgentsMultiagent20261001`, `BetaManagedAgentsInlineAgent`)—has
since moved to the versioned `multiagent_20261001` configuration block:

- Three independent sub-blocks under `multiagent_20261001`: `subagents` (default `enabled`),
  `workflows` (default `enabled`), and `advisor` (default `disabled`), each using explicit
  `{"type": "enabled" | "disabled"}` state objects.
- `subagents` supports both `predefined_agents` (0–20 saved agent references or `self`, default
  `[]`) and `inline_agents` (default `enabled`; ad-hoc child threads defined at runtime that
  inherit the primary agent's model, system prompt, tools, MCP servers, skills, and execution
  identity without being saved as Agent resources). When `inline_agents` is `disabled`,
  `predefined_agents` must contain at least 1 entry.
- `POST /v1/agents/{id}` merges updates to an existing `multiagent_20261001` object layer by layer
  (omitted keys preserve stored values; explicit `null` resets a member to its upstream default;
  arrays replace wholesale; type switches replace the containing member or block).
- `SessionThread` and `session.thread_created` include `workflow_run_id`, and `SessionThread.agent`
  becomes a union that includes `inline` thread agents alongside saved `agent` snapshots.
- Coordinator orchestration moves from an ad-hoc single delegation tool to `list_agents` and
  `send_to_agent` (plus inline agent spawning when `inline_agents` is enabled), and child web tools
  layer domain allow/block lists with the primary agent.

Dynamic workflows (`workflow_run.*` events, workflow program execution, server-archived run
threads, and open-run idle aggregation) and advisor consultations (model pairing tables,
redaction policies, and per-advisor-model list-cost billing) are separate subsystems that are not
enabled in this slice. Accepting those configurations without executing them would silently violate
the contract.

During active development (repository Rule 16), Runtide replaces obsolete internal implementations
directly rather than maintaining dual `coordinator` / `multiagent_20261001` runtime paths, shims,
or aliases.

## Decision

### 1. Single wire configuration: `multiagent_20261001` only

- Agent create (`POST /v1/agents`) and update (`POST /v1/agents/{id}`) accept only
  `multiagent.type = "multiagent_20261001"` (or `null` / omitted).
- Legacy `multiagent.type = "coordinator"` is rejected with `400 invalid_request_error` directing
  callers to `multiagent_20261001`. No dual-read runtime compatibility layer or automatic adapter is
  kept.
- Pre-existing database rows containing `coordinator` in `agent_versions.config` or
  `sessions.agent_snapshot` are not rewritten in place:
  - Read endpoints (`GET /v1/agents`, `GET /v1/agents/{id}`, `GET /v1/agents/{id}/versions`)
    continue to return the immutable stored version JSON as recorded.
  - Updating such an agent with a valid `multiagent_20261001` object or `multiagent: null`
    replaces the `multiagent` block in the new immutable version; any update that omits
    `multiagent` on a historical legacy `coordinator` agent fails closed with `400
    invalid_request_error` during `validate_agent_snapshot`.
  - Session creation (`POST /v1/sessions`) rejects legacy `coordinator` agent versions with
    `400 invalid_request_error`.
  - Harness execution admission validates `session.agent_snapshot.multiagent` for **every** claimed
    run (both primary and child threads) and terminates fail-closed on any legacy `coordinator` or
    malformed `multiagent` snapshot; no run may silently fall back to single-thread execution on
    parse failure.

### 2. Fail-closed boundaries for deferred sub-capabilities

- **`workflows` (strict fail-closed)**: Because the upstream default for `workflows` is `enabled`
  and dynamic workflows are not implemented in this slice, any request that leaves `workflows`
  effectively enabled fails with `400 invalid_request_error`:
  - On create, or on update when switching from `null` / a different `multiagent.type`: `workflows`
    must be explicitly `{"type": "disabled"}`; omitting it, passing `null`, or passing
    `{"type": "enabled", ...}` returns `400`.
  - On update of an existing `multiagent_20261001`: omitting `workflows` preserves the stored
    `{"type": "disabled"}`; passing `null` (which resets to upstream default `enabled`) or
    `{"type": "enabled", ...}` returns `400`.
- **`advisor` (fail-closed)**: Upstream default is `disabled`. Omitting `advisor`, passing `null`,
  or passing `{"type": "disabled"}` normalizes to `{"type": "disabled"}`. Passing
  `{"type": "enabled", ...}` returns `400 invalid_request_error`.
- All `{"type": "disabled"}` objects reject unknown extra keys (`additionalProperties: false`).

### 3. `subagents` defaults, merge rules, and invariants

- On create (or full block replacement):
  - `subagents` omitted or `null` defaults to
    `{"type": "enabled", "inline_agents": {"type": "enabled"}, "predefined_agents": []}`.
  - Inside `subagents: {"type": "enabled", ...}`, `inline_agents` omitted or `null` defaults to
    `{"type": "enabled"}` and `predefined_agents` omitted or `null` defaults to `[]`.
- On update of an existing `multiagent_20261001`:
  - Omitting `multiagent` preserves the previous resolved `multiagent` verbatim (including frozen
    `self` version pins).
  - `multiagent: null` clears `multiagent` to `null` (accepted at both `ma-api` and `ma-store`).
  - Inside a `multiagent_20261001` patch: omitted `subagents` preserves the stored `subagents`;
    `subagents: null` resets to the default enabled `subagents` object; switching `subagents.type`
    between `disabled` and `enabled` replaces the `subagents` object; when both stored and patched
    `subagents` are `enabled`, `inline_agents` is preserved when omitted and reset to `enabled`
    when `null`, while `predefined_agents` is preserved when omitted, reset to `[]` when `null`,
    and replaced wholesale when an array is provided.
- **Post-merge invariants**:
  - When `subagents.type == "enabled"` and `subagents.inline_agents.type == "disabled"`,
    `subagents.predefined_agents` must contain 1–20 entries; an empty list returns `400`.
  - Every `predefined_agents` entry is an agent id string, `{"type":"agent","id":...,"version"?:...}`,
    or `{"type":"self"}`; at most one `self`; distinct agent ids after resolution; referenced
    agents exist in the workspace, are not archived, and have `multiagent == null` (depth limit 1).
- **Resolved shapes**:
  - Agent responses (`agent_versions.config.multiagent`) always materialize the full
    `multiagent_20261001` shape with resolved `{type:"agent", id, version}` references in
    `subagents.predefined_agents`.
  - Session snapshots (`sessions.agent_snapshot.multiagent`) materialize the same shape with
    `subagents.predefined_agents` expanded to full `SessionThreadAgent` definitions (each with
    `multiagent` omitted).
  - When `subagents.type == "disabled"` (and `workflows`/`advisor` are `disabled`), the agent is
    valid to store and render, exposes no orchestration tools at runtime, and runs as a
    single-thread session. Harness drivers declaring `subagents: false` still reject any non-null
    `multiagent` snapshot fail-closed at session execution admission.

### 4. Shared domain model in `ma-domain`

- `ma-domain::multiagent` is the single source of truth for `multiagent_20261001` create default
  expansion, update merge, post-merge invariant validation, resolved agent/session snapshot codecs,
  and `ThreadAgent` (`agent` | `inline`) representation.
- `ma-api` remains a leaf crate (no workspace crate dependencies) and owns HTTP-boundary JSON
  shape/syntax validation (`validate_multiagent_create`, `validate_multiagent_update`) plus
  reserved tool name collision checks; cross-crate parity tests in `ma-harness` (which depends on
  both `ma-api` and `ma-domain`) lock shared constants and validation outcomes against drift.
  `ma-store`, `ma-harness`, `ma-server`, and `ma-worker` consume `ma-domain::multiagent` directly.

### 5. Model-facing orchestration tools and child thread semantics

- Replace `delegate_to_agent` with three server-internal orchestration tools reserved on all
  agents (custom tools, configured MCP toolset configs, and discovered MCP tools—both raw name and
  flattened `{server}_{tool}`—cannot collide with them):
  - **`list_agents`**: Exposed on primary threads when `subagents.type == "enabled"`. Synchronous
    server-local tool (no parent parking) returning bounded JSON with `inline_agents_enabled`,
    resolved `predefined_agents`, and up to 100 non-archived child threads (`threads`,
    `total_threads`, `threads_truncated`, total response capped at 64 KiB).
  - **`send_to_agent`**: Exposed on primary threads when `subagents.type == "enabled"`. Accepts
    `message` plus exactly one target:
    - `agent_id` (spawn a new child thread from `subagents.predefined_agents`), or
    - `session_thread_id` (resume an existing non-archived, `idle`, non-`requires_action` child
      thread in the same session for a follow-up turn; threads ended in `idle(end_turn)`,
      `idle(refusal)`, or `idle(retries_exhausted)` may be resumed, while `terminated` threads—
      including `budget_reached` terminations—cannot be resumed).
  - **`spawn_inline_agent`**: Exposed on primary threads only when `subagents.type == "enabled"`
    and `subagents.inline_agents.type == "enabled"`. Accepts `name`, optional `description`,
    optional `system`, and `message`, spawning a new child thread with `agent.type = "inline"` that
    inherits the primary thread's current `model`, `system` (overridden when `system` is provided
    and non-null), `tools`, `mcp_servers`, `skills`, and `execution_identity` (stripping `id`,
    `version`, and `multiagent`). `name` is trimmed (`1..=256` chars), rejects
    `"anthropic.advisor"` case-insensitively after trimming, and stores the trimmed value.
- Both `send_to_agent` and `spawn_inline_agent` reuse ADR 0045's durable per-thread
  `harness_runs`, `waiting_thread` parking, partial unique index
  `harness_tool_calls_waiting_child_unique`, and atomic parent wake semantics.
- Successful `send_to_agent` and `spawn_inline_agent` `agent.tool_result` payloads return bounded
  JSON (`<= 64 KiB` serialized UTF-8 bytes) containing `session_thread_id`, `agent_name`, and
  `result` so the coordinator can follow up on any spawned thread without a mandatory extra lookup.
- Follow-up settlement reads child `agent.thread_message_sent` strictly after the dispatching
  `agent.tool_use` event sequence (`seq > call_seq`) so a resumed turn never settles from an
  earlier turn's output.
- Quota enforcement: spawning a new child thread (predefined or inline) counts against both
  `multiagent_max_concurrent_threads` and `multiagent_max_threads_per_session`; resuming an
  existing child thread counts only against `multiagent_max_concurrent_threads`.
- Child threads (predefined and inline) cannot delegate (depth limit 1) and enforce layered
  host-level `web_fetch` / `web_search` domain policies against the primary agent snapshot (every
  layer must allow the target host, including redirect hops: allowlists narrow across subdomains,
  blocklists union). To prevent silent policy widening, `web_search` `allowed_domains` /
  `blocked_domains` entries containing path suffixes are rejected fail-closed with `400
  invalid_request_error` (amending ADR 0068 clause 4) until path-prefix enforcement is
  implemented; any pre-existing stored snapshot carrying a path-suffix entry fails closed at
  runtime (allowlist entries with paths never match; blocklist entries with paths block the full
  host).
- `GET /v1/runtide/sessions/{id}/effective-tools` reports active orchestration tools with
  `"kind": "builtin"`, matching prior `delegate_to_agent` classification.

### 6. Schema, event projection, and worker hydration

- Migration `0067_multiagent_20261001.sql` adds `workflow_run_id text null` to `session_threads`.
  No new tables or `agent_kind` columns are added; `session_threads.agent_snapshot` continues to
  store both `{"type": "agent", ...}` and `{"type": "inline", ...}` payloads.
- `SessionThread` responses and `session.thread_created` events include `"workflow_run_id": null`.
- `ma-worker` skill hydration collects custom skills from `/agent/skills` and
  `/agent/multiagent/subagents/predefined_agents[*]/skills` via `ma-domain::multiagent`, removing
  the legacy `/agent/multiagent/agents` path. Inline agents inherit primary skills and require no
  extra worker protocol changes.

## Non-goals

- Dynamic workflows (`workflows: {type: "enabled"}`, `workflow_run.*` events, workflow run
  threads, open-run idle aggregation).
- Advisor consultations (`advisor: {type: "enabled", model}`, pairing validation, redacted advice
  delivery, advisor-model billing).
- Backward compatibility or runtime adapters for legacy `multiagent.type = "coordinator"` or
  `delegate_to_agent`.
- Path-prefix enforcement in `web_search` domain filters (entries with path suffixes fail closed
  with `400` until path-prefix runtime enforcement is implemented in a dedicated change).
- Updating `spec/anthropic/openapi.json` (tracked separately with upstream pin refreshes).

## Acceptance criteria

- `POST /v1/agents` and `POST /v1/agents/{id}` validate, default, merge, resolve, and render
  `multiagent_20261001` according to Sections 1–3, accepting `multiagent: null` to clear on update
  and rejecting `coordinator`, `workflows: enabled` / omitted / `null` (where defaulted to
  enabled), and `advisor: enabled` with `400`.
- `native@1` sessions execute `list_agents`, `send_to_agent` (predefined spawn and child follow-up
  resume), and `spawn_inline_agent` end-to-end with crash recovery, quota enforcement, workspace
  isolation, layered host-level web domain filtering, and worker skill hydration.
- Harness execution admission validates `session.agent_snapshot.multiagent` for both primary and
  child runs; legacy/malformed sessions with existing queued child runs fail closed on recovery.
- `SessionThread` and `session.thread_created` include `workflow_run_id: null`, and inline child
  threads render `agent.type = "inline"` without `id`/`version`/`multiagent`.
- Legacy `coordinator` stored versions/sessions remain readable on `GET /v1/agents*` and fail
  closed on session creation/execution; all references to `delegate_to_agent` and legacy
  `/agent/multiagent/agents` (including `compat/worker/` and `effective-tools`) are updated.
- Upon acceptance, `Amended by: [ADR 0072](0072-multiagent-20261001-and-inline-subagents.md)` is
  added to ADR 0045 and ADR 0068, owning docs (`docs/compatibility.md`, `docs/architecture.md`,
  `docs/admin-api.md`, `docs/testing.md`, `docs/roadmap.md`, `docs/design/ma-harness.md`,
  `docs/design/ma-worker.md`) are updated in the same commit, and `make check` + `make coverage`
  pass without growing any grandfathered file in `scripts/complexity-baseline.json`.

## Consequences

- **Easier**: Aligns Runtide's multiagent configuration and thread model with current Anthropic
  Managed Agents SDKs; centralizes multiagent parsing in `ma-domain`; prepares clean extension
  points (`workflow_run_id`, `ThreadAgent`, `advisor` sub-block) for future advisor and dynamic
  workflow ADRs without refactoring existing crates.
- **Harder**: Breaking change for existing callers still sending `multiagent.type = "coordinator"`
  or asserting `delegate_to_agent` tool names; clients must send `workflows: {"type": "disabled"}`
  explicitly on create until dynamic workflows land.
- **Required updates**: Detailed implementation layout, canonical wire JSON fixtures, transaction
  recipes, cleanup list, and test matrix live in
  [`docs/design/multiagent-20261001.md`](../design/multiagent-20261001.md).

## Rejected alternatives

1. **Keep JSON-only ad-hoc parsing across crates**: Updating raw `serde_json::Value` keys
   separately in `ma-api`, `ma-store`, `ma-harness`, `ma-server`, and `ma-worker` would duplicate
   3-level merge and validation logic across five crates and risk drift.
2. **Add separate `agent_kind` column and dispatch-round table**: Unnecessary storage and RLS
   overhead. `session_threads.agent_snapshot` already carries a discriminated `type` field,
   `harness_tool_calls_waiting_child_unique` already prevents concurrent active dispatches to the
   same child thread, and `session_events.seq` cleanly scopes follow-up settlement per turn.
3. **Default omitted `workflows` to `disabled` on create**: Convenient for callers omitting
   `workflows`, but silently diverges from the upstream default (`enabled`). Strict fail-closed
   avoids silently running a different topology than requested.
4. **Retain a runtime compatibility shim for `coordinator`**: Violates repository Rule 16 and
   forces dual code paths across validation, resolution, tool catalogs, and worker hydration.
5. **Expand web domain filtering to URL path-prefix semantics**: `WebDomainFilter` and
   `fetch`/`search` currently enforce host-only matching (`allows_host`). Rewriting URL path
   semantics is unrelated to `multiagent_20261001` layering and can be addressed separately if
   needed.
