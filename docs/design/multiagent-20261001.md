# Design: `multiagent_20261001` configuration, inline subagents, and orchestration tools

- **Status**: Accepted design; implementation detail for
  [ADR 0072](../adr/0072-multiagent-20261001-and-inline-subagents.md). This document is the single
  source of truth for crate boundaries, domain types, canonical wire JSON fixtures, merge rules,
  DDL, transaction recipes, orchestration tool schemas, event/response projections, host-level web
  domain layering, worker hydration, legacy removal, and the test matrix. ADR 0072 owns the
  architectural decisions, invariants, non-goals, and acceptance criteria.
- **Scope**: `multiagent_20261001` (`subagents` with `predefined_agents` and `inline_agents`),
  strict fail-closed gates for `workflows` and `advisor`, removal of legacy `coordinator` and
  `delegate_to_agent`, `list_agents` / `send_to_agent` (spawn + resume) / `spawn_inline_agent`
  orchestration tools, `session_threads.workflow_run_id`, `ThreadAgent` union (`agent` | `inline`),
  layered host-level child web domain filtering, and worker skill hydration.
- **Out of scope**: Dynamic workflows execution (`workflows: enabled`, `workflow_run.*`), advisor
  consultations (`advisor: enabled`), URL path-prefix web domain matching, `memory_toolset_20261030`,
  monetary budgets, MCP elicitation, and `spec/anthropic/openapi.json` refresh.
- **Related**: [ADR 0045](../adr/0045-multiagent-coordinator-and-subagent-threads.md),
  [ADR 0068](../adr/0068-upstream-drift-fail-closed-wire-additions.md),
  [ADR 0072](../adr/0072-multiagent-20261001-and-inline-subagents.md),
  [`docs/design/ma-harness.md`](ma-harness.md),
  [`docs/design/ma-worker.md`](ma-worker.md),
  [`docs/compatibility.md`](../compatibility.md).

---

## 1. Crate architecture and dependency boundaries

Per `scripts/check-dependency-hygiene.py`, `ma-api` and `ma-domain` are leaf crates with no
workspace dependencies. All other crates consume `ma-domain` directly:

```text
ma-api (leaf)        ── HTTP-boundary syntax validation (create vs update) + reserved tool names
ma-domain (leaf)     ── Canonical multiagent_20261001 domain model, merge engine, codecs, ThreadAgent
   ├── ma-store      ── DB locking, roster resolution, session snapshot, Spawn/Resume commit
   ├── ma-harness    ── ToolCatalog (list_agents, send_to_agent, spawn_inline_agent), admission,
   │                    step_commit ToolFamily, driver capability filtering, thread events,
   │                    cross-crate ma-api/ma-domain parity tests
   ├── ma-worker     ── Skill hydration from SessionMultiagent predefined_agents
   └── ma-server     ── HTTP rendering (workflow_run_id), effective-tools, primary+child admission,
                        list_agents/send_to_agent/spawn_inline_agent runtime,
                        layered host WebDomainFilter, round-scoped open-call recovery
```

### Module layout and file-size discipline

To respect the 500-line production file ratchet (`scripts/check-complexity-ratchet.py`) and
`clippy::too_many_lines` (<= 150) / `clippy::cognitive_complexity` (<= 25):

| Area / Crate | Planned files | Responsibility |
| --- | --- | --- |
| `migrations/` (repo root) | `migrations/0067_multiagent_20261001.sql` | Add `session_threads.workflow_run_id text` |
| `ma-domain` | `src/multiagent/mod.rs`, `src/multiagent/parse.rs`, `src/multiagent/merge.rs`, `src/multiagent/snapshot.rs` | Pure types, wire parsing, create defaults, update merge, resolved agent & session snapshot codecs, `ThreadAgent` / `InlineAgentSnapshot` builder, reserved names |
| `ma-api` | `src/resources/multiagent.rs`, `src/resources/agent_tools.rs`, `src/resources/agents.rs` | `validate_multiagent_create`, `validate_multiagent_update`, `RESERVED_ORCHESTRATION_TOOL_NAMES` |
| `ma-store` | `src/agents/roster.rs`, `src/agents/mod.rs`, `src/agents/harness.rs`, `src/sessions/mod.rs`, `src/sessions/snapshot.rs`, `src/sessions/threads.rs`, `src/harness/multiagent.rs`, `src/harness/multiagent_queries.rs` | Sorted agent locking & resolution, update merge transaction, session snapshot expansion, `SessionThreadRow.workflow_run_id`, `ChildThreadDispatch` (`Spawn` \| `Resume`), round-scoped settlement query |
| `ma-harness` | `src/policy/multiagent.rs`, `src/policy/collisions.rs`, `src/policy.rs`, `src/driver/multiagent.rs`, `src/driver/mod.rs`, `src/step_commit.rs`, `src/context.rs`, `src/events/threads.rs` | Tool definitions (`list_agents`, `send_to_agent`, `spawn_inline_agent`), config + discovered MCP collision checks, snapshot admission, `ToolFamily` classification, `thread_created` with `workflow_run_id: null` |
| `ma-server` | `src/render.rs`, `src/handlers/session_effective_tools.rs`, `src/harness/process.rs`, `src/harness/model/tool_calls.rs`, `src/harness/model/tool_calls/orchestration.rs` (new), `src/harness/subagent.rs`, `src/harness/subagent/dispatch.rs` (new), `src/harness/recovery/open_calls.rs`, `src/harness/web_runtime.rs`, `src/harness/web.rs` | `SessionThread.workflow_run_id` rendering, session+child admission, synchronous `list_agents`, `send_to_agent` / `spawn_inline_agent` planning, round-scoped settlement, layered host `WebDomainFilter` |
| `ma-worker` | `src/worker/skills.rs` | Collect custom skills via `ma_domain::multiagent::SessionMultiagent` |

---

## 2. Domain model, canonical wire fixtures, and merge specification

### 2.1 Reserved identifiers and constants

```rust
pub const MULTIAGENT_TYPE_20261001: &str = "multiagent_20261001";
pub const MAX_PREDEFINED_AGENTS: usize = 20;
pub const MAX_AGENT_ID_CHARS: usize = 255;
pub const MAX_INLINE_NAME_CHARS: usize = 256;
pub const MAX_INLINE_DESCRIPTION_CHARS: usize = 2048;
pub const MAX_INLINE_SYSTEM_CHARS: usize = 100_000;

pub const LIST_AGENTS_TOOL: &str = "list_agents";
pub const SEND_TO_AGENT_TOOL: &str = "send_to_agent";
pub const SPAWN_INLINE_AGENT_TOOL: &str = "spawn_inline_agent";
pub const RESERVED_ORCHESTRATION_TOOL_NAMES: [&str; 3] = [
    LIST_AGENTS_TOOL,
    SEND_TO_AGENT_TOOL,
    SPAWN_INLINE_AGENT_TOOL,
];

/// Reserved for future advisor threads; rejected case-insensitively after trim.
pub const RESERVED_ADVISOR_NAME: &str = "anthropic.advisor";
```

### 2.2 Core domain types (`ma-domain::multiagent`)

```rust
/// Wire state object that currently accepts only `{"type": "disabled"}` with
/// no extra keys (`additionalProperties: false`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DisabledOnly;

impl DisabledOnly {
    /// Serializes to `{"type": "disabled"}`.
    #[must_use]
    pub fn to_json(self) -> Value {
        json!({ "type": "disabled" })
    }
}

/// Wire codec helper for `inline_agents`:
/// - `true`  <-> `{"type": "enabled"}`  (no extra keys)
/// - `false` <-> `{"type": "disabled"}` (no extra keys)
pub fn inline_agents_to_json(enabled: bool) -> Value {
    json!({ "type": if enabled { "enabled" } else { "disabled" } })
}

/// Unresolved roster reference accepted in create/update requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PredefinedAgentInput {
    Agent { id: String, version: Option<i32> },
    SelfRef,
}

/// Version-pinned roster reference persisted in `agent_versions.config.multiagent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAgentRef {
    pub id: String,
    pub version: i32,
}

/// Unresolved create/merged state before DB resolution of `predefined_agents`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubagentsSpec {
    Disabled,
    Enabled {
        inline_agents: bool,
        predefined_agents: Vec<PredefinedAgentInput>,
    },
}

/// Persisted `agent_versions.config.multiagent` representation (always normalized).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedAgentMultiagent {
    pub subagents: ResolvedSubagents,
    pub workflows: DisabledOnly,
    pub advisor: DisabledOnly,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedSubagents {
    Disabled,
    Enabled {
        inline_agents: bool,
        predefined_agents: Vec<ResolvedAgentRef>,
    },
}

/// Session-materialized `sessions.agent_snapshot.multiagent` representation.
#[derive(Debug, Clone)]
pub struct SessionMultiagent {
    pub subagents: SessionSubagents,
    pub workflows: DisabledOnly,
    pub advisor: DisabledOnly,
}

#[derive(Debug, Clone)]
pub enum SessionSubagents {
    Disabled,
    Enabled {
        inline_agents: bool,
        predefined_agents: Vec<SessionRosterMember>,
    },
}

#[derive(Debug, Clone)]
pub struct SessionRosterMember {
    pub id: String,
    pub version: i32,
    pub name: String,
    pub description: Option<String>,
    /// Full `SessionThreadAgent` JSON (`type: "agent"`, without `multiagent`).
    pub snapshot: Value,
}

/// Discriminated union stored in `session_threads.agent_snapshot`.
#[derive(Debug, Clone)]
pub enum ThreadAgent {
    Saved {
        id: String,
        version: i32,
        name: String,
        snapshot: Value,
    },
    Inline {
        name: String,
        snapshot: Value,
    },
}
```

### 2.3 Canonical wire JSON fixtures

These fixtures define the exact serialized wire contract and serve directly as contract test
vectors.

#### Fixture A: Agent response `multiagent` (`agent_versions.config.multiagent`)

Enabled `subagents`:
```json
{
  "type": "multiagent_20261001",
  "subagents": {
    "type": "enabled",
    "inline_agents": { "type": "enabled" },
    "predefined_agents": [
      { "type": "agent", "id": "agent_01sub", "version": 2 }
    ]
  },
  "workflows": { "type": "disabled" },
  "advisor": { "type": "disabled" }
}
```

Disabled `subagents`:
```json
{
  "type": "multiagent_20261001",
  "subagents": { "type": "disabled" },
  "workflows": { "type": "disabled" },
  "advisor": { "type": "disabled" }
}
```

#### Fixture B: Session response `session.agent.multiagent` (`sessions.agent_snapshot.multiagent`)

```json
{
  "type": "multiagent_20261001",
  "subagents": {
    "type": "enabled",
    "inline_agents": { "type": "enabled" },
    "predefined_agents": [
      {
        "type": "agent",
        "id": "agent_01sub",
        "version": 2,
        "name": "Researcher",
        "description": "Searches docs and summarizes findings",
        "model": { "id": "claude-sonnet-4-6" },
        "system": "You are a concise researcher.",
        "tools": [{ "type": "agent_toolset_20260401" }],
        "mcp_servers": [],
        "skills": [],
        "execution_identity": { "type": "service_account" }
      }
    ]
  },
  "workflows": { "type": "disabled" },
  "advisor": { "type": "disabled" }
}
```

Every `predefined_agents` entry in a session snapshot carries `type: "agent"`, `id`, `version`,
`name`, `description`, `model`, `system`, `tools`, `mcp_servers`, `skills`, and
`execution_identity`, and omits `multiagent`.

#### Fixture C: `SessionThread` (`agent` saved vs `inline`) and `session.thread_created`

Saved/predefined child `SessionThread`:
```json
{
  "type": "session_thread",
  "id": "thr_01predef",
  "session_id": "ses_01abc",
  "status": "idle",
  "agent": {
    "type": "agent",
    "id": "agent_01sub",
    "version": 2,
    "name": "Researcher",
    "description": "Searches docs and summarizes findings",
    "model": { "id": "claude-sonnet-4-6" },
    "system": "You are a concise researcher.",
    "tools": [{ "type": "agent_toolset_20260401" }],
    "mcp_servers": [],
    "skills": [],
    "execution_identity": { "type": "service_account" }
  },
  "parent_thread_id": "thr_01primary",
  "workflow_run_id": null,
  "created_at": "2026-12-27T09:00:00Z",
  "updated_at": "2026-12-27T09:00:05Z",
  "archived_at": null,
  "usage": { "input_tokens": 120, "output_tokens": 45, "cache_read_input_tokens": 0 },
  "stats": { "duration_seconds": 5.0, "startup_seconds": 0.0, "active_seconds": 4.8 }
}
```

Inline child `SessionThread` (`id`, `version`, and `multiagent` omitted from `agent`):
```json
{
  "type": "session_thread",
  "id": "thr_01inline",
  "session_id": "ses_01abc",
  "status": "idle",
  "agent": {
    "type": "inline",
    "name": "Code Reviewer",
    "description": "Reviews diff hunks for concurrency issues",
    "model": { "id": "claude-sonnet-4-6" },
    "system": "Focus on lock ordering and lease fencing.",
    "tools": [{ "type": "agent_toolset_20260401" }],
    "mcp_servers": [],
    "skills": [],
    "execution_identity": { "type": "service_account" }
  },
  "parent_thread_id": "thr_01primary",
  "workflow_run_id": null,
  "created_at": "2026-12-27T09:01:00Z",
  "updated_at": "2026-12-27T09:01:04Z",
  "archived_at": null,
  "usage": { "input_tokens": 90, "output_tokens": 30, "cache_read_input_tokens": 0 },
  "stats": { "duration_seconds": 4.0, "startup_seconds": 0.0, "active_seconds": 3.9 }
}
```

`session.thread_created` event:
```json
{
  "type": "session.thread_created",
  "id": "sevt_01xyz",
  "processed_at": "2026-12-27T09:01:00Z",
  "session_thread_id": "thr_01inline",
  "agent_name": "Code Reviewer",
  "workflow_run_id": null
}
```

### 2.4 Create vs Update validation boundary (`ma-api` vs `ma-domain`) and merge table

#### Strict layer ownership (preventing validation drift)

Because `ma-api` and `ma-domain` are both leaf crates, their responsibilities are strictly
partitioned and locked together by a cross-crate parity test suite in `ma-harness`:

| Responsibility | `ma-api` (HTTP boundary) | `ma-domain` + `ma-store` (Domain & transaction) |
| --- | --- | --- |
| `multiagent` omitted (`None`) | `Ok(())` on create and update | Create stores `null`; update preserves stored `multiagent` verbatim |
| `multiagent: null` (`Some(Value::Null)` or `Present { present: true, value: None }`) | `Ok(())` on create and update (`validate_multiagent_create(Some(&Value::Null)) -> Ok(())`; `validate_multiagent_update(Some(&Value::Null)) -> Ok(())`) | Create stores `null`; update clears stored `multiagent` to `null` |
| Object shape, unknown keys, `type == "multiagent_20261001"`, rejecting `coordinator`, `workflows: enabled`, `workflows: null`, `advisor: enabled`, `predefined_agents` entry shapes/limits/dup-id syntax | Enforced early at HTTP boundary (fast 400 before DB tx) | Re-enforced authoritatively via `parse_create` / `parse_update_patch` (defense in depth for direct store callers) |
| Create defaults (`subagents`, `inline_agents`, `predefined_agents`, `advisor`), rejecting omitted `workflows` on create, and create-time `inline_agents=disabled => !predefined_agents.is_empty()` | Create-only check in `validate_multiagent_create` | Authoritative materialization in `ma_domain::multiagent::apply_create` |
| Update recursive merge against stored `multiagent`, rejecting omitted `workflows` when stored was `null`/legacy `coordinator`, and post-merge `inline_agents=disabled => !predefined_agents.is_empty()` | Deferred to store (`validate_multiagent_update` accepts omitted `workflows` and omitted `predefined_agents`) | Authoritatively enforced in `ma_domain::multiagent::apply_update` inside the `FOR UPDATE` transaction |
| Shared constants (`RESERVED_ORCHESTRATION_TOOL_NAMES`, `MAX_PREDEFINED_AGENTS`, `MAX_AGENT_ID_CHARS`) | Defined in `ma-api::resources` | Defined in `ma-domain::multiagent`; locked equal by `ma-harness` unit test |

Note on `UpdateAgentRequest`: `pub multiagent: Present<Value>` deserializes:
- omitted field -> `Present { present: false, value: None }` -> `AgentUpdate.multiagent = None` (preserve),
- `"multiagent": null` -> `Present { present: true, value: None }` -> `AgentUpdate.multiagent = Some(None)` (clear),
- `"multiagent": {...}` -> `Present { present: true, value: Some(obj) }` -> `AgentUpdate.multiagent = Some(Some(obj))` (merge/replace).
In `UpdateAgentRequest::validate()`, calling `validate_multiagent_update(self.multiagent.value.as_ref())`
returns `Ok(())` for both `None` (omitted or `null`) and `Some(&Value::Null)` (if invoked directly).

#### Create (or full replacement when stored `multiagent` is `null` or legacy `coordinator`)

| Field | Omitted | `null` | `{"type":"disabled"}` | `{"type":"enabled", ...}` | Other |
| --- | --- | --- | --- | --- | --- |
| `type` | 400 | 400 | — | — | `"coordinator"` -> 400 (`multiagent.type "coordinator" is not supported; use "multiagent_20261001"`); other -> 400 |
| `workflows` | **400** (upstream default is `enabled`; workflows disabled) | **400** (resets to `enabled`) | `DisabledOnly` (rejects extra keys) | **400** (`multiagent.workflows is not supported yet; set workflows.type to "disabled"`) | 400 |
| `advisor` | `DisabledOnly` | `DisabledOnly` | `DisabledOnly` (rejects extra keys) | **400** (`multiagent.advisor is not supported yet; set advisor.type to "disabled"`) | 400 |
| `subagents` | `Enabled { inline: true, predefined: [] }` | `Enabled { inline: true, predefined: [] }` | `Disabled` (rejects extra keys) | Parse `inline_agents` (default `true`) and `predefined_agents` (default `[]`) | 400 |

#### Update when stored `multiagent` is already `multiagent_20261001`

Every JSON patch field uses `PatchField<T> { Omitted, Null, Value(T) }`:

| Request `multiagent` | Result |
| --- | --- |
| Outer `multiagent` omitted | Preserve stored resolved `multiagent` verbatim (including frozen `self` version pin) |
| Outer `multiagent: null` | Set `multiagent` to `null` |
| `workflows` omitted | Preserve stored `DisabledOnly` |
| `workflows: null` | **400** (explicit `null` resets to upstream default `enabled`, which is unsupported) |
| `workflows: {"type":"disabled"}` | `DisabledOnly` (rejects extra keys) |
| `workflows: {"type":"enabled",...}` | **400** |
| `advisor` omitted / `null` / `{"type":"disabled"}` | `DisabledOnly` (rejects extra keys on object) |
| `advisor: {"type":"enabled",...}` | **400** |
| `subagents` omitted | Preserve stored `subagents` verbatim (no re-resolution required) |
| `subagents: null` | Reset to `Enabled { inline: true, predefined: [] }` |
| `subagents: {"type":"disabled"}` | Replace with `Disabled` (rejects extra keys) |
| `subagents: {"type":"enabled", ...}` when stored was `Disabled` | Replace with new `Enabled` (omitted/`null` subkeys take defaults: `inline=true`, `predefined=[]`) |
| `subagents: {"type":"enabled", ...}` when stored was `Enabled` | Recursive merge: `inline_agents` omitted -> keep stored, `null` -> `true`, object -> new bool; `predefined_agents` omitted -> keep stored resolved refs, `null` -> `[]`, array -> replace & re-resolve |

#### Post-merge invariants (enforced on both create and update)

1. If `subagents` is `Enabled { inline_agents: false, predefined_agents }`, then
   `predefined_agents.len()` must be in `1..=20`, otherwise `400`:
   `"multiagent.subagents.predefined_agents must contain 1-20 entries when inline_agents is disabled"`.
2. If `subagents` is `Enabled { inline_agents: true, predefined_agents }`, then
   `predefined_agents.len()` must be in `0..=20`.
3. Within `predefined_agents`, at most one `{"type":"self"}` entry is allowed, and all agent ids
   (after resolving strings and `self`) must be distinct.
4. `predefined_agents` entries accept:
   - non-empty string (`1..=255` chars),
   - `{"type":"agent","id":<1..=255>,"version"?:<1..=i32::MAX>}` (`version: null` treated as omitted),
   - `{"type":"self"}` (no extra keys).

#### Legacy `coordinator` rows (removed at `0.3.0`)

Migration `0080_legacy_coordinator_cleanup.sql` rewrites stored `multiagent.type = "coordinator"`
rows in `agent_versions.config` and `sessions.agent_snapshot` to `multiagent_20261001` with
`subagents`, `workflows`, and `advisor` disabled (ADR 0074), so no coordinator row reaches a read
path after the upgrade. The prior read-only behavior below is recorded as history:

- `GET /v1/agents`, `GET /v1/agents/{id}`, and `GET /v1/agents/{id}/versions` remain pure reads of
  immutable stored `agent_versions.config` and return historical legacy `coordinator` JSON as-is
  (never 400 on GET).
- `POST /v1/agents/{id}` with a `multiagent_20261001` object or `multiagent: null` replaces the
  block cleanly in the new immutable version. Any update to a historical legacy `coordinator` agent
  (even changing only `name` or other non-`multiagent` fields) must supply a valid
  `multiagent_20261001` object or `multiagent: null` in the same request; omitting `multiagent`
  preserves the legacy object and fails closed with `400 invalid_request_error` in
  `validate_agent_snapshot`.
- `POST /v1/sessions` and harness execution admission fail closed on any legacy `coordinator` row.

- `GET /v1/agents`, `GET /v1/agents/{id}`, and `GET /v1/agents/{id}/versions` remain pure reads of
  immutable stored `agent_versions.config` and return historical legacy `coordinator` JSON as-is
  (never 400 on GET).
- `POST /v1/agents/{id}` with a `multiagent_20261001` object or `multiagent: null` replaces the
  block cleanly in the new immutable version. Any update to a historical legacy `coordinator` agent
  (even changing only `name` or other non-`multiagent` fields) must supply a valid
  `multiagent_20261001` object or `multiagent: null` in the same request; omitting `multiagent`
  preserves the legacy object and fails closed with `400 invalid_request_error` in
  `validate_agent_snapshot`.
- `POST /v1/sessions` and harness execution admission fail closed on any legacy `coordinator` row.

---

## 3. Database schema, resolution, snapshots, and worker hydration

### 3.1 Migration `migrations/0067_multiagent_20261001.sql`

```sql
-- SPDX-License-Identifier: Apache-2.0

-- Add workflow_run_id to session_threads for multiagent_20261001 wire parity
-- and forward readiness for dynamic workflows (ADR 0072).

ALTER TABLE session_threads
    ADD COLUMN workflow_run_id text;
```

Why this is the only DDL change needed:
- `session_threads.agent_snapshot` is already `jsonb` and stores both `{"type":"agent",...}` and
  `{"type":"inline",...}` without schema changes.
- `session_threads.spawn_tool_use_id` remains the initial spawn `agent.tool_use` event id
  (nullable for primary, unique per session when non-null); follow-up resumes do not overwrite it.
- `harness_tool_calls` already has `child_thread_id text` and the partial unique index
  `harness_tool_calls_waiting_child_unique (workspace_id, session_id, child_thread_id) WHERE child_thread_id IS NOT NULL AND state = 'waiting_thread'`,
  enforcing at most one active waiting delegation per child thread across both spawns and resumes.
- `harness_runs` already has `harness_runs_active_unique (workspace_id, session_id, thread_id) WHERE state NOT IN ('completed', 'cancelled', 'failed')`,
  allowing a fresh `harness_runs` row whenever a previously completed/idle child thread is resumed.
- Update `THREAD_COLUMNS` and `SessionThreadRow` in `crates/ma-store/src/sessions/mod.rs` to select
  and carry `pub workflow_run_id: Option<String>`.

### 3.2 Agent create/update resolution transaction (`ma-store::agents`)

Lock ordering preserves ADR 0045's deadlock-free protocol:

1. **Create (`create_agent_with_harness_check`)**:
   - Parse `config.multiagent` via `ma_domain::multiagent::apply_create`.
   - Extract referenced `predefined_agents` ids (excluding `self`), deduplicate and sort
     lexicographically.
   - Lock each referenced agent row in `agents` with `FOR KEY SHARE` in sorted order.
   - Resolve every entry (`SelfRef -> (new_agent_id, 1)`; `Agent { id, version }` -> verify exists
     in workspace, `archived_at IS NULL`, fetch `agent_versions.config`, verify
     `config.multiagent IS NULL`, verify distinct resolved ids).
   - Write canonical `ResolvedAgentMultiagent::to_json()` into `agent_versions.config.multiagent`.

2. **Update (`update_agent_with_harness_check`)**:
   - If `update.multiagent` is `Some(Some(patch_json))`:
     - Parse patch via `ma_domain::multiagent::parse_update_patch`.
     - Extract any referenced agent ids mentioned in the patch's `predefined_agents` (when an
       array is supplied).
     - Lock `{coordinator_id} ∪ referenced_ids` in sorted order: `FOR UPDATE` on `coordinator_id`,
       `FOR KEY SHARE` on all other ids.
     - Load current `latest_version` config and apply `ma_domain::multiagent::apply_update`:
       - If stored `multiagent` is `null` or legacy `coordinator`, `apply_update` treats the patch
         as a fresh create (so omitted `workflows` fails closed with 400).
       - If `subagents.predefined_agents` is preserved from stored `multiagent_20261001`, keep the
         stored `Vec<ResolvedAgentRef>` verbatim without re-resolving (frozen `self`).
       - If a new `predefined_agents` array is supplied, resolve every entry with
         `SelfRef -> (id, new_version)`.
     - Persist canonical `ResolvedAgentMultiagent::to_json()`.
   - If `update.multiagent` is `Some(None)`: store `Value::Null`.
   - If `update.multiagent` is `None`: keep previous `config.multiagent` verbatim.

### 3.3 Session creation snapshot resolution (`ma-store::sessions::snapshot`)

In `resolve_session_agent`:
1. Load base agent snapshot and apply `agent_with_overrides`; reject reserved orchestration tool
   names (`list_agents`, `send_to_agent`, `spawn_inline_agent`).
2. If `base.snapshot.multiagent` is `null`/absent, return immediately.
3. Parse `base.snapshot.multiagent` via `ResolvedAgentMultiagent::from_json`:
   - Any legacy `coordinator` snapshot or malformed/unresolved entry fails closed with
     `StoreError::Invalid("multiagent configuration must be resolved multiagent_20261001; create a new agent version")`.
4. If `subagents` is `Disabled`:
   - Preserve canonical `{"type":"multiagent_20261001","subagents":{"type":"disabled"},"workflows":{"type":"disabled"},"advisor":{"type":"disabled"}}`.
   - No roster members need locking or expansion.
5. If `subagents` is `Enabled { inline_agents, predefined_agents }`:
   - Lock all non-self `predefined_agents` ids in sorted order with `FOR KEY SHARE`.
   - For each `(member_id, member_version)`:
     - If `member_id == base.id` (`self`): clone `base.snapshot` (with overrides applied) and strip
       `multiagent`.
     - Else: verify member exists, `archived_at IS NULL`, pinned version exists, pinned version has
       `multiagent == null`, `(harness_id, harness_version)` matches coordinator, and member has no
       reserved orchestration tool name collisions; build full `SessionThreadAgent` snapshot
       without `multiagent`.
   - Run `reject_conflicting_roster_skills(&base.snapshot, &definitions)`.
   - Write `SessionMultiagent::to_json()` into `base.snapshot["multiagent"]` (Fixture B).

### 3.4 Worker skill hydration (`ma-worker/src/worker/skills.rs`)

Replace the legacy `/agent/multiagent/agents` pointer lookup with `ma_domain::multiagent`:

```rust
if let Some(multiagent) = session.pointer("/agent/multiagent").filter(|v| !v.is_null()) {
    let parsed = ma_domain::multiagent::SessionMultiagent::from_json(multiagent)
        .map_err(|err| WorkerError::InvalidResponse(err.to_string()))?;
    for member in parsed.predefined_agents() {
        if let Some(skills) = member.snapshot.get("skills").and_then(Value::as_array) {
            sources.push(skills.as_slice());
        }
    }
}
```

- Fails closed if a worker receives a malformed or legacy `coordinator` session payload.
- Inline agents inherit primary `/agent/skills`, which is already collected first.
- Conflicting versions for the same custom `skill_id` across primary and predefined agents continue
  to fail closed.

---

## 4. Admission, orchestration tools, inline agents, and Spawn/Resume state machine

### 4.1 Fail-closed admission: Agent config vs Session snapshot vs Child thread

`HarnessCapabilities` is invoked on three distinct JSON shapes across the codebase:

| Validation entrypoint | Callers | Expected `multiagent` shape | Behavior on legacy `coordinator` / malformed |
| --- | --- | --- | --- |
| `validate_agent_snapshot(config)` | Agent create (`handlers/agents.rs:45`), Agent update, Admin harness binding (`handlers/harnesses.rs:154`) | `null` / absent, OR valid `ResolvedAgentMultiagent` (`subagents.predefined_agents` holds `{type:"agent", id, version}` refs) | **Fail closed** (`Err(...)` -> `400`). Does **not** require `self.subagents == true` (per ADR 0036/0045, agents can store `multiagent` metadata independently of execution). |
| `validate_session_execution(snapshot)` | Session creation, and **every** claimed harness run in `resolve_admitted_driver` (`process.rs`) | `null` / absent, OR valid `SessionMultiagent` (`subagents.predefined_agents` holds full `SessionThreadAgent` objects) | **Fail closed** (`Err(...)`). Requires `self.subagents == true` whenever `multiagent` is non-null; rejects unresolved `ResolvedAgentMultiagent` refs, legacy `coordinator`, and malformed objects. |
| `validate_child_thread_snapshot(snapshot)` | `resolve_admitted_driver` when `ctx.is_child == true` | `multiagent` key must be omitted (depth limit 1; even explicit `null` is rejected, matching Fixtures B & C), AND `ThreadAgent::from_snapshot` must succeed (`type: "agent"` or `"inline"` with canonical fields) | **Fail closed** (`Err(...)`). |

Implementation structure in `crates/ma-harness/src/driver/mod.rs`:
- Extract private helper `validate_common_snapshot_capabilities(&self, snapshot)` that checks
  `server_loop`, `ToolCatalog::validate_snapshot_tools(snapshot)`, `worker_tool_dispatch`,
  `custom_tools`, `tool_confirmation`, and `mcp_tools`.
- `validate_agent_snapshot` calls `validate_common_snapshot_capabilities(config)` and validates
  `ResolvedAgentMultiagent::from_json` when `config.multiagent` is non-null.
- `validate_session_execution` calls `validate_common_snapshot_capabilities(snapshot)` and, when
  `snapshot.multiagent` is non-null, requires `self.subagents == true`, validates
  `SessionMultiagent::from_json`, and validates each predefined member snapshot via
  `validate_common_snapshot_capabilities(&member.snapshot)`.
- `validate_child_thread_snapshot` calls `validate_common_snapshot_capabilities(snapshot)` and
  validates `ThreadAgent::from_snapshot` (which rejects any `multiagent` key including `null` and
  verifies all canonical Fixture B/C fields).
- **`ToolCatalog::from_snapshot(snapshot)`** stays infallible and parses **only**
  `SessionMultiagent` (session snapshot shape) when deciding whether to register orchestration
  tools (`list_agents`, `send_to_agent`, optional `spawn_inline_agent`). When passed an agent
  config (`ResolvedAgentMultiagent`), a child thread snapshot, or a legacy/malformed `multiagent`
  value, it registers no orchestration tools; fail-closed rejection is enforced by the three
  explicit admission methods above.

To close the child-thread fail-open gap in `crates/ma-runtime/src/harness/process.rs`:

1. **`resolve_admitted_driver` validates `session.agent_snapshot` unconditionally**:
   - Always call `driver.descriptor().capabilities.validate_session_execution(&ctx.session.agent_snapshot)`
     for **both** primary and child runs. Because `session.agent_snapshot` holds the session-level
     `multiagent` configuration, a legacy `coordinator` or corrupted `multiagent` snapshot on an
     existing session is rejected even when recovering a queued child run.
   - When `ctx.is_child` is `true`, **additionally** call
     `driver.descriptor().capabilities.validate_child_thread_snapshot(&ctx.thread.agent_snapshot)`.
2. **`ThreadContext` never silently downgrades malformed `multiagent` to `false`**:
   - Parse `session.agent_snapshot.get("multiagent")` with
     `SessionMultiagent::from_optional_json(...) -> Result<Option<SessionMultiagent>, MultiagentError>`.
   - Store `multiagent_state: Result<Option<SessionMultiagent>, String>` (or validate before
     entering model execution).
   - `ctx.is_multiagent` is derived from:
     - `Ok(Some(m)) => m.subagents_enabled()`,
     - `Ok(None) => false`,
     - `Err(_) => true` (any non-null legacy `coordinator` or corrupted `multiagent` session must
       emit thread-scoped `session.thread_status_*` events rather than single-agent
       `session.status_*` events when admission fails closed; execution never reaches tool or model
       steps).
   - **Exact admission failure transitions (`terminate_harness_error` -> `build_terminal_failure_commit`)**:
     - On a **primary** run (`ctx.is_child == false`): emits `session.error` +
       `session.thread_status_terminated`, marks the run `failed`, terminates the session
       (`status = "terminated"`), and cancels all active children (`CancelChildrenMode::AllActive`).
     - On a **child** run (`ctx.is_child == true`): emits `session.error` +
       `session.thread_status_idle(retries_exhausted)` (safe only because `is_multiagent == true`,
       so no top-level `session.status_idle` is emitted from a child), marks the child run
       `failed`, and wakes the parent run, which immediately fails the same
       `validate_session_execution(&ctx.session.agent_snapshot)` admission gate and terminates the
       session.
3. **Tool catalog, collector split, and collision gating (`ma-harness` + `ma-server`)**:
   - `ToolCatalog::from_snapshot(snapshot)`:
     - When `snapshot` carries a valid `SessionMultiagent` with `subagents: Enabled { inline_agents, .. }`:
       - Register `list_agents` and `send_to_agent` (`PermissionPolicy::AlwaysAllow`).
       - Register `spawn_inline_agent` (`PermissionPolicy::AlwaysAllow`) iff `inline_agents == true`.
     - When `subagents` is `Disabled` or `snapshot` has no `multiagent` (including all child
       threads): expose none of the three tools.
   - `ToolCatalog::validate_snapshot_tools` (config-time) AND `ToolCatalog::register_mcp_tools`
     (discovered MCP tools at runtime) both reject any custom tool, MCP toolset config, or
     discovered MCP tool whose raw name or flattened `{server}_{tool}` name matches
     `is_orchestration_tool_name` (`list_agents`, `send_to_agent`, `spawn_inline_agent`).
   - `ToolCatalog::has_builtin_tools`, `HarnessCapabilities::authoritative_tool_catalog`
     (`filter_tool_catalog`), and `step_commit::classify_tool_family` (`ToolFamily::Delegation`)
     all use `is_orchestration_tool_name`.
   - **Collector / execution split (`crates/ma-runtime/src/harness/model/tool_calls.rs` + `model.rs`)**:
     - `step_commit::classify_tool_family` mapping all three tools to `ToolFamily::Delegation`
       (`"subagent"`) determines only the persisted `harness_tool_calls.family` label and canonical
       `agent.tool_use` / `agent.tool_result` event wrapper (including in `ma-harness::local_runner`);
       it does **not** determine whether a call parks in `waiting_thread`.
     - Inside `ToolCallCollector::collect_call`, intercept `is_orchestration_tool_name(&tool_call.name)`
       with an explicit branch by tool name:
       - `LIST_AGENTS_TOOL` (`"list_agents"`): when allowed, push into a dedicated
         `state.allow_list_agents: Vec<PendingListAgentsCall>` (never into
         `state.allow_delegations`).
       - `SEND_TO_AGENT_TOOL` / `SPAWN_INLINE_AGENT_TOOL`: when allowed, push into
         `state.allow_delegations: Vec<PendingDelegationCall>` (carrying `tool_call.name`).
     - Inside `HarnessRuntime::commit_output` (`model.rs`), run
       `self.execute_list_agents_calls(lease, ctx, &mut evs, &mut state, &ts).await?` **before**
       `plan_delegation_calls`. `execute_list_agents_calls` queries non-archived child threads only
       when `!state.allow_list_agents.is_empty()`, validates `input == {}`, appends `agent.tool_use`
       + `agent.tool_result`, and records a `completed` `harness_tool_calls` row (`family = "subagent"`,
       `state = "completed"`, `child_thread_id = None`). It never inserts `waiting_thread`, never
       spawns a child run, and never parks the parent thread.
     - `plan_delegation_calls` consumes only `state.allow_delegations` (`send_to_agent` and
       `spawn_inline_agent`).
   - `GET /v1/runtide/sessions/{id}/effective-tools` (`handlers/session_effective_tools.rs`)
     continues to derive `ToolCatalog::from_snapshot(&session.agent_snapshot)` and reports active
     orchestration tools with `"kind": "builtin"`.

### 4.2 Orchestration tool schemas and bounds

1. **`list_agents`** (synchronous server-local tool):
   - Input schema: `{"type": "object", "properties": {}, "additionalProperties": false}`.
   - Executed synchronously inside the model step before parking (same pattern as
     `search_mcp_tools`: emits `agent.tool_use(evaluated_permission: "allow")` +
     `agent.tool_result(is_error: false)` and writes a `completed` `harness_tool_calls` row with
     `family = "subagent"`). Does **not** park the parent thread.
   - Output bounds:
     - `predefined_agents` (at most 20 entries; each `description` truncated to 512 UTF-8 bytes if
       longer).
     - `threads`: at most **100** non-archived child threads
       (`parent_thread_id IS NOT NULL AND archived_at IS NULL`, ordered by `spawn_seq ASC`), paired
       with `"total_threads": <u64>` and `"threads_truncated": <bool>`.
     - Final serialized JSON output is capped at `MAX_DELEGATION_TEXT_BYTES` (64 KiB); if still
       larger, drop trailing `threads` entries and set `"threads_truncated": true` so the payload
       remains valid JSON.
   - Output shape:
     ```json
     {
       "inline_agents_enabled": true,
       "predefined_agents": [
         { "id": "agent_01sub", "name": "Researcher", "description": "..." }
       ],
       "threads": [
         {
           "session_thread_id": "thr_01predef",
           "agent_type": "agent",
           "agent_id": "agent_01sub",
           "agent_name": "Researcher",
           "status": "idle"
         },
         {
           "session_thread_id": "thr_01inline",
           "agent_type": "inline",
           "agent_id": null,
           "agent_name": "Code Reviewer",
           "status": "idle"
         }
       ],
       "total_threads": 2,
       "threads_truncated": false
     }
     ```

2. **`send_to_agent`** (async child-thread dispatch; spawns predefined or resumes existing child):
   - Input schema:
     ```json
     {
       "type": "object",
       "properties": {
         "agent_id": {
           "type": "string",
           "description": "ID of a predefined agent to spawn in a new child thread."
         },
         "session_thread_id": {
           "type": "string",
           "description": "ID of an existing idle, non-archived child thread to send a follow-up message to."
         },
         "message": {
           "type": "string",
           "description": "Task instructions or follow-up message for the subagent."
         }
       },
       "required": ["message"],
       "additionalProperties": false
     }
     ```
   - Validation rules (returned as `agent.tool_result(is_error: true)` without failing the turn):
     - Must specify **exactly one** of non-empty `agent_id` or non-empty `session_thread_id`.
     - `message` must be a string (truncated to `MAX_DELEGATION_TEXT_BYTES` = 64 KiB).
     - `agent_id` target: must match a member in `subagents.predefined_agents`.
     - `session_thread_id` target: must reference a child thread of this session
       (`parent_thread_id IS NOT NULL`), `archived_at IS NULL`, `status == "idle"`,
       `stop_reason.type != "requires_action"`, no active `harness_runs`, and not already targeted
       by another `send_to_agent` call in the same model step.
       - **Resume eligibility clarification**: a child thread that ended in `idle(end_turn)`,
         `idle(refusal)`, or `idle(retries_exhausted)` is idle and resumable if the coordinator
         explicitly chooses to follow up/retry; a child thread stopped by `budget_reached`,
         interrupt-termination, or archive is `terminated` or archived and is **never** resumable.

3. **`spawn_inline_agent`** (async child-thread dispatch; exposed only when `inline_agents: enabled`):
   - Input schema:
     ```json
     {
       "type": "object",
       "properties": {
         "name": {
           "type": "string",
           "description": "Display name for this inline subagent (1-256 characters)."
         },
         "description": {
           "anyOf": [{ "type": "string" }, { "type": "null" }],
           "description": "Optional short description of this inline subagent's role."
         },
         "system": {
           "anyOf": [{ "type": "string" }, { "type": "null" }],
           "description": "Optional system prompt overriding the primary agent's system prompt."
         },
         "message": {
           "type": "string",
           "description": "Task instructions to send to the inline subagent."
         }
       },
       "required": ["name", "message"],
       "additionalProperties": false
     }
     ```
   - Validation rules (returned as `agent.tool_result(is_error: true)`):
     - Let `trimmed_name = name.trim()`. Require `1..=256` chars and
       `!trimmed_name.eq_ignore_ascii_case(RESERVED_ADVISOR_NAME)`. Persist `trimmed_name` as both
       `agent_snapshot.name` and `session.thread_created.agent_name`.
     - `description` (if present and non-null) `<= 2048` chars; stored as `Value::Null` when
       omitted or `null`.
     - `system` (if present and non-null) `<= 100_000` chars; when omitted or `null`, inherits the
       primary thread's current `agent_snapshot.system`.
     - `message` must be a string (truncated to 64 KiB).
   - **Inline `agent_snapshot` builder** (`ma_domain::multiagent::build_inline_agent_snapshot`):
     Produces Fixture C's `agent.type == "inline"` object, inheriting `model`, `system` (unless
     overridden), `tools`, `mcp_servers`, `skills`, and `execution_identity` from the primary
     thread's current `agent_snapshot`, and omitting `id`, `version`, and `multiagent`.

### 4.3 Unified `ChildThreadDispatch` commit recipe (`ma-store::harness::multiagent`)

Replace `Vec<ChildThreadSpawn>` on `HarnessCommit` with `Vec<ChildThreadDispatch>`:

```rust
pub enum ChildThreadDispatch {
    Spawn {
        child_thread_id: String,
        spawn_tool_use_id: String,
        agent_snapshot: Value,
        input_event_id: String,
    },
    Resume {
        child_thread_id: String,
        dispatch_tool_use_id: String,
        input_event_id: String,
    },
}
```

#### Events emitted on dispatch

- **`Spawn`** (predefined or inline):
  1. `session.thread_created` on primary (`session_thread_id`, `agent_name`, `workflow_run_id: null`).
  2. `agent.thread_message_sent` on primary (`to_session_thread_id`, `to_agent_name: Some(agent_name)`, `content`).
  3. `agent.thread_message_received` on child (`from_session_thread_id: primary_id`, `from_agent_name: None`, `content`).
  4. `session.thread_status_running` on child (`session_thread_id`, `agent_name`).
- **`Resume`** (follow-up to existing idle child thread):
  1. `agent.thread_message_sent` on primary (`to_session_thread_id`, `to_agent_name: Some(agent_name)`, `content`).
  2. `agent.thread_message_received` on child (`from_session_thread_id: primary_id`, `from_agent_name: None`, `content`).
  3. `session.thread_status_running` on child (`session_thread_id`, `agent_name`).

#### Transaction steps inside `commit_harness` (holding the session/run fence)

1. Verify `caller_thread == primary_thread`.
2. Enforce quotas atomically under the transaction:
   - `active_delegations` = `COUNT(*)` of `harness_tool_calls` with `family = 'subagent' AND state = 'waiting_thread'`.
   - `total_children` = `COUNT(*)` of `session_threads` with `parent_thread_id IS NOT NULL`.
   - `add_active = dispatches.len()`; `add_total = count(Spawn)`.
   - Require `active_delegations + add_active <= quota.max_concurrent_threads`.
   - Require `total_children + add_total <= quota.max_threads_per_session`.
3. For each `Spawn`:
   - Validate `ThreadAgent::from_snapshot(&agent_snapshot)` (`type` is `"agent"` or `"inline"`,
     `multiagent` key omitted—explicit `null` rejected—and canonical fields present).
   - Allocate `next_spawn_seq += 1` and `INSERT INTO session_threads (..., workflow_run_id, ...) VALUES (..., NULL, ...)`.
4. For each `Resume`:
   - Lock child row `SELECT status, stop_reason, archived_at FROM session_threads WHERE workspace_id = $1 AND session_id = $2 AND id = $3 AND parent_thread_id IS NOT NULL FOR UPDATE`.
   - Verify row exists, `archived_at IS NULL`, `status == "idle"`, and
     `stop_reason->>'type'` is neither `'requires_action'` nor `'budget_reached'`.
   - Verify no active `harness_runs` row exists for this child thread (also enforced by
     `harness_runs_active_unique`).
   - `UPDATE session_threads SET status = 'running', stop_reason = NULL, active_since = $now, updated_at = now() WHERE ...`.
5. Append events (`evs` + `dispatch_evs`) and upsert `harness_tool_calls`
   (`family = 'subagent'`, `name = 'send_to_agent' | 'spawn_inline_agent'`,
   `state = 'waiting_thread'`, `child_thread_id = Some(child_id)`).
6. Insert one runnable `harness_runs` row per dispatch (both `Spawn` and `Resume`) with
   `turn_start_seq = seq_by_id[input_event_id]`, `state = 'queued'`, `runnable = true`,
   `wake_reason = 'agent.thread_message_received'`.

### 4.4 Round-scoped settlement and `agent.tool_result` format

When the parent run wakes (`settle_open_calls` -> `load_child_delegation_states`):

1. Pass `(tool_use_id, child_thread_id)` pairs to `load_child_delegation_states`.
2. Join the dispatching `agent.tool_use` event's `seq` (`call_event.seq`) and load the child's
   result message strictly after that sequence:
   ```sql
   (SELECT e.data FROM session_events e
    WHERE e.workspace_id = t.workspace_id
      AND e.session_id = t.session_id
      AND e.thread_id = t.id
      AND e.type = 'agent.thread_message_sent'
      AND e.seq > call_event.seq
    ORDER BY e.seq DESC LIMIT 1) AS result_data
   ```
   A resumed child thread can never settle from an earlier turn's `agent.thread_message_sent`.
3. Include `agent_name` (`t.agent_snapshot->>'name'`) in `ChildDelegationState`.
4. Settlement precedence (exact order in `settle_subagent_open_call`):
   1. Missing child row -> error settlement (`is_error: true`).
   2. `archived_at.is_some() || status == "terminated"` -> error settlement (`is_error: true`; if
      `stop_reason.type == "budget_reached"`, emit the workspace token-budget message, else
      terminated message). Note that `build_budget_reached_commit` transitions child threads to
      `terminated`, so budget exhaustion is always settled here.
   3. `status == "idle"`:
      - `stop_reason.type == "requires_action"` -> remain parked (waiting for user settlement on
        child).
      - `stop_reason.type == "retries_exhausted"` -> error settlement (`is_error: true`).
      - `stop_reason.type == "budget_reached"` (defensive fallback) -> error settlement
        (`is_error: true`).
      - Otherwise (`end_turn`, `refusal`, etc.) -> success settlement (`is_error: false`) with
        deterministic JSON text strictly bounded to `<= MAX_DELEGATION_TEXT_BYTES` (64 KiB
        serialized UTF-8 bytes):
        ```json
        {
          "session_thread_id": "thr_01predef",
          "agent_name": "Researcher",
          "result": "<truncated child final text or placeholder>"
        }
        ```
        Truncate `result` on a UTF-8 char boundary (appending `DELEGATION_TRUNCATION_MARKER`) so
        that after JSON serialization (including escaping overhead and envelope fields), the total
        serialized string length is `<= 64 KiB` and always valid JSON.
   4. Still `running` / `rescheduling` without active run -> error settlement (`is_error: true`).
   5. Still active -> keep parked and ensure child run is runnable.

### 4.5 Host-level layered web domain filtering (`agent_tool_web.rs`, `web_runtime.rs`, `web.rs`)

Runtide's web domain runtime filter (`crates/ma-runtime/src/harness/web_runtime.rs`) is host-level
(`allows_host(&str)`), matching `fetch.rs:81` and `search.rs:157`. Accepting a path suffix on
`web_search` and stripping it in `normalize_domain` would silently widen an allowlist (for example
`example.com/private` becoming all of `example.com`). Therefore:

1. **API validation fail-closed (`crates/ma-api/src/resources/agent_tool_web.rs`)**: Reject path
   suffixes on **both** `web_fetch` and `web_search` (`allow_path_suffix = false`) with
   `400 invalid_request_error` (`"{path} must be a plain hostname without a path"`), amending
   ADR 0068 clause 4 until path-prefix runtime enforcement is implemented.
2. **Pre-existing stored snapshots fail closed at runtime (`web_runtime.rs`)**: Split domain
   normalization into three explicit helpers so runtime host normalization and allow/block
   extraction never interfere:
   - `normalize_host(raw: &str) -> String`: used only by `allows_host(host)` for runtime hostname
     normalization (trim, lowercase, strip trailing dot).
   - `extract_allowed_domains(value: Option<&Value>) -> Vec<String>`: preserves any entry
     containing `/` (trimmed/lowercased without stripping the path) so `host_matches_domain` never
     matches a plain hostname against it (cannot widen access to the whole host).
   - `extract_blocked_domains(value: Option<&Value>) -> Vec<String>`: for any entry containing `/`,
     extracts and normalizes the host prefix before `/` so the full host is blocked conservatively
     (never under-blocks).
3. **Layered host evaluation for child threads**: To ensure child threads can only narrow—never
   widen—the primary agent's host allow/block policy across subdomain hierarchies (for example
   parent allows `example.com` and child allows `docs.example.com`), extend `WebDomainFilter` in
   place while keeping the `allows_host(&str)` interface unchanged for `fetch.rs` and `search.rs`:

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct DomainRuleLayer {
    allowed_domains: Vec<String>,
    blocked_domains: Vec<String>,
}

/// Host-level domain allow/block filter with optional layered enforcement for
/// multiagent child threads. A host is permitted iff every layer permits it
/// (allowlists intersect across subdomains; blocklists union).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WebDomainFilter {
    /// Primary (or single-thread) allowed domains.
    pub allowed_domains: Vec<String>,
    /// Primary (or single-thread) blocked domains.
    pub blocked_domains: Vec<String>,
    /// Additional child-thread narrowing layers (empty for single-agent/primary).
    extra_layers: Vec<DomainRuleLayer>,
}

impl WebDomainFilter {
    /// Builds a layered filter from the primary snapshot and an optional child snapshot.
    #[must_use]
    pub fn from_thread_snapshots(
        primary_snapshot: &Value,
        child_snapshot: Option<&Value>,
        tool_name: &str,
    ) -> Self {
        let mut filter = Self::from_agent_snapshot(primary_snapshot, tool_name);
        if let Some(child) = child_snapshot {
            let child_filter = Self::from_agent_snapshot(child, tool_name);
            filter.extra_layers.push(DomainRuleLayer {
                allowed_domains: child_filter.allowed_domains,
                blocked_domains: child_filter.blocked_domains,
            });
        }
        filter
    }

    #[must_use]
    pub fn allows_host(&self, host: &str) -> bool {
        let normalized = normalize_domain(host);
        if normalized.is_empty() {
            return false;
        }
        if !layer_allows_host(&normalized, &self.allowed_domains, &self.blocked_domains) {
            return false;
        }
        self.extra_layers
            .iter()
            .all(|layer| layer_allows_host(&normalized, &layer.allowed_domains, &layer.blocked_domains))
    }
}
```

- `WebExecutionLimits.domain_filter` stays `WebDomainFilter`; `fetch_with_redirects` (every
  redirect hop) and `search` continue calling `allows_host(host)` with zero signature churn.
- `execute_web_call_fenced` receives `&ctx.session.agent_snapshot` and
  `ctx.is_child.then_some(&ctx.thread.agent_snapshot)` and calls
  `WebDomainFilter::from_thread_snapshots`.

---

## 5. Legacy `coordinator` removal and doc sync checklist (Rule 16)

Delete or replace every legacy `coordinator` and `delegate_to_agent` reference in the same change:

### Rust crates and compatibility harness
1. `crates/ma-api/src/resources/multiagent.rs`: replace `coordinator` validation with
   `validate_multiagent_create` and `validate_multiagent_update` for `multiagent_20261001` only.
2. `crates/ma-api/src/resources/agent_tools.rs`, `agent_tool_web.rs`, `mod.rs`: replace
   `RESERVED_DELEGATE_TOOL_NAME` with `RESERVED_ORCHESTRATION_TOOL_NAMES` (`list_agents`,
   `send_to_agent`, `spawn_inline_agent`); reject `web_search` domain path suffixes fail-closed
   with `400` (and update `crates/ma-api/src/resources/tests/web_tools.rs`).
3. `crates/ma-store/src/agents/roster.rs`, `mod.rs`, `harness.rs`: remove `coordinator` parser;
   delegate create/update merge to `ma_domain::multiagent`.
4. `crates/ma-store/src/sessions/snapshot.rs`, `update.rs`, `mod.rs`: remove
   `RESERVED_DELEGATION_TOOL` and legacy `coordinator` roster parsing; add `workflow_run_id` to
   `THREAD_COLUMNS` / `SessionThreadRow`.
5. `crates/ma-harness/src/policy/multiagent.rs`, `collisions.rs`, `policy.rs`: replace
   `DELEGATE_TO_AGENT_TOOL`, `is_delegation_tool_name`, `is_coordinator_snapshot`, and
   `delegation_tool_definition` with `is_orchestration_tool_name`, `is_multiagent_subagents_enabled`,
   and `orchestration_tool_definitions` (covering both static config and discovered MCP tools in
   `register_mcp_tools`).
6. `crates/ma-harness/src/driver/multiagent.rs`, `driver/mod.rs`: update
   `validate_resolved_multiagent_snapshot`, `validate_child_thread_snapshot`, and
   `filter_tool_catalog` (`is_orchestration_tool_name`).
7. `crates/ma-harness/src/step_commit.rs`: update `ToolFamily::Delegation` doc/classification to
   use `is_orchestration_tool_name`.
8. `crates/ma-harness/src/context.rs`: update `agent.thread_message_received` comment referencing
   `delegate_to_agent`.
9. `crates/ma-runtime/src/harness/process.rs`, `subagent.rs`, `model/tool_calls.rs`, `model.rs`,
   `recovery/open_calls.rs`, `web_runtime.rs`, `web.rs`, `render.rs`: implement session+child
   admission, `list_agents` / `send_to_agent` / `spawn_inline_agent`, round-scoped settlement,
   `workflow_run_id` rendering, and layered host `WebDomainFilter`.
10. `crates/ma-worker/src/worker/skills.rs`: remove `/agent/multiagent/agents`; parse
    `SessionMultiagent` via `ma_domain::multiagent`.
11. `compat/worker/mock_provider.py` and `compat/worker/README.md`: replace `delegate_to_agent`
    unknown-tool probe with `send_to_agent` (or `list_agents`).
12. `crates/ma-server/tests/extended_resources/session_effective_tools.rs`: update
    `effective_tools_include_coordinator_delegation_as_builtin` for `multiagent_20261001` and
    `list_agents` / `send_to_agent` / `spawn_inline_agent`.

### Documentation updates (same commit)
- `docs/compatibility.md`: replace `coordinator` / `delegate_to_agent` wording with
  `multiagent_20261001`, fail-closed notes for `workflows` & `advisor`, orchestration tools,
  `workflow_run_id: null`, `ThreadAgent` union (`agent` | `inline`), and update the web domain
  validation note to state that both `web_fetch` and `web_search` require plain hostnames without
  path suffixes (layered across primary and child threads).
- `docs/architecture.md`: update the multiagent coordinator section (§372–525) to
  `multiagent_20261001`, `list_agents`/`send_to_agent`/`spawn_inline_agent`, and inline threads.
- `docs/admin-api.md`: update `effective-tools` documentation for the three orchestration tools
  (`kind: "builtin"`).
- `docs/testing.md`: update the official worker unknown-tool probe description.
- `docs/roadmap.md`: move `multiagent_20261001` (`subagents` + inline threads) out of planned work
  while leaving `workflows` and `advisor` as planned follow-ups.
- `docs/design/ma-harness.md` and `docs/design/ma-worker.md`: update multiagent snapshot,
  orchestration tools, ignored server-side tool names, and skill hydration sections.
- On ADR 0072 acceptance: add `Amended by: [ADR 0072](../adr/0072-multiagent-20261001-and-inline-subagents.md)`
  metadata lines to `docs/adr/0045-multiagent-coordinator-and-subagent-threads.md` and
  `docs/adr/0068-upstream-drift-fail-closed-wire-additions.md` (without rewriting their bodies).

---

## 6. Testing matrix and complexity-ratchet placement

### Ratchet placement rules (mandatory)

`scripts/check-complexity-ratchet.py` freezes grandfathered files in
`scripts/complexity-baseline.json` (for example `crates/ma-server/tests/api_resources.rs` at 2364
lines) and enforces <= 800 lines on all non-grandfathered test files and no new top-level
`crates/*/tests/*.rs` binaries:

- **Never raise or modify `scripts/complexity-baseline.json`, and never add lines to
  `crates/ma-server/tests/api_resources.rs` or any other grandfathered file.** Place new HTTP
  agent/thread tests in `crates/ma-server/tests/api_resources/multiagent_20261001.rs`; migrate an
  existing small test block out of `api_resources.rs` into an existing submodule under
  `api_resources/` so adding `mod multiagent_20261001;` keeps `api_resources.rs` strictly
  `<= 2364` lines without touching the baseline.
- **Never grow `crates/ma-server/tests/harness_incremental/multiagent.rs` beyond 800 lines**
  (currently 788 lines). Existing tests in `multiagent.rs` may only receive line-neutral or
  line-reducing replacements for `multiagent_20261001`/`send_to_agent` (or be split out before
  editing); all net-new tests and assertions go into a new submodule
  `crates/ma-server/tests/harness_incremental/multiagent_20261001.rs` registered from
  `crates/ma-server/tests/harness_incremental.rs` (currently 680 lines).
- **Keep `crates/ma-store/tests/store_consistency/multiagent_roster.rs` <= 800 lines** (currently
  513 lines); split into `store_consistency/multiagent_20261001.rs` if it approaches 750 lines.

### Unit tests (offline, no DB)

- **`ma-domain::multiagent`**:
  - Create defaults, fail-closed create (`coordinator`, `workflows` omitted/`null`/`enabled`,
    `advisor: enabled`, `inline_agents: disabled` + empty `predefined_agents`, extra keys on
    `DisabledOnly`).
  - Full update merge matrix (omit `multiagent`, `multiagent: null`, omit `workflows`,
    `workflows: null` -> 400, `subagents` omitted/`null`/toggle/partial merge, type switch from
    `null` or legacy `coordinator`, post-merge invariants).
  - Canonical JSON fixture round-trips (Fixtures A, B, C), `ThreadAgent` (`agent` | `inline`),
    `build_inline_agent_snapshot` (including `system` inheritance/override, trimmed `name`,
    case-insensitive `"anthropic.advisor"` rejection).
- **`ma-api`**:
  - `validate_multiagent_create` and `validate_multiagent_update` including explicit
    `validate_multiagent_update(Some(&Value::Null)) == Ok(())` and `Present<Value>` deserialization
    of omitted vs `null` vs object.
  - Reserved tool collision tests for `list_agents`, `send_to_agent`, `spawn_inline_agent`
    (custom + MCP config names + flattened `{server}_{tool}`).
- **`ma-harness`**:
  - **Cross-crate parity test**: asserts `ma-api` and `ma-domain` share identical
    `RESERVED_ORCHESTRATION_TOOL_NAMES`, `MAX_PREDEFINED_AGENTS`, `MAX_AGENT_ID_CHARS`, and
    matching accept/reject decisions on a shared corpus of create/update payloads.
  - `ToolCatalog` exposes `list_agents` + `send_to_agent` (+ `spawn_inline_agent` only when
    `inline_agents` enabled), exposes none when `subagents: disabled` or on child snapshots.
  - Discovered MCP tool collision test in `ToolCatalog::register_mcp_tools` for both raw name and
    flattened `{server}_{tool}` matching `list_agents`, `send_to_agent`, or `spawn_inline_agent`.
  - `validate_agent_snapshot` accepts valid `ResolvedAgentMultiagent` configs (even when
    `capabilities.subagents == false`) and rejects legacy `coordinator` or malformed `multiagent`
    (covering Agent CRUD and Admin `set_agent_harness`); `validate_session_execution` accepts only
    valid `SessionMultiagent` (rejecting unresolved `ResolvedAgentMultiagent` refs, legacy
    `coordinator`, malformed `multiagent`, and `capabilities.subagents == false`);
    `validate_child_thread_snapshot` rejects child snapshots carrying `multiagent` or invalid
    `ThreadAgent`; `ToolCatalog::from_snapshot` exposes no orchestration tools for agent configs
    or malformed/legacy snapshots.
  - `thread_created` emits `"workflow_run_id": null`; `step_commit::classify_tool_family` maps all
    three orchestration tools to `ToolFamily::Delegation`.
- **`ma-server` (unit)**:
  - Layered host `WebDomainFilter`: subdomain narrowing (`example.com` + `docs.example.com`, both
    directions), parent-only allowlist + open child, open parent + child allowlist, blocklist
    union, redirect-hop enforcement, and fail-closed runtime handling of pre-existing stored
    path-suffix entries (`allowed_domains` entry with `/` never matches; `blocked_domains` entry
    with `/` conservatively blocks the full host).
  - `ma-api` (`crates/ma-api/src/resources/tests/web_tools.rs`): both `web_fetch` and `web_search`
    `allowed_domains` / `blocked_domains` entries containing path suffixes fail closed with `400`.
  - `ToolCallCollector` / `execute_list_agents_calls` unit tests: `list_agents` routes to
    `allow_list_agents` (never `allow_delegations`), produces `state = "completed"` with
    `child_thread_id = None`, `has_waiting_thread == false`, and zero child threads/runs;
    `list_agents` truncation (`> 100` threads and 64 KiB cap -> valid JSON with
    `threads_truncated: true`); `send_to_agent` / `spawn_inline_agent` result JSON `<= 64 KiB`
    truncation boundary; `send_to_agent` target validation; `spawn_inline_agent` nullable
    `description`/`system`, name trim, and reserved-name rejection.
- **`ma-worker` (unit)**:
  - `collect_session_skills` reads `multiagent_20261001.subagents.predefined_agents`, skips
    `subagents: disabled`, fails closed on conflicting skill versions and on legacy `coordinator`
    payloads.

### Integration tests (Postgres + full HTTP/harness stack)

- **`crates/ma-store/tests/store_consistency/multiagent_roster.rs`** (or `multiagent_20261001.rs`):
  - Agent create/update resolution, recursive merge preserving frozen `self`, `multiagent: null`
    clear, depth limit 1, cross-workspace isolation, historical legacy `coordinator` row readable
    via `get_agent`/`get_agent_version`, rejected on `create_session`, and rejected with `400` on
    non-`multiagent` update when `multiagent` is omitted (succeeds only when replacing with
    `multiagent_20261001` or `multiagent: null`).
- **`crates/ma-server/tests/api_resources/multiagent_20261001.rs`**:
  - HTTP `POST /v1/agents` & `POST /v1/agents/{id}` create/merge/`null`-clear/error envelopes
    (matching Fixtures A–C), `GET /v1/sessions/{id}/threads` returning `workflow_run_id: null` and
    `agent.type = "inline"`.
- **`crates/ma-server/tests/extended_resources/session_effective_tools.rs`**:
  - `effective-tools` reports `list_agents`, `send_to_agent`, and conditional `spawn_inline_agent`
    with `"kind": "builtin"`.
- **`crates/ma-server/tests/harness_incremental/multiagent_20261001.rs`**:
  - End-to-end `list_agents` synchronous turn (no parent park).
  - End-to-end `send_to_agent(agent_id)` predefined spawn + result JSON (`session_thread_id`,
    `agent_name`, `result`).
  - End-to-end `send_to_agent(session_thread_id)` multi-turn follow-up preserving child history,
    round-scoped settlement (`e.seq > call_seq`, Turn 2 failure never returns Turn 1 text),
    resuming after `idle(retries_exhausted)`, rejecting resume on `terminated` / `budget_reached` /
    archived / `requires_action` children, and rejecting concurrent double-send to the same child
    in one turn.
  - End-to-end `spawn_inline_agent` creating `type: "inline"` child thread inheriting tools/MCP/
    skills/system (and overriding `system`), followed by `send_to_agent(session_thread_id)`
    follow-up on that inline thread, and denying `spawn_inline_agent` when `inline_agents:
    disabled`.
  - **Fail-closed child admission recovery test**: seed a legacy `coordinator` (and a corrupted
    `multiagent`) `session.agent_snapshot` with an existing queued child run and verify claim
    admission terminates fail-closed rather than running the child as a single-thread session.
  - Quota accounting (`Spawn` consumes concurrent + total; `Resume` consumes concurrent only),
    crash/lease-loss recovery for both `Spawn` and `Resume`, child `web_fetch` redirect blocked by
    layered primary host policy, and `subagents: disabled` running cleanly as single-thread.
- **`crates/ma-server/tests/worker_runtime/multiagent.rs`**:
  - Worker hydrates custom skills from primary + `multiagent_20261001.subagents.predefined_agents`
    and executes child built-in tools for both predefined and inline threads.

### Verification gates before merge

```bash
make check
make test
make coverage
```
