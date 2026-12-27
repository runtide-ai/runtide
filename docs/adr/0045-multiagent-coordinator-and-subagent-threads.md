# ADR 0045: Multiagent coordinator execution and subagent session threads

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md), [ADR 0011](0011-session-version-and-event-extensions.md), [ADR 0019](0019-event-log-outbox-and-cursor.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0037](0037-standard-zed-acp-v1-driver.md), [ADR 0039](0039-native-compaction-checkpoints-and-local-runner.md), [ADR 0040](0040-session-containers-and-egress-proxy.md), [ADR 0041](0041-partition-session-events-and-usage-ledger.md), [ADR 0044](0044-server-side-web-tools.md), [`docs/compatibility.md`](../compatibility.md), [`docs/architecture.md`](../architecture.md)
- **Amends**: [ADR 0011](0011-session-version-and-event-extensions.md) (session thread listing order for a coordinator session becomes primary first, then children in spawn order; event streams gain the official primary/cross-posted projection)
- **Amended by**: [ADR 0072](0072-multiagent-20261001-and-inline-subagents.md) (replaces the `coordinator` wire configuration, `delegate_to_agent` tool surface, and `/agent/multiagent/agents` snapshot shape with `multiagent_20261001`, inline subagents, and `list_agents`/`send_to_agent`/`spawn_inline_agent`)
- **Implementation note**: The "Current Runtide state" section in Context records the pre-decision baseline. Implementation phases 1–4 have since landed (`subagents: true`, thread lifecycle/message events, `delegate_to_agent`, and per-session thread quotas); current behavior is documented in [`docs/compatibility.md`](../compatibility.md) and [`docs/design/ma-harness.md`](../design/ma-harness.md).

## Context

The pinned Managed Agents contract (`managed-agents-2026-04-01`) defines a `multiagent` field on
an agent. The official API reference
([Agents](https://platform.claude.com/docs/en/api/beta/agents),
[Create Agent](https://platform.claude.com/docs/en/api/beta/agents/create),
[Sessions](https://platform.claude.com/docs/en/api/beta/sessions), and
[Session threads](https://platform.claude.com/docs/en/api/beta/sessions/threads)) and the pinned
OpenAPI snapshot (`spec/anthropic/openapi.json`) describe the `coordinator` topology:

- "A coordinator topology: the session's primary thread orchestrates work by spawning session
  threads, each running an agent drawn from the `agents` roster"
  (`BetaManagedAgentsMultiagentCoordinatorParams`).
- "Agents the coordinator may spawn as session threads. 1–20 entries. Each entry is an agent ID
  string, a versioned `{"type":"agent","id","version"}` reference, or `{"type":"self"}` to allow
  recursive self-invocation. Entries must reference distinct agents (after resolving `self` and
  string forms); at most one `self`. Referenced agents must exist, must not be archived, and must
  not themselves have `multiagent` set (depth limit 1)."
- An agent's resolved `multiagent` response is a `coordinator` with concrete versioned
  `{type:"agent",id,version}` references; a session's `agent.multiagent` contains full
  `SessionThreadAgent` definitions; a `session_thread.agent` is a snapshot without the multiagent
  roster.
- One session has one primary thread plus zero or more child threads. Threads have status
  (`running`, `idle`, `rescheduling`, `terminated`), cumulative usage (null until the first idle
  transition), timing stats (null until the first status transition), and `archived_at`.
- The public thread surface is list/get/thread-events/thread-stream/archive. There is **no public
  create-thread or send-to-thread endpoint**; a coordinator spawns children internally.
- Official thread events are `session.thread_created`, `session.thread_status_running`,
  `session.thread_status_idle`, `session.thread_status_rescheduled`,
  `session.thread_status_terminated`, `agent.thread_message_sent`, and
  `agent.thread_message_received`. Read-side event schemas for `user.tool_confirmation`,
  `user.tool_result`, and `user.custom_tool_result` include optional `session_thread_id`, but their
  write-side `*EventParams` (`additionalProperties: false`) omit that field; among client event
  params only `user.interrupt` accepts `session_thread_id`. Child tool, custom-tool, and MCP
  permission requests are cross-posted to the primary stream with `session_thread_id` set; routing
  replies that omit the field resolve the owning thread from the tool call id.
- The roster is part of the agent snapshot; subagent threads run inside the same session against
  one session environment/resources, with their own agent snapshot and event history.

### Current Runtide state

Runtide can store and return part of the `multiagent` object, but cannot execute it:

- `ma-api::resources::validate_multiagent` validates only object shape (`type: "coordinator"`,
  1–20 entries, entry string/`agent`/`self`). It does not enforce distinct agents, at most one
  `self`, roster resolution, existence, non-archived state, or depth limit 1.
- `agent_versions.config` stores the request's raw `multiagent` value. `sessions.agent_snapshot`
  is copied from the coordinator version (`ma-store/src/sessions/lifecycle.rs`) without resolving
  roster references to versions or full definitions. `render::agent` and `render::session` return
  the raw stored value; `render::session_thread` strips `multiagent`.
- `session_threads` exists with a primary thread per session, `parent_thread_id`, status,
  agent snapshot, usage, stats, archive timestamp, and harness pin, but no code creates child
  threads. `list_session_threads` orders by `id` (ADR 0011), not primary-first/spawn order, and
  thread archive does not cancel execution or emit lifecycle events.
- Thread-related event types are neither produced nor accepted as canonical server events. Client
  event validation accepts `session_thread_id` only on `user.interrupt`; it rejects that field on
  `user.tool_confirmation`, `user.tool_result`, and `user.custom_tool_result`. Session-level event
  list/stream queries return all `session_events` rows without a primary-thread/cross-post
  projection.
- `HarnessCapabilities::native_v1()` and the ACP driver report `subagents: false`.
  `validate_session_execution` rejects a session whose snapshot has `multiagent` set, so
  multiagent execution fails closed. The harness driver step always receives the primary thread id
  and the session-wide agent snapshot; run claims, commits, wakes, interrupts, status, and usage
  are all shaped for one primary execution.
- The worker protocol is session-scoped. `ma-worker` executes built-in tools from `agent.tool_use`
  events on the session stream and posts `user.tool_result` without `session_thread_id`; server
  `harness_tool_calls` rows carry a thread id but worker result validation checks only session,
  family, state, and work fence, not thread routing.

A boolean `subagents` switch cannot deliver this contract. Execution requires roster resolution
and version pinning persisted immutably, session snapshots with full roster definitions, durable
child threads and runs with independent leases/fencing, primary/child stream projection and
cross-thread event routing, session-level and thread-level status/usage relationships, worker and
permission routing over one session sandbox, concurrency/recovery/cancellation/archive rules, and
compatibility handling for legacy unresolved snapshots. Adding the switch without those pieces
would either silently ignore the roster or create partial threads/events that violate the single
writer, fencing, and compatibility invariants.

## Official contract boundary

The table separates what the pinned API/protocol fixes from behavior that remains runtime-defined
or ambiguous.

| Area | Pinned contract | Runtime / open questions |
| --- | --- | --- |
| Roster shape and limits | `coordinator` only; 1–20 entries; entries are an agent id string, `{type:"agent",id,version}`, or `{type:"self"}`; distinct after resolving string/self; at most one `self`; referenced agents exist, are not archived, and have no `multiagent` (depth 1). | No contract for concurrency cap, total threads per session, or message size. Runtide defines bounded operational limits below. |
| Roster pinning/resolution | Agent response `multiagent.agents` are resolved `{type:"agent",id,version}` references; `self` resolves server-side to a concrete reference. Session `agent.multiagent.agents` are full `SessionThreadAgent` definitions (snapshot at session creation). | Behavior when a roster member is archived after the coordinator version is saved is not specified. Whether an update that omits `multiagent` re-resolves `self` is not specified; Runtide preserves the previous resolved roster verbatim (section 2). |
| Session/thread shape | Session has one primary thread plus child threads. `SessionThread` fields: `type`, `id`, `session_id`, `status`, `agent` (snapshot without roster), `parent_thread_id`, `created_at`, `updated_at`, `archived_at`, `usage`, `stats`. Status enum: `running`, `idle`, `rescheduling`, `terminated`. Usage null before first idle; stats null before first status transition. | Whether primary thread archive is allowed, and exact archive/idempotency semantics, are not specified. |
| Thread endpoints | `GET /v1/sessions/{id}/threads` (primary first, then children in spawn order), get, thread events, thread stream, `POST .../threads/{thread_id}/archive`. No create-thread or send-to-thread route. | Exact error code for archiving primary or targeting an archived thread is unspecified. |
| Thread events | `session.thread_created` written to the parent's output stream; `session.thread_status_*` emitted on the thread's own stream and cross-posted to the primary stream for child threads; `agent.thread_message_received` written to the target thread's input stream; `agent.thread_message_sent` emitted on the sender's output stream. Strict schemas disallow extra fields. | The public contract does not name or describe the coordinator's model-facing delegation tool, its input schema, or its tool events. Cross-post requirements for non-permission built-in tool calls are not stated explicitly; Runtide must make child built-in calls work with unmodified official workers. |
| Cross-thread routing | `agent.tool_use`, `agent.mcp_tool_use`, and `agent.custom_tool_use` carry optional `session_thread_id` when cross-posted from a child. Read-side `user.tool_confirmation`, `user.tool_result`, and `user.custom_tool_result` events include optional `session_thread_id`, while their write-side `*EventParams` omit it (`additionalProperties: false`); only `user.interrupt` params accept `session_thread_id`. `user.interrupt` without it interrupts every non-archived thread in a multiagent session, and with it only the named thread. | Whether child `session.error`, tool results, or ordinary child messages are ever cross-posted is not fully specified. Runtide resolves settle ownership from the tool call id when `session_thread_id` is omitted and fills it in the stored/read projection (section 6). |
| Budget/usage | Thread usage accumulates token usage across turns; session usage aggregates. | The pinned schema has no `budget_reached` thread-idle stop reason and no session monetary budget fields; Runtide's workspace token budget is an existing operational extension. Mapping budget exhaustion to thread-level events is open. |
| Upstream versioning | Pinned `managed-agents-2026-04-01` exposes only the `coordinator` topology. | Current upstream documentation/search results also show a newer `multiagent_20261001` variant with `subagents`/`inline_agents`/`predefined_agents`. Runtide does not implement it until the spec pin changes. |

## Reference implementation comparison

Two public reference implementations were inspected for design patterns; both are independent
projects, not dependencies:

- [Orca Agent Engine](https://github.com/orca-ae/orca-agent-engine)
- [Open Managed Agents](https://github.com/openma-ai/open-managed-agents)

### Orca Agent Engine

- Models multiagent as a decorator (`CoordinatorHarness`) around the coordinator's base harness in
  a single runner owning one session. The roster is snapshotted into the agent snapshot with pinned
  versions; `self` remains a sentinel resolved against the coordinator snapshot.
- The model receives a delegation tool (a host MCP tool with agent name and prompt). Each
  delegation mints a child thread id, emits `session.thread_created`, message received/sent, and
  thread status events on the primary stream, builds a fresh child harness from the roster agent's
  snapshot, shares the coordinator's single sandbox and tool-confirmation gate, runs the child's
  turn in-process, and returns the child's final text as the tool result.
- Enforces a 25-concurrent-child-thread cap before minting ids/events and structurally strips the
  delegation seam from child harnesses (depth 1). Child events are emitted under a per-thread
  subpath; the registry projects child subpaths onto the primary stream with `session_thread_id`
  and addressable thread streams. Cross-thread settle replies are routed back by
  `session_thread_id`.
- Child lifetime is tied to the coordinator turn and runner process: one runner owns the whole
  session; there is no independent per-thread durable lease, so crash recovery and multi-replica
  scheduling are not per-thread.

### Open Managed Agents

- Separates an orchestration domain (`session-subagents`: child thread records, FIFO queued child
  messages, a pure subagent pool FSM with concurrency cap default 8, fact-log replay/restore, and
  parent-abort cascading) from a runtime adapter that executes child turns inside the parent
  session execution using the same sandbox, event log, projection, and budget gate.
- Selects children only from the immutable session agent snapshot (never a mutable agent registry),
  strips `multiagent` from child snapshots, narrows inherited tool policy (for example web
  domain allowlists) against the parent, persists child thread records with an execution-fence
  guard tied to the parent execution, and emits official thread lifecycle/message events with
  `session_thread_id` tagging. Approval resolution and work settlement are lane/thread aware.
- Child work is turn-local inside the parent execution: it shares the parent execution fence and
  cancellation; thread archive stops a live child; budget is a shared session gate. It supports
  richer controls (send/wait/interrupt/close/resume), but model tools are one-shot delegation calls
  (`call_agent_*`/`general_subagent`) that create, run, and return a result.
- Its session execution lease is per lane (session + thread id), not a separate durable execution
  row per child thread that can be claimed independently outside the parent attempt.

### Adopted, adapted, and rejected patterns

**Adopted**

- Immutable roster resolution at agent-version time and full roster snapshot at session creation;
  children resolve only from the session snapshot.
- One session log and one sandbox/filesystem/resources per session; each thread has its own model,
  system prompt, tools, MCP servers, skills, and context history.
- Official thread lifecycle/message events, per-thread status/usage/stats, one-level delegation
  with `multiagent` stripped from child snapshots, bounded concurrency, shared session budget, and
  parent cancellation cascading to child runs.
- Lane/thread-aware settle-event routing (`session_thread_id`) and parent-abort/archive handling.

**Adapted for Runtide**

- Runtide runs per-thread durable `harness_runs` with independent leases, epoch fencing, and
  recovery (ADR 0001/0004/0036). A parent coordinator run releases its lease and parks in
  `waiting_thread`; each child turn is an independently claimable run. This avoids blocking a
  parent step on child execution, keeps the single-writer/fenced-commit model, and lets a server
  replica crash or lease loss recover one thread without losing another.
- Built-in tool execution stays in `ma-worker` over the session-scoped Environment Work protocol.
  Child built-in tool calls are cross-posted to the session/primary stream with `session_thread_id`
  so workers can execute them in the shared session sandbox. Workers may echo `session_thread_id`
  when posting results, but unmodified official workers that omit it still route by tool call id;
  no worker agent loop or new tunnel is introduced.
- The model-facing delegation protocol is server-internal, uses a reserved orchestration tool, and
  records ordinary `agent.tool_use`/`agent.tool_result` events (the official schema types `name` as
  a string). No public create-thread API is added.

**Rejected**

- In-process, single-run child orchestration as the production execution model: it would make the
  parent step wait on children, tie child lifetime to one process, and lack durable per-thread
  leases/fencing; it also complicates worker tool dispatch and crash recovery.
- Unbounded child fan-out or total thread creation; dynamic/inline roster definitions not in the
  session snapshot; mutable agent-registry lookup at spawn time.
- Emitting non-official fields on strict thread event schemas (for example `parent_thread_id` or
  `content` on `session.thread_created`) or reusing private projection fields on public events.
- Per-child sandbox isolation or a second execution plane/provider-native subagent loop.

## Decision

### 1. Scope and harness capability

- Implement multiagent coordinator execution on the built-in `native@1` server-loop harness first.
  ADR 0036's `HarnessCapabilities` contract is unchanged: once this feature is implemented,
  `native_v1().subagents` is `true`; the ACP driver and any driver declaring `subagents: false`
  continue to reject multiagent sessions fail-closed in `validate_session_execution`. Agent CRUD
  still accepts and stores `multiagent` metadata independent of the selected harness, as today.
- A multiagent session requires the coordinator and every resolved roster member agent version to
  resolve to the same `(harness_id, harness_version)` and that driver must declare `subagents:
  true`. Mixed-harness rosters are rejected fail-closed at session creation.
- Sessions without a resolved `multiagent` keep existing single-agent behavior and event sequences
  unchanged. Multiagent sessions add the official thread events and per-thread scheduling described
  below.
- Implementation phases land before `native@1` advertises `subagents: true`; until the final phase
  completes, multiagent sessions remain fail-closed.

### 2. Roster validation, resolution, and immutable persistence

- **Request validation (`ma-api`).** Extend `validate_multiagent` to enforce the structural rules
  that need no database: only `coordinator`, 1–20 entries, valid string/agent/self entry shapes,
  at most one `self`, no duplicate agent ids after resolving string and `self` entries, positive
  version integers, and bounded agent-id/message fields. Reject unknown keys and invalid types
  with `400 invalid_request_error`.
- **Agent version persistence.** Agent create/update resolves the roster in the same transaction
  as the version write. To avoid cross-roster deadlocks, deduplicate every involved `agent_id`
  (referenced agents plus the coordinator itself on update), sort them lexicographically, and lock
  them in that order in one pass. Referenced roster member rows use `FOR KEY SHARE` so concurrent
  archive/delete is fenced without serializing unrelated updates on popular subagents; on update
  the coordinator's own row is locked `FOR UPDATE` within the same sorted pass (a `self` reference
  shares that lock) so version-number updates serialize without lock-order inversion.
  - A string entry or `{type:"agent",id}` without a version resolves to the referenced agent's
    current `latest_version` at that moment; an explicit version pins exactly that version.
  - `{type:"self"}` resolves to the coordinator agent id at the version being created (`1` on
    create, `latest_version + 1` on update).
  - Reject any referenced agent that does not exist in the workspace, is archived, or whose pinned
    version snapshot has non-null `multiagent` (depth limit 1); reject duplicate ids across
    entries after resolution (including a `self` entry plus an explicit coordinator reference).
  - Persist only the resolved roster in `agent_versions.config.multiagent`
    (`{type:"coordinator", agents:[{type:"agent",id,version}, ...]}`). `GET /v1/agents` and version
    reads render that resolved shape. An update that omits `multiagent` preserves the previous
    resolved roster verbatim; an update that supplies `multiagent` re-resolves it, with `self` at
    the new version. This freezes `self`: if v1 stored `{"type":"self"}` as
    `{type:"agent", id:A, version:1}`, then a v2 update that changes only the system prompt and
    omits `multiagent` still pins `self` to v1. A caller that wants `self` to follow the new
    coordinator version must pass `multiagent` on that update; automatic self-following would
    require a separate persisted marker and is not part of this decision.
  - Agent versions written before this feature that contain unresolved string/`self` roster
    entries remain readable but are **never executed**: session creation rejects them fail-closed.
    No in-place rewrite of immutable agent version history is performed.
- **Session creation snapshot.** In the session-creation transaction, when the coordinator
  snapshot has non-null `multiagent`:
  - Require a fully resolved versioned roster (no string/`self` sentinels). Re-resolve every
    referenced `(agent_id, version)` from `agent_versions`; fail closed with
    `400 invalid_request_error` if a pinned version is missing, the referenced agent is archived,
    a member snapshot has `multiagent` non-null, or harness pins/capabilities do not match the
    coordinator as in section 1.
  - Build the session snapshot `sessions.agent_snapshot.multiagent` as
    `{type:"coordinator", agents:[SessionThreadAgent, ...]}` in roster order: full resolved
    definitions of each member without `multiagent` (and without internal metadata). For `self`,
    use the session-effective coordinator snapshot (including any `agent_with_overrides` applied at
    session creation) with `multiagent` removed.
  - The primary thread keeps the session snapshot (rendering strips `multiagent` for the thread
    wire object); child threads copy their resolved member definition from this session snapshot.
  - `Session.agent.multiagent` returns the full definitions; `SessionThread.agent` returns the
    member snapshot without `multiagent`; `Agent.multiagent` returns versioned references. No
    spawn-time lookup of current agent rows occurs.
- **Session updates.** Existing `POST /v1/sessions/{id}` tool/MCP overrides continue to apply to
  the primary coordinator thread snapshot only; already-resolved roster definitions remain fixed
  for the session. Dynamic roster changes mid-session are out of scope.

### 3. Internal spawn protocol (coordinator → child thread)

The public contract does not define the coordinator's model-facing delegation tool. Runtide
defines a server-internal orchestration tool available **only** to a multiagent session's primary
thread:

- Reserved tool name `delegate_to_agent`, input schema
  `{"agent_id": <enum of roster agent ids>, "message": <string>}`. The catalog description lists
  each roster member's id, name, and description. The tool is not part of
  `agent_toolset_20260401`, custom tools, or MCP tools; a coordinator/roster snapshot that defines
  a custom or MCP tool with the reserved name is rejected fail-closed at session creation. It is
  always allowed (no confirmation policy). Child thread snapshots have `multiagent` removed and
  never receive this tool; the store also rejects spawns from any non-primary thread (depth 1).
- **Spawn transaction and mixed-call turns.** A coordinator model message may contain any mix of
  `delegate_to_agent`, worker-dispatched built-ins (`bash`, `read`, `write`, `edit`, `glob`,
  `grep`), server-side web/MCP tools, and custom tools with `always_allow` or `always_ask`
  permissions. All tool calls in one assistant message are planned and committed together so a
  failed model-output commit cannot leave orphan `session_threads` or `harness_runs` rows:
  1. Classify every call before writing anything: validate reserved-name exclusion, permission
     evaluation, delegation target membership in the session roster, primary-thread caller,
     active session, and concurrency/total-thread quotas. Failed delegation validation creates no
     thread or lifecycle events and settles only that call with `agent.tool_result` `is_error:
     true` and a bounded error message while sibling calls proceed.
  2. In one fenced transaction under the session lock, append the model output and every
     `agent.tool_use` event, insert `harness_tool_calls` rows (family `subagent`, `builtin`, `web`,
     `mcp`, or `custom`; state per section 6), spawn a child `session_threads` row and child
     `harness_runs` row for each valid `delegate_to_agent` call, and append the official thread
     events below. Child rows carry `parent_thread_id = primary`, the resolved child agent
     snapshot, `spawn_tool_use_id`, next per-session `spawn_seq`, status `running`, and the
     session's harness pin. Child runs are `queued`, `runnable = true`, with `turn_start_seq` set to
     the child input event's sequence; the existing unique active-run index enforces at most one
     active run per thread. If lease/epoch fencing or the transaction fails, the whole commit rolls
     back: no child thread/run, event, or tool-call row is persisted.
  3. Append events per valid spawn in order: `session.thread_created` on the primary thread
     (`agent_name`, `session_thread_id` only—no extra fields), `agent.thread_message_sent` on the
     primary thread (`to_session_thread_id`, `to_agent_name`, text `content`),
     `agent.thread_message_received` on the child thread (`from_session_thread_id` = primary,
     `from_agent_name` omitted because the sender is primary, text `content`), and
     `session.thread_status_running` on the child thread (`session_thread_id`, `agent_name`). Each
     valid delegation call spawns its own child thread and binds to a separate child run.
  4. Derive the parent run's wait state from all still-open tool calls using the fixed priority
     `waiting_confirmation` > `waiting_custom_tool` > `waiting_worker` > `waiting_thread`
     (matching `crates/ma-server/src/harness/support.rs`). If any confirmation, custom result,
     dispatched worker call, or child run is open, commit that highest-priority state and release
     the parent lease; otherwise the parent continues its model loop.
  External server-side web/MCP/custom execution that can fail at runtime runs only after this
  commit and settles each call with its own `agent.tool_result`; a later tool error, lost lease,
  or cancellation never rolls back or orphans sibling spawns. Every settlement—child
  completion/failure/archive, worker result, confirmation, custom result, or server-side
  result—writes only that call's result and re-derives the remaining open calls, keeping or
  re-parking the parent in the highest-priority wait state. Only when every
  `harness_tool_calls` row from that turn is terminal does the parent become runnable to start the
  next model inference; it never starts a new model step with an unsettled tool call.
- **Child turn execution.** Child runs are claimed and processed as ordinary `harness_runs` with
  `lease.thread_id = child_id`. The driver receives the child's snapshot and thread id; context
  derivation includes only that thread's events (mapping `agent.thread_message_received` from the
  parent to a user message and excluding thread lifecycle/message observability events). The child
  uses its own model, system prompt, tools, MCP servers, and skills against the session's shared
  sandbox/resources.
- **Child completion.** On a normal child turn end, the fenced child completion commit:
  - appends `session.thread_status_idle` on the child thread with stop reason `end_turn` and
    updates thread status, usage, stats, and run completion;
  - appends `agent.thread_message_sent` on the child thread (`to_session_thread_id` = primary,
    `to_agent_name` omitted because the target is primary, content = the child turn's final
    assistant text, bounded/truncated as below);
  - appends `agent.thread_message_received` on the primary thread (`from_session_thread_id` =
    child, `from_agent_name` = child agent name, same content);
  - wakes the parent run.
  The parent settlement commit completes the open `subagent` tool call by appending
  `agent.tool_result` on the primary thread (text content, `is_error: false`) and then re-derives
  all remaining open calls for that parent turn under the mixed-call priority rule. It remains or
  re-parks in the highest-priority wait state if any call (delegation, worker, confirmation, or
  custom) is still open; only when every call is terminal does it become runnable and continue the
  model loop. Child output text is the concatenation of text blocks from the child's final
  `agent.message` of that turn (empty output becomes a short fixed placeholder text), capped at
  64 KiB with an explicit truncation marker; model projection truncation still applies.
- **Child failure and blocking states.**
  - A child step that exhausts retries or fails terminally emits the child's canonical
    `session.error` on the child stream only, then `session.thread_status_idle` with stop reason
    `retries_exhausted`, updates the thread to idle, completes/fails the child run, and wakes the
    parent. The parent settles the delegation call with `agent.tool_result` `is_error: true` and a
    bounded error message (no secrets, no internal detail). Child failure does not terminate the
    session or the parent by itself.
  - A child blocked on confirmation/custom tool emits `session.thread_status_idle` with stop reason
    `requires_action` and the blocking event ids (cross-posted primary), releases its lease, and
    keeps the parent parked in `waiting_thread`. A routed settle event wakes and resumes the child
    run; its status transitions back to running.
- **Cancellation and interrupts.**
  - `user.interrupt` with `session_thread_id` targets only that thread; absent/null in a
    multiagent session interrupts every non-archived thread. A broadcast interrupt is stored once
    on the primary thread with no `session_thread_id` and is visible as a pending interrupt to
    every non-archived thread run whose turn started before the interrupt sequence; a targeted
    interrupt is stored on the target thread.
  - Cancelling a coordinator turn (a targeted `user.interrupt` on the primary thread, primary
    failure, or session teardown) also cancels only the child runs still unsettled from that parent
    turn, so child work never outlives an interrupted parent turn whose primary can no longer
    accept results. This deliberate convergence is distinct from primary lease loss, which never
    cancels child runs (section 6 recovery). Affected active child threads emit
    `session.thread_status_terminated`, release their runs, and the parent settles open delegation
    calls with `is_error: true` interrupted results. A child thread that already went idle is
    unaffected unless individually targeted.
  - One-shot delegation only: phase 1 does not provide follow-up `send`/`resume` to an idle child
    thread. The internal tool always creates one child thread per call.

### 4. Thread data model and migration

The implementation reuses existing tables and adds one append-only migration (next unused number,
after `0047_harness_web_tool_family.sql`); no new tables are required and every changed table
already has workspace RLS.

- **`session_threads`**
  - Add nullable `spawn_tool_use_id text`, `spawn_seq bigint`, `stop_reason jsonb`,
    `active_since timestamptz`, and `active_seconds double precision not null default 0`.
    `spawn_seq` is null for the primary thread and assigned 1,2,... per session under the session
    lock; `spawn_tool_use_id` links a child to its parent `harness_tool_calls.tool_use_id`.
  - Add checks: `status IN ('running','idle','rescheduling','terminated')`; primary threads have
    null `parent_thread_id`, `spawn_seq`, and `spawn_tool_use_id`; children have non-null
    `parent_thread_id` and `spawn_seq`. Add a unique partial index for one primary thread per
    session `(workspace_id, session_id) WHERE parent_thread_id IS NULL`, unique
    `(workspace_id, session_id, spawn_seq) WHERE spawn_seq IS NOT NULL`, unique
    `(workspace_id, session_id, spawn_tool_use_id) WHERE spawn_tool_use_id IS NOT NULL`, a
    composite unique `(workspace_id, session_id, id)` for scoped foreign keys, and a list index
    `(workspace_id, session_id, parent_thread_id, spawn_seq, created_at, id)`.
  - `agent_snapshot` for child threads never contains `multiagent`. `stop_reason` is internal
    (rendered only through official status/stop-reason events and aggregate session status, never
    on `SessionThread`). `usage` stays null until the first idle transition; `stats` stays null
    until the first status transition.
- **`session_events`**
  - Add `primary_visible boolean not null default true`. Set it at insert from the canonical
    visibility rules in section 7. Existing rows default to true (they belong to the primary
    thread). Add a partial index `(workspace_id, session_id, seq) WHERE primary_visible` for
    session/primary stream reads alongside the existing thread index. Cross-posted events are
    stored once and projected on read; no duplicate event rows are written.
- **`harness_runs`**
  - Extend the state check with `waiting_thread` (parent coordinator parked on child settlement).
    Existing unique active-run-per-thread index enforces one active execution per thread.
- **`harness_tool_calls`**
  - Extend family check with `subagent`; extend state check with `waiting_thread`; add nullable
    `child_thread_id text` with a composite foreign key scoped to the same workspace/session
    (`(workspace_id, session_id, child_thread_id) -> session_threads(workspace_id, session_id, id)`)
    and a unique partial index on `(workspace_id, session_id, child_thread_id) WHERE
    child_thread_id IS NOT NULL AND state = 'waiting_thread'`. This still prevents concurrent
    duplicate attachment of the same child while leaving idle children available for future
    `send`/`resume` without replacing the index. Worker claim fencing and `user.tool_result`
    validation continue to accept only `builtin` and reject `subagent`/`custom`/`mcp`/`web` as
    before.
- **`usage_ledger` / agents**: no schema change. Per-thread usage is computed from
  `harness_model_attempts` (which already carries `thread_id`) and snapshotted on the thread row;
  agent roster pins live in existing `agent_versions.config`.
- **Migration behavior.** The migration is additive/expand-contract: existing threads get null
  spawn fields and existing events get `primary_visible = true`; old single-agent sessions remain
  unchanged. Legacy unresolved agent snapshots are not rewritten.

### 5. Thread read/response contract and primary/cross-post projection

- **Thread endpoints.** `GET /v1/sessions/{id}/threads` lists the primary first, then children in
  ascending `spawn_seq`, then id; pagination uses an opaque cursor over that position (replacing
  the id-order contract in ADR 0011 for threads). Get/list/archive render the official
  `SessionThread` fields only (status, agent snapshot without `multiagent`, timestamps, usage,
  stats, archived_at). Thread events list/stream return only rows owned by that thread
  (`session_events.thread_id = thread_id`); primary thread events/stream return the session/primary
  projection below.
- **Primary/session stream projection.** `GET /v1/sessions/{id}/events` and `/events/stream`, plus
  the primary thread's events/stream, return rows where `primary_visible = true` in `seq` order.
  For cross-posted child tool events, the primary projection adds `session_thread_id` to the
  payload; the child thread's own view returns the stored payload without that field (as required:
  "empty on the thread's own events"). The event keeps the same sequence and id on both views.
  Realtime SSE delivery and the ADR 0019 outbox dispatcher use the same `primary_visible` and
  subscription-target `thread_id` filtering as read queries: a live subscriber receives only rows
  visible to its threaded stream, and cross-posted tool events receive `session_thread_id` only in
  the primary projection (stored child payloads are not mutated), so live SSE and a later
  `GET /events` refresh observe identical payloads and sequence ids.
  `types[]` filtering and SSE framing operate on the projected event type; SSE preview frames
  remain thread-scoped (primary stream receives primary previews; child stream receives child
  previews). `?replay=1`/`Last-Event-ID` resume uses the same session sequence cursor. Routed
  child settle events (`user.tool_confirmation`, `user.tool_result`, `user.custom_tool_result`)
  are stored with `primary_visible = true` and carry the resolved `session_thread_id` (or the read
  projection fills it from `harness_tool_calls.thread_id`) in both the child and primary views, so
  child-thread/primary-stream reads and live SSE agree even when the client omitted the write-side
  field. Other child-directed `user.*` events (for example a targeted `user.interrupt`) remain
  `primary_visible = false` and appear only on the child stream.
- **Thread archive.** Archiving a child thread requires write, rejects archived sessions, and is
  idempotent. The first archive cancels any active child run under the session lock, settles the
  parent delegation call with an error result, wakes the parent when needed, emits
  `session.thread_status_terminated` on the child (cross-posted primary), sets status `terminated`
  and `archived_at`, and freezes duration stats. Archived threads remain readable through get/events
  but reject routed input events and are excluded from new work. Archiving the primary thread is
  rejected with `409 conflict_error`; session archive owns primary-thread teardown. Session archive,
  termination, or deletion cancels all active thread runs and emits terminal events for active
  children.

### 6. Scheduling, leases, fencing, status, recovery, and limits

- **Per-thread execution.** Every active turn is one `harness_runs` row for one thread, claimed
  with the existing batch claim/lease/epoch fencing. The harness runtime loads the claimed run's
  thread row and uses that thread's snapshot, status, stop reason, interrupts, and event projection
  instead of always using the primary thread. Commits remain fenced by lease owner/epoch and under
  the session row lock; a commit from a stale lease, archived thread, or cancelled run fails and
  the write is discarded.
- **Parent/child parking.** A parent run with one or more open tool calls commits the
  highest-priority wait state across them—`waiting_confirmation` > `waiting_custom_tool` >
  `waiting_worker` > `waiting_thread`—and releases its lease. `waiting_thread` applies only when
  at least one child delegation is open and no higher-priority wait exists. Settlement of any one
  call writes only that call's result and re-derives the remaining open calls in the same rule;
  the parent is woken to write the settlement, then re-parks if any call remains open. It becomes
  runnable and starts the next model inference only after every `harness_tool_calls` row from the
  turn is terminal, so it never runs a model step with an unsettled tool call. It does not hold a
  worker/process slot while waiting. Child runs are queued and runnable independently. Multiple
  children execute concurrently up to the concurrency limit; a child turn's model/tool steps use
  the shared session environment and session work item.
- **Thread vs session status.**
  - `session_threads.status` and `stop_reason` track each thread. Thread status transitions emit
    the official `session.thread_status_running/idle/rescheduled/terminated` events on the thread
    (cross-posted primary for children) in the same transaction as the status/run update.
  - Session aggregate status: `terminated` is terminal; otherwise `running` if any non-archived
    thread is running, `rescheduling` if none running and any rescheduling, otherwise `idle`.
    Session `stop_reason` is `requires_action` with the union of blocking event ids when any idle
    thread is parked on requires_action; otherwise it reflects the primary thread's stop reason
    (`end_turn`, `retries_exhausted`, or the existing workspace-budget extension). Child failure
    alone does not mark the session `retries_exhausted` if the parent continues and finishes.
  - Aggregate session status transitions emit `session.status_running/idle/terminated/
    rescheduled` on the primary thread only when the aggregate changes. Single-agent sessions
    continue to emit their existing `session.status_*` events and no extra `session.thread_status_*`
    events; multiagent sessions emit `session.thread_status_*` for primary and child threads as
    well.
  - Settle-only and idle-requires-action gates are evaluated for the target thread (based on its
    status/stop_reason) and for aggregate session idle states: while a target thread is idle with
    `requires_action`, only settle events/`user.interrupt` targeting it are accepted; while the
    session is idle with `requires_action`, non-settle events are rejected as today. `user.message`
    always targets the primary thread.
- **Worker tool dispatch and per-thread scheduling.** Built-in tool calls from any thread register
  `harness_tool_calls` with that thread id and share one session-level environment work item.
  `ma-worker` sees child `agent.tool_use` events on the session stream (cross-posted with
  `session_thread_id`), executes built-in tools in the shared session sandbox, and may echo
  `session_thread_id` on `user.tool_result` when the tool call event carried it; if it omits the
  field, the server still routes by tool call id. `ma-worker` must change its `SessionToolState`
  scheduler from the current session-wide scan: an unconfirmed `always_ask` call may block only
  later calls for the same `thread_id`, or the scheduler may skip unconfirmed calls and keep
  dispatching other ready calls. It must never head-of-line block another child thread or the
  primary thread; for example, while Child A's `always_ask` `bash` call awaits approval, Child B's
  `always_allow` `bash` call still executes and posts its result. Server worker-result validation
  checks the work id/claim generation plus that the tool call belongs to the routed target thread
  and is `builtin`/`dispatched`; the child harness then records the canonical `agent.tool_result`
  on the child thread. `delegate_to_agent`, web tools, custom tools, and MCP tools are never
  executed by workers. Existing lease reclaim/stop/reap and session-token scope rules are
  unchanged.
- **Environment work aggregate lifecycle.** The session-level environment work item is owned by
  the session aggregate, not by the primary thread or one turn. If the primary only plans and
  delegates, the first `builtin` call from any child thread creates or reuses the session work item;
  no prior primary builtin call is required. Stop/reap is allowed only when no non-archived thread
  is running or `waiting_worker` (or otherwise has a dispatched builtin call), so primary
  idle/end while a child is running/`waiting_worker`—or child idle while another thread still
  needs the work—never stops the work early. Work start, stop, reclaim, and teardown follow only
  the session aggregate lifecycle plus explicit session stop, archive, termination, or deletion
  events.
- **Cross-thread settle and permission routing.** The pinned write-side
  `BetaManagedAgentsUserToolConfirmationEventParams`,
  `BetaManagedAgentsUserToolResultEventParams`, and
  `BetaManagedAgentsUserCustomToolResultEventParams` omit `session_thread_id`, so official SDKs and
  unmodified workers cannot be required to send it. `ma-api` therefore accepts
  `session_thread_id` as optional (non-empty string or null/omitted) on those three settle events
  in addition to `user.interrupt`. Under the session lock the store resolves routing:
  - If a non-empty `session_thread_id` is supplied, verify that the target thread exists in this
    session, is not archived, and equals the open call's `harness_tool_calls.thread_id`: malformed
    values fail with `400 invalid_request_error`, a target missing from the workspace/session
    returns `404 not_found_error` without revealing existence, and an archived target or
    thread/state mismatch fails with `409 conflict_error`; it never falls back to another thread.
  - If `session_thread_id` is omitted or null, look up the owned call by
    `(workspace_id, session_id, tool_use_id/custom_tool_use_id)` in `harness_tool_calls`, verify
    the target thread exists and is not archived, the family/state matches, and the call is open,
    then route to that call's `thread_id`. Unknown, archived, wrong-family, or already-settled
    calls fail closed as today.
  - The persist/read path fills `session_thread_id` from `harness_tool_calls.thread_id` when a
    stored `user.*` settle event belongs to a child thread, so read-side projections expose the
    field the official `*Event` schemas define; event id/idempotency rules hold across the session
    log.
  - Routed child settle events are inserted with `primary_visible = true`, so the
    session/primary stream receives them with `session_thread_id`; `ma-worker` and unmodified
    official workers subscribe only to the session/primary stream, so child `always_ask`
    confirmations and worker results must be visible there or approved calls deadlock. The primary
    view forms the request→approval→settlement loop with cross-posted child `agent.tool_use`,
    `agent.mcp_tool_use` (ask), and `agent.custom_tool_use` events. Child-directed `user.*` events
    other than these three settle types (for example a targeted `user.interrupt`) stay
    `primary_visible = false`.
  `ma-worker` may echo `session_thread_id` when known as a strict-validation path, but omitted
  fields from unmodified official workers must work end-to-end. Signed-in clients remain limited
  to their existing credentials; session tokens can still post only
  `user.tool_result`/`user.custom_tool_result`, now with thread routing validation.
- **Recovery.** Existing crash/lease-expiry recovery runs per run. Parent parking recovery
  resolves each open subagent call from durable state: child idle `end_turn` with result → complete
  parent call with result; child still queued/running/rescheduling/requires_action → keep the
  parent parked and ensure the child run is runnable; child terminated/archived/missing or idle
  `retries_exhausted` → complete parent call with error. After any recovered settlement the parent
  re-derives all remaining open calls using the same wait-state priority and all-calls-terminal
  rule, so mixed worker/confirmation/custom/delegation turns recover without prematurely running
  the next model step. Parent lease loss never cancels children; child lease loss follows normal
  retry/recovery and eventually wakes the parent. Interrupted/stopped work and lease fencing
  prevent stale writers from completing a child or parent call twice.
- **Operational limits.** Official roster size is 1–20. Runtide adds typed configuration:
  `MA_MULTIAGENT_MAX_CONCURRENT_THREADS` (active unsettled child delegations per session, default
  8, bounded 1–25) and `MA_MULTIAGENT_MAX_THREADS_PER_SESSION` (total child threads per session,
  default 64, bounded 1–1000; archived children still count). Quota checks and thread insertion
  happen under the session row lock. Delegation input/result text is bounded to 64 KiB before
  persistence/projection. Existing per-step model attempt limits and loop guards apply per thread.
- **Usage and budget.** Each terminal model attempt (including compaction attempts) records usage
  in `harness_model_attempts` with its thread id and in the existing `usage_ledger` by attempt id.
  Child attempts add to both the child thread's cumulative usage and the session's aggregate usage;
  thread usage and timing stats are snapshotted on idle/transition (usage null before first idle,
  stats null before first transition; `startup_seconds` is 0 for child threads; archived duration
  freezes). Workspace monthly token-budget enforcement applies before every thread's model step;
  when exhausted, all active thread runs park/stop and the session remains paused at
  `budget_reached` using the existing session extension. Because the pinned thread-idle stop-reason
  enum lacks `budget_reached`, active child threads terminate rather than emitting a non-schema
  stop reason, and the parent delegation call settles with a budget error. No new session or
  agent monetary budget wire fields are added.

### 7. Event contract and strict wire shapes

All server-generated events use only the fields allowed by the pinned strict schemas:

| Event | Stream placement | Required/optional fields emitted |
| --- | --- | --- |
| `session.thread_created` | Primary/parent output stream | `type`, `id`, `processed_at`, `agent_name`, `session_thread_id` (no `parent_thread_id`/`content`) |
| `session.thread_status_running` | Owning thread; cross-posted primary for children | `type`, `id`, `processed_at`, `session_thread_id`, `agent_name` |
| `session.thread_status_idle` | Owning thread; cross-posted primary for children | above plus `stop_reason` (`end_turn`, `requires_action` with `event_ids`, or `retries_exhausted`) |
| `session.thread_status_rescheduled` | Owning thread; cross-posted primary for children | `type`, `id`, `processed_at`, `session_thread_id`, `agent_name` |
| `session.thread_status_terminated` | Owning thread; cross-posted primary for children | `type`, `id`, `processed_at`, `session_thread_id`, `agent_name` |
| `agent.thread_message_sent` | Sender's stream | `type`, `id`, `processed_at`, `content`, `to_session_thread_id`, `to_agent_name` omitted when target is primary |
| `agent.thread_message_received` | Target thread's input stream | `type`, `id`, `processed_at`, `content`, `from_session_thread_id`, `from_agent_name` omitted when sender is primary |
| Child `agent.tool_use` / `agent.mcp_tool_use` (ask) / `agent.custom_tool_use` | Child thread; cross-posted primary with `session_thread_id` added in primary projection | Official tool-use fields; primary view sets `session_thread_id`; child view omits it |
| Child `agent.tool_result` | Child thread; also visible on primary for worker replay/idempotency | Official tool-result fields (no extra fields) |
| Child routed `user.tool_confirmation` / `user.tool_result` / `user.custom_tool_result` | Child thread and primary/session stream (`primary_visible = true`); `session_thread_id` set to the child thread | Official settle-event fields plus `session_thread_id` (read projection fills it when omitted on write) |

Cross-post visibility rules (stored in `session_events.primary_visible` at insert):

- All primary-thread rows are visible on the primary/session stream.
- Child rows visible on the primary/session stream: `session.thread_status_*`, `agent.tool_use`
  (all built-in/web tool calls; required so session workers can observe and route child tool
  calls), `agent.tool_result` (so replayed worker streams see settled calls), `agent.mcp_tool_use`
  only when `evaluated_permission == "ask"`, `agent.custom_tool_use`, and routed child settle
  events `user.tool_confirmation`, `user.tool_result`, and `user.custom_tool_result` (required so
  workers and session-stream clients observe approval and settlement of child tool calls). Primary
  projection injects `session_thread_id` only for the tool-use types whose schema defines it;
  `thread_status_*` and `thread_created` already carry it, and routed settle events carry it in
  both views.
- Child rows not visible on the primary stream: `agent.message`, `agent.thinking`,
  `agent.mcp_tool_result`, `session.error`, spans, child-directed `user.*` events other than the
  three settle events (for example a targeted `user.interrupt`), and the child's own
  received/sent message copies. The primary stream shows parent-side message sent/received events,
  child status/tool/result events, and routed settle events. Whether child `session.error` or child
  MCP results should also be cross-posted is left as an open question for upstream clarification;
  this ADR keeps them on the child stream.
- Model context projection excludes `session.thread_status_*`, `session.thread_created`,
  `agent.thread_message_sent`, and spans from conversation history; for child threads it maps
  `agent.thread_message_received` to the user message input; for the primary thread it excludes
  `agent.thread_message_received` from model context because the delegation tool result already
  carries the child result. This keeps replay deterministic without duplicate result injection.
- Routed settle events (`user.tool_confirmation`, `user.tool_result`, `user.custom_tool_result`)
  for a child thread are stored with `primary_visible = true`, carry `session_thread_id` in both
  the child and primary views even when the request omitted it, and appear once on both streams
  with the same id and sequence. `ma-worker` and unmodified official workers subscribe only to the
  session/primary stream, so a child `always_ask` confirmation or worker `user.tool_result` must be
  visible there or the child call never settles; these events close the
  request→approval→settlement loop with cross-posted child `agent.tool_use`,
  `agent.mcp_tool_use` (ask), and `agent.custom_tool_use`. Other child-directed `user.*` events
  (for example a targeted `user.interrupt`) remain `primary_visible = false` and stay on the child
  stream only.
- The coordinator's `agent.tool_use(name: "delegate_to_agent")` is an ordinary primary-thread
  tool-use event. Official workers must be probed before Phase 3 (section 9): if any reports an
  error or stops work on an unknown tool-use name instead of ignoring it, that event is excluded
  from the worker-visible session stream (`primary_visible = false`, with primary model context
  reading it through thread-local projection) or replaced by an equivalent server-internal event
  the worker ignores, without inventing non-official wire fields.

### 8. Resources, isolation, and security boundaries

- **Shared session scope.** All threads in a session share the session's environment, worker
  sandbox/workdir, attached files, memory stores, GitHub repository resources, and vault
  credentials, matching the official one-session/one-sandbox model. Concurrent child tool calls
  can race on the shared filesystem; no per-thread file isolation is promised.
- **Per-thread agent scope.** Model, system prompt, tool configuration, permission policies, MCP
  servers, and skills come from the thread's immutable agent snapshot. Child threads cannot read
  another thread's history through model context (projection filters by thread id), cannot spawn
  further threads (no tool and store rejects non-primary parents), and cannot alter the roster.
- **Skills hydration boundary.** Because the filesystem is shared, `ma-worker` hydrates the union
  of custom skills declared by the session's coordinator and resolved roster definitions. A
  skill-name or version conflict across agents with different content fails closed at session
  admission/worker hydration rather than silently overwriting another thread's skill. This union
  hydration and conflict check are implemented by `ma-worker`; unmodified official
  Python/TypeScript/Go and `ant` workers hydrate only the top-level `session.agent.skills` until
  upstream supports multi-agent skills hydration. That is a known compatibility limitation, not a
  promise that official workers cover roster-wide skills, and it must not be recorded in
  current-behavior docs until the implementation lands (section 9).
- **Tool and MCP boundaries.** Child MCP calls use only the child snapshot's MCP servers and the
  session's vault credentials; credentials never enter events, sandboxes, or logs. Tool
  permissions remain fail-closed per child snapshot (`always_ask` child calls cross-post and park;
  denied/unknown tools return tool errors). The server owns all policy evaluation; drivers never
  supply policy.
- **Tenancy and fencing.** Every new/changed query is workspace-scoped under RLS; cross-workspace
  thread IDs, tool calls, and events return `404 not_found_error` (or `400` for malformed target
  values) without revealing existence. Event append, spawn, settle, archive, cancel, and status
  aggregation share the session row lock and use lease-epoch fencing, so a stale run cannot write
  after archive, cancellation, or lease loss. A worker session token remains scoped to its claimed
  session/work fence and cannot spawn or confirm threads.
- **Abuse bounds.** Roster size (20), concurrent child delegations, total child threads per
  session, message/result size (64 KiB), existing worker sandbox limits, model attempt caps, and
  loop guards bound fan-out and context growth. Spawn refuses fail-closed at quota with a tool
  error rather than queueing unbounded work.

### 9. Compatibility, docs, and acceptance

- No new wire fields or public endpoints are added; existing `session_thread_id` fields and thread
  events in the pinned OpenAPI snapshot become functional. Because official write-side
  `*EventParams` omit `session_thread_id` for settle events, strict SDK tests must prove official
  clients can post child settle events without sending it and Runtide still routes and fills the
  read-side field; server-generated events retain strict deserialization shapes for every new
  event and routed settle event.
- Legacy agent versions with unresolved roster entries and existing sessions fail closed at
  session creation/execution with a typed `400 invalid_request_error`; no silent partial
  multiagent execution. Single-agent sessions keep their current event stream shape.
- Before Phase 2 begins (and as a gate before Phase 3 worker dispatch), extend `compat/worker/`
  smokes for official Python/TypeScript/Go `EnvironmentWorker` and `ant` to observe unknown
  `agent.tool_use.name` values, at least `delegate_to_agent` and `web_search`, and record whether
  each ignores, reports a tool error, or stops work. Silent ignore is compatible with the primary
  projection; if any reports/errors/stops, apply the Section 7 fallback (`primary_visible = false`
  or equivalent server-internal event) before child worker dispatch is enabled.
- When implementation lands, update `docs/compatibility.md` (agent/session multiagent, thread
  endpoints/order, cross-thread settle routing including omitted `session_thread_id`, native@1
  `subagents`, and the `ma-worker` vs unmodified-official-worker skills hydration boundary),
  `docs/architecture.md` (thread and harness model), and `docs/roadmap.md` (as implementation
  removes planned items); ADRs describe the contract, not current-behavior docs. Do not update
  current-behavior docs for these planned behaviors before implementation lands.
- Required acceptance coverage:
  - Agent create/update roster validation, version pinning, `self` resolution, distinct/self
    rules, archived/missing/nested rejection, sorted `FOR KEY SHARE`/`FOR UPDATE` roster locking
    under concurrent cross-referencing updates (no `40P01` deadlocks), `self` freeze on omitted
    `multiagent`, resolved Agent/Session responses, and legacy fail-closed.
  - Session creation full-definition snapshot, shared-harness/capability admission, RLS
    cross-workspace 404s, and fail-closed ACP/non-capable harness rejection.
  - End-to-end coordinator → delegate tool → child thread/run → child model/tool execution →
    result message/tool result → parent continuation with a mock provider and worker; multiple
    concurrent delegations; child `always_ask` confirmation, custom tool, and MCP ask routing with
    both explicit and omitted `session_thread_id`; child `always_ask` `bash` receiving
    `user.tool_confirmation(allow)` from the session/primary stream in `ma-worker`/official
    Worker, executing, and returning `user.tool_result` visible on the primary stream; official
    worker smoke where `user.tool_result` omits `session_thread_id`; coordinator mixed-call turns
    (`delegate_to_agent` + `bash`/web/MCP/custom/`always_ask`) deriving wait-state priority and
    resuming only after all calls are terminal; failed spawn commit leaving no orphan
    `session_threads`/`harness_runs`; Child A `always_ask` `bash` blocked while Child B
    `always_allow` `bash` completes; first child `builtin` call creating/reusing session work and
    no early stop while another thread still needs it.
  - Event visibility/projection tests: primary/session stream vs child stream, exact strict
    payload fields, cross-posted `session_thread_id`, live SSE/outbox vs `GET /events` filtering
    and payload parity, read projection auto-filling `session_thread_id` on routed settle events,
    `primary_visible = true` with primary-stream `session_thread_id` for routed child
    `user.tool_confirmation`/`user.tool_result`/`user.custom_tool_result`, child-directed
    `user.interrupt` remaining `primary_visible = false` and excluded from the primary stream,
    thread list ordering/pagination, SSE resume, no duplicate rows.
  - Scheduling/recovery tests: independent child leases, parent mixed-call park/wake and
    re-derivation, crash/lease expiry at each stage, stale-commit fencing, quotas, broadcast vs
    targeted interrupt, targeted primary interrupt cascading only current-turn unsettled children
    while primary lease loss keeps them running, child archive/session archive idempotency,
    archived-thread input rejection.
  - Usage/stats/status aggregation tests: null-before-first-transition, per-thread usage,
    session-aggregate usage/status, budget exhaustion behavior, skills union/conflict by
    `ma-worker`, and the unmodified official-worker top-level-only skills limitation documented.
  - Official worker compatibility probe for unknown `agent.tool_use.name` (`delegate_to_agent`,
    `web_search`) and, if needed, the fallback visibility/event behavior.
- Implementation is split into reviewable phases; this ADR does not claim any phase is
  implemented:

  1. **Roster/API phase:** structural validation, DB resolution/pinning in agent create/update
     with deterministic lock order, resolved Agent rendering, session snapshot
     resolution/full definitions, capability/harness admission, legacy fail-closed, and
     contract/unit tests (execution still fail-closed until later phases).
  2. **Data/event phase:** migration (`session_threads`, `session_events`, `harness_runs`,
     `harness_tool_calls`), thread list ordering/archive semantics, primary visibility/cross-post
     projection for reads and live SSE/outbox, optional `session_thread_id` acceptance/routing and
     read-path auto-fill, worker `session_thread_id` echo (optional), official worker unknown
     tool-use compatibility probe, and read-path tests.
  3. **Native runtime phase:** per-thread run context/status/aggregation, reserved delegation tool,
     mixed-call spawn/wait/complete/failure flow with atomic spawn commits, independent child run
     leases, worker `SessionToolState` per-thread scheduling, environment work aggregate lifecycle,
     worker dispatch from child threads, interrupt/archive/cancel/recovery, and integration tests.
  4. **Hardening phase:** quotas/config, cross-thread permission/custom/MCP flows, skills union
     hydration in `ma-worker`, usage/stats/budget accounting, SSE/replay/ordering edge cases,
     official SDK/worker compatibility smokes, and documentation updates.

### 10. Out of scope and future work

- Nested coordinators (depth > 1), inline/dynamic roster definitions, roster edits mid-session
  (including the newer upstream `multiagent_20261001` shape), follow-up/multi-turn messages to an
  already-idle child thread, and agent-to-agent peer messaging outside coordinator delegation.
- Cross-workspace roster/thread references, per-thread environments/sandboxes/workspaces,
  per-thread vaults or model credentials, and exposing a public create-thread/send-message route.
- Multiagent execution on ACP, other pluggable drivers, or Lane B in-sandbox harnesses; mixed
  harness rosters.
- Per-session monetary budgets or thread-level budget wire fields not present in the pinned spec.

## Consequences

- Runtide can execute the official coordinator topology on `native@1` while preserving ADR 0001's
  server-owned loop, single-writer event log, workspace isolation, worker protocol, and lease
  fencing; ACP and other drivers remain fail-closed.
- Multiagent sessions gain durable per-thread execution, official thread events/status/usage,
  primary-stream visibility of child activity, and cross-thread permission/tool routing. Session
  and thread status aggregation, worker event routing, and harness runtime thread context become
  more complex and require careful transaction locking and tests.
- Existing unresolved `multiagent` snapshots keep failing closed rather than executing
  ambiguously. Official workers do not have to add a `session_thread_id` field to settle events:
  Runtide resolves child calls from tool call ids, projects routed child settle events to the
  primary stream (`primary_visible = true` with `session_thread_id`) so workers subscribed to the
  session stream receive confirmations and results, and fills the field in read projections while
  echoing it remains an optional strict-validation path. `ma-worker` must additionally fix
  per-thread scheduling so unapproved `ask` calls cannot block other threads, and unmodified
  official workers hydrate only top-level session skills rather than the roster union.
- Shared session sandbox/resources mean child agents can affect each other's files and memory;
  concurrency caps, per-session total thread caps, budgets, and loop guards bound abuse, but
  operators should expect higher model concurrency and worker load for coordinator sessions.
- Several upstream details remain open (delegation tool naming, exact non-permission cross-post
  rules, child error visibility, budget stop-reason mapping, primary thread archive, and the newer
  `multiagent_20261001` variant); this ADR records Runtide's fail-closed choices and leaves
  adaptation to a future spec-pin update.

## Rejected alternatives

- **Add only a `subagents` boolean / provider-native subagent loop.** Official workers would not
  execute child built-in tools in the session sandbox, Runtide would not own thread lifecycles,
  events, persistence, recovery, or quotas, and multiagent sessions would still violate the
  pinned API shapes or silently ignore the roster.
- **Run children in-process inside one coordinator harness run/lease (single-run model).** Simpler
  to mirror reference decorators, but blocks the parent step on child turns, ties child lifetime to
  one server process/lease, prevents independent multi-replica scheduling/recovery, and conflicts
  with ADR 0004's per-thread execution and worker dispatch model.
- **Use one lease/run spanning all threads.** Would allow a single stale owner to write across
  threads and make per-thread cancellation/archive, recovery, and concurrency accounting
  ambiguous; per-thread runs preserve fencing.
- **Expose a public create-thread / send-thread API.** Not in the official contract; clients
  orchestrate through the coordinator model, while clients can inspect/stream/archive threads and
  route settle events.
- **Resolve roster agents from the mutable agent registry at spawn time or allow dynamic rosters.**
  Breaks immutability and makes a session's behavior change under it; the session snapshot is the
  sole authority.
- **Duplicate cross-posted event rows or add private fields to public payloads.** Doubles the
  append-only log, creates event-id/idempotency conflicts, and violates strict
  `additionalProperties: false` schemas; read-time projection from one stored row preserves both
  views.
- **Support depth > 1 or unbounded fan-out immediately.** Nested coordinators multiply cost and
  deadlock/cancellation paths, and unbounded child spawns exhaust server/worker/model capacity;
  fail-closed depth 1 and explicit caps are required first.
- **Give each child its own sandbox/workspace.** Contradicts the official one-session/one-sandbox
  model and would require separate worker claims/hydration and filesystem semantics for no
  contract benefit.
- **Implement multiagent on ACP/other drivers now or keep a hidden second execution plane.** Those
  drivers own their internal loops and cannot honor Runtide worker tool dispatch/permission
  semantics; scope stays fail-closed on `native@1` until a separate ADR defines their contract.
