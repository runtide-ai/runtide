# ADR 0039: Native Compaction Checkpoints and Embedded Local Runner

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0004](0004-events-and-state.md), [ADR 0019](0019-event-log-outbox-and-cursor.md), [ADR 0032](0032-tier2-compatibility-and-upstream-drift.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0037](0037-standard-zed-acp-v1-driver.md)

## Context

Long-running `native@1` sessions eventually exceed the model context window. The harness already
fits output tokens against provider-reported usage and projects oversized tool results with
bounded truncation, but it does not yet summarize older turns. Compaction must preserve
Runtide's append-only `session_events` log: canonical history rows are never rewritten or deleted,
and every provider request must remain reconstructable from the event log plus replay state.

The official Anthropic wire contract already defines one session event for this transition:
`agent.thread_context_compacted` with exactly `type`, `id`, and `processed_at`. The event union is
strict (`additionalProperties: false`), so internal summary text cannot be exposed on the public
event shape without changing the pinned contract and breaking strict SDK deserializers.

Separately, embedding a lightweight Rust agent loop for local tools and examples should not pull
Postgres, `axum`, `ma-server`, or heavy default features into the harness crate.

## Decision

### Compaction persistence contract (option 1: canonical event type)

1. **Checkpoint event.** Compaction appends one `session_events` row with type
   `agent.thread_context_compacted` and an official envelope (`type`, `id`, `processed_at`). The
   stored payload additionally carries internal-only checkpoint fields: `summary` (the structured
   Markdown summary), `boundary_seq` (the last canonical event sequence covered by the summary),
   `boundary_event_id` (that event's id, when present), `tokens_before` (estimated prompt tokens
   before compaction), and `trigger` (`threshold` or `context_overflow`). Later checkpoints append
   new rows; older rows and all summarized events remain immutable.
2. **No schema change.** Compaction persists in existing `session_events`; no table, column, or
   migration is added. Tenant isolation is unchanged because `session_events` already carries
   `workspace_id`, RLS policies, and session fencing. The existing event outbox continues to emit
   notifications for every appended event.
3. **Projection boundary.** `context.rs` finds the latest valid checkpoint for the thread, starts
   after its `boundary_seq`, injects the summary as a leading user message (so mid-turn
   compaction still starts the provider conversation on a user turn), and projects later events
   normally. Truncation boundaries are chosen only at complete turn boundaries: model
   request spans are balanced and every tool call in the summarized prefix has its canonical result
   in that prefix, so `span.model_request_start`/`span.model_request_end` spans and
   `agent.tool_use`/result pairs stay 1:1 in the projected suffix. Provider-reported usage anchors
   from spans that started before the checkpoint was applied are ignored, because their token
   counts include the now-summarized prefix; budgeting resumes from local estimates until a new
   post-checkpoint model request reports usage.
4. **Public wire compatibility.** The event appears in the official session event list, SSE stream,
   and thread event stream with only the official `type`, `id`, and `processed_at` fields. Server
   rendering and SSE frame serialization strip the internal checkpoint fields. Clients therefore
   deserialize the pinned `BetaManagedAgentsAgentThreadContextCompactedEvent` in every official SDK
   with no SDK changes and no unknown fields. `types[]` filtering accepts the official type.
   Clients cannot post this event: `parse_event_params` continues to accept only sendable
   user/system events, and the required checkpoint fields are server-generated.
5. **Compaction call accounting.** Each successful compaction operation is recorded as a terminal
   `harness_model_attempts` row (`state = 'completed'`, `start_event_id` set to the checkpoint
   event id) committed atomically with the checkpoint event. When a long prefix is summarized in
   multiple window-bounded transcript chunks, token usage from all chunks is aggregated into that
   single completed attempt row. The existing `commit_harness` path therefore records the
   compaction usage in `usage_ledger` under the attempt id. Compaction calls do not emit
   `span.model_request_*` events, so they never pollute conversation projection or the usage anchor
   used for output budgeting. In-memory local hosts mirror this accounting in their own usage
   ledger.
6. **Triggering and guardrails.** Before each step's projection, `output-budget` decides whether
   the prompt crosses the compaction threshold (80% of the known/overridden context window). A
   provider `ContextOverflow` failure triggers one compaction fallback for that step. A step
   performs at most one compaction operation; if the compacted request still overflows, the step
   terminates gracefully with a context-overflow failure. Threshold compaction is an optimization:
   if summarization fails while the uncompacted request still fits, the step proceeds with the
   uncompacted request instead of terminating the session; an overflow recovery that cannot
   compact fails closed. Summarization input strips prior thinking blocks, truncates old tool
   result text to ~2 KiB, escapes boundary tags, and requests a structured Markdown summary
   (`Goal`, `Constraints & Preferences`, `Progress`, `Key Decisions`, `Next Steps`). The
   summarization request is fitted to the context window: the output cap adapts to known windows
   and long transcripts are split into sequentially summarized chunks that carry the prior summary
   forward. A compaction summary that ends incomplete (`length` finish) or is empty is rejected.
   Compaction never rewrites canonical events.

### Embedded local runner feature boundary

`ma-harness` adds an optional `local-runner` feature (not in default features). It is pure Rust
on the existing `tokio`/`async-trait`/`futures-util` dependencies and adds no dependency edge
toward `ma-server`, `ma-store`, `axum`, or Postgres. `--no-default-features --features
local-runner` compiles without `mcp` or `acp`. The module provides:

- `InMemoryHost`: an in-memory `HarnessHost` with an append-only `Vec<StoredEvent>` log, preview
  broadcast channel, cancellation token, attempt replay state, and an in-memory usage ledger.
- `ToolExecutor`: `async fn execute(&self, call: &ToolCallOutput) -> ToolExecutionResult`.
- `AgentRunner`: a complete multi-step loop driving `NativeHarnessDriver::execute_step`,
  evaluating calls against the authoritative `ToolCatalog`, invoking a confirmation handler for
  `always_ask` calls (fail-closed deny when absent), executing allowed tools, appending canonical
  events, and looping until `end_turn`, interruption, failure, or a step cap.
- Three official examples (`pi_like_local`, `durable_replay`, `hitl_confirmation`) declared with
  `required-features = ["local-runner"]`.

## Consequences

- Compaction is durable and crash-safe: a restarted server rebuilds the effective context from
  the latest checkpoint plus later events; a new compaction builds on the previous summary.
- No migration coordination is required for compaction in this track, and old sessions simply have
  no checkpoint events.
- Public event consumers receive an official event type with a valid envelope; internal summary
  text stays server-side and is not exposed through `/v1/sessions/events` or SSE, including replay
  and thread streams.
- The compaction call's model attempt is visible in harness attempt telemetry and usage reports,
  while conversation model spans remain one-to-one with conversation turns.
- Local embedding stays lightweight; examples and local tests can run without a database or HTTP
  server.

## Rejected alternatives

- **Separate compaction checkpoint table (option 2):** requires a new migration, a new RLS policy,
  and a second source of truth that must be orderable with `session_events`. Option 1 uses the
  existing ordered, fenced, immutable log and needs no schema change.
- **Custom internal-only event type hidden from the public stream:** would prevent SDKs and
  operators from observing the official `agent.thread_context_compacted` event and would diverge
  from the pinned wire contract.
- **Expose `summary` and checkpoint metadata on the public event:** violates
  `additionalProperties: false` in the pinned OpenAPI schema and can break strict SDK
  deserializers.
- **Emit ordinary `span.model_request_*` events for the compaction call:** would project a
  synthetic conversation turn and make the summarization prompt's usage the conversation's output
  budget anchor.
- **Rewrite or delete summarized `session_events` rows:** violates event-log immutability, breaks
  replay/idempotency, and breaches audit expectations.
