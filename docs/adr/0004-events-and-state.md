# ADR 0004: Events, session state, and work lifecycle

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0003](0003-tenancy-and-auth.md)
- **Amended by**: [ADR 0009](0009-provisioning-and-clarifications.md) (SSE resume extension contract), [ADR 0019](0019-event-log-outbox-and-cursor.md) (canonical event log, outbox, versioning, cursor boundary), [ADR 0047](0047-outcome-evaluation-loop.md) (outcome evaluation spans, server feedback `user.message`, and `outcome_evaluations` projection), [ADR 0048](0048-session-deleted-event-and-stream-termination.md) (`session.deleted` sentinel and terminal SSE close on session and thread streams)

## Context

Semantics for ordering, idempotency, event ownership, state transitions, and lease fencing are the
core correctness contract of the service. They are visible to clients and workers, so they must be
fixed before endpoint implementation.

## Decision

### Event log

- `session_events` is append-only and the single source of truth for conversation state. `seq` is
  per-session monotonic and allocated inside the same transaction that appends the event; event IDs
  are unique and prefixed.
- Sending a batch validates every event before appending; a rejected event rejects the batch with
  `400 invalid_request_error` and no partial write. Duplicate event IDs (or retried
  `Idempotency-Key`) return the original acceptance without appending.
- The server is the single writer of `agent.*`, `session.status_*`, `session.error`, and span
  lifecycle events. A worker holding a session token may only append tool-result events
  (`user.tool_result`, `user.custom_tool_result`) for tool calls in the claimed session.
- Session `revision` increments on state, resource, and metadata mutations. Claim and settlement
  checks compare the revision in the same transaction as the append (CAS).

### Sendable events and session state

- Accepted client events: `user.message`, `user.interrupt`, `user.tool_confirmation`,
  `user.tool_result`, `user.custom_tool_result`, `user.define_outcome`, `system.message`.
  Everything else returns `400 invalid_request_error`.
- Session status follows `ma-domain::SessionStatus` (`rescheduling`, `running`, `idle`,
  `terminated`).
- While a session is idle with `stop_reason` `requires_action` or `budget_reached`, only settle
  events (`user.tool_confirmation`, `user.tool_result`, `user.custom_tool_result`,
  `user.interrupt`) are accepted; `user.message` returns `400`. `requires_action` outranks
  `budget_reached`.
- A `user.message` sent while running is a steer: it is appended and consumed at the next
  model/tool boundary of the current turn, not queued for a new turn. `user.interrupt` cancels the
  running turn, optionally for one thread.
- Thread events share the same log; thread reads filter by `thread_id`. One thread has at most one
  active execution at a time.

### SSE

- `GET /sessions/{id}/events/stream` and the thread stream deliver only events emitted after the
  stream opens, framed exactly as the official SDK parsers expect (verified by SDK tests). Event
  `id` is the event `seq`.
- Multiple subscribers are supported; a slow subscriber is disconnected after a bounded buffer and
  can reconnect with the resume extension. Resume via `Last-Event-ID` / `?replay=1` is an
  extension documented in `docs/compatibility.md` and is disabled by default.
- Multi-instance fan-out uses Postgres `LISTEN/NOTIFY` keyed by session with a bounded polling
  fallback by `seq`; the database, not process memory, is authoritative.

### Environment work lifecycle

- Work states and transitions are `ma-domain::WorkState`: `queued`, `starting`, `active`,
  `stopping`, `stopped`. `starting` and `active` may return to `queued` on lease reclaim.
- Claim selects queued items (or items whose lease expired) with `FOR UPDATE SKIP LOCKED`, records
  the worker identity and lease expiry, and returns the work secret exactly once. Reclaim rotates
  the secret and fences the previous owner.
- `ack` acknowledges the claim; `heartbeat` renews the lease; a stale heartbeat or stale event
  write returns `412 Precondition Failed`; `stop` moves an active item to `stopping` and the worker
  finishes cleanup. `stopping` items are never reclaimed by another worker; if cleanup does not
  finish within the 300s grace period, the server finalizes the item to `stopped`.
- Durable enqueue: a session that receives actionable input while idle (or is created with initial
  input) is enqueued only when it has no active work item. The enqueue commits in the same
  transaction as the input event.

## Consequences

- Event writes, state transitions, and enqueue decisions share transactions; no path writes an
  event without updating the owning session atomically.
- Worker and server expectations are unambiguous: the worker never produces assistant messages or
  status events.
- Tests must cover ordering, idempotent retries, settle-only rejection, reclaim fencing, and SSE
  reconnect.

## Rejected alternatives

- **Worker as co-writer of lifecycle events.** Two writers for `agent.*` make replay and fencing
  ambiguous; rejected.
- **In-memory event bus as source of truth.** Breaks multi-instance and restart recovery; the
  database log is authoritative.
- **Silently queuing `user.message` during a settle-only state.** Violates the hosted contract and
  hides client mistakes.
