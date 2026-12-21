# ADR 0019: Event log source of truth, outbox, versions, and cursor boundary

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0002](0002-wire-contract-and-conventions.md), [ADR 0004](0004-events-and-state.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0017](0017-data-lifecycle-retention-and-backup.md)
- **Amended by**: [ADR 0020](0020-performance-fanout-notifications-and-previews.md) (shared per-session SSE fan-out and preview delivery policy), [ADR 0048](0048-session-deleted-event-and-stream-termination.md) (`session.deleted` sentinel stored beside `session_events` and excluded from the outbox)

## Context

Session events drive replay, SSE, harness recovery, idempotency, and audit. Postgres is already the
canonical event store, with per-session monotonic `seq` and public event IDs. High-concurrency
fan-out and external consumers need a durable delivery mechanism without making a message broker
or backend-specific offsets part of the public contract.

## Decision

### Canonical event log

- PostgreSQL `session_events` remains the sole durable source of truth for session events.
- Each event keeps an opaque prefixed event ID, `workspace_id`, `session_id`, optional thread ID,
  per-session strictly monotonic `seq`, event type, JSON payload, and timestamp.
- `UNIQUE (session_id, seq)` and `UNIQUE (session_id, id)` remain invariants. Sequence assignment
  stays transactional under the session row lock; no global database sequence controls order.
- Internal event metadata may add `schema_version` and an optional `provider_event_id` (for
  provider-specific dedupe/correlation). Provider metadata does not replace the public event ID and
  must not change existing Anthropic wire payload shapes without a compatibility note.
- `schema_version` starts at 1 for new rows; readers continue accepting rows without it as version 1.
  Schema changes are additive/versioned and old events remain replayable.

### Transactional outbox and fan-out

- State-changing transactions that need asynchronous distribution write an outbox row in the same
  Postgres transaction as the canonical event/state mutation.
- Outbox delivery is at-least-once; consumers deduplicate using event IDs/seq and are idempotent.
  The outbox is a delivery/fan-out mechanism, not an alternative source of truth.
- Postgres `LISTEN/NOTIFY` may remain a low-latency wakeup path; correctness and replay always use
  the canonical event log. Optional NATS/Kafka/other transports can consume the outbox later behind
  an internal interface.
- Outbox workers use fenced/bounded claim semantics (matching work/harness patterns) and record
  failures without blocking event commit.

### Public cursor boundary

- Existing session/thread SSE resume semantics (`Last-Event-ID` and `?replay=1` with session event
  `seq`) remain supported for compatibility.
- Public APIs expose only the platform's event ID and cursor contract. They never expose
  PostgreSQL WAL/LSN, internal row IDs, NATS/JetStream sequence numbers, or Kafka offsets.
- A future opaque cursor may be added additively as a new version/parameter; backend migration
  must preserve existing event IDs and `seq` replay for supported history.

## Consequences

- Adding an external broker later is a delivery-layer change, not a rewrite of canonical history.
- Outbox introduces write amplification and cleanup/retention work for outbox rows; delivery is
  explicitly at-least-once.
- Event-schema evolution must remain additive and version-aware; tests cover version 1 readers and
  replay from old rows.
- Current stream/fan-out code can be optimized behind the canonical event and outbox boundaries
  without changing Anthropic-compatible event semantics.

## Rejected alternatives

- **Message broker as source of truth.** Makes replay, audit, and backend migration depend on broker
  retention/offset semantics.
- **Exposing Kafka/NATS/Postgres offsets as cursors.** Locks clients to one backend and prevents
  transport migration.
- **Publishing after commit only.** Loses events on process crash between commit and publish; the
  transactional outbox closes that gap.
