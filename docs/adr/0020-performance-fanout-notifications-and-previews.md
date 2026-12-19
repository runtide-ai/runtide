# ADR 0020: Shared SSE fan-out, routed notifications, and local previews

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0004](0004-events-and-state.md), [ADR 0011](0011-session-version-and-event-extensions.md), [ADR 0019](0019-event-log-outbox-and-cursor.md)

## Context

In one server process, each SSE subscriber independently queried
`session_events` after every Postgres `session_events` notification and
serialized its own canonical frames. Model token previews also emitted a
Postgres `NOTIFY` per delta so other replicas could forward the same preview.
Harness schedulers subscribed to one global session notification stream, woke
every slot on every session change, and ran expired-worker recovery from the
idle claim path. These paths put avoidable database and wake-up load on the
control plane as active-session concurrency grows.

Canonical events remain the durable replay authority per ADR 0019. Preview
frames are ephemeral and best-effort. The performance work must not change
canonical event IDs, sequence ordering, SSE resume semantics, or job fencing.

## Decision

### Canonical session SSE fan-out

- Each server process keeps one active fan-out pump per session that has SSE
  subscribers. The pump queries `list_session_events_after` once per change,
  serializes each canonical frame once, and broadcasts immutable `Bytes`
  frames to all local subscribers.
- Subscribers still perform an authoritative `session_events` replay on initial
  connect, reconnect, broadcast lag, or a detected sequence gap. No durable
  state is moved out of Postgres.
- The final content of a session is always delivered through canonical events;
  fan-out is an optimization for steady-state subscribers.

### Preview delivery

- `event_start`/`event_delta` preview frames are local to the server process
  that publishes them. They are lossy and may be dropped by slow subscribers or
  during fan-out lag.
- Preview publication never writes to Postgres or calls `pg_notify`. A client
  connected to another replica receives canonical events when the event is
  committed; it does not rely on cross-replica preview delivery.
- Canonical session notifications carry `workspace_id` and `session_id`.
  Legacy plain-session-id payloads remain readable and simply omit the
  workspace scope.

### Harness scheduling and recovery

- Harness is woken by a routed workspace queue fed by session notifications;
  a notification dispatches work to one available slot instead of waking every
  slot in every server process.
- Expired-worker recovery is a bounded periodic reaper rather than a side
  effect of every empty `run_once` claim. The scheduler fallback poll remains
  authoritative when notifications are unavailable.

### Event-log writes

- New canonical events and their outbox rows are inserted in batched statements
  per transaction while preserving the session row lock, sequence assignment,
  dedupe, and outbox atomicity.
- The workspace/session/sequence indexes support RLS-scoped replay queries.
  Retention and partitioning remain deployment-scale work tracked separately.

## Consequences

- A session with N local SSE subscribers performs one steady-state query and
  one frame serialization per canonical event instead of N.
- Cross-replica preview delivery is intentionally absent; clients that need
  live token deltas should stay on the owning replica or wait for canonical
  events. This is a documented policy change for the ephemeral preview path.
- A lost notification or fan-out lag increases fallback polling/replay latency
  but never loses canonical events.
- Harness slots are not all woken by unrelated sessions; maximum recovery
  latency for an expired worker is bounded by the reaper and fallback intervals.
- Load validation must publish a benchmark matrix and include multi-replica
  reconnect/failure cases before claiming a target active-session capacity.

## Rejected alternatives

- **Share canonical frames without replay fallback.** Would make ordering and
  reconnect correctness depend on in-memory fan-out state and break after a
  process restart or sequence gap.
- **Keep per-delta Postgres `NOTIFY` for previews.** Keeps database write
  amplification proportional to token rate and is unnecessary for a lossy
  preview stream.
- **Make previews durable cross-replica events.** Duplicates canonical event
  history, changes the wire volume, and defeats the lossy preview contract.
- **Wake every harness slot on every session notification.** Causes quadratic
  wake amplification with replica and slot counts.
