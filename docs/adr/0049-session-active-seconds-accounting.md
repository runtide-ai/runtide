# ADR 0049: Session active-seconds accounting

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0004](0004-events-and-state.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [`docs/compatibility.md`](../compatibility.md), [`docs/architecture.md`](../architecture.md)

## Context

The pinned Managed Agents `Session.stats` schema defines `active_seconds` as cumulative time a
session spent in `running` status, excluding idle and waiting periods. Runtide rendered
`stats.active_seconds` as a constant `0.0` even though multiagent thread stats already
track per-thread active intervals. Session status is written from harness aggregate finalization,
public `set_session_status`, and child-thread archive recomputation, so accountings must stay
atomic under the session row lock and align with thread settlement clocks.

## Decision

### Schema

1. Migration `0050_session_active_seconds.sql` adds nullable `active_since timestamptz` and
   `active_seconds double precision NOT NULL DEFAULT 0` to `sessions`. Existing rows keep the
   default `0`; historical sessions are not backfilled. Existing constraints and workspace RLS are
   unchanged.
2. `SessionRow` and `SESSION_COLUMNS` expose both columns. They are internal persistence fields and
   do not change the session wire shape.

### Status transitions and settlement

3. Every session status write uses one atomic SQL `UPDATE` with CASE expressions evaluated against
   the locked row: when old `status = 'running'` and the new status is not `running`, add
   `now - active_since` seconds clamped to `>= 0` to `active_seconds` and clear `active_since`;
   when transitioning from any non-running status to `running`, set `active_since = now`; a
   running-to-running no-op preserves `active_since`. Negative base values and future/stale
   `active_since` intervals clamp to zero.
4. Harness aggregate finalization settles with the same `now` clock used for thread updates in the
   same transaction; `set_session_status` and child-thread archive recomputation use a single
   transition clock as well.
5. Only `running` counts. `idle` (including `requires_action` stop reasons), `rescheduling`, and
   `terminated` intervals are excluded. Multiagent sessions follow the aggregate session status
   union of non-archived threads; elapsed time is never computed by summing per-thread active
   seconds.

### Archive, termination, and rendering

6. Archiving a session marks `archived_at` and closes a live running interval at the archive
   timestamp without changing `status`, keeping existing archive semantics; repeated archives add
   no time. Termination freezes the accumulated value and clears the running interval. Deletion
   needs no settlement because the row is removed.
7. Rendering returns `stats.active_seconds = max(active_seconds + live_delta, 0)` where
   `live_delta` is `min(now, archived_at) - active_since` only while `status = 'running'`.
   `duration_seconds` semantics are unchanged (creation to `archived_at` once archived, otherwise
   now). No event, public field, or wire shape is added.

## Consequences

- Session stats report real running-only time across turns, multiagent coordination, archive, and
  termination, with historical sessions reading `0.0`.
- Clock skew or malformed stored intervals clamp to non-negative values in both settlement and
  rendering rather than producing negative stats.
- Existing status writers must go through the shared transition helper so the CASE settlement is
  not bypassed; direct SQL writes in tests remain possible but are not production paths.

## Rejected alternatives

- **Summing per-thread active seconds for multiagent sessions.** Overcounts overlapping coordinator
  and child work and diverges from session-level status semantics.
- **Reconstructing active time from session events on read.** Adds read-path cost, requires event
  pairing for every transition, and cannot be clamped or settled atomically with status writes.
- **Backfilling historical sessions from creation/archive timestamps.** Inflates active time with
  unknown idle periods and would misstate pre-existing data.
