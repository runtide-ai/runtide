# ADR 0021: Work-queue hot-path fencing and indexes

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0001](0001-official-worker-compatibility.md), [ADR 0008](0008-auth-context-and-workspace-selection.md), [ADR 0019](0019-event-log-outbox-and-cursor.md), [ADR 0020](0020-performance-fanout-notifications-and-previews.md)
- **Amended by**: [ADR 0038](0038-store-indexes-fk-cleanup-and-read-path-relief.md) (expired-stopping cleanup moved to a background reaper; workspace-limits cache)

## Context

Session-token event appends, worker poll/claim, heartbeat, stop, and session-work guards all touch
`environment_work` and session token state. The hot paths took a `FOR UPDATE` row lock for every
session-token write, performed several sequential queries/transactions per poll or heartbeat, and
used an OR/expression ordering that existing indexes did not cover. These costs serialized work
queue traffic and amplified database roundtrips before machine resources saturated.

## Decision

- Session fence validation takes a shared row lock (`FOR SHARE`) on `environment_work` and checks
  state, claim generation, token revocation, session archive/termination status, and data
  association in one joined query. Concurrent token-fenced writes on the same claim proceed while
  claim rotation and stop still serialize against the lock.
- Poll/claim combines worker recording, claim selection (`FOR UPDATE SKIP LOCKED`), token
  revocation, and a fresh session token into one bounded SQL statement. Heartbeat, stop, ack, and
  session-work guards verify fence/state/token conditions inside their locked row or conditional
  update rather than separate roundtrips. Expired-stopping cleanup performs environment activity
  and zero-row cleanup in one statement.
- Migration 0017 adds partial indexes for claim ordering, stopping-grace cleanup, and open
  session-work guards. Claim generation, token revocation, lease expiry, and command idempotency
  semantics are unchanged.

## Consequences

- Multiple token-fenced event writes can share the work row lock; claim rotation/stop still strictly
  fence stale generations and tokens.
- Empty polls and heartbeats perform fewer transactions and writes; partial indexes keep candidate
  scans bounded as work history grows.
- Any future work-queue query must preserve these fence/claim invariants and should use the partial
  indexes where its predicates match.

## Rejected alternatives

- **Keep `FOR UPDATE` for fence validation.** Serializes all token-fenced writes on one work item
  and inflates latency without adding fencing safety beyond the generation/token checks.
- **Move fencing into application memory.** The database row and claim generation remain the
  authority across replicas, restarts, and worker crashes.
- **Remove work-queue indexes and rely on table scans.** Candidate sets grow with historical work
  rows and would create a software bottleneck under load.
