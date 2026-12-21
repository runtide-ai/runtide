# ADR 0048: `session.deleted` sentinel, stream termination, and retention

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0004](0004-events-and-state.md), [ADR 0017](0017-data-lifecycle-retention-and-backup.md), [ADR 0019](0019-event-log-outbox-and-cursor.md), [ADR 0020](0020-performance-fanout-notifications-and-previews.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md), [ADR 0041](0041-partition-session-events-and-usage-ledger.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [`docs/compatibility.md`](../compatibility.md)
- **Amends**: [ADR 0004](0004-events-and-state.md) (SSE termination includes `session.deleted` on session and thread streams), [ADR 0017](0017-data-lifecycle-retention-and-backup.md) (deletion emits a durable sentinel before hard delete; sentinel retention and restore cleanup), [ADR 0019](0019-event-log-outbox-and-cursor.md) (deletion sentinel lives beside `session_events`, outside the outbox)

## Context

The pinned Managed Agents contract defines `BetaManagedAgentsSessionDeletedEvent`: a strict
`additionalProperties: false` object with only `type` (`"session.deleted"`), `id`, and
`processed_at`. Its description states that it terminates any active event stream and that no
further events are emitted for the session. The schema appears in the session event union,
`StreamSessionEvents`, and `StreamSessionThreadEvents`.

Runtide's `delete_session` hard-deletes the session row (cascading threads, events, resources,
harness runs, work, and tokens), deletes `event_outbox`, and records a completed
`deletion_tombstones` row. It neither emitted a deletion event nor notified live streams. SSE
streams only terminated on `session.status_terminated` (and child
`session.thread_status_terminated`), so a subscriber connected to a session that was deleted kept
waiting on keepalives and could not distinguish deletion from an idle session.

The existing deletion contract pins every post-delete read, list, and stream reconnect to
`404 not_found_error` (including `Last-Event-ID` and `?replay=1`). Deleted history is not
replayable, and session deletion remains a hard delete under the existing deletion tombstone
flow.

## Decision

### Schema

1. Migration `0049_session_deleted_events.sql` adds `session_deleted_events` with
   `workspace_id` (foreign key to `workspaces(id) ON DELETE CASCADE`), `session_id`, `seq`,
   `id`, and `processed_at`, `PRIMARY KEY (workspace_id, session_id, seq)`,
   `UNIQUE (workspace_id, session_id, id)`, and a `(workspace_id, processed_at)` index for
   bounded retention purges.
2. The table has **no foreign key to `sessions`** so the sentinel row survives the session
   hard-delete cascade. It enables and forces row-level security with the standard workspace
   isolation policy keyed on `current_setting('app.workspace_id', true)`.
3. The table is not partitioned and carries no `schema_version` or provider metadata; the
   deletion payload is fixed by the pinned schema and the row is ephemeral to active streams
   and retention cleanup.

### Deletion transaction

4. `Store::delete_session` remains a single transaction and preserves its `Result<String, _>`
   contract. A caller may pass a pre-built canonical event through
   `Store::delete_session_with_event`; the HTTP `DELETE` handler builds that event with
   `ma_harness::events::session_deleted`.
5. The transaction locks the session row with `SELECT ... FOR UPDATE` (missing session returns
   `NotFound`/`404`; repeated deletion returns `NotFound` and emits no second sentinel). Under
   the same lock as event appends and status transitions it computes
   `seq = GREATEST(MAX(session_events.seq), MAX(session_deleted_events.seq)) + 1`, inserts the
   sentinel row, and issues `pg_notify('session_events', {workspace_id, session_id})` in the
   same transaction.
6. The transaction then deletes the session row (cascading session-owned children, including
   event rows, work, tokens, and harness runs), deletes `event_outbox` rows for the session,
   upserts the completed `deletion_tombstones` row, appends the `session.delete` audit record,
   and commits. Because the hard-delete cascade removes the work and token rows atomically,
   deletion does not call the archive/terminate stop-and-revoke updates; no worker can act on
   the deleted session after commit, and the existing delete behavior is unchanged.
7. The sentinel is not written to `event_outbox`. Outbox delivery is for externally consumed
   canonical events; a deleted session has no live log or consumer, and the outbox is cleared
   in the same transaction.

### Canonical event

8. The wire payload is exactly `{"type":"session.deleted","id":"sevt_...","processed_at":"..."}`
   with no extra fields. `ma_harness::events::session_deleted` is the canonical builder; the
   store validates that the event type is `session.deleted` and that the payload has exactly
   `type`, `id`, and `processed_at` with matching type/id and an RFC 3339 timestamp before
   inserting.
9. `session.deleted` is not a client-sendable event. The API send-event parser rejects it with
   `400 invalid_request_error`, and session-token callers remain restricted to tool-result
   events.

### Event reads and SSE termination

10. `Store::list_session_events_after` and `Store::list_session_events_after_raw` merge the
    sentinel row into their result as `{type: "session.deleted", id, processed_at}` with
    `thread_id = NULL`, `primary_visible = true`, and sort by `seq` before applying the page
    limit. Both the primary/session view and every thread view of the stream read path include
    the sentinel; normal session event rows keep their existing visibility and projection.
11. `max_session_event_seq`, `max_session_event_seq_raw`, and `resolve_stream_cursor` remain
    unchanged and require the session row to exist. A stream reconnect after deletion therefore
    still receives the pinned `404 not_found_error` for default, `?replay=1`, and `Last-Event-ID`
    requests, and event listing for a deleted session still returns `404`.
12. Session SSE streams and thread SSE streams (primary and child threads) treat
    `session.deleted` as a terminal frame regardless of the frame's null `thread_id`. The
    existing sequence-ordered catch-up, live broadcast, gap replay, and fallback-poll paths all
    deliver any earlier buffered frames first, then the canonical
    `event: session.deleted\nid: <seq>\ndata: {...}` frame, and close the stream. The
    `session.status_terminated` and child `session.thread_status_terminated` terminal behavior
    is unchanged; deleting an already-terminated session records a sentinel but its existing
    streams were already closed and new streams return `404`.

### Retention and restore

13. `sweep_retention` adds a bounded `FOR UPDATE SKIP LOCKED` purge of
    `session_deleted_events` rows whose `processed_at` is older than the workspace's effective
    `session_events_days` retention, capped by `batch_limit` per workspace per sweep and counted
    as `session_deleted_events_purged`.
14. `replay_deletion_tombstones` and the restore script's tombstone reconciliation delete
    `session_deleted_events` rows for `session`/`session_events` tombstones, alongside the
    existing session, event, and outbox cleanup, so restoring an older snapshot cannot
    resurrect a deleted session or leave a stale sentinel for it. Backups may still contain
    pre-deletion rows until the restored tombstone replay completes, matching ADR 0017.

## Consequences

- Live session and thread subscribers observe one strict `session.deleted` frame and an EOF
  instead of waiting indefinitely; multiple subscribers and multi-replica fan-out share the same
  database-backed sentinel.
- Deletion stays a single hard-delete transaction and keeps the existing 404-after-delete,
  no-replay contract; no new public wire fields or client-sendable events are added.
- The side table is independent of `sessions` and `session_events`, so retention and restore
  cleanup must handle it explicitly (implemented in `sweep_retention`,
  `replay_deletion_tombstones`, and `scripts/restore-postgres.sh`).
- A deleted session's sentinel is not visible through the public event list API (which returns
  `404` once the session is gone) or through reconnect; it exists for already-open streams and
  retention/audit cleanup.

## Rejected alternatives

- **Soft delete (`sessions.deleted_at`).** Would require filtering every session read, write,
  worker, and recovery query and would change the pinned post-delete `404` behavior.
- **Inserting `session.deleted` into `session_events`.** The event rows cascade-delete with the
  session, the session row lock cannot keep a durable row after hard delete, and replay/listing
  contracts already reject deleted sessions.
- **Delivering the sentinel through `event_outbox`.** Adds a delivery consumer for a session
  that no longer exists and contradicts the existing outbox cleanup on deletion.
- **Replaying the sentinel on reconnect instead of returning 404.** Changes the established
  reference contract, worker terminal handling, and history-deletion semantics.
