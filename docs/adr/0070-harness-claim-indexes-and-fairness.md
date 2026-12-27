# ADR 0070: Harness claim indexes and cross-workspace fairness

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0021](0021-work-queue-hot-path-fencing-and-indexes.md), [ADR 0036](0036-pluggable-harness-driver-and-acp-lane-a.md), [ADR 0038](0038-store-indexes-fk-cleanup-and-read-path-relief.md), [ADR 0045](0045-multiagent-coordinator-and-subagent-threads.md), [`docs/design/ma-harness.md`](../design/ma-harness.md), [`docs/performance.md`](../performance.md)

## Context

Harness runs are claimed in one transaction by `Store::claim_harness_runs_batch`. A run is
eligible when it is non-terminal and

```sql
(lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= now)
AND (runnable = true OR lease_expires_at IS NOT NULL)
```

The original claim selected all eligible rows in scope with
`ORDER BY created_at, id LIMIT $limit FOR UPDATE SKIP LOCKED`. Two problems follow:

- Migration `0010_harness.sql` created `harness_runs_runnable_idx` on
  `(runnable, lease_expires_at, created_at)` partial on the open states. The claim predicate has
  no `runnable = true` equality (it uses an OR), and its ordering is `created_at, id`, not
  `(runnable, lease_expires_at, created_at)`. The index therefore cannot serve the claim as an
  ordered per-workspace (or global) index scan, and the plan falls back to scanning and sorting
  eligible runs.
- An unscoped claim (the dispatcher's normal global path) ordered all workspaces together by
  `created_at, id`. A workspace with a large backlog could fill every slot of a batch while other
  workspaces with runnable work waited for later claims.

The claim must keep its existing ownership semantics: one atomic transaction, workspace archive
guard (`FOR SHARE` on unarchived workspaces), row-level `FOR UPDATE SKIP LOCKED`, state
`queued -> running`, clearing `runnable`/`wake_reason`, lease owner/expiry update, and
`lease_epoch + 1` fencing. It must not duplicate rows or dispatch the same run to two concurrent
claimers.

## Decision

### Disjoint eligibility branches and matching partial indexes

The eligibility predicate is split into two disjoint branches that are exactly equivalent to the
original predicate:

- Runnable branch: non-terminal, `runnable = true`, and
  `(lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at <= now)`.
- Lease-expired branch: non-terminal, `runnable = false`, `lease_expires_at IS NOT NULL`, and
  `(lease_owner IS NULL OR lease_expires_at <= now)`.

When `runnable = false`, the original predicate's `lease_expires_at IS NOT NULL` reduces its
lease clause to the second branch's clause; when `runnable = true`, the original predicate keeps
the first branch's clause. No run changes eligibility, failure, retry, or lease-reclaim behavior.

Migration `0065_harness_claim_fairness_indexes.sql` adds append-only partial indexes with
`IF NOT EXISTS`, without modifying migration `0010` or existing indexes:

- `harness_runs_claim_runnable_idx` on `(workspace_id, created_at, id)` where `runnable = true`
  and the run state is open.
- `harness_runs_claim_expired_lease_idx` on
  `(workspace_id, lease_expires_at, created_at, id)` where `runnable = false`,
  `lease_expires_at IS NOT NULL`, and the run state is open.

The runnable index matches the branch filter and within-workspace oldest-first `LIMIT` order
directly. The expired-lease index matches the branch filter and bounds candidate rows by lease
expiry before sorting the small expired population by `created_at, id`. The pre-existing
`harness_runs_runnable_idx` is left in place; removing it is a destructive index change outside
this decision. No table, column, RLS policy, grant, or constraint changes.

### Round-robin claim query

`claim_harness_runs_batch` runs one statement inside its existing transaction:

1. For each allowed workspace, a lateral subquery per branch selects up to `limit` rows in
   `(created_at, id)` order with `FOR UPDATE SKIP LOCKED`, hitting the branch's partial index.
   The branches are combined with `UNION ALL`.
2. A CTE ranks each workspace's locked candidates with
   `row_number() OVER (PARTITION BY workspace_id ORDER BY created_at, id)`.
3. `picked` takes `limit` rows ordered by `(turn, created_at, id, workspace_id)`, which selects
   round-robin: turn 1 takes the oldest eligible run from each workspace with work, turn 2 the
   next, and so on. `UPDATE ... WHERE id IN (SELECT id FROM picked) RETURNING ...` applies the
   exact existing state/lease/epoch mutation, and the final join returns rows in that same
   round-robin order.
4. The unscoped candidate-workspace lookup is the same two-branch `UNION ALL` with `DISTINCT
   workspace_id`, so it also matches the partial indexes.

Invariants:

- **Atomicity and fencing:** the candidate locks, `UPDATE`, and commit remain one transaction.
  `lease_epoch`, owner, expiry, `runnable`, `wake_reason`, and `queued -> running` transition are
  unchanged. Leases are still held only by the transaction that writes the claim; no lock is
  carried across transactions, and the workspace `FOR SHARE` archive guard is unchanged.
- **No duplicate dispatch:** the two branches are disjoint on `runnable`; candidate ids are
  unique; `FOR UPDATE SKIP LOCKED` prevents concurrent claimers from selecting the same row; the
  update targets each picked id once.
- **Ordering:** a workspace-scoped claim (or any batch over a single workspace) remains
  oldest-first by `(created_at, id)`. An unscoped multi-workspace batch is interleaved
  round-robin by workspace, so a batch of `N` rows gives no workspace more than
  `ceil(N / active_workspaces)` rows per turn and a single backlog cannot fill all `N` slots
  while another workspace has eligible work.
- **Result order:** the returned `Vec<ClaimedRun>` follows the round-robin selection order.
  Within one workspace the oldest-first order is unchanged.

### Scope and non-goals

No persistent round-robin cursor, work-queue table, per-workspace quota column, new config, new
wire field, or audit event is added. Cross-batch fairness is bounded per claim batch; a
single-row claim still chooses the globally oldest eligible head. Priority, aging, and strict
cross-workspace global FIFO are not implemented.

## Consequences

- Global dispatcher batches now interleave workspaces instead of letting one backlog consume the
  whole up-to-32-run batch, while scoped claims keep their oldest-first behavior.
- Claim and candidate-workspace queries can use ordered partial-index scans per workspace branch.
  The lateral branch locks up to `limit` candidate rows per branch per workspace before selecting
  the batch, bounded by `2 * CLAIM_BATCH_MAX` rows per workspace and released at claim commit.
- `harness_runs` carries two additional partial indexes, adding write cost on runnable/lease
  updates; their predicates bound them to open runs. Migration `0065` is transactional (not
  `CONCURRENTLY`) because one migration cannot contain two concurrent index builds; it takes the
  normal schema-change lock while building both indexes.
- Tests must cover round-robin distribution, index presence after a fresh migration, locked-row
  skipping, expired-lease reclaim, and concurrent claim disjointness. Design and performance docs
  describe the round-robin batch behavior.

## Rejected alternatives

- **Only add a matching index and keep global `ORDER BY created_at, id`:** fixes the plan
  mismatch but a large workspace backlog still fills every slot of a batch.
- **Rank all eligible rows with a window function without per-workspace laterals:** loses the
  per-workspace index-ordered `LIMIT` and `FOR UPDATE SKIP LOCKED` scoping, scans/sorts the full
  eligible population, and interacts poorly with row locking and `FOR UPDATE`.
- **Query each workspace separately in Rust and merge:** adds N+1 queries and either multiple
  transactions or a cross-call merge that complicates atomic claim and locking, while increasing
  round trips for idle workspaces.
- **Persist a round-robin workspace cursor or scheduling table:** adds control-plane state,
  schema, and recovery rules for a bounded per-batch fairness property that can be derived from
  the existing rows.
- **Randomize selection or order by workspace id only:** random selection is nondeterministic and
  hard to test; ordering by workspace id starves or favors one tenant across repeated claims.
- **Change or replace the index in migration 0010, or drop it in 0065:** migrations are
  append-only and destructive index changes require separate evidence and operator handling.
- **Build both indexes with `CONCURRENTLY`:** a single migration file cannot run two concurrent
  index builds in one simple query, and splitting into multiple migration files changes the
  migration/rollout contract beyond this decision.
