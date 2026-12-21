# ADR 0041: Hash partitioning for `session_events` and `usage_ledger`

- **Status**: Accepted
- **Deciders**: Runtide maintainers
- **Related**: [ADR 0004](0004-events-and-state.md), [ADR 0005](0005-storage-secrets-and-migrations.md), [ADR 0016](0016-tenancy-identity-and-isolation.md), [ADR 0017](0017-data-lifecycle-retention-and-backup.md), [ADR 0034](0034-pgbouncer-transaction-pooling-and-rls.md), [ADR 0038](0038-store-indexes-fk-cleanup-and-read-path-relief.md), [ADR 0039](0039-native-compaction-checkpoints-and-local-runner.md)
- **Implementation note**: The 46-migration observation in the dry-run evidence is a point-in-time count from that run; the current migration set is determined by `migrations/*.sql`.

## Context

`session_events` is the append-only canonical session log and `usage_ledger` is the append-only
model-usage record. Both grow with every session event and model attempt, are protected by forced
row-level security, and are never rewritten in place. Before data volume becomes the bottleneck,
the storage plan fixes a partition design and executable dry run ahead of any future production
cutover and S3 cold-archive rollout.

Current schema and access paths that constrain the design:

- `session_events` has `PRIMARY KEY (session_id, seq)`, `UNIQUE (session_id, id)`, composite
  tenant foreign keys `(workspace_id) -> workspaces(id)` and `(workspace_id, session_id) ->
  sessions(workspace_id, id)` with `ON DELETE CASCADE`, and three secondary indexes:
  `(workspace_id, session_id, seq)`, `(workspace_id, session_id, thread_id, seq)`, and
  `(session_id, type, seq)`. All hot reads, appends, retention deletes, and tombstone replays are
  scoped by session (`workspace_id AND session_id`, with a few `MAX(seq)` lookups using
  `session_id` under RLS). The two session foreign keys are `NOT VALID` in
  migrations 0011/0046 for legacy rows.
- `usage_ledger` has `PRIMARY KEY (id)` with `bigserial`, `UNIQUE (attempt_id)`, one foreign key
  `(workspace_id) -> workspaces(id) ON DELETE CASCADE`, and three workspace-prefixed secondary
  indexes on `(workspace_id, recorded_at DESC, id DESC)`,
  `(workspace_id, session_id, recorded_at DESC, id DESC)`, and
  `(workspace_id, provider_id, model, recorded_at DESC)`. Writes use
  `INSERT ... ON CONFLICT (attempt_id) DO NOTHING`; reports and monthly token-budget reads filter
  by `workspace_id` and a `recorded_at` window.
- Both tables have `ENABLE ROW LEVEL SECURITY`, `FORCE ROW LEVEL SECURITY`, and a
  `*_workspace_isolation` policy comparing `workspace_id` with
  `current_setting('app.workspace_id', true)`.
- PostgreSQL 17 requires every unique/primary-key constraint on a partitioned table to include all
  partition-key columns. It does not support globally unique indexes across partitions, and it
  rejects adding a `NOT VALID` foreign key to a partitioned table (`This feature is not yet
  supported on partitioned tables`). Hash partition bounds fix an immutable modulus; the partition
  count cannot be extended in place.
- Retention for `session_events` is tombstone-driven: archived/terminated sessions past the
  workspace retention policy enqueue `deletion_tombstones`, and `replay_deletion_tombstones`
  prevents deleted data from being resurrected after restore. `usage_ledger` has no retention or
  deletion policy today.
- Composite primary keys/unique constraints and RLS change the query plans for partitioned tables;
  the design must be executable and measurable before production data is touched.

## Decision

### Partition keys and constraints

1. **`session_events` is partitioned by `HASH (session_id)`** with **16 partitions** initially.
   The existing `PRIMARY KEY (session_id, seq)` and `UNIQUE (session_id, id)` remain correct
   because `session_id` is both the partition key and the leading key column; no uniqueness
   semantics change. The existing three secondary indexes keep the same column definitions on the
   partitioned parent, and the two composite/cascade foreign keys are replicated as validated
   foreign keys on the partitioned table. Replay, thread replay, `MAX(seq)`, retention delete by
   session, and tombstone delete by session prune to one partition.
2. **`usage_ledger` is partitioned by `HASH (workspace_id)`** with **16 partitions** initially.
   Tenant-scoped reports, monthly token-budget checks, workspace deletion cascades, and cold
   archive/export for a workspace touch one partition. Because `workspace_id` must be part of
   every unique constraint, the cutover migration changes:
   - `PRIMARY KEY (id)` to `PRIMARY KEY (id, workspace_id)`;
   - `UNIQUE (attempt_id)` to `UNIQUE (workspace_id, attempt_id)`.
   The application insert in the same release changes
   `ON CONFLICT (attempt_id) DO NOTHING` to
   `ON CONFLICT (workspace_id, attempt_id) DO NOTHING`. Attempt identities are workspace-scoped
   harness attempt IDs; global uniqueness across tenants is not a required contract, and the
   existing `id` sequence remains globally increasing and preserves the original
   `usage_ledger_id_seq` name, `last_value`, and `is_called`: the cutover sets the new
   sequence no lower than the source `last_value` and no lower than `max(id)`, so consumed
   values (including deleted or rolled-back rows) are never reused; if shadow writes advance
   the new sequence further before cutover, the higher state is kept.
3. Partition counts are fixed at 16 for both tables. There is no `DEFAULT` partition: an
   unexpected value fails loudly instead of silently landing in a catch-all partition. Changing
   the count requires building a new shadow hierarchy and repeating the cutover procedure;
   routine maintenance is autovacuum/analyze/reindex per partition plus per-partition size and
   bloat monitoring.

### Row-level security and privileges

4. RLS policies are **not inherited** by partitions when a partition is queried directly. Every
   partition is created with `ENABLE ROW LEVEL SECURITY`, `FORCE ROW LEVEL SECURITY`, and a
   workspace isolation policy, and the partitioned parent also carries the policy for
   parent-scoped queries. Partition creation must be centralized in the migration/helper template
   so a later partition cannot miss RLS or privileges. Application roles access the parent; direct
   partition access is still scoped by RLS and is covered by the dry run.
5. Rebuilding a table replaces its permissions. The cutover migration records the source table
   ACLs/grants and reapplies them to the partitioned parent, every partition, and the preserved
   sequence; application roles do not receive new privileges implicitly.

### Foreign keys and legacy rows

6. `session_events` keeps both foreign keys with `ON DELETE CASCADE` and
   `usage_ledger` keeps its workspace foreign key. Session deletion cascades events; workspace
   deletion cascades events and usage rows; cross-workspace session references are rejected.
7. Because partitioned tables cannot add `NOT VALID` foreign keys, production cutover must run a preflight
   against the legacy `NOT VALID` source rows before backfill:
   `session_events` without a matching workspace or `(workspace_id, session_id)` session, and
   `usage_ledger` without a matching workspace. The preflight must report zero violations (or
   have them resolved/quarantined) before the shadow tables are created; the shadow foreign keys
   are then created validated and enforced during backfill. The dry-run script executes this
   preflight and records the counts.

### Migration and rollback plan (production cutover)

8. Converting an existing table to partitioned cannot use `ALTER TABLE ... PARTITION BY`; the
   implementing phase builds shadow partitioned tables, backfills rows, verifies counts and
   content digests, and swaps names in a short transaction. The dry run verifies the swap
   sequence, index/constraint/policy/sequence renames, source ACL capture and exact
   reapplication to the partitioned parent, every partition, and the preserved sequence, and
   sequence state preservation (the source sequence is deliberately advanced beyond `max(id)`
   in the dry run to prove no rollback to the row maximum) on a small dataset; it does **not**
   measure production-scale lock or copy time. Production cutover must choose and measure the online capture
   strategy (for example a mirroring trigger during batched backfill, or a bounded maintenance
   window), and must stop if the lock/copy window or verification fails.
9. **Rollback before commit** relies on PostgreSQL transactional DDL: the swap transaction can be
   rolled back to the original source tables. **Rollback after commit** is covered primarily by
   the existing logical/PITR backup path (ADR 0017) and by a reverse migration that rebuilds
   ordinary tables with the original columns, primary/unique keys, indexes, foreign keys, RLS
   policies, and sequence, then copies data back. Both forward and reverse cutovers require a
   write fence or online capture: the reverse migration in the dry run takes an `ACCESS
   EXCLUSIVE` lock on both tables at the start of its transaction before copying, and production
   use must either hold an equivalent quiesce/write fence or replay changes committed after the
   copy snapshot; otherwise rows committed between the copy snapshot and the swap would be lost.
   The dry run validates both schema/data/digest paths on an idle dataset and verifies the
   reverse schema matches the original catalog, the row digest and sequence state are unchanged,
   and ACLs are restored; it does not prove concurrent-write safety. No production migration is
   added during the dry-run stage and no production table is altered.

### Cold-archive boundary

10. The partition boundaries are hash-based, not time-based, so physical partition drop is not the
    archive boundary. Cold-archive eligibility remains logical and policy-driven:
    - **`session_events`**: only events belonging to sessions that are archived/terminated and
      past the effective workspace `session_events_days` retention policy are eligible. The
      existing `deletion_tombstones` flow remains the deletion authority and `replay_deletion_tombstones`
      remains the restore reconciliation. A future cold-archive stage may export a session's events (the hash key keeps
      one session in one partition), verify checksum/read-back and queryability, and only then
      delete source rows through the tombstone path; archive metadata must carry the workspace,
      session, sequence/id bounds, and checksum so a restore can detect or reconcile it.
    - **`usage_ledger`**: there is no retention deletion today. It remains hot until a separate
      product/retention decision and ADR define a usage retention policy, archive manifest, and
      tombstone/replay contract. Cold-archive jobs must not delete or archive `usage_ledger` rows under the
      `session_events` policy.

### Local dry-run

11. `scripts/partition-dryrun.py` is the reproducible dry-run verification tool. With `MA_DATABASE_URL`
    or `--admin-url` it creates an isolated temporary database and temporary application role,
    applies all `migrations/*.sql` with `psql`, seeds deterministic data, builds the shadow
    partitioned tables, and verifies:
    - schema compatibility (columns/defaults, constraints, indexes, foreign keys, RLS on parent and
      every partition), source ACL capture/reapplication to parent/partitions/sequence, and
      sequence `last_value` preservation beyond `max(id)`;
    - RLS parent-scoped and direct-partition scoping, no-context emptiness, and cross-workspace
      write rejection;
    - foreign-key cascades, cross-workspace reference rejection, legacy `ON CONFLICT (attempt_id)`
      rejection, and `ON CONFLICT (workspace_id, attempt_id)` idempotency;
    - generic and literal query plans with runtime partition pruning (`Subplans Removed`), plus
      maintenance bounds and rejection of overlapping partitions;
    - pre-cutover `pg_dump`/`pg_restore` backup verification, transactional swap rollback,
      committed cutover, and reverse-migration rollback back to the original catalog;
    - temporary resources are dropped and verified absent; the shared application tables are
      never modified (only cluster-level `CREATE/DROP DATABASE` and temporary role DDL is issued
      through the admin connection).
12. The dry run is executed by the ma-store integration suite through the existing
    `workspace_fk` test binary, using an isolated temporary report file. It records a JSON report
    (`runtide.partition-dryrun.v1`) and is not a capacity proof: its dataset is intentionally
    small. Production-scale timing, lock windows, and cost comparison remain production cutover acceptance criteria.

### Evidence (local dry run)

Command (PostgreSQL 17.12, local isolated database):

```bash
MA_DATABASE_URL=postgres://runtide@localhost:5432/postgres \
  python3 scripts/partition-dryrun.py --report /tmp/runtide-partition-dryrun.json
```

Observed: 46 migrations applied; 800 `session_events` and 600 `usage_ledger` rows backfilled with
matching MD5 digests; all 16 partitions per table created with 17 RLS relations each; parent and
direct-partition RLS checks passed; source ACLs were reapplied to both partitioned parents, all 32
partitions, and the sequence with exact ACL match, preserved through backup restore/cutover, and
verified during reverse migration; the source sequence advanced to `max(id) + 37` (637) was
preserved (cutover sequence state 641 after dry-run test inserts, next id 642, never reset to
601); legacy `ON CONFLICT (attempt_id)` rejected and `ON CONFLICT (workspace_id, attempt_id)` no-op
verified; generic replay and workspace-window plans showed `Subplans Removed: 15`; pre-cutover dump
restored with matching digest, RLS, and ACLs; transactional rollback, committed swap, and reverse
migration (with an `ACCESS EXCLUSIVE` write fence on an idle dataset) all passed (schema matched
the original catalog; sequence state and ACLs preserved); temporary database and role were dropped
and verified absent.

## Consequences

- `session_events` and `usage_ledger` can be migrated to bounded per-partition indexes/VACUUM and
  partition-pruned reads without changing event `seq`/IDs or public API shapes.
- `usage_ledger` requires a coordinated application + schema change at production cutover for the conflict
  target and primary key; old and new code cannot mix across the cutover. `session_events` keeps
  its existing conflict/identity semantics.
- Every partition must carry RLS, privileges, indexes, and constraints; partition provisioning
  becomes a reviewed template rather than ad-hoc DDL. Hash partition count changes are a rebuild,
  not an online extension.
- The design does not reduce retention work inside a partition; deletion still runs through the
  retention worker and tombstones for `session_events`, and `usage_ledger` remains unarchived.
- `scripts/partition-dryrun.py` and its integration test become the repeatable pre-cutover
  verification baseline for production cutover.

## Rejected alternatives

- **Time-range partitioning on `created_at`/`recorded_at`.** PostgreSQL requires the partition key
  in every unique constraint, so `session_events` would need `created_at` in its primary key and
  unique `(session_id, id)` constraint, and `usage_ledger` would need `recorded_at` in the unique
  `attempt_id` constraint. That weakens sequence/attempt uniqueness across boundaries, breaks the
  existing `ON CONFLICT (attempt_id)` without adding a timestamp bind, and forces event replay
  (which has no time bound) to fan out across all age partitions. Time-based archive remains a
  logical policy boundary rather than a partition-drop boundary.
- **`HASH (workspace_id)` for `session_events`.** Would require adding `workspace_id` to the
  primary/unique keys and to session-only `MAX(seq)` queries, and gives up session-level locality
  for replay/delete; `session_id` is already the natural key for every event access path.
- **`HASH (attempt_id)` for `usage_ledger`.** Preserves `UNIQUE (attempt_id)` and the old conflict
  target, but all workspace reports, token-budget checks, and workspace deletion/export would scan
  all partitions. Workspace locality and pruning are more valuable on the hot budget/report path,
  and workspace-scoped attempt uniqueness is acceptable.
- **A separate non-partitioned global `attempt_id` registry.** Adds a hot cross-tenant write and
  cleanup path for a constraint that is already naturally workspace-scoped.
- **LIST partitioning by workspace.** Creates unbounded per-workspace partitions and maintenance
  DDL; hash (workspace_id) provides bounded locality without per-tenant DDL.
- **Do nothing until scale is proven.** The 1.0 plan requires an executable design and rollback
  evidence before authorizing the expensive production cutover migration; this dry run is the gate, not the
  production change.
