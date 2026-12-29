# Design: Environment worker auto-launch

- **Status**: Accepted design and implementation detail for
  [ADR 0067](../adr/0067-environment-worker-auto-launch.md). This document is the single source of
  truth for schema/DDL, the literal extension and internal launcher routes, request/response shapes,
  transaction recipes, lock order, state transitions, constants, the launcher component contract, and
  the test matrix. ADR 0067 owns the decisions, invariants, non-goals, acceptance criteria, and
  rejected alternatives; this document implements them and does not redefine them. The storage and
  state-machine layer is implemented: migrations `0062`–`0064`, the `ma-domain` launch types and
  deterministic backoff curve, and the `ma-store` desired-state/launch/credential/presence storage
  and real-PostgreSQL tests. The Workspace extension API is implemented: the
  three `/v1/runtide/environments/{id}/worker-*` routes, `capabilities.worker_launch`, the
  per-Workspace churn rate lane on Environment create/delete and worker writes, `max_active_workers`
  in admin limits, the `MA_WORKER_LAUNCH_*` switch/threshold configuration variables, and the
  extension/RLS/audit tests. The internal launcher API (`/internal/launcher/**`), launcher
  credential configuration (`MA_WORKER_LAUNCH_CREDENTIAL_FILE` preferred and development-only
  `MA_WORKER_LAUNCH_CREDENTIAL`), the server-side launcher metrics, and doctor/check diagnostics are
  implemented. The `ma-worker-launcher` binary is implemented with configuration loading,
  credential handling, the internal API client, `local-process` and `external-spec` providers,
  the reconcile/reaper loop, work root, probes, and metrics. Reference documentation, the Helm
  chart wiring (`server.workerLaunch.*` and `launcher.*`, disabled by default), and the real
  server/launcher contract test are implemented; `docs/roadmap.md` records the feature as
  implemented. The server-side presence sweep (§6.4.7) runs in `ma-server` when
  `MA_WORKER_LAUNCH_ENABLED=true`, ticking at `MA_WORKER_LAUNCH_SWEEP_SECONDS` with the
  `MA_WORKER_LAUNCH_SWEEP_BATCH` bound and emitting
  `runtide_worker_launch_presence_expired_total` (§11.3).
- **Scope**: Server-owned Environment worker desired state and launch records, the Runtide extension
  surface `PUT /v1/runtide/environments/{id}/worker-desired-state`,
  `GET /v1/runtide/environments/{id}/worker-status`,
  `POST /v1/runtide/environments/{id}/worker-retry`, the internal launcher service API under
  `/internal/launcher/**`, launch-bound environment worker credentials and their lifecycle,
  launch attribution through the existing `work.poll` presence path, the new `ma-worker-launcher`
  binary with launcher profiles and its reconcile/reaper loop, per-Workspace and global caps,
  crash-loop backoff, and the observable surface (`worker-status`, logs, metrics, audit). The
  repository implements the storage layer, the Workspace extension API, the internal launcher API,
  launcher credential configuration, server-side launcher observability, the
  `ma-worker-launcher` binary, reference/deployment documentation, and the Helm chart wiring.
- **Out of scope (this design)**: `ma-server` spawning any process or calling any sandbox provider;
  changes to the pinned `/v1/**` request/response shapes, the `Environment.config` contract, or the
  Environment Work protocol; profile discovery or listing APIs, or per-Workspace profile
  definitions; short-TTL worker tokens and their renewal protocol; multi-replica desired counts,
  autoscaling, heterogeneous launcher pools, and profile-affinity routing; worker-type or
  sandbox-provider attestation; and `config.type = "cloud"` environments.
- **Related**: [ADR 0001](../adr/0001-official-worker-compatibility.md),
  [ADR 0005](../adr/0005-storage-secrets-and-migrations.md),
  [ADR 0006](../adr/0006-deployment-and-sandbox-isolation.md),
  [ADR 0009](../adr/0009-provisioning-and-clarifications.md),
  [ADR 0016](../adr/0016-tenancy-identity-and-isolation.md),
  [ADR 0034](../adr/0034-pgbouncer-transaction-pooling-and-rls.md),
  [ADR 0060](../adr/0060-workspace-membership-and-workspace-lifecycle.md),
  [ADR 0064](../adr/0064-runtime-authorization-core.md),
  [ADR 0067](../adr/0067-environment-worker-auto-launch.md),
  [`docs/architecture.md`](../architecture.md),
  [`docs/compatibility.md`](../compatibility.md),
  [`docs/deployment-topology.md`](../deployment-topology.md),
  [`docs/testing.md`](../testing.md),
  [`docs/upgrade.md`](../upgrade.md),
  [Runtime authorization core](authorization-core.md),
  [`ma-worker` design](ma-worker.md).

## 1. Ownership, names, and boundaries

### 1.1 Responsibility split

| Component | Owns | Never owns |
| --- | --- | --- |
| `ma-server` | `environment_worker_desired_state`, `environment_worker_launches`, revision/lease/fencing, admission (caps, queue bound, rate lane), backoff arithmetic and the failure threshold, launch-bound credential issue/revoke, presence-driven `online`, `worker-status` projection, audit, metrics | Provider calls, process/container/Pod lifecycle, profile definitions, image or resource selection |
| `ma-worker-launcher` (new binary) | Profile configuration, provider selection and lifecycle, worker identity and work root, credential handoff, reconcile loop, orphan reaper, local concurrency cap | Desired state, revision, failure threshold, backoff bounds, Workspace resource content, credential minting for anything other than its claimed launch |
| `ma-worker` | Existing poll/claim/ack/heartbeat/stop, session streaming, hydration, sandbox execution; optional self-reported extension headers on poll | Launch state writes, profile semantics, another Environment's credential |
| Extension API (Workspace surface) | Read/write of desired state and status for one Environment by a Workspace member or Workspace API key | Launcher transport, provider details, plaintext credentials |
| Internal launcher API | The closed launch realization operations | Workspace resource reads, arbitrary keys, arbitrary commands |

### 1.2 Names used throughout

| Thing | Value |
| --- | --- |
| New crate / binary | `crates/ma-worker-launcher`, binary `ma-worker-launcher` |
| Migration | `migrations/0062_environment_worker_launch.sql` (highest committed migration is `0061`) |
| Launch request id | `IdPrefix::WorkerLaunch` = `launch` → `launch_<32 hex>` |
| Lease token | `ltr_<43 url-safe base64 characters>`, stored only as a SHA-256 hash |
| Worker credential | existing `ma_env_...` environment service key (no new credential family), with launch metadata |
| Launcher credential | `ma_lau_...` bearer, 43 characters after the prefix, generated by `generate_bearer("ma_lau_")` outside the server (operator tooling) and configured by hash on the server |
| Provider labels | `runtide-workspace-id`, `runtide-environment-id`, `runtide-launch-request-id`, `runtide-profile` |
| Extension routes | `/v1/runtide/environments/{environment_id}/worker-desired-state`, `.../worker-status`, `.../worker-retry` |
| Internal routes | `/internal/launcher/claims`, `/internal/launcher/launches/{launch_request_id}/reports`, `/internal/launcher/launches/{launch_request_id}/credentials`, `/internal/launcher/snapshot` |

The launcher credential is deliberately a distinct prefix so that the existing Workspace
authentication path can never accept it: `ma-server::middleware::auth::well_formed_credential`
recognizes only `ma_key_`, `ma_env_`, `ma_st_`, and JWT candidates, so a `ma_lau_...` value presented on
any `/v1/**` route returns `401 authentication_error` with no change to that function, and any
non-`ma_lau_` credential presented on `/internal/launcher/**` is rejected by the dedicated lane in
§5.2.

### 1.3 Invariants this design preserves

- No pinned `/v1/**` route changes shape, query parameters, headers, or error envelopes. The three
  extension routes are additive under `/v1/runtide/**`, which
  `scripts/check-spec-surface.py` already classifies as extension surface.
- Manual environment keys (`POST /v1/runtide/admin/environments/{id}/keys`) and manually started
  `ma-worker` processes keep working with no launcher present and no desired-state row.
- The Environment Work protocol, claim generation fencing, per-work session tokens, and per-work
  sandbox attachment lifecycles are unchanged (ADR 0001). A per-work `heartbeat` never affects launch
  state.
- One Environment is served by at most one desired auto-launched worker; a worker credential is valid
  for exactly one Environment.

## 2. Schema: migration `0062_environment_worker_launch.sql`

### 2.1 Shape and rollout rules

The migrations are expand-only per ADR 0005, and their complete inventory is:

- three new tables: `environment_worker_desired_state` and `environment_worker_launches` (Workspace-owned
  control-plane state), and `workspace_rate_lane_windows` (the churn rate-limit counter, §2.7);
- three `ALTER TABLE ... ADD COLUMN` statements, each nullable with no backfill and no rewritten column
  types: `environment_keys.launch_request_id` (§2.4), the four presence/attribution and label columns on
  `environment_work_workers` (§2.5), and `workspace_limits.max_active_workers` (§2.6);
- one additive `CHECK` on `workspace_limits` for the new column, plus the new partial indexes;
- a replacement of `runtide_authenticate_environment_key` that keeps its existing output column names and
  appends one, plus a read-only `SECURITY DEFINER` aggregate `runtide_worker_launch_queue_depth()` returning
  only the cluster-wide `requested` backlog count for admission across Workspaces under forced RLS (§4.3);
- forced RLS plus the standard `app.workspace_id` policy on the three new tables, plus five narrowly scoped
  launcher-plane policies (§2.8);
- explicit `REVOKE`/`GRANT` for `runtide_app` and `runtide_bg` on the three new tables, EXECUTE on the new
  function, and the `runtide_bg` `SELECT, UPDATE, DELETE` grant on `environment_keys` needed by
  presence/revocation sweeps and launch-credential retention, following the 0061 pattern (`REVOKE ALL ...
  FROM PUBLIC`, then grants only where the role exists).

All of the above is `migrations/0062_environment_worker_launch.sql`, one transactional file. The two indexes
this feature adds to the populated `environment_keys` table are **not** in it: they go in
`migrations/0063_environment_worker_launch_indexes.sql` and
`migrations/0064_environment_worker_launch_indexes_2.sql`, each with `-- no-transaction` as its first line
and exactly one `CREATE UNIQUE INDEX CONCURRENTLY` / `CREATE INDEX CONCURRENTLY` statement (§2.4). PostgreSQL
executes multiple statements in one simple-query migration inside an implicit transaction block, which rejects
`CREATE INDEX CONCURRENTLY`, so the two indexes are split one-per-file as in migrations 0024 through 0033.
`environment_keys` is read by the authentication function on every worker poll, so a plain `CREATE INDEX`
would take an exclusive lock on the table the hottest authenticated path depends on. A failed `CONCURRENTLY`
build leaves an `INVALID` index; the repair is `DROP INDEX IF EXISTS` and re-run, and the fresh-schema
assertion that no index is invalid after the concurrent build
(`crates/ma-store/tests/operations/worker_launch/schema.rs`) is the automated guard (§13), alongside the
existing `crates/ma-store/tests/workspace_fk.rs` check.

No existing table's keys, existing indexes, or existing-column definitions change; the only existing-table
privilege change is the `runtide_bg` `environment_keys` grant above. In particular the existing per-Workspace
limiter keeps its table and its `ON CONFLICT` target untouched, which is why the churn lane is its own counter
table rather than a lane column on `workspace_rate_windows` (§2.7).

The rollout order the migration files imply is in §11.4 and §12: apply 0062, 0063, and 0064, roll the server with
`MA_WORKER_LAUNCH_ENABLED=false`, then enable. Nothing in the feature is reachable between the migration files,
so the window in which `environment_keys_active_launch_uniq` does not yet exist (§2.4) carries no launch
traffic at all.

Every new statement is safe to apply while the previous binary is still serving: the new tables are
empty and unread, the new columns are ignored, and the replaced authentication function keeps
`id, workspace_id, environment_id` as its first three output columns so the previous binary's
`SELECT id, workspace_id, environment_id FROM runtide_authenticate_environment_key($1)` continues to
resolve. See §11.5 for the downgrade contract.

### 2.2 `environment_worker_desired_state`

One row per Environment that has ever been addressed through the extension. Absence of a row means
`desired_state = "stopped"`, `revision = 0`, and the deployment default profile is reported by
`worker-status`. The row is the singleflight and revision serialization point for all writes about one
Environment.

```sql
CREATE TABLE environment_worker_desired_state (
    environment_id  text PRIMARY KEY,
    workspace_id    text NOT NULL,
    desired_state   text NOT NULL DEFAULT 'stopped'
        CHECK (desired_state IN ('running','stopped')),
    profile         text NOT NULL
        CHECK (profile <> '' AND length(profile) <= 64 AND profile = btrim(profile)),
    revision        bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    state_gate      text NOT NULL DEFAULT 'active'
        CHECK (state_gate IN ('active','environment_archived','workspace_archived')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_by_principal_id text,
    updated_by_principal_id text,
    CONSTRAINT environment_worker_desired_state_workspace_fkey
        FOREIGN KEY (workspace_id) REFERENCES workspaces (id) ON DELETE CASCADE,
    CONSTRAINT environment_worker_desired_state_workspace_environment_fkey
        FOREIGN KEY (workspace_id, environment_id)
            REFERENCES environments (workspace_id, id) ON DELETE CASCADE
);
CREATE INDEX environment_worker_desired_state_workspace_idx
    ON environment_worker_desired_state (workspace_id);
```

- Character validation of `profile` (`^[a-z0-9][a-z0-9._-]{0,63}$`) happens at the HTTP boundary per
  AGENTS rule 4; the database only bounds length and rejects blank/padding so a hand-inserted row
  cannot be empty.
- `state_gate` is the denormalized archive fence required by the launcher lane. The launcher lane
  cannot read `environments`/`workspaces` (they are outside its RLS policies, §2.8), so every claim and
  snapshot decision reads the gate instead. `effective_desired_state = running` if and only if
  `desired_state = 'running' AND state_gate = 'active'`.
- Archive transitions maintain the gate (§6.4.8). Environment deletion removes rows by cascade. If an
  unarchive path is ever implemented it MUST reset the gate to `active` for rows whose Environment is
  active in the same transaction; today archive is terminal.

### 2.3 `environment_worker_launches`

One row per concrete launch request. `launch_request_id` is the primary key, and `(workspace_id,
environment_id, revision, launch_request_id)` is the identity ADR 0067 uses.

```sql
CREATE TABLE environment_worker_launches (
    id                   text PRIMARY KEY,
    workspace_id         text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    environment_id       text NOT NULL,
    revision             bigint NOT NULL CHECK (revision >= 0),
    profile              text NOT NULL,
    state                text NOT NULL DEFAULT 'requested'
        CHECK (state IN ('requested','provisioning','online','failed','stopped')),
    is_current           boolean NOT NULL DEFAULT true,
    worker_id            text,
    provider_ref         text,
    lease_owner          text,
    lease_token_hash     bytea,
    lease_generation     bigint NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    lease_expires_at     timestamptz,
    attempt_count        integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    consecutive_failures integer NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    next_attempt_at      timestamptz,
    last_error_code      text,
    last_error_message   text,
    first_online_at      timestamptz,
    last_online_at       timestamptz,
    blocked_by_launch_id text REFERENCES environment_worker_launches (id) ON DELETE SET NULL,
    cleanup_required     boolean NOT NULL DEFAULT false,
    terminal_reason      text CHECK (terminal_reason IS NULL OR terminal_reason IN
        ('superseded','desired_stopped','environment_archived','workspace_archived',
         'failure_threshold','launcher_reported')),
    requested_at         timestamptz NOT NULL DEFAULT now(),
    claimed_at           timestamptz,
    finished_at          timestamptz,
    created_at           timestamptz NOT NULL DEFAULT now(),
    updated_at           timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT environment_worker_launches_workspace_environment_fkey
        FOREIGN KEY (workspace_id, environment_id)
            REFERENCES environments (workspace_id, id) ON DELETE CASCADE,
    CHECK ((lease_token_hash IS NULL) = (lease_expires_at IS NULL)),
    CHECK (state <> 'failed' OR cleanup_required
           OR (lease_token_hash IS NULL AND lease_expires_at IS NULL)),
    CHECK (terminal_reason IS NULL OR state IN ('failed','stopped')),
    CHECK (is_current OR state IN ('failed','stopped')),
    CHECK (state <> 'online' OR first_online_at IS NOT NULL),
    CHECK (NOT cleanup_required OR state IN ('failed','stopped'))
);

CREATE UNIQUE INDEX environment_worker_launches_current_uniq
    ON environment_worker_launches (workspace_id, environment_id) WHERE is_current;
CREATE UNIQUE INDEX environment_worker_launches_active_uniq
    ON environment_worker_launches (workspace_id, environment_id)
    WHERE is_current AND state IN ('requested','provisioning','online');
CREATE INDEX environment_worker_launches_claim_idx
    ON environment_worker_launches (state, lease_expires_at, requested_at, id) WHERE is_current;
CREATE INDEX environment_worker_launches_cleanup_idx
    ON environment_worker_launches (finished_at, id) WHERE cleanup_required;
CREATE INDEX environment_worker_launches_history_idx
    ON environment_worker_launches (workspace_id, environment_id, requested_at, id);
```

How each index is used and what each constraint proves:

| Object | Guarantee / consumer |
| --- | --- |
| `..._current_uniq` | At most one current launch per Environment (per-Environment singleflight is structural, not advisory) |
| `..._active_uniq` | At most one slot-occupying launch per Environment, and the index that answers the per-Workspace active count (§4.3) |
| `..._claim_idx` | Claim scan: `state`, `lease_expires_at`, FIFO `requested_at`, partial on `is_current` |
| `..._cleanup_idx` | Reaper/snapshot scan for pending cleanup |
| `..._history_idx` | `worker-status` supersede history and retention batch selection |
| Lease-pair `CHECK` | A lease is either fully present or fully absent, so a partially released lease cannot exist |
| `state <> 'failed' OR cleanup_required OR lease is null` | A failed launch keeps a live lease **only** while `cleanup_required` is true, which is the cleanup pass of §5.4/§5.5 and nothing else: no stale owner can report a launch-lifecycle event against a failed launch, because the state machine gives it none |
| `is_current OR state IN ('failed','stopped')` | A launch is superseded only after it is terminal |
| `NOT cleanup_required OR state IN ('failed','stopped')` | Cleanup is only ever pending for a terminal launch |
| `terminal_reason IS NULL OR state IN ('failed','stopped')` | With the two rows above, what forces a presence revival (`failed` → `online`, §6.4.6) to clear `terminal_reason`, `finished_at`, and `cleanup_required`: a launch whose worker is observed polling is not terminal, and its provider resource is not an orphan |

The last row is why the revival `UPDATE` of §6.4.6 writes those three columns. Without them that statement
aborts on `CheckViolation`, which would strand a working worker in `failed` and keep the cleanup block on the
next launch; the test matrix (§13) asserts the revival directly rather than leaving it to be discovered.

`attempt_count` is monotonic for the life of the launch request (never reset); `consecutive_failures`
is the crash-loop counter the threshold is evaluated against, and it is reset only by the presence
transition that marks the launch `online` (§7.4). The server record is the only copy of either counter
(ADR 0067), so a launcher restart or a reclaim by another replica cannot reset a hot crash loop.

There is deliberately no `credential_id` column: the active credential is
`environment_keys WHERE launch_request_id = id AND revoked_at IS NULL`, which keeps a single
ownership direction between the two tables (the `environment_keys` → launches foreign key) and lets the
partial unique index in §2.4 prove "at most one active credential per launch".

### 2.4 Launch-bound worker credential metadata (`environment_keys`)

`migrations/0062_environment_worker_launch.sql`:

```sql
ALTER TABLE environment_keys
    ADD COLUMN launch_request_id text
        REFERENCES environment_worker_launches (id) ON DELETE CASCADE;
```

`migrations/0063_environment_worker_launch_indexes.sql` and
`migrations/0064_environment_worker_launch_indexes_2.sql` carry one index each, because a multi-statement
simple-query migration runs in an implicit transaction block that rejects `CONCURRENTLY`:

```sql
-- 0063 (file starts with -- no-transaction)
CREATE UNIQUE INDEX CONCURRENTLY environment_keys_active_launch_uniq
    ON environment_keys (launch_request_id)
    WHERE launch_request_id IS NOT NULL AND revoked_at IS NULL;

-- 0064 (file starts with -- no-transaction)
CREATE INDEX CONCURRENTLY environment_keys_launch_idx
    ON environment_keys (launch_request_id, revoked_at)
    WHERE launch_request_id IS NOT NULL;
```

Both indexes are partial on `launch_request_id IS NOT NULL`, so their build cost is bounded by the
launch-credential population, which is empty when 0063 is first applied; `CONCURRENTLY` is what keeps the
manual-key rows, and therefore the worker poll path, free of an exclusive lock regardless (§2.1).
Both `CREATE ... CONCURRENTLY` statements omit `IF NOT EXISTS`, matching migrations 0024 through 0033 and
`docs/upgrade.md`: a cancelled or failed concurrent build leaves an `INVALID` index behind, so replaying the
file fails loudly until the operator runs `DROP INDEX IF EXISTS <name>` and replays it. An already-valid index
also makes a replay fail rather than silently become a no-op. The automated guard is the fresh-schema assertion
that no index is `INVALID` after the concurrent build
(`crates/ma-store/tests/operations/worker_launch/schema.rs`), alongside the existing
`crates/ma-store/tests/workspace_fk.rs` check (§13).

- `launch_request_id IS NULL` is the manual key family, with today's long-lived, individually
  revocable semantics unchanged. `launch_request_id IS NOT NULL` marks a launch credential: same
  `ma_env_...` bearer, same route family, same `Scope::EnvironmentWork`, plus the launch attribution and
  the revocation rules of §10.
- `..._active_launch_uniq` makes revoke-then-issue provable: two active credentials for one launch
  cannot exist even under concurrent issue calls. The issuing transaction locks the launch row, so
  same-launch concurrent issues serialize into sequential rotations; if an insert still races the
  unique index, `unique_violation` is mapped to `launch_state_conflict`.
- The replacement authentication function appends the metadata so attribution stays a single
  pre-context lookup. `CREATE OR REPLACE FUNCTION` cannot change the column types a function returns, so the
  function is dropped and recreated with the same signature, the same attributes, and one extra output column:

```sql
DROP FUNCTION IF EXISTS runtide_authenticate_environment_key(bytea);

CREATE FUNCTION runtide_authenticate_environment_key(p_key_hash bytea)
RETURNS TABLE (
    id text,
    workspace_id text,
    environment_id text,
    launch_request_id text
)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = public, pg_temp
AS $$
    SELECT ek.id, ek.workspace_id, ek.environment_id, ek.launch_request_id
    FROM environment_keys ek
    WHERE ek.key_hash = p_key_hash
      AND ek.revoked_at IS NULL
$$;
```

Three properties are preserved deliberately: the parameter type `(bytea)` is unchanged so the function
signature is identical, `SECURITY DEFINER` with `SET search_path = public, pg_temp` is copied verbatim from
the 0014 definition, and the first three output columns keep their names and types. The previous binary runs
`SELECT id, workspace_id, environment_id FROM runtide_authenticate_environment_key($1)`, which resolves
against the four-column `RETURNS TABLE` exactly as before, so the swap is safe inside the migration's
transaction: concurrent polls wait on the catalog entry for the duration of the statement and then see the new
definition.

`DROP FUNCTION` drops its grants with it, so the `REVOKE ALL ON FUNCTION runtide_authenticate_environment_key(bytea) FROM
PUBLIC` plus `GRANT EXECUTE` to the migration owner and (when the role exists) `runtide_app` statements from
0014 are re-applied verbatim in 0062 after the `CREATE`, inside the same transaction, using the same guarded
`DO $$` block shape migrations 0014/0021/0054 use. There is no state in which the function exists ungranted to
the application role.

`ma-store` `authenticate_environment_key` keeps returning an `AuthContext` unchanged
(`Principal::EnvironmentKey { id }`, `Binding::Environment`); the launch metadata is resolved inside the
poll statement (§7.2), so no domain or wire type gains a field and no extra round trip is added to the
poll hot path.

### 2.5 Presence and self-reported labels (`environment_work_workers`)

```sql
ALTER TABLE environment_work_workers
    ADD COLUMN launch_request_id text,
    ADD COLUMN worker_type text,
    ADD COLUMN sandbox_provider text,
    ADD COLUMN runtime_version text;
```

No new index: the existing primary key, `environment_work_workers_env_idx
(workspace_id, environment_id, last_polled_at)`, and the retention index from migration 0059 already
serve every query in this design (presence is read per Environment, never searched globally by launch).
`launch_request_id` is an attribution label, not a foreign key: the poll path upserts this table on
every request, and a foreign key would put a row lock on the launch row in the hottest worker path.
Retention (§11.2) removes stale rows and launch history independently.

The upsert changes from a throttled no-op to a throttled-`last_polled_at`, always-attribution form so a
manual poll or a fast poll cannot erase a recorded launch attribution (§7.3).

### 2.6 Per-Workspace cap (`workspace_limits`)

```sql
ALTER TABLE workspace_limits
    ADD COLUMN max_active_workers integer
        CHECK (max_active_workers IS NULL OR max_active_workers >= 0);
```

Effective cap = `workspace_limits.max_active_workers` when the row and the value are set, otherwise
`MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` (§9). This mirrors how `max_active_sessions` already works:
the value is written through `PUT /v1/runtide/admin/limits`, validated in `validate_limits` with the
same non-negative rule, serialized by `SELECT ... FROM workspace_limits WHERE workspace_id = $1 FOR
UPDATE` (the same trick `sessions/lifecycle.rs` uses so two concurrent creates cannot both pass), and
surfaced in the admin limits response.

### 2.7 Churn rate-limit lane

`Store::check_rate_limit` (`crates/ma-store/src/usage/limits.rs`) already implements a durable fixed-window
counter on `workspace_rate_windows (workspace_id, window_start, request_count)`: one
`INSERT ... ON CONFLICT (workspace_id, window_start) DO UPDATE SET request_count = ... + 1 RETURNING
request_count, retry_after` in a 60-second window, compared against `workspace_limits.requests_per_minute`.
This lane needs exactly that mechanism with a different threshold over a subset of routes, so it reuses the
statement shape in a table of its own:

```sql
CREATE TABLE workspace_rate_lane_windows (
    workspace_id    text NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    lane            text NOT NULL CHECK (lane IN ('worker_launch')),
    window_start    timestamptz NOT NULL,
    request_count   integer NOT NULL DEFAULT 0 CHECK (request_count >= 0),
    PRIMARY KEY (workspace_id, lane, window_start)
);
```

`lane` is in the key from the first release even though exactly one lane exists, because a second lane (for
example session-creation churn) is the only foreseeable reason to revisit this table, and adding a column to
a populated primary key is the migration this design otherwise performs twice. No secondary index: the
primary key answers the upsert lookup, and the window-scan index on the existing counter was deliberately
removed as dead in migration 0041 (a store test asserts it stays gone), so a scan by `window_start` alone is
not a shape this repository queries.

Why not add a `lane` column to `workspace_rate_windows` instead: that table's primary key is the conflict
target of the existing limiter's statement. Re-keying it to `(workspace_id, lane, window_start)` makes
`ON CONFLICT (workspace_id, window_start)` unmatchable, so the previous binary's rate limiter would fail the
moment the migration applied, which breaks the expand-only rule the rest of this migration obeys (§2.1); and
the alternative of keeping both unique keys is impossible because two lanes in the same minute would violate
a unique index on `(workspace_id, window_start)` alone. Duplicating one upsert statement is cheaper than a
two-release expand/contract dance for a counter, so `Store::check_rate_limit` stays exactly as it is and the
lane gets its own helper returning the same `RateLimitDecision { allowed, limit, request_count,
retry_after_seconds }`, with the same `to_timestamp(floor(epoch/60)*60)` window arithmetic, the same
`GREATEST(1, CEIL(...))` retry arithmetic, and the same decision struct, so the two limiters cannot drift in
behavior while neither can break the other; the test matrix (§13) pins that the pre-existing limiter's store
tests stay untouched and green, which is the assertion that the second limiter did not disturb the first.

Lane `worker_launch` counts, per Workspace: `POST /v1/environments`, `DELETE /v1/environments/{id}`,
`PUT .../worker-desired-state`, and `POST .../worker-retry`. `GET .../worker-status` is not in the lane. The
counter is incremented after authentication and before any mutation, including for a `PUT` that turns out to
be equivalent, so the limiter bounds arrival rate rather than state churn, and a rejected request that still
counted matches how the existing limiter behaves. Threshold:
`MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` (default 20), independent of `requests_per_minute`, so a Workspace
with no configured global limit still cannot churn Environment lifecycle forever; ADR 0067 requires the two
pinned Environment routes to be limited, and this is the only mechanism that does so without requiring a
Workspace limit to exist. Exceeding it returns the same `429` rate-limit envelope and `Retry-After` the pinned
surface already produces. The behavior difference on those two pinned routes is registered in
`docs/compatibility.md` (§11.4). Rows older than one day are deleted by the retention sweep (§11.2), which
bounds the table at roughly one row per Workspace per active minute.

### 2.8 RLS, launcher-plane policies, and grants

Every new table gets the standard forced workspace policy, written explicitly (the 0061 style) rather
than through the 0014 loop:

```sql
ALTER TABLE environment_worker_desired_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE environment_worker_desired_state FORCE ROW LEVEL SECURITY;
CREATE POLICY environment_worker_desired_state_workspace_isolation
    ON environment_worker_desired_state
    USING (workspace_id = current_setting('app.workspace_id', true))
    WITH CHECK (workspace_id = current_setting('app.workspace_id', true));
-- repeated for environment_worker_launches and workspace_rate_lane_windows
```

`environment_keys`, `environment_work_workers`, `workspace_limits`, `workspace_rate_windows`, and
`audit_log` keep their existing workspace policies; `ALTER TABLE ... ADD COLUMN` does not disturb them. Three of
those five also gain one additional launcher-plane policy each: `environment_keys` (restricted to launch-bound
credential rows), `environment_work_workers` (read-only presence), and `audit_log` (insert-only). The remaining
two, `workspace_limits` and `workspace_rate_windows`, gain nothing: the launcher lane has no reason to read a
Workspace's limits or rate counters, and §4.3's admission runs on the Workspace lane where the ordinary policy
already applies.

The internal launcher lane has no Workspace context, so instead of a cross-Workspace `SECURITY
DEFINER` write path it gets a permissive additional policy gated on a transaction-local GUC that only
the launcher lane sets (§5.2). Policies are permissive, so they OR with the workspace policy and change
nothing for ordinary Workspace traffic:

```sql
CREATE POLICY environment_worker_launches_launcher_plane
    ON environment_worker_launches FOR ALL
    USING (coalesce(current_setting('app.launcher_id', true), '') <> '')
    WITH CHECK (coalesce(current_setting('app.launcher_id', true), '') <> '');

CREATE POLICY environment_worker_desired_state_launcher_plane
    ON environment_worker_desired_state FOR SELECT
    USING (coalesce(current_setting('app.launcher_id', true), '') <> '');

CREATE POLICY environment_keys_launcher_plane
    ON environment_keys FOR ALL
    USING (coalesce(current_setting('app.launcher_id', true), '') <> ''
           AND launch_request_id IS NOT NULL)
    WITH CHECK (coalesce(current_setting('app.launcher_id', true), '') <> ''
                AND launch_request_id IS NOT NULL);

CREATE POLICY environment_work_workers_launcher_plane
    ON environment_work_workers FOR SELECT
    USING (coalesce(current_setting('app.launcher_id', true), '') <> '');

CREATE POLICY audit_log_launcher_insert
    ON audit_log AS PERMISSIVE FOR INSERT
    WITH CHECK (coalesce(current_setting('app.launcher_id', true), '') <> '');
```

Why these five and no more:

- the launcher lane reads desired state but never writes it (`FOR SELECT`);
- it must write launch rows (claim/report/supersede bookkeeping) and credential rows (revoke-then-issue);
- the `environment_keys` policy carries `launch_request_id IS NOT NULL` in **both** clauses so the lane can
  only ever see and change launch-bound credentials. A manually issued environment key is unreachable from a
  GUC-bearing transaction: it cannot be read, revoked, or written, and an attempt to insert a row with
  `launch_request_id IS NULL` from that transaction fails the `WITH CHECK`. Without the qualifier the lane's
  credential writes would technically cover every manual key in every Workspace, which no operation of §5.3
  ever needs;
- `environment_work_workers` gets `FOR SELECT` because the snapshot's adoption decision needs to know whether
  a launch's worker is currently polling (§5.7). This is the one table read across Workspaces by the lane, and
  the row set is presence metadata only: Environment and Worker identifiers, `last_polled_at`, and the four
  attribution/label columns of §2.5. No Session, message, work-item, or credential content exists in this
  table, and the policy is read-only, so an `INSERT`, `UPDATE`, or `DELETE` from a GUC-bearing transaction is
  refused (`42501`) even though the presence upsert of §7.3 writes the same table on the Workspace lane;
- on `audit_log` it gets INSERT only, so a GUC-bearing transaction cannot read another Workspace's audit
  rows;
- `environments`, `sessions`, `environment_work`, `workspace_rate_windows`, and every other Workspace-owned RLS
  table get nothing, so a GUC-bearing transaction cannot read Workspace content even by accident. `workspaces`
  is the tenant root: it has no `workspace_id` column and no RLS policy today (the server reads it pre-context
  for `get_workspace`), so it is not a table a policy could narrow. The claim and snapshot paths therefore never
  query `environments` or `workspaces` at all; the denormalized `state_gate` (§2.2) plus the terminal
  transitions driven by the archive transactions are what fence a stale request, and an implementation review
  that adds a `workspaces` or `environments` read to the launcher lane must be rejected rather than granted a
  new policy.

The rejected alternative was to drop presence out of the snapshot and decide adoption purely from a provider
`inspect`/list probe (§8.3). It would have kept the policy count at four, but it makes correct multi-replica
convergence depend on every provider implementing a reliable resource listing, and the repository already
records the worker's own observation of liveness in `environment_work_workers`; making the launcher re-derive
it from provider side channels would be the less reliable of the two sources.

`app.launcher_id` is only ever set by `Store::begin_launcher_tx(launcher_id)`, which runs
`SELECT set_config('app.launcher_id', $1, true)` inside the same transaction it returns (transaction-local,
`is_local = true`, exactly the ADR 0034 rule so a pooled backend never retains the setting). No handler
passes user-controlled text to that function: the value is the configured launcher credential id
(`default`, or `credential-2` for a second accepted hash), and a unit test asserts that
`set_config('app.launcher_id'` appears only in that helper.

Grants follow 0061 (`REVOKE ALL ... FROM PUBLIC` unconditionally, role grants guarded by
`IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = ...)`):

| Table | `runtide_app` | `runtide_bg` |
| --- | --- | --- |
| `environment_worker_desired_state` | `SELECT, INSERT, UPDATE, DELETE` | none |
| `environment_worker_launches` | `SELECT, INSERT, UPDATE, DELETE` | `SELECT, UPDATE` (presence sweep only) |
| `workspace_rate_lane_windows` | `SELECT, INSERT, UPDATE, DELETE` | `DELETE` (retention sweep only) |
| `environment_keys` | unchanged | `SELECT, UPDATE, DELETE` (presence/revocation sweeps and launch-credential retention) |
| `environment_work_workers`, `workspace_limits`, `workspace_rate_windows`, `audit_log` | unchanged | unchanged |

The existing tables need no grant change except `environment_keys`: `runtide_bg` receives `SELECT, UPDATE,
DELETE` there because presence-expiry and terminal-failure sweeps revoke launch credentials and retention
deletes expired revoked launch credentials. `environment_work_workers` stays unchanged: the launcher lane runs
as `runtide_app`, which already holds `SELECT` there for the queue-statistics and poll paths, so the new policy
of §2.8 widens *row visibility under the launcher GUC* and nothing else. Existing grants are not re-granted,
which keeps the migration's privilege statements reviewable as "three new tables plus one background
`environment_keys` grant".

### 2.9 Identifiers

`ma-api::IdPrefix` gains `WorkerLaunch => "launch"` (with the existing `display_matches_as_str`
duplicate-prefix test extended). `worker_id` for an auto-launched worker is derived, not random:
`ma-worker-launcher-<last 12 characters of launch_request_id>`, which is stable across launcher
restarts for the same launch request (so the worker's own startup orphan reconciliation can remove the
containers of its predecessor, per the `ma-worker` design) and unique across launch requests (time-ordered
UUIDv7 identifiers carry their creation timestamp in the leading characters, so the trailing characters
are the distinguishing ones). It is validated as a container-label value before use.

## 3. Domain model (`ma-domain`)

Pure types, no I/O, in `crates/ma-domain/src/worker_launch.rs`:

```rust
pub enum WorkerDesiredState { Running, Stopped }

pub enum WorkerLaunchState { Requested, Provisioning, Online, Failed, Stopped }

pub enum LaunchTerminalReason {
    Superseded,
    DesiredStopped,
    EnvironmentArchived,
    WorkspaceArchived,
    FailureThreshold,
    LauncherReported,
}

pub enum LauncherReportEvent {
    WorkerStarted,
    Adopted,
    Progress,
    WorkerFailed,
    Release,
    Stopped,
}

pub struct LaunchBackoffConfig {
    pub initial_ms: u64,
    pub max_ms: u64,
    pub failure_threshold: i32,
}

impl LaunchBackoffConfig {
    /// Deterministic bounded delay: `min(max, initial * 2^(consecutive_failures - 1))`
    /// scaled by a factor in `[0.5, 1.0)` derived from `launch_request_id` and the
    /// attempt number, so tests can assert the exact value while distinct environments
    /// still de-synchronize their retries.
    pub fn delay_ms(&self, launch_request_id: &str, consecutive_failures: i32) -> u64;
}
```

Jitter is a hash, not a random draw: the factor is `0.5 + 0.5 * (n mod 1000 / 1000)`, where `n` is the first
four bytes (big-endian) of the SHA-256 digest of `<launch_request_id>:<consecutive_failures>`. The server is the
only evaluator, so no second copy of the curve exists in the launcher and the value is identical on every
replica. Tests assert `delay_ms` exactly and assert the `[0.5 d, d]` bound property over generated ids.

The hash means `crates/ma-domain/Cargo.toml` gains one dependency, `sha2.workspace = true`, already declared at
the workspace root and already used by `ma-api` (which hashes ids in a crate with no I/O either), `ma-store`,
`ma-server`, `ma-harness`, and `ma-worker`. That is the cheaper of the two options the review allowed: the
alternative, taking a precomputed jitter factor as a parameter and hashing in `ma-store`, splits one pure
function across two crates so that the config type and its curve test no longer live together, and it buys
nothing, because `scripts/check-dependency-hygiene.py` fail-closes *workspace* edges
(`ARCH_ALLOWED_WORKSPACE_DEPS["ma-domain"]` stays `(set(), set())` — the crate gains no internal dependency)
and confines external crates only through the named `CONTROLLED_EXTERNAL_DEPS` list, which does not mention
`sha2`. `ma-domain` remains pure: hashing is arithmetic over a string, with no I/O and no clock.

`ErrorCode` (in `crates/ma-domain/src/identity.rs`) gains these variants and `as_str()` values, which are
the stable `details.error_code` strings on the Workspace surface:

| Variant | Wire value | Used by |
| --- | --- | --- |
| `WorkerLaunchDisabled` | `worker_launch_disabled` | extension write routes when the launcher lane is not configured |
| `WorkerDesiredStateInvalid` | `worker_desired_state_invalid` | `PUT` body validation |
| `WorkerProfileInvalid` | `worker_profile_invalid` | `PUT` body validation |
| `WorkerActiveQuotaExceeded` | `worker_active_quota_exceeded` | cap admission on `PUT` and `worker-retry` |
| `WorkerLaunchQueueFull` | `worker_launch_queue_full` | global queue bound on `PUT` and `worker-retry` |
| `WorkerLaunchRateLimited` | `worker_launch_rate_limited` | churn lane (also the pinned Environment create/delete routes) |
| `WorkerLaunchContended` | `worker_launch_contended` | admission advisory-lock timeout (§4.3), retryable |
| `WorkerDesiredStopped` | `worker_desired_stopped` | `worker-retry` while desired state is stopped |
| `EnvironmentArchived` | `environment_archived` | extension write routes on an archived Environment |

Internal launcher errors reuse `ApiError::with_error_code` with literal codes: `launcher_unauthorized`,
`launch_not_found`, `launch_lease_lost`, `launch_not_claimable`, `launch_state_conflict`, and
`launch_disabled`, plus `launch_event_invalid` for an unrecognized `event`. They are tabulated in §5.9 and
registered in `docs/compatibility.md` as internal-surface codes, not Workspace-surface codes.

## 4. Extension API (Workspace surface)

### 4.1 Routes, auth, audit, and limits

Registered on the `v1` router in `crates/ma-http/src/router.rs`:

| Route | Handler | Permission |
| --- | --- | --- |
| `PUT /v1/runtide/environments/{environment_id}/worker-desired-state` | `handlers::worker_launch::put_desired_state` | `Scope::WorkspaceWrite` + `Permission::ResourceWrite` (existing `authorize_rbac` rule for non-admin, non-GET) |
| `GET /v1/runtide/environments/{environment_id}/worker-status` | `handlers::worker_launch::status` | `Permission::ResourceRead` |
| `POST /v1/runtide/environments/{environment_id}/worker-retry` | `handlers::worker_launch::retry` | `Permission::ResourceWrite` |

Consequences of the existing middleware, all verified rather than assumed:

- Workspace API keys and OIDC-authenticated active members reach these routes; `ma_env_...` and
  `ma_st_...` credentials do not, because `work_access()` only matches `/environments/{id}/work...`
  paths and an environment key on any other path gets `permission_error`.
- Cross-Workspace and unknown Environment ids return `404 not_found_error` (workspace-scoped lookup,
  AGENTS rule 13).
- `Idempotency-Key` is accepted on the two write routes by the existing idempotency pipeline
  (`authorize_idempotent_write` passes for a workspace-write key) and is deliberately not in
  `is_secret_issuance_path`.
- Every successful write, and every rejected write on the admin path family, keeps the existing audit
  behavior; these routes add the explicit actions in §11.1.
- The churn lane (§2.7) runs first on the two write routes.
- `GET /v1/runtide/context` gains one additive capability field,
  `"worker_launch": {"enabled": <bool>}`, so callers can decide whether to write desired state. It
  exposes no profile list: profile discovery stays out of scope per ADR 0067.
- When the deployment has no launcher plane configured (`MA_WORKER_LAUNCH_ENABLED=false`, §9), the two
  write routes return `409 conflict_error` + `worker_launch_disabled` and the read route keeps working,
  so a manual-worker deployment never accumulates desired state that nobody will ever serve.

### 4.2 `PUT .../worker-desired-state`

Request:

```json
{"desired_state": "running", "profile": "docker-python"}
```

`desired_state` is required and one of `running`/`stopped`. `profile` is optional; omitted or `null`
resolves to `MA_WORKER_LAUNCH_DEFAULT_PROFILE`. A supplied profile must match
`^[a-z0-9][a-z0-9._-]{0,63}$`. The server stores the profile name only and never validates it against
anything: an unknown profile is a launcher-side condition reported as a launch failure (§8.4, §9.4), not an
input error.

Response `200`:

```json
{"environment_id": "env_...", "desired_state": "running", "profile": "docker-python", "revision": 3}
```

Rules:

- **Equivalence.** Identical `(desired_state, profile)` against the stored row is a pure no-op: no
  revision increment, no launch row, no credential change, no audit row, no cap admission. It is still
  counted by the churn lane. Repeating an equivalent `PUT` while a launch is `failed` never retries.
- **Change.** Any difference increments `revision` by exactly 1 and performs one of the §6.2 transitions
  atomically, including audit.
- **Concurrent writers.** The desired-state row is locked `FOR UPDATE` first among the launch rows, so
  two racing writes serialize and each observes the other's revision; the revision counter never skips
  or regresses.
- The write is rejected with `409 conflict_error` + `environment_archived` when the Environment is
  archived, and with the existing archived-workspace error when the Workspace is archived.

### 4.3 Admission: the per-Workspace active cap and the global queue bound

The slot count for a Workspace is the number of distinct Environments whose **current** launch occupies
a slot:

```sql
SELECT count(*)::bigint
FROM environment_worker_launches
WHERE workspace_id = $1
  AND is_current
  AND state IN ('requested','provisioning','online')
  AND environment_id <> $2;
```

`..._active_uniq` guarantees one row per Environment contributes to that count. Admission is required
only when the transition needs a slot that the Environment does not already hold, evaluated under
`SELECT max_active_workers FROM workspace_limits WHERE workspace_id = $1 FOR UPDATE` inside the same
transaction (a missing row or null value means "use the deployment default"):

| Current launch | Requested change | Slot needed | Notes |
| --- | --- | --- | --- |
| none, or terminal `failed`/`stopped` | desired `running` | yes | first launch, retry-shaped relaunch |
| `requested`/`provisioning`/`online` | equivalent `PUT` | no | no-op, no admission at all |
| `requested`/`provisioning`/`online` | profile change | no | supersedes in the same transaction and replaces the same slot |
| `requested`/`provisioning`/`online` | desired `stopped` | no | releases the slot |
| `failed`/`stopped` | profile change | yes | same rule as `worker-retry` |
| `failed`/`stopped` | `worker-retry` | yes | never allocates a second slot for the same Environment |
| `requested`/`provisioning`/`online` | `worker-retry` | no | idempotent, no allocation |

Rejection is `429 rate_limit_error` + `worker_active_quota_exceeded` with a `Retry-After` header of 1
second. Reaching the queue bound (`count(*) FROM environment_worker_launches WHERE state = 'requested'`
across all Workspaces) is `429 rate_limit_error` + `worker_launch_queue_full`. Because forced workspace RLS
hides other Workspaces' launch rows from the application role, the write path reads that aggregate through
the read-only `SECURITY DEFINER` helper `runtide_worker_launch_queue_depth()` (count only, no row data).
A cap of `0` rejects every running transition, which is the documented way to park a Workspace without
disabling the feature.

**Admission and claim share one cluster-wide critical section.** The per-Workspace `workspace_limits` row lock
serializes the slot count for one Workspace, and nothing else: two `PUT` calls for two different Workspaces
could each read `queue = bound - 1` and both insert, and a `PUT` that terminalizes a launch could race the
claim path's active count. The two aggregates the feature promises to enforce are therefore taken under one
transaction-scoped advisory lock on a single fixed key, identical to the one the claim path takes (§5.4 step
0), and always as the first statement of the transaction, before any row lock:

```sql
SELECT set_config('lock_timeout', '2s', true);
SELECT pg_advisory_xact_lock(hashtextextended('runtide:worker_launch_admission', 0));
```

One key for both paths, not two, is the point: with separate keys a write transaction and a claim transaction
could each hold one and read a counter the other was about to move, which is the same race in a smaller
namespace. The cost is honest and bounded: every desired-state write, retry, and claim in the deployment passes
through one critical section whose duration is a handful of indexed statements plus one Workspace row lock. The
churn lane already caps writes at `MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` per Workspace (§2.7) and each
launcher replica claims once per `MA_LAUNCHER_RECONCILE_SECONDS`, so the section is entered a few times per
second per deployment, orders of magnitude below what a single Postgres lock can carry. If a deployment ever
approaches that, the growth path is stated now so nobody has to invent it under pressure: take a per-Workspace
key `hashtextextended('runtide:worker_launch_admission:' || workspace_id, 0)` *after* the global key for the
slot count, and keep only the two cluster-wide counts on the global key. Both orders would be legal SQL; the
documented order is always global-then-workspace, and an implementation that reverses it deadlocks.

A `lock_timeout` expiry (`55P03`) on this path is a retryable conflict, not a quota failure: `409
conflict_error` + `worker_launch_contended` with `Retry-After: 1`, the same treatment
`Store::lock_idempotency` gives its own advisory-lock timeout, and never reported as
`worker_active_quota_exceeded` or `worker_launch_rate_limited` because neither limit was reached.

### 4.4 `GET .../worker-status`

```json
{
  "environment_id": "env_...",
  "desired_state": "running",
  "effective_state": "running",
  "state_gate": "active",
  "profile": "docker-python",
  "revision": 3,
  "launch": {
    "launch_request_id": "launch_...",
    "state": "provisioning",
    "is_current": true,
    "revision": 3,
    "profile": "docker-python",
    "attempt_count": 2,
    "consecutive_failures": 1,
    "next_attempt_at": "2026-12-26T10:04:11Z",
    "lease_owner": "launcher-a",
    "lease_expires_at": "2026-12-26T10:03:40Z",
    "worker_id": "ma-worker-launcher-1a2b3c4d5e6f",
    "provider_ref": "1f2e3d",
    "credential_active": true,
    "last_error_code": "process_exit",
    "last_error_message": "worker exited with status 1",
    "first_online_at": "2026-12-26T09:58:02Z",
    "presence_last_seen_at": "2026-12-26T10:02:55Z",
    "presence_fresh": false,
    "cleanup_required": false,
    "blocked_by_launch_id": null,
    "waiting_for_cleanup": false,
    "terminal_reason": null,
    "requested_at": "2026-12-26T09:57:40Z",
    "updated_at": "2026-12-26T10:02:55Z"
  },
  "workers": {
    "total": 2,
    "active": 1,
    "auto_online": false,
    "observed": [
      {
        "worker_id": "ma-worker-launcher-1a2b3c4d5e6f",
        "last_polled_at": "2026-12-26T10:02:55Z",
        "source": "auto",
        "launch_request_id": "launch_...",
        "worker_type": "managed",
        "sandbox_provider": "container",
        "runtime_version": "0.1.0"
      },
      {
        "worker_id": "ops-laptop-1",
        "last_polled_at": "2026-12-26T09:31:10Z",
        "source": "manual",
        "launch_request_id": null,
        "worker_type": null,
        "sandbox_provider": null,
        "runtime_version": null
      }
    ]
  }
}
```

- `launch` is `null` when the Environment has no launch row; `desired_state`/`revision` then report
  `stopped`/`0`.
- `workers.total`/`workers.active` reuse the existing `environment_work_stats` windows (300 s and 30 s)
  so the two views never disagree, and they count manual and auto workers together as general
  Environment availability. `auto_online` is the launch-scoped view (`launch.state == "online"`),
  reported separately and never merged into the counts.
- `observed[].worker_type`, `sandbox_provider`, and `runtime_version` are the self-reported values from
  §7.2 verbatim, or `null`. They are display data only: no branch of this design compares them with the
  profile and no `degraded` state exists.
- `presence_last_seen_at`/`presence_fresh` come from the presence row matching
  `(workspace_id, environment_id, launch_request_id)` with `last_polled_at` inside
  `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS`.
- `waiting_for_cleanup` is `true` when `blocked_by_launch_id` points at a launch whose `cleanup_required` is
  still set, which is the only state in which a `requested` launch cannot be claimed for a non-backoff
  reason. Superseded launches with pending cleanup are not listed separately; they are reachable through
  that id and are removed by the retention sweep of §11.2.
- No field ever carries credential material, the lease token, the launcher credential, provider
  configuration, or a plaintext error from a provider payload longer than 512 bytes (truncated at the
  boundary, full text only in server logs).

### 4.5 `POST .../worker-retry`

Body `{}`. Response `200` is the same object as `worker-status`.

| Current state | Result |
| --- | --- |
| desired `stopped` | `409 conflict_error` + `worker_desired_stopped` |
| current launch `requested`/`provisioning`/`online` | `200`, unchanged launch, audit `worker_launch.retry` with `details {"idempotent": true}`, no slot allocation |
| current launch `failed` | new launch row, same `revision`, new `launch_request_id`, `attempt_count`/`consecutive_failures`/`next_attempt_at`/`last_error_*` cleared, prior launch `is_current = false` in the same transaction, `blocked_by_launch_id` set when the prior launch may still own a provider resource, slot admission applied |
| current launch `stopped` | identical to the `failed` row above |
| no launch row | `409 conflict_error` + `worker_desired_stopped` (there is nothing to retry while nothing was ever requested) |

The API accepts `worker-retry` for a `failed` launch; the API deliberately also accepts the `stopped`
shape because a stopped launch is a legal relaunch point for automation.

### 4.6 Extension error table

| Condition | Status / envelope | `error.details.error_code` |
| --- | --- | --- |
| Unknown or cross-Workspace Environment, non-member | `404 not_found_error` | existing/omitted |
| Missing `workspace_write` scope or `ResourceWrite` action | `403 permission_error` | existing/omitted |
| Malformed body, unknown JSON field, bad `desired_state`, bad `profile` | `400 invalid_request_error` | `worker_desired_state_invalid`, `worker_profile_invalid` |
| Archived Environment | `409 conflict_error` | `environment_archived` |
| Archived Workspace | `403 permission_error` | `workspace_archived` (existing) |
| Desired stopped, retry requested | `409 conflict_error` | `worker_desired_stopped` |
| Per-Workspace active cap reached | `429 rate_limit_error` | `worker_active_quota_exceeded` |
| Global launch queue full | `429 rate_limit_error` | `worker_launch_queue_full` |
| Churn lane exceeded | `429 rate_limit_error` | `worker_launch_rate_limited` |
| Admission lock timeout (`55P03`) | `409 conflict_error` | `worker_launch_contended` |
| Launcher plane not configured | `409 conflict_error` | `worker_launch_disabled` |

Invisible resources never leak through a validation error: Environment existence is resolved before body
validation is reported.

## 5. Internal launcher API

### 5.1 Transport and credential

The launcher talks to `ma-server` over plain HTTPS with a dedicated bearer credential and no beta or
version headers. The server-side configuration is `MA_WORKER_LAUNCH_ENABLED` plus
`MA_WORKER_LAUNCH_CREDENTIAL_FILE` (preferred) or `MA_WORKER_LAUNCH_CREDENTIAL` (development only); the
file is a regular, non-symlink file with mode `0600` or stricter (same checks the worker applies to
`--environment-key-file`) containing one credential per line, where a line is either the plaintext
`ma_lau_...` value or a pre-hashed `sha256:<64 hex>` digest. At startup `ma-server` hashes each line
with the existing `hash_secret` (SHA-256) and keeps only the digests plus a stable label per line
(`default` for the first, `credential-2` for the second, ...) used as `launcher_id` for the RLS GUC and
audit actor. Plaintext never lands in the database, logs, audit details, or any response.

Every presented token is compared to every accepted digest with
`ring::constant_time::verify_slices_are_equal` over the SHA-256 digests, and comparison does not stop at
the first match, so neither the number of configured credentials nor their order is observable through
timing. Rotation is zero-downtime and file-only: append the new credential to the server file, roll the
server, switch the launcher to the new credential, remove the old line, roll the server again. No
`/internal/launcher/**` route can rotate the credential itself; it is deployment configuration.

`ma-server doctor` and `ma-server config check` report `worker_launch.enabled`, the accepted credential
count, the default profile name, the effective caps, and whether any current launch is stuck
(`state = 'requested'` older than the queue-age window, currently the configured lease TTL, or
`cleanup_required` older than the lease TTL), with no secret material.

### 5.2 Lane wiring

`/internal/launcher/**` is merged in `build_router_inner` outside the `/v1` nest, so it is neither the
pinned surface nor the Workspace extension surface, and `scripts/check-spec-surface.py` (which only
considers `/v1` paths) stays green. It gets its own `from_fn_with_state` middleware,
`middleware::launcher_pipeline`, layered after the shared `preauth_limit` limiter:

1. reject any method/path pair not in the closed set (§5.3) with `404 not_found_error`;
2. read `Authorization: Bearer ...`, hash it, and constant-time compare against the accepted digests
   (`401` + `launcher_unauthorized` otherwise, never a hint about which credential matched);
3. require `Content-Type: application/json` for the three POST routes;
4. attach the resolved `launcher_id`, run the handler inside
   `Store::begin_launcher_tx(launcher_id)` (or a `scoped_conn`-equivalent read transaction for the
   snapshot), and commit only after the handler returns a serializable result;
5. set `Cache-Control: no-store` on every response, including the credential issue response;
6. record `runtide_launcher_operations_total{operation,outcome}` and one structured `tracing` log line
   per operation carrying `workspace_id`, `environment_id`, `launch_request_id`, `operation`,
   `lease_generation`, and outcome. Never the credential, the lease token, or a worker credential.

`X-Forwarded-For` is not consulted (consistent with the pre-auth limiter). Ingress and NetworkPolicy must
restrict `/internal/launcher/**` to the launcher namespace/pod set; `docs/helm.md` and
`docs/deployment-topology.md` record that requirement (§11.4).

### 5.3 Closed operation set

| Method and path | Purpose | Requires |
| --- | --- | --- |
| `POST /internal/launcher/claims` | claim the next eligible launch requests under a lease | launcher credential |
| `POST /internal/launcher/launches/{launch_request_id}/reports` | report progress, failure, adoption, release, or completed cleanup; every accepted call except a terminal one extends the lease (§5.5) | live lease |
| `POST /internal/launcher/launches/{launch_request_id}/credentials` | issue or rotate the worker credential for a claimed launch (revoke-then-issue) | live lease |
| `GET /internal/launcher/snapshot` | bounded reconciliation snapshot for the reconcile loop and the orphan reaper | launcher credential |

That is the whole surface. There is no desired-state write, no Environment or Workspace read, no key
list, no provider command channel, and no health/readiness route (the launcher exposes its own probes).

**`POST /internal/launcher/claims`** request `{"limit": 4}` (`limit` optional, clamped to `1..=8`;
optional `lease_owner` string, also accepted as an `x-launcher-id` header). Response `200`:

```json
{
  "launches": [
    {
      "launch_request_id": "launch_...",
      "workspace_id": "ws_...",
      "environment_id": "env_...",
      "revision": 3,
      "profile": "docker-python",
      "state": "provisioning",
      "cleanup_only": false,
      "worker_id": "ma-worker-launcher-1a2b3c4d5e6f",
      "provider_ref": null,
      "lease_token": "ltr_...",
      "lease_owner": "launcher-a",
      "lease_generation": 4,
      "lease_ttl_seconds": 60,
      "lease_expires_at": "2026-12-26T10:04:40Z",
      "next_attempt_at": null,
      "attempt_count": 1,
      "consecutive_failures": 1,
      "last_error_code": "process_exit",
      "last_error_message": "worker exited with status 1",
      "credential_active": false,
      "labels": {
        "runtide-workspace-id": "ws_...",
        "runtide-environment-id": "env_...",
        "runtide-launch-request-id": "launch_...",
        "runtide-profile": "docker-python"
      }
    }
  ],
  "queue_depth": 7,
  "global_active": 12,
  "global_cap": 32
}
```

`lease_owner` is the launcher-supplied stable identity (`MA_LAUNCHER_ID`, default the hostname), used
only for operators; the server accepts it in the claim body as `lease_owner` or in the `x-launcher-id`
header and defaults it to the accepted credential's stable label (`default`, `credential-2`, ...).
The claim response is the launcher's source of truth for attempt and backoff state:
`next_attempt_at`, `attempt_count`, `consecutive_failures`, and `last_error_*` come straight from the row,
which is what makes a reclaim by another replica safe.

**The lease TTL is server-owned and appears only in this response.** The server computes it from
`MA_WORKER_LAUNCH_LEASE_SECONDS` (clamped to `15..=900`, §9.1) and returns it as `lease_ttl_seconds` next to
`lease_expires_at`, and the report response echoes the same pair after any extension. The launcher has no
lease-TTL configuration and sends none: it renews at `max(1s, lease_ttl_seconds / 3)` after each accepted
report (§9.3), which is a derived value, not a second threshold. A request-side TTL would have created exactly
the disagreement this feature is required to avoid — two replicas of the same deployment holding different
views of how long a claim lasts — and the server is the only party that can honor a lease, so it is also the
only party that may set its length. An out-of-range configured value is clamped at startup and reported by
`ma-server config check` (§5.1); the launcher never learns that a clamp happened because it only ever sees the
result.

**`POST .../reports`** request:

```json
{
  "lease_token": "ltr_...",
  "event": "worker_failed",
  "worker_id": "ma-worker-launcher-1a2b3c4d5e6f",
  "provider_ref": "1f2e3d",
  "error_code": "process_exit",
  "error_message": "worker exited with status 1"
}
```

Response `200` is the launch projection (`state`, `attempt_count`, `consecutive_failures`,
`next_attempt_at`, `lease_ttl_seconds`, `lease_expires_at`, `lease_generation`, `cleanup_required`,
`last_error_*`), so the launcher learns the current TTL and renew cadence from every accepted report as well as
from a claim (§5.3). An unrecognized `event`, a `worker_id` or `provider_ref` that fails label validation
(`^[A-Za-z0-9._-]{1,128}$`, with an empty value treated as absent), or a malformed body is
`400 invalid_request_error` + `launch_event_invalid` (no state is written); the launcher trims provider
stdout before reporting `provider_ref`, and the store rejects invalid or overlong values rather than storing
unbounded provider text. An `error_code` outside the closed set of §9.4 is accepted but stored as
`provider_error` with the presented string kept in the message, and an `error_code` or `error_message` over its
bound is truncated rather than rejected.

**`POST .../credentials`** request `{"lease_token": "ltr_..."}`.
Response `200` (and `Cache-Control: no-store`):

```json
{
  "launch_request_id": "launch_...",
  "credential_id": "envkey_...",
  "environment_key": "ma_env_...",
  "environment_id": "env_...",
  "revoked_credential_id": "envkey_...",
  "issued_at": "2026-12-26T10:01:02Z"
}
```

This is the only response in the entire system that carries a plaintext worker credential; it is
returned exactly once and never stored, logged, or audited (audit records `credential_id` only).

**`GET /internal/launcher/snapshot?limit=200&cursor=<opaque>`** response:

```json
{
  "launches": [
    {
      "launch_request_id": "launch_...",
      "workspace_id": "ws_...",
      "environment_id": "env_...",
      "revision": 3,
      "profile": "docker-python",
      "state": "stopped",
      "is_current": true,
      "desired_state": "stopped",
      "effective_desired_state": "stopped",
      "state_gate": "workspace_archived",
      "cleanup_required": true,
      "blocked_by_launch_id": null,
      "worker_id": "ma-worker-launcher-1a2b3c4d5e6f",
      "provider_ref": "1f2e3d",
      "labels": {"runtide-launch-request-id": "launch_...", "runtide-environment-id": "env_..."},
      "next_attempt_at": null,
      "lease_expires_at": null,
      "credential_active": false,
      "presence_last_seen_at": "2026-12-26T10:02:55Z",
      "requested_at": "2026-12-26T09:57:40Z",
      "updated_at": "2026-12-26T10:05:10Z"
    }
  ],
  "next_cursor": null,
  "server_time": "2026-12-26T10:06:00Z"
}
```

`limit` is clamped to `1..=500`; rows are ordered by `(requested_at, id)` with a keyset cursor, so a
snapshot call is bounded in both rows and bytes. Only launch and launch-adjacent fields appear: no
Environment config or metadata, no Session data, no credential rows, no counts of other Workspaces.
`credential_active` is a boolean, never a key.

### 5.4 Claim semantics

One `begin_launcher_tx` transaction, four steps, so that each branch reaches its own partial index and the
global cap is a hard limit rather than a best-effort count:

```sql
-- step 0: one cluster-wide admission section, the same key the extension write path takes (§4.3)
SELECT set_config('lock_timeout', '2s', true);
SELECT pg_advisory_xact_lock(hashtextextended('runtide:worker_launch_admission', 0));

-- step 1: cleanup rows first; they consume nothing and they unblock replacements.
-- A failed row keeps its state here: cleanup is not a restart.
SELECT l.id
FROM environment_worker_launches l
WHERE l.state IN ('stopped','failed') AND l.cleanup_required
ORDER BY l.finished_at, l.id
LIMIT $cleanup_batch FOR UPDATE OF l SKIP LOCKED;

-- step 2: work rows, only while the shared cap has headroom
SELECT count(*) FROM environment_worker_launches
WHERE is_current AND state IN ('provisioning','online');

SELECT l.id
FROM environment_worker_launches l
LEFT JOIN environment_worker_desired_state d
  ON d.workspace_id = l.workspace_id AND d.environment_id = l.environment_id
WHERE l.is_current
  AND coalesce(d.desired_state, 'stopped') = 'running'
  AND coalesce(d.state_gate, 'active') = 'active'
  AND (l.blocked_by_launch_id IS NULL
       OR NOT EXISTS (SELECT 1 FROM environment_worker_launches b
                      WHERE b.id = l.blocked_by_launch_id AND b.cleanup_required))
  AND (l.next_attempt_at IS NULL OR l.next_attempt_at <= now())
  AND (l.state = 'requested'
       OR (l.state IN ('provisioning','online')
           AND (l.lease_expires_at IS NULL OR l.lease_expires_at <= now())))
ORDER BY l.requested_at, l.id
LIMIT $work_batch FOR UPDATE OF l SKIP LOCKED;

-- step 3: one lease assignment over the union of the two id sets, with a
-- distinct lease token per row so each lease stays bound to one launch
UPDATE environment_worker_launches l
SET lease_owner = $3, lease_token_hash = t.lease_hash, lease_expires_at = $4,
    lease_generation = l.lease_generation + 1,
    state = CASE WHEN l.state = 'requested' THEN 'provisioning' ELSE l.state END,
    claimed_at = COALESCE(l.claimed_at, $5),
    updated_at = $5
FROM unnest($1::text[], $2::bytea[]) AS t(id, lease_hash)
WHERE l.id = t.id
RETURNING l.*;
```

Rules that follow:

- **Global cap.** Step 0 makes the count in step 2 and the lease assignment in step 3 atomic across all server
  processes and launcher replicas, which is what turns ADR 0067's "enforced by the server at claim time across
  all homogeneous launcher replicas" into a real bound instead of a race. It is the same
  `set_config('lock_timeout', ..., true)` plus `pg_advisory_xact_lock(hashtextextended(...))` idiom that
  `Store::lock_idempotency` already uses, taken here inside the launcher-lane transaction rather than on the
  dedicated lock pool, because the same transaction must write the lease. The key is the one the extension
  write path takes for admission (§4.3), which is what makes the global cap, the queue bound, and the
  per-Workspace slot count mutually consistent instead of each racing the others. `$work_batch` is
  `min(claim_batch, global_cap - active)`, so
  `active >= global_cap` with no cleanup row returns `{"launches": []}` regardless of queue depth. SQLSTATE
  `55P03` from the lock timeout also returns an empty response rather than an error: no lease was taken, so
  the launcher simply retries on its next reconcile tick.
- **What the cap counts.** `active` is every **current** launch in `provisioning` or `online`, counted
  whatever its lease says. Lease liveness is deliberately not part of it: a holder that pauses, loses its
  connection for one tick, or is between renewals still has a worker running, and a cap that counted live
  leases alone would hand that slot to another replica for the length of a TTL and let the deployment exceed
  its own bound under exactly the load the bound exists for. A slot is released only when the row stops
  occupying one: it becomes terminal (`worker_failed` at the threshold, `unknown_profile`, a stop, a supersede,
  an archive) or the presence sweep terminalizes it (§6.4.7); the `release` report leaves the state at
  `provisioning`/`online` precisely so a handover does not double-count the running worker.
  `is_current` keeps the count aligned with `..._active_uniq`, and the count is served by the same partial
  index the claim scan uses.
- **Per-Environment singleflight.** `..._current_uniq` plus `FOR UPDATE SKIP LOCKED` means two replicas
  can never both hold the same launch, and one launch is the only current row for its Environment.
- **Reclaim.** A `provisioning` or `online` launch with `lease_expires_at IS NULL` or in the past is
  claimable by any homogeneous replica; the new `lease_generation` fences the previous holder.
- **Cleanup claims, including on `failed` rows.** A `stopped` **or `failed`** launch with `cleanup_required`
  is claimable by *any* homogeneous replica, current or superseded, and is returned with `cleanup_only: true`.
  This is what closes the loop ADR 0067 requires: a launch that crash-looped to `failed` after a worker had
  started owns a provider resource, and without a cleanup path for a `failed` row nothing would ever stop it
  and the replacement launch created by `worker-retry` would sit `blocked_by_launch_id` forever. Three things
  keep this from becoming a restart channel: step 3's `state` expression only maps `requested` →
  `provisioning`, so a cleanup claim cannot move a terminal row back to a live state; the `stopped` report that
  clears the flag leaves `failed` as `failed` (§5.5); and a `failed` row accepts no other event, so a holder
  cannot report `worker_started` or request a credential for it (§5.6 rejects `failed` outright). The relaxed
  `CHECK` of §2.3 is what lets the cleanup pass hold a lease on a `failed` row at all, and it is scoped to
  `cleanup_required` so no other report can ever be made against a failed launch.
- **Plan shape.** Steps 1 and 2 are separate statements so each uses its own partial index
  (`..._cleanup_idx` and `..._claim_idx`) instead of forcing an `OR` across two partial predicates; the test
  matrix asserts with `EXPLAIN` that neither branch scans the launch table unbounded.
- **Step 1 ignores intent on purpose.** No `desired_state`, `state_gate`, `next_attempt_at`, or `is_current`
  predicate appears in step 1: an archived, deleted, or superseded launch still owns a provider resource that
  has to be collected, and a launch waiting out its backoff is still entitled to have its orphan collected,
  so cleanup is the one operation never fenced by intent or by timing. It is ordered first and served by
  `..._cleanup_idx`, so a pending cleanup is collected before new work consumes the same replica's capacity.
- **No hidden state.** A launch whose blocker still needs cleanup, whose `next_attempt_at` is in the future,
  whose gate is not `active`, or whose desired state is not `running` is simply absent from the response, and
  `queue_depth` still reports it so the launcher can log why it is idle.

`429` is never returned here; emptiness is the normal "nothing to do / no headroom" answer.

### 5.5 Report events and their exact effects

Every accepted report **except a terminal transition** extends the lease by `lease_ttl_seconds` from now,
which is how the launcher renews without a fifth operation. The exceptions are exactly the reports that clear
the lease themselves, because extending a lease on a row that just stopped holding one would hand a live lease
back to the party that is finished with it: `worker_failed` when it lands on `failed`, and `stopped` always. A
`worker_failed` report below the threshold does extend the lease, since that launch is still being provisioned
by this holder. Every report requires the current lease: the handler locks the launch row, compares the
SHA-256 of the presented `lease_token` with `lease_token_hash`, and requires `lease_expires_at > now()`; a row
that does not exist in the launcher lane's view, a mismatched token, or an expired lease is `409
conflict_error` + `launch_lease_lost` with zero writes, which is what makes a stale owner harmless.

| `event` | Precondition | Writes |
| --- | --- | --- |
| `worker_started` | state `provisioning`, or `online` | `worker_id`, `provider_ref`, `claimed_at`; no counter change |
| `adopted` | state `provisioning` or `online` | `worker_id`, `provider_ref`, and `first_online_at` untouched; used when a claimant finds a live provider resource for this launch |
| `progress` | state `provisioning` or `online` | `updated_at`, lease extension only; carries optional `worker_id`/`provider_ref` to repair a lost earlier report |
| `worker_failed` | state `provisioning` or `online` | `attempt_count += 1`, `consecutive_failures += 1`, `last_error_code`, `last_error_message`; below threshold: `next_attempt_at = now() + delay_ms(...)`, state unchanged; at/above threshold: state `failed`, `terminal_reason = 'failure_threshold'`, `finished_at`, `cleanup_required = (worker_id IS NOT NULL OR provider_ref IS NOT NULL)`, lease cleared. `error_code = 'unknown_profile'` is the one code that is terminal on the first report regardless of the counter, with `terminal_reason = 'launcher_reported'` and no `next_attempt_at` |
| `release` | state `provisioning` or `online` | lease cleared (`lease_owner`, `lease_token_hash`, `lease_expires_at` null), state unchanged, `updated_at`; used on graceful launcher shutdown so another replica can take over |
| `stopped` | state `stopped`, or state `failed` with `cleanup_required` | `cleanup_required = false`, `finished_at = now()`, lease cleared. On a `stopped` row `terminal_reason` is preserved and the report is the only event that row accepts. On a `failed` row **only the cleanup flag clears**: `state` stays `failed`, `terminal_reason`, `last_error_*`, `attempt_count`, and `consecutive_failures` are untouched, and no `next_attempt_at` is written, so the failure remains visible while provider-resource cleanup is recorded. §5.4 step 1 is what leased this row, and no other event is accepted on a `failed` row |

`error_code` values are a closed set defined in §9.4: `process_exit`, `provider_error`, `boot_failure`,
`presence_timeout`, and `unknown_profile`. The launcher never sends a free-form code, and `error_message`
is truncated to 512 bytes at the boundary with the full text only in `tracing`.

### 5.6 Credential issue/rotate

One transaction: lock the launch row (`FOR UPDATE`, lease verified), reject unless the state is
`provisioning` or `online` and `is_current` (otherwise `409` + `launch_not_claimable`), then in the same
transaction `UPDATE environment_keys SET revoked_at = now() WHERE launch_request_id = $1 AND revoked_at
IS NULL RETURNING id`, then `INSERT` the new row (`generate_bearer("ma_env_")`,
`launch_request_id = $1`, `key_prefix`). The row lock serializes same-launch concurrent issues into
sequential revoke-then-issue rotations; `environment_keys_active_launch_uniq` remains the safety net if an
insert ever races the index, mapping the failure to `409` + `launch_state_conflict`, so the outcome is
still "exactly one active credential". Plaintext is returned to the caller and never persisted. Every
call revokes any active launch credential and issues a new one; the request body carries only
`lease_token`.

Revoked credentials stop authenticating on the next request because
`runtide_authenticate_environment_key` filters `revoked_at IS NULL`; existing work leases are unaffected
and stay governed by claim generation fencing (ADR 0001).

### 5.7 Snapshot

Single read-only transaction in the launcher lane: launch rows joined with their desired-state row plus
`cleanup_required` blockers, ordered by `(requested_at, id)` with a keyset cursor, `LIMIT` clamped, plus
`presence_last_seen_at` resolved by an `EXISTS`-style lateral against `environment_work_workers` for the
launch's own Environment. The snapshot is what the orphan reaper compares its local provider labels
against, and the only reason it carries `state_gate`, `desired_state`, and `effective_desired_state` is so
the launcher can decide "stop everything for this launch" without reading Workspace content.

That presence read is not incidental and it is not optional: it is authorized by
`environment_work_workers_launcher_plane` (§2.8), and it is the input to the adopted-instead-of-restart decision
of §8.4 step 3. Without it a replica that claims a launch whose worker is alive cannot tell that from a launch
whose worker died, and the ADR 0067 acceptance case "a second launcher replica converges on one active worker"
fails into double-starting. The two timeouts are what make the field decisive:

- `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` (30) is enforced at startup to be at most half
  `MA_WORKER_LAUNCH_LEASE_SECONDS` (60) (§9.1), and a live worker polls about once per second (§7.4). So
  `presence_last_seen_at` fresh while the lease is expired means the worker is alive and this launch merely
  changed hands → report `adopted`. The ratio is a validated invariant, not a default that happens to work: with
  a lease shorter than the presence window this branch would be reachable for a worker that is genuinely gone.
- Presence stale **and** lease expired means the worker stopped polling, so starting a new one is correct.
- Presence stale while `worker_id`/`provider_ref` are set is the case the reaper handles (§8.4 step 4), not the
  claim path.

The lateral is written `EXISTS`-style and selects `max(last_polled_at)` per launch Environment rather than
joining the presence table, so one Environment with several workers (manual plus auto, §7.4) cannot multiply
snapshot rows, and the read is the only cross-Workspace read the lane performs (§5.8).

### 5.8 Fencing and isolation rules (all testable)

- A lease is bound to exactly one `(workspace_id, environment_id, launch_request_id)`; there is no
  operation that takes a lease token and a different launch id, and the handler never derives a launch
  id from anything but the path.
- A report from a superseded generation cannot write: token mismatch or expiry means `launch_lease_lost`,
  and the row's `lease_generation` only ever increases, so a replay of an older claim response always
  fails.
- The launcher credential cannot reach `/v1/**` (§1.2) and cannot mint or list any credential other than
  the one for its claimed launch through §5.6.
- The launcher lane reaches no Workspace table beyond the five policies of §2.8, and the presence table is
  reachable read-only; `SET LOCAL`-scoped `app.launcher_id` means the GUC cannot survive the transaction even
  under PgBouncer transaction pooling.
- A manually issued environment key is invisible to the lane in both directions: the `environment_keys` policy
  requires `launch_request_id IS NOT NULL` in its `USING` and its `WITH CHECK`, so a revoke, an insert, or a
  `SELECT` from a GUC transaction can never touch a manual key (§2.8).
- `GET .../worker-status` never reflects launcher state that the server did not persist: a launcher that
  lies about `worker_started` without a subsequent launch-credential poll leaves the launch
  `provisioning`, never `online`.

### 5.9 Internal error codes

All internal responses use the same `{"type":"error","error":{"type":...,"message":...}}` envelope as the
Workspace surface, with `details.error_code` always present so a launcher can branch without string
matching. Messages never contain credential material, another Workspace's identifiers, or provider payload
bodies.

| Condition | Status / envelope | `error.details.error_code` |
| --- | --- | --- |
| Missing, malformed, or unaccepted bearer credential | `401 authentication_error` | `launcher_unauthorized` |
| Launcher plane disabled (`MA_WORKER_LAUNCH_ENABLED=false`) | `409 conflict_error` | `launch_disabled` |
| Path not in the closed operation set | `404 not_found_error` | omitted |
| Unknown `launch_request_id` | `404 not_found_error` | `launch_not_found` |
| Missing, expired, superseded, or wrong lease token | `409 conflict_error` | `launch_lease_lost` |
| Report or credential call against a state that does not accept it | `409 conflict_error` | `launch_not_claimable` |
| Concurrent credential issue lost the unique-index race | `409 conflict_error` | `launch_state_conflict` |
| Unrecognized `event`, label-unsafe `worker_id` or `provider_ref`, oversized `error_code`, malformed body | `400 invalid_request_error` | `launch_event_invalid` |

## 6. State machine and transactions

### 6.1 States

`desired_state` (`running`/`stopped`, plus the `state_gate` fence) is operator intent. Launch state is
observation:

| Launch state | Meaning | Who writes it |
| --- | --- | --- |
| `requested` | durable intent exists, no launcher owns it | extension write, retry |
| `provisioning` | owned by a launcher under a lease, worker not currently observed online | claim, presence expiry, `worker_failed` below threshold |
| `online` | a successful `work.poll` authenticated by this launch's credential with a worker id was observed within the presence window | poll path, presence sweep |
| `failed` | launcher reported failure and the server's threshold is reached | report path, presence sweep |
| `stopped` | desired state stopped, Environment/Workspace archived, or superseded; cleanup may still be pending | extension write, archive path, supersede |

### 6.2 Transition table

| From | To | Trigger | Additional writes |
| --- | --- | --- | --- |
| (none) | `requested` | `PUT` desired `running` | new row, `is_current`, credential absent, audit `worker_launch.requested` |
| `requested` | `provisioning` | claim | lease set, `lease_generation += 1`, `claimed_at` |
| `provisioning` | `provisioning` | `worker_started`, `adopted`, `progress`, `worker_failed` below threshold | counters/labels, `next_attempt_at` on failure, lease extension |
| `provisioning` | `online` | launch-credential `work.poll` presence | `first_online_at` (first time), `last_online_at`, `consecutive_failures = 0`, `last_error_*` cleared |
| `online` | `provisioning` | presence sweep, stale presence, `consecutive_failures < threshold` | `updated_at`; attempts/backoff retained |
| `online`/`provisioning` | `failed` | threshold reached by a failure report, or presence sweep with `consecutive_failures >= threshold` | `terminal_reason = 'failure_threshold'`, `finished_at`, `cleanup_required` when a resource may exist, lease cleared, audit `worker_launch.failed` |
| `provisioning` | `failed` | `worker_failed` report with `error_code = 'unknown_profile'` | identical writes, except `terminal_reason = 'launcher_reported'` and `next_attempt_at` stays null, audit `worker_launch.unknown_profile` and `worker_launch.failed` |
| `provisioning`/`online` | unchanged | `release` report (graceful launcher shutdown) | lease cleared only, so the row is immediately claimable by another replica |
| `failed` | `online` | late launch-credential presence | presence writes and `consecutive_failures = 0`, **plus** `terminal_reason = NULL`, `finished_at = NULL`, `cleanup_required = false`, which the `CHECK`s of §2.3 require a non-terminal row to carry, and `lease_owner`/`lease_token_hash`/`lease_expires_at` cleared with `lease_generation += 1` so a cleanup holder still acting on the old token is fenced (§6.4.6); no restart and no new lease is implied (see §6.6) |
| any non-terminal | `stopped` | desired `stopped`, profile change, Environment/Workspace archive | `terminal_reason`, `finished_at`, `cleanup_required` when `worker_id`/`provider_ref` is set, credential revoked, lease cleared, audit |
| `stopped` | `stopped` | `stopped` report (cleanup completed) | `cleanup_required = false`, `finished_at`, lease cleared, audit `worker_launch.cleanup_completed` |
| `failed` | `failed` | `stopped` report after a cleanup-only claim (§5.4 step 1, §5.5) | `cleanup_required = false`, `finished_at`, lease cleared only; `terminal_reason`, `last_error_*`, and both counters preserved, audit `worker_launch.cleanup_completed`. This is what releases a replacement launch blocked on this row, and it is the only write a `failed` row accepts besides a presence revival |
| `stopped`/`failed` | not current | a replacement launch row is inserted (profile change, `worker-retry`, relaunch) | previous row `is_current = false` in the same transaction as the insert, whether or not its cleanup is finished; a pending cleanup is discovered through `cleanup_required` and `..._cleanup_idx`, never through `is_current` |

### 6.3 Lock order

The canonical order in the authorization-core design is `workspaces -> invitations -> memberships ->
principals -> resource rows -> resource_grants`. This feature appends one suffix, used identically by
every mutation that touches launch state:

`... -> environments -> environment_worker_desired_state -> environment_worker_launches (current, then
blocker) -> environment_keys -> audit_log`

Before that suffix, every path that allocates capacity takes the transaction-scoped advisory lock
`hashtextextended('runtide:worker_launch_admission', 0)` (§4.3, §5.4) as its first statement. An advisory lock
is outside the row-lock order rather than a member of it: it is always taken first, always the same key, and
held only for the duration of one transaction, so it cannot invert anything below it.

- Extension write (`PUT`, `worker-retry`): admission advisory lock → `workspaces` (`FOR SHARE` via
  `mutation_guard::lock_workspace_for_new_work`, which locks the Workspace row against a concurrent archive and
  rejects an archived Workspace without serializing concurrent new-work transactions) → `environments` row
  (`FOR UPDATE`, rejects archived Environments) → desired row (`FOR UPDATE`, inserted under `ON CONFLICT DO
  NOTHING` then re-locked) → current launch row (`FOR UPDATE`) → blocker launch row (`FOR UPDATE`) →
  `workspace_limits` (`FOR UPDATE`, cap admission) → credential revoke → insert/update → audit. The `FOR SHARE`
  is the existing helper's semantics and it is load-bearing for the argument in §4.3: new-work transactions
  overlap on the Workspace row, so the admission lock, not the Workspace row, is what serializes the counters.
- Archive Environment: `environments` (`FOR UPDATE`, existing) → desired row → current launch → credential
  revoke → archive write → audit. Archive Workspace additionally takes `workspaces` (`FOR UPDATE`,
  existing) first and updates every desired row of the Workspace before completing.
- Claim (launcher lane): admission advisory lock → launch rows (`FOR UPDATE OF l SKIP LOCKED`). The
  desired-state row is read through the claim statement's `LEFT JOIN` and never locked, so a claim proceeds
  while an operator holds that row, and the launch rows are a strict suffix of the order above. Cleanup claims
  follow the same path with the `state IN ('stopped','failed')` branch of §5.4 step 1.
- Report and credential issue (launcher lane): launch row (`FOR UPDATE`) → `environment_keys`, with **no**
  admission lock. That asymmetry is deliberate and is what keeps the lock cheap: a report only ever releases
  capacity (terminalizing a launch, clearing a cleanup block) or writes observation into a row that is already
  allocated, and never allocates, so it cannot drive any of the three counts past their bound. Adding the
  admission lock here would serialize the hot launcher path for no invariant gain.
- Poll presence: the launch row is touched through `FOR UPDATE SKIP LOCKED`, so it never waits on a
  launcher transaction, and a skipped transition is repaired by the next poll (an idle worker polls about
  once per second) and is never misrepresented in `worker-status`, which reads presence directly.
- Presence sweep (background pool): launch rows only, `FOR UPDATE SKIP LOCKED`, bounded batch.

No path takes a launch lock before a `workspaces` or `environments` lock, so the order is total and
deadlock-free by construction. The only lock above the whole order is the shared admission advisory lock, and
the one place a transaction could be tempted to take two of them (§4.3's documented growth path) has its order
fixed there as global-then-workspace.

### 6.4 Transaction recipes

**6.4.1 `PUT .../worker-desired-state`**

1. Churn lane counter (own short transaction, `INSERT ... ON CONFLICT ... RETURNING`).
2. Open the transaction, take the admission advisory lock as its **first** statement (§4.3; a `55P03`
   lock-timeout becomes `409 conflict_error` + `worker_launch_contended`), then
   `lock_workspace_for_new_work` (`FOR SHARE`); Environment row `FOR UPDATE` (reject missing/archived).
3. `INSERT ... ON CONFLICT (environment_id) DO NOTHING` into the desired table, then `SELECT ... FOR
   UPDATE`.
4. If `(desired_state, profile)` is unchanged and `state_gate` would remain `active`: commit nothing and
   return the current projection.
5. If the new desired state or profile differs: `SELECT max_active_workers FROM workspace_limits ... FOR
   UPDATE` and run the §4.3 admission when a slot is needed. Both §4.3 counts are read here, under the
   admission lock, which is what makes the per-Workspace slot count, the global queue bound, and the claim
   path's active count consistent with each other rather than three independent best-effort checks.
6. Terminalize the current launch when the change ends it (desired `stopped`, or a profile change): revoke the
   active credential (`UPDATE ... SET revoked_at = now() WHERE revoked_at IS NULL RETURNING id`), set
   `state = 'stopped'`, `terminal_reason`, `finished_at`, `cleanup_required`, and clear the lease. The row
   stays current for a desired-`stopped` or archive transition, because it is still the Environment's launch
   record and the target of a later `worker-retry`; step 7 moves currency only when a replacement exists.
7. When the change starts or restarts work: flip the previous row's `is_current = false` unconditionally (this
   is what keeps `..._current_uniq` true at every instant) and insert the new launch row with
   `is_current = true` and `blocked_by_launch_id = <previous id>` when that previous row still needs cleanup.
   A blocked new row stays unclaimable until some launcher confirms the stop, and `worker-status` surfaces the
   wait through `blocked_by_launch_id` and `waiting_for_cleanup`.
8. `revision = revision + 1`, `state_gate = 'active'`, `updated_at`, `updated_by_principal_id`, audit
   `worker_launch.desired_state_update` with details `{from, to, profile, revision, terminal_reason}`.
9. Commit.

Note on step 7: `is_current` moves to the new row immediately, so at most one row is ever current for an
Environment even mid-supersede, while the cleanup obligation stays discoverable because it is carried by
`cleanup_required` (partially indexed by `..._cleanup_idx`, and returned by the snapshot regardless of
`is_current`) rather than by currency. `blocked_by_launch_id` plus `..._current_uniq` is what prevents a
third row from appearing while the stop is pending.

**6.4.2 `POST .../worker-retry`** steps 1-4 as above (no-op return for the idempotent case, `409` for
stopped/no-launch), then admission, then the same terminalize/insert pair as steps 6-7 with `revision`
unchanged and the new row's counters and `next_attempt_at` null. Audit `worker_launch.retry` with
`{"launch_request_id": "<new>", "supersedes": "<old>|null"}`.

**6.4.3 Claim** runs the four steps of §5.4 inside one `begin_launcher_tx`, then the two `count(*)` queries
for `queue_depth` and `global_active` in the same transaction, then commits; all three §4.3 quantities are
therefore read and written inside one admission-lock critical section. The store returns the updated rows and
marks each row `cleanup_only` from the step that produced it (step 1 → `true`, step 2 → `false`), so the route
needs no second read. A step-1 row keeps its `state`, so a `failed` row is returned as `state: "failed"` with
`cleanup_only: true`, and the launcher's start path is not reachable for it (§5.4).

**6.4.4 Failure and cleanup-completion reports** lock the row, verify the lease, and apply the matching row of
§5.5. `worker_failed` computes `next_attempt_at` with `LaunchBackoffConfig::delay_ms(launch_request_id,
consecutive_failures_after_increment)` and appends audit only when the transition lands on `failed`. `stopped`
branches on the row's state: a `stopped` row is confirmed as cleaned up, a `failed` row with
`cleanup_required` has only that flag and its lease cleared while `state`, `terminal_reason`, `last_error_*`,
and both counters are preserved, and any other state is `409` + `launch_not_claimable`. Both branches append
audit `worker_launch.cleanup_completed` and release any replacement launch blocked on the row through
`blocked_by_launch_id` (§6.4.1 step 7).

**6.4.5 Credential issue/rotate** is §5.6 verbatim.

**6.4.6 Poll presence** (inside `Store::poll_environment_work`) adds two CTEs to the existing statement:

```sql
launch AS (
    SELECT k.launch_request_id
    FROM environment_keys k
    WHERE k.id = $7 AND k.launch_request_id IS NOT NULL
), marked AS (
    UPDATE environment_worker_launches l
    SET state = 'online',
        consecutive_failures = 0,
        first_online_at = COALESCE(l.first_online_at, $now),
        last_online_at = $now,
        last_error_code = NULL,
        last_error_message = NULL,
        terminal_reason = NULL,
        finished_at = NULL,
        cleanup_required = false,
        lease_owner = NULL,
        lease_token_hash = NULL,
        lease_expires_at = NULL,
        lease_generation = l.lease_generation + 1,
        updated_at = $now
    FROM (
        SELECT id FROM environment_worker_launches
        WHERE workspace_id = $1 AND id = (SELECT launch_request_id FROM launch)
          AND is_current AND state IN ('provisioning','online','failed')
        FOR UPDATE SKIP LOCKED
    ) s
    WHERE l.id = s.id
    RETURNING l.id
)
```

and passes the resolved `Principal::EnvironmentKey { id }` of the polling credential as `$7`. The
presence upsert (§7.3) records the same `launch_request_id`, and both CTEs run only when the poll carried
a non-empty `anthropic-worker-id`. A poll with a launch credential but no worker id records nothing and
logs a warning; it never marks `online` (ADR 0067 requires the worker id through the existing header).

The three extra `SET` columns are not optional and the state list is not cosmetic:

- `terminal_reason`, `finished_at`, and `cleanup_required` must be cleared for the `failed` → `online` case,
  because `CHECK (terminal_reason IS NULL OR state IN ('failed','stopped'))`,
  `CHECK (NOT cleanup_required OR state IN ('failed','stopped'))`, and the row's move out of a terminal state
  are jointly unsatisfiable while they are kept. Leaving them in place makes the revival fail with
  `CheckViolation` inside the poll statement, which is the worst possible place for that: the worker's poll
  would error over a bookkeeping field.
- Clearing `cleanup_required` on revival is correct rather than lossy. The flag means "a provider resource for
  this launch may still exist and nobody is responsible for it"; an observed poll proves the resource exists
  *and* is being served by a live worker, so there is nothing to collect. `worker_id` and `provider_ref` are
  deliberately preserved, and the stop and archive paths re-arm the flag from those columns whenever they
  terminalize the row again (§6.2).
- The state list replaces an earlier `state <> 'stopped'` guard. `stopped` stays excluded because a stopped
  launch's credential is already revoked and its desired state is not running; if a stale worker still polls,
  recording it here would resurrect an intent the operator withdrew. `requested` is excluded because it is
  unreachable: credential issue requires a live lease (§5.6), so a `requested` row has no credential, so no
  poll can resolve to it, so there is nothing for a guard to defend. The predicate says exactly what the
  reachable states are instead of describing what to exclude.
- The row is deliberately left with **no** lease, and any lease it still carried is dropped here: a `failed` row
  can legitimately hold one, because §5.4 step 1 leases failed rows for cleanup. An `online` row with no lease is
  immediately claimable by §5.4 step 2, which is how the next reconcile tick hands the revived launch back to a
  launcher, and that launcher adopts rather than restarts it because presence is fresh (§5.7).
- Clearing the lease is paired with `lease_generation + 1`, and the pairing is the point. Without the bump, a
  cleanup holder that had already claimed the row before the worker came back would keep a token that still
  matched `lease_token_hash`, and its in-flight `stopped` or `progress` report would pass lease verification and be
  rejected only by the §5.5 precondition, leaving the holder convinced it owns a launch the server has already
  handed to presence. With the bump the same report is fenced at the lease check as `launch_lease_lost` (§5.8),
  which is the outcome the fencing rule exists to produce. The generation only ever increases, so the bump is
  legal on every path.
- Both interleavings are safe and deterministic, not racy. If the cleanup holder takes the row lock first, the
  poll's `FOR UPDATE SKIP LOCKED` skips the marking, the holder's `stopped` report clears the flag and the lease,
  and the next poll (about one second later for a live worker) performs the revival. If the poll wins, the revival
  drops the lease and bumps the generation, and the holder's report is fenced. Either way the row ends `online`,
  unleased, and with no cleanup obligation.

**6.4.7 Presence sweep** (background pool, one bounded batch per
`MA_WORKER_LAUNCH_SWEEP_SECONDS` tick, started by `ma-server` when
`MA_WORKER_LAUNCH_ENABLED=true`):

```sql
UPDATE environment_worker_launches l
SET state = CASE WHEN l.consecutive_failures >= $threshold THEN 'failed' ELSE 'provisioning' END,
    terminal_reason = CASE WHEN l.consecutive_failures >= $threshold THEN 'failure_threshold'
                           ELSE l.terminal_reason END,
    finished_at = CASE WHEN l.consecutive_failures >= $threshold THEN now() ELSE l.finished_at END,
    cleanup_required = CASE WHEN l.consecutive_failures >= $threshold
                             AND (l.worker_id IS NOT NULL OR l.provider_ref IS NOT NULL)
                            THEN true ELSE l.cleanup_required END,
    lease_owner = CASE WHEN l.consecutive_failures >= $threshold THEN NULL ELSE l.lease_owner END,
    lease_token_hash = CASE WHEN l.consecutive_failures >= $threshold THEN NULL ELSE l.lease_token_hash END,
    lease_expires_at = CASE WHEN l.consecutive_failures >= $threshold THEN NULL ELSE l.lease_expires_at END,
    updated_at = now()
FROM (
    SELECT cur.id, cur.consecutive_failures
    FROM environment_worker_launches cur
    WHERE cur.state = 'online' AND cur.is_current
      AND NOT EXISTS (
          SELECT 1 FROM environment_work_workers w
          WHERE w.workspace_id = cur.workspace_id
            AND w.environment_id = cur.environment_id
            AND w.launch_request_id = cur.id
            AND w.last_polled_at >= now() - ($presence_seconds * interval '1 second'))
    ORDER BY cur.updated_at
    LIMIT $batch FOR UPDATE OF cur SKIP LOCKED
) s
WHERE l.id = s.id;
```

Rows are updated in bounded oldest-first batches; the sweep holds no `workspaces` lock because it only
reads launch and presence state, and `state_gate != 'active'` rows are already terminal and thus outside
the `state = 'online'` filter.

**6.4.8 Archive and delete**

- `Store::archive_environment`: existing `environments` `FOR UPDATE` and archive write, plus gate
  `= 'environment_archived'`, the §6.2 terminalization of the current launch
  (`terminal_reason = 'environment_archived'`), revocation of active `environment_keys` rows for the
  Environment (launch-bound and manually issued) that are not backing a live work claim, and audit,
  all in its existing single transaction.
- `Store::delete_environment`: no new work is possible (`FOR UPDATE` already taken); the composite
  `ON DELETE CASCADE` removes desired and launch rows and, through `environment_keys`, their
  credentials. Deleting an Environment that still has Sessions or Deployments is rejected (the
  Deployment composite workspace foreign key in `0079_deployment_workspace_references.sql` also
  enforces this), so the cascade path is only reachable for environments with no session history
  and no referencing deployment.
- `Store::archive_workspace` (`crates/ma-store/src/identity.rs`) already runs one
  `begin_scoped_tx` + `lock_workspace_for_mutation` transaction that updates `workspaces.archived_at`, then
  cancels the Workspace's pending/running dreams with a bounded `UPDATE ... RETURNING id` and one
  `dream.cancel` audit per returned id. The launch fan-out is appended in exactly that shape: one
  `UPDATE environment_worker_desired_state SET state_gate = 'workspace_archived' WHERE workspace_id = $1`, one
  bounded `UPDATE ... RETURNING id` that terminalizes every current launch of the Workspace with
  `terminal_reason = 'workspace_archived'`, one `environment_keys` update that revokes active
  credentials in the Workspace (launch-bound and manually issued) not backing a live work claim, then
  one `worker_launch.stopped` audit per returned launch id. It touches no `sessions` or `dreams` row,
  so the archive transaction's existing lock set and audit ordering do not change, the work stays
  bounded by the Workspace's launch and credential counts, and because repeated archive is rejected
  before any write today the fan-out cannot run twice.
- All of these are idempotent: a repeated archive finds the gate already set, no current launch, and no
  revocable active credential, and writes only the archive audit it already writes today. Cleanup then
  proceeds without the worker being reachable, because revocation is what makes the old worker unable to
  claim work and the reaper is what removes the resource. A key retained because it backs a live claim is
  not revoked by the archive; operators can revoke it explicitly or delete the environment.

### 6.5 Concurrency rules

- One current launch per Environment, one slot per Environment, one active credential per launch: all
  three are unique indexes, not read-then-write checks.
- One active claim per launch: row lock plus `SKIP LOCKED` plus monotonic `lease_generation`.
- One worker per revision per Environment: the launcher's in-process singleflight map keyed by
  `(workspace_id, environment_id)` (a `tokio::sync::Mutex<BTreeMap<_, ()>>` held only around start
  decisions, never across `.await` on a sandbox call) plus the DB lease.
- Supersede never runs two workers at once: the new row is `blocked_by_launch_id`-gated on the previous
  row's `cleanup_required`, so the replacement starts only after some launcher confirmed the stop.
- One admission critical section per deployment: the transaction-scoped advisory lock of §4.3, taken before any
  row lock by the extension write path and by the claim path, and taken by neither the report path nor the
  presence path because neither allocates capacity.
- No cooldown or stability window exists. Anti-churn is: churn lane, per-Workspace cap, global cap and
  queue bound, singleflight, and revision/lease isolation.

### 6.6 Two deliberate readings of ADR 0067

- A `failed` launch can return to `online` if a launch-credential poll is observed (row in §6.2). "After
  the threshold the launch stops automatic restarts" constrains launcher behavior, which never restarts a
  `failed` launch; recording an actually-observed presence as `online` is the honest projection and is what
  lets a launch that recovered on its own (operator started the same worker manually with the launch
  credential, slow provider boot) be reported as served. `consecutive_failures` resets only through this
  presence path, never through a launcher report.
- Supersede waits for cleanup progress through `blocked_by_launch_id` rather than racing the old worker.
  The consequence is that with no launcher running a profile-changed launch sits `requested` and reports
  `blocked_by_launch_id`, which `worker-status` exposes instead of starting a second worker.

## 7. Worker presence and attribution

### 7.1 The code path that decides `online`

`GET /v1/environments/{environment_id}/work/poll` (`crates/ma-http/src/handlers/work.rs::poll`) already
extracts `anthropic-worker-id` and calls `Store::poll_environment_work`
(`crates/ma-store/src/work/queue.rs`), whose statement upserts `environment_work_workers` and claims a work
item. Attribution lives in that statement (§6.4.6) and in the upsert below. Nothing in `ma-worker`'s claim,
ack, heartbeat, stream, or stop path changes, and no other route can advance launch state.

### 7.2 Extension headers on `work.poll`

All four are optional; official SDKs and unmodified workers send none and behave exactly as today.

| Header | Handling |
| --- | --- |
| `anthropic-worker-id` (existing, pinned) | required, together with a launch credential, for `online`; recorded in `environment_work_workers.worker_id` |
| `x-runtide-launch-request-id` | if present it must equal the credential's `launch_request_id`; a mismatch is ignored for attribution (credential metadata stays authoritative) and logged at `warn` with workspace, environment, launch id, and the presented value's length only. The pinned request still succeeds |
| `x-runtide-worker-type` | recorded verbatim (max 64 bytes, printable ASCII, else dropped with a `debug` log). Never compared with the profile, never a health signal |
| `x-runtide-sandbox-provider` | same treatment |
| `x-runtide-runtime-version` | same treatment |

`validate_headers` is unchanged: these routes already accept unknown headers, and no launch header can
produce a 4xx on a pinned path.

### 7.3 Presence upsert

```sql
INSERT INTO environment_work_workers
    (workspace_id, environment_id, worker_id, last_polled_at,
     launch_request_id, worker_type, sandbox_provider, runtime_version)
SELECT $1, $2, $3, $4, $8, $9, $10, $11
WHERE $3::text IS NOT NULL
ON CONFLICT (workspace_id, environment_id, worker_id) DO UPDATE SET
    last_polled_at = CASE
        WHEN environment_work_workers.last_polled_at >= $4 - interval '5 seconds'
        THEN environment_work_workers.last_polled_at ELSE EXCLUDED.last_polled_at END,
    launch_request_id = COALESCE(EXCLUDED.launch_request_id,
                                 environment_work_workers.launch_request_id),
    worker_type = COALESCE(EXCLUDED.worker_type, environment_work_workers.worker_type),
    sandbox_provider = COALESCE(EXCLUDED.sandbox_provider,
                                environment_work_workers.sandbox_provider),
    runtime_version = COALESCE(EXCLUDED.runtime_version, environment_work_workers.runtime_version)
```

The 5-second write-rate protection for `last_polled_at` (the hot-path concern that motivated the original
`WHERE` clause) is preserved as a `CASE` instead of a row-level skip, so attribution and label writes are
never silently dropped; the row lock behavior is unchanged because the original predicate was also
evaluated after locking. `COALESCE` direction means a manual poll by the same `worker_id` cannot erase a
launch attribution, and a poll without labels cannot erase reported labels, while a re-attributed worker
(a new launch reusing a stable worker id) takes the new `launch_request_id`.

### 7.4 Manual versus auto, and what never counts

| Signal | Advances auto-launch | Resets `consecutive_failures` | Counts in `workers.total`/`active` |
| --- | --- | --- | --- |
| `work.poll` with a launch credential and a worker id | yes (`online`) | yes | yes |
| `work.poll` with a manual environment key | no | no | yes |
| `work.poll` with a launch credential and no `anthropic-worker-id` | no (warn log) | no | no |
| `POST .../work/{work_id}/heartbeat` (session token) | no | no | no |
| launcher `worker_started` / `adopted` / `progress` report | no (stays `provisioning`) | no | no |
| `GET .../work/stats` reads | no | no | n/a |

Idle workers satisfy `online` because `ma-worker` keeps polling when nothing is queued; a launch is
therefore reachable without any Session existing. The presence window is
`MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` (default 30 s), the same bound `environment_work_stats` uses
for `workers_active`, and the worker's `--poll-block-ms` ceiling (999 ms) keeps the actual staleness well
inside it.

## 8. `ma-worker-launcher`

### 8.1 Crate and binary

Workspace member `crates/ma-worker-launcher` with one library target and one binary, `ma-worker-launcher`.
Dependency edges match `ma-worker`: `ma-api`, `ma-domain`, `ma-tls`, and `ma-probe`, plus `anyhow` (top-level
binary errors only), `async-trait`, `clap`, `reqwest`, `secrecy`, `serde`, `serde_json`, `thiserror`,
`time`, `tokio`, `toml`, `tracing`, and `tracing-subscriber`. There is no direct `ring` or
`getrandom` dependency: `ma-tls` initializes the shared rustls crypto provider. It never depends on
`ma-server`, `ma-store`, `ma-worker`, or provider crates; the crate-edge matrix in
`scripts/check-dependency-hygiene.py` registers the crate and its `Cargo.toml` entry, the
`Dockerfile` `--bin`/`COPY` list, `Cargo.toml`'s `[workspace] members`, and the
`scripts/docker-entrypoint.sh` command dispatch (`ma-worker-launcher` case) are kept in sync. It
reads `std::env::var` only in its config module via `env_lookup` (AGENTS rule 6) and every variable
lands in `.env.example`.

Responsibilities: configuration load and validation, credential file handling, internal API client,
reconcile loop, provider execution, orphan reaping, probes and metrics. It holds no Workspace data and
caches no resource content: its only persistent local state is its work root (§8.5).

### 8.2 Configuration

`MA_LAUNCHER_CONFIG_FILE` (default `runtide-launcher.toml` when present), `--config <path>`, and
`MA_LAUNCHER_*` environment overrides, resolved in the same precedence the server already documents for its
own configuration (CLI flag, then environment, then file, then built-in default) and validated at load; an
invalid value fails startup with a message naming the offending key and no secret material:

```toml
api_url = "https://runtide.internal:8443"
launcher_id = "launcher-a"
credential_file = "/etc/runtide/launcher.credential"   # regular file, mode 0600 or stricter
worker_binary = "/usr/local/bin/ma-worker"
work_root = "/var/lib/runtide/launcher"
default_profile = "default"            # informational: must contain the server's default profile
# no lease or renew keys: the server issues the TTL and the launcher derives its cadence (§5.3, §9.3)
reconcile_seconds = 5
claim_batch = 4
max_concurrent = 8
online_timeout_seconds = 120
reaper_batch = 32
shutdown_grace_seconds = 30
probe_addr = "0.0.0.0:9090"

[[profiles]]
name = "default"
provider = "local-process"
worker_args = ["--poll-block-ms", "900"]
worker_env = { MA_WORKER_CONCURRENCY = "1" }
# defaults: sandbox_provider = "local", deployment_profile = "development",
# stop_on_release = false (local-process) / true (external-spec)
stop_on_release = false

[[profiles]]
name = "docker-python"
provider = "external-spec"
command = "/usr/bin/docker"
run_args = ["run", "--rm", "-d", "--label", "runtide-launch-request-id={launch_request_id}",
            "--label", "runtide-environment-id={environment_id}",
            "--memory", "1024m", "--cpus", "1", "--read-only",
            "-v", "{credential_file}:/run/runtide/environment.key:ro",
            "{image}", "--base-url", "{api_url}",
            "--environment-id", "{environment_id}",
            "--environment-key-file", "/run/runtide/environment.key",
            "--worker-id", "{worker_id}"]
remove_args = ["rm", "-f", "{provider_ref}"]
inspect_args = ["inspect", "-f", "{{.State.Status}}", "{provider_ref}"]
# optional list_args prints "launch_request_id<TAB>provider_ref" per owned resource;
# omitted means provider orphan discovery is disabled for the profile
list_args = ["ps", "--filter", "label=runtide-profile=docker-python",
             "--format", "{{.Label \"runtide-launch-request-id\"}}\t{{.ID}}"]
image = "registry.example/runtide-worker:0.1.0"
sandbox_provider = "container"
deployment_profile = "production"
stop_on_release = true
```

In production, `api_url` must be a reachable private HTTPS route/gateway that forwards only
`/internal/launcher/**` to the server Service; the public Ingress must not route that path
(`docs/helm.md` has an nginx/private-Ingress example and verification commands).

Profile names are validated against `^[a-z0-9][a-z0-9._-]{0,63}$`. An `external-spec` profile
requires an absolute `command` and non-empty `run_args`/`inspect_args`/`remove_args`, and rejects
`worker_args`; a `local-process` profile rejects `command`, `run_args`, `inspect_args`,
`remove_args`, `list_args`, and `image`. `worker_env` entries or argv values containing credential
material (`MA_WORKER_ENVIRONMENT_KEY` or `--environment-key`) are rejected at load. Defaults:
`local-process` uses `sandbox_provider="local"`/`deployment_profile="development"` with
`stop_on_release=false`; `external-spec` uses `sandbox_provider="container"`/`deployment_profile="production"`
with `stop_on_release=true`.

Profiles are isomorphic with the worker's own configuration surface: a profile carries the worker's
sandbox/deployment/concurrency settings (`sandbox_provider`, `deployment_profile`, `MA_WORKER_*` entries in
`worker_env`) and the transport settings the worker needs. A launcher profile is deployment-owned
configuration; no Workspace, Environment, or request field can add, remove, or edit a profile, and the
launch request itself carries no provider payload beyond the profile name and the four validated ids.

The credential reaches a container through the mounted file and the worker's own
`--environment-key-file` flag and by no other route: `ma-worker` has no generic `--env` flag to pass through,
and passing the key on the command line (`--environment-key`, which the worker accepts but documents as the
worse option) would put a secret in the provider's inspectable argv and in the launcher's log of the command.
`worker_env` entries and the profile `sandbox_provider`/`deployment_profile` values are applied to the
launched process environment for `local-process`; `external-spec` injects none of them into the runtime CLI
process environment, so the operator's `run_args` template must pass worker environment settings itself (for
example the `-e` form for Docker) and include the worker's sandbox/deployment flags. A launch credential is
never one of those entries — the per-launch `0600` file is the only delivery path for it (§10).

Placeholder substitution accepts exactly these keys: `{launch_request_id}`, `{environment_id}`,
`{workspace_id}`, `{worker_id}`, `{credential_file}`, `{api_url}`, `{image}`, `{provider_ref}`. Each id value
is validated against `^[A-Za-z0-9._-]{1,128}$` before substitution, `{credential_file}` and `{image}` come
from the profile, and the command is executed with `tokio::process::Command` (no shell, no `sh -c`), so the
operator-authored argv template plus validated ids is the entire command surface. An unknown placeholder,
a non-absolute `command`, or a placeholder in the executable position fails configuration loading.

**Parser.** The launcher reads this file with the `toml` crate, which joins `[workspace.dependencies]` and is
used by no other crate. `ma-server`'s config reader (`crates/ma-runtime/src/config/file.rs`) parses a flat
subset on purpose and rejects table headers with "table headers are not supported", so it cannot express
`[[profile]]` tables, `argv` arrays, or `worker_env` maps, and it is not reachable anyway because the
launcher must not depend on `ma-server`. Writing a second nested-format parser would be strictly worse than
depending on `toml`. The dependency needs no `CONTROLLED_EXTERNAL_DEPS` entry in
`scripts/check-dependency-hygiene.py`: that map confines specific layer-crossing crates (`sqlx`, `bollard`,
`rmcp`, ...) to owners, while this one is confined by the new crate's entry in
`ARCH_ALLOWED_WORKSPACE_DEPS`, which is where the launcher's whole edge set is declared.

### 8.3 Providers

| Provider | Behavior | Deployment profile |
| --- | --- | --- |
| `local-process` | spawns `worker_binary` as a child process with the profile's argv and `worker_env`, delivers the launch credential as the per-launch `0600` file passed with `--environment-key-file` (the worker opens the file itself, §6.1) rather than as an environment entry or an argv value, and passes the provider labels as environment variables; watches exit by PID and generation, and before adopting or signaling an untracked PID verifies that its command line names `worker_binary` and the launch's `--worker-id` (an unverifiable/reused PID is treated as missing and never signaled) | allowed in `development`; permitted in `production` only when the launcher runs on a dedicated execution host and the profile's `sandbox_provider` is an isolation provider, which the worker itself enforces at startup (ADR 0006/0009) |
| `external-spec` | renders and executes the profile's `run_args` against a configured absolute runtime binary (`docker`, `podman`, `kubectl`), records stdout as `provider_ref`, and uses `inspect_args`/`remove_args` for probe and stop | valid in `production` |

The provider trait is `start`, `probe` (returns `Running`, `Exited{code}`, `Missing`, or `Unreachable`),
`stop`, and `list_owned` (labels → `{launch_request_id, provider_ref, worker_id}`). Adding a real
container/Pod provider that talks to an API instead of shelling out is an isolated implementation of the same
trait; it is not part of this design, and neither provider is a stub: both are implemented and tested in
the first implementation step. A profile whose `deployment_profile` is `production` with
`sandbox_provider = "local"` is rejected at configuration load, so the launcher refuses to create a
configuration the worker would refuse to run.

`list_owned` for `local-process` reads the work root; for `external-spec` it runs an optional
`list_args` template that prints `label\tprovider_ref` lines. A profile without `list_args` disables local
orphan discovery for that profile, and the reaper then still handles every launch the snapshot reports.

### 8.4 Reconcile loop

Every `reconcile_seconds`, per iteration:

1. Renew and reap: for each locally managed launch, send `progress` (which extends the lease) on the cadence
   derived from the server-issued `lease_ttl_seconds` (§5.3, §9.3), or, when the provider reports
   `Exited`/`Missing`, `worker_failed` with `process_exit` / `provider_error`.
2. `POST /internal/launcher/claims` with `claim_batch` bounded by the free slots in `max_concurrent`.
3. For each claim, in order: if `cleanup_only`, run `stop` (idempotent, tolerating `Missing`) then report
   `stopped` (an unconfigured profile has nothing local to stop and confirms `stopped`). Otherwise, if
   `next_attempt_at` is in the future, hold the launch in the local backoff phase and send `progress` on the
   derived lease-renew cadence until the deadline (this is where crash-loop waiting happens, using
   server-computed state). Otherwise resolve the profile: absent → report `worker_failed` with
   `unknown_profile` and nothing else. Present → adopt without starting a second worker when the last
   complete snapshot already shows fresh presence (`online` or a recent `presence_last_seen_at`) or when
   the work-root `provider.json` matches the profile and `probe` reports `Running`; otherwise issue the
   credential (§5.6), write it to the per-launch `0600` credential file, `start`, report `worker_started`
   with `worker_id`/`provider_ref`, and register the local timer for `online_timeout_seconds`.
4. Reaper: page `GET /internal/launcher/snapshot` in 500-row requests until `next_cursor = null` (a
   complete snapshot); an empty page that still returns a cursor or a cursor that does not advance is
   a snapshot error, never a silent skip. Only a complete snapshot may drive destructive stops. From
   a complete snapshot, build the live set: `launch_request_id`s whose `effective_desired_state` is
   `running` and whose `state` is `requested`/`provisioning`/`online`, so an active launch appearing on
   a later page can never be mistaken for an orphan. Stop every owned provider resource whose
   `runtide-launch-request-id` label is not in the live set (terminal launch, superseded launch, or a
   label with no server row at all, which is what an Environment deletion produces), skipping any
   `launch_request_id` currently in the launcher's own managed set even if it is absent from the
   snapshot. The number of stops attempted per pass is bounded by `reaper_batch`; the snapshot row
   count is not capped by it. The reaper reports nothing itself: a `stopped` report requires a lease,
   and the launches that still need cleanup confirmation reach this replica as cleanup-only claims in
   step 3 of the same or the next iteration. Bounded per pass, idempotent against a resource that is
   already gone, and it never touches a resource whose label it did not create.
5. Wait for the shorter of `reconcile_seconds` and the earliest local timer. The implementation considers
   each managed launch's `renew_at`, `next_attempt_at`, and `online_deadline`, so timers fire without a
   fixed global tick.

Before claims are processed on a fresh process, the engine primes a complete snapshot (the same
next-cursor-complete paging rule as the reaper) and runs pending startup work-root recovery once a
complete snapshot is available; an unavailable snapshot leaves recovery pending and retries it on
later iterations without driving destructive stops.

On shutdown (SIGTERM), each locally managed launch gets a `release` report, its provider resource is stopped
only when the launch is terminal or the profile marks `stop_on_release = true` (default false for
`local-process` when a systemd restart is expected, true for `external-spec`), and the credential files are
removed. Durable desired state and launch records are authoritative over any in-flight local action.

An absent profile is reported as `worker_failed` with `error_code = "unknown_profile"` and nothing else
happens locally: no provider is chosen, no worker starts, and no other profile is substituted. The server
treats that code as terminal on the first report (§5.5) because no retry can succeed without a configuration
change, so the launch goes `failed` with `terminal_reason = 'launcher_reported'` and no backoff wait,
`worker-status` shows the code, and `worker-retry` after the deployment adds the profile is the only way
forward.

Multiple replicas are homogeneous and independent: any replica claims any profile, they share
lease/fencing, and the combination of one-current-launch, `SKIP LOCKED`, `blocked_by_launch_id`, and the
adopted-if-present rule converges on one active worker per Environment. A single replica needs no extra
configuration and is the documented default topology.

### 8.5 Work root and restart

`<work_root>/<launch_request_id>/` (directories `0700`) contains `credential` (`0600`, removed as soon as
the launch is terminal), `provider.json` (`provider_ref`, labels, profile name, worker id), and
`state.json` (last known state, for logs only). On startup the launcher asks for a complete snapshot (the
same next-cursor-complete paging rule as the reaper), walks the work root, adopts the live ones whose
provider resource it can still see, and stops the rest without waiting for a claim, skipping locally
managed launch ids. If the startup snapshot fails, recovery stays pending and runs once on a later
reconcile iteration whose snapshot succeeds; a failed snapshot never drives a destructive stop.
Unknown directories older than the fixed 30-day unknown-directory retention window
(`UNKNOWN_DIR_RETENTION_DAYS`, not the configurable launch history window) are removed with a `warn`.

### 8.6 Launcher observability

When `probe_addr` is configured, the launcher serves `GET /healthz` (liveness: process is scheduling)
and `GET /metrics`; it serves no `/readyz`. Leaving `probe_addr` unset or empty disables the listener,
and an explicit empty `MA_LAUNCHER_PROBE_ADDR` overrides and disables a file-configured `probe_addr`.
The listener has no bearer token and should be bound to a restricted network:

| Metric | Type | Labels |
| --- | --- | --- |
| `runtide_launcher_reconciles_total` | counter | `outcome` |
| `runtide_launcher_claims_total` | counter | `outcome` (`claimed`, `empty`, `error`) |
| `runtide_launcher_managed_launches` | gauge | `state` (`backoff`, `running`, `adopted`) |
| `runtide_launcher_starts_total` | counter | `profile`, `outcome` |
| `runtide_launcher_reports_total` | counter | `event`, `outcome` |
| `runtide_launcher_reaped_total` | counter | `reason` |
| `runtide_launcher_request_duration_seconds` | histogram | `operation` |

The server-side metrics in §11.3 stay authoritative for launch state; launcher metrics explain the
latency and error paths that produce them.

## 9. Parameters

### 9.1 One table, one owner

Thresholds live in exactly one place. The **server** owns every decision value; the launcher receives the
resulting state in claim/report responses and holds no second copy of any threshold.

| Variable | Default | Owner | Meaning |
| --- | --- | --- | --- |
| `MA_WORKER_LAUNCH_ENABLED` | `false` | server | enables extension write routes, the internal lane, and the lane's RLS GUC usage |
| `MA_WORKER_LAUNCH_CREDENTIAL_FILE` | empty | server | accepted launcher credentials (one per line, plaintext or `sha256:<hex>`); required when enabled |
| `MA_WORKER_LAUNCH_CREDENTIAL` | empty | server | development-only single credential |
| `MA_WORKER_LAUNCH_DEFAULT_PROFILE` | `default` | server | profile name used when `PUT` omits `profile` |
| `MA_WORKER_LAUNCH_MAX_ACTIVE_PER_WORKSPACE` | `8` | server | per-Workspace active auto-launched worker cap when `workspace_limits.max_active_workers` is unset |
| `MA_WORKER_LAUNCH_GLOBAL_CAP` | `32` | server | launcher-global concurrent launches and active managed workers, enforced at claim time across replicas |
| `MA_WORKER_LAUNCH_QUEUE_CAP` | `128` | server | bound on the global `requested` backlog |
| `MA_WORKER_LAUNCH_FAILURE_THRESHOLD` | `5` | server | `consecutive_failures` at which the server transitions to `failed` |
| `MA_WORKER_LAUNCH_BACKOFF_INITIAL_MS` | `1000` | server | first retry delay before jitter |
| `MA_WORKER_LAUNCH_BACKOFF_MAX_MS` | `600000` | server | delay ceiling (doubling per failure) |
| `MA_WORKER_LAUNCH_LEASE_SECONDS` | `60` | server | claim lease TTL, clamped to `15..=900`; issued as `lease_ttl_seconds` in claim and report responses (§5.3) |
| `MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` | `30` | server | staleness bound for `online` (matches `environment_work_stats` active window); must be at most half the lease TTL, enforced at startup (below) |
| `MA_WORKER_LAUNCH_SWEEP_SECONDS` | `15` | server | presence sweep cadence |
| `MA_WORKER_LAUNCH_SWEEP_BATCH` | `200` | server | launch rows per sweep batch |
| `MA_WORKER_LAUNCH_CHANGE_LIMIT_PER_MINUTE` | `20` | server | churn lane rate per Workspace (§2.7) |
| `MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS` | `30` | server | retention for terminal non-current launches and revoked launch credentials |
| `MA_LAUNCHER_CONFIG_FILE` (also `--config`) | `runtide-launcher.toml` | launcher | TOML configuration file; `--config` wins over environment and default |
| `MA_LAUNCHER_API_URL` | empty | launcher | server base URL |
| `MA_LAUNCHER_ID` | hostname | launcher | lease owner label |
| `MA_LAUNCHER_CREDENTIAL_FILE` | empty | launcher | its own plaintext credential file, mode `0600` or stricter, exactly one `ma_lau_...` line |
| `MA_LAUNCHER_WORKER_BINARY` | `/usr/local/bin/ma-worker` | launcher | worker executable |
| `MA_LAUNCHER_WORK_ROOT` | `/var/lib/runtide/launcher` | launcher | per-launch state directory |
| `MA_LAUNCHER_RECONCILE_SECONDS` | `5` | launcher | loop period |
| `MA_LAUNCHER_CLAIM_BATCH` | `4` | launcher | claims per iteration, and the ceiling of one claim transaction's row locks |
| `MA_LAUNCHER_MAX_CONCURRENT` | `8` | launcher | local cap on concurrently managed launches |
| `MA_LAUNCHER_ONLINE_TIMEOUT_SECONDS` | `120` | launcher | wait for presence after start before reporting `presence_timeout` |
| `MA_LAUNCHER_REAPER_BATCH` | `32` | launcher | provider resources stopped per reaper pass |
| `MA_LAUNCHER_SHUTDOWN_GRACE_SECONDS` | `30` | launcher | stop window |
| `MA_LAUNCHER_DEFAULT_PROFILE` | `default` | launcher | informational default profile name; must exist in the configured `[[profiles]]` |
| `MA_LAUNCHER_PROBE_ADDR` | empty | launcher | probe/metrics listener address; unset/empty disables it, and an explicit empty environment value overrides and disables a file-configured `probe_addr` |

There is deliberately **no** launcher-side lease or renew key. A requested-TTL handshake with a "smaller wins"
rule is not implementable here: the claim request body carries no TTL field (§5.3), so a server could not honor
a launcher's preference even if the launcher sent one, and a launcher could not learn that its value lost. The
server owns the TTL, issues it in the claim and report responses, and the launcher's renew cadence is derived
from that value (§9.3), so one number lives in one place — the same rule that keeps the failure threshold and
the backoff curve out of launcher configuration.

`MA_WORKER_LAUNCH_*` values are validated in `ma-server::config` (positive, non-zero, threshold ≥ 1,
`BACKOFF_MAX >= BACKOFF_INITIAL`, lease TTL clamped to `15..=900`); an invalid combination fails startup rather
than degrading silently. One cross-variable rule is checked too, because the two values are not independent
(the presence sweep it constrains is the §6.4.7 loop):

```text
MA_WORKER_LAUNCH_LEASE_SECONDS >= 2 * MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS
```

The configured lease TTL is also the queue-age window used by `ma-server doctor` to flag current
`requested` launches as stuck; the `cleanup_required` stuck check uses the same lease TTL.

Three decisions in this design read that ratio as an invariant rather than a coincidence, and a configuration
that breaks it makes each of them quietly wrong instead of loudly wrong. The presence sweep marks a launch
`provisioning` or `failed` only after `PRESENCE_TIMEOUT_SECONDS` of silence (§6.4.7), while an expired lease
makes the same launch claimable on the very next reconcile tick (§5.4): if presence staleness arrived later than
lease expiry, a second replica would start a fresh worker for a launch whose first worker was still within its
presence window, producing the double-start the adoption rule of §5.7 exists to prevent. The same ratio is what
makes `presence_last_seen_at` a decisive adopt-or-start signal (§5.7). And the active cap counts
`provisioning`/`online` rows regardless of lease liveness (§5.4), so a too-short TTL relative to the presence
window would let the sweep terminalize rows that the cap still had to count. The defaults satisfy the rule with
exactly a factor of two (`60 >= 2 * 30`); a violation fails startup naming both variables, and
`ma-server config check` prints both resolved values with the ratio so an operator sees the margin alongside the
rest of the resolved set. Every variable is documented in `.env.example`, which
`scripts/check-env-example.sh` enforces.

### 9.2 Backoff worked example

Threshold 5, initial 1000 ms, ceiling 600000 ms, doubling, hash jitter in `[0.5 d, d]`. Failures 1..5 give
nominal delays of 1 s, 2 s, 4 s, 8 s, 16 s, each landing somewhere in the lower-bounded window, so a
crash-looping environment produces at most a handful of provider calls per minute and reports
`failed` on the fifth, after which nothing restarts until a desired-state/profile change or
`worker-retry`.

### 9.3 Fixed implementation constants

These are code constants, not configuration: making them tunable adds a second axis of behavior with no
operator need, and each one is already implied by another value in §9.1.

| Constant | Value | Why this value |
| --- | --- | --- |
| Admission advisory-lock timeout | `2s` | one admission or claim transaction is milliseconds, so a 2 s wait means contention rather than normal operation; `55P03` is an empty claim response on the launcher path (§5.4) and a retryable `worker_launch_contended` on the write path (§4.3) |
| Lease renew cadence | `max(1s, lease_ttl_seconds / 3)`, from the server-issued TTL | three renewals fit inside a TTL, so one lost report does not drop the lease, and the launcher keeps no TTL of its own (§5.3) |
| Claim `limit` clamp | `1..=8` | matches `MA_LAUNCHER_CLAIM_BATCH`'s ceiling and bounds one claim transaction's row locks |
| Snapshot `limit` clamp | `1..=500` | keeps one snapshot page under the request body/response budget on a small instance |
| `error_code` bound | 64 bytes, closed set | renderable in `worker-status` without truncation |
| `error_message` bound | 512 bytes at the boundary | provider output belongs in `tracing`, not in a Workspace-visible projection |
| Profile name bound | 64 bytes, `^[a-z0-9][a-z0-9._-]{0,63}$` | same character class as the provider label values so a profile name is always label-safe |
| Id/label substitution bound | 128 bytes, `^[A-Za-z0-9._-]{1,128}$` | the argv substitution safety rule of §8.2 |
| Derived `worker_id` | `ma-worker-launcher-<last 12 chars>` | stable per launch request, unique across launches, label-valid |
| Presence window | reuses the `environment_work_stats` active window (30 s) | `worker-status` and queue stats can never disagree about freshness |
| `online` reset scope | `consecutive_failures = 0` only | `attempt_count` is the cumulative operator-visible counter |

### 9.4 Report `error_code` values

`process_exit` (worker process/container exited), `provider_error` (runtime rejected the action; message
truncated), `boot_failure` (credential or work-root setup failed before poll), `presence_timeout`
(started but no launch-credential poll within the launcher's online window), `unknown_profile` (profile
absent from homogeneous launcher configuration; terminal on the first report). An unrecognized value is
stored as `provider_error` with the original string preserved in the message and logged, so a newer
launcher cannot create an unrenderable state.

## 10. Credential lifecycle

| | Launcher credential | Worker credential |
| --- | --- | --- |
| Family | `ma_lau_...` | existing `ma_env_...` environment service key |
| Scope | the four internal operations only | one Environment's work routes |
| Lifetime | deployment lifetime, rotated by configuration | long-lived, no fixed TTL, revocable |
| Storage | SHA-256 digests in server memory only | SHA-256 hash + metadata row in `environment_keys` |
| Delivery | operator-provisioned file, mode `0600` | once, in the credential-issue response, then written to a per-launch `0600` file (or a mounted secret path chosen by the profile) and passed as `--environment-key-file` |
| Never | logged, audited with details, returned on any Workspace route, stored in the database | logged, audited with details, returned by any Workspace-facing API, stored in plaintext in the database, or written into a sandbox workspace |
| Rotation | append new value to the credential file, roll server, switch launcher, remove old, roll server | `POST .../credentials` (`lease_token` only): revoke-then-issue in one transaction |

Revocation points, all inside the transaction that causes them: supersede by profile change or
`worker-retry`, desired state `stopped`, Environment archive, Workspace archive, `failed` at threshold,
and `unknown_profile`. `revoke_environment_key` (admin route) keeps working on a launch credential for
operators, and a launch credential is listed by the existing admin key route like any other key (its
`launch_request_id` is added to that response's non-secret fields, which is an additive admin-surface
change registered in `docs/admin-api.md`).

A worker that outlives a launcher, a claim lease, or a server restart keeps authenticating: nothing about
the worker credential is derived from a lease or a boot window. If a deployment later wants bounded-TTL
worker tokens it must first add a renewal protocol in a new ADR (ADR 0067 non-goal); this design provides
no implicit refresh and no fail-open path.

## 11. Observability, operations, and documentation

### 11.1 Audit actions (workspace-scoped, written in the mutating transaction)

| Action | `resource_type` / `resource_id` | Emitted by |
| --- | --- | --- |
| `worker_launch.desired_state_update` | `environment_worker` / `environment_id` | extension `PUT` (details: from/to, profile, revision, terminal reason) |
| `worker_launch.requested` | `environment_worker_launch` / `launch_request_id` | launch row insert |
| `worker_launch.retry` | `environment_worker_launch` / new id | extension `POST` |
| `worker_launch.failed` | `environment_worker_launch` / id | report path (the sweep threshold transition joins it once §6.4.7 is wired) |
| `worker_launch.superseded` | `environment_worker_launch` / prior id | profile change and retry |
| `worker_launch.credential_revoked` | `environment_key` / credential id | every launch-credential revocation (details: reason only) |
| `worker_launch.claimed` | `environment_worker_launch` / id | claim (launcher lane insert, actor `launcher:<launcher_id>`) |
| `worker_launch.unknown_profile` | `environment_worker_launch` / id | `unknown_profile` report |
| `worker_launch.report_failed` | `environment_worker_launch` / id | non-terminal `worker_failed` reports, so a crash loop is reconstructable without log retention |

Presence transitions and `progress` reports are not audited (volume); they are covered by metrics and
structured logs. Existing `environment_key.create`/`environment_key.revoke` actions stay unchanged.

### 11.2 Retention and maintenance

- `worker_launches` sweep (extends the existing retention sweep): terminal, non-current launches with
  `finished_at` older than `MA_WORKER_LAUNCH_HISTORY_RETENTION_DAYS`, and revoked launch credentials older
  than the same window, deleted in bounded oldest-first batches per Workspace. The window must exceed
  `DEFAULT_ENVIRONMENT_WORK_WORKER_RETENTION_DAYS` (7 days) by a wide margin so presence rows and any
  operator investigation still line up. Deleting a blocked-by row releases the launch waiting on it through
  `ON DELETE SET NULL`, so a cleanup confirmation that never arrived cannot block a replacement forever.
- `workspace_rate_lane_windows`: rows with `window_start` older than one day (§2.7).
- `workspace_rate_windows`: rows with `window_start` older than one day, deleted in bounded
  oldest-first batches by the same sweep.
- `environment_work_workers` keeps its existing 7-day idle sweep, which now also clears the attribution and
  label columns along with the row.

### 11.3 Metrics and logs (server)

| Metric | Type | Labels |
| --- | --- | --- |
| `runtide_worker_launch_active` | gauge | none (rows in `requested`/`provisioning`/`online`) |
| `runtide_worker_launch_state` | gauge | `state` |
| `runtide_worker_launch_stuck` | gauge | `kind` (`requested`, `cleanup`) |
| `runtide_worker_launch_transitions_total` | counter | `from`, `to` |
| `runtide_worker_launch_requests_total` | counter | `route` (`desired_state`, `status`, `retry`), `outcome` |
| `runtide_worker_launch_admission_total` | counter | `outcome` (`allowed`, `quota`, `queue`, `rate_limited`, `contended`, `disabled`) |
| `runtide_worker_launch_claims_total` | counter | `outcome` (`claimed`, `empty`, `no_headroom`, `unauthorized`) |
| `runtide_worker_launch_report_total` | counter | `event`, `outcome` |
| `runtide_worker_launch_presence_expired_total` | counter | none |
| `runtide_worker_launch_backoff_seconds` | histogram | none (computed delays) |
| `runtide_worker_launch_credentials_total` | counter | `action` (`issue`, `revoke`) |

Implementation scope of this table: `runtide_worker_launch_transitions_total` is emitted for state
transitions observed on claim/report results (`requested` → `provisioning` on claim; active → `failed`
on report); transitions performed by extension writes, presence marking/sweep, archive, retry, or
supersede are not instrumented yet. `runtide_worker_launch_backoff_seconds` observes the server-computed
delay on non-terminal `worker_failed` reports. `runtide_worker_launch_presence_expired_total` is
emitted by the server-side presence sweep (§6.4.7) and counts launches expired out of `online`
(moved to `provisioning` or `failed`). `ma-server doctor` does not report Workspaces at cap
because the launcher-lane RLS policies cannot read `workspace_limits`; that statistic is likewise
deferred to sweep/ops wiring.

Structured logs use the existing `tracing` conventions and carry `workspace_id`, `environment_id`,
`launch_request_id`, `revision`, `state`, `attempt_count`, `error_code`. Worker credential material,
launcher credential material, and lease tokens are never log fields, including at `trace`.

`GET /v1/runtide/admin/environments/{id}/work/stats` keeps its current meaning (queue depth and observed
workers) and is the natural companion to `worker-status`: the queue view answers "can work run", the launch
view answers "why/whether Runtide put a worker here". `worker-status` is a separate route so the queue stats
response shape stays untouched.

`ma-server doctor` reports: launcher plane enabled/disabled, accepted credential count, default profile,
per-Workspace and global caps, current launch counts by state, launches stuck in `requested` past the
queue-age window (the configured lease TTL), and launches with `cleanup_required` past the lease TTL.
The `worker_launch` check fails when the plane is enabled with zero accepted launcher credentials and
warns (with remediation) when either stuck count is nonzero; `doctor --strict` exits nonzero on any
warning. Workspaces at cap is not reported in this build because the launcher lane cannot read
`workspace_limits` (see the §11.3 implementation-scope note).

### 11.4 Documentation updates, at implementation time

| Document | Update |
| --- | --- |
| `docs/compatibility.md` | register the three extension routes, the four optional worker headers and their ignore-and-log rule, `capabilities.worker_launch`, launch-presence semantics, the internal launcher surface as non-Workspace, the new error codes, and the per-Workspace rate limit on pinned `POST`/`DELETE /v1/environments` as a deliberate Runtide behavior difference |
| `docs/architecture.md` | components table (`ma-worker-launcher`), HTTP surface rows for the three extension routes and `/internal/launcher/**`, persistence section (new tables, credentials, gates), configuration section |
| `docs/deployment-topology.md` | launcher component row (responsibility, configuration source, health, metrics), the single-launcher default, network restriction for `/internal/launcher/**`, and the deployment coupling that the server's default profile must exist in the homogeneous launcher profile set or launches fail with `unknown_profile` |
| `docs/design/ma-worker.md` | optional `x-runtide-*` poll headers and launch attribution in the client section |
| `docs/testing.md` | this design's test matrix rows, and that launch-presence tests drive time through explicit timestamps rather than sleeping |
| `docs/upgrade.md` | migrations 0062–0064 expand-only notes including the `-- no-transaction`/`CONCURRENTLY` split and its `DROP INDEX IF EXISTS` + replay repair, rollout order (all three migrations, roll server with the plane disabled, start launcher, enable), launcher credential rotation procedure, rollback contract (§11.5) |
| `docs/backup-restore.md` | desired state and launch history are ordinary database state: a restored database resumes reconciliation, so stop the launcher before restoring into an environment whose providers must stay still |
| `docs/helm.md` and `charts/runtide/` | `server.workerLaunch.*`/`launcher.*` values (enabled, image/tag inherited from the server image, `ma-worker-launcher` args, profile ConfigMap, credential Secret file mount, work-root volume, resources, probes on `MA_LAUNCHER_PROBE_ADDR`, pod security context), `configmap-launcher.yaml`, `deployment-launcher.yaml`, server credential mount, production private HTTPS `launcher.apiUrl` route requirement, credential rotation limitation (single-line launcher file vs multi-line server file), default Ingress paths and chart validation keeping `/internal/launcher/**`/`/metrics` off the public Ingress, and a launcher NetworkPolicy (L3/L4 pod/port rules only) |
| `docs/admin-api.md` | `max_active_workers` in the limits contract (implemented); environment-key listing responses currently do not include `launch_request_id` |
| `.env.example` | every `MA_WORKER_LAUNCH_*` and `MA_LAUNCHER_*` variable: `scripts/check-env-example.sh` greps every crate for `MA_`-prefixed string literals and `std::env::var` calls, so a launcher config constant needs a matching `NAME=` line here |
| `docs/roadmap.md` | records the implemented extension routes, launch storage/API, launcher binary, and Helm wiring under an implemented section, with ADR 0067 non-goals remaining out of scope |
| `docs/architecture.md` design-document list | link this design next to `docs/design/ma-worker.md` so the worker-side contract and the launch contract cross-reference each other |
| `README.md`, `CHANGELOG.md` | feature and behavior-difference entries once implemented |

### 11.5 Security review, RLS, backup, and downgrade

- Migration and rollback: apply 0062, 0063, and 0064 (no reader depends on them), then roll `ma-server` with
  `MA_WORKER_LAUNCH_ENABLED=false`, then start the launcher, then enable. Zero-downtime because the previous
  binary ignores the new tables/columns, the replaced authentication function keeps its original output
  columns (§2.4), and 0063/0064 only add indexes behind `CONCURRENTLY`.
- Downgrade (new binary rolled back, schema left at 0062/0063/0064): the two extra `environment_keys` indexes and the
  `launch_request_id` column are simply unused by the older binary, so an older server runs against the newer
  schema with no action, and dropping them is a separate destructive cleanup. Desired rows are inert, no claims
  happen, and any already-issued launch credential keeps working as a plain environment key, which is the
  correct behavior for a running manual worker. An older binary never populates `launch_request_id`, so attribution
  stays only on the credentials issued while the new binary ran. Deleting the new tables is destructive and
  loses launch history and attribution; `docs/upgrade.md` states that.
- RLS: the standard forced workspace policy on all three new tables; the launcher lane gets only the five
  policies in §2.8, one of which is read-only presence and one of which is restricted to launch-bound
  credentials; the isolation test (§13, `rls` row) asserts the launcher GUC is required for
  cross-Workspace launch access and that an ordinary Workspace transaction cannot see another Workspace's
  rows with or without the GUC.
- PgBouncer: `app.launcher_id` and `app.workspace_id` are both set transaction-locally, the launcher lane
  always works inside its explicit transaction, and no prepared statement depends on the settings, so
  `MA_DATABASE_POOL_MODE=transaction_pooler` needs no exception (ADR 0034).
- Backup/restore/PITR: new tables and columns are included in ordinary dumps and WAL. A PITR restore to a
  point before a launch credential was revoked would resurrect that credential, exactly as it resurrects any
  revoked API key; the existing restore drill's credential-rotation guidance therefore applies and gets one
  added line about launch credentials.

## 12. Implementation order

Each step is independently mergeable behind `MA_WORKER_LAUNCH_ENABLED=false` and ships with its tests and
doc updates in the same commit (AGENTS rules 8 and 10).

1. **Storage and state machine**: migrations 0062–0064, the `ma-domain` types (including the deterministic
   backoff curve and its `sha2` edge, §3), `ma-store` desired/launch reads and writes (admission under the
   shared advisory lock, supersede, terminalize, revoke-then-issue, presence marking with terminal-field
   clearing, cleanup claims, sweep, retention), the presence-upsert change, and the archive-path gates. Nothing
   is reachable from HTTP yet; the coverage here is what makes the later steps small.
2. **Extension API**: handler module, three routes, error codes, `capabilities.worker_launch`, the churn
   lane, `max_active_workers` in admin limits, and the extension/RLS/audit tests.
3. **Internal launcher API and launcher credential**: `launcher_pipeline`, `begin_launcher_tx`, the four
   routes, claim/report/credential/snapshot semantics (server-issued lease TTL, cleanup claims over
   `stopped` and `failed`, presence-backed adoption), the five §2.8 lane policies, server metrics, and the
   lane's RLS negatives including the read-only presence assertion and the manual-key invisibility.
4. **`ma-worker-launcher`**: crate and binary with configuration load, credential handling, both providers,
   reconcile loop, reaper, probes and metrics, plus the `Dockerfile`, entrypoint, and dependency-hygiene
   registrations.
5. **Reference documentation and deployment wiring**: this repository lands the reference documentation
   table in §11.4, deployment/Helm configuration, and integration tests for the server/launcher contract.

## 13. Test matrix

Every database row runs against real PostgreSQL through `MA_DATABASE_URL` with a freshly bootstrapped
workspace per test (AGENTS testing rules, `docs/testing.md`). Concurrency tests use two real connections
sequenced by `tokio::sync::oneshot`/`mpsc` gates, and time-dependent tests write explicit past/future
timestamps (`lease_expires_at = now() - interval '2 seconds'`) or assert exact deterministic `delay_ms`
values; no test sleeps, and no test depends on wall-clock drift.

| Area | Required coverage |
| --- | --- |
| Migration and schema | fresh database applies all migrations including 0062–0064; every CHECK rejected by a violating insert (current-and-stopped, cleanup-on-non-terminal, online-without-first-online_at, negative counters, **failed-with-a-lease-and-no-cleanup-pending**) and the one relaxing case accepted (**failed with `cleanup_required` and a lease**, §2.3); both partial unique indexes enforced; after 0064 no index is `INVALID` and both `environment_keys` indexes exist as `isvalid`; runtime-role assertions execute as `runtide_app` and `runtide_bg` under `SET LOCAL ROLE`, verifying the `runtide_bg` `environment_keys` sweep/retention grant and the minimal new-table grants |
| Auth function swap | `runtide_authenticate_environment_key` returns the appended column, the pre-0062 three-column `SELECT` still resolves against the four-column `RETURNS TABLE`, and after 0062 the function's grants are the three statements 0014 applied (`has_function_privilege` asserted for the app role, and `has_function_privilege(..., 'PUBLIC', 'EXECUTE')` false) |
| Desired-state CRUD | first `PUT` creates the row with `revision = 1`; equivalent `PUT` leaves revision, launch rows, credentials, and audit untouched; profile change increments revision exactly once; concurrent `PUT`s (two gated connections) produce consecutive revisions with no skip and exactly one current launch; unknown environment and cross-Workspace `PUT`/`GET` return `404` |
| Launch lifecycle | `requested` → claim → `provisioning`; claim returns persisted attempt/backoff/last-error state; second claim while lease is live returns nothing; expired lease is reclaimed by a different `lease_owner` with `lease_generation + 1`; stale-token report after re-claim writes nothing and returns `launch_lease_lost`; `release` keeps state and clears the lease, making the row immediately claimable |
| Presence and attribution | launch-credential poll with `anthropic-worker-id` marks `online`, sets `first_online_at`, and resets `consecutive_failures`; same poll without the header does not; manual-key poll never marks `online` and never resets the counter for a `failed`/`provisioning` launch; matching and mismatching `x-runtide-launch-request-id` (mismatch keeps credential authority, logs, request still `200`); label headers recorded verbatim, over-long/non-printable values dropped; a manual poll by the same `worker_id` cannot clear a recorded `launch_request_id`; a launch-credential poll on a `stopped` launch leaves it `stopped`; per-work `heartbeat` leaves launch state untouched; idle worker with no queued work reaches `online` |
| Revival of a failed launch | a `failed` row that has a `worker_id` and `cleanup_required` set, given a real launch-credential `work.poll` with `anthropic-worker-id`, transitions to `online` in one statement with `terminal_reason`, `finished_at`, and `cleanup_required` cleared, `consecutive_failures = 0`, and no lease left on the row (the same assertion expressed as: the statement does not raise `CheckViolation`); `worker-status` then reports `launch.state = "online"`, `terminal_reason = null`, `waiting_for_cleanup = false`; the revived row is claimable again in the same test and a claim on it yields `cleanup_only: false`; a `stopped` row polled by a stale launch credential stays `stopped` with its credential revoked |
| Revival versus a cleanup holder | two gated connections with both orders driven explicitly, never by timing. Poll first: the revival clears the cleanup lease and bumps `lease_generation`, and that holder's later `stopped` and `progress` reports both answer `launch_lease_lost` with zero writes. Holder first: its claim holds the row lock, the poll's `SKIP LOCKED` skips the marking and leaves the row `failed`, the holder's `stopped` report clears only `cleanup_required`, and the following poll revives the row to `online`. The test asserts the final row is `online`, unleased, `cleanup_required = false`, and that exactly one `worker_launch.cleanup_completed` audit row exists |
| Presence expiry | `online` row with `last_polled_at` past the timeout falls to `provisioning` keeping `attempt_count`; sweep with `consecutive_failures` at threshold goes to `failed` and clears the lease; sweep batch bound respected; `presence_fresh` in `worker-status` matches |
| Backoff and threshold | deterministic `delay_ms` values and the `[0.5 d, d]` property test; five `worker_failed` reports produce four `provisioning` states with increasing `next_attempt_at` and then `failed` with `terminal_reason = 'failure_threshold'`; a claim before `next_attempt_at` returns nothing; `worker-retry` clears counters and `next_attempt_at`; `worker_started`/`progress`/`adopted` never change counters |
| Manual vs auto coexistence | Environment with both a manual worker and a failed auto launch: `workers.total = 2`, `active` per window, `auto_online = false`, `launch.state = 'failed'`, and a Session's work is claimed by the manual worker (existing queue behavior unchanged) |
| Quota, queue, and rate | cap counts distinct Environments, not launch rows; `failed`/`stopped` occupy no slot; equivalent `PUT` performs no admission; profile change from `provisioning` replaces the slot with no increment to the count; retry from `failed` needs a slot and does not double-count its own Environment; concurrent `PUT`s for distinct Environments at the cap allow exactly `cap - existing`; the three admission rejections: `worker_active_quota_exceeded`, `worker_launch_queue_full`, and `worker_launch_rate_limited` (lane counts `POST /v1/environments`, `DELETE /v1/environments/{id}`, `PUT` desired state, and `worker-retry`; a second Workspace is unaffected; window rollover admits again) |
| Configuration validation | `ma-server::config` unit tests reject `MA_WORKER_LAUNCH_LEASE_SECONDS < 2 * MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` with a message naming both variables and accept the default pair at exactly 2x; the same suite rejects `BACKOFF_MAX < BACKOFF_INITIAL`, `FAILURE_THRESHOLD < 1`, and a non-positive `SWEEP_SECONDS`, and asserts the lease clamp at both boundaries (`14 → 15`, `901 → 900`) rather than by range sampling; a test asserts the ratio rule lives in exactly one place in `ma-server::config` so a second copy cannot drift |
| Rate-lane isolation | the pre-existing `workspace_rate_windows` limiter tests are unmodified and still pass; a lane request writes only `workspace_rate_lane_windows` and an ordinary request only `workspace_rate_windows`, so the two limiters can never share a counter or a `Retry-After` |
| Concurrency and singleflight | two simultaneous claims of the same launch: exactly one lease; claims across 8 Environments never exceed the global cap including the in-flight claim; two replicas racing an expired lease produce one `lease_generation` winner; `SKIP LOCKED` claim while an extension `PUT` holds the desired row locks in the documented order (asserted by `pg_locks` observation, not timing); poll presence never blocks behind a concurrent launch update |
| Admission section | two gated connections issuing `PUT` for **different Workspaces** at the global queue bound admit exactly `bound - existing` rows in total and the loser gets `worker_launch_queue_full`, which is the case that needed the shared lock rather than the per-Workspace limits row; a claim's `global_active` count never exceeds `MA_WORKER_LAUNCH_GLOBAL_CAP` across interleaved claims from two connections; a `release` (lease cleared, state kept) leaves the row counted in the cap |
| Admission lock behavior | a report path (`worker_failed`) against a row whose admission lock another gated connection holds still proceeds, proving reports are not serialized behind admission; the `55P03` path is driven by holding the lock on one gated connection and asserting `worker_launch_contended` from the other (no sleep) |
| Credentials | issue returns plaintext once and stores only a hash, and the response carries `Cache-Control: no-store`; concurrent issues for the same launch serialize through the launch row lock into sequential rotations that leave exactly one active row (and the unique-index race maps to `launch_state_conflict`); after rotation the old key authenticates `401` and the new key polls successfully in the same test; stop, supersede, archive, `failed`-at-threshold, and `unknown_profile` each revoke; issue is rejected without a live lease and on `requested`/`failed`/`stopped`, including a `failed` row that currently holds a cleanup lease; a launch credential never works for another Environment or on any non-work route |
| Orphan and cleanup | supersede with `worker_id` set produces `cleanup_required` on the prior row, `blocked_by_launch_id` and `waiting_for_cleanup` on the new row, and exactly one `is_current` row throughout; the new row becomes claimable only after a `stopped` report clears the flag; a failed launch that never started a worker is not blocked; cleanup-only claim is exempt from the global cap; the snapshot lists a non-current launch with pending cleanup; reaper stop is idempotent when the resource is already gone |
| Cleanup of a failed launch | a launch driven to `failed` at the threshold **with** `worker_id`/`provider_ref` set is returned by a claim as `state: "failed", cleanup_only: true`; `worker_started` and a credential issue against that row are both `launch_not_claimable`; its `stopped` report clears only `cleanup_required` and the lease, keeping `failed`, `terminal_reason`, `last_error_*`, `attempt_count`, and `consecutive_failures`; the replacement row from `worker-retry` is unclaimable before that report and claimable after it, with `waiting_for_cleanup` flipping `true` → `false` across the same two calls; a second cleanup claim of the same row finds nothing once the flag is clear |
| Archive, delete, gate | Environment archive sets the gate, terminalizes and revokes, and makes the row unclaimable; workspace archive gates every row and every current launch of the Workspace; re-archive is a no-op; environment delete cascades desired/launch/credential rows; a claim for a gated launch never appears in a claim response; a `PUT` against a gated row returns the documented conflict |
| RLS and lanes | exactly the five §2.8 launcher policies exist (asserted by name against `pg_policies`, so an added policy fails the test rather than passing silently); with `app.launcher_id` unset the launcher tables are invisible to the app role; the workspace policy still isolates two Workspaces' launch rows in both directions; a GUC-bearing transaction can insert but not `SELECT` `audit_log`; a unit test asserts the GUC setter appears in exactly one helper, and the launcher-lane source contains no `FROM workspaces` or `FROM environments` reference |
| Presence and key policy | a GUC transaction reads `environment_work_workers` successfully but its `INSERT` fails `42501` and its `UPDATE`/`DELETE` are refused with `42501` or zero affected rows, leaving the rows unchanged; it cannot read, revoke, or insert a **manual** `environment_keys` row (`launch_request_id IS NULL`) in either direction while doing all three for a launch-bound row; a read of `environments`, `sessions`, `environment_work`, or `workspace_rate_windows` in a GUC transaction returns no rows |
| Launcher unit/integration | configuration load rejects bad profiles/placeholder/`command`/credential mode and the `production` + `local` sandbox combination; deterministic placeholder substitution rejects label-unsafe values and never spawns a shell; `local-process` start/probe/stop against a stub executable; `external-spec` argv rendering against a recording stub binary; `unknown_profile` report path; `next_attempt_at` honored; snapshot paging; reaper set difference; startup adoption from a work root fixture |
| Extension API contract | every literal route exists with the documented method; response fields exactly as §4.2/§4.4; `Idempotency-Key` replay equivalence; `worker_launch_disabled` when unconfigured; environment key and session token rejected; `no-store` on the credential response; error codes registered in `docs/compatibility.md` |
| Compatibility regressions | `make spec-check` unchanged; the pinned `/v1/environments` request/response and the work protocol fixtures byte-identical; `ma-worker` offline conformance suite passes with and without the extension headers; `environment_work_stats` values identical to pre-change for a manual-only Environment |
| Observability | each implemented metric in §11.3 moves on its trigger (`runtide_worker_launch_transitions_total` and `runtide_worker_launch_backoff_seconds` from claim/report results; `runtide_worker_launch_presence_expired_total` from sweep-expired launches); audit rows present for the §11.1 actions with no credential material in `details` (asserted by substring scan); `ma-server doctor` reports a stuck `requested` launch and a stuck `cleanup_required` launch (Workspaces at cap deferred until launcher-lane ops access to `workspace_limits` exists) |
| Restart and durability | server restart mid-`provisioning` leaves the row and its counters intact; launcher restart adopts from the work root and does not start a second worker; a launcher killed while holding a lease is reclaimed by the second replica, which reports against the persisted attempt count; the convergence case is asserted on the presence field the snapshot returns: launch live, lease forced expired with `lease_expires_at` in the past while `last_polled_at` stays fresh, second claimant sees `presence_last_seen_at` fresh and reports `adopted`, and the test asserts exactly one `worker_started` was ever recorded for the launch |

## 14. User-visible acceptance

- Create an Environment, `PUT` desired state with the default profile, and within the reconcile plus boot
  window `worker-status` reports `online`; a Session in that Environment runs `bash` with no manual key and
  no manual worker.
- With `MA_WORKER_LAUNCH_ENABLED=false`, or with no launcher running, the writes either fail with
  `worker_launch_disabled` or leave the launch visibly `requested`/`failed`/`stopped`; nothing reports a worker
  that does not exist, and the manual environment-key flow is unchanged.
- Killing the worker (provider exit) yields `worker_failed` reports with growing `next_attempt_at`, and
  recovery after a successful relaunch resets the counter; at the threshold the Environment shows `failed`
  with the launcher's error, and Retry produces a fresh `launch_request_id` at the same revision.
- Profile change replaces the worker without ever showing two current launches; `worker-status` reports
  `blocked_by_launch_id` while cleanup is pending, and the replacement only starts after cleanup is confirmed.
- Two launcher replicas converge on one active worker; a crashed replica's lease is reclaimed and the second
  replica receives the persisted attempt and backoff state. Reclaiming a launch whose worker is still polling
  shows up as `adopted` rather than a second worker, and the Environment's work queue never sees two workers
  for one launch.
- A crash-looped Environment that had a real worker keeps its provider resource collectable: the launcher
  reports the cleanup, `worker-status` shows the failure and `waiting_for_cleanup` clears, and Retry then
  starts a replacement instead of waiting forever on a launch nobody will clean up.
- A worker that is observed polling again after its launch went `failed` (slow provider boot, an operator
  restarting the same container) moves the launch back to `online` without any Retry, and `worker-status`
  reports a live Environment rather than a stale failure.
- A manual worker serving the Environment is reported separately from a failed auto-launch in
  `worker-status`, and its presence never marks the launch `online` nor clears its backoff.
- Unknown profile names are accepted by the API, claimed, and reported `failed` with `unknown_profile`, never
  silently served by a different provider.
- Repeated Environment create/delete cycles stay inside the per-Workspace cap, the global cap, the queue
  bound, and the rate lane, with no post-create/delete cooldown anywhere; launcher-managed processes do not
  grow without bound.
- Archive or delete of the Environment or Workspace stops reconciliation, revokes the worker credential, and
  makes further claims impossible; launcher cleanup remains idempotent with the worker unreachable.
- No plaintext credential ever appears in `worker-status`, admin key listings, audit details, server or
  launcher logs, or metrics; `make spec-check`, the compatibility suites, and the migration/RLS suites stay
  green.

## 15. What this document decides on top of ADR 0067

Recorded so a reviewer can check each one against the accepted ADR rather than rediscover it:

| Decision | Where |
| --- | --- |
| Launcher transport lives at `/internal/launcher/**`, outside `/v1`, with its own middleware lane | §1.2, §5.2 |
| Launcher credential is deployment configuration compared as hashed digests in constant time, rotated by file edit, with a distinct `ma_lau_` prefix so no Workspace route can accept it | §5.1 |
| The launcher lane gets narrow permissive RLS policies keyed on a transaction-local `app.launcher_id`, instead of cross-Workspace `SECURITY DEFINER` writes, and therefore archives are denormalized into `state_gate` | §2.2, §2.8 |
| Supersede blocks the replacement launch on predecessor cleanup through `blocked_by_launch_id`, and a terminal launch that never started a worker never blocks | §4.5, §6.5 |
| A `failed` launch can be observed back to `online` by launch-credential presence; launcher restarts stay forbidden until change/retry | §6.2, §6.6 |
| Jitter is a deterministic hash of `(launch_request_id, attempt)` inside `[0.5 d, d]` so one server-side curve is testable and replica-independent | §3 |
| Per-Workspace cap is `workspace_limits.max_active_workers` with a deployment default, serialized on the limits row like `max_active_sessions`; the churn lane is a lane-keyed counter table that copies the existing limiter's statement shape instead of re-keying its table, and it also covers pinned Environment create/delete | §2.6, §2.7 |
| Cleanup completion is reported through the existing `stopped` report event rather than a fifth operation, keeping the operation set closed | §5.5 |
| `ma-worker-launcher` ships two real providers, `local-process` and a declarative `external-spec` that shells out to an operator-configured absolute binary with validated placeholder substitution | §8.3 |
| Migrations `0062` (transactional: tables, columns, constraints, policies, grants, auth/queue-depth functions) and `0063`/`0064` (`-- no-transaction`, one `environment_keys` index each, built `CONCURRENTLY` because that table is on the worker poll path) | §2.1, §2.4 |
| Each claimed row receives its own lease token in the batch lease update, so a lease stays bound to exactly one launch; the cluster-wide queue depth aggregate is a read-only `SECURITY DEFINER` count because forced workspace RLS hides other Workspaces' launch rows from the write lane | §4.3, §5.4, §5.8 |
| `state_gate` is a permanent column, not a denormalization to be retired: it is the only archive fence the launcher lane can evaluate without an `environments` policy, and no migration plans to drop it | §2.2, §2.8 |
| `state_gate` denormalized from `environments` so the launcher lane needs no `environments` policy, kept current by the archive and workspace-lifecycle transactions in the same statement that archives the row, with no database trigger involved | §2.2, §2.8, §6.4.8 |
| Supersede terminates the old row and clears `is_current` in the same transaction as the replacement insert, and the replacement waits in the claim predicate through `blocked_by_launch_id` rather than through a `pending` state, so cleanup discovery never depends on currency | §2.3, §6.2, §6.4.1, §6.5 |
| One transaction-scoped advisory lock serializes the whole admission section - extension writes, retries, and claims - so all three caps and counters are exact cluster-wide instead of three best-effort counts; reports deliberately take no such lock because they only release capacity | §4.3, §5.4, §6.3 |
| The global active cap counts current `provisioning`/`online` rows regardless of lease liveness, so a renew gap cannot hand a live worker's slot to another replica | §5.4 |
| A `failed` launch keeps a lease only while `cleanup_required` is true, and cleanup claims cover `stopped` **and** `failed`, so a crashed worker's provider resource is collectable and a retry's replacement is never blocked forever | §2.3, §5.4, §5.5, §6.2 |
| A presence revival of a `failed` launch clears `terminal_reason`, `finished_at`, `cleanup_required`, and any cleanup lease in the same statement, bumping `lease_generation` so the previous cleanup holder is fenced rather than left believing it owns the launch; the `CHECK` set forces the first three and re-arms cleanup re-arming later from `worker_id`/`provider_ref` | §6.2, §6.4.6 |
| `MA_WORKER_LAUNCH_LEASE_SECONDS >= 2 * MA_WORKER_LAUNCH_PRESENCE_TIMEOUT_SECONDS` is a startup-validated invariant, not a default that happens to work, because the adoption decision, the sweep, and the active cap all read that ratio | §5.4, §5.7, §6.4.7, §9.1 |
| The snapshot's presence read is authorized by a fifth, read-only, GUC-gated launcher policy on `environment_work_workers`, because adopting instead of double-starting is decided from that field | §2.8, §5.7, §8.4 |
| The `environment_keys` launcher policy requires `launch_request_id IS NOT NULL` in both clauses, so manual environment keys are unreachable from the launcher lane in either direction | §2.8, §5.8 |
| The lease TTL is server-issued in the claim and report responses with no launcher-side counterpart, and the renew cadence is derived from it | §5.3, §9.1, §9.3 |
| The deterministic jitter hash lives in `ma-domain` with a `sha2` dependency (precedent: `ma-api`), not in `ma-store`, keeping the curve and its unit test in the pure crate | §3 |
| The external-spec credential path is the mounted file plus `--environment-key-file` only, because `ma-worker` has no environment pass-through and a key on the command line would land in the provider's inspectable argv; no provider puts a launch credential into a child environment or into launcher argv | §8.2, §8.3, §10 |
| `environment_keys.launch_request_id` exists solely to fence presence: the worker's claim and poll take no attribution parameter and `x-runtide-launch-request-id` is log-only, because the official worker sends no attribution and the pin forbids changing its protocol | §6.1, §6.4.6, §7.2 |
| The launcher credential lives in process memory and the launch credential only in a `0600` file the worker reads, so no secret store or keyring dependency is added anywhere in the design | §5.6, §8.2, §10 |
| The report precondition matrix, including which events a terminal or cleanup-pending row still accepts | §5.5 |
| The launcher credential is reduced to SHA-256 digests plus a stable per-line `launcher_id` label at startup, compared against every digest without early exit, rotated by file roll only, and never rotatable through any route the launcher can call | §5.1, §5.2, §10 |
| Presence attribution comes only from the polling credential's own `launch_request_id`, never from a header, and the existing 5-second write-rate protection becomes a `CASE` so a rate-limited poll cannot drop attribution or labels | §7.2, §7.3 |
| The Workspace-archive fan-out follows the transaction's existing dream-cancellation shape and touches no session or dream row, so its lock set and audit ordering stay as they are | §6.4.8 |
| The exact `pg_advisory_xact_lock`/`set_config` idiom, `Cache-Control: no-store` on every internal response, and the header-mismatch rule (ignore for attribution, `warn` log, never a 4xx on a pinned path) are specified rather than left to the implementer | §5.2, §5.4, §7.2 |
| The fixed implementation constants (lock timeout, clamps, bounds, derived worker id, reused presence window) that are deliberately not configuration | §9.3 |
| `unknown_profile` is terminal on the first report instead of consuming the backoff ladder | §8.4, §9.4 |
