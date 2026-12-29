# Upgrade guide

This guide covers upgrading a Runtide deployment between releases. Pre-1.0 releases are development
previews; check `CHANGELOG.md` and this guide for breaking changes before every upgrade.

## Before upgrading

1. Read `CHANGELOG.md` for the target version and any release-specific upgrade notes in this file.
2. Confirm the target tag matches the workspace version and that the CI `release-gate` passed.
3. Take a backup that contains Postgres, the blob store, and the key material needed to unwrap
   workspace DEKs together. Use the backup-set/PITR/restore scripts and `deploy/backup/` templates in
   [`backup-restore.md`](backup-restore.md); target-topology scheduling, WAL archiving, offsite
   copies, blob/KMS recovery, and an exercised restore drill remain operator evidence requirements.
   For Kubernetes, the upgrade wrapper's `--backup-dir <dir>` option can create a pre-upgrade
   logical dump before mutating the release (set `MA_DATABASE_URL` for the backup role).
4. Record the currently running image digest and database migration version (`_sqlx_migrations`).
5. Verify configuration variables against `.env.example` and, for Kubernetes, the values documented
   in [`helm.md`](helm.md). Removed or renamed variables are listed as breaking changes in
   `CHANGELOG.md`. Security hardening in this tree requires production `https` for
   `MA_SERVER_BASE_URL` (chart `server.publicBaseUrl`), `MA_OIDC_ISSUER`/`MA_OIDC_JWKS_URI`,
   `MA_VAULT_ADDR`, `MA_S3_ENDPOINT`, and `MA_OTEL_EXPORTER_OTLP_ENDPOINT`; admin CLI
   credentials come only from `MA_API_KEY`/`--api-key` (no `ANTHROPIC_*` fallback) and non-loopback
   `MA_BASE_URL` must use `https` with redirects disabled.
6. Run the production validation script against the current target before changing it and record
   the evidence report:
   ```sh
   bash scripts/validate-production-deployment.sh --mode k8s \
     --k8s-namespace runtide --k8s-release runtide \
     --server-url https://runtide.example.internal \
     --output evidence/pre-upgrade-validation.txt
   ```
   Run the script from the checkout matching the currently deployed release (or pass
   `--migrations-dir DIR` for that release) so the migration checksum check expects the schema
   that is actually deployed; after the upgrade, run it again from the target release checkout.
   See [`production-validation.md`](production-validation.md) for role setup, compose/env modes,
   and acceptance evidence.

## Database migrations and zero-downtime rollout

Migrations are append-only and have no automatic down migrations.

1. Run migrations as a separate pre-deploy step before new replicas start:
   ```sh
   ma-server migrate
   ```
   In containers, run the same image with the server environment and the `migrate` subcommand, for
   example:
   ```sh
   docker run --rm --env-file .env <image>:<tag> migrate
   ```
   For Kubernetes, either create a one-off Job from the release image running `ma-server migrate`
   with the server ConfigMap/Secret, or set `migrations.enabled=true` to let the chart's
   pre-install/pre-upgrade hook Job run it with `MA_DATABASE_MIGRATE_URL` before Deployments roll
   (`scripts/upgrade-runtide.sh` enables it by default). Do not rely on `MA_AUTO_MIGRATE` in
   production; `MA_DATABASE_MIGRATE_URL` must be a privileged schema-owner/BYPASSRLS role while
   `MA_DATABASE_URL` stays the non-owner/non-BYPASSRLS application role. Migrations `0054`,
   `0055`, `0056`, and `0057` follow the same `0014` topology: their global identity/membership and
   public enrollment security-definer functions and forced-RLS identity reconciliation require that
   privileged schema-owner/BYPASSRLS migration role and fail loudly under a non-bypass role.
   Migration `0057` adds `user_profile_enrollment_urls.consumed_at` (nullable, existing rows remain
   pending until expiry) and grants the new enrollment lookup/completion functions to `runtide_app`
   when present; a differently named application role needs explicit `EXECUTE` grants as listed in
   [`production-validation.md`](production-validation.md). Migration `0056` re-backfills mapped
   `kind='user'` principals created by the retired OIDC JIT helper after 0054 into global users,
   identities, and memberships, then drops and revokes
   `runtide_oidc_principal(text,text,text,text,text)`. Complete the migration step before rolling
   the new server image and do not run old server binaries after 0056: mixed-version OIDC JIT
   operation is unsupported, and `scripts/validate-production-deployment.sh` fails if the legacy
   helper still exists. Deploy the migration and server cutover together with the matching client
   that supports the Workspace selector contract. The migration keeps existing Workspace API keys,
   environment keys, session tokens, roles, audit rows, and resource ownership.

   If an old server ran after migration `0054` and before `0056`, mixed-version OIDC activity can
   leave legacy rows that make `0056` fail loudly and roll back instead of reconciling
   automatically. Stop all old server binaries first, keep a backup, and use the workspace, user,
   and principal ids in the migration error to repair the rows before re-running
   `ma-server migrate`:
   - `active human principal ... conflicts with existing membership principal`: the retired OIDC
     JIT helper created a new active principal for a user whose membership still references an
     older principal (often one disabled by the old binary). If the new active principal is the
     intended member, repoint the membership and clear any removal timestamp before re-running
     the migration: `UPDATE workspace_memberships SET principal_id = '<active_principal_id>',
     removed_at = NULL WHERE workspace_id = '<workspace_id>' AND user_id = '<user_id>';`. If the
     new JIT principal is unwanted, instead disable it
     (`UPDATE principals SET disabled_at = now() WHERE id = '<jit_principal_id>';`) and keep the
     user's membership as a historical removal
     (`UPDATE workspace_memberships SET removed_at = COALESCE(removed_at, now()) WHERE workspace_id = '<workspace_id>' AND user_id = '<user_id>';`)
     so the disabled historical principal invariant holds.
   - `active human principal ... has a removed membership`: the old binary re-enabled a principal
     whose membership had already been removed. Either restore the membership by clearing
     `removed_at` on the matching `workspace_memberships` row, or keep the removal and disable the
     re-enabled (or newly created JIT) principal with `UPDATE principals SET disabled_at = now()
     WHERE id = '<principal_id>';`. After disabling, verify no other active human principal exists
     for the same Workspace and user.
   Re-run `ma-server migrate` only after old binaries are stopped and the rows satisfy these
   invariants; `0056` still verifies them and rolls back the whole transaction on any remaining
   mismatch.

   Migrations `0058`, `0059`, and `0060` are additive/expand-only and compatible with application
   rollback. `0058` adds nullable/defaulted internal dream lease and attempt columns plus a
   claimable index; old binaries ignore the columns and indexes and simply do not execute dreams,
   while a rollback from the new server leaves any pending/running dreams without an executor
   until a new server is restored. `0059` and `0060` add concurrent indexes for queue retention
   cuts; old binaries ignore them. If a concurrent index build fails or is interrupted, inspect
   `pg_index.indisvalid`, drop the invalid index with `DROP INDEX CONCURRENTLY`, and re-run
   `ma-server migrate` as described below; do not run destructive down migrations.
2. If the release notes mention legacy `NOT VALID` constraints, run:
   ```sh
   ma-server validate-constraints
   ```
3. Confirm `/readyz` returns 200 on the running deployment after migrations and on each new pod.
   `/readyz` fails while migrations are missing, out of order, failed, or checksum-mismatched, so a
   failed migration blocks traffic instead of serving with an old schema.
4. Roll the server Deployment with the new image digest. The chart defaults to
   `rollingUpdate.maxUnavailable: 0` / `maxSurge: 1` with a server PodDisruptionBudget and
   startup/liveness/readiness probes, so the previous replica keeps serving until new pods pass
   `/readyz`. A 5-second preStop sleep lets load-balancer endpoints drain before the server's
   bounded graceful shutdown starts.
5. Roll the worker Deployment. With multiple replicas the chart keeps a worker available during
   rollout (`maxUnavailable: 0`) and a PodDisruptionBudget protects voluntary evictions. Workers
   claim work from the server, reconnect event streams, drain on SIGTERM within the 120-second
   termination grace period, and release/expire leases according to the heartbeat rules. Helm
   applies server and worker Deployment updates in the same release; server readiness gates
   traffic while workers roll, and workers can run mixed versions during the rollout. If a release
   has a protocol change that requires strict server-before-worker ordering, upgrade the server
   image/values first, wait for `/readyz` and rollout completion, then roll the worker.

Migration `0065_harness_claim_fairness_indexes.sql` is expand-only: it adds two partial
`harness_runs` claim indexes in a transactional migration with no table, column, RLS, grant, or
`0010` index changes, and is compatible with the previous server binary. Apply it with
`ma-server migrate` before rolling the server so unscoped harness claims use the new indexed
round-robin query.

Migrations `0024`-`0042`, `0059`-`0060`, and `0063`-`0064` create or drop indexes with `CONCURRENTLY`
in single-statement `-- no-transaction` files; run one migrator at a time because a second migrator
waiting on the advisory lock can deadlock with a concurrent index build. If a concurrent index
migration fails, inspect `pg_index.indisvalid`, remove any invalid index with `DROP INDEX
CONCURRENTLY`, and re-run `ma-server migrate` (create migrations omit `IF NOT EXISTS` so invalid
leftovers fail loudly); migration versions are append-only and have no down migrations.

Environment worker auto-launch migrations `0062`-`0064` are expand-only and compatible with the
previous server binary: `0062` adds the desired-state/launch/churn-lane tables, nullable
`environment_keys.launch_request_id`, the presence attribution/label columns, nullable
`workspace_limits.max_active_workers`, the launcher-plane RLS policies, and the replaced
`runtide_authenticate_environment_key` (keeping its first three output columns); `0063` and `0064`
each carry one `CREATE INDEX CONCURRENTLY` on `environment_keys` in a `-- no-transaction` file,
because that table is on the worker poll path. Apply all three with `ma-server migrate`, roll the
server with `MA_WORKER_LAUNCH_ENABLED=false`, configure `MA_WORKER_LAUNCH_CREDENTIAL_FILE` (or the
development-only inline credential), start the launcher/clients, and then enable the plane. A failed
concurrent index build leaves an invalid index; drop it with `DROP INDEX CONCURRENTLY` and re-run
`ma-server migrate`. Rolling the server binary back leaves the new tables/columns/indexes unused
by the older binary: desired rows are inert, no claims happen, and any already-issued launch
credential keeps working as a plain environment key. Deleting the new tables is destructive and
loses launch history and credential attribution; an older binary never writes `launch_request_id`,
so new attribution exists only on credentials issued while the newer binary ran.

Enable and disable order: after the three migrations and a server roll with
`MA_WORKER_LAUNCH_ENABLED=false`, provision the private launcher HTTPS route/gateway (production
`launcher.apiUrl` must be reachable and forward only `/internal/launcher/**` to the server Service;
the chart does not create it and the public Ingress must not expose that path) and the launcher
credential file, start the launcher (with a homogeneous profile set containing the server's
`MA_WORKER_LAUNCH_DEFAULT_PROFILE`), then set `MA_WORKER_LAUNCH_ENABLED=true` and roll the server
again. To disable, first roll the server with `MA_WORKER_LAUNCH_ENABLED=false` (writes return
`worker_launch_disabled`/`launch_disabled`, no new claims are issued), then scale the launcher down:
on shutdown it sends `release` for managed leases and stops provider resources that are terminal or
have `stop_on_release=true` (default `true` for `external-spec`, `false` for `local-process`).
Already-issued launch credentials remain valid ordinary environment keys, desired state and launch
history stay in the database, and no destructive schema change is required. Rotate launcher
credentials with the file procedure under "Configuration and key-material changes". In Helm, the
server credential key can hold multiple plaintext/`sha256` lines and supports append-then-roll
without downtime, but the launcher credential file must contain exactly one plaintext `ma_lau_...`
line: the shared default `MA_WORKER_LAUNCH_CREDENTIAL` key cannot hold two lines while the launcher
is running. For zero-downtime rotation configure separate server and launcher Secret keys/Secrets
(server key holds old+new lines; launcher key holds one line) and follow
[`helm.md`](helm.md); otherwise stop/scale the launcher to zero, replace the shared key with the
single new plaintext credential, roll server/launcher, and accept a brief launcher-API interruption
(already-issued worker credentials keep working). Roll both Deployments after rotation because they
read the credential file at startup (the chart does not restart pods on Secret changes).
Single-launcher is the default topology; homogeneous multi-replica launchers claim through
server-issued leases and may roll one replica at a time, but every replica must carry the identical
profile set, each replica needs its own work-root volume (do not share a single-writer PVC), and
`external-spec` provider discovery should be configured (`list_args`) so adoption and reaping do not
depend on one pod's local work root.

Migrations `0039` and `0043`-`0046` drop constraints with a brief metadata-only `ACCESS EXCLUSIVE`
table lock, split into small table groups; apply them in a low-traffic window.

If a migration is explicitly documented as stop-the-world in the release notes, stop both server
and worker replicas before running it and start them again afterward.

## Deployment isolation profile and marker

`MA_ISOLATION_PROFILE` (`workspace_shared` default, `owner_scoped`, or `owner_scoped_strict`) is
deployment startup configuration validated before serving. Every value is valid in every deployment
profile; an invalid value fails startup and `config check`/`doctor`. The profile is not a Workspace
runtime setting and cannot be changed through any API or PATCH route.

Migration `0061_runtime_authorization_core.sql` creates the single-row deployment-global
`deployment_isolation_profile` marker (`id = 1`, `profile`, `previous_profile`, `recorded_at`,
`relaxed_at`). It is owned by the migration role, has no RLS policy, grants `PUBLIC` nothing, and
grants runtime roles only `SELECT`, `INSERT`, and `UPDATE`. Startup reconciles the local profile
with the marker using the application connection role:

- marker absent: insert the local profile;
- local stricter than the marker: atomically advance the marker under a row lock and record the
  prior profile in `previous_profile` and the time in `recorded_at`; concurrent starters cannot
  regress the marker;
- local equal to the marker: continue normally;
- local weaker than the marker: refuse to start unless the explicit global
  `--allow-isolation-profile-relaxation` serve flag is supplied. With the flag, the marker records
  `previous_profile`, `relaxed_at`, and `recorded_at`, and startup emits a structured operational
  log with the previous/new profile and reason. Relaxation is deliberately excluded from the
  workspace-scoped `audit_log` because startup has no workspace id and cannot be triggered through
  any runtime API.

Each `ma-server` replica then heartbeats the marker (2-second interval, 5-second read timeout)
using the background database role. A confirmed marker stricter than the replica's local profile
(`local < marker`) fails closed immediately: `/readyz` returns `503`, the
`runtide_isolation_profile_matches_db_marker` metric becomes `0`, and protected human and Workspace
API-key `/v1/**` requests return `503 api_error` with
`error.details.error_code = "isolation_profile_stale"` until the replica is restarted with a
matching profile. A marker read failure never fails open: one transient failure keeps the previous
matching observation, while two consecutive failures or 15 seconds without a successful matching
read (whichever comes first) fail closed as `isolation_profile_unavailable` until a successful read
confirms a match. A confirmed marker weaker than the local profile (for example an external
 database change) becomes unavailable immediately with `isolation_profile_unavailable` and an
 operational log. Worker environment-key routes, session-token routes, public enrollment routes,
 `/healthz`, and `/metrics` are exempt from this additional guard; `/readyz` is not exempt and
 returns 503 while stale or unavailable to drain the replica. The heartbeat reads
 the marker with the background database role (`MA_DATABASE_BACKGROUND_URL`, or `MA_DATABASE_URL`
 when unset): a background-role or marker-read failure drains `/readyz` and fails protected
 human/Workspace-key requests closed after the grace window, but the exempt environment-key and
 session-token data-plane traffic keeps its own capability/claim and database-failure semantics
 without the additional isolation guard error.

Two-step rollout for changing the isolation profile:

1. Roll out binaries that understand the marker and run the heartbeat while keeping
   `MA_ISOLATION_PROFILE` at the current profile. Wait until every serving replica runs that binary.
2. Change `MA_ISOLATION_PROFILE` to the stricter profile and roll restart. Any lagging replica
   still configured for the older profile observes the stricter marker, becomes unready, and fails
   protected requests closed until it is restarted.

Mixing a binary that does not enforce the marker heartbeat with a stricter marker is forbidden;
 complete step 1 before advancing the profile in step 2. A restored backup or PITR snapshot restores
 its marker as database fact, and the same startup comparison applies: a restored marker stricter
 than the environment profile fails startup unless `--allow-isolation-profile-relaxation` is supplied.

Relaxation with Helm uses the server `extraArgs` value, for example a one-rollout override:
`helm upgrade --reuse-values --set server.isolationProfile=workspace_shared --set 'server.extraArgs={--allow-isolation-profile-relaxation}' ...`
(or the equivalent values file). After the relaxing replica starts, remove
`--allow-isolation-profile-relaxation` and roll again so the steady-state Deployment does not retain
the relaxation flag. The flag is only valid on the serve invocation; combining it with an
administrative subcommand fails with a clear CLI error.

Current behavior scope: this release enforces the marker, startup/relaxation rules, heartbeat
fail-closed guard, readiness/metrics exposure, context capabilities, and owner-scoped
authorization for sessions, files, memory stores/memories/versions, dreams, and
deployments/deployment runs (including implicit admin override and strict break-glass).
Context capabilities report `isolation_read_path_enforced: true` and `sees_others_resources`
(`true` in `workspace_shared`, `false` in the owner-scoped profiles), and startup no longer emits
an unenforced-read-path warning. Worker environment-key, session-token, and claim-bound paths keep
their existing capability and claim semantics. Sharing, transfer, and claim routes,
their `sharing` context capability, and member-removal/principal-disable grant revocation are wired
in this release. Dream creation validates `view` on every referenced input memory store and
session before persisting the Dream (invisible inputs `404` with no Dream row; visible lacking the
action `403`; archived memory stores keep `400` after visibility is settled), and the Dream
executor re-checks the recorded creator's access to every input after claiming its lease and
before reading inputs or calling the model (active non-disabled human member, non-disabled service
account, or null creator over owner-null inputs only, under the current profile). A failed re-check
fails the Dream with `dream_authorization_failed`, zero usage, no output, and an
`authorization_revoked` `dream_executor` audit in the same fence; a passed re-check lets in-flight
work complete normally. Dream executor ticks also skip claims—and already claimed leases abandon
without input reads, model calls, or results—while the process isolation guard cannot confirm a
matching database marker, so Dreams remain pending/running until a match is observed. A completed
Dream's output memory store inherits the Dream's owner pair and recorded creator, and a deployment
run session inherits the deployment's owner pair and
recorded creator instead of the scheduler or invoking actor; owner-null parents produce owner-null
children and executors/schedulers/workers never own resources. Session creation and resource
attachment validate each file and memory-store target against the caller (file and `read_only`
memory mounts require `view`; `read_write` and default memory mounts require `use`; invisible
targets are `404`, visible targets lacking the action are `403`, no session or resource row is
written on failure) and deployment resource configuration validates the same targets on create and
resource replacement. In owner-scoped profiles, session resource lists, point reads, and embedded
session `resources` arrays require independent target `view` for file and memory-store attachments
(hidden attachments are filtered, point reads return `404`, GitHub attachments follow session
visibility); target grants apply immediately and session grants never cascade. Files and memory
stores created for a session inherit the session's owner pair and recorded creator through the
store-layer `session_artifact_attribution` helper, workers/executors/schedulers never become
owners, and writes into an existing shared memory store with `use` keep that store's owner and
creator unchanged. Worker environment-key queue routes and claim-bound session-token allowlists,
fencing, and raw hydration keep their existing semantics in all three profiles. Accepted
boundaries: already-open SSE streams are not proactively terminated on grant revocation or member
removal (revocation is request-granularity for new requests, reconnects, and list/get); there is
no session-scoped output artifact route; sharing a session does not cascade grants to attached
resources; background execution re-checks use the recorded principal without key-level provenance;
and existing attachments remain claim-bound for worker hydration until removed. Default
`workspace_shared` behavior is unchanged.

## Automated zero-downtime upgrade

`scripts/upgrade-runtide.sh` wraps the Kubernetes/Helm workflow with readiness gates, a continuous
canary probe, migration-hook verification, and evidence capture. It never prints database URLs or
secret values.

```sh
# Upgrade to a pinned image digest (preferred) or tag.
bash scripts/upgrade-runtide.sh upgrade \
  --namespace runtide --release runtide \
  --values values-production.yaml \
  --image-digest sha256:<digest> \
  --server-url https://runtide.example.internal \
  --backup-dir backups \
  --evidence-dir evidence/upgrade-$(date -u +%Y%m%dT%H%M%SZ)
```

What the script does:

1. Verifies the baseline `GET /readyz` returns 200, records the current Helm revision and
   server/worker images, and optionally creates a backup with `scripts/backup-postgres.sh`.
2. Starts a continuous probe loop against `/healthz` and `/readyz` (default every second) for the
   whole rollout and settle window.
3. Runs `helm upgrade --install ... --wait --set migrations.enabled=true` with the supplied values
   and image; the pre-upgrade hook Job applies migrations before Deployments roll.
4. Waits for server and worker Deployment rollouts, checks the migration hook Job succeeded
   (capturing its logs), checks `readyReplicas >= 2` and at least two ready Service endpoints, and
   checks `/healthz`/`/readyz`.
5. Fails if any probe failed beyond `--allowed-probe-failures` (default `0`). With
   `--auto-rollback` it runs a rollback to the previous deployed/superseded revision and records
   the outcome; the upgrade still exits non-zero because verification failed.
6. Writes `summary.txt`, `commands.log`, `probe.txt`, rollout logs, migration logs, and Helm logs
   under the evidence directory. Keep evidence out of source control and record the required
   fields from [`production-validation.md`](production-validation.md).

Useful options: `--image-tag TAG`, `--image-repository REPO`, `--timeout 10m`,
`--settle-seconds 10`, `--skip-migrations` (not recommended), `--atomic`, `--auto-rollback`.
The positional `verify` action runs the non-mutating readiness/replica/probe checks, and the
`rollback` action tests/executes a rollback explicitly.

## Multi-replica and zero-downtime acceptance evidence

Before claiming the 1.0 deployment gate, run the multi-replica and upgrade validation from
[`production-validation.md`](production-validation.md) against the target topology:

- `scripts/validate-production-deployment.sh --mode k8s ...` passes with zero failures, including
  server/worker `readyReplicas >= 2`, PDBs, probes, `maxUnavailable: 0`, two or more server
  endpoints, forced RLS, role separation, and migration checksums.
- An upgrade from the previous minor release completes through `scripts/upgrade-runtide.sh` with
  zero canary probe failures and the migration Job recorded as succeeded.
- A rollback (`scripts/upgrade-runtide.sh rollback` or `helm rollback`) returns the previous image
  and passes readiness/rollout/probe checks; record the revision and evidence paths.
- The backup/PITR and restore drill evidence from [`backup-restore.md`](backup-restore.md) is
  attached for the same release commit.

Do not edit `_sqlx_migrations` or roll back the schema in place. For a release with an incompatible
migration, restore the pre-upgrade database/blob backup and previous image together.

## Rollback

- **Application rollback for compatible (append-only expand) migrations.** Use Helm rollback or
  the upgrade script with a fresh continuous probe; the chart's `maxUnavailable: 0`, PDB, and
  readiness probe keep traffic on ready replicas:
  ```sh
  # Explicit rollback to a revision (or omit --revision for the previous deployed/superseded revision).
  bash scripts/upgrade-runtide.sh rollback \
    --namespace runtide --release runtide \
    --server-url https://runtide.example.internal \
    --revision <previous-revision> \
    --evidence-dir evidence/rollback-$(date -u +%Y%m%dT%H%M%SZ)
  # Equivalent Helm command:
  helm rollback runtide <previous-revision> --namespace runtide --wait --timeout 10m
  ```
  Verify `/readyz`, rollout completion, and unchanged/expected image digests after rollback. Do not
  run destructive down migrations.
- **Full restore rollback for an incompatible migration.** Stop the server, worker, and any
  launcher, restore the matching database dump and blob copy from before the upgrade, and start the
  previous image with the same KMS/blob configuration and original key material. Do not edit
  `_sqlx_migrations` or apply reverse SQL by hand. Follow [`backup-restore.md`](backup-restore.md)
  and record the restore drill evidence.
- Blob objects are content-addressed; restore the blob store atomically with the database dump.
- Keep `MA_KMS_MASTER_KEY` (development local KMS) or the Vault Transit key/token configuration
  (production profile) unchanged across a rollback. Losing the key that wrapped workspace DEKs
  makes encrypted credentials and session resource tokens unrecoverable even with a database dump.

## Configuration and key-material changes

- **OIDC human authentication and Workspace membership.** OIDC bearer login resolves a global
  user and identity mapping only; first login does not create a Workspace, principal, membership,
  or viewer. Human Workspace-selected requests use the non-authorizing
  `x-runtide-workspace-id` selector (overriding the verified workspace claim default) and require
  active membership; missing selection returns `400 workspace_selection_required`,
  unknown/non-member/removed/disabled selection returns `403 workspace_not_accessible`, and
  `anthropic-workspace-id` is an assertion only (`403 workspace_not_accessible` on mismatch for
  OIDC; workspace API keys retain `404 not_found_error`). Configured OIDC issuers are normalized
  with ASCII-space trimming and trailing-`/` removal. Archived Workspaces reject human OIDC and
  Workspace API key data/admin requests with `403 workspace_archived` after membership/credential
  checks, while active human members keep read-only workspace-list/context access; the owner-only
  `POST /v1/runtide/admin/workspaces/archive` route sets `archived_at` and writes a `workspace.archive`
  audit record, repeated archive returns `403 workspace_archived` without a second transition, and
  there is no unarchive or delete endpoint. Environment-key poll returns HTTP `200` JSON `null`
  immediately for archived Workspaces (never `204` or long-poll); in-flight ack/heartbeat/stop and
  session-token SSE/event/tool-result routes continue for already-claimed work, while new
  sessions/turns/work/retries/harness claims/scheduled deployment runs are denied or skipped;
  settlement, lease/stopping reaper, outbox/SSE delivery, audit, and retention continue. Archived
  data stays retained under existing retention policies for operator export or backup/PITR restore;
  operator owner recovery uses
  `ma-server bootstrap --workspace-name '<exact existing Workspace name>' --admin` (verify the exact
  name first; bootstrap creates a Workspace when absent) and, while zero active human owners exist,
  the owner bootstrap invitation; see
  [`Workspace archive and owner recovery`](#workspace-archive-and-owner-recovery). Coordinate
  migration `0056` and the server rollout; mixed-version servers are unsupported.
  Do not deploy this OIDC cutover independently ahead of the matching client that supports the
  Workspace selector contract; release them together.
- **Security hardening configuration.** Production startup rejects non-https values for
  `MA_SERVER_BASE_URL` (or the `MA_BASE_URL` fallback), `MA_OIDC_ISSUER`, `MA_OIDC_JWKS_URI`,
  `MA_VAULT_ADDR`, `MA_S3_ENDPOINT`, and `MA_OTEL_EXPORTER_OTLP_ENDPOINT`, and requires
  `MA_DATABASE_BACKGROUND_URL` and `MA_AUTO_MIGRATE=false`. The Helm chart mirrors these checks at
  render time and adds `server.publicBaseUrl` / `MA_SERVER_BASE_URL` plus
  `server.auth.rateLimitPerMinute` / `MA_AUTH_RATE_LIMIT_PER_MINUTE` (default 600) and
  `server.auth.maxConcurrent` / `MA_AUTH_MAX_CONCURRENT` (default 128). Admin CLI credentials no
  longer fall back to `ANTHROPIC_BASE_URL`/`ANTHROPIC_API_KEY`; use `MA_BASE_URL`/`MA_API_KEY` with
  `https` (or loopback `http`) and expect redirects to be refused. Migration
  `0021_oidc_principal_workspace_scope.sql` scopes OIDC subject mappings per workspace and preserves
  existing mappings; review the pre-upgrade migration check before rolling out.
- **Launcher credentials (`MA_WORKER_LAUNCH_*`).** Launcher credentials use the distinct
  `ma_lau_...` family and are deployment configuration, not database state. Provide them through
  `MA_WORKER_LAUNCH_CREDENTIAL_FILE` (preferred): a regular, non-symlink file with mode `0600` or
  stricter containing one plaintext `ma_lau_...` value (43 url-safe characters after the prefix) or
  pre-hashed `sha256:<64 hex>` digest per line; blank lines are ignored and malformed, empty, or
  duplicate entries fail startup. `MA_WORKER_LAUNCH_CREDENTIAL` is development-only and rejected in
  the production deployment profile. `MA_WORKER_LAUNCH_ENABLED=true` requires at least one source.
  The server keeps only SHA-256 digests plus stable labels (`default`, `credential-2`, ...) in memory
  and never stores or logs plaintext. For server-only deployments, rotate without downtime by
  appending the new credential line to the server file, rolling the server (the old and new digests
  are both accepted), switching launcher clients to the new credential, removing the old line, and
  rolling the server again. When the chart launcher is enabled, its credential file must contain
  exactly one plaintext `ma_lau_...` line (no `sha256:` digest and no multi-line file), so the shared
  default `MA_WORKER_LAUNCH_CREDENTIAL` key cannot use append-then-roll: use separate server and
  launcher Secret keys/Secrets (server key may hold old+new lines, launcher key one plaintext line)
  for zero-downtime rotation, or stop the launcher, replace the shared key with the single new
  line, roll the server/launcher, and accept the brief interruption. No launcher API route rotates
  credentials. If a pre-PITR backup is restored, previously revoked launch credentials can reappear
  exactly like revoked API keys; rotate the credential file before resuming launcher traffic. In
  Helm, changing the launcher credential Secret requires rolling both the server and launcher
  Deployments; validate the new file modes and rollback path before resuming claims.
- **Changing KMS provider or key material.** Existing workspace DEKs are wrapped by the configured
  KEK. Moving from `MA_KMS_PROVIDER=local` to `vault`, rotating a Vault Transit key, or changing
  `MA_KMS_MASTER_KEY` without re-wrapping the stored DEKs makes existing ciphertext unreadable. The
  store exposes rewrap/rotate primitives and tests, but this build has no operator CLI for them; do
  not switch providers or key material on data you need to keep until a documented rewrap procedure
  or restore-based migration is performed.
- **Changing blob backend.** `MA_BLOB_BACKEND=local` and `s3` store objects under the same logical
  keys but in different locations. Copy/migrate the blob data and keep the database consistent
  before switching; there is no automatic dual-write migration. Plaintext `http` S3 endpoints are
  allowed only for loopback development endpoints; production endpoints must use `https`.
- **Deployment profile.** `MA_DEPLOYMENT_PROFILE=production` requires
  `MA_KMS_PROVIDER=vault`, `MA_BLOB_BACKEND=s3`, S3 endpoint/bucket/credentials, a separate
  privileged `MA_DATABASE_BACKGROUND_URL`, `MA_AUTO_MIGRATE=false`, and `https` for the server public
  base URL, Vault, S3, OIDC, and OTLP endpoints. `ma-worker` in the production profile requires
  `MA_SANDBOX_PROVIDER=container` with a container image (`MA_SANDBOX_CONTAINER_IMAGE`) or
  `MA_SANDBOX_PROVIDER=kubernetes` with its namespace/image/work volume and quota acknowledgement
  (ADR 0043), plus an `https` `--base-url`. The development profile permits local KMS/blobs/local sandbox and loopback HTTP for
  evaluation only.

## Docker Compose (development)

The compose `app` profile builds the release image for local smoke testing:

```sh
docker compose --profile app build
docker compose --profile app run --rm migrate
docker compose --profile app up -d server
```

The `worker` profile starts `ma-worker-launcher`; the server enables worker auto-launch by default
in the Compose quickstart (`MA_WORKER_LAUNCH_ENABLED=true`) and the launcher creates per-launch
worker credentials automatically. The direct one-environment worker remains available under the
`worker-direct` profile when needed:

```sh
docker compose --profile app --profile worker up -d launcher
MA_WORKER_ENVIRONMENT_ID=env_... MA_WORKER_ENVIRONMENT_KEY=ma_env_... \
  docker compose --profile app --profile worker-direct up -d worker
```

Compose remains the local development path (ADR 0018); production deployments use the Helm chart
and external Postgres/S3/Vault services.

## Kubernetes / Helm

1. Update the chart values or release values file. Review `docs/helm.md` for renamed or new keys.
2. Run the pre-deploy migration Job using the new image and the same server ConfigMap/Secret, or
   enable the chart's pre-install/pre-upgrade migration hook with `migrations.enabled=true`
   (`scripts/upgrade-runtide.sh` passes this automatically). The hook reads
   `MA_DATABASE_MIGRATE_URL` from the Secret.
3. Upgrade with an explicit image digest/tag:
   ```sh
   helm upgrade --install runtide charts/runtide \
     --namespace runtide \
     --values values-production.yaml \
     --set image.digest=sha256:<digest> \
     --set migrations.enabled=true \
     --wait --timeout 10m
   ```
   Or use the wrapper with canary probing and evidence:
   ```sh
   bash scripts/upgrade-runtide.sh upgrade \
     --namespace runtide --release runtide \
     --values values-production.yaml \
     --image-digest sha256:<digest> \
     --server-url https://runtide.example.internal \
     --backup-dir backups
   ```
   Use `image.tag` only when an immutable digest is unavailable.
4. Watch server and worker readiness/rollout:
   ```sh
   kubectl rollout status deployment/runtide-server -n runtide
   kubectl rollout status deployment/runtide-worker -n runtide
   ```
   When `launcher.enabled=true`, watch the launcher rollout as well and confirm every replica
   carries the same profile ConfigMap and the server default profile:
   ```sh
   kubectl rollout status deployment/runtide-launcher -n runtide
   ```
   Changing the launcher credential Secret requires rolling both the server and launcher
   Deployments (the credential file is read at startup); the shared default key cannot hold two
   lines for append-then-roll with the launcher enabled (use separate server/launcher keys or a
   brief stop/rotation window; see [`helm.md`](helm.md)). Keep `/internal/launcher/**` and
   `/metrics` out of the public Ingress/edge during upgrades; NetworkPolicy is L3/L4 only and cannot
   filter by path. Production `launcher.apiUrl` must point at the private HTTPS route/gateway
   forwarding only `/internal/launcher/**` to the server Service (the chart does not create it); a
   public `/healthz` 200 does not verify that route.
5. Verify `/healthz`, `/readyz`, a known workspace API request, and worker claim activity. Run
   `scripts/validate-production-deployment.sh --mode k8s --k8s-namespace runtide
   --k8s-release runtide --server-url https://runtide.example.internal` and attach the output.
   The chart's default public Ingress paths are now explicit `/v1`, `/user-profiles`, `/healthz`,
   and `/readyz` (not catch-all `/`). Before upgrading a deployment with a custom ingress values
   file, replace any covering `/` path with these explicit paths (or keep `/healthz`/`/readyz`
   reachable via `kubectl port-forward` for the scripts); `/metrics` and `/internal/launcher/**`
   must stay off the public Ingress. Rendering fails whenever `ingress.enabled=true` and an ingress
   path covers `/internal/launcher` or `/metrics`.
6. If the release contains an incompatible migration and a rollback is needed, restore the backup as
   described in "Rollback" and reinstall the previous chart/image. For compatible migrations use
   `helm rollback` or `scripts/upgrade-runtide.sh rollback` and re-verify readiness.

## Version-specific notes

The repository is pre-1.0. There are no accepted 1.0 upgrade guarantees yet; breaking changes
between 0.x releases are documented in `CHANGELOG.md` and added to this section as they occur.
Retention sweeps prune idle worker records, session tokens of terminal `stopped` work once both
the work terminal timestamp and any `revoked_at` are older than the window, and terminal `stopped`
work rows with bounded oldest-first batches; active, queued, starting, and stopping work and their
tokens are never deleted, and terminal work deletion can cascade its remaining tokens beyond the
token batch count. Defaults are 7 days for idle worker records, 7 days for terminal-work session
tokens, and 30 days for terminal work, overridable per Workspace through `retention_overrides`
(`environment_work_worker_days`, `session_token_days`, `environment_work_days`). Keep
`environment_work_days >= session_token_days` so terminal-work deletion does not cascade a token
before its token window elapses. Configure longer windows before upgrading when audit or forensic
retention must exceed them, and keep every window longer than the longest running work lifetime.
`0.x` tags are published as GitHub pre-releases while stable `1.0`+ tags receive normal release
notes without a pre-release flag. Before upgrading production clusters, operators should rehearse
target deployment/upgrade/rollback validation, backup/PITR restore drills, and sandbox validation
using the bundled scripts ([`release-checklist.md`](release-checklist.md),
[`production-validation.md`](production-validation.md),
[`production-sandbox-validation.md`](production-sandbox-validation.md)).

### 0.3.0

- **Legacy `multiagent.type = "coordinator"` rows are rewritten.** Migration
  `0080_legacy_coordinator_cleanup.sql` replaces every stored `agent_versions.config` and
  `sessions.agent_snapshot` carrying `multiagent.type = "coordinator"` with a
  `multiagent_20261001` object where `subagents`, `workflows`, and `advisor` are disabled. The
  agent's model, system prompt, tools, and execution settings are unchanged; the legacy `agents`
  roster is dropped, so the agent runs single-thread and delegation is configured again through
  `multiagent.subagents.predefined_agents` on a new agent version.
- Session rows whose `agent_snapshot` was rewritten admit as single-thread sessions after the
  upgrade; their `session_threads` rows and event history are unchanged.
- The migration updates forced-RLS tables, so run `ma-server migrate` with the privileged
  schema-owner/BYPASSRLS `MA_DATABASE_MIGRATE_URL` role as usual. A role that cannot read those
  tables fails the migration with an explicit error instead of updating zero rows.
- **`multiagent_20261001` is the only accepted `multiagent` shape.** Create and update reject
  `coordinator` with `400 invalid_request_error`, `workflows` must be `{"type": "disabled"}`, and
  `advisor` defaults to disabled (`enabled` returns `400`). See `CHANGELOG.md` and
  [`compatibility.md`](compatibility.md).

## Workspace archive and owner recovery

### Archive operation

1. Before archiving, confirm the owner credential and Workspace selector, inventory running
   sessions/work that must drain, and capture a PostgreSQL/blob backup or PITR restore point.
   Archive is one-way through the API: there is no unarchive or delete endpoint. Existing
   retention/cleanup windows still apply to archived data, so retain the pre-archive backup/PITR
   restore point for forensic or recovery use.
2. As an owner human, call the endpoint with the non-authorizing Workspace selector header:
   ```sh
   curl -sS -X POST \
     -H "Authorization: Bearer $HUMAN_OIDC_TOKEN" \
     -H "anthropic-beta: managed-agents-2026-04-01" \
     -H "x-runtide-workspace-id: $WORKSPACE_ID" \
     https://runtide.example.internal/v1/runtide/admin/workspaces/archive
   ```
   An owner-role Workspace service principal/key with `workspace_admin` scope can call the same
   route without `x-runtide-workspace-id`; the key's Workspace is implicit.
3. Verify HTTP `200`, a non-null `archived_at`, and exactly one `workspace.archive` audit record.
   Repeating the request returns `403 permission_error` with
   `details.error_code = "workspace_archived"` and must not change `archived_at` or add audit rows.
4. After commit, active human members retain read-only Workspace list/context visibility; Workspace
   API key context and data/admin requests return `403 workspace_archived`; non-members still receive
   `workspace_not_accessible`. Environment-key poll returns HTTP `200` with JSON `null` immediately;
   already-claimed work can ack/heartbeat/stop and settle session-token tool results, while new
   sessions, turns, work, retries, harness claims, and scheduled deployment runs are denied or
   skipped. Lease/stopping reapers, outbox/SSE delivery, audit, and retention/cleanup continue under
   their existing policies.

### Retained data, export, and recovery

- Archiving does not itself delete Workspace rows, memberships, audit, sessions, events, or blobs,
  but existing retention and tombstone sweeps still run for archived Workspaces. If forensic or
  export evidence may age out, capture a backup/PITR point before archiving. Use the backup/PITR and
  blob-snapshot procedures in [`backup-restore.md`](backup-restore.md) for export or restore; restore
  into an isolated environment before reusing data.
- Because the API intentionally has no unarchive or delete operation, reopening an archived
  Workspace is not a supported workflow. This repository does not provide a supported in-place
  owner/data-repair procedure. The supported recovery path is a coordinated backup/PITR restore of
  database, blob, and KMS material to an earlier restore point in an isolated environment; do not
  directly overwrite `workspaces.archived_at` or owner membership rows as an unarchive substitute.

### Owner recovery and first human owner bootstrap

- Owner recovery and invitation creation require an active (non-archived) Workspace; archived
  Workspaces reject admin/invitation routes with `403 workspace_archived`. If the Workspace is
  archived and the owner is lost, use the isolated backup/PITR restore path above.
- Human owner membership and role are immutable: an active human owner cannot be removed, disabled,
  demoted, or replaced through the Admin API. Owner transfer and self-leave are not implemented.
  Prefer restoring the owner's OIDC account at the identity provider when access is lost.
- When an active legacy or migrated Workspace has zero active human owners:
  1. Confirm the target Workspace's exact existing name via `GET /v1/runtide/workspaces` (or an
     operator database read) before using the bootstrap CLI. `ma-server bootstrap --admin` looks up
     by `--workspace-name` and creates a new Workspace when the name does not exist, so do not guess.
  2. Run `ma-server bootstrap --workspace-name '<exact existing Workspace name>' --admin` and
     retain the printed one-time owner-service credential securely.
  3. With that admin-scoped owner-service credential, create an owner bootstrap invitation:
     `POST /v1/runtide/admin/invitations` with `{"role":"owner"}`. Capture the one-time `token` from
     the response; it is hashed server-side and cannot be retrieved again.
  4. The intended human signs in with OIDC and calls
     `POST /v1/runtide/invitations/lookup` and then `POST /v1/runtide/invitations/accept`, each with
     the `anthropic-beta: managed-agents-2026-04-01` header and body `{"token":"<token>"}`. Lookup is
     non-consuming and accept is single-use. Verify the resulting active human owner, then
     rotate/revoke the bootstrap service key when it is no longer needed.
- After an active human owner exists, owner bootstrap invitations return
  `owner_invitation_not_allowed` and the human owner remains immutable. If the owner's IdP access
  cannot be restored, the bootstrap credential can manage non-owner admin operations but does not
  bypass owner immutability; use the backup/PITR restore path above. Owner transfer remains deferred.
