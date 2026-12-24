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

Migrations `0024`-`0042`, `0059`-`0060` create or drop indexes with `CONCURRENTLY` in single-statement
`-- no-transaction` files; run one migrator at a time because a second migrator waiting on the
advisory lock can deadlock with a concurrent index build. If a concurrent index migration fails,
inspect `pg_index.indisvalid`, remove any invalid index with `DROP INDEX CONCURRENTLY`, and re-run
`ma-server migrate` (create migrations omit `IF NOT EXISTS` so invalid leftovers fail loudly);
migration versions are append-only and have no down migrations. Migrations `0039` and `0043`-`0046` drop
constraints with a brief metadata-only `ACCESS EXCLUSIVE` table lock, split into small table groups;
apply them in a low-traffic window.

If a migration is explicitly documented as stop-the-world in the release notes, stop both server
and worker replicas before running it and start them again afterward.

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
- **Full restore rollback for an incompatible migration.** Stop the server and worker, restore the
  matching database dump and blob copy from before the upgrade, and start the previous image with
  the same KMS/blob configuration and original key material. Do not edit `_sqlx_migrations` or
  apply reverse SQL by hand. Follow [`backup-restore.md`](backup-restore.md) and record the restore
  drill evidence.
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

The worker profile requires an environment id/key created against the server:

```sh
MA_WORKER_ENVIRONMENT_ID=env_... MA_WORKER_ENVIRONMENT_KEY=ma_env_... \
  docker compose --profile app --profile worker up -d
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
5. Verify `/healthz`, `/readyz`, a known workspace API request, and worker claim activity. Run
   `scripts/validate-production-deployment.sh --mode k8s --k8s-namespace runtide
   --k8s-release runtide --server-url https://runtide.example.internal` and attach the output.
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
