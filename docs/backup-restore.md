# Backup, restore, and recovery runbook

Runtide ships PostgreSQL logical-backup, backup-set, restore, restore-drill, and PITR
helper scripts for operators. They produce and verify custom-format dumps, assemble
self-describing backup sets with blob and KMS references, restore only into an explicit
target database, replay deletion tombstones contained in the restored dump, exercise a
temporary-database restore drill with structured evidence, archive WAL segments, and
stage point-in-time recovery (PITR) from a verified base backup. Kubernetes CronJob and
PostgreSQL configuration templates live under [`deploy/backup/`](../deploy/backup/).
The scripts and templates do not provision production scheduling, object storage,
offsite key escrow, monitoring, or a certified target topology; those remain deployment
operator responsibilities and must be provisioned and exercised in the target
environment before claiming the RPO/RTO targets.

## Scripts

| Script | Purpose |
| --- | --- |
| `scripts/backup-lib.sh` | Shared shell helpers sourced by the other scripts (URL-to-libpq environment conversion, checksum, local/Docker tool dispatch). |
| `scripts/backup-postgres.sh` | Custom-format `pg_dump` with sibling SHA-256 checksum and no-overwrite behavior. |
| `scripts/backup-set.sh` | Complete backup set: dump, checksum, blobs content or explicit reference, schema/migrations metadata, commit, KMS reference, `manifest.json`. |
| `scripts/verify-backup-set.sh` | Verifies manifest structure, every included file/checksum, external blob reference shape, and optionally a restore-drill report. |
| `scripts/restore-postgres.sh` | Restores a dump into an explicit empty/clean target database, verifies checksum, replays deletion tombstones. |
| `scripts/restore-drill.sh` | Creates a temporary database on an admin server, restores, verifies core tables/migrations/tombstone reconciliation, drops it, and optionally writes a JSON evidence report. |
| `scripts/pitr-archive.sh` | `archive_command` helper that copies and verifies WAL segments/timeline files without overwriting conflicting content. |
| `scripts/pitr-basebackup.sh` | `pg_basebackup` base backup verified with `pg_verifybackup`, plus `basebackup.json` metadata. |
| `scripts/pitr-restore.sh` | Stages a PITR data directory from a verified base backup and WAL archive (`postgresql.auto.conf` restore settings + `recovery.signal`); never starts PostgreSQL. |
| `scripts/pitr-restore-drill.sh` | Stages a PITR data directory with `pitr-restore.sh`, starts an isolated temporary PostgreSQL server to replay archived WAL until promotion, verifies core tables/migrations/tombstones, cleans up, and optionally writes a `runtide.restore-drill.v1` JSON report with PITR details. |
| `scripts/backup-prune.sh` | Safely prunes expired backup sets/base backups/evidence and archived WAL under a backup root with keep-count/keep-days retention, a WAL retention floor tied to retained base backups, dry-run, symlink/outside-root refusal, and removed-byte reporting. |

## Recovery targets

Initial production targets from [ADR 0017](adr/0017-data-lifecycle-retention-and-backup.md) are:

| Metric | Target |
| --- | --- |
| Recovery point objective (RPO) | 15 minutes |
| Recovery time objective (RTO) | 4 hours |

These are targets, not guarantees. Reaching the RPO requires scheduled base backups plus
continuous WAL archiving and tested PITR; reaching the RTO requires rehearsed restore
drills, pre-provisioned target capacity, and matching blob/KMS recovery. A logical dump
made on a schedule only achieves an RPO equal to its schedule interval plus any
write-quiesce window. The restore drill measures database restore and verification time
and data integrity; it does not by itself prove RPO, and its report records explicitly
that full RTO evidence also covers blob restore, KMS recovery, and service validation.

## What must be preserved together

- **Postgres database**: workspaces, credentials hashes, resources, events, outbox and retention
  state, deletion tombstones, work queue, harness state, audit rows, idempotency cache, and
  `_sqlx_migrations`. Environment worker auto-launch state is ordinary database state and is
  restored with the same dump: `environment_worker_desired_state`, `environment_worker_launches`,
  `workspace_rate_lane_windows`, launch-bound `environment_keys` rows (including
  `launch_request_id` and revocation timestamps), presence attribution/label columns on
  `environment_work_workers`, and `workspace_limits.max_active_workers`. Dump and restore the whole
  database, not individual workspace-owned tables.
- **Encryption key material**: the `MA_KMS_MASTER_KEY` value used with the local KMS (development)
  or the production Vault Transit configuration and key metadata. Workspace data encryption keys
  (DEKs) are stored wrapped in Postgres; losing the master key makes encrypted vault credentials
  and GitHub resource tokens unrecoverable even with a database dump. Back up KMS key metadata and
  wrapped DEK records separately from the database and keep KEK material in a separate secret
  store, never in the dump directory. Backup-set and basebackup metadata record only a KMS key
  **reference** (for example `vault:transit/runtide`), never key material.
- **Blob store**: the local `MA_BLOB_DIR` tree for `MA_BLOB_BACKEND=local`, or the S3 bucket for
  `MA_BLOB_BACKEND=s3`. Files and skill zip bundles are referenced by database rows. Enable bucket
  versioning or keep an independent blob backup copy so blob recovery can be paired with a chosen
  database recovery point.
- **Deployment isolation profile marker**: `deployment_isolation_profile` is a single deployment-global
  row (no workspace id, no RLS) installed by migration `0061`; it is part of database state and must
  be preserved with the rest of the database. It records the effective `MA_ISOLATION_PROFILE`
  (`workspace_shared`, `owner_scoped`, or `owner_scoped_strict`), `previous_profile`, `recorded_at`,
  and, after an explicit relaxation, `relaxed_at`. A restored backup or PITR snapshot restores the
  marker as database fact: if the restored marker is stricter than the started server's
  `MA_ISOLATION_PROFILE`, startup refuses unless the explicit
  `--allow-isolation-profile-relaxation` serve flag is supplied, and the marker is never silently
  regressed. Profile relaxation metadata lives in the marker and structured operational logs, not
  in the workspace-scoped `audit_log`.
- **Deletion tombstones**: `deletion_tombstones` rows present in a dump are replayed by the restore
  script and `ma-server replay-tombstones` (including deleting matching `session_deleted_events`
  sentinels). A dump taken before a later deletion does not contain that deletion's tombstone, so
  restoring it can resurrect rows deleted after the snapshot. To cover post-snapshot deletions,
  restore to a point after the deletion (PITR) or reconcile against an operator-held tombstone
  export; keep tombstones current before relying on a logical snapshot for deletion guarantees.
- **Deployment configuration**: the environment values needed to start the server and any
  launcher. Do not copy `.env` into backups. Launcher credentials (`ma_lau_...`) are deployment
  configuration, not database state: `ma-server` stores only startup-loaded SHA-256 digests in
  memory and `ma-worker-launcher` reads a plaintext mode-`0600`-or-stricter file, so neither
  credential nor profile TOML is restored by a database restore; keep the server credential file
  and launcher credential file (or Helm Secret) paired with the deployment and rotate them through
  their own procedure. The launcher work root (`/var/lib/runtide/launcher`) is local transient
  state and is not backed up.

## Complete backup sets

`scripts/backup-set.sh` creates a new directory (refusing an existing path) containing:

- `runtide.dump` and `runtide.dump.sha256` — the custom-format database dump and checksum;
- `blobs.tar` and `blobs.tar.sha256` when blob content is included;
- `manifest.json` — `format: "runtide.backup-set.v1"` with `created_at`, git `commit`,
  `schema` (`migrations_applied`, `failed_migrations`, `latest_migration_version`,
  `migration_checksum_sha256` computed from `_sqlx_migrations`), `database` file/size/sha256,
  `blobs` mode/file/size/sha256/reference (plus `exported_at_epoch` for archive mode), `kms.reference`
  with `material_included: false`, and `encryption` metadata (`aes-256-cbc`, PBKDF2-HMAC-SHA256,
  explicit iteration count) when offsite encryption is enabled.

Blob sources are mutually exclusive:

- `--blob-dir DIR` (or `MA_BLOB_DIR`) copies the local blob tree into `blobs.tar` and records file
  count/content bytes; the verifier checks the archive hash.
- `--blobs-archive FILE` copies an operator-produced blob snapshot archive (for example an export
  of a versioned S3 snapshot or local blob tree) into `blobs.tar`; content is checksum-verified
  and the source file's modification time is recorded as `blobs.exported_at_epoch`. Pass
  `--blobs-archive-max-age-minutes N` (or set `MA_BACKUP_BLOB_EXPORT_MAX_AGE_MINUTES`) to fail
  closed with an explicit stale-export error when the source file is older than `N` minutes (or
  has a modification time more than 300 seconds in the future). The Kubernetes backup-set
  CronJob sets this limit from `runtide-backup-config` (`MA_BACKUP_BLOB_EXPORT_MAX_AGE_MINUTES`,
  default 480).
- `--blobs-reference REF` records an external snapshot reference only (for example an S3 version
  or snapshot identifier). No blob content is included; `content_included` is `false` and
  `verify-backup-set.sh` reports `blobs_content_verified=false`. Pair this reference with the
  chosen database recovery point in your object-storage automation.

The set is staged in a sibling temporary directory with `umask 077` and renamed into place only
after all artifacts and metadata succeed. `--commit SHA` overrides commit detection from the
repository; `--kms-reference REF` is required and accepts only a reference string (letters,
digits, `. _ : / @ -`), rejected if it looks like key material. Connection URLs are passed to
child tools via libpq environment variables and are never printed in output or manifest files.

Optional `--offsite-dir DIR` (or `MA_BACKUP_OFFSITE_DIR`) stages the completed set under
`DIR/sets/<name>` and re-runs `verify-backup-set.sh` on the copy. Optional
`--encryption-key-file FILE` (or `MA_BACKUP_ENCRYPTION_KEY_FILE`; mode `0600`, requires
`openssl`) encrypts the offsite copy as `<name>.tar.gz.enc` with a sibling `.sha256` checksum
instead of copying plaintext; requesting encryption without an offsite directory fails closed.
Every encrypted copy is decrypted back to a temporary file and checked against the plaintext
SHA-256 before it is published, and the published archive is reconciled against its sibling
`.sha256` afterwards. Encryption and decryption pass an explicit PBKDF2 iteration count
(`-iter 600000`) so ciphertext is independent of the OpenSSL version default; decrypt manually
with `openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 -md sha256 -pass file:KEY -in NAME.tar.gz.enc -out NAME.tar.gz`.
`--metrics-dir DIR` (or `MA_BACKUP_METRICS_DIR`) writes Prometheus textfile metrics for the job
(status, last run/success, duration, artifact path/size). The local set stays plaintext for
verification and restore.

```sh
export MA_DATABASE_URL=postgres://backup_role@postgres.example.internal:5432/runtide
scripts/backup-set.sh \
  --output-dir backups/sets/runtide-$(date -u +%Y%m%dT%H%M%SZ) \
  --blob-dir "$MA_BLOB_DIR" \
  --kms-reference vault:transit/runtide
```

`scripts/verify-backup-set.sh` verifies the manifest schema and every file size/hash/checksum
file, ensures file names stay inside the set directory, enforces `kms.material_included: false`,
requires `blobs.exported_at_epoch` for archive-mode sets and rejects an export timestamp after
`created_at`, validates `encryption` metadata when present, and validates external blob
references:

```sh
scripts/verify-backup-set.sh --backup-set backups/sets/runtide-YYYYMMDDTHHMMSSZ
# Also validate a drill report against the set's dump sha256:
scripts/verify-backup-set.sh \
  --backup-set backups/sets/runtide-YYYYMMDDTHHMMSSZ \
  --drill-report evidence/restore-drill-YYYYMMDDTHHMMSSZ.json
```

For a consistent set under the development profiles, coordinate the dump and blob snapshot by
quiescing writes (stop `ma-server` and `ma-worker`) during the copy window; production
topologies instead pair a storage-level snapshot/versioned blob copy with the dump/PITR point.

## Database-only logical dump

`scripts/backup-postgres.sh` remains available for a standalone custom-format dump and sibling
`<dump>.sha256` checksum. It refuses to overwrite an existing output file, creates files with
restrictive permissions, validates the URL, and never writes to the source database.

```sh
export MA_DATABASE_URL=postgres://runtide:runtide@localhost:5432/runtide
scripts/backup-postgres.sh --output backups/runtide-$(date -u +%Y%m%dT%H%M%SZ).dump
```

- `--url DATABASE_URL` overrides `MA_DATABASE_URL`.
- `--output FILE` overrides the default `backups/runtide-<UTC timestamp>.dump`.
- `BACKUP_DIR` sets the default output directory when `--output` is omitted.
- `PG_DOCKER_CONTAINER=<container>` uses `docker exec` with the container's `pg_dump` when local
  PostgreSQL client tools are not installed; the URL is converted to libpq environment variables
  and passed with `-e` instead of appearing in process arguments.
- `--offsite-dir DIR` / `MA_BACKUP_OFFSITE_DIR`, `--encryption-key-file FILE` /
  `MA_BACKUP_ENCRYPTION_KEY_FILE` (encrypted offsite `<dump>.enc` plus `.sha256`, requires
  `openssl` and mode `0600` key with an offsite directory), and `--metrics-dir DIR` /
  `MA_BACKUP_METRICS_DIR` (`backup-postgres` job metrics) provide the same optional offsite,
  static-encryption, and metrics controls as the other backup scripts.

## WAL archiving and point-in-time recovery

Continuous WAL archiving plus periodic base backups provide the recovery chain for the
15-minute RPO target. The repository provides configuration and helpers; provisioning the
archive destination, restarting PostgreSQL, copying the archive offsite, and monitoring
archive lag remain target-infrastructure work.

### PostgreSQL configuration

[`deploy/backup/postgresql-pitr.conf`](../deploy/backup/postgresql-pitr.conf) contains the
required settings (`wal_level = replica`, `archive_mode = on`, `archive_timeout = 60s`,
`max_wal_senders`, and an `archive_command` invoking `scripts/pitr-archive.sh`). Adjust the
script and archive paths to the PostgreSQL process's mount points, merge into the instance
configuration, and restart PostgreSQL (`archive_mode` requires restart). Confirm:

```sql
SELECT current_setting('archive_mode');
SELECT archived_count, failed_count, last_archived_wal, last_failed_wal FROM pg_stat_archiver;
```

`scripts/pitr-archive.sh --archive-dir DIR SOURCE_PATH FILE_NAME` is a safe `archive_command`
helper: it validates the WAL segment/history filename, requires an existing archive directory,
copies to a temporary file, verifies SHA-256, fsyncs, and publishes without overwriting
(hard link with exclusive-create/fsync fallback). Re-archiving an identical segment exits 0;
an existing file with different content exits 1 without overwrite so PostgreSQL retries and
alerts. `PG_WAL_ARCHIVE_DIR` supplies the directory when `--archive-dir` is omitted. Optional
`--offsite-dir DIR` (or `MA_BACKUP_OFFSITE_DIR`) copies each verified segment to the offsite
directory with idempotent checksum verification; `--encryption-key-file FILE` (or
`MA_BACKUP_ENCRYPTION_KEY_FILE`) stores the offsite copy as `FILE_NAME.enc` (the local archive
stays plaintext for `restore_command`). `--metrics-dir DIR` (or `MA_BACKUP_METRICS_DIR`) writes
job metrics.

Monitor `pg_stat_archiver.failed_count` and archive lag; `archive_timeout = 60s` bounds the
idle-cluster segment switch interval, but actual RPO is archive interval plus transfer time
and must be measured on the target topology. Archive at least from before the oldest retained
base backup through the newest recovery point, and copy archived WAL offsite with retention
aligned to backup-set expiry. Prune archived WAL with `scripts/backup-prune.sh` pointing
`--wal-dir` (or `MA_BACKUP_WAL_DIR`) at the archive directory; the default is
`ROOT/wal-archive`, which matches the Kubernetes `/backups/wal-archive` mirror pruned by
`cronjob-backup-prune.yaml`. When the `archive_command` destination lives on a separate
PostgreSQL volume, schedule the same prune against that archive directory. WAL retention keeps
segments newer than `--keep-wal-days` (default `--keep-days`) and never removes WAL required by
a retained base backup (from the base backup manifest start LSN, falling back to retained
base-backup timestamps). Alert on WAL archive directory size and free bytes on both volumes so
archive growth cannot fill the backup or primary storage before pruning.

### Base backups

`scripts/pitr-basebackup.sh` runs local `pg_basebackup` (same major version client tools) with
`--format=plain --wal-method=stream --checkpoint=fast --manifest-checksums=SHA256`, verifies the
result with `pg_verifybackup`, and writes `basebackup.json` with `format:
"runtide.pitr-basebackup.v1"`, `created_at`, git `commit`, `backup_manifest_sha256`, and
`kms.reference` (`material_included: false`). It requires a replication-capable connection URL,
refuses an existing output directory, stages in a temporary directory, and never prints the URL.
`--url`/`MA_DATABASE_URL`, `--output-dir`, `--kms-reference`, and `--commit` control it. Optional
`--offsite-dir`/`MA_BACKUP_OFFSITE_DIR` stages and re-verifies the copy under
`DIR/basebackups/<name>`, `--encryption-key-file`/`MA_BACKUP_ENCRYPTION_KEY_FILE` stores an
encrypted `<name>.tar.gz.enc` plus `.sha256` offsite copy, and `--metrics-dir`/
`MA_BACKUP_METRICS_DIR` writes Prometheus textfile job metrics.

```sh
export MA_DATABASE_URL=postgres://replication_role@postgres.example.internal:5432/runtide
scripts/pitr-basebackup.sh \
  --output-dir backups/basebackups/runtide-$(date -u +%Y%m%dT%H%M%SZ) \
  --kms-reference vault:transit/runtide
```

### Point-in-time restore staging

`scripts/pitr-restore.sh` validates a base backup with `pg_verifybackup`, refuses an existing
target directory, copies the base backup with `cp -a` into a staged new directory, appends
`restore_command`, optional `recovery_target_time`, `recovery_target_timeline` (default
`latest`), and `recovery_target_action = 'promote'` to `postgresql.auto.conf`, and creates
`recovery.signal`. The WAL archive path must be absolute and contain only letters, digits, and
`. _ / -` so the generated command is unambiguous. The script does not start PostgreSQL.

```sh
scripts/pitr-restore.sh \
  --base-backup backups/basebackups/runtide-YYYYMMDDTHHMMSSZ \
  --wal-archive /mnt/postgres/wal-archive \
  --target-dir /var/lib/postgresql/pitr-target \
  --recovery-target-time '2026-01-15T12:00:00Z'
```

Operator steps after staging:

1. Ensure the target directory and files are owned by the PostgreSQL OS user with restrictive
   permissions, and start PostgreSQL against the target directory on a dedicated port/host with
   the original identity/SSL settings. PostgreSQL replays WAL through `restore_command`, stops
   at the target time (or end of archive when no time is supplied), and promotes.
2. Verify `_sqlx_migrations` has no failed rows and the expected latest schema, then run
   `./target/debug/ma-server validate-constraints` against the recovered database and inspect
   `deletion_tombstones`/`workspace_data_keys`.
3. Restore the blob snapshot matching the recovery point and configure the referenced KMS key
   material before resuming traffic. Run `ma-server replay-tombstones` if restoring before a
   deletion or replaying an operator tombstone ledger; a recovery to a point before a deletion
   does not include that deletion's tombstone and can resurrect rows.
4. Validate service behavior with the checks in [Restore](#restore) and record the recovery
   point, elapsed time, and evidence in the release record.

## Restore

`scripts/restore-postgres.sh` restores a custom-format backup into an explicit target database,
verifies its checksum by default, and replays deletion tombstones present in that dump. Tombstone
replay cannot remove data deleted after the snapshot; use PITR or reconcile a separately retained
tombstone ledger for post-snapshot deletions. It never drops a database and refuses to run if the
target URL matches the source database URL (`MA_DATABASE_URL` or `--source-url`) or PostgreSQL's
`postgres`/`template0`/`template1` databases. It requires an empty target unless `--clean` is
passed; `--clean` uses `pg_restore --clean --if-exists` to replace objects inside the target
database only. The target URL is loaded into libpq environment variables (`PGHOST`, `PGPORT`,
`PGUSER`, `PGPASSWORD`, `PGDATABASE`, `PGSSLMODE`) rather than passed as a command-line argument.

```sh
# Example: createdb -O runtide runtide_restore, then point TARGET_DATABASE_URL at it.
scripts/restore-postgres.sh \
  --backup backups/runtide-YYYYMMDDTHHMMSSZ.dump \
  --target-url "$TARGET_DATABASE_URL"
```

- `--target-url URL` overrides `TARGET_DATABASE_URL`; one of them is required (prefer the
  environment variable to keep credentials out of process arguments).
- `--checksum FILE` overrides the default `<backup>.sha256`; `--skip-checksum` disables
  verification (explicit, discouraged).
- `--clean` removes existing objects inside the non-system target database before restore.
- `--skip-tombstone-replay` skips post-restore deletion reconciliation.
- `PG_DOCKER_CONTAINER=<container>` uses `docker exec` for `pg_restore`/`psql` when local tools are
  unavailable.

Before restoring the database, stop every launcher (for example scale the launcher Deployment to
zero) if provider resources must stay still, and keep it stopped until the database restore and
server startup checks pass. A restored database resumes reconciliation when the launcher starts;
desired state and launch history are authoritative over any in-flight local action or work-root
file. Remove or clean the launcher work root only after confirming provider resources can be
rediscovered (for example via `external-spec` `list_args`); the launcher's startup recovery and
complete-snapshot reaper otherwise adopt live rows and stop stale ones.

After restoring the database:

1. Restore the matching blob copy into the configured `MA_BLOB_DIR` or target S3 bucket. Blob
   object keys are content-addressed by workspace and record ID, so the blob copy must match the
   dump for existing file content and skill bundles to resolve.
2. Configure the server with `MA_AUTO_MIGRATE=false`, the restored database URL/blob location, the
   original KMS configuration, and `MA_DATABASE_BACKGROUND_URL` pointing at the background role
   that bypasses RLS for cross-workspace workers.
3. Confirm schema and constraint state before serving:
   ```sh
   ./target/debug/ma-server migrate
   ./target/debug/ma-server validate-constraints
   ./target/debug/ma-server replay-tombstones
   ```
   `restore-postgres.sh` already replays tombstones with SQL; `ma-server replay-tombstones` is an
   idempotent application-level equivalent using the background connection.
4. Start `ma-server` and verify:
   - `GET /healthz` returns `{"status":"ok"}` and `GET /readyz` returns 200;
   - `GET /v1/agents` with a workspace API key lists the expected workspaces/resources;
   - a known file's content endpoint returns the original bytes;
   - session event listing and SSE tail (`?replay=1`) return the expected history;
   - a vault credential metadata read succeeds and a known credential-backed operation works,
     confirming the restored KMS key can unwrap the workspace DEK.

   For worker auto-launch, verify the restored desired/launch rows through
   `GET /v1/runtide/environments/{id}/worker-status` and, only after confirming the server's
   credential file matches the launcher's (or the shared Helm Secret), start the launcher and
   watch `/healthz` and lease/claim activity. Restoring a dump or PITR point from before a launch
   credential or launcher credential rotation can resurrect previously revoked launch-bound
   environment keys, exactly as it resurrects revoked API keys; rotate those environment keys with
   `DELETE /v1/runtide/admin/environments/{id}/keys/{key_id}` (or `worker-retry` where
   appropriate) and rotate the launcher credential file before resuming launcher traffic. The
   server's accepted credential file does not need to change for restored launch keys;
   `environment_keys` rows carry only hashes and metadata, while the plaintext `ma_lau_...`
   credential lives in deployment configuration and must be rotated if it may have been exposed
   or its old hash is no longer in the server file.

## Deletion tombstone replay

Explicit `DELETE /v1/sessions/{id}` still removes the session immediately and records a
`completed` tombstone for resource type `session`. The retention worker enqueues `session_events`
and `session` tombstones for terminal/archived sessions past the workspace's effective retention
policy (defaults: 30 days session events, 90 days session metadata, 180 days audit logs), deletes
expired audit rows in bounded batches during the sweep with an audit record, and processes
tombstones asynchronously with attempts, retries, failure records, and audit entries. The sweep
also deletes idle `environment_work_workers` rows (default 7 days after last poll), `session_tokens`
belonging to terminal `stopped` work once both the work's terminal timestamp
(`COALESCE(stopped_at, updated_at)`) and any `revoked_at` are older than the token window (default
7 days; `revoked_at` is the token-level time source when set), and terminal `stopped`
`environment_work` rows (default 30 days after stop). Each sweep class is individually bounded by
the batch limit, though deleting terminal work can also cascade that work's remaining tokens beyond
the token batch count. All windows are overridable per workspace with
`environment_work_worker_days`, `session_token_days`, and `environment_work_days`. Keep
`environment_work_days >= session_token_days` so terminal-work deletion does not cascade a token
before its token window elapses. Non-terminal work
(`queued`, `starting`, `active`, `stopping`) and its tokens are never deleted; queue retention
windows must exceed the longest running work lifetime and stopping grace. Background
workers connect with `MA_DATABASE_BACKGROUND_URL` (falling back to `MA_DATABASE_URL`) and the
retention sweep interval is configured by `MA_RETENTION_INTERVAL_SECONDS` (default 300). Explicit
session deletion also records a strict `session.deleted` sentinel in `session_deleted_events` for
active SSE streams (ADR 0048); `sweep_retention` purges sentinel rows older than the workspace
`session_events_days` window in bounded batches, and tombstone replay deletes them with
`session`/`session_events` tombstones.

Restoring a snapshot can reintroduce rows that were deleted after the snapshot was taken. Both
`scripts/restore-postgres.sh` and `ma-server replay-tombstones` reapply `deletion_tombstones` from
the restored database: they delete matching `sessions`, `session_events`, `event_outbox`, and
`session_deleted_events` rows
per workspace under the correct RLS workspace context, and mark pending tombstones completed. The
restore drill fails if any completed session, session-event, or outbox row remains matched by a
completed tombstone.

Tombstone replay is row deletion, not cryptographic erasure. Crypto-shredding (destroying a
workspace DEK/KEK) is a separate authorized operator action. Backup copies can temporarily contain
deleted data until they expire; apply the backup retention/expiry policy to bound that window.

## Restore drill and evidence

`scripts/restore-drill.sh` creates a uniquely named temporary database on the admin server, runs
`restore-postgres.sh` against it (passing connection URLs through environment variables), verifies
that core tables and successful `_sqlx_migrations` rows exist, verifies tombstone reconciliation
counts per workspace, and drops the temporary database. It never touches the admin/source
database's own data.

```sh
export MA_DATABASE_URL=postgres://drill_admin@drill-postgres.example.internal:5432/postgres
scripts/restore-drill.sh \
  --backup-set backups/sets/runtide-YYYYMMDDTHHMMSSZ \
  --report evidence/restore-drill-$(date -u +%Y%m%dT%H%M%SZ).json \
  --rpo-target-minutes 15 \
  --rto-target-minutes 240
```

Options:

- `--backup FILE` or `--backup-set DIR` (mutually exclusive) selects the backup; with
  `--backup-set`, the script runs `verify-backup-set.sh` first, reads the dump path and manifest
  metadata, and records commit, KMS reference, blob mode, and manifest schema count in the report.
- `--admin-url URL` overrides `MA_DATABASE_URL` as the server used to create/drop the temporary
  database. Use a dedicated drill PostgreSQL instance/topology, not the production primary.
- `--keep-temp` keeps the temporary database for inspection (the generated name is printed);
  otherwise the database is dropped even when verification fails.
- `--report FILE` writes a structured JSON evidence report (mode 077) and refuses to overwrite an
  existing file. A failed drill also attempts to write a `status: "failed"` report with the error.
- `--rpo-target-minutes` (default 15) and `--rto-target-minutes` (default 240) are recorded in the
  report and used for the database-drill elapsed-time comparison.

The report (`format: "runtide.restore-drill.v1"`) records:

- `status` (`passed`/`failed`), `started_at`, `finished_at`, `elapsed_seconds`,
  `restore_seconds` (the `restore-postgres.sh` phase), and `verification_seconds`;
- `backup`: file basename, SHA-256, size, `checksum_verified`;
- `backup_set`: `verified`, `commit`, `kms_reference`, `blobs_mode`, manifest schema count (when
  `--backup-set` is used);
- `schema`: successful `_sqlx_migrations` count and latest version;
- `core_tables`: expected/found counts and missing names;
- `tombstones`: completed session/session-event tombstone counts and leftover session,
  session-event, outbox, and `session_deleted_events` row counts after replay;
- `recovery_targets`: configured target minutes, measured database restore/elapsed seconds,
  `within_rto_target` (database drill elapsed time against the RTO target), and explicit
  `rpo_notes`/`rto_notes` stating the scope limits;
- `temporary_database`: created/dropped/kept booleans; and `error` when failed.

`scripts/pitr-restore-drill.sh` exercises base backup plus WAL restore rather than logical
`pg_restore`: it validates `basebackup.json` and the manifest checksum, confirms the WAL archive
contains recognizable segments/history files, runs `pitr-restore.sh` to stage a fresh data
directory, starts an ephemeral PostgreSQL server on a Unix socket with trust auth and isolated
overrides (`listen_addresses=''`, `archive_mode=off`, `fsync=off`, `shared_buffers=64MB`,
`logging_collector=off`), waits for promotion, requires at least one `restored log file` archive
restore by default (`--min-restored-wal-files`, `0` allows embedded-only WAL), verifies the same
core tables/migrations/timestamp tombstone reconciliation, stops the server, and removes the
temporary directory unless `--keep-temp`. It writes the same `runtide.restore-drill.v1` report
format with additional `drill_kind: "pitr"`, `base_backup`, `pitr`, and `temporary_cluster`
fields; `--report` refuses an existing file and failures write a `status: "failed"` report.
Options: `--base-backup`, `--wal-archive`, `--recovery-target-time`, `--recovery-target-timeline`,
`--database` (default `runtide`), `--pg-user` (default `postgres`), `--work-dir` (default
`$TMPDIR`), `--port`, `--start-timeout`, `--keep-temp`, `--report`, `--rpo-target-minutes`,
`--rto-target-minutes`, and `--metrics-dir`/`MA_BACKUP_METRICS_DIR`. It requires local
`pg_verifybackup`, `pg_ctl`, and `psql` and fails fast when they are unavailable.

### Backup retention pruning

`scripts/backup-prune.sh` prunes recognized backup entries under a root (default `/backups` from
`MA_BACKUP_ROOT`): `sets/runtide-YYYYMMDDTHHMMSSZ/`,
`basebackups/runtide-YYYYMMDDTHHMMSSZ/`,
`evidence/(restore-drill|pitr-restore-drill)-YYYYMMDDTHHMMSSZ.json`, and root-level standalone dumps
`runtide-YYYYMMDDTHHMMSSZ.dump[.enc]` with their `.sha256`. It keeps the newest
`--keep-sets` (default 14), `--keep-basebackups` (default 7), and `--keep-evidence` (default 30)
entries (standalone dumps follow `--keep-sets`) plus any entry newer than `--keep-days` (default 30);
the same values can come from
`MA_BACKUP_KEEP_SETS`, `MA_BACKUP_KEEP_BASEBACKUPS`, `MA_BACKUP_KEEP_EVIDENCE`, and
`MA_BACKUP_KEEP_DAYS`. It also removes stale local and dot-prefixed offsite staging entries
(`runtide-*.tmp.*`, `.*.tmp.*`, `.*.verify.*`) older than 24 hours left behind by interrupted
writers.

Archived WAL segments (`000000010000000000000001` and `.partial`, `.history`, `.backup`, and
offsite `.enc` forms) are pruned from `--wal-dir`/`MA_BACKUP_WAL_DIR`, defaulting to
`ROOT/wal-archive` when that directory exists; root-level WAL files are also recognized for offsite
layouts. WAL keeps segments newer than `--keep-wal-days`/`MA_BACKUP_KEEP_WAL_DAYS` (default
`--keep-days`) and never removes segments needed by a retained base backup: the floor is the oldest
retained base backup's `backup_manifest` `WAL-Ranges` start LSN (segment-aligned), with retained
base-backup timestamps as the fallback when no manifest start LSN is available. The script refuses
a finite `--keep-wal-days` smaller than `--keep-days` while retaining base backups (and rejects a
finite window when `--keep-days=0` retains base backups; `0` disables WAL age pruning), refuses an
all-zero retention policy, symlinked entries/directories, and
paths outside the root; unrecognized names are left untouched. When no WAL directory or root-level
WAL is present it prints `kind=wal status=no_wal_at_root` with a `--wal-dir` hint instead of a
retained count that could read as healthy. `--dry-run` prints `would_remove` entries and
would-remove bytes without deleting; normal runs print removed entries and `removed_bytes`. With
`--metrics-dir`/`MA_BACKUP_METRICS_DIR`, it writes `runtide-backup-prune.prom` including removed
bytes. Prune an offsite mount by running the script with `--root <offsite-root>` under the same
retention policy.

### Prometheus textfile metrics

When `MA_BACKUP_METRICS_DIR` or `--metrics-dir` is set, backup, basebackup, WAL archive, prune,
and drill jobs atomically write `runtide-<job>.prom` with
`runtide_backup_job_status{job}`, `runtide_backup_job_last_run_timestamp_seconds{job}`,
`runtide_backup_job_last_success_timestamp_seconds{job}` (persisted in
`.<job>.last_success` in the metrics directory), `runtide_backup_job_duration_seconds{job}`,
`runtide_backup_artifact_info{job,kind,path}`, and
`runtide_backup_artifact_size_bytes{job,kind}`. Metric writes are best-effort and warn rather
than fail the underlying backup job; scraping and alerting are operator-provisioned (for
example node_exporter's textfile collector over `/backups/metrics` in the Kubernetes
templates). See `deploy/backup/README.md` for alerting assumptions.

### Recording release evidence

The release checklist requires an exercised backup/PITR restore drill on the target topology with
documented RPO/RTO and tombstone reconciliation. At the release commit:

1. Run a verified backup set and confirm `scripts/verify-backup-set.sh --backup-set DIR` reports
   `backup_set_verified=true` and record its commit, dump SHA-256, schema migration count, blob
   mode, and KMS reference.
2. Produce or verify a PITR base backup + WAL archive chain on the target topology and perform one
   point-in-time restore using `pitr-restore.sh`; record the chosen recovery target time, the
   archived WAL range, measured time to recovery, and observed archive lag (`pg_stat_archiver`) as
   the RPO evidence. A logical dump schedule alone is not RPO evidence.
3. Run `restore-drill.sh --backup-set DIR --report FILE` against a separate drill database server
   on target-like topology, then validate the report with
   `verify-backup-set.sh --backup-set DIR --drill-report FILE`.
4. Record the report path/contents with the release evidence. Include blob restore, KMS material
   restore, `ma-server validate-constraints`/`replay-tombstones`, and service verification timing
   to document full RTO; the drill report itself records that its elapsed time is database-only.
5. Record backup retention/expiry settings and confirmation that backups are copied offsite and
   encrypted.

The repository verification does not include a live target drill; operators produce and retain
that evidence from the target environment.

## Deployment templates

[`deploy/backup/`](../deploy/backup/) contains Kubernetes templates for scheduled backup sets,
daily PITR base backups, daily retention pruning, weekly logical + PITR restore drills, a
shared PVC, a non-secret backup ConfigMap (KMS reference, metrics directory, retention counts,
optional offsite/encryption settings), a backup image `Dockerfile`, and `postgresql-pitr.conf`.
See [`deploy/backup/README.md`](../deploy/backup/README.md) for build/apply steps, required
Secret keys (`database-url`, `replication-url`, `drill-admin-url`), blob-export staging,
WAL-archive mirroring for the PITR drill, offsite/encryption controls, metrics collection, and
alerting. The manifests expect operator-provisioned WAL archiving, blob snapshot
export/versioning, offsite storage, KMS key recovery, and monitoring; they do not create those
resources.

## Rolling back

Migrations are append-only and not auto-reversed. To return to an earlier schema, stop the server,
worker, and any launcher, restore the matching database dump and blob copy from before the upgrade
into a new target database, verify the restore, switch the server to the restored target, and start
the earlier binary with the same KMS configuration; do not attempt to downgrade a live database in
place. A server binary rollback that leaves the `0062`-`0064` schema in place is non-destructive:
desired rows are inert, no launcher claims occur, and existing launch-bound environment keys keep
working as ordinary environment keys; deleting the new tables loses launch history and credential
attribution.

## Remaining production infrastructure work

The repository scripts and deployment templates are operator automation for logical backups,
backup sets, WAL archiving/PITR staging, restores, and drills; they do not by themselves satisfy
the production RPO/RTO targets. The target deployment must still provision and verify:

- a durable WAL archive destination with offsite copy, scheduled WAL pruning (for example
  `backup-prune.sh --wal-dir <archive-dir>` or the shipped `/backups/wal-archive` CronJob),
  retention aligned to backup expiry, and monitoring/alerting on `pg_stat_archiver.failed_count`,
  archive lag, and WAL archive size/free bytes (target RPO 15 minutes);
- scheduled execution of `backup-set.sh` and `pitr-basebackup.sh` (for example the CronJobs in
  `deploy/backup/`) with backup sets copied offsite, and confirmed successful verification;
- blob-store versioning or an independent blob snapshot/export pipeline paired with database
  recovery points, including recording whether blob content was included or only referenced;
- separate encrypted backup of KMS key metadata/KEK configuration, restored and verified before
  database traffic resumes;
- execution of `restore-drill.sh` against production backups on a separate target topology with
  JSON reports retained as release evidence and measured restore time recorded against the 4-hour
  RTO, plus a PITR recovery exercise for RPO evidence;
- backup retention/expiry aligned with the deletion window and customer notices that backups may
  retain deleted data until expiry;
- production database roles where migrations run as a privileged schema owner/BYPASSRLS role
  (`MA_DATABASE_MIGRATE_URL`), the server uses non-owner, non-`BYPASSRLS` application credentials
  (`MA_DATABASE_URL`), and cross-workspace workers use a separate privileged role
  (`MA_DATABASE_BACKGROUND_URL`). The migration revokes `PUBLIC` execute on security-definer auth
  helpers; grant `EXECUTE` to the application role (or name it `runtide_app`).
