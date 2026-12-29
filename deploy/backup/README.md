# Kubernetes backup, PITR, and restore-drill manifests

This directory contains deployment templates for production-oriented backup
automation built on the repository scripts. They are templates for target
infrastructure, not a turnkey managed backup service: they assume a PostgreSQL
server, object/volume storage, KMS configuration, and operator monitoring are
provisioned separately.

## Contents

- `Dockerfile`: builds `runtide-backup:1.0` with PostgreSQL server/client
  tools, bash, python3, tar, gzip, openssl, findutils, coreutils, and the
  repository backup/restore/PITR/prune scripts under `/opt/runtide/scripts`.
  Build it with `--build-arg RUNTIDE_COMMIT=$(git rev-parse HEAD)` so the
  repository commit is exposed as an environment variable for the jobs.
- `postgresql-pitr.conf`: PostgreSQL WAL archiving settings using
  `scripts/pitr-archive.sh` as `archive_command`, with `archive_timeout = 60s`
  and replication settings for `pg_basebackup`. Optional `--offsite-dir` (and
  `--encryption-key-file`) flags can be appended to `archive_command` without
  changing the local plaintext archive needed by `restore_command`.
- `configmap-backup.yaml`: non-secret `MA_BACKUP_KMS_REFERENCE`, metrics
  directory, prune retention counts/days (including the `MA_BACKUP_WAL_DIR`
  WAL mirror and `MA_BACKUP_KEEP_WAL_DAYS`), and optional offsite/encryption
  settings.
- `pvc-backup.yaml`: shared storage for backup sets, base backups, blob export
  staging, drill evidence, `wal-archive/` mirror (for the PITR drill and WAL
  pruning), and `metrics/` textfile metrics.
- `cronjob-backup-set.yaml`: every 6 hours, creates and verifies a complete
  backup set (dump, checksum, blob archive or reference, schema/migrations
  metadata, commit, KMS reference), optionally stages it offsite.
- `cronjob-pitr-basebackup.yaml`: daily verified base backup with
  `backup_manifest` and `basebackup.json`, optionally staged offsite.
- `cronjob-backup-prune.yaml`: daily retention pruning of backup sets, base
  backups, evidence, and the `/backups/wal-archive/` WAL mirror under
  `/backups` with removed-byte reporting; WAL needed by retained base backups
  is never removed.
- `cronjob-restore-drill.yaml`: weekly logical restore drill against the
  newest backup set and a real PITR drill (`scripts/pitr-restore-drill.sh`)
  against the newest base backup plus `/backups/wal-archive/`, writing JSON
  evidence reports under `/backups/evidence/`.
- `cronjob-pitr-basebackup.yaml` requires PostgreSQL WAL archiving configured
  as in `postgresql-pitr.conf`; the logical backup CronJob does not replace
  WAL archiving.

## Prerequisites (target infrastructure)

The manifests do not create these and the repository does not claim they are
complete until an operator provisions and verifies them in the target
environment:

1. **PostgreSQL WAL archiving**: apply the settings in `postgresql-pitr.conf`
   (adjust paths and archive destination), restart PostgreSQL for
   `archive_mode = on`, and confirm segments are written to the archive and
   copied offsite. `pg_stat_archiver.failed_count` and archive lag must be
   monitored and alerted. The prune CronJob prunes the `/backups/wal-archive`
   mirror; the PostgreSQL server's own `archive_command` destination is on a
   different volume and must be pruned separately with
   `backup-prune.sh --root <parent> --wal-dir <archive-dir>` (or archived
   directly to a mounted copy of `/backups/wal-archive`), otherwise that
   volume grows without bound.
2. **Credentials**: create the `runtide-backup` Secret (never commit it):
   - `database-url`: a role that can read the whole database for `pg_dump`
     (backup role or schema owner), with the production SSL/password policy.
   - `replication-url`: a role with `REPLICATION` for `pg_basebackup`.
   - `drill-admin-url`: `CREATEDB` connection to a **separate** drill
     PostgreSQL instance/topology, not the production primary.
3. **Blob snapshot pipeline**: populate
   `/backups/blob-export/runtide-blobs.tar` from a blob snapshot paired with
   the database backup window (local blob directory export or S3 snapshot
   export). The backup-set CronJob passes
   `MA_BACKUP_BLOB_EXPORT_MAX_AGE_MINUTES` (default `480`, slightly above the
   6-hour backup interval) to `backup-set.sh`, which fails closed with a stale
   export error when the archive is older than that limit and records the
   source modification time as `blobs.exported_at_epoch` in the manifest.
   Refreshing to a content-addressed export plus an atomic `latest` symlink
   switch is recommended so the archive never disappears mid-run. For S3
   versioning, adapt the CronJob to pass
   `--blobs-reference <snapshot-reference>` from your snapshot automation
   instead of `--blobs-archive`; the manifest then records that blob content
   was not verified by the backup-set verifier.
4. **Offsite copies**: copy sets, base backups, WAL archive, and drill reports
   to independent storage (with encryption and retention/expiry aligned to the
   deletion window). The PersistentVolumeClaim is staging storage only.
5. **KMS key recovery**: back up and restore Vault Transit key configuration
   and operator credentials separately from database/blob backups. The
   backup-set and basebackup manifests record only a key reference; they never
   contain key material.
6. **Monitoring**: alert on failed or missed CronJob runs, backup-set
   verification failures, WAL archive failures, drill report status
   `failed` or `within_rto_target: false`, and WAL archive size/free bytes on
   the backup PVC and the PostgreSQL archive volume (for example node_exporter
   filesystem alerts with thresholds sized to the retention window and write
   rate). Jobs write Prometheus textfile metrics under `/backups/metrics/`
   when `MA_BACKUP_METRICS_DIR` is set (see Monitoring and metrics below).
7. **PITR drill WAL mirror**: make the durable WAL archive available at
   `/backups/wal-archive/` for the weekly PITR drill (for example a shared
   archive volume or periodic copy of the `archive_command` destination). The
   backup-prune CronJob prunes this directory with `--wal-dir` and
   `MA_BACKUP_KEEP_WAL_DAYS`, retaining WAL from the oldest retained base
   backup's manifest start LSN onward. The drill starts an ephemeral
   PostgreSQL server under `/tmp` from a copy of the newest base backup,
   replays archived WAL until promotion, verifies core
   tables/migrations/tombstones, and cleans up. It requires at least one WAL
   segment restored from the archive (`--min-restored-wal-files`, default 1).

Example secret creation (use your secret manager; values are placeholders):

```sh
kubectl create secret generic runtide-backup \
  --from-literal=database-url='postgres://backup_role@postgres.example.internal:5432/runtide' \
  --from-literal=replication-url='postgres://replication_role@postgres.example.internal:5432/runtide' \
  --from-literal=drill-admin-url='postgres://drill_admin@drill-postgres.example.internal:5432/postgres'
```

## Build and apply

```sh
docker build -f deploy/backup/Dockerfile \
  --build-arg RUNTIDE_COMMIT="$(git rev-parse HEAD)" \
  -t register.example.internal/runtide-backup:1.0 .
docker push register.example.internal/runtide-backup:1.0
# Update image: values and configmap-backup.yaml kms reference, then:
kubectl apply --dry-run=client -f deploy/backup/
kubectl apply -f deploy/backup/
```

`RUNTIDE_COMMIT` is required: the backup and base-backup CronJobs pass
`--commit "${RUNTIDE_COMMIT:?...}"` from the image environment, so an image
built without the argument fails at the first scheduled run instead of
recording a backup set or base backup with unknown commit identity. The commit
is baked in as an image environment variable; the image contains no git
metadata, so the scripts never fall back to `git rev-parse` there.

Rebuild (and re-push with a fresh `RUNTIDE_COMMIT`) whenever the scripts change
so scheduled jobs run the deployed commit's backup logic.

## Offsite staging, encryption, and retention

`scripts/backup-set.sh`, `scripts/pitr-basebackup.sh`, and
`scripts/pitr-archive.sh` accept optional `--offsite-dir DIR` (or
`MA_BACKUP_OFFSITE_DIR`) pointing at a mounted offsite/object-storage directory.
The default is offsite staging disabled, matching local-only behavior.

- Backup sets stage to `OFFSITE/sets/runtide-<stamp>/` and are re-verified with
  `verify-backup-set.sh`; base backups stage to
  `OFFSITE/basebackups/runtide-<stamp>/` and are re-verified with
  `pg_verifybackup`; WAL archive files copy into `OFFSITE/<file_name>` with
  idempotent no-overwrite checksum verification.
- Add `--encryption-key-file FILE` (or `MA_BACKUP_ENCRYPTION_KEY_FILE`) to
  encrypt the offsite copy. The key file must be a non-empty regular file with
  mode `0600`; `openssl` is required (present in the backup image) and the
  script fails fast if it is missing or the key permissions are insecure.
  Backup sets and base backups become `NAME.tar.gz.enc` plus a sibling
  `.sha256`; WAL files become `FILE_NAME.enc` in the offsite directory. The
  local `/backups` copy remains plaintext so restore and PITR replay work
  unchanged. Every encrypted copy is decrypted back and checked against the
  plaintext SHA-256 before publication; a wrong key or KDF mismatch fails the
  publish instead of producing an unverifiable offsite copy. Encryption and
  decryption use an explicit PBKDF2 iteration count (`-iter 600000`), so
  restore does not depend on the OpenSSL version's default; decrypt an offsite
  archive for restore with
  `openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 -md sha256 -pass file:KEY -in NAME.tar.gz.enc -out NAME.tar.gz`
  and decrypt an offsite dump/WAL file with
  `openssl enc -d -aes-256-cbc -pbkdf2 -iter 600000 -md sha256 -pass file:KEY -in FILE.enc -out FILE`.
  The backup image (`postgres:17-bookworm`) ships OpenSSL 3.x; restore hosts
  must use an OpenSSL with PBKDF2 and explicit `-iter` support (OpenSSL 1.1.0+
  or 3.x) and the same key bytes. Encryption requires an offsite directory;
  requesting a key without one fails closed.
- Prune offsite storage separately with
  `scripts/backup-prune.sh --root <offsite-root>` under the same retention
  policy; the CronJob only prunes `/backups`. The prune script recognizes
  encrypted set/basebackup archives (`.tar.gz.enc` plus `.sha256`),
  root-level standalone dumps (`runtide-*.dump[.enc]` plus `.sha256`) by
  timestamp, and root-level or `--wal-dir` WAL files/`.enc` segments by age;
  WAL files have no embedded timestamp, are pruned only when
  `--keep-wal-days` (defaulting to `--keep-days`) is positive, and segments
  needed by retained base backups are protected from removal.
- Offsite static encryption uses AES-256-CBC/PBKDF2 without a MAC; integrity
  relies on the sibling `.sha256` stored in the same trust domain. Use a
  signed/immutable offsite store or additional KMS-backed integrity controls
  when offsite media is untrusted.

`scripts/backup-prune.sh` defaults to `--root /backups`, keeps the newest 14
backup sets, 7 base backups, and 30 evidence reports, and keeps anything newer
than 30 days. Configure with `MA_BACKUP_KEEP_SETS`,
`MA_BACKUP_KEEP_BASEBACKUPS`, `MA_BACKUP_KEEP_EVIDENCE`, and
`MA_BACKUP_KEEP_DAYS` (wired in `cronjob-backup-prune.yaml`). Archived WAL is
read from `--wal-dir`/`MA_BACKUP_WAL_DIR`, defaulting to `ROOT/wal-archive`
when present (the ConfigMap sets `/backups/wal-archive`), with root-level WAL
files also recognized for offsite layouts. WAL keeps segments newer than
`--keep-wal-days`/`MA_BACKUP_KEEP_WAL_DAYS` (default `--keep-days`) and never
removes WAL newer than the oldest retained base backup or at or after its
`backup_manifest` start LSN (falling back to the retained base-backup
timestamps when no manifest start LSN is available). The script refuses
a finite `--keep-wal-days` smaller than `--keep-days` while retaining base
backups (and rejects a finite window when `--keep-days=0` retains base
backups; `0` disables WAL age pruning), refuses symlinked entries or
directories outside the root, and refuses an all-zero retention policy. It
only considers recognized names: `sets/runtide-YYYYMMDDTHHMMSSZ/`,
`basebackups/runtide-YYYYMMDDTHHMMSSZ/`,
`evidence/(restore-drill|pitr-restore-drill)-YYYYMMDDTHHMMSSZ.json`,
root-level `runtide-YYYYMMDDTHHMMSSZ.dump[.enc]` (with `.sha256`), and WAL
segment/history/backup files (with optional `.enc`). When no WAL directory or
root-level WAL is present it prints `kind=wal status=no_wal_at_root` with a
`--wal-dir` hint instead of a silent retained count. It prints removed
entries and `removed_bytes`. Preview with `--dry-run`; test locally against a
temporary directory before deploying.

## Monitoring and metrics

Set `MA_BACKUP_METRICS_DIR` (ConfigMap value `/backups/metrics` in the
templates) to have backup, basebackup, prune, WAL archive, and drill jobs write
Prometheus textfile metrics atomically as `runtide-<job>.prom`. Jobs are
`backup-set`, `backup-postgres` (standalone dumps), `pitr-basebackup`,
`pitr-archive`, `backup-prune`, `restore-drill`, and `pitr-restore-drill`.
Metrics include:

- `runtide_backup_job_status{job}` (`1` success, `0` failure);
- `runtide_backup_job_last_run_timestamp_seconds{job}`;
- `runtide_backup_job_last_success_timestamp_seconds{job}` (persisted in
  `.<job>.last_success` state files in the metrics directory);
- `runtide_backup_job_duration_seconds{job}`;
- `runtide_backup_artifact_info{job,kind,path}` (last artifact/drill report
  path);
- `runtide_backup_artifact_size_bytes{job,kind}` (artifact size; for
  `backup-prune` this is removed bytes with `kind="prune_root"`).

Metric writes are best-effort: a metrics write failure logs a warning and does
not hide the backup job's own exit status. Scraping is operator-provisioned;
the repository does not ship a node_exporter or Prometheus server. Assumptions:

- Mount `/backups/metrics` into a node_exporter textfile collector
  (`--collector.textfile.directory`) or a sidecar that exposes the `.prom`
  files; jobs create the directory mode `0755` and write `.prom` files mode
  `0644` so a collector running as another user can read them (pre-create the
  directory with the permissions your collector needs if it already exists);
  `.last_success` state files are mode `0600`.
- Alert on `runtide_backup_job_status{job=~"backup-set|pitr-basebackup|backup-prune|restore-drill|pitr-restore-drill"} == 0`,
  on stale jobs (`time() - runtide_backup_job_last_success_timestamp_seconds > <2x schedule interval>`),
  on missing metrics, on `pg_stat_archiver.failed_count`/archive lag, and on
  WAL archive size/free bytes on `/backups` and the PostgreSQL archive volume
  (filesystem usage alerts and/or a size check on `wal-archive/` so the
  archive cannot fill the volume before pruning). Drill reports remain the
  source of truth for RPO/RTO evidence and `within_rto_target`.

## Evidence and drills

Each drill writes a JSON report with `format: "runtide.restore-drill.v1"`,
including elapsed/restore/verification seconds, backup file and SHA-256,
backup-set metadata when `--backup-set` is used, schema migration count,
core-table checks, tombstone reconciliation counts, and explicit RPO/RTO
notes. The PITR drill uses the same format plus `drill_kind: "pitr"`,
`base_backup`, `pitr` (base backup, WAL archive, restored WAL file count,
target time/timeline, promotion), and `temporary_cluster` sections. Copy
reports from `/backups/evidence/` into the release evidence record and
validate logical reports against the set with:

```sh
scripts/verify-backup-set.sh \
  --backup-set /path/to/set \
  --drill-report /path/to/restore-drill-REPORT.json
```

RPO requires continuous WAL archiving and tested point-in-time restore; a
logical backup CronJob alone only achieves an RPO equal to its interval. RTO
evidence requires the drill on target-like topology plus blob restore, KMS
recovery, and service validation; the database-only drill report records its
own scope in `recovery_targets.rto_notes`.

## Point-in-time restore outline

1. Choose target recovery time and stop/redirect application traffic.
2. Stage a new data directory from the latest verified base backup and the WAL
   archive with `scripts/pitr-restore.sh --base-backup DIR --wal-archive DIR
   --target-dir NEW_DIR --recovery-target-time '2026-01-15T12:00:00Z'`.
3. Start PostgreSQL against `NEW_DIR` with the original configuration (or a
   dedicated port/host); it replays WAL from `restore_command` and promotes
   at the target time.
4. Verify `_sqlx_migrations`, schema constraints, and tombstone state; restore
   the matching blob snapshot/Bucket version and KMS key configuration; run
   `./ma-server replay-tombstones` if needed; perform the verification steps
   in [`docs/backup-restore.md`](../../docs/backup-restore.md).
5. Record the recovery point, elapsed time, and evidence in the release
   checklist. A restore to a point before a deletion does not contain the
   later deletion tombstone; recover to a point after the deletion or replay
   an operator-held tombstone ledger.
