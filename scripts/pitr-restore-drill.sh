#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Exercise a real point-in-time recovery (PITR) drill: stage a data directory
# from a verified base backup and the WAL archive with scripts/pitr-restore.sh,
# start an isolated temporary PostgreSQL server to replay WAL until promotion,
# verify core tables/migrations/tombstone reconciliation, stop the server, and
# clean up. Optionally write a JSON evidence report using the
# runtide.restore-drill.v1 contract with an additional pitr section.
#
# Usage:
#   scripts/pitr-restore-drill.sh --base-backup DIR --wal-archive DIR
#       [--recovery-target-time TIMESTAMP]
#       [--recovery-target-timeline TIMELINE]
#       [--database DB] [--pg-user USER]
#       [--work-dir DIR] [--port PORT]
#       [--start-timeout SECONDS] [--min-restored-wal-files N]
#       [--keep-temp] [--report FILE]
#       [--rpo-target-minutes N] [--rto-target-minutes N]
#       [--metrics-dir DIR]
#
# Environment:
#   TMPDIR               Default parent directory for temporary PITR data.
#   MA_BACKUP_METRICS_DIR
#                        Optional Prometheus textfile metrics directory when
#                        --metrics-dir is not supplied.
#
# The drill starts PostgreSQL locally against the staged target directory on a
# Unix socket with trust auth (listen_addresses is empty), overrides
# archive_mode/fsync/logging_collector/shared_buffers for the ephemeral run,
# and requires at least --min-restored-wal-files archive restores (default 1)
# by scanning the server log for "restored log file" unless set to 0. It never
# touches the source database or the backup archive contents.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,33p' "$0"
}

base_backup=""
wal_archive=""
recovery_target_time=""
recovery_target_timeline="latest"
database="runtide"
pg_user="postgres"
work_dir="${TMPDIR:-/tmp}"
port=""
start_timeout=300
min_restored_wal_files=1
keep_temp=false
report_file=""
rpo_target_minutes=15
rto_target_minutes=240
metrics_dir="${MA_BACKUP_METRICS_DIR:-}"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --base-backup)
      [ "$#" -ge 2 ] || { echo "--base-backup requires a value" >&2; exit 2; }
      base_backup="$2"
      shift 2
      ;;
    --wal-archive)
      [ "$#" -ge 2 ] || { echo "--wal-archive requires a value" >&2; exit 2; }
      wal_archive="$2"
      shift 2
      ;;
    --recovery-target-time)
      [ "$#" -ge 2 ] || { echo "--recovery-target-time requires a value" >&2; exit 2; }
      recovery_target_time="$2"
      shift 2
      ;;
    --recovery-target-timeline)
      [ "$#" -ge 2 ] || { echo "--recovery-target-timeline requires a value" >&2; exit 2; }
      recovery_target_timeline="$2"
      shift 2
      ;;
    --database)
      [ "$#" -ge 2 ] || { echo "--database requires a value" >&2; exit 2; }
      database="$2"
      shift 2
      ;;
    --pg-user)
      [ "$#" -ge 2 ] || { echo "--pg-user requires a value" >&2; exit 2; }
      pg_user="$2"
      shift 2
      ;;
    --work-dir)
      [ "$#" -ge 2 ] || { echo "--work-dir requires a value" >&2; exit 2; }
      work_dir="$2"
      shift 2
      ;;
    --port)
      [ "$#" -ge 2 ] || { echo "--port requires a value" >&2; exit 2; }
      port="$2"
      shift 2
      ;;
    --start-timeout)
      [ "$#" -ge 2 ] || { echo "--start-timeout requires a value" >&2; exit 2; }
      start_timeout="$2"
      shift 2
      ;;
    --min-restored-wal-files)
      [ "$#" -ge 2 ] || { echo "--min-restored-wal-files requires a value" >&2; exit 2; }
      min_restored_wal_files="$2"
      shift 2
      ;;
    --keep-temp)
      keep_temp=true
      shift
      ;;
    --report)
      [ "$#" -ge 2 ] || { echo "--report requires a value" >&2; exit 2; }
      report_file="$2"
      shift 2
      ;;
    --rpo-target-minutes)
      [ "$#" -ge 2 ] || { echo "--rpo-target-minutes requires a value" >&2; exit 2; }
      rpo_target_minutes="$2"
      shift 2
      ;;
    --rto-target-minutes)
      [ "$#" -ge 2 ] || { echo "--rto-target-minutes requires a value" >&2; exit 2; }
      rto_target_minutes="$2"
      shift 2
      ;;
    --metrics-dir)
      [ "$#" -ge 2 ] || { echo "--metrics-dir requires a value" >&2; exit 2; }
      metrics_dir="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown option: $1" >&2
      exit 2
      ;;
  esac
done

if [ -z "$base_backup" ] || [ -z "$wal_archive" ]; then
  echo "--base-backup and --wal-archive are required" >&2
  exit 2
fi
if [ ! -d "$base_backup" ] || [ ! -f "$base_backup/backup_manifest" ]; then
  echo "base backup directory is missing backup_manifest: $base_backup" >&2
  exit 2
fi
if [ ! -f "$base_backup/basebackup.json" ]; then
  echo "base backup metadata is missing basebackup.json: $base_backup" >&2
  exit 2
fi
if [ ! -d "$wal_archive" ]; then
  echo "WAL archive directory not found: $wal_archive" >&2
  exit 2
fi
if [[ ! "$wal_archive" =~ ^/[A-Za-z0-9._/-]+$ ]]; then
  echo "--wal-archive must be an absolute path containing only letters, digits, and . _ / -" >&2
  exit 2
fi
if [[ ! "$work_dir" =~ ^/[A-Za-z0-9._/-]+$ ]]; then
  echo "--work-dir must be an absolute path containing only letters, digits, and . _ / -" >&2
  exit 2
fi
if [ ! -d "$work_dir" ] || [ ! -w "$work_dir" ]; then
  echo "--work-dir must be an existing writable directory: $work_dir" >&2
  exit 2
fi
if [[ ! "$database" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "--database must be a plain PostgreSQL database name" >&2
  exit 2
fi
if [[ ! "$pg_user" =~ ^[A-Za-z_][A-Za-z0-9_]*$ ]]; then
  echo "--pg-user must be a plain PostgreSQL role name" >&2
  exit 2
fi
if [ -n "$port" ] && [[ ! "$port" =~ ^[0-9]+$ || "$port" -lt 1 || "$port" -gt 65535 ]]; then
  echo "--port must be an integer between 1 and 65535" >&2
  exit 2
fi
if [[ ! "$start_timeout" =~ ^[0-9]+$ ]] || [ "$start_timeout" -eq 0 ]; then
  echo "--start-timeout must be a positive integer" >&2
  exit 2
fi
if [[ ! "$min_restored_wal_files" =~ ^[0-9]+$ ]]; then
  echo "--min-restored-wal-files must be a non-negative integer" >&2
  exit 2
fi
if [[ ! "$rpo_target_minutes" =~ ^[0-9]+$ ]] || [ "$rpo_target_minutes" -eq 0 ]; then
  echo "--rpo-target-minutes must be a positive integer" >&2
  exit 2
fi
if [[ ! "$rto_target_minutes" =~ ^[0-9]+$ ]] || [ "$rto_target_minutes" -eq 0 ]; then
  echo "--rto-target-minutes must be a positive integer" >&2
  exit 2
fi
if [ -n "$recovery_target_time" ] && \
  [[ ! "$recovery_target_time" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}[T\ ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]+)?(Z|[+-][0-9]{2}(:[0-9]{2})?)?$ ]]; then
  echo "--recovery-target-time must be an ISO-8601 timestamp (for example 2026-12-17T12:00:00Z)" >&2
  exit 2
fi
if [[ ! "$recovery_target_timeline" =~ ^(latest|[0-9]{1,8})$ ]]; then
  echo "--recovery-target-timeline must be 'latest' or a timeline number" >&2
  exit 2
fi
if [ -n "$report_file" ] && [ -e "$report_file" ]; then
  echo "refusing to overwrite existing PITR restore drill report: $report_file" >&2
  exit 1
fi

for tool in pg_verifybackup psql pg_ctl; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "$tool not found; run on a host or job image with PostgreSQL server/client tools" >&2
    exit 1
  fi
done

base_meta="$(python3 - "$base_backup/basebackup.json" <<'PY'
import json
import re
import sys

try:
    with open(sys.argv[1], "r", encoding="utf-8") as handle:
        meta = json.load(handle)
except (OSError, json.JSONDecodeError) as exc:
    print(f"basebackup.json is not valid JSON: {exc}", file=sys.stderr)
    sys.exit(1)
if meta.get("format") != "runtide.pitr-basebackup.v1":
    print("basebackup.json format must be runtide.pitr-basebackup.v1", file=sys.stderr)
    sys.exit(1)
commit = meta.get("commit")
if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-fA-F]{7,64}", commit):
    print("basebackup.json commit is missing or invalid", file=sys.stderr)
    sys.exit(1)
manifest_sha = meta.get("backup_manifest_sha256")
if not isinstance(manifest_sha, str) or not re.fullmatch(r"[0-9a-f]{64}", manifest_sha):
    print("basebackup.json backup_manifest_sha256 is missing or invalid", file=sys.stderr)
    sys.exit(1)
kms = meta.get("kms")
if not isinstance(kms, dict):
    print("basebackup.json kms metadata is missing", file=sys.stderr)
    sys.exit(1)
reference = kms.get("reference")
if not isinstance(reference, str) or not re.fullmatch(r"[A-Za-z0-9._:/@-]{1,256}", reference):
    print("basebackup.json kms.reference is missing or invalid", file=sys.stderr)
    sys.exit(1)
if kms.get("material_included") is not False:
    print("basebackup.json kms.material_included must be false", file=sys.stderr)
    sys.exit(1)
print(manifest_sha)
print(commit)
print(reference)
PY
)" || { echo "base backup metadata validation failed: $base_backup" >&2; exit 1; }
{
  IFS= read -r backup_manifest_sha
  IFS= read -r base_commit
  IFS= read -r base_kms_reference
} <<<"$base_meta"
actual_manifest_sha="$(pg_sha256_file "$base_backup/backup_manifest")"
if [ "$actual_manifest_sha" != "$backup_manifest_sha" ]; then
  echo "base backup backup_manifest sha256 does not match basebackup.json" >&2
  exit 1
fi
backup_size="$(backup_path_size_bytes "$base_backup")"

wal_file_count="$(python3 - "$wal_archive" <<'PY'
import os
import re
import sys

pattern = re.compile(r"^[0-9A-F]{24}(\.partial)?$|^[0-9A-F]{8}\.history$|^[0-9A-F]{24}\.[0-9A-F]{8}\.backup$")
try:
    names = os.listdir(sys.argv[1])
except OSError as exc:
    print(f"cannot read WAL archive: {exc}", file=sys.stderr)
    sys.exit(1)
print(sum(1 for name in names if pattern.fullmatch(name) and os.path.isfile(os.path.join(sys.argv[1], name))))
PY
)" || { echo "failed to inspect WAL archive: $wal_archive" >&2; exit 1; }
if [ "$wal_file_count" -eq 0 ]; then
  echo "WAL archive contains no recognized WAL segment or history files: $wal_archive" >&2
  exit 1
fi

if [ -z "$port" ]; then
  port="$(python3 - <<'PY'
import socket

sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
sock.bind(("127.0.0.1", 0))
print(sock.getsockname()[1])
sock.close()
PY
)"
fi

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
run_dir="$work_dir/runtide-pitr-drill-${stamp}-$$"
target_dir="$run_dir/pgdata"
if [ -e "$run_dir" ]; then
  echo "refusing to reuse existing PITR drill directory: $run_dir" >&2
  exit 1
fi
mkdir -p "$run_dir"
# Unix socket paths are limited to ~103 bytes on some platforms; keep the
# short-lived socket/log directory under /tmp when writable.
socket_parent="/tmp"
if [ ! -w "$socket_parent" ]; then
  socket_parent="$work_dir"
fi
socket_dir="$(mktemp -d "${socket_parent%/}/runtide-pitr-XXXXXX")"
if [ "${#socket_dir}" -gt 85 ]; then
  rm -rf "$socket_dir" "$run_dir"
  echo "temporary socket path is too long for PostgreSQL: $socket_dir (set TMPDIR to a shorter path)" >&2
  exit 1
fi
hba_file="$socket_dir/pg_hba.conf"
log_file="$socket_dir/postgres.log"
printf 'local all all trust\nlocal replication all trust\n' >"$hba_file"
chmod 600 "$hba_file"

epoch_now() {
  python3 -c 'import time; print(f"{time.time():.3f}")'
}

write_report() {
  [ -n "$report_file" ] || return 0
  if [ "$report_written" = true ]; then
    return 0
  fi
  mkdir -p "$(dirname "$report_file")"
  local tmp
  tmp="$(mktemp "${report_file}.tmp.XXXXXX")"
  if ! DR_STATUS="$report_status" \
    DR_STARTED_AT="$started_at" \
    DR_FINISHED_AT="$finished_at" \
    DR_STARTED_EPOCH="$started_epoch" \
    DR_FINISHED_EPOCH="$finished_epoch" \
    DR_RESTORE_START_EPOCH="$restore_start_epoch" \
    DR_RESTORE_END_EPOCH="$restore_end_epoch" \
    DR_VERIFY_END_EPOCH="$verify_end_epoch" \
    DR_BACKUP_FILE="$base_backup_name" \
    DR_BACKUP_SHA="$backup_manifest_sha" \
    DR_BACKUP_SIZE="$backup_size" \
    DR_BASE_COMMIT="$base_commit" \
    DR_BASE_KMS_REFERENCE="$base_kms_reference" \
    DR_WAL_ARCHIVE="$wal_archive" \
    DR_WAL_FILES_AVAILABLE="$wal_file_count" \
    DR_RESTORED_WAL_FILES="$restored_wal_files" \
    DR_RECOVERY_TARGET_TIME="$recovery_target_time" \
    DR_RECOVERY_TARGET_TIMELINE="$recovery_target_timeline" \
    DR_PROMOTED="$promoted" \
    DR_SERVER_STARTED="$server_started" \
    DR_TEMP_KEPT="$temp_kept" \
    DR_SCHEMA_MIGRATIONS="$migrations" \
    DR_SCHEMA_LATEST="$latest_migration" \
    DR_TABLES_EXPECTED="${#required_tables[@]}" \
    DR_TABLES_FOUND="$core_tables_found" \
    DR_TABLES_MISSING="$(IFS=,; echo "${missing_tables[*]:-}")" \
    DR_TOMB_SESSION_COMPLETED="$tomb_session_completed" \
    DR_TOMB_LEFTOVER_SESSIONS="$leftover_sessions" \
    DR_TOMB_EVENTS_COMPLETED="$tomb_events_completed" \
    DR_TOMB_LEFTOVER_EVENTS="$leftover_events" \
    DR_TOMB_LEFTOVER_OUTBOX="$leftover_outbox" \
    DR_TOMB_LEFTOVER_SESSION_DELETED_EVENTS="$leftover_deleted_events" \
    DR_RPO_TARGET_MINUTES="$rpo_target_minutes" \
    DR_RTO_TARGET_MINUTES="$rto_target_minutes" \
    DR_ERROR="$error_message" \
    python3 - "$tmp" <<'PY'
import json
import os
import sys


def env(name):
    return os.environ.get(name, "")


def number(name):
    value = env(name)
    if value == "":
        return None
    try:
        return float(value)
    except ValueError:
        return None


def integer(name):
    value = env(name)
    if value == "":
        return None
    try:
        return int(value)
    except ValueError:
        return None


def boolean(name):
    return env(name).lower() == "true"


def seconds_between(start, end):
    if start is None or end is None:
        return None
    return round(max(0.0, end - start), 3)


started_epoch = number("DR_STARTED_EPOCH")
finished_epoch = number("DR_FINISHED_EPOCH")
restore_start = number("DR_RESTORE_START_EPOCH")
restore_end = number("DR_RESTORE_END_EPOCH")
verify_end = number("DR_VERIFY_END_EPOCH")
elapsed = seconds_between(started_epoch, finished_epoch)
restore_seconds = seconds_between(restore_start, restore_end)
verification_seconds = seconds_between(restore_end, verify_end)
rto_target_minutes = integer("DR_RTO_TARGET_MINUTES") or 240
within_rto = (
    env("DR_STATUS") == "passed"
    and elapsed is not None
    and elapsed <= rto_target_minutes * 60
)
missing = [entry for entry in env("DR_TABLES_MISSING").split(",") if entry]
status = env("DR_STATUS")
error = env("DR_ERROR") or None

report = {
    "format": "runtide.restore-drill.v1",
    "drill_kind": "pitr",
    "status": status,
    "started_at": env("DR_STARTED_AT") or None,
    "finished_at": env("DR_FINISHED_AT") or None,
    "elapsed_seconds": elapsed,
    "restore_seconds": restore_seconds,
    "verification_seconds": verification_seconds,
    "backup": {
        "file": env("DR_BACKUP_FILE") or None,
        "sha256": env("DR_BACKUP_SHA") or None,
        "size_bytes": integer("DR_BACKUP_SIZE"),
        "checksum_verified": True,
    },
    "backup_set": None,
    "base_backup": {
        "commit": env("DR_BASE_COMMIT") or None,
        "kms_reference": env("DR_BASE_KMS_REFERENCE") or None,
        "manifest_sha256": env("DR_BACKUP_SHA") or None,
    },
    "pitr": {
        "base_backup": env("DR_BACKUP_FILE") or None,
        "wal_archive": env("DR_WAL_ARCHIVE") or None,
        "wal_files_available": integer("DR_WAL_FILES_AVAILABLE"),
        "restored_wal_files": integer("DR_RESTORED_WAL_FILES"),
        "recovery_target_time": env("DR_RECOVERY_TARGET_TIME") or None,
        "recovery_target_timeline": env("DR_RECOVERY_TARGET_TIMELINE") or None,
        "promoted": boolean("DR_PROMOTED"),
        "server_started": boolean("DR_SERVER_STARTED"),
        "temporary_files_kept": boolean("DR_TEMP_KEPT"),
    },
    "schema": {
        "migrations_applied": integer("DR_SCHEMA_MIGRATIONS"),
        "latest_migration_version": integer("DR_SCHEMA_LATEST"),
    },
    "core_tables": {
        "expected": integer("DR_TABLES_EXPECTED"),
        "found": integer("DR_TABLES_FOUND"),
        "missing": missing,
    },
    "tombstones": {
        "completed_session_tombstones": integer("DR_TOMB_SESSION_COMPLETED"),
        "leftover_session_rows": integer("DR_TOMB_LEFTOVER_SESSIONS"),
        "completed_session_event_tombstones": integer("DR_TOMB_EVENTS_COMPLETED"),
        "leftover_session_event_rows": integer("DR_TOMB_LEFTOVER_EVENTS"),
        "leftover_outbox_rows": integer("DR_TOMB_LEFTOVER_OUTBOX"),
        "leftover_session_deleted_event_rows": integer(
            "DR_TOMB_LEFTOVER_SESSION_DELETED_EVENTS"
        ),
    },
    "recovery_targets": {
        "rpo_target_minutes": integer("DR_RPO_TARGET_MINUTES"),
        "rto_target_minutes": rto_target_minutes,
        "measured_database_restore_seconds": restore_seconds,
        "measured_elapsed_seconds": elapsed,
        "within_rto_target": within_rto,
        "rpo_notes": (
            "This PITR drill replays archived WAL from a verified base backup to promotion, so "
            "it exercises the base-backup plus WAL-archive recovery chain. Actual RPO equals "
            "archive lag at the incident time and must be monitored on the source topology."
        ),
        "rto_notes": (
            "Elapsed time covers staging, WAL replay/promotion, and database checks on the drill "
            "host only. Full RTO evidence also requires blob restore, KMS key-material recovery, "
            "and service validation on the target topology."
        ),
    },
    "temporary_database": {
        "created": False,
        "dropped": False,
        "kept": False,
    },
    "temporary_cluster": {
        "server_started": boolean("DR_SERVER_STARTED"),
        "kept": boolean("DR_TEMP_KEPT"),
    },
    "error": error,
}
with open(sys.argv[1], "w", encoding="utf-8") as handle:
    json.dump(report, handle, indent=2, sort_keys=True)
    handle.write("\n")
PY
  then
    rm -f "$tmp"
    echo "failed to write PITR restore drill report" >&2
    return 1
  fi
  if [ -e "$report_file" ]; then
    rm -f "$tmp"
    echo "refusing to overwrite existing PITR restore drill report: $report_file" >&2
    return 1
  fi
  mv "$tmp" "$report_file"
  report_written=true
}

error_message=""
report_status="failed"
report_written=false
base_backup_name="$(basename "${base_backup%/}")"
restored_wal_files=0
promoted=false
server_started=false
temp_kept="$keep_temp"
migrations=""
latest_migration=""
core_tables_found=""
missing_tables=()
tomb_session_completed=0
leftover_sessions=0
tomb_events_completed=0
leftover_events=0
leftover_outbox=0
leftover_deleted_events=0
restore_start_epoch=""
restore_end_epoch=""
verify_end_epoch=""
finished_epoch=""
finished_at=""
started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
started_epoch="$(epoch_now)"
metrics_started="$started_epoch"
server_stopped=false

fail() {
  error_message="$1"
  echo "$1" >&2
  exit 1
}

run_psql() {
  PGPASSWORD= PGSSLMODE=disable PGCONNECT_TIMEOUT=5 \
    psql -h "$socket_dir" -p "$port" -U "$pg_user" -d "$database" --no-psqlrc "$@"
}

stop_server() {
  if [ "$server_started" = true ] && [ "$server_stopped" != true ]; then
    server_stopped=true
    if pg_ctl -D "$target_dir" status >/dev/null 2>&1; then
      pg_ctl -D "$target_dir" -m immediate -w -t 30 stop >/dev/null 2>&1 || true
    fi
  fi
}

cleanup() {
  local status=$?
  set +e
  stop_server
  if [ "$status" -ne 0 ]; then
    report_status="failed"
    if [ -z "$error_message" ]; then
      error_message="PITR restore drill failed with exit status $status"
    fi
    if [ -f "$log_file" ] && [ -s "$log_file" ]; then
      echo "--- PostgreSQL drill log (tail) ---" >&2
      tail -n 40 "$log_file" >&2
    fi
  fi
  if [ -z "$finished_epoch" ]; then
    finished_epoch="$(epoch_now)"
    finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  fi
  if [ "$keep_temp" = true ]; then
    temp_kept=true
    echo "keeping PITR drill temporary directory: $run_dir and socket/log dir: $socket_dir" >&2
  else
    if [ -n "${run_dir:-}" ] && [ -d "$run_dir" ]; then
      case "$run_dir" in
        "$work_dir"/runtide-pitr-drill-*) rm -rf "$run_dir" ;;
      esac
    fi
    if [ -n "${socket_dir:-}" ] && [ -d "$socket_dir" ]; then
      case "$socket_dir" in
        "${socket_parent%/}"/runtide-pitr-*) rm -rf "$socket_dir" ;;
      esac
    fi
  fi
  if [ -n "$report_file" ] && [ "$report_written" != true ]; then
    if ! write_report; then
      echo "warning: failed to write PITR restore drill report" >&2
    fi
  fi
  backup_metrics_finish "${metrics_dir:-}" "pitr-restore-drill" "$status" \
    "$metrics_started" "$(epoch_now)" "drill_report" \
    "${report_file:-$base_backup}" ""
  exit "$status"
}
trap cleanup EXIT

required_tables=(
  _sqlx_migrations
  workspaces
  agents
  agent_versions
  environments
  sessions
  session_threads
  session_events
  session_deleted_events
  session_resources
  event_outbox
  deletion_tombstones
  audit_log
  workspace_data_keys
  credentials
  environment_work
  harness_runs
)

restore_start_epoch="$(epoch_now)"
pitr_args=(
  --base-backup "$base_backup"
  --wal-archive "$wal_archive"
  --target-dir "$target_dir"
  --recovery-target-timeline "$recovery_target_timeline"
)
if [ -n "$recovery_target_time" ]; then
  pitr_args+=(--recovery-target-time "$recovery_target_time")
fi
if ! bash "$script_dir/pitr-restore.sh" "${pitr_args[@]}"; then
  fail "pitr-restore.sh staging failed"
fi

pg_ctl -D "$target_dir" -l "$log_file" -w -t "$start_timeout" \
  -o "-p $port -k $socket_dir -c listen_addresses='' -c hba_file=$hba_file -c archive_mode=off -c fsync=off -c logging_collector=off -c shared_buffers=64MB -c unix_socket_permissions=0700" \
  start >/dev/null || fail "failed to start temporary PostgreSQL for PITR drill"
server_started=true

deadline=$(( $(date +%s) + start_timeout ))
while true; do
  if ! pg_ctl -D "$target_dir" status >/dev/null 2>&1; then
    fail "temporary PostgreSQL exited during WAL recovery"
  fi
  recovery_state="$(run_psql -v ON_ERROR_STOP=1 -qAt -c "SELECT NOT pg_is_in_recovery();" 2>/dev/null || true)"
  if [ "$recovery_state" = "t" ]; then
    promoted=true
    break
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then
    fail "timed out after ${start_timeout}s waiting for PITR recovery promotion"
  fi
  sleep 1
done
restore_end_epoch="$(epoch_now)"

restored_wal_files="$(grep -c 'restored log file' "$log_file" 2>/dev/null || true)"
if [ -n "$recovery_target_time" ] && \
  grep -q 'recovery ended before configured recovery target was reached' "$log_file" 2>/dev/null; then
  fail "PITR recovery ended before the configured recovery target time"
fi
if [[ ! "$restored_wal_files" =~ ^[0-9]+$ ]]; then
  restored_wal_files=0
fi
if [ "$restored_wal_files" -lt "$min_restored_wal_files" ]; then
  fail "PITR drill restored ${restored_wal_files} WAL file(s) from the archive; expected at least ${min_restored_wal_files}"
fi

found_tables="$(run_psql -v ON_ERROR_STOP=1 -qAt -c \
  "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname;")" ||
  fail "failed to list recovered tables in database $database"
for table in "${required_tables[@]}"; do
  if ! printf '%s\n' "$found_tables" | grep -qx "$table"; then
    missing_tables+=("$table")
  fi
done
core_tables_found=$(( ${#required_tables[@]} - ${#missing_tables[@]} ))
if [ "${#missing_tables[@]}" -gt 0 ]; then
  fail "PITR restore verification failed; missing core tables: ${missing_tables[*]}"
fi

migration_row="$(run_psql -v ON_ERROR_STOP=1 -qAt -F '|' -c \
  "SELECT count(*), COALESCE(max(version), 0) FROM _sqlx_migrations WHERE success;")" ||
  fail "failed to read _sqlx_migrations from recovered database"
IFS='|' read -r migrations latest_migration <<<"$migration_row"
if [[ ! "$migrations" =~ ^[0-9]+$ ]] || [ "$migrations" -eq 0 ]; then
  fail "PITR restore verification failed; no successful migrations in _sqlx_migrations"
fi
if [[ ! "$latest_migration" =~ ^[0-9]+$ ]]; then
  fail "PITR restore verification failed; invalid latest migration version"
fi

count_row="$(run_psql -v ON_ERROR_STOP=1 -qAt -F '|' <<'SQL'
CREATE TEMP TABLE _drill_tombstone_counts (
    session_completed bigint NOT NULL,
    leftover_sessions bigint NOT NULL,
    session_events_completed bigint NOT NULL,
    leftover_session_events bigint NOT NULL,
    leftover_outbox bigint NOT NULL,
    leftover_session_deleted_events bigint NOT NULL
);
DO $$
DECLARE
    workspace record;
    ws_id text;
    c_session_completed bigint;
    c_leftover_sessions bigint;
    c_events_completed bigint;
    c_leftover_events bigint;
    c_leftover_outbox bigint;
    c_leftover_deleted_events bigint;
BEGIN
    FOR workspace IN SELECT id FROM workspaces ORDER BY id LOOP
        ws_id := workspace.id;
        PERFORM set_config('app.workspace_id', ws_id, true);
        SELECT
          (SELECT count(*) FROM deletion_tombstones
            WHERE workspace_id = ws_id AND resource_type = 'session' AND status = 'completed'),
          (SELECT count(*) FROM sessions AS s
            JOIN deletion_tombstones AS t
              ON t.workspace_id = s.workspace_id
             AND t.resource_type = 'session'
             AND t.resource_id = s.id
            WHERE s.workspace_id = ws_id AND t.status = 'completed'),
          (SELECT count(*) FROM deletion_tombstones
            WHERE workspace_id = ws_id AND resource_type = 'session_events' AND status = 'completed'),
          (SELECT count(*) FROM session_events AS e
            JOIN deletion_tombstones AS t
              ON t.workspace_id = e.workspace_id
             AND t.resource_type = 'session_events'
             AND t.resource_id = e.session_id
            WHERE e.workspace_id = ws_id AND t.status = 'completed'),
          (SELECT count(*) FROM event_outbox AS o
            JOIN deletion_tombstones AS t
              ON t.workspace_id = o.workspace_id
             AND t.resource_type IN ('session', 'session_events')
             AND t.resource_id = o.session_id
            WHERE o.workspace_id = ws_id AND t.status = 'completed')
        INTO
          c_session_completed,
          c_leftover_sessions,
          c_events_completed,
          c_leftover_events,
          c_leftover_outbox;
        c_leftover_deleted_events := 0;
        IF to_regclass('session_deleted_events') IS NOT NULL THEN
            SELECT count(*)
            INTO c_leftover_deleted_events
            FROM session_deleted_events AS d
            JOIN deletion_tombstones AS t
              ON t.workspace_id = d.workspace_id
             AND t.resource_type IN ('session', 'session_events')
             AND t.resource_id = d.session_id
            WHERE d.workspace_id = ws_id AND t.status = 'completed';
        END IF;
        INSERT INTO _drill_tombstone_counts
        VALUES (
          c_session_completed,
          c_leftover_sessions,
          c_events_completed,
          c_leftover_events,
          c_leftover_outbox,
          c_leftover_deleted_events
        );
    END LOOP;
END $$;
SELECT
  COALESCE(sum(session_completed), 0),
  COALESCE(sum(leftover_sessions), 0),
  COALESCE(sum(session_events_completed), 0),
  COALESCE(sum(leftover_session_events), 0),
  COALESCE(sum(leftover_outbox), 0),
  COALESCE(sum(leftover_session_deleted_events), 0)
FROM _drill_tombstone_counts;
SQL
)" || fail "failed to verify tombstone reconciliation on recovered database"
IFS='|' read -r c1 c2 c3 c4 c5 c6 <<<"$count_row"
for value in "$c1" "$c2" "$c3" "$c4" "$c5" "$c6"; do
  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    fail "PITR restore verification failed; unexpected tombstone count output"
  fi
done
tomb_session_completed="$c1"
leftover_sessions="$c2"
tomb_events_completed="$c3"
leftover_events="$c4"
leftover_outbox="$c5"
leftover_deleted_events="$c6"
if [ "$leftover_sessions" -gt 0 ] || [ "$leftover_events" -gt 0 ] || [ "$leftover_outbox" -gt 0 ] || [ "$leftover_deleted_events" -gt 0 ]; then
  fail "PITR restore verification failed; tombstone replay left deleted rows (sessions=$leftover_sessions session_events=$leftover_events event_outbox=$leftover_outbox session_deleted_events=$leftover_deleted_events)"
fi
verify_end_epoch="$(epoch_now)"

finished_epoch="$(epoch_now)"
finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
report_status="passed"
if [ -n "$report_file" ]; then
  write_report || fail "failed to write PITR restore drill report"
fi

echo "pitr_restore_drill=passed core_tables=${#required_tables[@]} migrations=$migrations restored_wal_files=$restored_wal_files target=$target_dir"
if [ -n "$report_file" ]; then
  echo "report=$report_file"
fi
