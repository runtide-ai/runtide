#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Exercise a backup restore end to end: create a temporary database on the
# admin server, restore the backup with scripts/restore-postgres.sh, verify
# core tables/migrations/tombstone reconciliation, and drop the temporary
# database. Optionally write a structured JSON evidence report with measured
# timings and RPO/RTO notes.
#
# Usage:
#   scripts/restore-drill.sh (--backup FILE | --backup-set DIR)
#       [--admin-url URL] [--keep-temp] [--report FILE]
#       [--rpo-target-minutes N] [--rto-target-minutes N]
#       [--metrics-dir DIR]
#
# Environment:
#   MA_DATABASE_URL       Admin database URL when --admin-url is not supplied.
#   PG_DOCKER_CONTAINER   Optional Docker container used with `docker exec`
#                         when local PostgreSQL tools are unavailable.
#   MA_BACKUP_METRICS_DIR Optional Prometheus textfile metrics directory when
#                         --metrics-dir is not supplied.
#
# The report file must not already exist. Connection URLs are never written to
# the report. The drill never touches the admin source database's own data.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,24p' "$0"
}

backup=""
backup_set=""
admin_url="${MA_DATABASE_URL:-}"
keep_temp=false
report_file=""
rpo_target_minutes=15
rto_target_minutes=240
metrics_dir="${MA_BACKUP_METRICS_DIR:-}"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --backup)
      [ "$#" -ge 2 ] || { echo "--backup requires a value" >&2; exit 2; }
      backup="$2"
      shift 2
      ;;
    --backup-set)
      [ "$#" -ge 2 ] || { echo "--backup-set requires a value" >&2; exit 2; }
      backup_set="$2"
      shift 2
      ;;
    --admin-url)
      [ "$#" -ge 2 ] || { echo "--admin-url requires a value" >&2; exit 2; }
      admin_url="$2"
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

if [ -z "$backup" ] && [ -z "$backup_set" ]; then
  echo "either --backup or --backup-set is required" >&2
  exit 2
fi
if [ -n "$backup" ] && [ -n "$backup_set" ]; then
  echo "--backup and --backup-set are mutually exclusive" >&2
  exit 2
fi
if [ -z "$admin_url" ]; then
  echo "admin database URL is required: set MA_DATABASE_URL or pass --admin-url" >&2
  exit 2
fi
case "$admin_url" in
  postgres://*|postgresql://*) ;;
  *)
    echo "admin URL must start with postgres:// or postgresql://" >&2
    exit 2
    ;;
esac
if [[ ! "$rpo_target_minutes" =~ ^[0-9]+$ ]] || [ "$rpo_target_minutes" -eq 0 ]; then
  echo "--rpo-target-minutes must be a positive integer" >&2
  exit 2
fi
if [[ ! "$rto_target_minutes" =~ ^[0-9]+$ ]] || [ "$rto_target_minutes" -eq 0 ]; then
  echo "--rto-target-minutes must be a positive integer" >&2
  exit 2
fi
if [ -n "$report_file" ] && [ -e "$report_file" ]; then
  echo "refusing to overwrite existing restore drill report: $report_file" >&2
  exit 1
fi

pg_detect_mode psql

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
    DR_BACKUP_FILE="$(basename "${backup:-}")" \
    DR_BACKUP_SHA="$backup_sha" \
    DR_BACKUP_SIZE="$backup_size" \
    DR_BACKUP_CHECKSUM_VERIFIED="$backup_checksum_verified" \
    DR_SET_VERIFIED="$backup_set_verified" \
    DR_SET_COMMIT="$backup_set_commit" \
    DR_SET_KMS_REFERENCE="$backup_set_kms_reference" \
    DR_SET_BLOBS_MODE="$backup_set_blobs_mode" \
    DR_SET_SCHEMA_MIGRATIONS="$backup_set_schema_migrations" \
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
    DR_TEMP_DB_CREATED="$temp_db_created" \
    DR_TEMP_DB_DROPPED="$temp_db_dropped" \
    DR_TEMP_DB_KEPT="$temp_db_kept" \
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

backup_identity = {
    "file": env("DR_BACKUP_FILE") or None,
    "sha256": env("DR_BACKUP_SHA") or None,
    "size_bytes": integer("DR_BACKUP_SIZE"),
    "checksum_verified": boolean("DR_BACKUP_CHECKSUM_VERIFIED"),
}
if boolean("DR_SET_VERIFIED"):
    backup_set = {
        "verified": True,
        "commit": env("DR_SET_COMMIT") or None,
        "kms_reference": env("DR_SET_KMS_REFERENCE") or None,
        "blobs_mode": env("DR_SET_BLOBS_MODE") or None,
        "manifest_schema_migrations": integer("DR_SET_SCHEMA_MIGRATIONS"),
    }
else:
    backup_set = None

report = {
    "format": "runtide.restore-drill.v1",
    "status": status,
    "started_at": env("DR_STARTED_AT") or None,
    "finished_at": env("DR_FINISHED_AT") or None,
    "elapsed_seconds": elapsed,
    "restore_seconds": restore_seconds,
    "verification_seconds": verification_seconds,
    "backup": backup_identity,
    "backup_set": backup_set,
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
            "This drill measures restore time and data integrity, not RPO. RPO depends on the "
            "scheduled base backup cadence and continuous WAL archiving on the source topology."
        ),
        "rto_notes": (
            "Elapsed time covers temporary-database restore and checks on the drill host only. "
            "Full RTO evidence also requires blob restore, KMS key-material recovery, and service "
            "validation on the target topology."
        ),
    },
    "temporary_database": {
        "created": boolean("DR_TEMP_DB_CREATED"),
        "dropped": boolean("DR_TEMP_DB_DROPPED"),
        "kept": boolean("DR_TEMP_DB_KEPT"),
    },
    "error": error,
}
with open(sys.argv[1], "w", encoding="utf-8") as handle:
    json.dump(report, handle, indent=2, sort_keys=True)
    handle.write("\n")
PY
  then
    rm -f "$tmp"
    echo "failed to write restore drill report" >&2
    return 1
  fi
  if [ -e "$report_file" ]; then
    rm -f "$tmp"
    echo "refusing to overwrite existing restore drill report: $report_file" >&2
    return 1
  fi
  mv "$tmp" "$report_file"
  report_written=true
}

run_psql_admin() {
  pg_load_url_env "$admin_url"
  pg_run_tool psql "$@"
}

run_psql_temp() {
  pg_load_url_env "$temp_url"
  pg_run_tool psql "$@"
}

build_db_url() {
  local url="$1" db="$2" query=""
  if [[ "$url" == *\?* ]]; then
    query="?${url#*\?}"
    url="${url%%\?*}"
  fi
  local scheme="${url%%://*}"
  local rest="${url#*://}"
  local authority="${rest%%/*}"
  printf '%s://%s/%s%s\n' "$scheme" "$authority" "$db" "$query"
}

error_message=""
report_status="failed"
report_written=false
backup_sha=""
backup_size=""
backup_checksum_verified=false
backup_set_verified=false
backup_set_commit=""
backup_set_kms_reference=""
backup_set_blobs_mode=""
backup_set_schema_migrations=""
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
temp_db_created=false
temp_db_dropped=false
temp_db_kept=false
restore_start_epoch=""
restore_end_epoch=""
verify_end_epoch=""
finished_epoch=""
finished_at=""
started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
started_epoch="$(epoch_now)"
metrics_started="$started_epoch"
temp_db=""
temp_url=""
created=false

fail() {
  error_message="$1"
  echo "$1" >&2
  exit 1
}

cleanup() {
  local status=$?
  set +e
  if [ "$created" = true ]; then
    if [ "$keep_temp" = true ]; then
      echo "keeping temporary database: $temp_db" >&2
      temp_db_kept=true
    else
      if [[ "$temp_db" =~ ^runtide_restore_drill_[a-z0-9_]+$ ]]; then
        if run_psql_admin --no-psqlrc -v ON_ERROR_STOP=1 -q \
          -c "DROP DATABASE IF EXISTS \"$temp_db\" WITH (FORCE);" >/dev/null; then
          temp_db_dropped=true
          created=false
        else
          echo "warning: failed to drop temporary database $temp_db" >&2
        fi
      fi
    fi
  fi
  if [ "$status" -ne 0 ]; then
    report_status="failed"
    if [ -z "$error_message" ]; then
      error_message="restore drill failed with exit status $status"
    fi
  fi
  if [ -z "$finished_epoch" ]; then
    finished_epoch="$(epoch_now)"
    finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  fi
  if [ -n "$report_file" ] && [ "$report_written" != true ]; then
    if ! write_report; then
      echo "warning: failed to write restore drill report" >&2
    fi
  fi
  backup_metrics_finish "${metrics_dir:-}" "restore-drill" "$status" \
    "$metrics_started" "$(epoch_now)" "drill_report" \
    "${report_file:-${backup:-${backup_set:-}}}" ""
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

if [ -n "$backup_set" ]; then
  if ! bash "$script_dir/verify-backup-set.sh" --backup-set "$backup_set" >/dev/null; then
    fail "backup set verification failed: $backup_set"
  fi
  manifest_values="$(python3 - "$backup_set/manifest.json" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as handle:
    manifest = json.load(handle)
print(manifest["database"]["file"])
print(manifest["commit"])
print(manifest["kms"]["reference"])
print(manifest["schema"]["migrations_applied"])
print(manifest["blobs"]["mode"])
PY
)"
  {
    IFS= read -r backup_file_name
    IFS= read -r backup_set_commit
    IFS= read -r backup_set_kms_reference
    IFS= read -r backup_set_schema_migrations
    IFS= read -r backup_set_blobs_mode
  } <<<"$manifest_values"
  backup="$backup_set/$backup_file_name"
  backup_set_verified=true
fi

if [ ! -f "$backup" ] || [ ! -s "$backup" ]; then
  fail "backup file not found or empty: $backup"
fi
backup_sha="$(pg_sha256_file "$backup")"
backup_size="$(wc -c <"$backup" | tr -d ' ')"

temp_db="runtide_restore_drill_$(date -u +%Y%m%d%H%M%S)_$$"
if [[ ! "$temp_db" =~ ^runtide_restore_drill_[a-z0-9_]+$ ]]; then
  fail "refusing unsafe generated temporary database name: $temp_db"
fi
temp_url="$(build_db_url "$admin_url" "$temp_db")"

if ! run_psql_admin --no-psqlrc -v ON_ERROR_STOP=1 -q \
  -c "CREATE DATABASE \"$temp_db\";"; then
  fail "failed to create temporary database on admin server"
fi
created=true
temp_db_created=true

restore_start_epoch="$(epoch_now)"
if ! TARGET_DATABASE_URL="$temp_url" MA_DATABASE_URL="$admin_url" \
  bash "$script_dir/restore-postgres.sh" --backup "$backup"; then
  fail "restore-postgres.sh failed"
fi
restore_end_epoch="$(epoch_now)"
backup_checksum_verified=true

found_tables="$(run_psql_temp --no-psqlrc -v ON_ERROR_STOP=1 -qAt -c \
  "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'public' AND c.relkind = 'r' ORDER BY c.relname;")" ||
  fail "failed to list restored tables"
for table in "${required_tables[@]}"; do
  if ! printf '%s\n' "$found_tables" | grep -qx "$table"; then
    missing_tables+=("$table")
  fi
done
core_tables_found=$(( ${#required_tables[@]} - ${#missing_tables[@]} ))
if [ "${#missing_tables[@]}" -gt 0 ]; then
  fail "restore verification failed; missing core tables: ${missing_tables[*]}"
fi

migration_row="$(run_psql_temp --no-psqlrc -v ON_ERROR_STOP=1 -qAt -F '|' -c \
  "SELECT count(*), COALESCE(max(version), 0) FROM _sqlx_migrations WHERE success;")" ||
  fail "failed to read _sqlx_migrations"
IFS='|' read -r migrations latest_migration <<<"$migration_row"
if [[ ! "$migrations" =~ ^[0-9]+$ ]] || [ "$migrations" -eq 0 ]; then
  fail "restore verification failed; no successful migrations in _sqlx_migrations"
fi
if [[ ! "$latest_migration" =~ ^[0-9]+$ ]]; then
  fail "restore verification failed; invalid latest migration version"
fi

count_row="$(run_psql_temp --no-psqlrc -v ON_ERROR_STOP=1 -qAt -F '|' <<'SQL'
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
)" || fail "failed to verify tombstone reconciliation"
IFS='|' read -r c1 c2 c3 c4 c5 c6 <<<"$count_row"
for value in "$c1" "$c2" "$c3" "$c4" "$c5" "$c6"; do
  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    fail "restore verification failed; unexpected tombstone count output"
  fi
done
tomb_session_completed="$c1"
leftover_sessions="$c2"
tomb_events_completed="$c3"
leftover_events="$c4"
leftover_outbox="$c5"
leftover_deleted_events="$c6"

if [ "$leftover_sessions" -gt 0 ] || [ "$leftover_events" -gt 0 ] || [ "$leftover_outbox" -gt 0 ] || [ "$leftover_deleted_events" -gt 0 ]; then
  fail "restore verification failed; tombstone replay left deleted rows (sessions=$leftover_sessions session_events=$leftover_events event_outbox=$leftover_outbox session_deleted_events=$leftover_deleted_events)"
fi
verify_end_epoch="$(epoch_now)"

if [ "$keep_temp" != true ]; then
  run_psql_admin --no-psqlrc -v ON_ERROR_STOP=1 -q \
    -c "DROP DATABASE IF EXISTS \"$temp_db\" WITH (FORCE);" ||
    fail "failed to drop temporary database $temp_db"
  temp_db_dropped=true
  created=false
  temp_db_kept=false
else
  temp_db_kept=true
fi

finished_epoch="$(epoch_now)"
finished_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
report_status="passed"
if [ -n "$report_file" ]; then
  write_report || fail "failed to write restore drill report"
fi

echo "restore_drill=passed core_tables=${#required_tables[@]} migrations=$migrations temp_db_dropped=$([ "$keep_temp" = true ] && echo false || echo true)"
if [ -n "$report_file" ]; then
  echo "report=$report_file"
fi
