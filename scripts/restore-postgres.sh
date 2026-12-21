#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Restore a custom-format Runtide PostgreSQL backup into an explicit target
# database, verify its checksum, and replay deletion tombstones.
#
# Usage:
#   scripts/restore-postgres.sh --backup FILE --target-url URL
#       [--checksum FILE] [--skip-checksum] [--clean]
#       [--skip-tombstone-replay] [--source-url URL]
#
# Environment:
#   TARGET_DATABASE_URL   Target database URL when --target-url is not supplied.
#   MA_DATABASE_URL       Source database URL used for accidental-overwrite
#                         protection when --source-url is not supplied.
#   PG_DOCKER_CONTAINER   Optional Docker container used with `docker exec`
#                         when local PostgreSQL tools are unavailable.
#
# This script never drops a database. It refuses targets that match the source
# database URL or PostgreSQL administrative databases, and requires an empty
# target unless --clean is passed (which drops objects inside the target only).

set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,21p' "$0"
}

backup=""
target_url="${TARGET_DATABASE_URL:-}"
source_url="${MA_DATABASE_URL:-}"
checksum_file=""
skip_checksum=false
clean=false
skip_tombstone_replay=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --backup)
      [ "$#" -ge 2 ] || { echo "--backup requires a value" >&2; exit 2; }
      backup="$2"
      shift 2
      ;;
    --target-url)
      [ "$#" -ge 2 ] || { echo "--target-url requires a value" >&2; exit 2; }
      target_url="$2"
      shift 2
      ;;
    --source-url)
      [ "$#" -ge 2 ] || { echo "--source-url requires a value" >&2; exit 2; }
      source_url="$2"
      shift 2
      ;;
    --checksum)
      [ "$#" -ge 2 ] || { echo "--checksum requires a value" >&2; exit 2; }
      checksum_file="$2"
      shift 2
      ;;
    --skip-checksum)
      skip_checksum=true
      shift
      ;;
    --clean)
      clean=true
      shift
      ;;
    --skip-tombstone-replay)
      skip_tombstone_replay=true
      shift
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

if [ -z "$backup" ]; then
  echo "--backup is required" >&2
  exit 2
fi
if [ ! -f "$backup" ] || [ ! -s "$backup" ]; then
  echo "backup file not found or empty: $backup" >&2
  exit 2
fi
if [ -z "$target_url" ]; then
  echo "target database URL is required: set TARGET_DATABASE_URL or pass --target-url" >&2
  exit 2
fi
case "$target_url" in
  postgres://*|postgresql://*) ;;
  *)
    echo "target URL must start with postgres:// or postgresql://" >&2
    exit 2
    ;;
esac

canonical_target() {
  printf '%s' "$1" | python3 -c '
import socket, sys, urllib.parse
try:
    u = urllib.parse.urlsplit(sys.stdin.read())
    host = (u.hostname or "").lower()
    port = u.port or 5432
except ValueError as exc:
    print(f"invalid database URL: {exc}", file=sys.stderr)
    sys.exit(2)
if not host:
    print("database URL is missing a host", file=sys.stderr)
    sys.exit(2)
if host in ("localhost", "::1"):
    host = "127.0.0.1"
try:
    addrs = sorted({info[4][0] for info in socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)})
except OSError as exc:
    print(f"cannot resolve database host: {exc}", file=sys.stderr)
    sys.exit(2)
db = urllib.parse.unquote(u.path.lstrip("/").split("/")[0])
print(",".join(addrs) + "/" + str(port) + "/" + db)
'
}

target_database_name() {
  printf '%s' "$1" | python3 -c '
import sys, urllib.parse
try:
    u = urllib.parse.urlsplit(sys.stdin.read())
except ValueError as exc:
    print(f"invalid database URL: {exc}", file=sys.stderr)
    sys.exit(2)
print(urllib.parse.unquote(u.path.lstrip("/").split("/")[0]))
'
}

if ! target_db="$(target_database_name "$target_url")"; then
  echo "invalid target database URL" >&2
  exit 2
fi
case "$target_db" in
  ""|postgres|template0|template1)
    echo "refusing restore into administrative or empty database target: ${target_db:-<empty>}" >&2
    exit 1
    ;;
esac
if [ -n "$source_url" ]; then
  if ! source_target="$(canonical_target "$source_url")"; then
    echo "cannot verify the source database identity; refusing restore" >&2
    exit 1
  fi
  if ! restore_target="$(canonical_target "$target_url")"; then
    echo "cannot verify the target database identity; refusing restore" >&2
    exit 1
  fi
  if [ "$source_target" = "$restore_target" ]; then
    echo "refusing to restore over the source database ($target_db)" >&2
    exit 1
  fi
fi

if [ "$skip_checksum" != true ]; then
  if [ -z "$checksum_file" ]; then
    checksum_file="${backup}.sha256"
  fi
  if [ ! -f "$checksum_file" ]; then
    echo "checksum file not found: $checksum_file (pass --checksum FILE or --skip-checksum)" >&2
    exit 1
  fi
  expected="$(awk 'NF >= 1 {print $1; exit}' "$checksum_file" | tr 'A-F' 'a-f')"
  actual="$(pg_sha256_file "$backup" | tr 'A-F' 'a-f')"
  if [ -z "$expected" ] || [ "$expected" != "$actual" ]; then
    echo "checksum mismatch for $backup (expected ${expected:-<empty>}, got $actual)" >&2
    exit 1
  fi
fi

pg_detect_mode pg_restore psql

# Load the target connection through libpq environment variables so the
# password never appears in process arguments.
pg_load_url_env "$target_url"

run_pg_restore() {
  pg_run_tool pg_restore "$@"
}

run_psql() {
  pg_run_tool psql "$@"
}

table_count="$(run_psql --no-psqlrc -v ON_ERROR_STOP=1 -qAt \
  -c "SELECT count(*) FROM pg_tables WHERE schemaname NOT IN ('pg_catalog', 'information_schema');" 2>/dev/null || true)"
case "$table_count" in
  ''|*[!0-9]*)
    echo "target database is unreachable or not a valid PostgreSQL database" >&2
    exit 1
    ;;
esac
if [ "$table_count" -gt 0 ] && [ "$clean" != true ]; then
  echo "refusing to restore into non-empty target database $target_db (pass --clean to replace objects in the target)" >&2
  exit 1
fi

if [ "$clean" = true ]; then
  run_pg_restore --no-owner --no-privileges --clean --if-exists --exit-on-error \
    --dbname "$target_db" <"$backup"
else
  run_pg_restore --no-owner --no-privileges --exit-on-error \
    --dbname "$target_db" <"$backup"
fi

if [ "$skip_tombstone_replay" != true ]; then
  run_psql --no-psqlrc -v ON_ERROR_STOP=1 -q <<'SQL'
DO $$
DECLARE
    workspace record;
BEGIN
    FOR workspace IN SELECT id FROM workspaces ORDER BY id LOOP
        PERFORM set_config('app.workspace_id', workspace.id, true);
        DELETE FROM sessions AS s
        USING deletion_tombstones AS t
        WHERE t.workspace_id = workspace.id
          AND t.resource_type = 'session'
          AND t.workspace_id = s.workspace_id
          AND t.resource_id = s.id;
        DELETE FROM session_events AS e
        USING deletion_tombstones AS t
        WHERE t.workspace_id = workspace.id
          AND t.resource_type = 'session_events'
          AND t.workspace_id = e.workspace_id
          AND t.resource_id = e.session_id;
        DELETE FROM event_outbox AS o
        USING deletion_tombstones AS t
        WHERE t.workspace_id = workspace.id
          AND t.resource_type IN ('session', 'session_events')
          AND t.workspace_id = o.workspace_id
          AND t.resource_id = o.session_id;
        IF to_regclass('session_deleted_events') IS NOT NULL THEN
            DELETE FROM session_deleted_events AS d
            USING deletion_tombstones AS t
            WHERE t.workspace_id = workspace.id
              AND t.resource_type IN ('session', 'session_events')
              AND t.workspace_id = d.workspace_id
              AND t.resource_id = d.session_id;
        END IF;
        UPDATE deletion_tombstones AS t
        SET status = 'completed',
            completed_at = COALESCE(t.completed_at, now()),
            last_error = NULL
        WHERE t.workspace_id = workspace.id
          AND t.resource_type IN ('session', 'session_events')
          AND t.status <> 'completed';
    END LOOP;
END $$;
SQL
fi

echo "restored=true target_database=$target_db backup=$(basename "$backup") tombstones_replayed=$([ "$skip_tombstone_replay" = true ] && echo false || echo true)"
