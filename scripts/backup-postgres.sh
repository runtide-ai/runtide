#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Back up the Runtide PostgreSQL database in custom format and write a
# SHA-256 checksum next to the dump.
#
# Usage:
#   scripts/backup-postgres.sh [--url DATABASE_URL] [--output FILE]
#       [--offsite-dir DIR] [--encryption-key-file FILE] [--metrics-dir DIR]
#
# Environment:
#   MA_DATABASE_URL       Source database URL when --url is not supplied.
#   BACKUP_DIR            Output directory when --output is not supplied
#                         (default: backups).
#   PG_DOCKER_CONTAINER   Optional Docker container used with `docker exec`
#                         when local pg_dump is unavailable.
#   MA_BACKUP_OFFSITE_DIR Optional mounted offsite/object-storage staging
#                         directory when --offsite-dir is not supplied.
#   MA_BACKUP_ENCRYPTION_KEY_FILE
#                         Optional static encryption key file (mode 600) for the
#                         offsite copy; requires an offsite directory and
#                         openssl. The offsite dump is stored as FILE.enc plus a
#                         sibling .sha256 checksum.
#   MA_BACKUP_METRICS_DIR Optional Prometheus textfile metrics directory when
#                         --metrics-dir is not supplied.
#
# The script never writes to the source database. The dump and checksum are
# created with restrictive permissions; the URL is never printed.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,28p' "$0"
}

url="${MA_DATABASE_URL:-}"
output=""
offsite_dir="${MA_BACKUP_OFFSITE_DIR:-}"
encryption_key_file="${MA_BACKUP_ENCRYPTION_KEY_FILE:-}"
metrics_dir="${MA_BACKUP_METRICS_DIR:-}"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --url)
      [ "$#" -ge 2 ] || { echo "--url requires a value" >&2; exit 2; }
      url="$2"
      shift 2
      ;;
    --output|-o)
      [ "$#" -ge 2 ] || { echo "--output requires a value" >&2; exit 2; }
      output="$2"
      shift 2
      ;;
    --offsite-dir)
      [ "$#" -ge 2 ] || { echo "--offsite-dir requires a value" >&2; exit 2; }
      offsite_dir="$2"
      shift 2
      ;;
    --encryption-key-file)
      [ "$#" -ge 2 ] || { echo "--encryption-key-file requires a value" >&2; exit 2; }
      encryption_key_file="$2"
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
    --)
      shift
      [ "$#" -eq 0 ] || { echo "unexpected positional arguments" >&2; exit 2; }
      break
      ;;
    *)
      echo "unknown option: $1" >&2
      exit 2
      ;;
  esac
done

tmp_file=""
tmp_checksum=""
metrics_started="$(backup_now_epoch)"
metrics_path=""
metrics_bytes=""
cleanup() {
  local status=$?
  if [ -n "${tmp_file:-}" ]; then
    rm -f "$tmp_file"
  fi
  if [ -n "${tmp_checksum:-}" ]; then
    rm -f "$tmp_checksum"
  fi
  if [ -n "${metrics_started:-}" ]; then
    backup_metrics_finish "${metrics_dir:-}" "backup-postgres" "$status" \
      "$metrics_started" "$(backup_now_epoch)" "dump" \
      "${metrics_path:-}" "${metrics_bytes:-}"
  fi
  return "$status"
}
trap cleanup EXIT

if [ -z "$url" ]; then
  echo "database URL is required: set MA_DATABASE_URL or pass --url" >&2
  exit 2
fi
case "$url" in
  postgres://*|postgresql://*) ;;
  *)
    echo "database URL must start with postgres:// or postgresql://" >&2
    exit 2
    ;;
esac

backup_validate_offsite_options "$offsite_dir" "$encryption_key_file" || exit $?

if [ -z "$output" ]; then
  output="${BACKUP_DIR:-backups}/runtide-$(date -u +%Y%m%dT%H%M%SZ).dump"
fi
if [ -e "$output" ]; then
  echo "refusing to overwrite existing backup: $output" >&2
  exit 1
fi
mkdir -p "$(dirname "$output")"

pg_detect_mode pg_dump

# Convert the URL into libpq environment variables so the password never
# appears in process arguments.
pg_load_url_env "$url"

run_pg_dump() {
  pg_run_tool pg_dump "$@"
}

sha256_file() {
  pg_sha256_file "$1"
}

tmp_file="$(mktemp "${output}.tmp.XXXXXX")"
tmp_checksum="$(mktemp "${output}.sha256.tmp.XXXXXX")"

run_pg_dump --format=custom --no-owner --no-privileges >"$tmp_file"
if [ ! -s "$tmp_file" ]; then
  echo "pg_dump produced an empty archive" >&2
  exit 1
fi
backup_fsync_file "$tmp_file" || exit 1
publish_status=0
backup_publish_file_no_replace "$tmp_file" "$output" || publish_status=$?
if [ "$publish_status" -eq 10 ]; then
  echo "refusing to overwrite existing backup: $output" >&2
  exit 1
fi
if [ "$publish_status" -ne 0 ]; then
  echo "failed to publish backup: $output" >&2
  exit 1
fi
rm -f "$tmp_file"
tmp_file=""
hash="$(sha256_file "$output")"
printf '%s  %s\n' "$hash" "$(basename "$output")" >"$tmp_checksum"
backup_fsync_file "$tmp_checksum" || { rm -f "$output"; exit 1; }
publish_status=0
backup_publish_file_no_replace "$tmp_checksum" "${output}.sha256" || publish_status=$?
if [ "$publish_status" -ne 0 ]; then
  rm -f "$output"
  if [ "$publish_status" -eq 10 ]; then
    echo "refusing to overwrite existing backup checksum: ${output}.sha256" >&2
  else
    echo "failed to publish backup checksum: ${output}.sha256" >&2
  fi
  exit 1
fi
rm -f "$tmp_checksum"
tmp_checksum=""
actual="$(sha256_file "$output")"
if [ "$actual" != "$hash" ]; then
  echo "checksum verification failed for $output" >&2
  exit 1
fi

metrics_path="$output"
metrics_bytes="$(backup_path_size_bytes "$output")"

offsite_dest=""
offsite_encrypted=false
if [ -n "$offsite_dir" ]; then
  offsite_dest="$(backup_publish_offsite_file "$output" "$offsite_dir" "$(basename "$output")" "$encryption_key_file")" || exit 1
  if [ -n "$encryption_key_file" ]; then
    offsite_encrypted=true
    offsite_name="$(basename "$offsite_dest")"
    offsite_sha="$(pg_sha256_file "$offsite_dest")"
    offsite_tmp_checksum="$(mktemp "${TMPDIR:-/tmp}/runtide-offsite-checksum.XXXXXX")"
    printf '%s  %s\n' "$offsite_sha" "$offsite_name" >"$offsite_tmp_checksum"
    if ! backup_publish_offsite_file "$offsite_tmp_checksum" "$offsite_dir" "${offsite_name}.sha256" >/dev/null; then
      rm -f "$offsite_tmp_checksum"
      exit 1
    fi
    rm -f "$offsite_tmp_checksum"
  else
    if ! backup_publish_offsite_file "${output}.sha256" "$offsite_dir" "$(basename "${output}.sha256")" >/dev/null; then
      exit 1
    fi
  fi
fi

echo "backup=$output"
echo "checksum=${output}.sha256"
echo "sha256=$hash"
if [ -n "$offsite_dest" ]; then
  echo "offsite=$offsite_dest"
  echo "offsite_encrypted=$offsite_encrypted"
fi
