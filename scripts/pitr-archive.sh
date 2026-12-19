#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# PostgreSQL archive_command helper for WAL archiving. Copies one completed WAL
# segment or timeline history file into a durable archive directory without
# overwriting a different file and verifies the stored bytes.
#
# Usage:
#   scripts/pitr-archive.sh [--archive-dir DIR] [--offsite-dir DIR]
#       [--encryption-key-file FILE] [--metrics-dir DIR] SOURCE_PATH FILE_NAME
#
# Environment:
#   PG_WAL_ARCHIVE_DIR       Archive directory when --archive-dir is not supplied.
#   MA_BACKUP_OFFSITE_DIR    Optional offsite/object-storage staging directory
#                            when --offsite-dir is not supplied.
#   MA_BACKUP_ENCRYPTION_KEY_FILE
#                            Optional static encryption key file (mode 600) for
#                            the offsite copy (stored as FILE_NAME.enc); requires
#                            an offsite directory and openssl.
#   MA_BACKUP_METRICS_DIR    Optional Prometheus textfile metrics directory when
#                            --metrics-dir is not supplied.
#
# Example postgresql.conf:
#   archive_mode = on
#   archive_command = '/opt/runtide/scripts/pitr-archive.sh --archive-dir /var/lib/postgresql/wal-archive %p %f'
#
# The archive directory must already exist on the intended durable volume.
# Re-archiving an identical segment is idempotent (exit 0); a conflicting
# existing file fails (exit 1) so PostgreSQL retries and never overwrites.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

archive_dir="${PG_WAL_ARCHIVE_DIR:-}"
offsite_dir="${MA_BACKUP_OFFSITE_DIR:-}"
encryption_key_file="${MA_BACKUP_ENCRYPTION_KEY_FILE:-}"
metrics_dir="${MA_BACKUP_METRICS_DIR:-}"
source_path=""
file_name=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --archive-dir)
      [ "$#" -ge 2 ] || { echo "--archive-dir requires a value" >&2; exit 2; }
      archive_dir="$2"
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
      sed -n '2,29p' "$0"
      exit 0
      ;;
    --)
      shift
      break
      ;;
    -*)
      echo "unknown option: $1" >&2
      exit 2
      ;;
    *)
      break
      ;;
  esac
done

tmp_file=""
metrics_started="$(backup_now_epoch)"
metrics_path=""
metrics_bytes=""
cleanup() {
  local status=$?
  if [ -n "${tmp_file:-}" ]; then
    rm -f "$tmp_file"
  fi
  if [ -n "${metrics_started:-}" ]; then
    backup_metrics_finish "${metrics_dir:-}" "pitr-archive" "$status" \
      "$metrics_started" "$(backup_now_epoch)" "wal_segment" \
      "${metrics_path:-}" "${metrics_bytes:-}"
  fi
}
trap cleanup EXIT

if [ "$#" -ne 2 ]; then
  echo "usage: pitr-archive.sh [--archive-dir DIR] [--offsite-dir DIR] [--encryption-key-file FILE] [--metrics-dir DIR] SOURCE_PATH FILE_NAME" >&2
  exit 2
fi
source_path="$1"
file_name="$2"

if [ -z "$archive_dir" ]; then
  echo "archive directory is required: set PG_WAL_ARCHIVE_DIR or pass --archive-dir" >&2
  exit 2
fi
if [ ! -d "$archive_dir" ]; then
  echo "archive directory does not exist: $archive_dir" >&2
  exit 1
fi
if [ ! -f "$source_path" ] || [ ! -s "$source_path" ]; then
  echo "source WAL file not found or empty: $source_path" >&2
  exit 1
fi
if [[ ! "$file_name" =~ ^[0-9A-F]{24}(\.partial)?$ \
  && ! "$file_name" =~ ^[0-9A-F]{8}\.history$ \
  && ! "$file_name" =~ ^[0-9A-F]{24}\.[0-9A-F]{8}\.backup$ ]]; then
  echo "refusing unexpected WAL archive file name: $file_name" >&2
  exit 1
fi
backup_validate_offsite_options "$offsite_dir" "$encryption_key_file" || exit $?

destination="${archive_dir%/}/$file_name"
source_hash="$(pg_sha256_file "$source_path")"
metrics_path="$destination"
metrics_bytes="$(wc -c <"$source_path" | tr -d ' ')"

stage_offsite() {
  local local_file="$1"
  if [ -z "$offsite_dir" ]; then
    return 0
  fi
  backup_publish_offsite_file "$local_file" "$offsite_dir" "$file_name" "$encryption_key_file" >/dev/null
}

if [ -e "$destination" ]; then
  existing_hash="$(pg_sha256_file "$destination")"
  if [ "$existing_hash" = "$source_hash" ]; then
    stage_offsite "$destination" || exit 1
    exit 0
  fi
  echo "refusing to overwrite archived WAL file with different content: $file_name" >&2
  exit 1
fi

tmp_file="$(mktemp "${destination}.tmp.XXXXXX")"

cp "$source_path" "$tmp_file"
tmp_hash="$(pg_sha256_file "$tmp_file")"
if [ "$tmp_hash" != "$source_hash" ]; then
  echo "copied WAL file failed checksum verification: $file_name" >&2
  exit 1
fi

# Flush the copy and directory before publishing the archive name.
python3 - "$tmp_file" "$archive_dir" <<'PY'
import os
import sys

fd = os.open(sys.argv[1], os.O_RDONLY)
try:
    os.fsync(fd)
finally:
    os.close(fd)
try:
    dir_fd = os.open(sys.argv[2], os.O_RDONLY)
except OSError:
    sys.exit(0)
try:
    os.fsync(dir_fd)
except OSError:
    pass
finally:
    os.close(dir_fd)
PY

if [ -e "$destination" ]; then
  existing_hash="$(pg_sha256_file "$destination")"
  if [ "$existing_hash" != "$source_hash" ]; then
    echo "refusing to overwrite archived WAL file with different content: $file_name" >&2
    exit 1
  fi
  rm -f "$tmp_file"
  exit 0
fi

# Publish without replacing an existing destination. A hard link is atomic;
# filesystems without hard links fall back to exclusive create + fsync.
publish_status=0
python3 - "$tmp_file" "$destination" "$archive_dir" <<'PY' || publish_status=$?
import os
import shutil
import sys

tmp, destination, archive_dir = sys.argv[1:4]
try:
    os.link(tmp, destination)
except FileExistsError:
    sys.exit(10)
except OSError:
    staged = f"{destination}.tmp.{os.getpid()}"
    try:
        fd = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as out, open(tmp, "rb") as src:
            shutil.copyfileobj(src, out)
            out.flush()
            os.fsync(out.fileno())
        if os.path.lexists(destination):
            sys.exit(10)
        os.replace(staged, destination)
    except FileExistsError:
        sys.exit(10)
    finally:
        try:
            os.unlink(staged)
        except OSError:
            pass
try:
    dir_fd = os.open(archive_dir, os.O_RDONLY)
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)
except OSError:
    pass
PY
if [ "$publish_status" -eq 0 ]; then
  rm -f "$tmp_file"
  tmp_file=""
  stage_offsite "$destination" || exit 1
  exit 0
fi
if [ "$publish_status" -eq 10 ]; then
  existing_hash="$(pg_sha256_file "$destination")"
  if [ "$existing_hash" = "$source_hash" ]; then
    rm -f "$tmp_file"
    tmp_file=""
    stage_offsite "$destination" || exit 1
    exit 0
  fi
  echo "refusing to overwrite archived WAL file with different content: $file_name" >&2
  exit 1
fi
echo "failed to publish archived WAL file: $file_name" >&2
exit 1
