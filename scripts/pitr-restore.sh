#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Stage a point-in-time recovery (PITR) data directory from a verified base
# backup and the WAL archive. Copies the base backup into a new target
# directory, appends restore/recovery settings to postgresql.auto.conf, and
# creates recovery.signal. It never starts PostgreSQL and never overwrites an
# existing target directory.
#
# Usage:
#   scripts/pitr-restore.sh --base-backup DIR --wal-archive DIR --target-dir DIR
#       [--recovery-target-time TIMESTAMP] [--recovery-target-timeline TIMELINE]
#
# Paths containing spaces, quotes, or shell metacharacters are rejected so the
# generated restore_command is unambiguous. After this script succeeds, start
# the PostgreSQL server against the target directory with matching ownership,
# port, and connection settings, then verify schema/constraints and pair the
# recovery point with matching blob and KMS recovery.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,19p' "$0"
}

base_backup=""
wal_archive=""
target_dir=""
recovery_target_time=""
recovery_target_timeline="latest"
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
    --target-dir)
      [ "$#" -ge 2 ] || { echo "--target-dir requires a value" >&2; exit 2; }
      target_dir="$2"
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

if [ -z "$base_backup" ] || [ -z "$wal_archive" ] || [ -z "$target_dir" ]; then
  echo "--base-backup, --wal-archive, and --target-dir are required" >&2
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
if [ -e "$target_dir" ]; then
  echo "refusing to overwrite existing target directory: $target_dir" >&2
  exit 1
fi
if [[ ! "$wal_archive" =~ ^/[A-Za-z0-9._/-]+$ ]]; then
  echo "--wal-archive must be an absolute path containing only letters, digits, and . _ / -" >&2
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

if ! command -v pg_verifybackup >/dev/null 2>&1; then
  echo "pg_verifybackup not found; it is required to verify the base backup before restore" >&2
  exit 1
fi
pg_verifybackup --ignore=basebackup.json "$base_backup"

parent_dir="$(dirname "$target_dir")"
mkdir -p "$parent_dir"
staging="$(mktemp -d "${target_dir}.tmp.XXXXXX")"
cleanup() {
  if [ -n "${staging:-}" ] && [ -d "$staging" ]; then
    rm -rf "$staging"
  fi
}
trap cleanup EXIT
rmdir "$staging"
cp -a "$base_backup" "$staging"

{
  printf '\n# Runtide PITR recovery settings\n'
  printf "restore_command = 'cp %s/%%f \"%%p\"'\n" "$wal_archive"
  if [ -n "$recovery_target_time" ]; then
    # PostgreSQL's server config parser accepts +00 offset syntax but not the
    # ISO-8601 trailing Z form.
    pg_recovery_target_time="${recovery_target_time%Z}"
    if [[ "$recovery_target_time" == *Z ]]; then
      pg_recovery_target_time="${pg_recovery_target_time}+00"
    fi
    printf "recovery_target_time = '%s'\n" "$pg_recovery_target_time"
  fi
  printf "recovery_target_timeline = '%s'\n" "$recovery_target_timeline"
  printf "recovery_target_action = 'promote'\n"
} >>"$staging/postgresql.auto.conf"

: >"$staging/recovery.signal"

publish_status=0
backup_publish_dir_no_replace "$staging" "$target_dir" || publish_status=$?
if [ "$publish_status" -ne 0 ]; then
  if [ "$publish_status" -eq 10 ]; then
    echo "refusing to overwrite existing target directory: $target_dir" >&2
  else
    echo "failed to publish PITR target directory: $target_dir" >&2
  fi
  exit 1
fi
staging=""
echo "pitr_target=$target_dir"
echo "recovery_target_time=${recovery_target_time:-end-of-archive}"
echo "next_step=start PostgreSQL on $target_dir with matching ownership and configuration"
