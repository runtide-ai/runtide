#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Safely prune expired backup sets, PITR base backups, and restore-drill
# evidence under a backup root. Retention keeps the newest N entries of each
# kind and any entry newer than --keep-days. Only recognized entry names are
# considered, symlinks and paths outside the root are refused, and every
# removed byte is reported.
#
# Usage:
#   scripts/backup-prune.sh [--root DIR]
#       [--keep-sets N] [--keep-basebackups N] [--keep-evidence N]
#       [--keep-days N] [--metrics-dir DIR] [--dry-run]
#
# Environment:
#   MA_BACKUP_ROOT             Backup root when --root is not supplied
#                              (default: /backups).
#   MA_BACKUP_KEEP_SETS        Newest backup sets to keep (default: 14).
#   MA_BACKUP_KEEP_BASEBACKUPS Newest base backups to keep (default: 7).
#   MA_BACKUP_KEEP_EVIDENCE    Newest drill evidence files to keep
#                              (default: 30).
#   MA_BACKUP_KEEP_DAYS        Keep entries newer than this many days
#                              (default: 30; 0 disables age retention).
#   MA_BACKUP_METRICS_DIR      Optional Prometheus textfile metrics directory
#                              when --metrics-dir is not supplied.
#
# Recognized layout under ROOT:
#   sets/runtide-YYYYMMDDTHHMMSSZ/          backup set directory
#   basebackups/runtide-YYYYMMDDTHHMMSSZ/   PITR base backup directory
#   runtide-YYYYMMDDTHHMMSSZ.dump[.enc][.sha256]
#                                           standalone dump (uses --keep-sets)
#   sets|basebackups/runtide-*.tmp.*        stale staging dirs older than 24h
#   sets|basebackups/.*.tmp.*, root/.*.tmp.*, root/.*.verify.*,
#   root/runtide-*.dump*.tmp.*              stale staging older than 24h
#   evidence/(restore-drill|pitr-restore-drill)-YYYYMMDDTHHMMSSZ.json
#
# --dry-run prints would_remove entries and reports would-remove bytes without
# deleting anything. Unrecognized names are left untouched.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,39p' "$0"
}

root="${MA_BACKUP_ROOT:-/backups}"
keep_sets="${MA_BACKUP_KEEP_SETS:-14}"
keep_basebackups="${MA_BACKUP_KEEP_BASEBACKUPS:-7}"
keep_evidence="${MA_BACKUP_KEEP_EVIDENCE:-30}"
keep_days="${MA_BACKUP_KEEP_DAYS:-30}"
metrics_dir="${MA_BACKUP_METRICS_DIR:-}"
dry_run=false
while [ "$#" -gt 0 ]; do
  case "$1" in
    --root)
      [ "$#" -ge 2 ] || { echo "--root requires a value" >&2; exit 2; }
      root="$2"
      shift 2
      ;;
    --keep-sets)
      [ "$#" -ge 2 ] || { echo "--keep-sets requires a value" >&2; exit 2; }
      keep_sets="$2"
      shift 2
      ;;
    --keep-basebackups)
      [ "$#" -ge 2 ] || { echo "--keep-basebackups requires a value" >&2; exit 2; }
      keep_basebackups="$2"
      shift 2
      ;;
    --keep-evidence)
      [ "$#" -ge 2 ] || { echo "--keep-evidence requires a value" >&2; exit 2; }
      keep_evidence="$2"
      shift 2
      ;;
    --keep-days)
      [ "$#" -ge 2 ] || { echo "--keep-days requires a value" >&2; exit 2; }
      keep_days="$2"
      shift 2
      ;;
    --metrics-dir)
      [ "$#" -ge 2 ] || { echo "--metrics-dir requires a value" >&2; exit 2; }
      metrics_dir="$2"
      shift 2
      ;;
    --dry-run)
      dry_run=true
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

if [ -z "$root" ]; then
  echo "--root is required" >&2
  exit 2
fi
for value in "$keep_sets" "$keep_basebackups" "$keep_evidence" "$keep_days"; do
  if [[ ! "$value" =~ ^[0-9]+$ ]]; then
    echo "retention values must be non-negative integers" >&2
    exit 2
  fi
done
if [ "$keep_days" -eq 0 ]; then
  if [ "$keep_sets" -eq 0 ] || [ "$keep_basebackups" -eq 0 ] || \
    [ "$keep_evidence" -eq 0 ]; then
    echo "refusing retention policy with keep-days=0 and a zero keep count; set a positive keep count or --keep-days" >&2
    exit 2
  fi
fi
if [ ! -d "$root" ]; then
  echo "backup root directory not found: $root" >&2
  exit 2
fi

metrics_started="$(backup_now_epoch)"
metrics_path="$root"
metrics_bytes=""
summary_file="$(mktemp "${TMPDIR:-/tmp}/runtide-backup-prune.XXXXXX")"
cleanup() {
  local status=$?
  rm -f "$summary_file"
  backup_metrics_finish "${metrics_dir:-}" "backup-prune" "$status" \
    "$metrics_started" "$(backup_now_epoch)" "prune_root" \
    "${metrics_path:-}" "${metrics_bytes:-}"
  return "$status"
}
trap cleanup EXIT

if ! python3 - "$root" "$keep_sets" "$keep_basebackups" "$keep_evidence" \
  "$keep_days" "$dry_run" "$summary_file" <<'PY'
import datetime
import os
import re
import shutil
import sys
import time

root_arg, keep_sets_raw, keep_base_raw, keep_evidence_raw, keep_days_raw, dry_raw, summary_path = sys.argv[1:8]
keep_sets = int(keep_sets_raw)
keep_base = int(keep_base_raw)
keep_evidence = int(keep_evidence_raw)
keep_days = int(keep_days_raw)
dry_run = dry_raw.lower() == "true"

root_abs = os.path.abspath(root_arg)
if not os.path.isdir(root_abs):
    print(f"backup root directory not found: {root_arg}", file=sys.stderr)
    sys.exit(1)
root_real = os.path.realpath(root_abs)
if root_real == os.sep:
    print("refusing to prune filesystem root", file=sys.stderr)
    sys.exit(1)

name_pattern = re.compile(r"^runtide-(\d{8}T\d{6}Z)$")
archive_pattern = re.compile(r"^runtide-(\d{8}T\d{6}Z)\.tar\.gz\.enc$")
staging_pattern = re.compile(r"^runtide-\d{8}T\d{6}Z\.tmp\.[A-Za-z0-9]+$")
dot_staging_pattern = re.compile(r"^\..+\.(?:tmp|verify)\.[A-Za-z0-9]+$")
evidence_pattern = re.compile(
    r"^(?:restore-drill|pitr-restore-drill)-(\d{8}T\d{6}Z)\.json$"
)
wal_pattern = re.compile(
    r"^(?:[0-9A-F]{24}(?:\.partial)?|[0-9A-F]{8}\.history|"
    r"[0-9A-F]{24}\.[0-9A-F]{8}\.backup)(?:\.enc)?$"
)
dump_pattern = re.compile(r"^runtide-(\d{8}T\d{6}Z)\.dump(?:\.enc)?$")
dump_checksum_pattern = re.compile(
    r"^runtide-(\d{8}T\d{6}Z)\.dump(?:\.enc)?\.sha256$"
)
dump_staging_pattern = re.compile(
    r"^runtide-\d{8}T\d{6}Z\.dump(?:\.enc)?(?:\.sha256)?\.tmp\.[A-Za-z0-9]+$"
)
kind_specs = [
    ("sets", "sets", keep_sets, "dir", name_pattern),
    ("basebackups", "basebackups", keep_base, "dir", name_pattern),
    ("evidence", "evidence", keep_evidence, "file", evidence_pattern),
]

now = time.time()
cutoff = now - keep_days * 86400 if keep_days > 0 else None


def parse_stamp(stamp):
    parsed = datetime.datetime.strptime(stamp, "%Y%m%dT%H%M%SZ")
    return parsed.replace(tzinfo=datetime.timezone.utc).timestamp()


def inside_root(path):
    real = os.path.realpath(path)
    try:
        return os.path.commonpath([root_real, real]) == root_real and real != root_real
    except ValueError:
        return False


def entry_size(path):
    if os.path.islink(path):
        return 0
    if os.path.isfile(path):
        return os.path.getsize(path)
    total = 0
    for current, dirs, files in os.walk(path):
        dirs[:] = [
            name for name in dirs if not os.path.islink(os.path.join(current, name))
        ]
        for name in files:
            candidate = os.path.join(current, name)
            if not os.path.islink(candidate):
                try:
                    total += os.path.getsize(candidate)
                except OSError:
                    pass
    return total


total_removed_entries = 0
total_removed_bytes = 0
total_retained_entries = 0

print(f"prune_root={root_real}")
print(
    f"keep_sets={keep_sets} keep_basebackups={keep_base} "
    f"keep_evidence={keep_evidence} keep_days={keep_days} dry_run={str(dry_run).lower()}"
)

for kind, subdir, keep_count, expected_kind, pattern in kind_specs:
    category_arg = os.path.join(root_abs, subdir)
    if os.path.islink(category_arg):
        print(f"refusing symlinked {kind} directory: {category_arg}", file=sys.stderr)
        sys.exit(1)
    if not os.path.exists(category_arg):
        print(f"kind={kind} retained=0 removed=0 retained_bytes=0 removed_bytes=0")
        continue
    if not os.path.isdir(category_arg):
        print(f"{kind} path is not a directory: {category_arg}", file=sys.stderr)
        sys.exit(1)
    category_real = os.path.realpath(category_arg)
    if not inside_root(category_real) or os.path.dirname(category_real) != root_real:
        print(f"refusing {kind} directory outside backup root: {category_arg}", file=sys.stderr)
        sys.exit(1)

    candidates = []
    stale_staging = []
    for name in os.listdir(category_real):
        match = pattern.fullmatch(name)
        archive_match = (
            archive_pattern.fullmatch(name)
            if kind in ("sets", "basebackups")
            else None
        )
        staging_match = (
            staging_pattern.fullmatch(name)
            if kind in ("sets", "basebackups")
            else None
        )
        dot_staging_match = (
            dot_staging_pattern.fullmatch(name)
            if kind in ("sets", "basebackups")
            else None
        )
        if not match and not archive_match:
            if staging_match or dot_staging_match:
                path = os.path.join(category_real, name)
                if os.path.islink(path):
                    print(
                        f"refusing symlinked backup entry: {path}",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                if (os.path.isdir(path) or os.path.isfile(path)) and inside_root(path):
                    try:
                        mtime = os.path.getmtime(path)
                    except OSError:
                        continue
                    # Active writers finish well under 24h (CronJobs cap at 4h);
                    # reclaim leftovers from killed jobs without racing them.
                    if now - mtime >= 86400:
                        entry_kind = "dir" if os.path.isdir(path) else "file"
                        stale_staging.append((mtime, name, path, entry_kind))
            continue
        path = os.path.join(category_real, name)
        if os.path.islink(path):
            print(f"refusing symlinked backup entry: {path}", file=sys.stderr)
            sys.exit(1)
        companion = None
        if match:
            if expected_kind == "dir":
                if not os.path.isdir(path):
                    continue
                entry_kind = "dir"
            else:
                if not os.path.isfile(path):
                    continue
                entry_kind = "file"
        else:
            if not os.path.isfile(path):
                continue
            entry_kind = "file"
            checksum_path = f"{path}.sha256"
            if os.path.lexists(checksum_path):
                if os.path.islink(checksum_path) or not os.path.isfile(checksum_path):
                    print(
                        f"refusing invalid backup checksum entry: {checksum_path}",
                        file=sys.stderr,
                    )
                    sys.exit(1)
                companion = checksum_path
        if not inside_root(path):
            print(f"refusing backup entry outside backup root: {path}", file=sys.stderr)
            sys.exit(1)
        stamp = (match or archive_match).group(1)
        try:
            created = parse_stamp(stamp)
        except ValueError:
            continue
        candidates.append((created, name, path, entry_kind, companion))
    candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)

    retained = []
    remove = []
    for index, (created, name, path, entry_kind, companion) in enumerate(candidates):
        keep_by_count = index < keep_count
        keep_by_age = cutoff is not None and created >= cutoff
        if keep_by_count or keep_by_age:
            retained.append((name, path, entry_kind, companion))
        else:
            remove.append((created, name, path, entry_kind, companion))

    removed_bytes = 0
    retained_bytes = 0
    for _name, path, _entry_kind, companion in retained:
        retained_bytes += entry_size(path)
        if companion:
            retained_bytes += entry_size(companion)
    for _created, name, path, entry_kind, companion in remove:
        size = entry_size(path) + (entry_size(companion) if companion else 0)
        action = "would_remove" if dry_run else "remove"
        print(f"kind={kind} action={action} entry={name} bytes={size}")
        if not dry_run:
            try:
                if entry_kind == "dir":
                    shutil.rmtree(path)
                else:
                    os.unlink(path)
                if companion:
                    os.unlink(companion)
            except OSError as exc:
                print(f"failed to prune {path}: {exc}", file=sys.stderr)
                sys.exit(1)
        removed_bytes += size
    for _mtime, name, path, entry_kind in stale_staging:
        size = entry_size(path)
        action = "would_remove" if dry_run else "remove"
        print(f"kind={kind} action={action} entry={name} bytes={size}")
        if not dry_run:
            try:
                if entry_kind == "dir":
                    shutil.rmtree(path)
                else:
                    os.unlink(path)
            except OSError as exc:
                print(f"failed to prune {path}: {exc}", file=sys.stderr)
                sys.exit(1)
        removed_bytes += size
    removed_count = len(remove) + len(stale_staging)
    print(
        f"kind={kind} retained={len(retained)} removed={removed_count} "
        f"retained_bytes={retained_bytes} removed_bytes={removed_bytes}"
    )
    total_retained_entries += len(retained)
    total_removed_entries += removed_count
    total_removed_bytes += removed_bytes

# Offsite WAL segments are published directly under the offsite root (with an
# optional .enc suffix). They have no embedded timestamp, so retention is
# mtime-based via --keep-days; a zero keep-days leaves them untouched.
wal_retained = []
wal_remove = []
root_staging = []
dump_candidates = []
for name in os.listdir(root_real):
    if dot_staging_pattern.fullmatch(name) or dump_staging_pattern.fullmatch(name):
        path = os.path.join(root_real, name)
        if os.path.islink(path):
            print(f"refusing symlinked staging entry: {path}", file=sys.stderr)
            sys.exit(1)
        if (os.path.isfile(path) or os.path.isdir(path)) and inside_root(path):
            try:
                mtime = os.path.getmtime(path)
            except OSError:
                continue
            if now - mtime >= 86400:
                entry_kind = "dir" if os.path.isdir(path) else "file"
                root_staging.append((mtime, name, path, entry_kind))
        continue
    dump_match = dump_pattern.fullmatch(name)
    dump_checksum_match = dump_checksum_pattern.fullmatch(name)
    if dump_match:
        path = os.path.join(root_real, name)
        if os.path.islink(path):
            print(f"refusing symlinked dump entry: {path}", file=sys.stderr)
            sys.exit(1)
        if not os.path.isfile(path) or not inside_root(path):
            continue
        stamp = dump_match.group(1)
        try:
            created = parse_stamp(stamp)
        except ValueError:
            continue
        companion = f"{path}.sha256"
        if os.path.lexists(companion):
            if os.path.islink(companion) or not os.path.isfile(companion):
                print(
                    f"refusing invalid dump checksum entry: {companion}",
                    file=sys.stderr,
                )
                sys.exit(1)
            if not inside_root(companion):
                continue
        else:
            companion = None
        dump_candidates.append((created, name, path, companion))
        continue
    if dump_checksum_match:
        main_path = os.path.join(root_real, name[:-7])
        if not os.path.lexists(main_path):
            path = os.path.join(root_real, name)
            if os.path.islink(path):
                print(
                    f"refusing symlinked staging entry: {path}",
                    file=sys.stderr,
                )
                sys.exit(1)
            if os.path.isfile(path) and inside_root(path):
                try:
                    mtime = os.path.getmtime(path)
                except OSError:
                    continue
                if now - mtime >= 86400:
                    root_staging.append((mtime, name, path, "file"))
        continue
    if not wal_pattern.fullmatch(name):
        continue
    path = os.path.join(root_real, name)
    if os.path.islink(path):
        print(f"refusing symlinked WAL entry: {path}", file=sys.stderr)
        sys.exit(1)
    if not os.path.isfile(path) or not inside_root(path):
        continue
    try:
        mtime = os.path.getmtime(path)
    except OSError:
        continue
    if cutoff is not None and mtime < cutoff:
        wal_remove.append((mtime, name, path))
    else:
        wal_retained.append((mtime, name, path))
wal_removed_bytes = 0
wal_retained_bytes = sum(entry_size(path) for _m, _n, path in wal_retained)
for _mtime, name, path in wal_remove:
    size = entry_size(path)
    action = "would_remove" if dry_run else "remove"
    print(f"kind=wal action={action} entry={name} bytes={size}")
    if not dry_run:
        try:
            os.unlink(path)
        except OSError as exc:
            print(f"failed to prune {path}: {exc}", file=sys.stderr)
            sys.exit(1)
    wal_removed_bytes += size
print(
    f"kind=wal retained={len(wal_retained)} removed={len(wal_remove)} "
    f"retained_bytes={wal_retained_bytes} removed_bytes={wal_removed_bytes}"
)
total_retained_entries += len(wal_retained)
total_removed_entries += len(wal_remove)
total_removed_bytes += wal_removed_bytes

dump_candidates.sort(key=lambda item: (item[0], item[1]), reverse=True)
dump_retained = []
dump_remove = []
for index, item in enumerate(dump_candidates):
    created = item[0]
    if index < keep_sets or (cutoff is not None and created >= cutoff):
        dump_retained.append(item)
    else:
        dump_remove.append(item)
dump_retained_bytes = sum(
    entry_size(path) + (entry_size(companion) if companion else 0)
    for _created, _name, path, companion in dump_retained
)
dump_removed_bytes = 0
for _created, name, path, companion in dump_remove:
    size = entry_size(path) + (entry_size(companion) if companion else 0)
    action = "would_remove" if dry_run else "remove"
    print(f"kind=dumps action={action} entry={name} bytes={size}")
    if not dry_run:
        try:
            os.unlink(path)
            if companion:
                os.unlink(companion)
        except OSError as exc:
            print(f"failed to prune {path}: {exc}", file=sys.stderr)
            sys.exit(1)
    dump_removed_bytes += size
print(
    f"kind=dumps retained={len(dump_retained)} removed={len(dump_remove)} "
    f"retained_bytes={dump_retained_bytes} removed_bytes={dump_removed_bytes}"
)
total_retained_entries += len(dump_retained)
total_removed_entries += len(dump_remove)
total_removed_bytes += dump_removed_bytes

staging_removed_bytes = 0
for _mtime, name, path, entry_kind in root_staging:
    size = entry_size(path)
    action = "would_remove" if dry_run else "remove"
    print(f"kind=staging action={action} entry={name} bytes={size}")
    if not dry_run:
        try:
            if entry_kind == "dir":
                shutil.rmtree(path)
            else:
                os.unlink(path)
        except OSError as exc:
            print(f"failed to prune {path}: {exc}", file=sys.stderr)
            sys.exit(1)
    staging_removed_bytes += size
print(
    f"kind=staging retained=0 removed={len(root_staging)} "
    f"retained_bytes=0 removed_bytes={staging_removed_bytes}"
)
total_removed_entries += len(root_staging)
total_removed_bytes += staging_removed_bytes

print(f"retained_entries={total_retained_entries}")
print(f"removed_entries={total_removed_entries}")
print(f"removed_bytes={total_removed_bytes}")
with open(summary_path, "w", encoding="utf-8") as handle:
    handle.write(f"removed_entries={total_removed_entries}\n")
    handle.write(f"removed_bytes={total_removed_bytes}\n")
    handle.write(f"retained_entries={total_retained_entries}\n")
PY
then
  exit 1
fi

removed_entries="$(awk -F= '$1 == "removed_entries" { print $2 }' "$summary_file")"
removed_bytes="$(awk -F= '$1 == "removed_bytes" { print $2 }' "$summary_file")"
metrics_bytes="$removed_bytes"
echo "removed_entries=${removed_entries:-0} removed_bytes=${removed_bytes:-0}"
