#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Fixture tests for scripts/backup-prune.sh WAL directory discovery, WAL
# retention floor, dry-run, and policy validation. Uses only temporary local
# directories and synthetic timestamps.

set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
prune="$repo_root/scripts/backup-prune.sh"
tmp="$(mktemp -d "${TMPDIR:-/tmp}/runtide-backup-prune-test.XXXXXX")"
trap 'rm -rf "$tmp"' EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

assert_file() {
  [ -f "$1" ] || fail "expected file to exist: $1"
}

assert_absent() {
  [ ! -e "$1" ] || fail "expected path to be absent: $1"
}

set_mtime() {
  python3 - "$1" "$2" <<'PY'
import os
import sys

os.utime(sys.argv[1], (float(sys.argv[2]), float(sys.argv[2])))
PY
}

stamp_for_epoch() {
  python3 - "$1" <<'PY'
import datetime
import sys

print(
    datetime.datetime.fromtimestamp(
        int(sys.argv[1]), datetime.timezone.utc
    ).strftime("%Y%m%dT%H%M%SZ")
)
PY
}

now="$(python3 -c 'import time; print(int(time.time()))')"
base_epoch=$((now - 40 * 86400))
base_stamp="$(stamp_for_epoch "$base_epoch")"
old_epoch=$((now - 50 * 86400))
protected_epoch=$((now - 45 * 86400))
recent_epoch=$((now - 3600))

# Case 1: default ROOT/wal-archive, manifest LSN floor, dry-run safety.
root="$tmp/backups"
base="$root/basebackups/runtide-$base_stamp"
mkdir -p "$base" "$root/sets/runtide-$base_stamp" "$root/wal-archive"
cat > "$base/backup_manifest" <<'JSON'
{
  "PostgreSQL-Backup-Manifest-Version": 1,
  "WAL-Ranges": [
    {"Timeline": 1, "Start-LSN": "0/5000000", "End-LSN": "0/5000100"}
  ]
}
JSON
stale_wal="$root/wal-archive/000000010000000000000002"
floor_wal="$root/wal-archive/000000010000000000000005"
recent_wal="$root/wal-archive/000000010000000000000007"
printf 'stale\n' > "$stale_wal"
printf 'floor\n' > "$floor_wal"
printf 'recent\n' > "$recent_wal"
set_mtime "$stale_wal" "$old_epoch"
set_mtime "$floor_wal" "$protected_epoch"
set_mtime "$recent_wal" "$recent_epoch"

dry_out="$("$prune" --root "$root" --keep-sets 1 \
  --keep-basebackups 1 --keep-evidence 1 --keep-days 30 --dry-run)"
printf '%s\n' "$dry_out" | grep -Fq 'kind=wal action=would_remove entry=000000010000000000000002' ||
  fail "dry-run did not report the stale WAL segment for removal"
if printf '%s\n' "$dry_out" | grep -Fq 'would_remove entry=000000010000000000000005'; then
  fail "dry-run attempted to remove WAL protected by the base backup manifest"
fi
assert_file "$stale_wal"
assert_file "$floor_wal"
assert_file "$recent_wal"

run_out="$("$prune" --root "$root" --keep-sets 1 \
  --keep-basebackups 1 --keep-evidence 1 --keep-days 30)"
printf '%s\n' "$run_out" | grep -Fq 'kind=wal action=remove entry=000000010000000000000002' ||
  fail "stale WAL segment removal was not reported"
printf '%s\n' "$run_out" | grep -Fq 'kind=wal retained=2 removed=1' ||
  fail "unexpected kind=wal summary: $run_out"
assert_absent "$stale_wal"
assert_file "$floor_wal"
assert_file "$recent_wal"

# Case 2: self-inconsistent WAL retention policy is refused.
set +e
policy_out="$("$prune" --root "$root" --keep-days 30 --keep-wal-days 7 2>&1)"
policy_status=$?
set -e
[ "$policy_status" -eq 2 ] ||
  fail "expected exit 2 for keep-wal-days < keep-days, got $policy_status"
printf '%s\n' "$policy_out" | grep -Fq 'cannot cover retained base backups' ||
  fail "missing policy error message: $policy_out"

# Case 3: no WAL directory emits a visible hint.
empty_root="$tmp/empty"
mkdir -p "$empty_root"
hint_out="$("$prune" --root "$empty_root" --keep-sets 1 \
  --keep-basebackups 1 --keep-evidence 1 --keep-days 30)"
printf '%s\n' "$hint_out" | grep -Fq 'kind=wal status=no_wal_at_root' ||
  fail "missing no-WAL hint: $hint_out"
printf '%s\n' "$hint_out" | grep -Fq 'hint="set --wal-dir or MA_BACKUP_WAL_DIR"' ||
  fail "missing no-WAL hint text: $hint_out"

# Case 4: explicit MA_BACKUP_WAL_DIR and --wal-dir override discovery.
custom_root="$tmp/custom"
mkdir -p "$custom_root/archive-wal"
custom_stale="$custom_root/archive-wal/000000010000000000000002"
custom_recent="$custom_root/archive-wal/000000010000000000000003"
printf 'stale\n' > "$custom_stale"
printf 'recent\n' > "$custom_recent"
set_mtime "$custom_stale" "$old_epoch"
set_mtime "$custom_recent" "$recent_epoch"
MA_BACKUP_WAL_DIR="$custom_root/archive-wal" "$prune" --root "$custom_root" \
  --keep-sets 1 --keep-basebackups 0 --keep-evidence 1 --keep-days 30 \
  --keep-wal-days 30 >/dev/null
assert_absent "$custom_stale"
assert_file "$custom_recent"

flag_root="$tmp/flag"
mkdir -p "$flag_root/custom-wal"
flag_stale="$flag_root/custom-wal/000000010000000000000002"
printf 'stale\n' > "$flag_stale"
set_mtime "$flag_stale" "$old_epoch"
flag_out="$("$prune" --root "$flag_root" \
  --wal-dir "$flag_root/custom-wal" --keep-basebackups 0 --keep-days 30 \
  --dry-run)"
printf '%s\n' "$flag_out" | grep -Fq 'kind=wal action=would_remove entry=000000010000000000000002' ||
  fail "--wal-dir did not discover the custom WAL directory"
assert_file "$flag_stale"

# Case 5: retained base-backup timestamp floor when no manifest LSN exists.
fallback_root="$tmp/fallback"
mkdir -p "$fallback_root/basebackups/runtide-$base_stamp" \
  "$fallback_root/wal-archive"
fallback_stale="$fallback_root/wal-archive/000000010000000000000002"
fallback_protected="$fallback_root/wal-archive/000000010000000000000003"
printf 'stale\n' > "$fallback_stale"
printf 'protected\n' > "$fallback_protected"
set_mtime "$fallback_stale" "$old_epoch"
set_mtime "$fallback_protected" $((now - 35 * 86400))
"$prune" --root "$fallback_root" --keep-sets 1 \
  --keep-basebackups 1 --keep-evidence 1 --keep-days 30 >/dev/null
assert_absent "$fallback_stale"
assert_file "$fallback_protected"

echo "backup-prune fixture tests passed"
