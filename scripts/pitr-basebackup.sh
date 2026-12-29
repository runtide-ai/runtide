#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Create a PostgreSQL base backup for point-in-time recovery (PITR) in plain
# format, verify it with pg_verifybackup, and write a basebackup.json metadata
# file with commit and KMS reference (never key material).
#
# Usage:
#   scripts/pitr-basebackup.sh --output-dir DIR --kms-reference REF
#       [--url DATABASE_URL] [--commit SHA]
#       [--offsite-dir DIR] [--encryption-key-file FILE] [--metrics-dir DIR]
#
# Environment:
#   MA_DATABASE_URL   Replication-capable database URL when --url is absent.
#   RUNTIDE_COMMIT    Commit identity used when --commit is not supplied
#                     (baked into the backup job image).
#   MA_BACKUP_OFFSITE_DIR
#                     Optional mounted offsite/object-storage staging directory
#                     when --offsite-dir is not supplied.
#   MA_BACKUP_ENCRYPTION_KEY_FILE
#                     Optional static encryption key file (mode 600) for the
#                     offsite copy; requires an offsite directory and openssl.
#                     The offsite copy is stored as an encrypted tar.gz archive
#                     with a sibling .sha256 checksum.
#   MA_BACKUP_METRICS_DIR
#                     Optional Prometheus textfile metrics directory when
#                     --metrics-dir is not supplied.
#
# Local pg_basebackup and pg_verifybackup are required (same major version as
# the source server). The output directory must not exist. The source server
# must have WAL archiving configured separately (see
# deploy/backup/postgresql-pitr.conf). The URL is never printed.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,32p' "$0"
}

url="${MA_DATABASE_URL:-}"
output_dir=""
kms_reference=""
commit=""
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
    --output-dir)
      [ "$#" -ge 2 ] || { echo "--output-dir requires a value" >&2; exit 2; }
      output_dir="$2"
      shift 2
      ;;
    --kms-reference)
      [ "$#" -ge 2 ] || { echo "--kms-reference requires a value" >&2; exit 2; }
      kms_reference="$2"
      shift 2
      ;;
    --commit)
      [ "$#" -ge 2 ] || { echo "--commit requires a value" >&2; exit 2; }
      commit="$2"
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
    *)
      echo "unknown option: $1" >&2
      exit 2
      ;;
  esac
done

staging=""
metrics_started=""
metrics_path=""
metrics_bytes=""
cleanup() {
  local status=$?
  if [ -n "${staging:-}" ] && [ -d "$staging" ]; then
    rm -rf "$staging"
  fi
  if [ -n "${metrics_started:-}" ]; then
    backup_metrics_finish "${metrics_dir:-}" "pitr-basebackup" "$status" \
      "$metrics_started" "$(backup_now_epoch)" "basebackup" \
      "${metrics_path:-}" "${metrics_bytes:-}"
  fi
}
trap cleanup EXIT
metrics_started="$(backup_now_epoch)"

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
if [ -z "$output_dir" ]; then
  echo "--output-dir is required" >&2
  exit 2
fi
if [ -e "$output_dir" ]; then
  echo "refusing to overwrite existing base backup: $output_dir" >&2
  exit 1
fi
if [ -z "$kms_reference" ]; then
  echo "--kms-reference is required (a key reference, never key material)" >&2
  exit 2
fi
kms_ref_pattern='^[A-Za-z0-9._:/@-]+$'
if [[ ! "$kms_reference" =~ $kms_ref_pattern ]] || [ "${#kms_reference}" -gt 256 ]; then
  echo "--kms-reference may contain only letters, digits, and . _ : / @ - (no key material)" >&2
  exit 2
fi
# Resolution order: --commit, then RUNTIDE_COMMIT baked into the job image,
# then repository metadata via git.
if [ -z "$commit" ]; then
  commit="${RUNTIDE_COMMIT:-}"
fi
if [ -z "$commit" ]; then
  if command -v git >/dev/null 2>&1; then
    commit="$(git -C "$script_dir/.." rev-parse HEAD 2>/dev/null || true)"
  fi
fi
if [ -z "$commit" ]; then
  echo "--commit is required when the repository commit cannot be detected" >&2
  exit 2
fi
if [[ ! "$commit" =~ ^[0-9a-fA-F]{7,64}$ ]]; then
  echo "--commit must be a hexadecimal git commit identifier" >&2
  exit 2
fi
backup_validate_offsite_options "$offsite_dir" "$encryption_key_file" || exit $?

if ! command -v pg_basebackup >/dev/null 2>&1; then
  echo "pg_basebackup not found; run on a host or job image with PostgreSQL client tools" >&2
  exit 1
fi
if ! command -v pg_verifybackup >/dev/null 2>&1; then
  echo "pg_verifybackup not found; it is required to verify the base backup manifest" >&2
  exit 1
fi

pg_load_url_env "$url"

parent_dir="$(dirname "$output_dir")"
mkdir -p "$parent_dir"
staging="$(mktemp -d "${output_dir}.tmp.XXXXXX")"

label="runtide-$(date -u +%Y%m%dT%H%M%SZ)"
pg_basebackup \
  --pgdata "$staging" \
  --format=plain \
  --wal-method=stream \
  --checkpoint=fast \
  --manifest-checksums=SHA256 \
  --label "$label" \
  --no-password

if [ ! -f "$staging/backup_manifest" ]; then
  echo "pg_basebackup did not produce backup_manifest" >&2
  exit 1
fi
pg_verifybackup "$staging"

manifest_sha="$(pg_sha256_file "$staging/backup_manifest")"
created_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
BS_CREATED_AT="$created_at" \
BS_COMMIT="$commit" \
BS_KMS_REFERENCE="$kms_reference" \
BS_LABEL="$label" \
BS_MANIFEST_SHA="$manifest_sha" \
python3 - "$staging/basebackup.json" <<'PY'
import json
import os
import sys

manifest = {
    "format": "runtide.pitr-basebackup.v1",
    "created_at": os.environ["BS_CREATED_AT"],
    "commit": os.environ["BS_COMMIT"],
    "label": os.environ["BS_LABEL"],
    "backup_manifest_sha256": os.environ["BS_MANIFEST_SHA"],
    "kms": {
        "reference": os.environ["BS_KMS_REFERENCE"],
        "material_included": False,
    },
    "pitr": {
        "requires_wal_archive": True,
        "notes": (
            "Base backup only. Point-in-time recovery also needs the archived WAL range from before "
            "backup start through the chosen recovery target, plus matching blob and KMS recovery."
        ),
    },
}
with open(sys.argv[1], "w", encoding="utf-8") as handle:
    json.dump(manifest, handle, indent=2, sort_keys=True)
    handle.write("\n")
PY

publish_status=0
backup_publish_dir_no_replace "$staging" "$output_dir" || publish_status=$?
if [ "$publish_status" -ne 0 ]; then
  if [ "$publish_status" -eq 10 ]; then
    echo "refusing to overwrite existing base backup: $output_dir" >&2
  else
    echo "failed to publish base backup: $output_dir" >&2
  fi
  exit 1
fi
staging=""
metrics_path="$output_dir"
metrics_bytes="$(backup_path_size_bytes "$output_dir")"

offsite_dest=""
offsite_encrypted=false
if [ -n "$offsite_dir" ]; then
  if [ -n "$encryption_key_file" ]; then
    offsite_dest="$(backup_publish_offsite_archive basebackups "$output_dir" "$offsite_dir" "$encryption_key_file")" || exit 1
    if ! backup_verify_published_checksum "$offsite_dest" "${offsite_dest}.sha256"; then
      rm -f "$offsite_dest" "${offsite_dest}.sha256"
      echo "offsite encrypted base backup verification failed: $offsite_dest" >&2
      exit 1
    fi
    offsite_encrypted=true
  else
    offsite_dest="$(backup_publish_offsite_dir basebackups "$output_dir" "$offsite_dir")" || exit 1
    if ! pg_verifybackup --ignore=basebackup.json "$offsite_dest"; then
      rm -rf "$offsite_dest"
      echo "offsite base backup verification failed: $offsite_dest" >&2
      exit 1
    fi
  fi
fi

echo "basebackup=$output_dir"
echo "manifest_sha256=$manifest_sha"
echo "commit=$commit"
if [ -n "$offsite_dest" ]; then
  echo "offsite=$offsite_dest"
  echo "offsite_encrypted=$offsite_encrypted"
fi
