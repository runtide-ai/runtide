#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Create a complete, self-describing backup set containing a PostgreSQL
# custom-format dump, its checksum, blob content (or an explicit external blob
# reference), schema/migration metadata, commit identity, and a KMS key
# reference (never key material).
#
# Usage:
#   scripts/backup-set.sh --output-dir DIR --kms-reference REF
#       (--blob-dir DIR | --blobs-archive FILE | --blobs-reference REF)
#       [--url DATABASE_URL] [--commit SHA]
#       [--blobs-archive-max-age-minutes N]
#       [--offsite-dir DIR] [--encryption-key-file FILE] [--metrics-dir DIR]
#
# Environment:
#   MA_DATABASE_URL       Source database URL when --url is not supplied.
#   MA_BLOB_DIR           Local blob directory when --blob-dir is not supplied.
#   MA_BACKUP_BLOB_EXPORT_MAX_AGE_MINUTES
#                         Maximum age in minutes of the --blobs-archive source
#                         file when --blobs-archive-max-age-minutes is not
#                         supplied; stale exports fail closed.
#   PG_DOCKER_CONTAINER   Optional Docker container used with `docker exec`
#                         when local pg_dump/psql are unavailable.
#   RUNTIDE_COMMIT        Commit identity used when --commit is not supplied
#                         (baked into the backup job image).
#   MA_BACKUP_OFFSITE_DIR Optional mounted offsite/object-storage staging
#                         directory when --offsite-dir is not supplied.
#   MA_BACKUP_ENCRYPTION_KEY_FILE
#                         Optional static encryption key file (mode 600) for the
#                         offsite copy; requires an offsite directory and
#                         openssl. The offsite copy is stored as an encrypted
#                         tar.gz archive with a sibling .sha256 checksum.
#   MA_BACKUP_METRICS_DIR Optional Prometheus textfile metrics directory when
#                         --metrics-dir is not supplied.
#
# The output directory must not exist. Files are staged in a sibling temporary
# directory and renamed into place only after every file and metadata entry has
# been written. The database URL is never printed or placed in arguments.

set -euo pipefail
umask 077

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/backup-lib.sh
. "$script_dir/backup-lib.sh"

usage() {
  sed -n '2,39p' "$0"
}

url="${MA_DATABASE_URL:-}"
output_dir=""
blob_dir="${MA_BLOB_DIR:-}"
blob_dir_explicit=false
blobs_archive=""
blobs_archive_max_age_minutes="${MA_BACKUP_BLOB_EXPORT_MAX_AGE_MINUTES:-}"
blobs_archive_max_age_explicit=false
blobs_reference=""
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
    --blob-dir)
      [ "$#" -ge 2 ] || { echo "--blob-dir requires a value" >&2; exit 2; }
      blob_dir="$2"
      blob_dir_explicit=true
      shift 2
      ;;
    --blobs-archive)
      [ "$#" -ge 2 ] || { echo "--blobs-archive requires a value" >&2; exit 2; }
      blobs_archive="$2"
      shift 2
      ;;
    --blobs-archive-max-age-minutes)
      [ "$#" -ge 2 ] || { echo "--blobs-archive-max-age-minutes requires a value" >&2; exit 2; }
      blobs_archive_max_age_minutes="$2"
      blobs_archive_max_age_explicit=true
      shift 2
      ;;
    --blobs-reference)
      [ "$#" -ge 2 ] || { echo "--blobs-reference requires a value" >&2; exit 2; }
      blobs_reference="$2"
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
    backup_metrics_finish "${metrics_dir:-}" "backup-set" "$status" \
      "$metrics_started" "$(backup_now_epoch)" "backup_set" \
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
  echo "refusing to overwrite existing backup set: $output_dir" >&2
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

if [ "$blob_dir_explicit" != true ] && { [ -n "$blobs_archive" ] || [ -n "$blobs_reference" ]; }; then
  blob_dir=""
fi
blob_sources=0
[ -n "$blob_dir" ] && blob_sources=$((blob_sources + 1))
[ -n "$blobs_archive" ] && blob_sources=$((blob_sources + 1))
[ -n "$blobs_reference" ] && blob_sources=$((blob_sources + 1))
if [ "$blob_sources" -eq 0 ]; then
  echo "a blob source is required: --blob-dir DIR, --blobs-archive FILE, or --blobs-reference REF" >&2
  exit 2
fi
if [ "$blob_sources" -gt 1 ]; then
  echo "choose exactly one of --blob-dir, --blobs-archive, or --blobs-reference" >&2
  exit 2
fi
blob_ref_pattern='^[A-Za-z0-9._:/@?=&%-]+$'
if [ -n "$blobs_reference" ] && { [[ ! "$blobs_reference" =~ $blob_ref_pattern ]] || [ "${#blobs_reference}" -gt 512 ]; }; then
  echo "--blobs-reference contains unsupported characters" >&2
  exit 2
fi
if [ -n "$blob_dir" ] && [ ! -d "$blob_dir" ]; then
  echo "blob directory not found: $blob_dir" >&2
  exit 2
fi
if [ -n "$blobs_archive" ] && { [ ! -f "$blobs_archive" ] || [ ! -s "$blobs_archive" ]; }; then
  echo "blob archive not found or empty: $blobs_archive" >&2
  exit 2
fi
if [ "$blobs_archive_max_age_explicit" = true ] && [ -z "$blobs_archive" ]; then
  echo "--blobs-archive-max-age-minutes requires --blobs-archive" >&2
  exit 2
fi
if [ -n "$blobs_archive_max_age_minutes" ]; then
  if [[ ! "$blobs_archive_max_age_minutes" =~ ^[1-9][0-9]*$ ]]; then
    echo "blob archive max age must be a positive integer number of minutes" >&2
    exit 2
  fi
fi
if [ -n "$blobs_archive" ] && [ -n "$blobs_archive_max_age_minutes" ]; then
  python3 - "$blobs_archive" "$blobs_archive_max_age_minutes" <<'PY'
import os
import sys
import time

path, raw_limit = sys.argv[1], sys.argv[2]
limit = int(raw_limit) * 60
age = time.time() - os.stat(path).st_mtime
if age > limit:
    print(
        f"blob archive is stale: {path} was last modified {age / 60:.1f} minutes ago "
        f"(max {raw_limit} minutes)",
        file=sys.stderr,
    )
    sys.exit(1)
if age < -300:
    print(f"blob archive modification time is in the future: {path}", file=sys.stderr)
    sys.exit(1)
PY
fi
backup_validate_offsite_options "$offsite_dir" "$encryption_key_file" || exit $?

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

pg_detect_mode psql

parent_dir="$(dirname "$output_dir")"
mkdir -p "$parent_dir"
staging="$(mktemp -d "${output_dir}.tmp.XXXXXX")"

# Database dump and checksum (backup-postgres.sh refuses to overwrite).
MA_DATABASE_URL="$url" MA_BACKUP_OFFSITE_DIR="" MA_BACKUP_ENCRYPTION_KEY_FILE="" \
  MA_BACKUP_METRICS_DIR="" bash "$script_dir/backup-postgres.sh" \
  --output "$staging/runtide.dump" >/dev/null
if [ ! -s "$staging/runtide.dump" ] || [ ! -f "$staging/runtide.dump.sha256" ]; then
  echo "database dump or checksum missing after backup" >&2
  exit 1
fi
database_sha="$(pg_sha256_file "$staging/runtide.dump")"
database_size="$(wc -c <"$staging/runtide.dump" | tr -d ' ')"

# Schema/migration metadata from the live source database.
pg_load_url_env "$url"
schema_file="$staging/schema-migrations.txt"
pg_run_tool psql --no-psqlrc -v ON_ERROR_STOP=1 -qAt -F '|' \
  -c "SELECT version, description, success, encode(checksum, 'hex') FROM _sqlx_migrations ORDER BY version;" \
  >"$schema_file"
migrations_applied="$(awk -F'|' '$3 == "t" { n++ } END { print n + 0 }' "$schema_file")"
failed_migrations="$(awk -F'|' '$3 != "t" { n++ } END { print n + 0 }' "$schema_file")"
latest_migration="$(awk -F'|' '$3 == "t" { if ($1 + 0 > max) max = $1 + 0 } END { print max + 0 }' "$schema_file")"
if [ "$migrations_applied" -eq 0 ]; then
  echo "no successful _sqlx_migrations rows found in source database" >&2
  exit 1
fi
schema_sha="$(pg_sha256_file "$schema_file")"

blob_mode=""
blob_file=""
blob_sha=""
blob_size=""
blob_files=""
blob_content_bytes=""
blob_source_reference=""
blob_exported_at_epoch=""
if [ -n "$blobs_reference" ]; then
  blob_mode="external_reference"
  blob_source_reference="$blobs_reference"
elif [ -n "$blobs_archive" ]; then
  blob_mode="archive"
  blob_exported_at_epoch="$(backup_file_mtime_epoch "$blobs_archive")"
  cp "$blobs_archive" "$staging/blobs.tar"
  blob_file="blobs.tar"
  blob_sha="$(pg_sha256_file "$staging/blobs.tar")"
  blob_size="$(wc -c <"$staging/blobs.tar" | tr -d ' ')"
  printf '%s  %s\n' "$blob_sha" "$blob_file" >"$staging/blobs.tar.sha256"
else
  blob_mode="local_directory"
  blob_file="blobs.tar"
  tar -C "$blob_dir" -cf "$staging/blobs.tar" .
  blob_sha="$(pg_sha256_file "$staging/blobs.tar")"
  blob_size="$(wc -c <"$staging/blobs.tar" | tr -d ' ')"
  printf '%s  %s\n' "$blob_sha" "$blob_file" >"$staging/blobs.tar.sha256"
  read -r blob_files blob_content_bytes < <(python3 - "$blob_dir" <<'PY'
import os, sys
files = 0
total = 0
for root, _dirs, names in os.walk(sys.argv[1]):
    for name in names:
        path = os.path.join(root, name)
        if os.path.isfile(path) and not os.path.islink(path):
            files += 1
            total += os.path.getsize(path)
print(files, total)
PY
)
fi

created_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
if [ -n "$encryption_key_file" ]; then
  encryption_enabled=true
else
  encryption_enabled=false
fi
BS_FORMAT="runtide.backup-set.v1" \
BS_CREATED_AT="$created_at" \
BS_COMMIT="$commit" \
BS_KMS_REFERENCE="$kms_reference" \
BS_DATABASE_FILE="runtide.dump" \
BS_DATABASE_SHA="$database_sha" \
BS_DATABASE_SIZE="$database_size" \
BS_SCHEMA_MIGRATIONS="$migrations_applied" \
BS_SCHEMA_FAILED="$failed_migrations" \
BS_SCHEMA_LATEST="$latest_migration" \
BS_SCHEMA_SHA="$schema_sha" \
BS_BLOB_MODE="$blob_mode" \
BS_BLOB_FILE="$blob_file" \
BS_BLOB_SHA="$blob_sha" \
BS_BLOB_SIZE="$blob_size" \
BS_BLOB_FILES="$blob_files" \
BS_BLOB_CONTENT_BYTES="$blob_content_bytes" \
BS_BLOB_REFERENCE="$blob_source_reference" \
BS_BLOB_EXPORTED_AT_EPOCH="$blob_exported_at_epoch" \
BS_ENCRYPTION_ENABLED="$encryption_enabled" \
BS_ENCRYPTION_ITERATIONS="$BACKUP_KDF_ITERATIONS" \
python3 - "$staging/manifest.json" <<'PY'
import json, os, sys

def optional_int(name):
    value = os.environ.get(name, "")
    return int(value) if value != "" else None

encryption = None
if os.environ["BS_ENCRYPTION_ENABLED"] == "true":
    encryption = {
        "offsite_archive": True,
        "cipher": "aes-256-cbc",
        "kdf": "pbkdf2-hmac-sha256",
        "iterations": int(os.environ["BS_ENCRYPTION_ITERATIONS"]),
    }

manifest = {
    "format": os.environ["BS_FORMAT"],
    "created_at": os.environ["BS_CREATED_AT"],
    "commit": os.environ["BS_COMMIT"],
    "schema": {
        "migrations_applied": int(os.environ["BS_SCHEMA_MIGRATIONS"]),
        "failed_migrations": int(os.environ["BS_SCHEMA_FAILED"]),
        "latest_migration_version": int(os.environ["BS_SCHEMA_LATEST"]),
        "migration_checksum_sha256": os.environ["BS_SCHEMA_SHA"],
    },
    "database": {
        "file": os.environ["BS_DATABASE_FILE"],
        "sha256": os.environ["BS_DATABASE_SHA"],
        "checksum_file": os.environ["BS_DATABASE_FILE"] + ".sha256",
        "size_bytes": int(os.environ["BS_DATABASE_SIZE"]),
    },
    "blobs": {
        "mode": os.environ["BS_BLOB_MODE"],
        "file": os.environ["BS_BLOB_FILE"] or None,
        "sha256": os.environ["BS_BLOB_SHA"] or None,
        "checksum_file": (os.environ["BS_BLOB_FILE"] + ".sha256") if os.environ["BS_BLOB_FILE"] else None,
        "size_bytes": optional_int("BS_BLOB_SIZE"),
        "files": optional_int("BS_BLOB_FILES"),
        "content_bytes": optional_int("BS_BLOB_CONTENT_BYTES"),
        "reference": os.environ["BS_BLOB_REFERENCE"] or None,
        "content_included": os.environ["BS_BLOB_MODE"] != "external_reference",
        "exported_at_epoch": optional_int("BS_BLOB_EXPORTED_AT_EPOCH"),
    },
    "kms": {
        "reference": os.environ["BS_KMS_REFERENCE"],
        "material_included": False,
    },
    "encryption": encryption,
    "notes": [
        "KMS key material is never stored in a backup set; restore the referenced key configuration separately before serving.",
        "Deletion tombstones contained in the dump are replayed by restore-postgres.sh; post-snapshot deletions require PITR or an operator tombstone ledger.",
    ],
}
with open(sys.argv[1], "w", encoding="utf-8") as handle:
    json.dump(manifest, handle, indent=2, sort_keys=True)
    handle.write("\n")
PY

publish_status=0
backup_publish_dir_no_replace "$staging" "$output_dir" || publish_status=$?
if [ "$publish_status" -ne 0 ]; then
  if [ "$publish_status" -eq 10 ]; then
    echo "refusing to overwrite existing backup set: $output_dir" >&2
  else
    echo "failed to publish backup set: $output_dir" >&2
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
    offsite_dest="$(backup_publish_offsite_archive sets "$output_dir" "$offsite_dir" "$encryption_key_file")" || exit 1
    if ! backup_verify_published_checksum "$offsite_dest" "${offsite_dest}.sha256"; then
      rm -f "$offsite_dest" "${offsite_dest}.sha256"
      echo "offsite encrypted backup set verification failed: $offsite_dest" >&2
      exit 1
    fi
    offsite_encrypted=true
  else
    offsite_dest="$(backup_publish_offsite_dir sets "$output_dir" "$offsite_dir")" || exit 1
    if ! bash "$script_dir/verify-backup-set.sh" --backup-set "$offsite_dest" >/dev/null; then
      rm -rf "$offsite_dest"
      echo "offsite backup set verification failed: $offsite_dest" >&2
      exit 1
    fi
  fi
fi

echo "backup_set=$output_dir"
echo "manifest=${output_dir}/manifest.json"
echo "commit=$commit"
echo "sha256=$database_sha"
echo "migrations=$migrations_applied"
echo "blob_mode=$blob_mode"
if [ -n "$offsite_dest" ]; then
  echo "offsite=$offsite_dest"
  echo "offsite_encrypted=$offsite_encrypted"
fi
