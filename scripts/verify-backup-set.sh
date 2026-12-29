#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Verify a Runtide backup set manifest and every checksummed artifact it
# references. Optionally validate a restore-drill report against the set.
#
# Usage:
#   scripts/verify-backup-set.sh --backup-set DIR [--drill-report FILE]
#
# The verifier never modifies the backup set. It checks manifest structure,
# required commit/schema/KMS metadata, dump and checksum files, blob content
# hashes when content is included, and (for external blob references) that the
# reference is recorded while reporting blob content as unverified.

set -euo pipefail

usage() {
  sed -n '2,14p' "$0"
}

backup_set=""
drill_report=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --backup-set)
      [ "$#" -ge 2 ] || { echo "--backup-set requires a value" >&2; exit 2; }
      backup_set="$2"
      shift 2
      ;;
    --drill-report)
      [ "$#" -ge 2 ] || { echo "--drill-report requires a value" >&2; exit 2; }
      drill_report="$2"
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

if [ -z "$backup_set" ]; then
  echo "--backup-set is required" >&2
  exit 2
fi
if [ ! -d "$backup_set" ]; then
  echo "backup set directory not found: $backup_set" >&2
  exit 2
fi
if [ -n "$drill_report" ] && [ ! -f "$drill_report" ]; then
  echo "drill report not found: $drill_report" >&2
  exit 2
fi

python3 - "$backup_set" "$drill_report" <<'PY'
import hashlib
import json
import os
import re
import sys
from datetime import datetime, timezone


def fail(message):
    print(f"backup set verification failed: {message}", file=sys.stderr)
    sys.exit(1)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def load_json(path, label):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            value = json.load(handle)
    except (OSError, json.JSONDecodeError) as exc:
        fail(f"{label} is not valid JSON: {exc}")
    if not isinstance(value, dict):
        fail(f"{label} must be a JSON object")
    return value


def require_str(obj, key, label, pattern=None):
    value = obj.get(key)
    if not isinstance(value, str) or not value:
        fail(f"{label}.{key} must be a non-empty string")
    if pattern is not None and not re.fullmatch(pattern, value):
        fail(f"{label}.{key} has an unexpected format")
    return value


def require_int(obj, key, label, minimum=0):
    value = obj.get(key)
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        fail(f"{label}.{key} must be an integer >= {minimum}")
    return value


def safe_member(name, label):
    if not isinstance(name, str) or not name or name in (".", "..") or "/" in name or "\\" in name:
        fail(f"{label} must be a plain file name inside the backup set")
    return name


def check_artifact(set_dir, file_name, expected_sha, expected_size, checksum_file, label):
    file_path = os.path.join(set_dir, file_name)
    if not os.path.isfile(file_path):
        fail(f"{label} file missing: {file_name}")
    size = os.path.getsize(file_path)
    if size != expected_size:
        fail(f"{label} size mismatch for {file_name}: manifest {expected_size}, actual {size}")
    actual_sha = sha256_file(file_path)
    if actual_sha != expected_sha:
        fail(f"{label} sha256 mismatch for {file_name}")
    checksum_path = os.path.join(set_dir, checksum_file)
    if not os.path.isfile(checksum_path):
        fail(f"{label} checksum file missing: {checksum_file}")
    with open(checksum_path, "r", encoding="utf-8") as handle:
        line = handle.readline().strip()
    parts = line.split()
    if not parts or parts[0].lower() != expected_sha.lower():
        fail(f"{label} checksum file does not match manifest sha256 for {file_name}")
    if len(parts) >= 2 and parts[-1].lstrip("*") != file_name:
        fail(f"{label} checksum file names a different file for {file_name}")
    return actual_sha


backup_set = sys.argv[1]
drill_report = sys.argv[2]
manifest_path = os.path.join(backup_set, "manifest.json")
if not os.path.isfile(manifest_path):
    fail("manifest.json is missing")
manifest = load_json(manifest_path, "manifest")

if manifest.get("format") != "runtide.backup-set.v1":
    fail("manifest.format must be runtide.backup-set.v1")
require_str(manifest, "created_at", "manifest", r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z")
try:
    created_epoch = (
        datetime.strptime(manifest["created_at"], "%Y-%m-%dT%H:%M:%SZ")
        .replace(tzinfo=timezone.utc)
        .timestamp()
    )
except ValueError:
    fail("manifest.created_at is not a valid UTC timestamp")
commit = require_str(manifest, "commit", "manifest", r"[0-9a-fA-F]{7,64}")

schema = manifest.get("schema")
if not isinstance(schema, dict):
    fail("manifest.schema must be an object")
migrations = require_int(schema, "migrations_applied", "manifest.schema", minimum=1)
require_int(schema, "failed_migrations", "manifest.schema")
require_int(schema, "latest_migration_version", "manifest.schema", minimum=1)
require_str(schema, "migration_checksum_sha256", "manifest.schema", r"[0-9a-f]{64}")

database = manifest.get("database")
if not isinstance(database, dict):
    fail("manifest.database must be an object")
db_file = safe_member(database.get("file"), "manifest.database.file")
db_sha = require_str(database, "sha256", "manifest.database", r"[0-9a-f]{64}")
db_size = require_int(database, "size_bytes", "manifest.database", minimum=1)
db_checksum_file = safe_member(database.get("checksum_file"), "manifest.database.checksum_file")
check_artifact(backup_set, db_file, db_sha, db_size, db_checksum_file, "database")

blobs = manifest.get("blobs")
if not isinstance(blobs, dict):
    fail("manifest.blobs must be an object")
mode = blobs.get("mode")
blob_content_verified = False
if mode == "external_reference":
    if blobs.get("content_included") is not False:
        fail("manifest.blobs.content_included must be false for external_reference")
    require_str(blobs, "reference", "manifest.blobs", r"[A-Za-z0-9._:/@?=&%-]{1,512}")
    if blobs.get("file") is not None or blobs.get("sha256") is not None:
        fail("manifest.blobs must not name files for external_reference")
elif mode in ("archive", "local_directory"):
    if blobs.get("content_included") is not True:
        fail("manifest.blobs.content_included must be true when blob content is included")
    blob_file = safe_member(blobs.get("file"), "manifest.blobs.file")
    blob_sha = require_str(blobs, "sha256", "manifest.blobs", r"[0-9a-f]{64}")
    blob_size = require_int(blobs, "size_bytes", "manifest.blobs", minimum=1)
    blob_checksum_file = safe_member(blobs.get("checksum_file"), "manifest.blobs.checksum_file")
    check_artifact(backup_set, blob_file, blob_sha, blob_size, blob_checksum_file, "blobs")
    if mode == "archive":
        exported_at_epoch = require_int(blobs, "exported_at_epoch", "manifest.blobs", minimum=0)
        if exported_at_epoch > created_epoch + 300:
            fail("manifest.blobs.exported_at_epoch is later than manifest.created_at")
    elif blobs.get("exported_at_epoch") is not None:
        fail("manifest.blobs.exported_at_epoch is only valid for archive mode")
    blob_content_verified = True
else:
    fail("manifest.blobs.mode must be archive, local_directory, or external_reference")

kms = manifest.get("kms")
if not isinstance(kms, dict):
    fail("manifest.kms must be an object")
require_str(kms, "reference", "manifest.kms", r"[A-Za-z0-9._:/@-]{1,256}")
if kms.get("material_included") is not False:
    fail("manifest.kms.material_included must be false (never store key material in a backup set)")

encryption = manifest.get("encryption")
if encryption is not None:
    if not isinstance(encryption, dict):
        fail("manifest.encryption must be an object or null")
    if encryption.get("offsite_archive") is not True:
        fail("manifest.encryption.offsite_archive must be true")
    if encryption.get("cipher") != "aes-256-cbc":
        fail("manifest.encryption.cipher must be aes-256-cbc")
    if encryption.get("kdf") != "pbkdf2-hmac-sha256":
        fail("manifest.encryption.kdf must be pbkdf2-hmac-sha256")
    require_int(encryption, "iterations", "manifest.encryption", minimum=100000)

if drill_report:
    report = load_json(drill_report, "drill report")
    if report.get("format") != "runtide.restore-drill.v1":
        fail("drill report format must be runtide.restore-drill.v1")
    if report.get("status") != "passed":
        fail("drill report status must be passed")
    backup = report.get("backup")
    if not isinstance(backup, dict):
        fail("drill report backup must be an object")
    if backup.get("sha256") != db_sha:
        fail("drill report backup sha256 does not match this backup set")
    if not isinstance(report.get("elapsed_seconds"), (int, float)):
        fail("drill report elapsed_seconds must be numeric")
    if report.get("drill_kind") == "pitr":
        base_backup = report.get("base_backup")
        if not isinstance(base_backup, dict) or not isinstance(
            base_backup.get("manifest_sha256"), str
        ) or not base_backup["manifest_sha256"]:
            fail("pitr drill report base_backup.manifest_sha256 must be non-empty")

print(f"backup_set_verified=true commit={commit} sha256={db_sha} migrations={migrations}")
print(f"blobs_mode={mode} blobs_content_verified={'true' if blob_content_verified else 'false'}")
if drill_report:
    print("drill_report_verified=true status=passed")
PY
