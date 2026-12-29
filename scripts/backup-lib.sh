#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Shared helpers for the PostgreSQL backup, restore, PITR, and drill scripts.
# Source this file; it defines functions only and does not change shell options.

# PBKDF2 iteration count for every encrypted backup copy. It is passed
# explicitly to openssl so ciphertext does not depend on the OpenSSL version's
# implicit default (OpenSSL 1.1.x uses 10000, 3.x uses 100000).
BACKUP_KDF_ITERATIONS=600000

# pg_sha256_file FILE
pg_sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    echo "no SHA-256 tool found (need sha256sum or shasum)" >&2
    return 1
  fi
}

# pg_detect_mode TOOL [TOOL...]
# Sets use_docker=true when all tools must run through PG_DOCKER_CONTAINER.
# Otherwise requires the tools to be on PATH. Never prints connection URLs.
pg_detect_mode() {
  local tool
  local tools=("$@")
  use_docker=false
  for tool in "${tools[@]}"; do
    if ! command -v "$tool" >/dev/null 2>&1; then
      if [ -n "${PG_DOCKER_CONTAINER:-}" ] && command -v docker >/dev/null 2>&1; then
        use_docker=true
        return 0
      fi
      echo "$tool not found and PG_DOCKER_CONTAINER is not configured" >&2
      return 1
    fi
  done
  return 0
}

# pg_load_url_env DATABASE_URL
# Converts a PostgreSQL URL into libpq environment variables so credentials
# never appear in process arguments. Clears inherited PG* values first.
pg_load_url_env() {
  local url="$1"
  local name
  for name in PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE; do
    unset "$name"
  done
  local exports
  exports="$(printf '%s' "$url" | python3 -c '
import shlex, sys, urllib.parse
u = urllib.parse.urlsplit(sys.stdin.read())
values = {
    "PGHOST": u.hostname or "",
    "PGPORT": str(u.port or 5432),
    "PGUSER": urllib.parse.unquote(u.username or ""),
    "PGPASSWORD": urllib.parse.unquote(u.password or ""),
    "PGDATABASE": urllib.parse.unquote(u.path.lstrip("/").split("/")[0]),
}
for key, value in urllib.parse.parse_qsl(u.query):
    if key.lower() == "sslmode":
        values["PGSSLMODE"] = value
for name, value in values.items():
    if value:
        print(f"export {name}={shlex.quote(value)}")
')"
  eval "$exports"
}

# pg_run_tool TOOL [ARG...]
# Runs a PostgreSQL client tool locally or inside PG_DOCKER_CONTAINER, passing
# the current PG* connection variables; stdin is preserved for restore/copy.
pg_run_tool() {
  if [ "${use_docker:-false}" = true ]; then
    local env_args=()
    local name
    for name in PGHOST PGPORT PGUSER PGPASSWORD PGDATABASE PGSSLMODE; do
      if [ -n "${!name:-}" ]; then
        env_args+=(-e "$name")
      fi
    done
    docker exec -i "${env_args[@]}" "$PG_DOCKER_CONTAINER" "$@"
  else
    "$@"
  fi
}

# backup_now_epoch
# Prints the current epoch seconds with millisecond precision.
backup_now_epoch() {
  python3 -c 'import time; print(f"{time.time():.3f}")'
}

# backup_file_mtime_epoch FILE
# Prints the file modification time as integer epoch seconds, following
# symlinks.
backup_file_mtime_epoch() {
  python3 - "$1" <<'PY'
import os
import sys

print(int(os.stat(sys.argv[1]).st_mtime))
PY
}

# backup_path_size_bytes PATH
# Prints the recursive byte size of a regular file or directory without
# following symlinks.
backup_path_size_bytes() {
  python3 - "$1" <<'PY'
import os
import sys

path = sys.argv[1]
total = 0
if os.path.islink(path):
    print(0)
elif os.path.isfile(path):
    total = os.path.getsize(path)
elif os.path.isdir(path):
    for root, dirs, files in os.walk(path):
        dirs[:] = [name for name in dirs if not os.path.islink(os.path.join(root, name))]
        for name in files:
            candidate = os.path.join(root, name)
            if not os.path.islink(candidate):
                try:
                    total += os.path.getsize(candidate)
                except OSError:
                    pass
print(total)
PY
}

# backup_validate_offsite_options OFFSITE_DIR KEY_FILE
# Validates optional offsite staging and static encryption options. When both
# are empty this is a no-op. An encryption key file requires an offsite
# directory, must be a non-empty regular file with no group/other permissions,
# and requires openssl on PATH (fail-fast). Never prints key material.
backup_validate_offsite_options() {
  local offsite="$1"
  local key_file="$2"
  if [ -z "$offsite" ] && [ -z "$key_file" ]; then
    return 0
  fi
  if [ -z "$offsite" ]; then
    echo "--encryption-key-file requires --offsite-dir (or MA_BACKUP_OFFSITE_DIR)" >&2
    return 2
  fi
  if [ ! -d "$offsite" ]; then
    echo "offsite staging directory not found: $offsite" >&2
    return 2
  fi
  if [ ! -w "$offsite" ]; then
    echo "offsite staging directory is not writable: $offsite" >&2
    return 2
  fi
  if [ -n "$key_file" ]; then
    if [ ! -f "$key_file" ] || [ ! -s "$key_file" ]; then
      echo "encryption key file not found or empty: $key_file" >&2
      return 2
    fi
    if ! python3 - "$key_file" <<'PY'
import os
import stat
import sys

mode = stat.S_IMODE(os.stat(sys.argv[1]).st_mode)
if mode & 0o077:
    print(
        f"refusing insecure encryption key file permissions {mode:04o}: "
        "remove group and other permissions (chmod 600)",
        file=sys.stderr,
    )
    sys.exit(1)
PY
    then
      return 2
    fi
    if ! command -v openssl >/dev/null 2>&1; then
      echo "openssl not found; install openssl to use static backup encryption" >&2
      return 1
    fi
  fi
  return 0
}

# backup_encrypt_file SRC DST KEY_FILE
# Encrypts SRC to DST with AES-256-CBC and PBKDF2-HMAC-SHA256 using the key
# file's bytes and an explicit PBKDF2 iteration count.
backup_encrypt_file() {
  local src="$1"
  local dst="$2"
  local key_file="$3"
  if ! command -v openssl >/dev/null 2>&1; then
    echo "openssl not found; install openssl to use static backup encryption" >&2
    return 1
  fi
  openssl enc -aes-256-cbc -salt -pbkdf2 -iter "$BACKUP_KDF_ITERATIONS" -md sha256 \
    -pass "file:$key_file" -in "$src" -out "$dst"
}

# backup_decrypt_file SRC DST KEY_FILE
backup_decrypt_file() {
  local src="$1"
  local dst="$2"
  local key_file="$3"
  if ! command -v openssl >/dev/null 2>&1; then
    echo "openssl not found; install openssl to decrypt backups" >&2
    return 1
  fi
  openssl enc -d -aes-256-cbc -pbkdf2 -iter "$BACKUP_KDF_ITERATIONS" -md sha256 \
    -pass "file:$key_file" -in "$src" -out "$dst"
}

# backup_decrypt_verify_sha256 ENCRYPTED KEY_FILE EXPECTED_SHA256
# Decrypts ENCRYPTED to a temporary file with KEY_FILE and compares the
# plaintext SHA-256 with EXPECTED_SHA256. Exit 0 on match, 10 when decryption
# with the configured key/KDF fails, 11 when the plaintext SHA-256 differs,
# and 1 on other failures.
backup_decrypt_verify_sha256() {
  local encrypted="$1"
  local key_file="$2"
  local expected_sha="$3"
  local plain
  plain="$(mktemp "${TMPDIR:-/tmp}/runtide-decrypt-verify.XXXXXX")" || return 1
  if ! backup_decrypt_file "$encrypted" "$plain" "$key_file"; then
    rm -f "$plain"
    return 10
  fi
  local actual status=0
  actual="$(pg_sha256_file "$plain")" || status=$?
  rm -f "$plain"
  if [ "$status" -ne 0 ]; then
    return 1
  fi
  if [ "$actual" != "$expected_sha" ]; then
    return 11
  fi
  return 0
}

# backup_fsync_file FILE
backup_fsync_file() {
  python3 - "$1" <<'PY'
import os
import sys

fd = os.open(sys.argv[1], os.O_RDONLY)
try:
    os.fsync(fd)
finally:
    os.close(fd)
PY
}

# backup_publish_dir_no_replace SRC DST
# Publishes a staged directory SRC at DST without nesting SRC inside an
# existing directory at DST and without replacing an existing path. Exit 0 on
# success, 10 if DST already exists, 1 on other failures.
backup_publish_dir_no_replace() {
  python3 - "$1" "$2" <<'PY'
import errno
import os
import sys

src, dst = sys.argv[1], sys.argv[2]
if os.path.lexists(dst):
    sys.exit(10)
try:
    os.rename(src, dst)
except OSError as exc:
    if exc.errno in (errno.EEXIST, errno.ENOTEMPTY, errno.ENOTDIR, errno.EISDIR):
        sys.exit(10)
    print(f"failed to publish directory {src} -> {dst}: {exc.strerror}", file=sys.stderr)
    sys.exit(1)
PY
}

# backup_publish_offsite_dir KIND SRC_DIR OFFSITE_DIR
# Copies SRC_DIR to OFFSITE_DIR/KIND/<basename> atomically without overwriting,
# and prints the destination path. The caller verifies the published copy.
backup_publish_offsite_dir() {
  local kind="$1"
  local src="$2"
  local offsite="$3"
  local name
  name="$(basename "${src%/}")"
  local base="${offsite%/}/$kind"
  if ! mkdir -p "$base"; then
    echo "failed to create offsite directory: $base" >&2
    return 1
  fi
  local dest="$base/$name"
  if [ -e "$dest" ]; then
    echo "refusing to overwrite existing offsite copy: $dest" >&2
    return 1
  fi
  local tmp
  tmp="$(mktemp -d "${base}/.${name}.tmp.XXXXXX")" || return 1
  if ! rmdir "$tmp"; then
    rm -rf "$tmp"
    return 1
  fi
  if ! cp -a "$src" "$tmp"; then
    rm -rf "$tmp"
    echo "failed to copy to offsite staging directory: $src" >&2
    return 1
  fi
  if [ -e "$dest" ]; then
    rm -rf "$tmp"
    echo "refusing to overwrite existing offsite copy: $dest" >&2
    return 1
  fi
  local publish_status=0
  backup_publish_dir_no_replace "$tmp" "$dest" || publish_status=$?
  if [ "$publish_status" -ne 0 ]; then
    rm -rf "$tmp"
    if [ "$publish_status" -eq 10 ]; then
      echo "refusing to overwrite existing offsite copy: $dest" >&2
    else
      echo "failed to publish offsite copy: $dest" >&2
    fi
    return 1
  fi
  printf '%s\n' "$dest"
}

# backup_publish_offsite_archive KIND SRC_DIR OFFSITE_DIR KEY_FILE
# Creates an encrypted tar.gz archive of SRC_DIR under
# OFFSITE_DIR/KIND/<basename>.tar.gz.enc with a sibling .sha256 checksum,
# without overwriting, and prints the archive path.
backup_publish_offsite_archive() {
  local kind="$1"
  local src="$2"
  local offsite="$3"
  local key_file="$4"
  local name parent
  name="$(basename "${src%/}")"
  parent="$(dirname "${src%/}")"
  local base="${offsite%/}/$kind"
  if ! mkdir -p "$base"; then
    echo "failed to create offsite directory: $base" >&2
    return 1
  fi
  local archive_name="${name}.tar.gz.enc"
  local dest="$base/$archive_name"
  if [ -e "$dest" ] || [ -e "${dest}.sha256" ]; then
    echo "refusing to overwrite existing offsite archive: $dest" >&2
    return 1
  fi
  local tmpdir
  tmpdir="$(mktemp -d "${base}/.${name}.tmp.XXXXXX")" || return 1
  cleanup_tmp() {
    rm -rf "$tmpdir"
  }
  if ! tar -C "$parent" -czf "$tmpdir/archive.tar.gz" "$name"; then
    cleanup_tmp
    echo "failed to archive backup directory for offsite staging: $src" >&2
    return 1
  fi
  local plain_sha
  plain_sha="$(pg_sha256_file "$tmpdir/archive.tar.gz")" || { cleanup_tmp; return 1; }
  if ! backup_encrypt_file "$tmpdir/archive.tar.gz" "$tmpdir/archive.enc" "$key_file"; then
    cleanup_tmp
    echo "failed to encrypt offsite archive for: $src" >&2
    return 1
  fi
  if [ ! -s "$tmpdir/archive.enc" ]; then
    cleanup_tmp
    echo "encrypted offsite archive is empty for: $src" >&2
    return 1
  fi
  local verify_status=0
  backup_decrypt_verify_sha256 "$tmpdir/archive.enc" "$key_file" "$plain_sha" || verify_status=$?
  if [ "$verify_status" -eq 10 ]; then
    cleanup_tmp
    echo "failed to decrypt encrypted offsite archive with the configured key: $src" >&2
    return 1
  fi
  if [ "$verify_status" -eq 11 ]; then
    cleanup_tmp
    echo "decrypted offsite archive failed sha256 verification: $src" >&2
    return 1
  fi
  if [ "$verify_status" -ne 0 ]; then
    cleanup_tmp
    echo "failed to verify encrypted offsite archive: $src" >&2
    return 1
  fi
  local sha
  sha="$(pg_sha256_file "$tmpdir/archive.enc")" || { cleanup_tmp; return 1; }
  printf '%s  %s\n' "$sha" "$archive_name" >"$tmpdir/archive.sha256"
  backup_fsync_file "$tmpdir/archive.enc" || { cleanup_tmp; return 1; }
  backup_fsync_file "$tmpdir/archive.sha256" || { cleanup_tmp; return 1; }
  local publish_status=0
  backup_publish_file_no_replace "$tmpdir/archive.enc" "$dest" || publish_status=$?
  if [ "$publish_status" -ne 0 ]; then
    cleanup_tmp
    if [ "$publish_status" -eq 10 ]; then
      echo "refusing to overwrite existing offsite archive: $dest" >&2
    else
      echo "failed to publish offsite archive: $dest" >&2
    fi
    return 1
  fi
  publish_status=0
  backup_publish_file_no_replace "$tmpdir/archive.sha256" "${dest}.sha256" || publish_status=$?
  if [ "$publish_status" -ne 0 ]; then
    rm -f "$dest"
    cleanup_tmp
    if [ "$publish_status" -eq 10 ]; then
      echo "refusing to overwrite existing offsite archive checksum: ${dest}.sha256" >&2
    else
      echo "failed to publish offsite archive checksum: ${dest}.sha256" >&2
    fi
    return 1
  fi
  cleanup_tmp
  printf '%s\n' "$dest"
}

# backup_publish_file_no_replace TMP DEST
# Atomically publishes TMP at DEST without replacing an existing file. Exit 0
# on success, 10 if DEST already exists, 1 on other failures.
backup_publish_file_no_replace() {
  python3 - "$1" "$2" <<'PY'
import os
import shutil
import sys

tmp, dest = sys.argv[1], sys.argv[2]
try:
    os.link(tmp, dest)
except FileExistsError:
    sys.exit(10)
except OSError:
    staged = f"{dest}.tmp.{os.getpid()}"
    try:
        fd = os.open(staged, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "wb") as out, open(tmp, "rb") as src:
            shutil.copyfileobj(src, out)
            out.flush()
            os.fsync(out.fileno())
        if os.path.lexists(dest):
            sys.exit(10)
        os.replace(staged, dest)
    except FileExistsError:
        sys.exit(10)
    finally:
        try:
            os.unlink(staged)
        except OSError:
            pass
PY
}

# backup_verify_published_checksum FILE CHECKSUM_FILE
# Verifies that a published archive is non-empty and matches the SHA-256
# recorded in its sibling checksum file.
backup_verify_published_checksum() {
  local file="$1"
  local checksum_file="$2"
  local expected actual
  if [ ! -s "$file" ]; then
    echo "published offsite archive is missing or empty: $file" >&2
    return 1
  fi
  if [ ! -s "$checksum_file" ]; then
    echo "published offsite checksum is missing or empty: $checksum_file" >&2
    return 1
  fi
  expected="$(awk 'NR == 1 { print $1 }' "$checksum_file")"
  if [[ ! "$expected" =~ ^[0-9a-f]{64}$ ]]; then
    echo "published offsite checksum is malformed: $checksum_file" >&2
    return 1
  fi
  actual="$(pg_sha256_file "$file")" || return 1
  if [ "$actual" != "$expected" ]; then
    echo "published offsite archive checksum mismatch: $file" >&2
    return 1
  fi
  return 0
}

# backup_publish_offsite_file SRC DEST_DIR FILE_NAME [KEY_FILE]
# Copies SRC into DEST_DIR/FILE_NAME (or FILE_NAME.enc when KEY_FILE is given)
# with checksum verification and no-overwrite semantics. Re-publishing an
# identical file is idempotent (exit 0); conflicting existing content fails.
# Prints the published destination path.
backup_publish_offsite_file() {
  local src="$1"
  local dest_dir="$2"
  local file_name="$3"
  local key_file="${4:-}"
  if [ ! -d "$dest_dir" ]; then
    echo "offsite directory does not exist: $dest_dir" >&2
    return 1
  fi
  local src_hash
  src_hash="$(pg_sha256_file "$src")" || return 1
  local dest
  if [ -n "$key_file" ]; then
    dest="${dest_dir%/}/${file_name}.enc"
    if [ -e "$dest" ]; then
      local existing_status=0
      backup_decrypt_verify_sha256 "$dest" "$key_file" "$src_hash" || existing_status=$?
      if [ "$existing_status" -eq 0 ]; then
        printf '%s\n' "$dest"
        return 0
      fi
      if [ "$existing_status" -eq 10 ]; then
        echo "cannot decrypt existing offsite file with the configured key: $file_name" >&2
      elif [ "$existing_status" -eq 11 ]; then
        echo "refusing to overwrite offsite file with different content: $file_name" >&2
      else
        echo "failed to verify existing offsite file: $file_name" >&2
      fi
      return 1
    fi
  else
    dest="${dest_dir%/}/$file_name"
    if [ -e "$dest" ]; then
      local existing_hash
      existing_hash="$(pg_sha256_file "$dest")" || return 1
      if [ "$existing_hash" = "$src_hash" ]; then
        printf '%s\n' "$dest"
        return 0
      fi
      echo "refusing to overwrite offsite file with different content: $file_name" >&2
      return 1
    fi
  fi
  local tmp
  tmp="$(mktemp "${dest_dir%/}/.${file_name}.tmp.XXXXXX")" || return 1
  if [ -n "$key_file" ]; then
    if ! backup_encrypt_file "$src" "$tmp" "$key_file"; then
      rm -f "$tmp"
      return 1
    fi
    if [ ! -s "$tmp" ]; then
      rm -f "$tmp"
      echo "encrypted offsite file is empty: $file_name" >&2
      return 1
    fi
    local verify_status=0
    backup_decrypt_verify_sha256 "$tmp" "$key_file" "$src_hash" || verify_status=$?
    if [ "$verify_status" -eq 10 ]; then
      rm -f "$tmp"
      echo "failed to decrypt encrypted offsite file with the configured key: $file_name" >&2
      return 1
    fi
    if [ "$verify_status" -eq 11 ]; then
      rm -f "$tmp"
      echo "decrypted offsite file failed sha256 verification: $file_name" >&2
      return 1
    fi
    if [ "$verify_status" -ne 0 ]; then
      rm -f "$tmp"
      echo "failed to verify encrypted offsite file: $file_name" >&2
      return 1
    fi
  else
    if ! cp "$src" "$tmp"; then
      rm -f "$tmp"
      return 1
    fi
    local tmp_hash
    tmp_hash="$(pg_sha256_file "$tmp")" || { rm -f "$tmp"; return 1; }
    if [ "$tmp_hash" != "$src_hash" ]; then
      rm -f "$tmp"
      echo "copied offsite file failed checksum verification: $file_name" >&2
      return 1
    fi
  fi
  backup_fsync_file "$tmp" || { rm -f "$tmp"; return 1; }
  local publish_status=0
  backup_publish_file_no_replace "$tmp" "$dest" || publish_status=$?
  if [ "$publish_status" -eq 0 ]; then
    rm -f "$tmp"
    printf '%s\n' "$dest"
    return 0
  fi
  rm -f "$tmp"
  if [ "$publish_status" -eq 10 ]; then
    if [ -n "$key_file" ]; then
      local compare_status=0
      backup_decrypt_verify_sha256 "$dest" "$key_file" "$src_hash" || compare_status=$?
      if [ "$compare_status" -eq 0 ]; then
        printf '%s\n' "$dest"
        return 0
      fi
      if [ "$compare_status" -eq 10 ]; then
        echo "cannot decrypt existing offsite file with the configured key: $file_name" >&2
      elif [ "$compare_status" -eq 11 ]; then
        echo "refusing to overwrite offsite file with different content: $file_name" >&2
      else
        echo "failed to verify existing offsite file: $file_name" >&2
      fi
      return 1
    else
      local existing_hash
      existing_hash="$(pg_sha256_file "$dest" || true)"
      if [ "$existing_hash" = "$src_hash" ]; then
        printf '%s\n' "$dest"
        return 0
      fi
    fi
    echo "refusing to overwrite offsite file with different content: $file_name" >&2
    return 1
  fi
  echo "failed to publish offsite file: $file_name" >&2
  return 1
}

# backup_metrics_finish METRICS_DIR JOB STATUS START_EPOCH FINISH_EPOCH KIND PATH BYTES
# Writes a Prometheus textfile metric for one backup/drill job run. STATUS is
# the script exit status (0 means success). Metrics are best-effort: a write
# failure warns and returns 0 so it never hides the underlying job result.
backup_metrics_finish() {
  local metrics_dir="${1:-}"
  local job="${2:-}"
  local status="${3:-0}"
  local started="${4:-}"
  local finished="${5:-}"
  local kind="${6:-}"
  local path="${7:-}"
  local bytes="${8:-}"
  if [ -z "$metrics_dir" ]; then
    return 0
  fi
  if [[ ! "$job" =~ ^[a-z0-9][a-z0-9-]*$ ]]; then
    echo "warning: skipping backup metrics for invalid job name" >&2
    return 0
  fi
  if [ ! -d "$metrics_dir" ]; then
    if ! mkdir -p "$metrics_dir" 2>/dev/null; then
      echo "warning: failed to create backup metrics directory: $metrics_dir" >&2
      return 0
    fi
    chmod 0755 "$metrics_dir" 2>/dev/null || true
  fi
  if [ -z "$started" ]; then
    started="$finished"
  fi
  if [ -z "$finished" ]; then
    finished="$started"
  fi
  if ! python3 - "$metrics_dir" "$job" "$status" "$started" "$finished" "$kind" "$path" "$bytes" <<'PY'
import os
import sys

metrics_dir, job, status_raw, started_raw, finished_raw, kind, path, bytes_raw = sys.argv[1:9]


def parse_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def escape_label(value):
    return value.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def write_atomic(destination, content, mode):
    tmp = f"{destination}.tmp.{os.getpid()}"
    with open(tmp, "w", encoding="utf-8") as handle:
        handle.write(content)
    os.chmod(tmp, mode)
    os.replace(tmp, destination)


try:
    status = int(status_raw)
except (TypeError, ValueError):
    status = 1
success = 1 if status == 0 else 0
started = parse_float(started_raw)
finished = parse_float(finished_raw, started)
duration = max(0.0, finished - started)
state_path = os.path.join(metrics_dir, f".{job}.last_success")
last_success = 0.0
try:
    with open(state_path, "r", encoding="utf-8") as handle:
        last_success = float(handle.read().strip())
except (OSError, ValueError):
    last_success = 0.0
if success:
    last_success = finished
    try:
        write_atomic(state_path, f"{finished:.3f}\n", 0o600)
    except OSError:
        pass

lines = [
    "# HELP runtide_backup_job_status Whether the most recent backup job run succeeded (1=success, 0=failure).",
    "# TYPE runtide_backup_job_status gauge",
    f'runtide_backup_job_status{{job="{escape_label(job)}"}} {success}',
    "# HELP runtide_backup_job_last_run_timestamp_seconds Unix time of the last backup job run.",
    "# TYPE runtide_backup_job_last_run_timestamp_seconds gauge",
    f'runtide_backup_job_last_run_timestamp_seconds{{job="{escape_label(job)}"}} {finished:.3f}',
    "# HELP runtide_backup_job_last_success_timestamp_seconds Unix time of the last successful backup job run.",
    "# TYPE runtide_backup_job_last_success_timestamp_seconds gauge",
    f'runtide_backup_job_last_success_timestamp_seconds{{job="{escape_label(job)}"}} {last_success:.3f}',
    "# HELP runtide_backup_job_duration_seconds Duration of the most recent backup job run.",
    "# TYPE runtide_backup_job_duration_seconds gauge",
    f'runtide_backup_job_duration_seconds{{job="{escape_label(job)}"}} {duration:.3f}',
]
if path:
    lines.extend(
        [
            "# HELP runtide_backup_artifact_info Last backup artifact path (value is always 1).",
            "# TYPE runtide_backup_artifact_info gauge",
            f'runtide_backup_artifact_info{{job="{escape_label(job)}",kind="{escape_label(kind or "artifact")}",path="{escape_label(path)}"}} 1',
        ]
    )
if bytes_raw != "":
    try:
        byte_count = int(bytes_raw)
    except ValueError:
        byte_count = 0
    lines.extend(
        [
            "# HELP runtide_backup_artifact_size_bytes Size of the last backup artifact or removed set.",
            "# TYPE runtide_backup_artifact_size_bytes gauge",
            f'runtide_backup_artifact_size_bytes{{job="{escape_label(job)}",kind="{escape_label(kind or "artifact")}"}} {byte_count}',
        ]
    )
prom_path = os.path.join(metrics_dir, f"runtide-{job}.prom")
write_atomic(prom_path, "\n".join(lines) + "\n", 0o644)
PY
  then
    echo "warning: failed to write backup metrics to $metrics_dir for job $job" >&2
    return 0
  fi
  return 0
}
