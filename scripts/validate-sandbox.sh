#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Repeatable production container sandbox validation wrapper.
# Fails closed when prerequisites are missing or the validation harness does not pass.

set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

usage() {
  cat <<'EOF'
Usage: scripts/validate-sandbox.sh [options]

Runs crates/ma-worker/tests/production_sandbox_validation.rs against the configured
container runtime and image. The local subprocess sandbox is development/test only
and is never validated by this script.

Options:
  --image <ref>          Sandbox image (or MA_SANDBOX_CONTAINER_IMAGE)
  --runtime <name>       docker, podman, or absolute runtime path
                         (or MA_SANDBOX_CONTAINER_RUNTIME; default docker)
  --cpus <cores>         CPU limit in cores (or MA_SANDBOX_CONTAINER_CPUS; default 1.0)
  --memory-mb <mib>      Memory limit in MiB (or MA_SANDBOX_CONTAINER_MEMORY_MB; default 512)
  --pids-limit <n>       PID limit (or MA_SANDBOX_CONTAINER_PIDS_LIMIT; default 256)
  --egress <mode>        Egress policy; only "none" is supported
                         (or MA_SANDBOX_CONTAINER_EGRESS; default none)
  --evidence-out <file>  Save the full validation output and evidence table to <file>
  -h, --help             Show this help

Environment:
  RUNTIDE_SANDBOX_VALIDATION_WORK_ROOT
    Optional absolute directory visible to the container runtime daemon at the same
    path (default: TMPDIR). The path must not contain ':'.

The wrapper exits nonzero unless the ignored live validation test prints
SANDBOX_VALIDATION_RESULT=PASS and no FAIL rows.
EOF
}

image="${MA_SANDBOX_CONTAINER_IMAGE:-}"
runtime="${MA_SANDBOX_CONTAINER_RUNTIME:-docker}"
cpus="${MA_SANDBOX_CONTAINER_CPUS:-1.0}"
memory_mb="${MA_SANDBOX_CONTAINER_MEMORY_MB:-512}"
pids_limit="${MA_SANDBOX_CONTAINER_PIDS_LIMIT:-256}"
egress="${MA_SANDBOX_CONTAINER_EGRESS:-none}"
evidence_out=""

while [ "$#" -gt 0 ]; do
  case "$1" in
    --image)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --image" >&2; exit 2; }
      image="$2"
      shift 2
      ;;
    --runtime)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --runtime" >&2; exit 2; }
      runtime="$2"
      shift 2
      ;;
    --cpus)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --cpus" >&2; exit 2; }
      cpus="$2"
      shift 2
      ;;
    --memory-mb)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --memory-mb" >&2; exit 2; }
      memory_mb="$2"
      shift 2
      ;;
    --pids-limit)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --pids-limit" >&2; exit 2; }
      pids_limit="$2"
      shift 2
      ;;
    --egress)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --egress" >&2; exit 2; }
      egress="$2"
      shift 2
      ;;
    --evidence-out)
      [ "$#" -ge 2 ] || { echo "validate-sandbox: missing value for --evidence-out" >&2; exit 2; }
      evidence_out="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "validate-sandbox: unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$image" ]; then
  echo "validate-sandbox: MA_SANDBOX_CONTAINER_IMAGE or --image is required; refusing to skip validation" >&2
  exit 1
fi
if [ -z "$runtime" ]; then
  echo "validate-sandbox: runtime must not be empty" >&2
  exit 1
fi
if [ "$egress" != "none" ]; then
  echo "validate-sandbox: unsupported egress mode '$egress'; only 'none' is supported" >&2
  exit 1
fi
if ! command -v cargo >/dev/null 2>&1; then
  echo "validate-sandbox: cargo is required to build and run the validation harness" >&2
  exit 1
fi

case "$runtime" in
  docker)
    if ! command -v docker >/dev/null 2>&1; then
      endpoint="${DOCKER_HOST:-/var/run/docker.sock}"
      case "$endpoint" in
        unix://*)
          socket="${endpoint#unix://}"
          if [ ! -S "$socket" ]; then
            echo "validate-sandbox: runtime 'docker' requires a reachable Docker socket ($socket) or the docker CLI" >&2
            exit 1
          fi
          ;;
        tcp://*|http://*|https://*)
          ;;
        *)
          if [ ! -S "$endpoint" ]; then
            echo "validate-sandbox: runtime 'docker' requires a reachable Docker socket ($endpoint) or the docker CLI" >&2
            exit 1
          fi
          ;;
      esac
    fi
    ;;
  podman)
    if ! command -v podman >/dev/null 2>&1; then
      echo "validate-sandbox: runtime 'podman' CLI is not available in PATH" >&2
      exit 1
    fi
    ;;
  /*)
    if [ ! -x "$runtime" ]; then
      echo "validate-sandbox: configured runtime path '$runtime' is not executable" >&2
      exit 1
    fi
    ;;
  *)
    echo "validate-sandbox: runtime must be docker, podman, or an absolute path: '$runtime'" >&2
    exit 1
    ;;
esac

export MA_SANDBOX_CONTAINER_IMAGE="$image"
export MA_SANDBOX_CONTAINER_RUNTIME="$runtime"
export MA_SANDBOX_CONTAINER_CPUS="$cpus"
export MA_SANDBOX_CONTAINER_MEMORY_MB="$memory_mb"
export MA_SANDBOX_CONTAINER_PIDS_LIMIT="$pids_limit"
export MA_SANDBOX_CONTAINER_EGRESS="$egress"

log_file=$(mktemp "${TMPDIR:-/tmp}/runtide-sandbox-validation.XXXXXX")
cleanup() {
  rm -f "$log_file"
}
trap cleanup EXIT

echo "validate-sandbox: image=$image runtime=$runtime cpus=$cpus memory_mb=$memory_mb pids_limit=$pids_limit egress=$egress"
if [ -n "${RUNTIDE_SANDBOX_VALIDATION_WORK_ROOT:-}" ]; then
  echo "validate-sandbox: work_root=$RUNTIDE_SANDBOX_VALIDATION_WORK_ROOT"
fi

set +e
cargo test -p ma-worker --test production_sandbox_validation \
  -- --ignored --nocapture --test-threads=1 2>&1 | tee "$log_file"
status=${PIPESTATUS[0]}
set -e

if [ -n "$evidence_out" ]; then
  mkdir -p "$(dirname "$evidence_out")"
  cp "$log_file" "$evidence_out"
fi

if [ "$status" -ne 0 ]; then
  echo "validate-sandbox: FAILED (cargo test exit $status); see validation output above" >&2
  exit "$status"
fi

if ! grep -Fxq 'SANDBOX_VALIDATION_RESULT=PASS' "$log_file"; then
  echo "validate-sandbox: FAILED closed: validation harness did not emit SANDBOX_VALIDATION_RESULT=PASS" >&2
  exit 1
fi

if grep -Fq '[FAIL]' "$log_file"; then
  echo "validate-sandbox: FAILED closed: validation output contains FAIL rows" >&2
  exit 1
fi

echo "validate-sandbox: PASS"
