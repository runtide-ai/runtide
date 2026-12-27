#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Local CI-equivalent gate for Runtide. Requires a dedicated Postgres database
# through MA_DATABASE_URL, cargo-llvm-cov, cargo-deny, and (unless
# --skip-docker is passed for draft/PR iteration) a running Docker daemon.
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: scripts/local-ci.sh [--dry-run] [--skip-docker]

Runs the local CI-equivalent gate in a controlled environment, stripping local
development variables such as MA_DEPLOYMENT_PROFILE before running commands.

Environment:
  MA_DATABASE_URL            Required; points at a dedicated test database.
  DATABASE_URL               Optional; defaults to MA_DATABASE_URL.
  CARGO_NET_OFFLINE          Preserved when set (for example: true).
  RUNTIDE_LOCAL_CI_MIN_FREE_GIB  Minimum free disk space (default: 8).

Options:
  --dry-run                  Check prerequisites and print commands only.
  --skip-docker              Skip the Docker sandbox validation (draft/PR only;
                             does not write the pre-push marker).
  -h, --help                 Show this help.

A successful full run on a clean worktree writes a marker for the current HEAD.
The pre-push hook reuses that marker instead of repeating `make check` for the
same commit; any new commit or dirty worktree falls back to the normal hook.
EOF
}

original_args=("$@")
dry_run=0
skip_docker=0
while (($# > 0)); do
    case "$1" in
        --dry-run) dry_run=1 ;;
        --skip-docker) skip_docker=1 ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            echo "local-ci: unknown argument: $1" >&2
            usage >&2
            exit 2
            ;;
    esac
    shift
done

die() {
    echo "local-ci: $*" >&2
    exit 1
}

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

# Re-exec once with only the environment needed by the gate. Local development
# variables such as MA_DEPLOYMENT_PROFILE, MA_KMS_PROVIDER, or a shell-cached
# MA_WORKER_ENVIRONMENT_KEY must not change CI-equivalent results.
if [[ "${RUNTIDE_LOCAL_CI_CLEAN_ENV:-}" != "1" ]]; then
    [[ -n "${MA_DATABASE_URL:-}" ]] || die "MA_DATABASE_URL is required"
    clean_env=(
        env -i
        "RUNTIDE_LOCAL_CI_CLEAN_ENV=1"
        "HOME=${HOME:-}"
        "PATH=${PATH:-/usr/local/bin:/usr/bin:/bin}"
        "TMPDIR=${TMPDIR:-/tmp}"
        "MA_DATABASE_URL=${MA_DATABASE_URL}"
        "DATABASE_URL=${DATABASE_URL:-${MA_DATABASE_URL}}"
        "NO_PROXY=127.0.0.1,localhost"
        "no_proxy=127.0.0.1,localhost"
    )
    for name in USER CARGO_HOME RUSTUP_HOME CARGO_NET_OFFLINE DOCKER_HOST RUNTIDE_LOCAL_CI_MIN_FREE_GIB; do
        value="${!name:-}"
        if [[ -n "$value" ]]; then
            clean_env+=("${name}=${value}")
        fi
    done
    exec "${clean_env[@]}" bash "$0" "${original_args[@]}"
fi

for tool in cargo git python3; do
    command -v "$tool" >/dev/null 2>&1 || die "required tool not found: $tool"
done
[[ -n "${MA_DATABASE_URL:-}" ]] || die "MA_DATABASE_URL is required"
cargo llvm-cov --version >/dev/null 2>&1 || die "cargo-llvm-cov is required (cargo install cargo-llvm-cov)"
cargo deny --version >/dev/null 2>&1 || die "cargo-deny is required (cargo install cargo-deny)"

if (( ! skip_docker )); then
    command -v docker >/dev/null 2>&1 || die "docker is required unless --skip-docker is passed"
    docker info >/dev/null 2>&1 || die "Docker daemon is not reachable (start Docker or use --skip-docker for draft iteration)"
fi

free_kb=$(df -Pk "$repo_root" | awk 'NR == 2 { print $4 }')
min_free_gib="${RUNTIDE_LOCAL_CI_MIN_FREE_GIB:-8}"
min_free_kb=$((min_free_gib * 1024 * 1024))
if (( free_kb < min_free_kb )); then
    die "insufficient free disk space (${free_kb} KiB available, ${min_free_kb} KiB required); clean target/llvm-cov-target or set RUNTIDE_LOCAL_CI_MIN_FREE_GIB"
fi

run() {
    echo "+ $*"
    if (( dry_run )); then
        return 0
    fi
    "$@"
}

echo "==> local CI gate (repo: $repo_root)"
echo "==> database: configured via MA_DATABASE_URL"
echo "==> docker: $([[ $skip_docker -eq 1 ]] && echo 'skipped' || echo 'required')"
echo "==> free disk: $((free_kb / 1024)) MiB"

# Repository checks and static gates that do not need the database.
run cargo fmt --all -- --check
run cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
run cargo clippy --locked --workspace --lib --bins --all-features -- -D clippy::too_many_lines -D clippy::cognitive_complexity
run cargo clippy --locked -p ma-harness --no-default-features --all-targets -- -D warnings
run cargo clippy --locked -p ma-harness --no-default-features --features local-runner --all-targets -- -D warnings
run env RUSTDOCFLAGS="-D warnings" cargo doc --locked --workspace --no-deps --all-features
run bash scripts/check-license-headers.sh
run bash scripts/check-env-example.sh
run python3 scripts/check-spec-surface.py
run python3 scripts/check-pins.py
run bash scripts/check-doc-drift.sh
run bash scripts/check-test-hygiene.sh
run python3 scripts/check-dependency-hygiene.py
run python3 scripts/check-complexity-ratchet.py
run cargo deny --offline check bans licenses sources

# Database-backed CI equivalents.
run cargo run --locked -p ma-server -- migrate
# Compile-only gate for every workspace test target (examples/benches included);
# the llvm-cov run below executes the all-features tests a single time under
# instrumentation, so a separate full run here would duplicate the whole suite.
run cargo test --locked --workspace --all-targets --all-features --no-run
run cargo test --locked -p ma-harness --no-default-features
run cargo test --locked -p ma-harness --no-default-features --features local-runner --all-targets

# Coverage gate must run in database mode; offline coverage cannot replace it.
run rm -f target/coverage.json
run cargo llvm-cov --locked --workspace --all-features --fail-under-lines 80 \
    --json --summary-only --output-path target/coverage.json \
    --ignore-filename-regex 'crates/.*/src/main\.rs'
run python3 scripts/check-coverage-thresholds.py target/coverage.json

if (( ! skip_docker )); then
    run bash scripts/validate-sandbox.sh \
        --image debian:bookworm-slim \
        --runtime docker \
        --cpus 1.0 \
        --memory-mb 512 \
        --pids-limit 256 \
        --egress none
fi

if (( dry_run )); then
    echo "==> dry-run complete; no commands executed and no marker written"
    exit 0
fi

if (( skip_docker )); then
    echo "==> local CI passed (Docker validation skipped); pre-push marker not written"
    exit 0
fi

if [[ -n "$(git status --porcelain)" ]]; then
    echo "==> local CI passed on a dirty worktree; commit and rerun before relying on pre-push reuse"
    exit 0
fi

marker="$(git rev-parse --git-path runtide-local-ci-passed)"
git rev-parse HEAD > "$marker"
echo "==> local CI passed for HEAD $(git rev-parse --short HEAD); pre-push hook will reuse this result"
