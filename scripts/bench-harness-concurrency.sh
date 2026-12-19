#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Local concurrent harness-turn benchmark helper.
#
# Starts a slow streaming mock Anthropic endpoint, then runs the concurrent
# harness benchmark at each requested session scale against a running
# ma-server started with:
#   MA_ANTHROPIC_BASE_URL=http://127.0.0.1:${MOCK_PORT}
#   MA_ANTHROPIC_API_KEY=<any non-empty value>
#   MA_AUTH_RATE_LIMIT_PER_MINUTE=<high enough for fixture setup>
#   MA_AUTH_MAX_CONCURRENT=<high enough for concurrent stream subscriptions>
#
# Environment:
#   MA_BENCH_BASE_URL       server URL (default http://127.0.0.1:8080)
#   MA_BENCH_API_KEY        workspace API key (required)
#   MA_BENCH_SESSIONS       space-separated session scales (default "100 1000 5000")
#   MA_BENCH_MOCK_PORT      mock LLM port (default 18080)
#   MA_BENCH_STREAM_SECONDS mock stream duration (default 4.0)
#   MA_BENCH_SERVER_PID     optional server pid for RSS/FD sampling
#   MA_BENCH_CLEANUP        "0" to skip deleting benchmark sessions (default 1)
set -euo pipefail
cd "$(dirname "$0")/.."

BASE_URL="${MA_BENCH_BASE_URL:-http://127.0.0.1:8080}"
if [ -z "${MA_BENCH_API_KEY:-}" ]; then
  echo "MA_BENCH_API_KEY is required" >&2
  exit 2
fi
SCALES="${MA_BENCH_SESSIONS:-100 1000 5000}"
MOCK_PORT="${MA_BENCH_MOCK_PORT:-18080}"
STREAM_SECONDS="${MA_BENCH_STREAM_SECONDS:-4.0}"
SERVER_PID="${MA_BENCH_SERVER_PID:-}"

running_fds=$(ulimit -n)
needed_fds=$(( $(echo "$SCALES" | tr ' ' '\n' | sort -n | tail -1) * 3 + 1024 ))
if [ "$running_fds" -lt "$needed_fds" ]; then
  echo "warning: ulimit -n=$running_fds may be too low for the largest scale (need ~$needed_fds); run 'ulimit -n $needed_fds'" >&2
fi

python3 scripts/bench-harness-concurrency.py mock \
  --port "$MOCK_PORT" --stream-seconds "$STREAM_SECONDS" >/tmp/runtide-mock-llm.log 2>&1 &
mock_pid=$!
cleanup() {
  kill "$mock_pid" 2>/dev/null || true
  wait "$mock_pid" 2>/dev/null || true
}
trap cleanup EXIT

python3 - "$MOCK_PORT" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
deadline = time.time() + 10
while time.time() < deadline:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            sys.exit(0)
    except OSError:
        time.sleep(0.05)
sys.exit("mock LLM did not become ready")
PY

echo "environment: $(uname -sm), ulimit -n=$running_fds, mock stream=${STREAM_SECONDS}s on port $MOCK_PORT" >&2

for scale in $SCALES; do
  args=(run --base-url "$BASE_URL" --api-key "$MA_BENCH_API_KEY" --sessions "$scale" --stream-seconds "$STREAM_SECONDS")
  if [ -n "$SERVER_PID" ]; then
    args+=(--server-pid "$SERVER_PID")
  fi
  if [ "${MA_BENCH_CLEANUP:-1}" = "0" ]; then
    args+=(--no-cleanup)
  fi
  python3 scripts/bench-harness-concurrency.py "${args[@]}"
done
