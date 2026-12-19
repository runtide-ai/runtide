#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Parameterized smoke test for ANY standard Zed ACP v1 harness registered in a
# running ma-server. It does not assume vendor-specific protocol extensions.
#
# Required environment:
#   MA_API_KEY          Admin API key (ma_key_...)
#   ACP_HARNESS_ID      Registered harness id to verify (for example "codex")
#   ACP_COMMAND         Absolute executable path used when printing harness config
#
# Optional environment:
#   MA_BASE_URL         Server base URL (default: http://127.0.0.1:8080)
#   ACP_ARGS            Args passed to the command, shell-split (default: "")
#   ACP_CWD             Absolute working directory (default: $PWD)
#   ACP_ENV_ALLOWLIST   Comma-separated env names forwarded from the server
#                       environment (default: HOME,PATH)
#   ACP_PERMISSION_MODE deny | allow_once (default: deny)
#   ACP_EPHEMERAL       true (default) forces one-shot subprocesses so the script
#                       can assert zero residual child processes; false enables
#                       the persistent pool
#   ACP_MAX_PROCESSES   Pool processes per isolation key (default: 1)
#   ACP_MAX_SESSIONS_PER_PROCESS  Sessions per pooled process (default: 16)
#   ACP_IDLE_TTL_SECONDS  Idle TTL for pooled bindings/processes (default: 300)
#   ACP_SHARED_TRUSTED_EXECUTION_DOMAIN  true shares one trusted execution
#                       domain across workspaces (default: false; never enable
#                       for untrusted multi-tenant workspaces)
#   ACP_HARNESS_VERSION Registered driver version (default: 1)
#   ACP_MODEL           Agent model value (default: claude-sonnet-4-6)
#   ACP_PROMPT_TIMEOUT  Seconds to wait for each turn (default: 60)
#   ACP_PROCESS_PATTERN pgrep -f pattern used for the zero-residual assertion
#                       (default: ACP_COMMAND)
#
# Print the matching MA_ACP_HARNESSES_JSON for the server, then start/restart
# ma-server with it:
#   export MA_ACP_HARNESSES_JSON="$(scripts/smoke-acp.sh --print-config)"
#
# Common upstream harness examples (all speak standard ACP v1 over stdio):
#   codex-acp:
#     ACP_HARNESS_ID=codex ACP_COMMAND=/opt/homebrew/bin/codex-acp ACP_ARGS='' \
#       scripts/smoke-acp.sh
#   claude-code-acp:
#     ACP_HARNESS_ID=claude-code ACP_COMMAND=/usr/local/bin/claude-code-acp ACP_ARGS='' \
#       scripts/smoke-acp.sh
#   omp:
#     ACP_HARNESS_ID=omp ACP_COMMAND=/usr/local/bin/omp ACP_ARGS='acp' \
#       scripts/smoke-acp.sh
#   opencode:
#     ACP_HARNESS_ID=opencode ACP_COMMAND=/usr/local/bin/opencode ACP_ARGS='acp' \
#       scripts/smoke-acp.sh
#   gemini CLI:
#     ACP_HARNESS_ID=gemini ACP_COMMAND=/usr/local/bin/gemini \
#       ACP_ARGS='--experimental-acp' scripts/smoke-acp.sh
#
# For long-running pooled deployments (ACP_EPHEMERAL=false), idle child
# processes may remain after the script exits until ACP_IDLE_TTL_SECONDS
# elapses; "no residual process immediately after exit" is asserted only in
# ephemeral mode (the default). Stop ma-server or wait out the idle TTL to reap
# pooled processes. Use --print-config with ACP_EPHEMERAL=false to deploy the
# persistent pool.
set -euo pipefail

export MA_BASE_URL="${MA_BASE_URL:-http://127.0.0.1:8080}"
export ACP_HARNESS_ID="${ACP_HARNESS_ID:-}"
export ACP_COMMAND="${ACP_COMMAND:-}"
export ACP_ARGS="${ACP_ARGS:-}"
export ACP_CWD="${ACP_CWD:-$PWD}"
export ACP_ENV_ALLOWLIST="${ACP_ENV_ALLOWLIST:-HOME,PATH}"
export ACP_PERMISSION_MODE="${ACP_PERMISSION_MODE:-deny}"
export ACP_EPHEMERAL="${ACP_EPHEMERAL:-true}"
export ACP_MAX_PROCESSES="${ACP_MAX_PROCESSES:-1}"
export ACP_MAX_SESSIONS_PER_PROCESS="${ACP_MAX_SESSIONS_PER_PROCESS:-16}"
export ACP_IDLE_TTL_SECONDS="${ACP_IDLE_TTL_SECONDS:-300}"
export ACP_SHARED_TRUSTED_EXECUTION_DOMAIN="${ACP_SHARED_TRUSTED_EXECUTION_DOMAIN:-false}"
export ACP_HARNESS_VERSION="${ACP_HARNESS_VERSION:-1}"
export ACP_MODEL="${ACP_MODEL:-claude-sonnet-4-6}"
export ACP_PROMPT_TIMEOUT="${ACP_PROMPT_TIMEOUT:-60}"
export ACP_PROCESS_PATTERN="${ACP_PROCESS_PATTERN:-$ACP_COMMAND}"

emit_config() {
  python3 - <<'PY'
import json, os, shlex, sys
mode = os.environ["ACP_PERMISSION_MODE"]
if mode not in ("deny", "allow_once"):
    sys.exit(f"ACP_PERMISSION_MODE must be deny or allow_once, got {mode!r}")
cwd = os.environ["ACP_CWD"]
if not cwd.startswith("/"):
    sys.exit(f"ACP_CWD must be an absolute path, got {cwd!r}")
command = os.environ["ACP_COMMAND"]
if not command:
    sys.exit("ACP_COMMAND is required for --print-config")
def boolean(name):
    value = os.environ[name].strip().lower()
    if value in ("1", "true", "yes"):
        return True
    if value in ("0", "false", "no"):
        return False
    sys.exit(f"{name} must be true or false, got {value!r}")
allow = [part.strip() for part in os.environ["ACP_ENV_ALLOWLIST"].split(",") if part.strip()]
config = [{
    "id": os.environ["ACP_HARNESS_ID"] or "smoke-acp",
    "version": int(os.environ["ACP_HARNESS_VERSION"]),
    "description": f"Standard Zed ACP v1 smoke harness ({os.environ['ACP_HARNESS_ID'] or 'smoke-acp'})",
    "transport": {
        "type": "stdio",
        "command": command,
        "args": shlex.split(os.environ["ACP_ARGS"]),
        "cwd": cwd,
        "env_allowlist": allow,
        "permission_mode": mode,
        "max_processes": int(os.environ["ACP_MAX_PROCESSES"]),
        "max_sessions_per_process": int(os.environ["ACP_MAX_SESSIONS_PER_PROCESS"]),
        "idle_ttl_seconds": int(os.environ["ACP_IDLE_TTL_SECONDS"]),
        "ephemeral": boolean("ACP_EPHEMERAL"),
        "shared_trusted_execution_domain": boolean("ACP_SHARED_TRUSTED_EXECUTION_DOMAIN"),
    },
}]
print(json.dumps(config, indent=2))
PY
}

if [[ "${1:-}" == "--print-config" ]]; then
  emit_config
  exit 0
fi

if [[ -z "${MA_API_KEY:-}" ]]; then
  echo "MA_API_KEY is required" >&2
  exit 2
fi
if [[ -z "$ACP_HARNESS_ID" ]]; then
  echo "ACP_HARNESS_ID is required" >&2
  exit 2
fi

base="${MA_BASE_URL%/}"
auth=(-H "x-api-key: ${MA_API_KEY}" -H "anthropic-beta: managed-agents-2026-04-01" -H "anthropic-version: 2023-06-01")
json_headers=("${auth[@]}" -H "content-type: application/json")

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

json_field() {
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$1" "$2"
}

api() {
  local method="$1" path="$2" body="${3:-}" out="$4"
  if [[ -n "$body" ]]; then
    curl -sS --fail-with-body -X "$method" "${json_headers[@]}" -d "$body" "$base$path" -o "$out"
  else
    curl -sS --fail-with-body -X "$method" "${auth[@]}" "$base$path" -o "$out"
  fi
}

echo "==> [1/6] verifying registered harness $ACP_HARNESS_ID@$ACP_HARNESS_VERSION"
api GET /v1/runtide/admin/harnesses "" "$tmp_dir/harnesses.json"
python3 - "$tmp_dir/harnesses.json" "$ACP_HARNESS_ID" "$ACP_HARNESS_VERSION" <<'PY'
import json, sys
body = json.load(open(sys.argv[1]))
want_id, want_version = sys.argv[2], int(sys.argv[3])
for item in body.get("data", []):
    if item.get("id") == want_id and item.get("version") == want_version:
        caps = item.get("capabilities", {})
        if not caps.get("server_loop"):
            sys.exit("harness does not advertise server_loop")
        break
else:
    sys.exit(
        f"harness {want_id}@{want_version} is not registered; launch ma-server with "
        "MA_ACP_HARNESSES_JSON=\"$(scripts/smoke-acp.sh --print-config)\""
    )
PY

echo "==> [2/6] creating agent and binding harness"
agent_body="$(python3 - "$ACP_MODEL" "$ACP_HARNESS_ID" <<'PY'
import json, sys
print(json.dumps({"name": f"acp-smoke-{sys.argv[2]}", "model": sys.argv[1], "tools": []}))
PY
)"
api POST /v1/agents "$agent_body" "$tmp_dir/agent.json"
agent_id="$(json_field "$tmp_dir/agent.json" id)"
api PUT "/v1/runtide/admin/agents/${agent_id}/harness" \
  "{\"harness_id\":\"${ACP_HARNESS_ID}\",\"harness_version\":${ACP_HARNESS_VERSION}}" \
  "$tmp_dir/bind.json"

echo "==> [3/6] creating environment and session"
api POST /v1/environments '{"name":"acp-smoke-env"}' "$tmp_dir/env.json"
environment_id="$(json_field "$tmp_dir/env.json" id)"
api POST /v1/sessions "$(python3 - "$agent_id" "$environment_id" <<'PY'
import json, sys
print(json.dumps({
    "agent": sys.argv[1],
    "environment_id": sys.argv[2],
    "initial_events": [{"type": "user.message", "content": [{"type": "text", "text": "SMOKE_TURN_ONE: reply with one short sentence."}]}],
}))
PY
)" "$tmp_dir/session.json"
session_id="$(json_field "$tmp_dir/session.json" id)"

wait_turn() {
  local expected="$1" deadline=$((SECONDS + ACP_PROMPT_TIMEOUT))
  while (( SECONDS < deadline )); do
    api GET "/v1/sessions/${session_id}/events?limit=200&order=asc" "" "$tmp_dir/events.json"
    status=0
    python3 - "$tmp_dir/events.json" "$expected" <<'PY' || status=$?
import json, sys
events = json.load(open(sys.argv[1])).get("data", [])
messages = [e for e in events if e.get("type") == "agent.message"]
if any(e.get("type") == "session.error" for e in events):
    sys.exit(1)
sys.exit(0 if len(messages) >= int(sys.argv[2]) else 2)
PY
    if [[ "$status" -eq 0 ]]; then
      return 0
    fi
    if [[ "$status" -eq 1 ]]; then
      echo "session reported an error event" >&2
      return 1
    fi
    sleep 0.25
  done
  echo "timed out waiting for agent.message count $expected" >&2
  return 1
}

echo "==> [4/6] waiting for turn one, sending turn two, verifying pooled reuse"
wait_turn 1
api POST "/v1/sessions/${session_id}/events" \
  '{"events":[{"type":"user.message","content":[{"type":"text","text":"SMOKE_TURN_TWO: repeat the exact token SMOKE_TURN_ONE from my first message and nothing else."}]}]}' \
  "$tmp_dir/send2.json"
wait_turn 2
api GET "/v1/sessions/${session_id}/events?limit=200&order=asc" "" "$tmp_dir/events.json"
python3 - "$tmp_dir/events.json" <<'PY'
import json, sys
events = json.load(open(sys.argv[1])).get("data", [])
messages = [e for e in events if e.get("type") == "agent.message"]
if len(messages) < 2:
    sys.exit("expected two completed turns before checking context continuity")
texts = []
for block in messages[-1].get("content", []):
    if isinstance(block, dict) and isinstance(block.get("text"), str):
        texts.append(block["text"])
if "SMOKE_TURN_ONE" not in "\n".join(texts):
    sys.exit("turn two reply did not preserve context token SMOKE_TURN_ONE")
print("pooled/incremental context continuity verified via SMOKE_TURN_ONE")
PY

echo "==> [5/6] sending a prompt and a mid-turn user.interrupt"
api POST "/v1/sessions/${session_id}/events" \
  '{"events":[{"type":"user.message","content":[{"type":"text","text":"SMOKE_INTERRUPT: begin a long task that can be interrupted."}]}]}' \
  "$tmp_dir/send3.json"
api POST "/v1/sessions/${session_id}/events" \
  '{"events":[{"type":"user.interrupt"}]}' \
  "$tmp_dir/interrupt.json"
api GET "/v1/sessions/${session_id}/events?limit=200&order=asc" "" "$tmp_dir/events.json"
python3 - "$tmp_dir/events.json" <<'PY'
import json, sys
events = json.load(open(sys.argv[1])).get("data", [])
types = [e.get("type") for e in events]
if "user.interrupt" not in types:
    sys.exit("user.interrupt event was not recorded")
if types.count("agent.message") < 2:
    sys.exit("expected two prior completed turns")
# Stream previews are best-effort ephemeral; verify the canonical usage/projection
# surface is present without requiring billable tokens from standard ACP.
ends = [e for e in events if e.get("type") == "span.model_request_end"]
if not ends:
    sys.exit("missing span.model_request_end event")
usage = ends[-1].get("usage")
if usage is not None:
    print(f"reported usage: {json.dumps(usage)}")
else:
    print("usage: standard ACP did not report billable token usage (context occupancy is diagnostic only)")
PY

echo "==> [6/6] verifying event stream and process lifecycle"
curl -sS -N --max-time 2 "${auth[@]}" \
  "$base/v1/sessions/${session_id}/events/stream?replay=1&event_deltas[]=agent.message&event_deltas[]=agent.thinking" \
  -o "$tmp_dir/stream.txt" || true
if ! grep -q '"type"' "$tmp_dir/stream.txt"; then
  echo "event stream returned no replay frames" >&2
  exit 1
fi

if [[ "$ACP_EPHEMERAL" == "true" || "$ACP_EPHEMERAL" == "1" ]]; then
  if [[ -n "$ACP_PROCESS_PATTERN" ]]; then
    residual_deadline=$((SECONDS + 10))
    while pgrep -f -- "$ACP_PROCESS_PATTERN" >/dev/null 2>&1; do
      if (( SECONDS >= residual_deadline )); then
        echo "residual ACP child process(es) found after ephemeral run matching: $ACP_PROCESS_PATTERN" >&2
        pgrep -af -- "$ACP_PROCESS_PATTERN" >&2 || true
        exit 1
      fi
      sleep 0.25
    done
  fi
  echo "ephemeral mode: zero residual ACP child processes"
else
  echo "pooled mode (ACP_EPHEMERAL=false): idle child processes may remain until ACP_IDLE_TTL_SECONDS=${ACP_IDLE_TTL_SECONDS}; restart ma-server or wait out the TTL to reap them"
fi

echo "ACP smoke passed for ${ACP_HARNESS_ID}@${ACP_HARNESS_VERSION} (session ${session_id})"
