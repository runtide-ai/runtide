#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Minimal runnable example: configure an external standard Zed ACP v1 harness
# (Codex, Claude Code, OMP, ... any ACP v1 stdio executable) through the
# server-side MA_ACP_HARNESSES_JSON variable, bind it to a fresh agent through
# the Admin harness endpoints, and run one session turn. It never fabricates
# success: every missing command, environment variable, server, or registered
# harness stops the script with a concrete next step.
#
# Step 1, print the matching server config and start ma-server with it:
#   export ACP_HARNESS_ID=codex
#   export ACP_COMMAND=/absolute/path/to/codex-acp
#   export MA_ACP_HARNESSES_JSON="$("$0" --print-config)"
#   make run-server
#
# Step 2, run one turn against the running server:
#   export RUNTIDE_API_KEY=ma_key_...
#   examples/starter-kits/acp/run_acp_harness.sh
#
# Environment:
#   RUNTIDE_BASE_URL       ma-server base URL (default http://127.0.0.1:8080)
#   RUNTIDE_API_KEY        required workspace API key (never printed)
#   ACP_HARNESS_ID         required harness id, e.g. codex, claude-code, omp
#   ACP_COMMAND            required absolute path of the installed ACP v1
#                          executable (check `command -v <name>` first)
#   ACP_ARGS               argv for the command, shell-split (default empty;
#                          e.g. "acp" for harnesses that need a subcommand)
#   ACP_CWD                absolute working directory for the harness
#                          (default $PWD)
#   ACP_HARNESS_VERSION    registered driver version (default 1)
#   ACP_PERMISSION_MODE    deny (default, fail-closed) or allow_once
#   ACP_ENV_ALLOWLIST      comma-separated env names forwarded from the server
#                          environment (default HOME,PATH)
#   ACP_MODEL              agent model value (default claude-sonnet-4-6)
#   ACP_TURN_TIMEOUT       seconds to wait for the turn (default 120)
#
# Exit codes: 2 bad/missing input, 3 ma-server unreachable, 4 harness not
# registered, 5 session error or timeout.
set -euo pipefail

base="${RUNTIDE_BASE_URL:-http://127.0.0.1:8080}"
base="${base%/}"
harness_id="${ACP_HARNESS_ID:-}"
harness_version="${ACP_HARNESS_VERSION:-1}"
command_path="${ACP_COMMAND:-}"
args="${ACP_ARGS:-}"
cwd="${ACP_CWD:-$PWD}"
permission_mode="${ACP_PERMISSION_MODE:-deny}"
env_allowlist="${ACP_ENV_ALLOWLIST:-HOME,PATH}"
model="${ACP_MODEL:-claude-sonnet-4-6}"
turn_timeout="${ACP_TURN_TIMEOUT:-120}"

fail() {
  printf 'error: %s\n' "$1" >&2
  exit "${2:-1}"
}

case "$permission_mode" in
  deny | allow_once) ;;
  *) fail "ACP_PERMISSION_MODE must be deny or allow_once, got '$permission_mode'" 2 ;;
esac

emit_config() {
  [[ "$cwd" == /* ]] || fail "ACP_CWD must be an absolute path, got '$cwd'" 2
  if [[ -z "$harness_id" ]]; then
    fail "ACP_HARNESS_ID is required (for example codex, claude-code, omp)" 2
  fi
  [[ "$command_path" == /* ]] ||
    fail "ACP_COMMAND must be an absolute path; install the harness and set ACP_COMMAND to the executable it provides" 2
  [[ -x "$command_path" ]] ||
    fail "'$command_path' is not an executable file; install the external ACP harness first" 2
  ACP_EMIT_ID="$harness_id" ACP_EMIT_VERSION="$harness_version" \
    ACP_EMIT_COMMAND="$command_path" ACP_EMIT_ARGS="$args" ACP_EMIT_CWD="$cwd" \
    ACP_EMIT_PERMISSION_MODE="$permission_mode" ACP_EMIT_ALLOWLIST="$env_allowlist" \
    python3 - <<'PY'
import json, os, shlex
print(json.dumps([{
    "id": os.environ["ACP_EMIT_ID"],
    "version": int(os.environ["ACP_EMIT_VERSION"]),
    "description": f"External standard Zed ACP v1 harness ({os.environ['ACP_EMIT_ID']})",
    "transport": {
        "type": "stdio",
        "command": os.environ["ACP_EMIT_COMMAND"],
        "args": shlex.split(os.environ["ACP_EMIT_ARGS"]),
        "cwd": os.environ["ACP_EMIT_CWD"],
        "env_allowlist": [p.strip() for p in os.environ["ACP_EMIT_ALLOWLIST"].split(",") if p.strip()],
        "permission_mode": os.environ["ACP_EMIT_PERMISSION_MODE"],
        "ephemeral": True,
    },
}], indent=2))
PY
}

if [[ "${1:-}" == "--print-config" ]]; then
  emit_config
  exit 0
fi

for tool in curl python3; do
  command -v "$tool" >/dev/null 2>&1 || fail "missing prerequisite command: $tool" 2
done
if [[ -z "${RUNTIDE_API_KEY:-}" ]]; then
  fail "RUNTIDE_API_KEY is required (workspace API key, ma_key_...)" 2
fi
if [[ -z "$harness_id" ]]; then
  fail "ACP_HARNESS_ID is required (for example codex, claude-code, omp)" 2
fi
if [[ -z "$command_path" ]]; then
  fail "ACP_COMMAND is required: the absolute path of the installed ACP harness executable (ACP_COMMAND=\"\$(command -v <harness>)\")" 2
fi
[[ "$command_path" == /* ]] || fail "ACP_COMMAND must be an absolute path, got '$command_path'" 2
[[ -x "$command_path" ]] || fail "'$command_path' is not an executable file; install the external ACP harness first" 2
[[ "$cwd" == /* ]] || fail "ACP_CWD must be an absolute path, got '$cwd'" 2

auth_headers=(-H "x-api-key: ${RUNTIDE_API_KEY}" -H "anthropic-beta: managed-agents-2026-04-01" -H "anthropic-version: 2023-06-01")
json_headers=("${auth_headers[@]}" -H "content-type: application/json")

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

# api METHOD PATH BODY OUT ; body empty for GET. Fails with concrete hints.
api() {
  local method="$1" path="$2" body="${3:-}" out="$4"
  local status=0
  if [[ -n "$body" ]]; then
    curl -sS --fail-with-body --max-time 30 -X "$method" "${json_headers[@]}" \
      -d "$body" "$base$path" -o "$out" || status=$?
  else
    curl -sS --fail-with-body --max-time 30 -X "$method" "${auth_headers[@]}" \
      "$base$path" -o "$out" || status=$?
  fi
  if [[ "$status" -eq 7 || "$status" -eq 28 ]]; then
    fail "cannot reach ma-server at $base; start it first (make run-server with MA_ACP_HARNESSES_JSON set, see $0 --print-config)" 3
  elif [[ "$status" -ne 0 ]]; then
    printf 'API request failed: %s %s\nserver response:\n' "$method" "$path" >&2
    cat "$out" >&2 || true
    exit 5
  fi
}

json_field() {
  python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$1" "$2"
}

echo "==> [1/5] verifying harness $harness_id@$harness_version is registered"
api GET /v1/runtide/admin/harnesses "" "$tmp_dir/harnesses.json"
if ! python3 - "$tmp_dir/harnesses.json" "$harness_id" "$harness_version" <<'PY'
import json, sys
body = json.load(open(sys.argv[1]))
want_id, want_version = sys.argv[2], int(sys.argv[3])
for item in body.get("data", []):
    if item.get("id") == want_id and item.get("version") == want_version:
        if not item.get("capabilities", {}).get("server_loop"):
            sys.exit(f"harness {want_id}@{want_version} does not advertise server_loop")
        break
else:
    sys.exit(
        f"harness {want_id}@{want_version} is not registered on the server; "
        "restart ma-server with the printed config, e.g. "
        'MA_ACP_HARNESSES_JSON="$(examples/starter-kits/acp/run_acp_harness.sh --print-config)" '
        "make run-server"
    )
PY
then
  exit 4
fi

echo "==> [2/5] creating agent and binding the harness"
api POST /v1/agents \
  "{\"name\":\"starter-acp-${harness_id}\",\"model\":\"${model}\",\"tools\":[]}" \
  "$tmp_dir/agent.json"
agent_id="$(json_field "$tmp_dir/agent.json" id)"
api PUT "/v1/runtide/admin/agents/${agent_id}/harness" \
  "{\"harness_id\":\"${harness_id}\",\"harness_version\":${harness_version}}" \
  "$tmp_dir/bind.json"
echo "bound agent $agent_id to $harness_id@$harness_version"

echo "==> [3/5] creating environment and session with one initial user message"
api POST /v1/environments '{"name":"starter-acp-environment","config":{"type":"self_hosted"}}' \
  "$tmp_dir/env.json"
environment_id="$(json_field "$tmp_dir/env.json" id)"
api POST /v1/sessions "$(python3 - "$agent_id" "$environment_id" <<'PY'
import json, sys
print(json.dumps({
    "agent": sys.argv[1],
    "environment_id": sys.argv[2],
    "title": "starter ACP harness turn",
    "initial_events": [{
        "type": "user.message",
        "content": [{"type": "text", "text": "Reply with exactly one short sentence confirming this ACP turn."}],
    }],
}))
PY
)" "$tmp_dir/session.json"
session_id="$(json_field "$tmp_dir/session.json" id)"

echo "==> [4/5] waiting up to ${turn_timeout}s for the external harness to answer"
deadline=$((SECONDS + turn_timeout))
status=2
while ((SECONDS < deadline)); do
  api GET "/v1/sessions/${session_id}/events?limit=200&order=asc" "" "$tmp_dir/events.json"
  status=0
  # Exit 0: turn answered. Exit 2: keep polling. Exit 1: terminal failure.
  python3 - "$tmp_dir/events.json" <<'PY' || status=$?
import json, sys
events = json.load(open(sys.argv[1])).get("data", [])
for event in events:
    if event.get("type") == "session.error":
        error = event.get("error", {})
        sys.exit(f"session reported an error event: {error.get('type')}: {error.get('message')}")
    if event.get("type") == "session.status_idle" and \
            event.get("stop_reason", {}).get("type") == "requires_action":
        sys.exit("session paused on a tool approval; set ACP_PERMISSION_MODE=allow_once "
                 "for auto-approval or answer it via user.tool_confirmation (see "
                 "examples/starter-kits/python/hitl_approval.py)")
messages = [e for e in events if e.get("type") == "agent.message"]
if not messages:
    sys.exit(2)
texts = [b.get("text", "") for b in messages[-1].get("content", []) if b.get("type") == "text"]
print("agent: %s" % "\n".join(t for t in texts if t))
PY
  if [[ "$status" -ne 2 ]]; then
    break
  fi
  sleep 0.5
done
if [[ "$status" -eq 2 ]]; then
  fail "timed out waiting for agent.message; check the ma-server log for harness spawn errors ('$command_path')" 5
fi
if [[ "$status" -ne 0 ]]; then
  # The reason was already printed to stderr by the check above.
  exit 5
fi

echo "==> [5/5] one ACP turn completed (session $session_id, harness $harness_id@$harness_version)"
