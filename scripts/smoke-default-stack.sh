#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
#
# Repeatable default-stack acceptance smoke for a running Runtide deployment.
#
# It verifies the probes, then creates an agent (with the built-in
# agent_toolset_20260401 toolset), reuses or creates a self-hosted environment,
# creates a session with an initial user.message, consumes the session SSE
# stream (falling back to the paginated event log), and validates the observable
# event contract: user.message, status/run events, assistant output, tool
# events when required, and a terminal session status.
#
# Required environment:
#   MA_API_KEY               Workspace API key (ma_key_...)
#
# Optional environment:
#   MA_BASE_URL              Server base URL (default: http://127.0.0.1:8080)
#   SMOKE_MODEL              Agent model (default: claude-sonnet-4-6)
#   SMOKE_ENVIRONMENT_ID     Existing environment to use; when omitted the
#                            script creates a self-hosted environment and warns
#                            that worker tool execution requires attaching a
#                            worker to it
#   SMOKE_ENVIRONMENT_NAME   Name for a created environment
#                            (default: default-stack-smoke-env-<timestamp>-<pid>)
#   SMOKE_AGENT_NAME         Name for the created agent
#                            (default: default-stack-smoke-agent-<timestamp>-<pid>)
#   SMOKE_PROMPT             Prompt sent as the initial user.message (defaults
#                            to a short text reply, or a bash tool request when
#                            SMOKE_REQUIRE_TOOL=true)
#   SMOKE_TIMEOUT_SECONDS    Seconds to wait for a terminal session status
#                            (default: 120)
#   SMOKE_REQUIRE_TOOL       true/false (default: false); when true, requires a
#                            polling worker on the environment and matching
#                            agent.tool_use, user.tool_result (worker path), and
#                            non-error agent.tool_result evidence
#   MA_METRICS_TOKEN         Optional bearer token; when set, /metrics must
#                            return 200 with Authorization: Bearer <token>
#
# Requirements: bash, curl, and python3 (standard library only).
#
# Local quickstart example:
#   scripts/quickstart.sh
#   export MA_BASE_URL=http://127.0.0.1:8080
#   export MA_API_KEY=ma_key_...
#   scripts/smoke-default-stack.sh
#   # Against the quickstart ma-worker, also validate sandbox tool execution:
#   SMOKE_REQUIRE_TOOL=true scripts/smoke-default-stack.sh
#
# Target deployment example:
#   MA_BASE_URL=https://runtide.example.com \
#   MA_API_KEY="$RUNTIDE_API_KEY" \
#   MA_METRICS_TOKEN="$RUNTIDE_METRICS_TOKEN" \
#   SMOKE_ENVIRONMENT_ID=env_... \
#   SMOKE_MODEL=claude-sonnet-4-6 \
#   SMOKE_REQUIRE_TOOL=true \
#   scripts/smoke-default-stack.sh
#
# This smoke creates resources (an agent, optionally an environment, and a
# session); it does not delete them. It exercises one small session turn and
# does not prove model-provider capacity, throughput, or quota headroom.
set -euo pipefail

base_url="${MA_BASE_URL:-http://127.0.0.1:8080}"
base_url="${base_url%/}"
api_key="${MA_API_KEY:-}"
model="${SMOKE_MODEL:-claude-sonnet-4-6}"
environment_id="${SMOKE_ENVIRONMENT_ID:-}"
environment_name="${SMOKE_ENVIRONMENT_NAME:-}"
agent_name="${SMOKE_AGENT_NAME:-}"
timeout_seconds="${SMOKE_TIMEOUT_SECONDS:-120}"
metrics_token="${MA_METRICS_TOKEN:-}"
require_tool_raw="${SMOKE_REQUIRE_TOOL:-false}"

if [[ -z "$api_key" ]]; then
  echo "MA_API_KEY is required" >&2
  exit 2
fi
if [[ "$base_url" != http://* && "$base_url" != https://* ]]; then
  echo "MA_BASE_URL must start with http:// or https://" >&2
  exit 2
fi
if [[ ! "$timeout_seconds" =~ ^[1-9][0-9]*$ ]]; then
  echo "SMOKE_TIMEOUT_SECONDS must be a positive integer" >&2
  exit 2
fi
case "$(printf '%s' "$require_tool_raw" | tr '[:upper:]' '[:lower:]')" in
  true | 1 | yes) require_tool=true ;;
  false | 0 | no) require_tool=false ;;
  *)
    echo "SMOKE_REQUIRE_TOOL must be true or false" >&2
    exit 2
    ;;
esac
if ! command -v curl >/dev/null 2>&1; then
  echo "curl is required" >&2
  exit 2
fi
if ! command -v python3 >/dev/null 2>&1; then
  echo "python3 is required" >&2
  exit 2
fi

run_suffix="$(date -u +%Y%m%d%H%M%S)-$$"
environment_name="${environment_name:-default-stack-smoke-env-${run_suffix}}"
agent_name="${agent_name:-default-stack-smoke-agent-${run_suffix}}"

prompt="${SMOKE_PROMPT:-}"
if [[ -z "$prompt" ]]; then
  if [[ "$require_tool" == true ]]; then
    prompt="Use the bash tool to run: printf smoke-ok. Then reply with the command output."
  else
    prompt="Reply with one short sentence confirming the Runtide smoke session is working."
  fi
fi

auth_headers=(
  -H "x-api-key: ${api_key}"
  -H "anthropic-beta: managed-agents-2026-04-01"
  -H "anthropic-version: 2023-06-01"
)
json_headers=("${auth_headers[@]}" -H "content-type: application/json")

tmp_dir="$(mktemp -d)"
trap 'rm -rf "$tmp_dir"' EXIT

print_bounded_body() {
  local label="$1" file="$2"
  if [[ -s "$file" ]]; then
    echo "${label} response body (bounded):" >&2
    head -c 4096 -- "$file" >&2 || true
    if [[ "$(wc -c < "$file" | tr -d '[:space:]')" -gt 4096 ]]; then
      echo >&2
      echo "... [truncated]" >&2
    else
      echo >&2
    fi
  else
    echo "${label} response body: <empty>" >&2
  fi
}

http_request() {
  local method="$1" path="$2" body_file="$3" out="$4"
  local code_file="$tmp_dir/http_code"
  local rc=0
  local args=(-sS --connect-timeout 5 --max-time 30 -X "$method" -o "$out" -w '%{http_code}')
  if [[ -n "$body_file" ]]; then
    curl "${args[@]}" "${json_headers[@]}" --data-binary "@${body_file}" \
      "${base_url}${path}" > "$code_file" || rc=$?
  else
    curl "${args[@]}" "${auth_headers[@]}" "${base_url}${path}" > "$code_file" || rc=$?
  fi
  if ((rc != 0)); then
    echo "error: ${method} ${path} failed (curl exit ${rc})" >&2
    exit 1
  fi
  local code
  code="$(tr -d '[:space:]' < "$code_file")"
  if [[ ! "$code" =~ ^2[0-9][0-9]$ ]]; then
    echo "error: ${method} ${path} returned HTTP ${code}" >&2
    print_bounded_body "${method} ${path}" "$out"
    exit 1
  fi
}

check_status_probe() {
  local path="$1" expected="$2"
  local file="$tmp_dir/probe_${path//\//_}.json"
  local code rc=0
  code="$(curl -sS --connect-timeout 5 --max-time 15 -o "$file" -w '%{http_code}' \
    "${base_url}${path}")" || rc=$?
  if ((rc != 0)); then
    echo "error: GET ${path} failed (curl exit ${rc})" >&2
    exit 1
  fi
  if [[ "$code" != "200" ]]; then
    echo "error: GET ${path} returned HTTP ${code}" >&2
    print_bounded_body "GET ${path}" "$file"
    exit 1
  fi
  python3 - "$file" "$expected" "$path" <<'PY'
import json
import sys

file_path, expected, path = sys.argv[1:4]
raw = open(file_path, "rb").read()
try:
    body = json.loads(raw)
except Exception as exc:
    print(f"error: GET {path} returned invalid JSON: {exc}", file=sys.stderr)
    print("body: " + raw[:2048].decode("utf-8", "replace"), file=sys.stderr)
    sys.exit(1)
if not isinstance(body, dict) or body.get("status") != expected:
    print(f"error: GET {path} did not report status {expected!r}", file=sys.stderr)
    print("body: " + raw[:2048].decode("utf-8", "replace"), file=sys.stderr)
    sys.exit(1)
PY
}

extract_id() {
  local file="$1" label="$2"
  python3 - "$file" "$label" <<'PY'
import json
import sys

file_path, label = sys.argv[1:3]
raw = open(file_path, "rb").read()
try:
    body = json.loads(raw)
except Exception as exc:
    print(f"error: {label} response was not valid JSON: {exc}", file=sys.stderr)
    print("body: " + raw[:2048].decode("utf-8", "replace"), file=sys.stderr)
    sys.exit(1)
value = body.get("id") if isinstance(body, dict) else None
if not isinstance(value, str) or not value:
    print(f"error: {label} response did not include an id", file=sys.stderr)
    print("body: " + raw[:2048].decode("utf-8", "replace"), file=sys.stderr)
    sys.exit(1)
print(value)
PY
}

echo "==> checking probes at ${base_url}"
check_status_probe /healthz ok
check_status_probe /readyz ready
if [[ -n "$metrics_token" ]]; then
  metrics_file="$tmp_dir/metrics.txt"
  metrics_rc=0
  metrics_code="$(curl -sS --connect-timeout 5 --max-time 30 -o "$metrics_file" \
    -w '%{http_code}' -H "Authorization: Bearer ${metrics_token}" \
    "${base_url}/metrics")" || metrics_rc=$?
  if ((metrics_rc != 0)); then
    echo "error: GET /metrics failed (curl exit ${metrics_rc})" >&2
    exit 1
  fi
  if [[ "$metrics_code" != "200" ]]; then
    echo "error: GET /metrics returned HTTP ${metrics_code} with the configured bearer token" >&2
    print_bounded_body "GET /metrics" "$metrics_file"
    exit 1
  fi
  echo "    healthz ok, readyz ready, metrics 200"
else
  echo "    healthz ok, readyz ready (metrics check skipped: MA_METRICS_TOKEN not set)"
fi

if [[ -n "$environment_id" ]]; then
  echo "==> using environment ${environment_id}"
  http_request GET "/v1/environments/${environment_id}" "" "$tmp_dir/environment.json"
else
  echo "==> creating self-hosted environment ${environment_name}"
  python3 - "$tmp_dir/environment_request.json" "$environment_name" <<'PY'
import json
import sys

out_path, name = sys.argv[1:3]
with open(out_path, "w", encoding="utf-8") as handle:
    json.dump({"name": name, "config": {"type": "self_hosted"}}, handle)
PY
  http_request POST /v1/environments "$tmp_dir/environment_request.json" \
    "$tmp_dir/environment.json"
  environment_id="$(extract_id "$tmp_dir/environment.json" "POST /v1/environments")"
  echo "note: created self-hosted environment ${environment_id}; worker tool execution requires attaching a worker (issue an environment key and start ma-worker for this environment)" >&2
fi

if [[ "$require_tool" == true ]]; then
  echo "==> verifying a worker is polling environment ${environment_id}"
  http_request GET "/v1/environments/${environment_id}/work/stats" "" \
    "$tmp_dir/work_stats.json"
  if ! python3 - "$tmp_dir/work_stats.json" "$environment_id" <<'PY'
import json
import sys

file_path, environment_id = sys.argv[1:3]
raw = open(file_path, "rb").read()
try:
    body = json.loads(raw)
except Exception as exc:
    print(f"error: work stats response was not valid JSON: {exc}", file=sys.stderr)
    print("body: " + raw[:2048].decode("utf-8", "replace"), file=sys.stderr)
    sys.exit(1)
workers = body.get("workers_polling") if isinstance(body, dict) else None
if not isinstance(workers, int) or workers <= 0:
    print(
        f"error: no worker is connected to environment {environment_id} "
        "(workers_polling is 0 or null); attach ma-worker to this environment "
        "before running with SMOKE_REQUIRE_TOOL=true",
        file=sys.stderr,
    )
    sys.exit(1)
print(f"    workers polling: {workers}")
PY
  then
    exit 1
  fi
fi

echo "==> creating agent ${agent_name} (model ${model})"
python3 - "$tmp_dir/agent_request.json" "$agent_name" "$model" <<'PY'
import json
import sys

out_path, name, model = sys.argv[1:4]
with open(out_path, "w", encoding="utf-8") as handle:
    json.dump(
        {
            "name": name,
            "model": model,
            "tools": [{"type": "agent_toolset_20260401"}],
        },
        handle,
    )
PY
http_request POST /v1/agents "$tmp_dir/agent_request.json" "$tmp_dir/agent.json"
agent_id="$(extract_id "$tmp_dir/agent.json" "POST /v1/agents")"

echo "==> creating session and initial user.message"
printf '%s' "$prompt" > "$tmp_dir/prompt.txt"
python3 - "$tmp_dir/session_request.json" "$agent_id" "$environment_id" \
  "$tmp_dir/prompt.txt" <<'PY'
import json
import sys

out_path, agent_id, environment_id, prompt_path = sys.argv[1:5]
with open(prompt_path, "r", encoding="utf-8") as handle:
    text = handle.read()
with open(out_path, "w", encoding="utf-8") as handle:
    json.dump(
        {
            "agent": agent_id,
            "environment_id": environment_id,
            "title": "default-stack-smoke",
            "initial_events": [
                {
                    "type": "user.message",
                    "content": [{"type": "text", "text": text}],
                }
            ],
        },
        handle,
    )
PY
http_request POST /v1/sessions "$tmp_dir/session_request.json" "$tmp_dir/session.json"
session_id="$(extract_id "$tmp_dir/session.json" "POST /v1/sessions")"
echo "    session: ${session_id}"

echo "==> streaming session events (timeout ${timeout_seconds}s)"
python3 - "$base_url" "$session_id" "$timeout_seconds" "$require_tool" \
  "$environment_id" "$agent_id" "$model" <<'PY'
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

base, session_id, timeout_raw, require_raw, environment_id, agent_id, model = sys.argv[1:8]
timeout_seconds = int(timeout_raw)
require_tool = require_raw == "true"
api_key = os.environ.get("MA_API_KEY", "")
deadline = time.monotonic() + timeout_seconds
TERMINAL_TYPES = ("session.status_idle", "session.status_terminated")
events_path = f"/v1/sessions/{urllib.parse.quote(session_id, safe='')}/events"


def bounded(raw, limit=4096):
    if isinstance(raw, bytes):
        text = raw[:limit].decode("utf-8", "replace")
        if len(raw) > limit:
            text += f"\n... [truncated {len(raw) - limit} bytes]"
        return text
    text = str(raw)
    if len(text) > limit:
        return text[:limit] + f"\n... [truncated {len(text) - limit} characters]"
    return text


def fail(message, body=None):
    print(f"error: {message}", file=sys.stderr)
    if body:
        print(f"response body: {bounded(body)}", file=sys.stderr)
    raise SystemExit(1)


class HttpError(Exception):
    def __init__(self, status, body):
        super().__init__(f"HTTP {status}")
        self.status = status
        self.body = body


def open_get(url, accept, timeout):
    request = urllib.request.Request(
        url,
        headers={
            "x-api-key": api_key,
            "anthropic-beta": "managed-agents-2026-04-01",
            "anthropic-version": "2023-06-01",
            "accept": accept,
        },
        method="GET",
    )
    try:
        return urllib.request.urlopen(request, timeout=timeout)
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read(65536)
        except Exception:
            body = b""
        raise HttpError(exc.code, body) from None


def event_type(event):
    value = event.get("type")
    return value if isinstance(value, str) else ""


def error_summary(event):
    error = event.get("error")
    if isinstance(error, dict):
        parts = []
        for key in ("type", "message"):
            value = error.get(key)
            if isinstance(value, str):
                parts.append(f"{key}={value}")
        if parts:
            return "; ".join(parts)
    try:
        return bounded(json.dumps(event), 1024)
    except Exception:
        return "unserializable session.error event"


def check_fatal_events(events):
    for event in events:
        kind = event_type(event)
        if kind == "session.error":
            fail(f"session reported session.error ({error_summary(event)})")
        if kind == "session.deleted":
            fail("session.deleted observed before the smoke finished")


def terminal_event(events):
    found = None
    for event in events:
        if event_type(event) in TERMINAL_TYPES:
            found = event
    return found


def fetch_event_log():
    events = []
    page = None
    for _ in range(1000):
        params = {"limit": "200", "order": "asc"}
        if page is not None:
            params["page"] = page
        url = f"{base}{events_path}?{urllib.parse.urlencode(params)}"
        try:
            with open_get(url, "application/json", 20.0) as response:
                raw = response.read()
        except HttpError as exc:
            fail(f"GET session events returned HTTP {exc.status}", exc.body)
        except (urllib.error.URLError, OSError, TimeoutError) as exc:
            raise ConnectionError(str(getattr(exc, "reason", exc))) from None
        try:
            payload = json.loads(raw)
        except Exception as exc:
            fail(f"GET session events returned invalid JSON: {exc}", raw)
        if not isinstance(payload, dict):
            fail("GET session events returned a non-object JSON body", raw)
        data = payload.get("data")
        if not isinstance(data, list):
            fail("GET session events response is missing a data array", raw)
        events.extend(item for item in data if isinstance(item, dict))
        next_page = payload.get("next_page")
        if next_page is None or next_page == "":
            return events
        if not isinstance(next_page, str):
            fail("GET session events returned an invalid next_page cursor", raw)
        page = next_page
    fail("GET session events pagination exceeded 1000 pages")


stream_url = f"{base}{events_path}/stream?replay=1"
sse_event_keys = set()
sse_terminal = None
sse_source = None
last_stream_error = None
last_poll_error = None
stream_connect_failures = 0

while sse_terminal is None and time.monotonic() < deadline:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        break
    try:
        response = open_get(
            stream_url,
            "text/event-stream",
            max(0.5, min(remaining, 20.0)),
        )
    except HttpError as exc:
        fail(f"GET event stream returned HTTP {exc.status}", exc.body)
    except (urllib.error.URLError, OSError, TimeoutError) as exc:
        reason = getattr(exc, "reason", exc)
        last_stream_error = str(reason)
        stream_connect_failures += 1
        if stream_connect_failures == 1:
            print(
                f"event stream connect failed ({last_stream_error}); retrying",
                file=sys.stderr,
            )
        if stream_connect_failures >= 3:
            print(
                "event stream unavailable; falling back to session event polling",
                file=sys.stderr,
            )
            break
        time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
        continue

    event_name = None
    data_lines = []
    frame_seq = None
    try:
        with response:
            while sse_terminal is None:
                if time.monotonic() >= deadline:
                    break
                try:
                    raw_line = response.readline()
                except (OSError, TimeoutError):
                    break
                if not raw_line:
                    break
                line = raw_line.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":
                    if data_lines:
                        data_text = "\n".join(data_lines)
                        try:
                            payload = json.loads(data_text)
                        except Exception as exc:
                            fail(f"event stream sent an invalid JSON frame: {exc}", data_text)
                        if not isinstance(payload, dict):
                            fail("event stream sent a non-object JSON frame", data_text)
                        kind = (
                            payload.get("type")
                            if isinstance(payload.get("type"), str)
                            else (event_name or "")
                        )
                        if event_name == "error" or kind == "error":
                            detail = payload.get("error", payload)
                            fail(
                                "event stream sent an error frame",
                                detail if isinstance(detail, str) else json.dumps(detail),
                            )
                        if kind == "session.error":
                            fail(f"session reported session.error ({error_summary(payload)})")
                        if kind == "session.deleted":
                            fail("session.deleted observed before the smoke finished")
                        key = payload.get("id")
                        if not isinstance(key, str) or not key:
                            key = f"seq:{frame_seq}" if frame_seq else f"frame:{len(sse_event_keys)}"
                        if key not in sse_event_keys:
                            sse_event_keys.add(key)
                            if kind in TERMINAL_TYPES:
                                sse_terminal = kind
                                sse_source = "sse"
                    event_name = None
                    data_lines = []
                    frame_seq = None
                    continue
                if line.startswith(":"):
                    continue
                field, separator, value = line.partition(":")
                if separator and value.startswith(" "):
                    value = value[1:]
                if field == "event":
                    event_name = value
                elif field == "data":
                    data_lines.append(value)
                elif field == "id":
                    frame_seq = value
    except (OSError, TimeoutError):
        pass
    if sse_terminal is None:
        # The stream closed or timed out before a terminal frame; poll the
        # canonical event log for the rest of the deadline.
        break

if sse_terminal is None:
    poll_failure_reported = False
    while time.monotonic() < deadline:
        try:
            polled = fetch_event_log()
        except ConnectionError as exc:
            last_poll_error = str(exc)
            if not poll_failure_reported:
                print(
                    f"session event poll failed ({last_poll_error}); retrying",
                    file=sys.stderr,
                )
                poll_failure_reported = True
            time.sleep(min(0.25, max(0.0, deadline - time.monotonic())))
            continue
        check_fatal_events(polled)
        terminal = terminal_event(polled)
        if terminal is not None:
            sse_terminal = event_type(terminal)
            sse_source = "event_log"
            break
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(0.25, remaining))

if sse_terminal is None:
    details = []
    if last_stream_error:
        details.append(f"last stream error: {last_stream_error}")
    if last_poll_error:
        details.append(f"last event poll error: {last_poll_error}")
    suffix = f" ({'; '.join(details)})" if details else ""
    fail(
        f"timed out after {timeout_seconds}s waiting for session {session_id} "
        f"to reach session.status_idle or session.status_terminated{suffix}"
    )

final_deadline = max(deadline, time.monotonic() + 5.0)
while True:
    try:
        events = fetch_event_log()
        break
    except ConnectionError as exc:
        if time.monotonic() >= final_deadline:
            fail(f"could not fetch final session event log: {exc}")
        time.sleep(0.25)

check_fatal_events(events)

counts = {}
for event in events:
    kind = event_type(event)
    if kind:
        counts[kind] = counts.get(kind, 0) + 1

user_message_count = counts.get("user.message", 0)
status_run_count = counts.get("session.status_running", 0) + counts.get(
    "session.status_rescheduled", 0
)
terminal_count = sum(counts.get(kind, 0) for kind in TERMINAL_TYPES)
assistant_count = counts.get("agent.message", 0)
tool_use_count = counts.get("agent.tool_use", 0)
tool_result_count = counts.get("agent.tool_result", 0)
worker_tool_result_count = counts.get("user.tool_result", 0)

if user_message_count < 1:
    fail("event contract missing user.message")
if status_run_count < 1:
    fail(
        "event contract missing session.status_running or session.status_rescheduled"
    )
if terminal_count < 1:
    fail(
        "event contract missing terminal session.status_idle or session.status_terminated"
    )


def message_text(event):
    content = event.get("content")
    if isinstance(content, str):
        return content
    parts = []
    if isinstance(content, list):
        for block in content:
            if isinstance(block, dict):
                block_type = block.get("type")
                if block_type in (None, "text") and isinstance(block.get("text"), str):
                    parts.append(block["text"])
    if not parts and isinstance(event.get("text"), str):
        parts.append(event["text"])
    return "\n".join(parts)


user_indices = [
    index for index, event in enumerate(events) if event_type(event) == "user.message"
]
assistant_entries = [
    (index, event)
    for index, event in enumerate(events)
    if event_type(event) == "agent.message"
]
if assistant_count < 1:
    fail("missing assistant output: no agent.message event observed")
nonempty_assistants = [
    (index, message_text(event))
    for index, event in assistant_entries
    if message_text(event).strip()
]
if not nonempty_assistants:
    fail("missing assistant output: agent.message events contained no text")
initial_user_index = user_indices[0]
final_assistant_index = nonempty_assistants[-1][0]
if final_assistant_index < initial_user_index:
    fail("missing assistant output: no assistant message after user.message")

tool_names = sorted(
    {
        event.get("name")
        for event in events
        if event_type(event) == "agent.tool_use"
        and isinstance(event.get("name"), str)
    }
)

if require_tool:
    if tool_use_count < 1:
        fail(
            "SMOKE_REQUIRE_TOOL=true but no agent.tool_use event was observed; "
            "check SMOKE_PROMPT and model tool-calling support"
        )
    tool_use_ids = {
        event.get("id")
        for event in events
        if event_type(event) == "agent.tool_use"
        and isinstance(event.get("id"), str)
    }
    worker_result_ids = {
        event.get("tool_use_id")
        for event in events
        if event_type(event) == "user.tool_result"
        and isinstance(event.get("tool_use_id"), str)
    }
    matched_worker_ids = tool_use_ids & worker_result_ids
    if not matched_worker_ids:
        fail(
            f"SMOKE_REQUIRE_TOOL=true but no worker tool result (user.tool_result) "
            f"matched an agent.tool_use; attach ma-worker to environment "
            f"{environment_id} and verify sandbox execution"
        )
    agent_results = {}
    for event in events:
        if event_type(event) == "agent.tool_result":
            tool_use_id = event.get("tool_use_id")
            if isinstance(tool_use_id, str) and tool_use_id in matched_worker_ids:
                agent_results.setdefault(tool_use_id, []).append(
                    not bool(event.get("is_error"))
                )
    if not agent_results:
        fail(
            "worker posted user.tool_result but the server recorded no matching "
            "agent.tool_result"
        )
    successful_ids = sorted(
        tool_use_id
        for tool_use_id, results in agent_results.items()
        if any(results)
    )
    if not successful_ids:
        fail("worker tool results were all errors; sandbox tool execution did not succeed")
    last_tool_result_index = max(
        index
        for index, event in enumerate(events)
        if event_type(event) == "agent.tool_result"
        and event.get("tool_use_id") in successful_ids
    )
    if final_assistant_index < last_tool_result_index:
        fail("missing final assistant message after worker tool result")

terminal_type = event_type(terminal_event(events)) or sse_terminal
print(f"session: {session_id}")
print(f"agent: {agent_id} environment: {environment_id} model: {model}")
print(
    "events: "
    f"total={len(events)} user.message={user_message_count} "
    f"status_run={status_run_count} terminal={terminal_count} "
    f"agent.message={assistant_count}"
)
tool_summary = (
    f"tools: agent.tool_use={tool_use_count} "
    f"agent.tool_result={tool_result_count} user.tool_result={worker_tool_result_count}"
)
if tool_names:
    tool_summary += f" names={','.join(tool_names)}"
print(tool_summary)
print(f"stream: observed={len(sse_event_keys)} terminal_via={sse_source or 'event_log'}")
print(f"terminal: {terminal_type}")
print("default-stack smoke passed")
PY
