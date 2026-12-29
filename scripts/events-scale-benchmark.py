#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""E1 session_events scale benchmark scaffold.

Seeds a Workspace with a large `session_events` table, measures paginated and
SSE replay latency through the public HTTP API, and captures
`EXPLAIN (ANALYZE, BUFFERS)` plans for the hot `session_events` queries.

Subcommands:
  seed     Insert a synthetic agent/environment/sessions/events workload into
           an existing bootstrapped Workspace.
  replay   Replay seeded sessions through GET /v1/sessions/{id}/events
           (paginated) and optionally the replay=1 SSE stream.
  explain  Capture EXPLAIN (ANALYZE, BUFFERS) for replay, max-seq, and append
           insert statements against the seeded data.

Requirements: python3 standard library and `psql`. The target Workspace must
already exist (for example from `ma-server bootstrap --workspace-name ...`).
Secrets are only sent as headers and never printed. Output JSON contains
counts, timings, and non-secret identifiers only.
"""

import argparse
import json
import math
import re
import statistics
import subprocess
import sys
import time
import urllib.error
from typing import Optional
import urllib.parse
import urllib.request

BETA = "managed-agents-2026-04-01"
VERSION = "2026-10-21"
SEED_AGENT_PREFIX = "agent_scale_"
SEED_ENV_PREFIX = "env_scale_"
SEED_SESSION_PREFIX = "ses_scale_"

PREFIX_RE = re.compile(r"^[a-z0-9_]{1,32}$")


def sql_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def run_psql(database_url: str, sql: str, *, tuples_only: bool = False) -> str:
    args = ["psql", database_url, "-X", "-q", "-v", "ON_ERROR_STOP=1"]
    if tuples_only:
        args += ["-t", "-A"]
    completed = subprocess.run(args, input=sql, text=True, capture_output=True, check=False)
    if completed.returncode != 0:
        raise SystemExit(f"psql failed ({completed.returncode}): {completed.stderr.strip()}")
    return completed.stdout


def scalar(database_url: str, sql: str) -> str:
    return run_psql(database_url, sql, tuples_only=True).strip()


def validate_prefix(value: str) -> str:
    if not PREFIX_RE.match(value):
        raise SystemExit("--prefix must match ^[a-z0-9_]{1,32}$")
    return value


def session_ids_for(
    database_url: str,
    workspace_id: str,
    prefix: str,
    max_sessions: int,
) -> list[str]:
    pattern = f"{SEED_SESSION_PREFIX}{prefix}_%"
    query = (
        "SELECT id FROM sessions WHERE workspace_id = "
        f"{sql_literal(workspace_id)} AND id LIKE {sql_literal(pattern)} "
        f"ORDER BY id LIMIT {max_sessions};"
    )
    output = scalar(database_url, query)
    return [line for line in output.splitlines() if line.strip()]


def command_seed(args: argparse.Namespace) -> dict:
    prefix = validate_prefix(args.prefix)
    if args.events < 1 or args.sessions < 1:
        raise SystemExit("--events and --sessions must be positive")
    workspace = sql_literal(args.workspace_id)
    exists = scalar(
        args.database_url,
        f"SELECT count(*) FROM workspaces WHERE id = {workspace};",
    )
    if exists != "1":
        raise SystemExit(f"workspace {args.workspace_id!r} does not exist; bootstrap it first")

    agent_id = f"{SEED_AGENT_PREFIX}{prefix}"
    environment_id = f"{SEED_ENV_PREFIX}{prefix}"
    session_pattern = f"{SEED_SESSION_PREFIX}{prefix}_%"
    existing = int(
        scalar(
            args.database_url,
            "SELECT count(*) FROM sessions WHERE workspace_id = "
            f"{workspace} AND id LIKE {sql_literal(session_pattern)};",
        )
    )
    if existing > 0:
        if not args.replace:
            raise SystemExit(
                f"{existing} seeded sessions with prefix {prefix!r} already exist; "
                "pass --replace or choose another --prefix"
            )

    per_session, remainder = divmod(args.events, args.sessions)
    started = time.monotonic()
    statements = ["BEGIN;"]
    if existing > 0:
        statements.append(
            "DELETE FROM sessions WHERE workspace_id = "
            f"{workspace} AND id LIKE {sql_literal(session_pattern)};"
        )
    statements += [
        "INSERT INTO agents (id, workspace_id, name, latest_version) VALUES ("
        f"{sql_literal(agent_id)}, {workspace}, 'events-scale agent', 1) "
        "ON CONFLICT DO NOTHING;",
        "INSERT INTO environments (id, workspace_id, name, config) VALUES ("
        f"{sql_literal(environment_id)}, {workspace}, 'events-scale env', "
        "'{\"type\":\"self_hosted\"}'::jsonb) ON CONFLICT DO NOTHING;",
        "INSERT INTO sessions (id, workspace_id, environment_id, agent_id, agent_version, "
        "agent_snapshot, status, created_at, updated_at) SELECT "
        f"'ses_scale_{prefix}_' || lpad(s::text, 4, '0'), {workspace}, "
        f"{sql_literal(environment_id)}, {sql_literal(agent_id)}, 1, '{{}}'::jsonb, 'idle', "
        "now() - (s || ' hours')::interval, now() - (s || ' hours')::interval "
        f"FROM generate_series(1, {args.sessions}) AS s;",
        "INSERT INTO session_events (workspace_id, session_id, seq, id, thread_id, type, "
        "data, created_at) SELECT "
        f"{workspace}, "
        f"'ses_scale_{prefix}_' || lpad(s::text, 4, '0'), "
        "g, "
        f"'sevt_scale_{prefix}_' || lpad(s::text, 4, '0') || '_' || "
        "lpad(g::text, 9, '0'), "
        "NULL, "
        "CASE WHEN g % 3 = 0 THEN 'agent.thinking' "
        "WHEN g % 3 = 1 THEN 'user.message' ELSE 'agent.message' END, "
        "CASE WHEN g % 3 = 0 THEN jsonb_build_object("
        f"'id', 'sevt_scale_{prefix}_' || lpad(s::text, 4, '0') || '_' || "
        "lpad(g::text, 9, '0'), 'type', 'agent.thinking', "
        "'processed_at', '2026-01-01T00:00:00.000Z') "
        "ELSE jsonb_build_object("
        f"'id', 'sevt_scale_{prefix}_' || lpad(s::text, 4, '0') || '_' || "
        "lpad(g::text, 9, '0'), "
        "'type', CASE WHEN g % 3 = 1 THEN 'user.message' "
        "ELSE 'agent.message' END, "
        "'processed_at', '2026-01-01T00:00:00.000Z', 'content', "
        "jsonb_build_array(jsonb_build_object('type', 'text', "
        "'text', repeat('benchmark event payload ', 16)))) END, "
        "timestamptz '2026-01-01 00:00:00+00' + "
        "((s::bigint * 1000000 + g) || ' seconds')::interval "
        f"FROM generate_series(1, {args.sessions}) AS s "
        "CROSS JOIN LATERAL generate_series("
        f"1, {per_session} + CASE WHEN s <= {remainder} THEN 1 ELSE 0 END) AS g;",
        "COMMIT;",
        "ANALYZE session_events;",
        "ANALYZE sessions;",
    ]
    run_psql(args.database_url, "\n".join(statements))
    elapsed = round(time.monotonic() - started, 3)
    summary = {
        "command": "seed",
        "workspace_id": args.workspace_id,
        "prefix": prefix,
        "requested_events": args.events,
        "sessions": args.sessions,
        "rows": int(
            scalar(
                args.database_url,
                "SELECT count(*) FROM session_events WHERE session_id LIKE "
                f"{sql_literal(session_pattern)};",
            )
        ),
        "session_events_table_bytes": int(
            scalar(
                args.database_url,
                "SELECT pg_total_relation_size('session_events');",
            )
        ),
        "session_events_index_bytes": int(
            scalar(
                args.database_url,
                "SELECT pg_indexes_size('session_events');",
            )
        ),
        "seed_seconds": elapsed,
    }
    return summary


def percentile(values: list[float], fraction: float) -> Optional[float]:
    if not values:
        return None
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, math.ceil(fraction * len(ordered)) - 1))
    return round(ordered[index], 3)


def http_json(url: str, api_key: str, timeout: float) -> tuple[dict, float]:
    request = urllib.request.Request(url)
    request.add_header("x-api-key", api_key)
    request.add_header("anthropic-beta", BETA)
    request.add_header("anthropic-version", VERSION)
    started = time.monotonic()
    with urllib.request.urlopen(request, timeout=timeout) as response:
        body = response.read()
    elapsed_ms = (time.monotonic() - started) * 1000.0
    return json.loads(body), elapsed_ms


def replay_sse(
    base_url: str,
    api_key: str,
    session_id: str,
    expected_events: int,
    timeout: float,
) -> dict:
    url = f"{base_url}/v1/sessions/{session_id}/events/stream?replay=1"
    request = urllib.request.Request(url)
    request.add_header("x-api-key", api_key)
    request.add_header("anthropic-beta", BETA)
    request.add_header("anthropic-version", VERSION)
    started = time.monotonic()
    events = 0
    errors = []
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            for raw_line in response:
                line = raw_line.decode("utf-8", errors="replace").rstrip("\r\n")
                if line.startswith("event: "):
                    event_name = line[len("event: ") :]
                    if event_name == "error":
                        errors.append("stream error frame")
                        break
                    if event_name not in ("event_start",):
                        events += 1
                        if events >= expected_events:
                            break
        if events < expected_events:
            errors.append(f"received {events} of {expected_events} events before stream close")
    except Exception as error:  # noqa: BLE001 - evidence script reports failures
        errors.append(type(error).__name__ + ": " + str(error))
    elapsed_ms = (time.monotonic() - started) * 1000.0
    return {
        "session_id": session_id,
        "events": events,
        "expected_events": expected_events,
        "elapsed_ms": round(elapsed_ms, 3),
        "errors": errors,
    }


def command_replay(args: argparse.Namespace) -> dict:
    prefix = validate_prefix(args.prefix)
    sessions = session_ids_for(
        args.database_url, args.workspace_id, prefix, args.max_sessions
    )
    if not sessions:
        raise SystemExit(f"no seeded sessions found for prefix {prefix!r}")
    base_url = args.base_url.rstrip("/")
    page_latencies: list[float] = []
    session_results: list[dict] = []
    errors: list[str] = []
    sse_results: list[dict] = []
    for session_id in sessions:
        url = f"{base_url}/v1/sessions/{session_id}/events?limit={args.limit}"
        pages = 0
        events = 0
        session_started = time.monotonic()
        session_errors: list[str] = []
        while True:
            try:
                body, elapsed_ms = http_json(url, args.api_key, args.timeout)
            except urllib.error.HTTPError as error:
                session_errors.append(f"HTTP {error.code} on page {pages + 1}")
                break
            except Exception as error:  # noqa: BLE001
                session_errors.append(type(error).__name__ + ": " + str(error))
                break
            page_latencies.append(elapsed_ms)
            pages += 1
            data = body.get("data")
            if not isinstance(data, list):
                session_errors.append("response missing data array")
                break
            events += len(data)
            next_page = body.get("next_page")
            if not next_page:
                break
            url = (
                f"{base_url}/v1/sessions/{session_id}/events?limit={args.limit}"
                f"&page={urllib.parse.quote(str(next_page), safe='')}"
            )
            if args.max_pages and pages >= args.max_pages:
                break
        elapsed_ms = (time.monotonic() - session_started) * 1000.0
        session_results.append(
            {
                "session_id": session_id,
                "pages": pages,
                "events": events,
                "elapsed_ms": round(elapsed_ms, 3),
                "errors": session_errors,
            }
        )
        errors.extend(session_errors)
        if args.include_sse:
            expected = args.expected_events_per_session
            if expected <= 0:
                expected = int(
                    scalar(
                        args.database_url,
                        "SELECT count(*) FROM session_events WHERE session_id = "
                        f"{sql_literal(session_id)};",
                    )
                )
            sse_results.append(
                replay_sse(base_url, args.api_key, session_id, expected, args.timeout)
            )

    summary = {
        "command": "replay",
        "workspace_id": args.workspace_id,
        "prefix": prefix,
        "sessions": len(sessions),
        "limit": args.limit,
        "requests": len(page_latencies),
        "events": sum(result["events"] for result in session_results),
        "errors": errors,
        "page_latency_ms": {
            "p50": percentile(page_latencies, 0.50),
            "p95": percentile(page_latencies, 0.95),
            "p99": percentile(page_latencies, 0.99),
            "max": round(max(page_latencies), 3) if page_latencies else None,
            "mean": round(statistics.fmean(page_latencies), 3)
            if page_latencies
            else None,
        },
        "session_results": session_results,
    }
    if args.include_sse:
        summary["sse_replay"] = sse_results
        summary["sse_errors"] = [error for result in sse_results for error in result["errors"]]
    return summary


def explain_query(args: argparse.Namespace, label: str, sql: str) -> str:
    prefix = sql_literal(f"{SEED_SESSION_PREFIX}{args.prefix}_%")
    workspace = sql_literal(args.workspace_id)
    session_filter = (
        f"workspace_id = {workspace} AND session_id LIKE {prefix}"
    )
    if args.session_id:
        session_filter = f"workspace_id = {workspace} AND session_id = {sql_literal(args.session_id)}"
    rendered = (
        sql.replace("{{WORKSPACE}}", workspace)
        .replace("{{SESSION_FILTER}}", session_filter)
        .replace("{{SESSION_ID}}", sql_literal(args.session_id or ""))
    )
    completed = subprocess.run(
        [
            "psql",
            args.database_url,
            "-X",
            "-q",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            f"EXPLAIN (ANALYZE, BUFFERS) {rendered}",
        ],
        text=True,
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        raise SystemExit(f"EXPLAIN {label} failed: {completed.stderr.strip()}")
    return f"-- {label}\n{completed.stdout}"


def command_explain(args: argparse.Namespace) -> dict:
    prefix = validate_prefix(args.prefix)
    sessions = session_ids_for(args.database_url, args.workspace_id, prefix, 1)
    if not sessions:
        raise SystemExit(f"no seeded sessions found for prefix {prefix!r}")
    session_id = args.session_id or sessions[0]
    args.session_id = session_id
    workspace = sql_literal(args.workspace_id)
    queries = {
        "replay-list": (
            "SELECT workspace_id, session_id, seq, id, thread_id, type AS event_type, data, "
            "primary_visible, created_at FROM session_events WHERE "
            "{{SESSION_FILTER}} AND primary_visible = true AND seq > 0 "
            "ORDER BY seq ASC LIMIT 1001"
        ),
        "max-seq": (
            "SELECT COALESCE(MAX(seq), 0) FROM session_events WHERE session_id = "
            f"{sql_literal(session_id)}"
        ),
        "append-insert": (
            "INSERT INTO session_events (workspace_id, session_id, seq, id, thread_id, type, "
            "data, created_at) VALUES ("
            f"{workspace}, {sql_literal(session_id)}, "
            f"(SELECT COALESCE(MAX(seq), 0) + 1 FROM session_events WHERE session_id = "
            f"{sql_literal(session_id)}), 'sevt_scale_explain_probe', NULL, 'agent.message', "
            "'{\"type\":\"agent.message\",\"content\":[{\"type\":\"text\",\"text\":\"probe\"}]}'::jsonb, "
            "now())"
        ),
    }
    plans = {}
    for label, sql in queries.items():
        if label == "append-insert":
            wrapped = (
                "BEGIN;\n"
                "EXPLAIN (ANALYZE, BUFFERS) "
                + sql
                + ";\nROLLBACK;"
            )
            completed = subprocess.run(
                [
                    "psql",
                    args.database_url,
                    "-X",
                    "-q",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-c",
                    wrapped,
                ],
                text=True,
                capture_output=True,
                check=False,
            )
            if completed.returncode != 0:
                raise SystemExit(f"EXPLAIN {label} failed: {completed.stderr.strip()}")
            plans[label] = f"-- {label}\n{completed.stdout}"
        else:
            plans[label] = explain_query(args, label, sql)
    if args.out_dir:
        import pathlib

        out_dir = pathlib.Path(args.out_dir)
        out_dir.mkdir(parents=True, exist_ok=True)
        for label, text in plans.items():
            (out_dir / f"explain-{label}.txt").write_text(text, encoding="utf-8")
    return {
        "command": "explain",
        "workspace_id": args.workspace_id,
        "prefix": prefix,
        "session_id": session_id,
        "plans": plans,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database-url", default=None)
    parser.add_argument("--out", default="", help="Write the JSON summary to this file.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    seed = subparsers.add_parser("seed", help="Seed synthetic sessions and events.")
    seed.add_argument("--database-url", required=True)
    seed.add_argument("--workspace-id", required=True)
    seed.add_argument("--events", type=int, default=1_000_000)
    seed.add_argument("--sessions", type=int, default=100)
    seed.add_argument("--prefix", default="e1")
    seed.add_argument("--replace", action="store_true")
    seed.add_argument("--out", default=argparse.SUPPRESS)

    replay = subparsers.add_parser("replay", help="Measure paginated/SSE replay latency.")
    replay.add_argument("--base-url", required=True)
    replay.add_argument("--api-key", required=True)
    replay.add_argument("--database-url", required=True)
    replay.add_argument("--workspace-id", required=True)
    replay.add_argument("--prefix", default="e1")
    replay.add_argument("--max-sessions", type=int, default=10)
    replay.add_argument("--limit", type=int, default=1000)
    replay.add_argument("--max-pages", type=int, default=0)
    replay.add_argument("--include-sse", action="store_true")
    replay.add_argument("--expected-events-per-session", type=int, default=0)
    replay.add_argument("--timeout", type=float, default=120.0)
    replay.add_argument("--out", default=argparse.SUPPRESS)

    explain = subparsers.add_parser("explain", help="Capture EXPLAIN plans.")
    explain.add_argument("--database-url", required=True)
    explain.add_argument("--workspace-id", required=True)
    explain.add_argument("--prefix", default="e1")
    explain.add_argument("--session-id", default=None)
    explain.add_argument("--out-dir", default="")
    explain.add_argument("--out", default=argparse.SUPPRESS)
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.command == "seed":
        summary = command_seed(args)
    elif args.command == "replay":
        summary = command_replay(args)
    elif args.command == "explain":
        summary = command_explain(args)
    else:
        parser.error("unknown command")
    text = json.dumps(summary, indent=2, sort_keys=True) + "\n"
    if args.out:
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(text)
    print(text, end="")
    return 0


if __name__ == "__main__":
    sys.exit(main())
