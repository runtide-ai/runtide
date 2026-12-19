#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Measure SSE reconnect and Last-Event-ID replay latency against running servers.

Each iteration creates a session, verifies live fan-out, drops the stream, appends
new events, then reconnects with Last-Event-ID and measures time-to-first-frame
and time-to-full-catch-up. It also measures replaying a larger history after a
disconnect. Subscribers connect to --base-url and appends go to
--append-base-url when provided.

Only the Python standard library is used.
"""

import argparse
import http.client
import json
import math
import time
import urllib.parse

BETA = "managed-agents-2026-04-01"
VERSION = "2026-10-21"


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(1, math.ceil(len(ordered) * fraction))
    return ordered[min(rank, len(ordered)) - 1]


def summarize(values):
    return {
        "samples": len(values),
        "p50": round(percentile(values, 0.50), 3),
        "p95": round(percentile(values, 0.95), 3),
        "p99": round(percentile(values, 0.99), 3),
        "max": round(max(values, default=0.0), 3),
    }


class Api:
    def __init__(self, base_url, api_key, timeout=30.0):
        parsed = urllib.parse.urlparse(base_url.rstrip("/"))
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise SystemExit(f"invalid base URL: {base_url!r}")
        self.host = parsed.hostname
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.ssl = parsed.scheme == "https"
        self.prefix = parsed.path.rstrip("/")
        self.api_key = api_key
        self.timeout = timeout

    def connect(self):
        connection = http.client.HTTPSConnection(
            self.host, self.port, timeout=self.timeout
        ) if self.ssl else http.client.HTTPConnection(
            self.host, self.port, timeout=self.timeout
        )
        return connection

    def headers(self, extra=None):
        headers = {
            "x-api-key": self.api_key,
            "anthropic-beta": BETA,
            "anthropic-version": VERSION,
            "content-type": "application/json",
        }
        if extra:
            headers.update(extra)
        return headers

    def request(self, method, path, body=None):
        payload = None if body is None else json.dumps(body).encode()
        connection = self.connect()
        try:
            connection.request(method, f"{self.prefix}{path}", body=payload, headers=self.headers())
            response = connection.getresponse()
            raw = response.read()
            decoded = json.loads(raw.decode()) if raw else None
            if response.status >= 400:
                raise RuntimeError(f"{method} {path}: HTTP {response.status}: {decoded}")
            return decoded
        finally:
            connection.close()

    def open_stream(self, path, last_event_id=None):
        extra = {"accept": "text/event-stream"}
        if last_event_id is not None:
            extra["last-event-id"] = str(last_event_id)
        connection = self.connect()
        connection.request("GET", f"{self.prefix}{path}", headers=self.headers(extra))
        response = connection.getresponse()
        if response.status >= 400:
            body = response.read().decode(errors="replace")
            connection.close()
            raise RuntimeError(f"SSE {path}: HTTP {response.status}: {body}")
        return connection, response


def read_frames(response, count, timeout):
    """Read `count` canonical SSE frames and return (received_at, event, seq, data)."""
    frames = []
    buffer = b""
    deadline = time.monotonic() + timeout
    while len(frames) < count:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"timed out after {len(frames)}/{count} frames")
        chunk = response.read1(4096)
        if not chunk:
            raise RuntimeError(f"stream closed after {len(frames)}/{count} frames")
        buffer += chunk
        while b"\n\n" in buffer:
            raw, buffer = buffer.split(b"\n\n", 1)
            event_name = None
            frame_id = None
            data_lines = []
            for line in raw.decode(errors="replace").splitlines():
                if line.startswith("event:"):
                    event_name = line[6:].strip()
                elif line.startswith("id:"):
                    frame_id = line[3:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].strip())
            if not data_lines:
                continue
            try:
                data = json.loads("\n".join(data_lines))
            except json.JSONDecodeError:
                continue
            if event_name == "error":
                raise RuntimeError(f"SSE error frame: {' '.join(data_lines)}")
            frames.append((time.perf_counter(), event_name, frame_id, data))
            if len(frames) == count:
                break
    return frames


def verify_sequence(frames, expected_first_seq, label):
    for offset, (_received, event_name, frame_id, _data) in enumerate(frames):
        expected = str(expected_first_seq + offset)
        if event_name != "user.interrupt" or frame_id != expected:
            raise RuntimeError(
                f"{label}: expected user.interrupt seq {expected}, got event={event_name!r} id={frame_id!r}"
            )


def append_batch(append_api, session_id, batch):
    response = append_api.request(
        "POST",
        f"/v1/sessions/{session_id}/events",
        {"events": [{"type": "user.interrupt"} for _ in range(batch)]},
    )
    if len(response.get("data", [])) != batch:
        raise RuntimeError(f"append returned {len(response.get('data', []))} events, expected {batch}")


def measure_stream(api, path, expected_seq, count, timeout, label):
    started = time.perf_counter()
    connection, response = api.open_stream(path, last_event_id=expected_seq - 1)
    try:
        frames = read_frames(response, count, timeout)
    finally:
        connection.close()
    verify_sequence(frames, expected_seq, label)
    first_ms = (frames[0][0] - started) * 1000.0
    catchup_ms = (frames[-1][0] - started) * 1000.0
    return first_ms, catchup_ms


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True)
    parser.add_argument("--append-base-url", default=None)
    parser.add_argument("--api-key", required=True)
    parser.add_argument("--sessions", type=int, default=10)
    parser.add_argument("--batch", type=int, default=4)
    parser.add_argument("--history-batches", type=int, default=5)
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--no-cleanup", action="store_true")
    args = parser.parse_args()
    if args.sessions < 1 or args.batch < 1 or args.history_batches < 1:
        parser.error("--sessions, --batch, and --history-batches must be positive")

    api = Api(args.base_url, args.api_key, timeout=args.timeout)
    append_api = (
        Api(args.append_base_url, args.api_key, timeout=args.timeout)
        if args.append_base_url
        else api
    )
    agent = api.request("POST", "/v1/agents", {"name": "sse-resume-agent", "model": "claude-sonnet-4-6"})
    environment = api.request(
        "POST",
        "/v1/environments",
        {"name": "sse-resume-env", "config": {"type": "self_hosted"}},
    )
    reconnect_first = []
    reconnect_total = []
    replay_first = []
    replay_total = []
    errors = []
    sessions = []
    try:
        for index in range(args.sessions):
            session = api.request(
                "POST",
                "/v1/sessions",
                {
                    "agent": agent["id"],
                    "environment_id": environment["id"],
                    "metadata": {"bench": "sse-resume", "index": str(index)},
                },
            )
            session_id = session["id"]
            sessions.append(session_id)
            try:
                # Live stream receives the first batch, then disconnects.
                connection, response = api.open_stream(
                    f"/v1/sessions/{session_id}/events/stream?replay=1"
                )
                try:
                    append_batch(append_api, session_id, args.batch)
                    frames = read_frames(response, args.batch, args.timeout)
                finally:
                    connection.close()
                verify_sequence(frames, 1, "initial live stream")

                # Events appended while disconnected are recovered with Last-Event-ID.
                append_batch(append_api, session_id, args.batch)
                first_ms, catchup_ms = measure_stream(
                    api,
                    f"/v1/sessions/{session_id}/events/stream",
                    args.batch + 1,
                    args.batch,
                    args.timeout,
                    "reconnect",
                )
                reconnect_first.append(first_ms)
                reconnect_total.append(catchup_ms)

                # Append a longer history while disconnected, then replay it.
                history = args.batch * args.history_batches
                for _ in range(args.history_batches):
                    append_batch(append_api, session_id, args.batch)
                first_ms, catchup_ms = measure_stream(
                    api,
                    f"/v1/sessions/{session_id}/events/stream",
                    2 * args.batch + 1,
                    history,
                    args.timeout,
                    "history replay",
                )
                replay_first.append(first_ms)
                replay_total.append(catchup_ms)
            except Exception as error:  # noqa: BLE001 - report per-session failures
                errors.append(f"session {index}: {type(error).__name__}: {error}")
    finally:
        if not args.no_cleanup:
            for session_id in sessions:
                try:
                    api.request("DELETE", f"/v1/sessions/{session_id}")
                except Exception:
                    pass
    result = {
        "mode": "sse-resume",
        "sessions": args.sessions,
        "batch": args.batch,
        "history_events": args.batch * args.history_batches,
        "subscriber_base_url": args.base_url,
        "append_base_url": args.append_base_url or args.base_url,
        "succeeded": args.sessions - len(errors),
        "errors": len(errors),
        "error_samples": errors[:5],
        "reconnect": {
            "first_frame_ms": summarize(reconnect_first),
            "catchup_ms": summarize(reconnect_total),
        },
        "history_replay": {
            "first_frame_ms": summarize(replay_first),
            "catchup_ms": summarize(replay_total),
        },
    }
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
