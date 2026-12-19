#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Concurrent harness-turn benchmark with a local streaming mock Anthropic endpoint.

Subcommands:
  mock  - serve POST /v1/messages as a slow chunked SSE text stream.
  run   - create sessions through the public HTTP API, open SSE streams for
          every session, trigger turns simultaneously, and report latency and
          capacity metrics. Intended for local capacity validation, not as a
          deployment benchmark guarantee.

Only the Python standard library is used.
"""

import argparse
import asyncio
import json
import math
import os
import subprocess
import sys
import threading
import time
import urllib.parse

BETA = "managed-agents-2026-04-01"
VERSION = "2026-10-21"
TERMINAL_EVENTS = ("session.status_idle", "session.status_terminated")


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(1, math.ceil(len(ordered) * fraction))
    return ordered[min(rank, len(ordered)) - 1]


class Endpoint:
    def __init__(self, base_url):
        parsed = urllib.parse.urlparse(base_url.rstrip("/"))
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise SystemExit(f"invalid base URL: {base_url!r}")
        self.host = parsed.hostname
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.ssl = parsed.scheme == "https"
        self.prefix = parsed.path.rstrip("/")

    async def open(self):
        return await asyncio.open_connection(self.host, self.port, ssl=self.ssl or None)

    def headers(self, api_key, extra=None):
        headers = {
            "x-api-key": api_key,
            "anthropic-beta": BETA,
            "anthropic-version": VERSION,
            "content-type": "application/json",
        }
        if extra:
            headers.update(extra)
        return headers


async def http_request(
    endpoint, api_key, method, path, body=None, timeout=60.0, extra_headers=None
):
    reader, writer = await asyncio.wait_for(endpoint.open(), timeout)
    try:
        payload = b"" if body is None else json.dumps(body).encode()
        request_headers = {"content-length": str(len(payload)), "connection": "close"}
        if extra_headers:
            request_headers.update(extra_headers)
        headers = endpoint.headers(api_key, request_headers)
        request = f"{method} {endpoint.prefix}{path} HTTP/1.1\r\n"
        request += f"Host: {endpoint.host}:{endpoint.port}\r\n"
        for key, value in headers.items():
            request += f"{key}: {value}\r\n"
        request += "\r\n"
        writer.write(request.encode() + payload)
        await writer.drain()
        head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout)
        lines = head.decode(errors="replace").split("\r\n")
        status = int(lines[0].split(" ", 2)[1])
        headers_out = {}
        for line in lines[1:]:
            if ":" in line:
                key, value = line.split(":", 1)
                headers_out[key.strip().lower()] = value.strip()
        if "content-length" in headers_out:
            raw = await asyncio.wait_for(
                reader.readexactly(int(headers_out["content-length"])), timeout
            )
        else:
            raw = await asyncio.wait_for(reader.read(), timeout)
        return status, headers_out, raw
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def json_request(endpoint, api_key, method, path, body=None, timeout=60.0):
    status, _, raw = await http_request(endpoint, api_key, method, path, body, timeout)
    decoded = json.loads(raw.decode()) if raw else None
    if status >= 400:
        raise RuntimeError(f"{method} {path}: HTTP {status}: {decoded}")
    return decoded


async def handle_mock_connection(reader, writer, args):
    try:
        while True:
            try:
                head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 30)
            except (asyncio.IncompleteReadError, asyncio.TimeoutError):
                break
            lines = head.decode(errors="replace").split("\r\n")
            if not lines or not lines[0]:
                break
            parts = lines[0].split(" ")
            if len(parts) < 2:
                break
            method, path = parts[0], parts[1]
            headers = {}
            for line in lines[1:]:
                if ":" in line:
                    key, value = line.split(":", 1)
                    headers[key.strip().lower()] = value.strip()
            length = int(headers.get("content-length", "0") or 0)
            payload = await reader.readexactly(length) if length else b""
            if method != "POST" or not urllib.parse.urlsplit(path).path.endswith("/messages"):
                body = json.dumps({"type": "error", "error": {"type": "not_found_error", "message": "mock"}}).encode()
                response = (
                    f"HTTP/1.1 404 Not Found\r\nContent-Type: application/json\r\n"
                    f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n"
                ).encode() + body
                writer.write(response)
                await writer.drain()
                break
            try:
                request = json.loads(payload.decode()) if payload else {}
            except json.JSONDecodeError:
                request = {}
            model = request.get("model") or "claude-sonnet-4-6"
            message_id = f"msg_mock_{os.getpid()}_{time.monotonic_ns()}"
            writer.write(
                (
                    "HTTP/1.1 200 OK\r\n"
                    "Content-Type: text/event-stream\r\n"
                    "Cache-Control: no-cache\r\n"
                    "Connection: close\r\n"
                    "Transfer-Encoding: chunked\r\n\r\n"
                ).encode()
            )
            await writer.drain()

            async def send(event_name, data):
                frame = f"event: {event_name}\ndata: {json.dumps(data)}\n\n".encode()
                writer.write(f"{len(frame):x}\r\n".encode() + frame + b"\r\n")
                await writer.drain()

            await send(
                "message_start",
                {
                    "type": "message_start",
                    "message": {
                        "id": message_id,
                        "type": "message",
                        "role": "assistant",
                        "content": [],
                        "model": model,
                        "stop_reason": None,
                        "stop_sequence": None,
                        "usage": {"input_tokens": 16, "output_tokens": 0},
                    },
                },
            )
            await send(
                "content_block_start",
                {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
            )
            chunks = max(1, args.chunks)
            interval = args.stream_seconds / chunks
            for index in range(chunks):
                await asyncio.sleep(interval)
                await send(
                    "content_block_delta",
                    {
                        "type": "content_block_delta",
                        "index": 0,
                        "delta": {"type": "text_delta", "text": f"tok{index} "},
                    },
                )
            await send("content_block_stop", {"type": "content_block_stop", "index": 0})
            await send(
                "message_delta",
                {
                    "type": "message_delta",
                    "delta": {"stop_reason": "end_turn", "stop_sequence": None},
                    "usage": {"output_tokens": chunks},
                },
            )
            await send("message_stop", {"type": "message_stop"})
            writer.write(b"0\r\n\r\n")
            await writer.drain()
            break
    except Exception:
        pass
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def run_mock(args):
    server = await asyncio.start_server(
        lambda reader, writer: handle_mock_connection(reader, writer, args),
        host=args.host,
        port=args.port,
        backlog=8192,
        reuse_address=True,
    )
    print(f"mock Anthropic endpoint listening on http://{args.host}:{args.port}", flush=True)
    async with server:
        await server.serve_forever()


class ResourceSampler:
    def __init__(self, pid):
        self.pid = pid
        self.peak_rss_kb = None
        self.peak_fds = None
        self._stop = threading.Event()
        self._thread = None

    def _sample(self):
        if not self.pid:
            return
        try:
            output = subprocess.check_output(
                ["ps", "-o", "rss=", "-p", str(self.pid)], text=True, stderr=subprocess.DEVNULL
            ).strip()
            if output:
                rss = int(output.split()[0])
                self.peak_rss_kb = max(self.peak_rss_kb or 0, rss)
        except Exception:
            pass
        try:
            output = subprocess.check_output(
                ["lsof", "-nP", "-p", str(self.pid)], text=True, stderr=subprocess.DEVNULL
            )
            fds = max(0, len(output.splitlines()) - 1)
            self.peak_fds = max(self.peak_fds or 0, fds)
        except Exception:
            pass

    def start(self):
        if not self.pid:
            return
        self._sample()

        def loop():
            while not self._stop.wait(0.5):
                self._sample()

        self._thread = threading.Thread(target=loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)
        self._sample()
        return {"peak_rss_kb": self.peak_rss_kb, "peak_fds": self.peak_fds}


async def fetch_metrics(endpoint, api_key, metrics_token=None):
    extra_headers = {}
    if metrics_token:
        extra_headers["authorization"] = f"Bearer {metrics_token}"
    status, _, raw = await http_request(
        endpoint, api_key, "GET", "/metrics", None, 10.0, extra_headers
    )
    if status != 200:
        raise RuntimeError(
            f"/metrics: HTTP {status}: {raw.decode(errors='replace')[:200]}"
        )
    metrics = {}
    for line in raw.decode(errors="replace").splitlines():
        if line.startswith("#") or not line.strip():
            continue
        parts = line.rsplit(" ", 1)
        if len(parts) == 2:
            try:
                metrics[parts[0]] = float(parts[1])
            except ValueError:
                pass
    return metrics


async def read_sse_turn(reader, started, timeout):
    first_token = None
    buffer = b""
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("turn timed out")
        try:
            chunk = await asyncio.wait_for(reader.read(65536), remaining)
        except asyncio.TimeoutError as error:
            raise TimeoutError("turn timed out") from error
        if not chunk:
            raise RuntimeError("SSE stream closed before terminal status")
        buffer += chunk
        while b"\n\n" in buffer:
            raw, buffer = buffer.split(b"\n\n", 1)
            event_name = None
            data_lines = []
            for line in raw.decode(errors="replace").splitlines():
                if line.startswith("event:"):
                    event_name = line[6:].strip()
                elif line.startswith("data:"):
                    data_lines.append(line[5:].strip())
            if not data_lines:
                continue
            try:
                data = json.loads("\n".join(data_lines))
            except json.JSONDecodeError:
                continue
            if event_name == "event_delta" and first_token is None:
                delta = data.get("delta", {})
                if delta.get("type") == "content_delta":
                    first_token = time.monotonic() - started
            if event_name in TERMINAL_EVENTS:
                return first_token, time.monotonic() - started
            if event_name == "error":
                raise RuntimeError(f"SSE error frame: {' '.join(data_lines)}")


async def run_benchmark(args):
    endpoint = Endpoint(args.base_url)
    sampler = ResourceSampler(args.server_pid)
    sampler.start()
    session_ids = []
    try:
        agent = await json_request(
            endpoint,
            args.api_key,
            "POST",
            "/v1/agents",
            {"name": "harness-concurrency-agent", "model": args.model},
        )
        environment = await json_request(
            endpoint,
            args.api_key,
            "POST",
            "/v1/environments",
            {"name": "harness-concurrency-env", "config": {"type": "self_hosted"}},
        )

        create_semaphore = asyncio.Semaphore(max(1, args.setup_concurrency))

        async def create_session(index):
            async with create_semaphore:
                session = await json_request(
                    endpoint,
                    args.api_key,
                    "POST",
                    "/v1/sessions",
                    {
                        "agent": agent["id"],
                        "environment_id": environment["id"],
                        "metadata": {"bench": "harness-concurrency", "index": str(index)},
                    },
                )
                return session["id"]

        session_ids = await asyncio.gather(
            *(create_session(index) for index in range(args.sessions))
        )
        before = await fetch_metrics(endpoint, args.api_key, args.metrics_token)

        async def start_reader(session_id):
            # Open every SSE subscription before triggering any turn.
            reader, writer = await asyncio.wait_for(endpoint.open(), args.timeout)
            path = (
                f"/v1/sessions/{session_id}/events/stream?"
                + urllib.parse.urlencode({"event_deltas[]": "agent.message"})
            )
            headers = endpoint.headers(
                args.api_key, {"accept": "text/event-stream", "connection": "close"}
            )
            request = (
                f"GET {endpoint.prefix}{path} HTTP/1.1\r\n"
                f"Host: {endpoint.host}:{endpoint.port}\r\n"
            )
            for key, value in headers.items():
                request += f"{key}: {value}\r\n"
            request += "\r\n"
            writer.write(request.encode())
            await writer.drain()
            head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), args.timeout)
            status = int(head.decode(errors="replace").split("\r\n", 1)[0].split(" ", 2)[1])
            if status >= 400:
                writer.close()
                raise RuntimeError(f"SSE subscribe HTTP {status}")
            return reader, writer

        # Reuse (reader, writer) pairs for turn measurement.
        pairs = await asyncio.gather(*(start_reader(sid) for sid in session_ids))
        stream_started = asyncio.Event()

        async def measured_turn(index, session_id, pair):
            reader, writer = pair
            try:
                await stream_started.wait()
                started = time.monotonic()
                await json_request(
                    endpoint,
                    args.api_key,
                    "POST",
                    f"/v1/sessions/{session_id}/events",
                    {
                        "events": [
                            {
                                "type": "user.message",
                                "content": [{"type": "text", "text": "benchmark turn"}],
                            }
                        ]
                    },
                    args.timeout,
                )
                first_token, completion = await read_sse_turn(reader, started, args.timeout)
                if first_token is None:
                    first_token = completion
                return first_token, completion, None
            except Exception as error:  # noqa: BLE001 - record per-session failure
                return None, None, f"{type(error).__name__}: {error}"
            finally:
                writer.close()

        tasks = [
            asyncio.create_task(measured_turn(index, session_id, pair))
            for index, (session_id, pair) in enumerate(zip(session_ids, pairs))
        ]
        run_started = time.monotonic()
        stream_started.set()
        results = await asyncio.gather(*tasks)
        run_elapsed = time.monotonic() - run_started
        after = await fetch_metrics(endpoint, args.api_key, args.metrics_token)
        resources = sampler.stop()
        first_times = [r[0] for r in results if r[2] is None]
        completions = [r[1] for r in results if r[2] is None]
        errors = [r[2] for r in results if r[2] is not None]
        checks_delta = after.get("runtide_harness_interrupt_checks_total", 0.0) - before.get(
            "runtide_harness_interrupt_checks_total", 0.0
        )
        db_checks_delta = after.get(
            "runtide_harness_interrupt_db_checks_total", 0.0
        ) - before.get("runtide_harness_interrupt_db_checks_total", 0.0)
        result = {
            "mode": "harness-concurrency",
            "sessions": args.sessions,
            "stream_seconds": args.stream_seconds,
            "elapsed_seconds": round(run_elapsed, 4),
            "succeeded": len(completions),
            "errors": len(errors),
            "error_samples": errors[:5],
            "first_token_ms": {
                "p50": round(percentile(first_times, 0.50) * 1000, 3),
                "p99": round(percentile(first_times, 0.99) * 1000, 3),
            },
            "completion_ms": {
                "p50": round(percentile(completions, 0.50) * 1000, 3),
                "p99": round(percentile(completions, 0.99) * 1000, 3),
            },
            "interrupt_checks_delta": int(checks_delta),
            "interrupt_db_checks_delta": int(db_checks_delta),
            "interrupt_check_qps": round(checks_delta / max(run_elapsed, 1e-9), 2),
            "interrupt_db_check_qps": round(db_checks_delta / max(run_elapsed, 1e-9), 2),
            "interrupt_db_ratio": round(
                db_checks_delta / max(checks_delta, 1.0), 4
            ),
            "metrics": {
                "harness_runs_total": after.get("runtide_harness_runs_total"),
                "http_errors_total": after.get("runtide_http_errors_total"),
                "primary_pool_size": after.get(
                    'runtide_db_pool_connections{pool="primary",state="size"}'
                ),
                "primary_pool_idle": after.get(
                    'runtide_db_pool_connections{pool="primary",state="idle"}'
                ),
                "primary_pool_max": after.get(
                    'runtide_db_pool_connections{pool="primary",state="max"}'
                ),
            },
            "server_resources": resources,
        }
        print(json.dumps(result, indent=2, sort_keys=True))
    finally:
        if args.cleanup:
            async def delete_session(session_id):
                try:
                    await json_request(
                        endpoint, args.api_key, "DELETE", f"/v1/sessions/{session_id}", None, 30.0
                    )
                except Exception:
                    pass

            await asyncio.gather(*(delete_session(sid) for sid in session_ids))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)

    mock = sub.add_parser("mock", help="run the local slow SSE mock model server")
    mock.add_argument("--host", default="127.0.0.1")
    mock.add_argument("--port", type=int, default=18080)
    mock.add_argument("--stream-seconds", type=float, default=4.0)
    mock.add_argument("--chunks", type=int, default=8)

    run = sub.add_parser("run", help="run concurrent harness turns")
    run.add_argument("--base-url", default=os.environ.get("MA_BENCH_BASE_URL", "http://127.0.0.1:8080"))
    run.add_argument("--api-key", default=os.environ.get("MA_BENCH_API_KEY"))
    run.add_argument("--sessions", type=int, default=100)
    run.add_argument("--model", default="claude-sonnet-4-6")
    run.add_argument("--stream-seconds", type=float, default=4.0)
    run.add_argument("--timeout", type=float, default=120.0)
    run.add_argument("--setup-concurrency", type=int, default=32)
    run.add_argument("--server-pid", type=int, default=None)
    run.add_argument("--metrics-token", default=os.environ.get("MA_METRICS_TOKEN"))
    run.add_argument("--no-cleanup", action="store_true")

    args = parser.parse_args()
    if args.command == "mock":
        asyncio.run(run_mock(args))
    else:
        if not args.api_key:
            parser.error("--api-key or MA_BENCH_API_KEY is required")
        args.cleanup = not args.no_cleanup
        asyncio.run(run_benchmark(args))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
