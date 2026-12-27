#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Repeatable HTTP load generator for Runtide's control-plane hot paths.

Modes:
  append     - append user.message (default) or user.interrupt event batches.
  sse        - subscribe multiple SSE readers per session, append events, and
               measure canonical fan-out delivery latency.
  turn       - send one user.message turn and wait for the terminal session
               status event on the session SSE stream.
  work-poll  - create self-hosted environment work items and measure concurrent
               GET /v1/environments/{id}/work/poll claims using an environment
               service key (created with a workspace admin key unless
               --environment-key and --environment-id are supplied).
  heartbeat  - claim/ack work items and measure POST .../work/{id}/heartbeat
               calls with claim-bound session tokens (or --work-id /
               --work-token for an already-acked item).
  rate-limit - temporarily configure a workspace requests_per_minute limit
               through the admin limits API, send requests until 429 responses
               are observed, then restore the original limits. Requires a
               workspace admin-scoped API key.
  kms-vault  - create/update/read vault credentials that exercise the KMS
               envelope-encryption path (requires vault/credential write scopes
               and a configured KMS provider).

Environment/work IDs and keys can be supplied with --environment-id,
--environment-key, --work-id, --work-token, --rate-limit-per-minute, and
--requests. work-poll and heartbeat fixtures create self-hosted sessions and
post a user.message event to enqueue work, so isolate or disable real model
calls just as with append mode. Secrets are only sent as auth headers and are
never printed; the JSON summary contains request metrics and non-secret
identifiers only.

Examples:
  work-poll:  --mode work-poll --environment-id env_ID --environment-key "$MA_ENV_KEY"
              --work-items 100 --concurrency 8
  heartbeat:  --mode heartbeat --environment-id env_ID --work-id work_ID
              --work-token "$MA_SESSION_TOKEN" --events-per-session 50
  rate-limit: --mode rate-limit --rate-limit-per-minute 60 --requests 120 --concurrency 4
  kms-vault:  --mode kms-vault --sessions 1 --events-per-session 100 --concurrency 8
              [--vault-id vault_ID]

The script intentionally uses only the public HTTP API and Python's standard
library so it can run against local Docker or a deployed stack.
"""

import argparse
import base64
import http.client
import json
import math
import multiprocessing
import os
import queue
import re
import socket
import ssl
import statistics
import subprocess
import threading
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from multiprocessing.connection import wait as wait_connections

BETA = "managed-agents-2026-04-01"
VERSION = "2026-10-21"
_HTTP_STATUS_RE = re.compile(r"\bHTTP (\d{3})\b")


class Api:
    def __init__(self, base_url, api_key, timeout=30.0, bearer=False):
        parsed = urllib.parse.urlparse(base_url.rstrip("/"))
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise SystemExit(f"invalid --base-url: {base_url!r}")
        self.base_url = parsed
        self.api_key = api_key
        self.bearer = bearer
        self.timeout = timeout
        self.ssl_context = ssl.create_default_context() if parsed.scheme == "https" else None
        self._local = threading.local()
        self._connections = set()
        self._connections_lock = threading.Lock()

    def connect(self):
        if self.base_url.scheme == "https":
            return http.client.HTTPSConnection(
                self.base_url.netloc,
                timeout=self.timeout,
                context=self.ssl_context,
            )
        return http.client.HTTPConnection(self.base_url.netloc, timeout=self.timeout)

    def _thread_connection(self):
        connection = getattr(self._local, "connection", None)
        if connection is None:
            connection = self.connect()
            self._local.connection = connection
            with self._connections_lock:
                self._connections.add(connection)
        return connection

    def _discard_thread_connection(self):
        connection = getattr(self._local, "connection", None)
        if connection is None:
            return
        self._local.connection = None
        with self._connections_lock:
            self._connections.discard(connection)
        try:
            connection.close()
        except OSError:
            pass

    def close(self):
        with self._connections_lock:
            connections = list(self._connections)
            self._connections.clear()
        for connection in connections:
            try:
                connection.close()
            except OSError:
                pass
        self._local.connection = None

    def headers(self, extra=None):
        if self.bearer:
            headers = {
                "authorization": f"Bearer {self.api_key}",
                "anthropic-beta": BETA,
                "anthropic-version": VERSION,
                "content-type": "application/json",
            }
        else:
            headers = {
                "x-api-key": self.api_key,
                "anthropic-beta": BETA,
                "anthropic-version": VERSION,
                "content-type": "application/json",
            }
        if extra:
            headers.update(extra)
        return headers

    def raw_request(self, method, path, body=None, headers=None, timeout=None):
        payload = None if body is None else json.dumps(body).encode()
        request_headers = self.headers(headers)
        # Reuse one keep-alive connection per worker thread. Idempotent
        # requests get one reconnect attempt when a pooled connection was
        # closed while idle. Mutating requests are never retried.
        attempts = 2 if method in ("GET", "HEAD", "DELETE") else 1
        for attempt in range(attempts):
            connection = self._thread_connection()
            connection.timeout = self.timeout if timeout is None else timeout
            started = time.perf_counter()
            try:
                connection.request(method, path, body=payload, headers=request_headers)
                response = connection.getresponse()
                data = response.read()
                elapsed = time.perf_counter() - started
            except TimeoutError:
                self._discard_thread_connection()
                raise
            except (http.client.HTTPException, OSError):
                self._discard_thread_connection()
                if attempt + 1 < attempts:
                    continue
                raise
            break

        if response.will_close:
            self._discard_thread_connection()
        response_headers = {key.lower(): value for key, value in response.getheaders()}
        decoded = json.loads(data.decode()) if data else None
        return response.status, response_headers, decoded, elapsed

    def request(self, method, path, body=None, headers=None, timeout=None):
        status, _headers, decoded, elapsed = self.raw_request(
            method, path, body=body, headers=headers, timeout=timeout
        )
        if status >= 400:
            raise RuntimeError(f"{method} {path}: HTTP {status}: {decoded}")
        return decoded, elapsed

    def create_agent(self, prefix="bench"):
        agent, _ = self.request(
            "POST",
            "/v1/agents",
            {"name": f"{prefix}-agent", "model": "claude-sonnet-4-6"},
        )
        return agent["id"]

    def create_environment(self, prefix="bench"):
        environment, _ = self.request(
            "POST",
            "/v1/environments",
            {"name": f"{prefix}-environment", "config": {"type": "self_hosted"}},
        )
        return environment["id"]

    def create_sessions(self, agent_id, environment_id, sessions, prefix="bench"):
        created = []
        for index in range(sessions):
            session, _ = self.request(
                "POST",
                "/v1/sessions",
                {
                    "agent": agent_id,
                    "environment_id": environment_id,
                    "metadata": {"bench": prefix, "index": str(index)},
                },
            )
            created.append(session["id"])
        return created

    def create_fixture(self, sessions, prefix="bench"):
        agent_id = self.create_agent(prefix)
        environment_id = self.create_environment(prefix)
        return self.create_sessions(agent_id, environment_id, sessions, prefix)

    def delete_sessions(self, session_ids):
        """Delete sessions and return cleanup failure statistics.

        Cleanup continues after an individual failure and records only error
        types and HTTP status codes, so response bodies and identifiers are
        not copied into benchmark results.
        """
        error_counts = {}
        failed = 0
        for session_id in session_ids:
            try:
                self.request("DELETE", f"/v1/sessions/{session_id}")
            except Exception as error:  # noqa: BLE001 - cleanup must continue
                failed += 1
                status = None
                if isinstance(error, RuntimeError):
                    match = _HTTP_STATUS_RE.search(str(error))
                    if match:
                        status = int(match.group(1))
                key = (type(error).__name__, status)
                error_counts[key] = error_counts.get(key, 0) + 1
        errors = [
            {
                "type": error_type,
                **({"status": status} if status is not None else {}),
                "count": count,
            }
            for (error_type, status), count in sorted(
                error_counts.items(),
                key=lambda item: (item[0][0], item[0][1] or 0),
            )
        ]
        return {"attempted": len(session_ids), "failed": failed, "errors": errors}


def percentile(values, fraction):
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = max(1, math.ceil(len(ordered) * fraction))
    return ordered[min(rank, len(ordered)) - 1]


def summarize_with_elapsed(latencies, count, elapsed):
    elapsed = max(elapsed, 1e-9)
    return {
        "count": count,
        "elapsed_seconds": round(elapsed, 4),
        "throughput_per_second": round(count / elapsed, 2),
        "latency_ms": {
            "p50": round(percentile(latencies, 0.50) * 1000, 3),
            "p95": round(percentile(latencies, 0.95) * 1000, 3),
            "p99": round(percentile(latencies, 0.99) * 1000, 3),
            "max": round(max(latencies, default=0.0) * 1000, 3),
        },
    }


def summarize(latencies, count, started):
    return summarize_with_elapsed(latencies, count, time.perf_counter() - started)


def _append_event(event_type, index):
    if event_type == "user.message":
        return {
            "type": "user.message",
            "content": [{"type": "text", "text": f"performance benchmark event {index}"}],
        }
    return {"type": "user.interrupt"}


def _append_load(api, args, session_ids):
    def append_batch(session_id):
        latencies = []
        total = 0
        for _ in range(args.events_per_session):
            batch = [_append_event(args.append_event, index) for index in range(args.batch)]
            _, elapsed = api.request(
                "POST",
                f"/v1/sessions/{session_id}/events",
                {"events": batch},
            )
            latencies.append(elapsed)
            total += args.batch
        return latencies, total

    started = time.perf_counter()
    cpu_started = time.process_time()
    latencies = []
    total = 0
    if session_ids:
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [
                pool.submit(append_batch, session_id)
                for session_id in session_ids
            ]
            for future in as_completed(futures):
                result_latencies, result_total = future.result()
                latencies.extend(result_latencies)
                total += result_total
    finished = time.perf_counter()
    cpu_finished = time.process_time()
    return {
        "latencies": latencies,
        "count": total,
        "elapsed": finished - started,
        "cpu_seconds": cpu_finished - cpu_started,
    }


def _parse_sse_frame(raw):
    """Split one SSE frame into its event name and data payload lines."""
    event_name = None
    data_lines = []
    for line in raw.decode(errors="replace").splitlines():
        if line.startswith("event:"):
            event_name = line[6:].strip()
        elif line.startswith("data:"):
            data_lines.append(line[5:].strip())
    return event_name, data_lines


def read_sse_frames(api, path, expected, ready_queue, results, timeout):
    connection = api.connect()
    connection.timeout = timeout
    try:
        connection.request("GET", path, headers=api.headers({"accept": "text/event-stream"}))
        response = connection.getresponse()
        if response.status >= 400:
            body = response.read().decode(errors="replace")
            raise RuntimeError(f"SSE {path}: HTTP {response.status}: {body}")
        ready_queue.put(True)
        buffer = b""
        frames = []
        deadline = time.monotonic() + timeout
        while len(frames) < expected and time.monotonic() < deadline:
            chunk = response.read1(4096)
            if not chunk:
                break
            buffer += chunk
            while b"\n\n" in buffer:
                raw, buffer = buffer.split(b"\n\n", 1)
                event_name, data_lines = _parse_sse_frame(raw)
                if not data_lines:
                    continue
                try:
                    data = json.loads("\n".join(data_lines))
                except json.JSONDecodeError:
                    continue
                frames.append((time.monotonic(), event_name, data))
        results.put((path, frames))
    except Exception as error:  # noqa: BLE001 - report benchmark reader failures
        results.put((path, error))
    finally:
        connection.close()


def _setup_sse(api, args, session_ids):
    readers = []
    ready = queue.Queue()
    results = queue.Queue()
    for session_id in session_ids:
        for _ in range(args.subscribers):
            path = f"/v1/sessions/{session_id}/events/stream?replay=1"
            thread = threading.Thread(
                target=read_sse_frames,
                args=(api, path, args.events_per_session, ready, results, args.timeout),
                daemon=True,
            )
            thread.start()
            readers.append(path)
    for _ in readers:
        try:
            ready.get(timeout=args.timeout)
        except queue.Empty as error:
            raise RuntimeError("SSE subscriber did not become ready") from error
    return readers, results


def _sse_publish_and_collect(api, args, session_ids, readers, results):
    started = time.perf_counter()
    cpu_started = time.process_time()
    sent_at = {}
    publish_api = (
        Api(args.append_base_url, args.api_key, timeout=args.timeout)
        if args.append_base_url
        else api
    )
    try:
        for session_id in session_ids:
            for _ in range(args.events_per_session):
                response, _ = publish_api.request(
                    "POST",
                    f"/v1/sessions/{session_id}/events",
                    {"events": [{"type": "user.interrupt"}]},
                )
                event_id = response["data"][0]["id"]
                sent_at[event_id] = time.monotonic()

        latencies = []
        delivered = 0
        for _ in readers:
            path, payload = results.get(timeout=args.timeout)
            if isinstance(payload, Exception):
                raise payload
            for received_at, event_name, data in payload:
                if event_name != "user.interrupt":
                    continue
                event_id = data.get("id")
                if event_id in sent_at:
                    latencies.append(max(0.0, received_at - sent_at[event_id]))
                    delivered += 1
    finally:
        if publish_api is not api:
            publish_api.close()
    finished = time.perf_counter()
    cpu_finished = time.process_time()
    return {
        "latencies": latencies,
        "count": delivered,
        "elapsed": finished - started,
        "cpu_seconds": cpu_finished - cpu_started,
    }


_TURN_TERMINAL_EVENTS = ("session.status_idle", "session.status_terminated")


def _read_turn_status(stream, response, started, session_id, timeout):
    """Read stream frames until a terminal session status arrives."""
    deadline = time.monotonic() + timeout
    stream_socket = getattr(stream, "sock", None)
    buffer = b""
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"session {session_id} did not become idle")
        if stream_socket is not None:
            stream_socket.settimeout(remaining)
        try:
            chunk = response.read1(4096)
        except (TimeoutError, socket.timeout) as error:
            raise TimeoutError(f"session {session_id} did not become idle") from error
        if not chunk:
            raise RuntimeError(f"session {session_id} stream closed before completion")
        buffer += chunk
        while b"\n\n" in buffer:
            raw, buffer = buffer.split(b"\n\n", 1)
            event_name, data_lines = _parse_sse_frame(raw)
            if event_name in _TURN_TERMINAL_EVENTS:
                return time.perf_counter() - started
            if event_name == "error":
                detail = " ".join(data_lines)
                raise RuntimeError(f"session {session_id} stream error: {detail}")


def _turn_load(api, args, session_ids):
    def run_single_turn(session_id):
        stream = api.connect()
        stream.timeout = args.timeout
        try:
            stream.request(
                "GET",
                f"/v1/sessions/{session_id}/events/stream",
                headers=api.headers({"accept": "text/event-stream"}),
            )
            response = stream.getresponse()
            if response.status >= 400:
                body = response.read().decode(errors="replace")
                raise RuntimeError(f"SSE stream: HTTP {response.status}: {body}")
            # The server subscribes before it sends response headers, so the
            # append below cannot miss the terminal status frame.
            started = time.perf_counter()
            api.request(
                "POST",
                f"/v1/sessions/{session_id}/events",
                {
                    "events": [
                        {
                            "type": "user.message",
                            "content": [{"type": "text", "text": "performance smoke turn"}],
                        }
                    ]
                },
            )
            return _read_turn_status(stream, response, started, session_id, args.timeout)
        finally:
            stream.close()

    started = time.perf_counter()
    cpu_started = time.process_time()
    latencies = []
    if session_ids:
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [
                pool.submit(run_single_turn, session_id)
                for session_id in session_ids
            ]
            for future in as_completed(futures):
                latencies.append(future.result())
    finished = time.perf_counter()
    cpu_finished = time.process_time()
    return {
        "latencies": latencies,
        "count": len(latencies),
        "elapsed": finished - started,
        "cpu_seconds": cpu_finished - cpu_started,
    }


def _decode_poll_secret(secret):
    if not isinstance(secret, str) or not secret:
        raise RuntimeError("poll response did not include a work secret")
    try:
        padded = secret + "=" * (-len(secret) % 4)
        payload = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
        token = payload.get("sessions_token")
    except (ValueError, json.JSONDecodeError) as error:
        raise RuntimeError("poll response secret is not valid base64url JSON") from error
    if not isinstance(token, str) or not token:
        raise RuntimeError("poll response secret is missing sessions_token")
    return token


def _normalize_bearer_token(value):
    if value.startswith("ma_st_") or value.startswith("ma_env_"):
        return value
    return _decode_poll_secret(value)


def _trigger_session_work(api, session_id):
    api.request(
        "POST",
        f"/v1/sessions/{session_id}/events",
        {
            "events": [
                {
                    "type": "user.message",
                    "content": [
                        {
                            "type": "text",
                            "text": "performance benchmark work queue item",
                        }
                    ],
                }
            ]
        },
    )


def _admin_create_environment_key(api, environment_id):
    try:
        issued, _ = api.request(
            "POST",
            f"/v1/runtide/admin/environments/{environment_id}/keys",
            {},
        )
    except RuntimeError as error:
        raise RuntimeError(
            "creating a benchmark environment key requires a workspace admin API key "
            "or pass --environment-id --environment-key: " + str(error)
        ) from error
    if not isinstance(issued, dict) or not issued.get("key") or not issued.get("id"):
        raise RuntimeError("admin environment key response did not include key and id")
    return issued


def _create_work_fixture(api, args, count):
    if count < 1:
        raise RuntimeError("work benchmark requires at least one work item")
    created_environment = False
    environment_id = args.environment_id
    if not environment_id:
        environment_id = api.create_environment(f"{args.mode}-bench")
        created_environment = True
    agent_id = api.create_agent(f"{args.mode}-bench")
    session_ids = api.create_sessions(
        agent_id, environment_id, count, f"{args.mode}-bench"
    )
    for session_id in session_ids:
        _trigger_session_work(api, session_id)
    environment_key = args.environment_key
    environment_key_id = None
    if not environment_key:
        issued = _admin_create_environment_key(api, environment_id)
        environment_key = issued["key"]
        environment_key_id = issued["id"]
    return {
        "environment_id": environment_id,
        "created_environment": created_environment,
        "environment_key": environment_key,
        "environment_key_id": environment_key_id,
        "session_ids": session_ids,
    }


def _cleanup_work_fixture(api, args, fixture, work_ids):
    cleanup = None
    if args.cleanup and work_ids:
        environment_api = Api(
            api.base_url.geturl(),
            fixture["environment_key"],
            timeout=args.timeout,
            bearer=True,
        )
        try:
            for work_id in work_ids:
                try:
                    environment_api.request(
                        "POST",
                        f"/v1/environments/{fixture['environment_id']}/work/{work_id}/stop",
                        {"force": True},
                    )
                except Exception:
                    pass
        finally:
            environment_api.close()
    if args.cleanup:
        cleanup = api.delete_sessions(fixture["session_ids"])
    if fixture.get("environment_key_id"):
        try:
            api.request(
                "DELETE",
                f"/v1/runtide/admin/environments/{fixture['environment_id']}/keys/"
                f"{fixture['environment_key_id']}",
            )
        except Exception:
            pass
    return cleanup


def _claim_work_items(args, fixture):
    environment_id = fixture["environment_id"]
    session_ids = set(fixture["session_ids"])
    poll_api = Api(
        args.base_url,
        fixture["environment_key"],
        timeout=args.timeout,
        bearer=True,
    )
    claims = {}
    attempts = 0
    max_attempts = len(session_ids) * 3 + 5
    try:
        while len(claims) < len(session_ids) and attempts < max_attempts:
            worker_id = f"{args.worker_id or 'bench-worker'}-claim-{attempts}"
            response, _ = poll_api.request(
                "GET",
                f"/v1/environments/{environment_id}/work/poll",
                headers={"anthropic-worker-id": worker_id},
            )
            attempts += 1
            if not isinstance(response, dict) or not response.get("id"):
                continue
            work_id = response["id"]
            session_id = (response.get("data") or {}).get("id")
            if session_id not in session_ids:
                raise RuntimeError(
                    "environment returned work not created by this benchmark; "
                    "use a fresh self-hosted environment"
                )
            token = _decode_poll_secret(response.get("secret"))
            poll_api.request(
                "POST",
                f"/v1/environments/{environment_id}/work/{work_id}/ack",
                headers={"anthropic-worker-id": worker_id},
            )
            claims[session_id] = {
                "work_id": work_id,
                "token": token,
                "worker_id": worker_id,
            }
        if len(claims) < len(session_ids):
            raise RuntimeError(
                "could not claim all benchmark work items; ensure the environment is "
                "active and self_hosted (config.type=self_hosted)"
            )
    finally:
        poll_api.close()
    return claims


def _work_poll_load(api, args, fixture, session_ids):
    environment_id = fixture["environment_id"]
    poll_api = Api(
        args.base_url,
        fixture["environment_key"],
        timeout=args.timeout,
        bearer=True,
    )
    base_worker = args.worker_id or "bench-worker"

    def poll_one(index):
        worker_id = f"{base_worker}-{index}-{threading.get_ident()}"
        params = []
        if args.block_ms:
            params.append(("block_ms", str(args.block_ms)))
        if args.reclaim_older_than_ms:
            params.append(("reclaim_older_than_ms", str(args.reclaim_older_than_ms)))
        path = f"/v1/environments/{environment_id}/work/poll"
        if params:
            path += "?" + urllib.parse.urlencode(params)
        response, elapsed = poll_api.request(
            "GET", path, headers={"anthropic-worker-id": worker_id}
        )
        claimed = isinstance(response, dict) and response.get("id") is not None
        return elapsed, claimed, response.get("id") if claimed else None

    started = time.perf_counter()
    cpu_started = time.process_time()
    latencies = []
    claimed_work = []
    empty = 0
    try:
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [
                pool.submit(poll_one, index)
                for index in range(len(session_ids))
            ]
            for future in as_completed(futures):
                elapsed, claimed, work_id = future.result()
                latencies.append(elapsed)
                if claimed:
                    claimed_work.append(work_id)
                else:
                    empty += 1
        finished = time.perf_counter()
        cpu_finished = time.process_time()
        if args.cleanup:
            for work_id in claimed_work:
                try:
                    poll_api.request(
                        "POST",
                        f"/v1/environments/{environment_id}/work/{work_id}/stop",
                        {"force": True},
                    )
                except Exception:
                    pass
    finally:
        poll_api.close()
    return {
        "latencies": latencies,
        "count": len(latencies),
        "elapsed": finished - started,
        "cpu_seconds": cpu_finished - cpu_started,
        "counters": {"claimed": len(claimed_work), "empty": empty},
    }


def _heartbeat_load(api, args, work_items):
    def heartbeat_item(item):
        heartbeat_api = Api(
            args.base_url,
            item["token"],
            timeout=args.timeout,
            bearer=True,
        )
        latencies = []
        last_heartbeat = None
        try:
            for _ in range(args.events_per_session):
                params = []
                if item.get("use_expected"):
                    expected = (
                        "NO_HEARTBEAT" if last_heartbeat is None else last_heartbeat
                    )
                    params.append(("expected_last_heartbeat", expected))
                if args.heartbeat_ttl_seconds is not None:
                    params.append(
                        ("desired_ttl_seconds", str(args.heartbeat_ttl_seconds))
                    )
                path = (
                    f"/v1/environments/{item['environment_id']}/work/"
                    f"{item['work_id']}/heartbeat"
                )
                if params:
                    path += "?" + urllib.parse.urlencode(params)
                response, elapsed = heartbeat_api.request("POST", path)
                latencies.append(elapsed)
                if isinstance(response, dict) and response.get("last_heartbeat"):
                    last_heartbeat = response["last_heartbeat"]
        finally:
            heartbeat_api.close()
        return latencies

    started = time.perf_counter()
    cpu_started = time.process_time()
    latencies = []
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futures = [
            pool.submit(heartbeat_item, item)
            for item in work_items
        ]
        for future in as_completed(futures):
            latencies.extend(future.result())
    finished = time.perf_counter()
    cpu_finished = time.process_time()
    return {
        "latencies": latencies,
        "count": len(latencies),
        "elapsed": finished - started,
        "cpu_seconds": cpu_finished - cpu_started,
        "counters": {"work_items": len(work_items)},
    }


def _admin_request_with_retry(api, method, path, body=None, max_wait=75.0):
    deadline = time.monotonic() + max_wait
    while True:
        status, headers, decoded, elapsed = api.raw_request(method, path, body=body)
        if status == 429:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RuntimeError(
                    f"{method} {path}: HTTP 429 (rate limit window wait exceeded)"
                )
            retry_after = headers.get("retry-after")
            try:
                delay = max(1.0, float(retry_after)) if retry_after else 1.0
            except ValueError:
                delay = 1.0
            time.sleep(min(delay, max(0.1, remaining)))
            continue
        if status >= 400:
            raise RuntimeError(f"{method} {path}: HTTP {status}: {decoded}")
        return decoded, elapsed


def _rate_limit_load(api, args):
    try:
        current, _ = _admin_request_with_retry(
            api, "GET", "/v1/runtide/admin/limits"
        )
    except RuntimeError as error:
        raise RuntimeError(
            "rate-limit mode requires a workspace admin-scoped API key and the "
            "admin limits endpoint: " + str(error)
        ) from error
    if not isinstance(current, dict):
        raise RuntimeError("admin limits endpoint returned an unexpected response")
    original = {
        "requests_per_minute": current.get("requests_per_minute"),
        "monthly_token_budget": current.get("monthly_token_budget"),
        "max_active_sessions": current.get("max_active_sessions"),
    }
    configured = {
        "requests_per_minute": args.rate_limit_per_minute,
        "monthly_token_budget": original["monthly_token_budget"],
        "max_active_sessions": original["max_active_sessions"],
    }
    try:
        _admin_request_with_retry(
            api, "PUT", "/v1/runtide/admin/limits", configured
        )
    except RuntimeError as error:
        raise RuntimeError(
            "rate-limit mode requires a workspace admin-scoped API key and the "
            "admin limits endpoint: " + str(error)
        ) from error
    total = (
        args.requests
        if args.requests > 0
        else max(args.rate_limit_per_minute * 2, args.rate_limit_per_minute + 5)
    )
    if total <= args.rate_limit_per_minute:
        try:
            _admin_request_with_retry(
                api, "PUT", "/v1/runtide/admin/limits", original
            )
        except Exception:
            pass
        raise RuntimeError(
            "--requests must exceed --rate-limit-per-minute so the benchmark can "
            "observe 429 responses"
        )

    def send_one(_index):
        status, headers, decoded, elapsed = api.raw_request(
            "GET", "/v1/agents?limit=1"
        )
        if status not in (200, 429):
            raise RuntimeError(f"GET /v1/agents?limit=1: HTTP {status}: {decoded}")
        retry_after = None
        if status == 429:
            raw_retry = headers.get("retry-after")
            if raw_retry is not None:
                try:
                    retry_after = int(float(raw_retry))
                except ValueError:
                    retry_after = None
        return elapsed, status == 200, status == 429, retry_after

    allowed = 0
    rejected = 0
    retry_values = []
    restore_error = None
    try:
        started = time.perf_counter()
        cpu_started = time.process_time()
        latencies = []
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [pool.submit(send_one, index) for index in range(total)]
            for future in as_completed(futures):
                elapsed, was_allowed, was_rejected, retry_after = future.result()
                latencies.append(elapsed)
                if was_allowed:
                    allowed += 1
                if was_rejected:
                    rejected += 1
                    if retry_after is not None:
                        retry_values.append(retry_after)
        finished = time.perf_counter()
        cpu_finished = time.process_time()
        partial = {
            "latencies": latencies,
            "count": len(latencies),
            "elapsed": finished - started,
            "cpu_seconds": cpu_finished - cpu_started,
        }
    finally:
        try:
            _admin_request_with_retry(
                api, "PUT", "/v1/runtide/admin/limits", original
            )
        except Exception as error:  # noqa: BLE001 - surface restore failures
            restore_error = error
    if restore_error is not None:
        raise RuntimeError(
            "failed to restore workspace limits after rate-limit benchmark: "
            + str(restore_error)
        )
    if rejected == 0:
        raise RuntimeError(
            f"rate limit was not triggered after {total} requests; verify the "
            f"workspace limit {args.rate_limit_per_minute} was applied and "
            "--requests exceeds it"
        )
    counters = {
        "requests_sent": total,
        "allowed": allowed,
        "rejected": rejected,
        "limits_restored": True,
    }
    if retry_values:
        counters["retry_after_min_seconds"] = min(retry_values)
        counters["retry_after_max_seconds"] = max(retry_values)
    partial["counters"] = counters
    return partial


def _kms_vault_load(api, args):
    vault_created = False
    vault_id = args.vault_id
    if not vault_id:
        try:
            vault, _ = api.request(
                "POST",
                "/v1/vaults",
                {"display_name": f"kms-vault-bench-{int(time.time() * 1000)}"},
            )
        except RuntimeError as error:
            raise RuntimeError(
                "kms-vault mode requires vault/credential write scopes and a "
                "configured KMS provider (MA_KMS_PROVIDER=local|vault): "
                + str(error)
            ) from error
        if not isinstance(vault, dict) or not vault.get("id"):
            raise RuntimeError("create vault response did not include an id")
        vault_id = vault["id"]
        vault_created = True
    cycles = args.sessions * args.events_per_session
    if cycles < 1:
        cycles = 1
    created_ids = []
    created_lock = threading.Lock()

    def run_cycle(index):
        token = f"bench-static-token-{index}"
        rotated = f"bench-static-token-{index}-rotated"
        started = time.perf_counter()
        credential, _ = api.request(
            "POST",
            f"/v1/vaults/{vault_id}/credentials",
            {
                "auth": {
                    "type": "static_bearer",
                    "token": token,
                    "mcp_server_url": "https://mcp-bench.invalid",
                },
                "display_name": f"bench-credential-{index}",
                "metadata": {"bench": "kms-vault"},
            },
        )
        credential_id = credential.get("id")
        if not credential_id:
            raise RuntimeError("create credential response did not include an id")
        with created_lock:
            created_ids.append(credential_id)
        api.request(
            "POST",
            f"/v1/vaults/{vault_id}/credentials/{credential_id}",
            {
                "auth": {
                    "type": "static_bearer",
                    "token": rotated,
                    "mcp_server_url": "https://mcp-bench.invalid",
                }
            },
        )
        api.request(
            "GET",
            f"/v1/vaults/{vault_id}/credentials/{credential_id}",
        )
        return time.perf_counter() - started

    started = time.perf_counter()
    cpu_started = time.process_time()
    latencies = []
    try:
        with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
            futures = [pool.submit(run_cycle, index) for index in range(cycles)]
            for future in as_completed(futures):
                latencies.append(future.result())
        finished = time.perf_counter()
        cpu_finished = time.process_time()
    finally:
        if args.cleanup:
            for credential_id in list(created_ids):
                try:
                    api.request(
                        "DELETE",
                        f"/v1/vaults/{vault_id}/credentials/{credential_id}",
                    )
                except Exception:
                    pass
            if vault_created:
                try:
                    api.request("DELETE", f"/v1/vaults/{vault_id}")
                except Exception:
                    pass
    return {
        "latencies": latencies,
        "count": len(latencies),
        "elapsed": finished - started,
        "cpu_seconds": cpu_finished - cpu_started,
        "counters": {
            "credentials": len(latencies),
            "requests": len(latencies) * 3,
            "vault_created": vault_created,
            "vault_id": vault_id,
        },
    }


def _finalize(mode, args, latencies, count, elapsed, cpu_seconds, counters=None):
    summary = summarize_with_elapsed(latencies, count, elapsed)
    if mode == "append":
        result = {
            "mode": "append",
            "append_event": args.append_event,
            "sessions": args.sessions,
            "batch": args.batch,
            "processes": args.processes,
            "result": summary,
        }
    elif mode == "sse":
        result = {
            "mode": "sse",
            "sessions": args.sessions,
            "subscribers_per_session": args.subscribers,
            "events_per_session": args.events_per_session,
            "append_base_url": args.append_base_url or args.base_url,
            "processes": args.processes,
            "result": summary,
        }
    elif mode == "turn":
        result = {
            "mode": "turn",
            "sessions": args.sessions,
            "processes": args.processes,
            "result": summary,
        }
    elif mode == "work-poll":
        result = {
            "mode": "work-poll",
            "sessions": args.sessions,
            "events_per_session": args.events_per_session,
            "work_items": (counters or {}).get("claimed", 0) + (counters or {}).get("empty", 0),
            "concurrency": args.concurrency,
            "block_ms": args.block_ms,
            "reclaim_older_than_ms": args.reclaim_older_than_ms,
            "result": summary,
        }
    elif mode == "heartbeat":
        result = {
            "mode": "heartbeat",
            "sessions": args.sessions,
            "heartbeats_per_work": args.events_per_session,
            "concurrency": args.concurrency,
            "result": summary,
        }
    elif mode == "rate-limit":
        result = {
            "mode": "rate-limit",
            "requests_per_minute": args.rate_limit_per_minute,
            "requests": args.requests or None,
            "concurrency": args.concurrency,
            "result": summary,
        }
    else:
        result = {
            "mode": "kms-vault",
            "vault_id": args.vault_id,
            "sessions": args.sessions,
            "events_per_session": args.events_per_session,
            "concurrency": args.concurrency,
            "result": summary,
        }
    if counters:
        result["counters"] = counters
    result["client_cpu_seconds"] = round(cpu_seconds, 4)
    result["client_cpu_percent"] = round(
        cpu_seconds / max(elapsed, 1e-9) * 100.0,
        2,
    )
    return result


def _worker_main(mode, args_dict, session_ids, worker_index, connection, start_event):
    api = None
    try:
        args = argparse.Namespace(**args_dict)
        api = Api(args.base_url, args.api_key, timeout=args.timeout)
        sse_state = None
        if mode == "sse":
            sse_state = _setup_sse(api, args, session_ids)
        connection.send(("ready", None))
        wait_timeout = max(60.0, args.timeout * 2 + 30.0)
        if not start_event.wait(timeout=wait_timeout):
            raise TimeoutError("timed out waiting for start signal")
        if mode == "append":
            partial = _append_load(api, args, session_ids)
        elif mode == "sse":
            readers, results = sse_state
            partial = _sse_publish_and_collect(api, args, session_ids, readers, results)
        else:
            partial = _turn_load(api, args, session_ids)
        connection.send(("result", partial))
    except Exception as error:  # noqa: BLE001 - report worker failures to the parent
        message = f"{type(error).__name__}: {error}"
        try:
            connection.send(("error", message))
        except Exception:
            pass
    finally:
        if api is not None:
            try:
                api.close()
            except Exception:
                pass
        try:
            connection.close()
        except Exception:
            pass


def _partition_sessions(session_ids, processes):
    buckets = [[] for _ in range(processes)]
    for index, session_id in enumerate(session_ids):
        buckets[index % processes].append(session_id)
    return buckets


def _receive_phase(connections, phase, timeout):
    pending = {connection: index for index, connection in enumerate(connections)}
    received = {}
    while pending:
        ready = wait_connections(list(pending), timeout=timeout)
        if not ready:
            raise TimeoutError(f"timed out waiting for load-generator workers ({phase})")
        for connection in ready:
            index = pending.pop(connection)
            try:
                status, payload = connection.recv()
            except EOFError as error:
                raise RuntimeError(
                    f"load-generator worker {index} exited before {phase}"
                ) from error
            if status == "error":
                raise RuntimeError(f"load-generator worker {index} failed: {payload}")
            if status != "ready" and status != "result":
                raise RuntimeError(
                    f"load-generator worker {index} sent unexpected status {status!r}"
                )
            received[index] = payload
    return received


def _run_multiprocess(mode, args, session_ids):
    context = multiprocessing.get_context("spawn")
    buckets = _partition_sessions(session_ids, args.processes)
    args_dict = {key: value for key, value in vars(args).items() if key != "cleanup"}
    start_event = context.Event()
    processes = []
    connections = []
    completed = False
    try:
        for index in range(args.processes):
            receive, send = context.Pipe(duplex=False)
            process = context.Process(
                target=_worker_main,
                args=(mode, args_dict, buckets[index], index, send, start_event),
                daemon=True,
            )
            try:
                process.start()
            except Exception:
                send.close()
                receive.close()
                raise
            send.close()
            processes.append(process)
            connections.append(receive)
        ready_timeout = max(60.0, args.timeout * 2 + 30.0) + 2.0 * args.processes
        _receive_phase(connections, "ready", ready_timeout)
        started = time.perf_counter()
        parent_cpu_started = time.process_time()
        start_event.set()
        results = _receive_phase(connections, "finish", None)
        finished = time.perf_counter()
        parent_cpu_seconds = time.process_time() - parent_cpu_started
        elapsed = max(finished - started, 1e-9)
        completed = True
        latencies = []
        count = 0
        cpu_seconds = parent_cpu_seconds
        for index in range(args.processes):
            partial = results[index]
            latencies.extend(partial["latencies"])
            count += partial["count"]
            cpu_seconds += partial["cpu_seconds"]
        return _finalize(mode, args, latencies, count, elapsed, cpu_seconds)
    finally:
        if not completed:
            for process in processes:
                if process.is_alive():
                    process.terminate()
        for process in processes:
            process.join(timeout=5.0)
        for process in processes:
            if process.is_alive():
                process.terminate()
                process.join(timeout=2.0)
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join()
        for connection in connections:
            connection.close()


def _run_single(mode, api, args, session_ids, context=None):
    context = context or {}
    if mode == "append":
        partial = _append_load(api, args, session_ids)
    elif mode == "sse":
        readers, results = _setup_sse(api, args, session_ids)
        partial = _sse_publish_and_collect(api, args, session_ids, readers, results)
    elif mode == "turn":
        partial = _turn_load(api, args, session_ids)
    elif mode == "work-poll":
        partial = _work_poll_load(
            api, args, context["fixture"], context["session_ids"]
        )
    elif mode == "heartbeat":
        partial = _heartbeat_load(api, args, context["work_items"])
    elif mode == "rate-limit":
        partial = _rate_limit_load(api, args)
    else:
        partial = _kms_vault_load(api, args)
    return _finalize(
        mode,
        args,
        partial["latencies"],
        partial["count"],
        partial["elapsed"],
        partial["cpu_seconds"],
        partial.get("counters"),
    )


_PROMETHEUS_COUNTERS = (
    "runtide_sse_fanout_queries_total",
    "runtide_sse_fanout_frames_total",
    "runtide_events_appended_total",
    "runtide_harness_interrupt_checks_total",
    "runtide_harness_interrupt_db_checks_total",
)
_PROMETHEUS_LINE_RE = re.compile(
    r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{[^}]*\})?\s+([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)$"
)
_PG_STAT_QUERY = (
    "SELECT queryid::text, calls, total_exec_time, rows, "
    "regexp_replace(left(query, 240), E'[\\r\\n\\t]+', ' ', 'g') "
    "FROM pg_stat_statements WHERE queryid IS NOT NULL"
)


def _parse_prometheus_counters(text):
    values = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        match = _PROMETHEUS_LINE_RE.match(line)
        if not match:
            continue
        metric, raw_value = match.groups()
        if metric in _PROMETHEUS_COUNTERS:
            try:
                values[metric] = values.get(metric, 0.0) + float(raw_value)
            except ValueError:
                continue
    return values


def _scrape_metrics(base_url, metrics_token=None, timeout=10.0):
    parsed = urllib.parse.urlparse(base_url.rstrip("/"))
    if parsed.scheme == "https":
        conn = http.client.HTTPSConnection(
            parsed.netloc,
            timeout=timeout,
            context=ssl.create_default_context(),
        )
    else:
        conn = http.client.HTTPConnection(parsed.netloc, timeout=timeout)
    headers = {}
    if metrics_token:
        headers["authorization"] = f"Bearer {metrics_token}"
    try:
        conn.request("GET", "/metrics", headers=headers)
        response = conn.getresponse()
        body = response.read().decode(errors="replace")
        if response.status >= 400:
            return {"available": False, "error": f"HTTP {response.status}"}
        return {"available": True, "counters": _parse_prometheus_counters(body)}
    except (http.client.HTTPException, OSError) as error:
        return {"available": False, "error": type(error).__name__}
    finally:
        conn.close()


def _summarize_metrics_delta(before, after):
    if not before or not after:
        return None
    if not before.get("available"):
        return {"available": False, "error": before.get("error", "unavailable")}
    if not after.get("available"):
        return {"available": False, "error": after.get("error", "unavailable")}
    deltas = {}
    for metric in _PROMETHEUS_COUNTERS:
        start_val = before["counters"].get(metric)
        end_val = after["counters"].get(metric)
        if start_val is not None and end_val is not None:
            deltas[metric] = max(0, int(round(end_val - start_val)))
    fanout_queries = deltas.get("runtide_sse_fanout_queries_total", 0)
    fanout_frames = deltas.get("runtide_sse_fanout_frames_total", 0)
    interrupt_checks = deltas.get("runtide_harness_interrupt_checks_total", 0)
    interrupt_db_checks = deltas.get("runtide_harness_interrupt_db_checks_total", 0)
    return {
        "available": True,
        "deltas": deltas,
        "fanout_queries_per_frame": (
            round(fanout_queries / fanout_frames, 4) if fanout_frames > 0 else None
        ),
        "interrupt_db_check_ratio": (
            round(interrupt_db_checks / interrupt_checks, 4)
            if interrupt_checks > 0
            else None
        ),
    }


def _snapshot_pg_stat_statements(db_url):
    try:
        completed = subprocess.run(
            ["psql", db_url, "-X", "-t", "-A", "-F", "\t", "-c", _PG_STAT_QUERY],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except FileNotFoundError:
        return {"available": False, "reason": "psql_not_found"}
    except subprocess.TimeoutExpired:
        return {"available": False, "reason": "psql_timeout"}
    if completed.returncode != 0:
        stderr = (completed.stderr or "").strip()
        if "pg_stat_statements" in stderr and "does not exist" in stderr:
            reason = "extension_not_installed"
        elif "permission denied" in stderr.lower():
            reason = "permission_denied"
        else:
            reason = f"psql_exit_{completed.returncode}"
        return {"available": False, "reason": reason}
    entries = {}
    for line in completed.stdout.splitlines():
        parts = line.split("\t", 4)
        if len(parts) < 5:
            continue
        queryid, calls_raw, total_ms_raw, rows_raw, query = parts
        try:
            entries[queryid] = {
                "calls": int(calls_raw),
                "total_exec_time_ms": float(total_ms_raw),
                "rows": int(rows_raw),
                "query": " ".join(query.split())[:200],
            }
        except ValueError:
            continue
    return {"available": True, "entries": entries}


def _summarize_pg_stat_delta(before, after, top_n):
    if not before or not after:
        return None
    if not before.get("available"):
        return {"available": False, "reason": before.get("reason", "unavailable")}
    if not after.get("available"):
        return {"available": False, "reason": after.get("reason", "unavailable")}
    before_entries = before["entries"]
    deltas = []
    for queryid, current in after["entries"].items():
        prev = before_entries.get(queryid)
        calls = current["calls"] - (prev["calls"] if prev else 0)
        total_ms = current["total_exec_time_ms"] - (
            prev["total_exec_time_ms"] if prev else 0.0
        )
        rows = current["rows"] - (prev["rows"] if prev else 0)
        if calls <= 0 or total_ms < 0:
            continue
        deltas.append(
            {
                "queryid": queryid,
                "calls": calls,
                "total_exec_time_ms": round(total_ms, 3),
                "mean_exec_time_ms": round(total_ms / calls, 3),
                "rows": max(0, rows),
                "query": current["query"],
            }
        )
    by_time = sorted(
        deltas, key=lambda item: item["total_exec_time_ms"], reverse=True
    )[:top_n]
    by_calls = sorted(deltas, key=lambda item: item["calls"], reverse=True)[:top_n]
    return {
        "available": True,
        "top_by_total_exec_time": by_time,
        "top_by_calls": by_calls,
    }


def _mode_error_hint(mode, message):
    if mode == "work-poll":
        hint = (
            "requires a self-hosted environment and an environment service key; "
            "pass --environment-id/--environment-key or use a workspace admin API key"
        )
    elif mode == "heartbeat":
        hint = (
            "requires an acknowledged active work item; pass --environment-id/--work-id/"
            "--work-token or use a workspace admin API key with a fresh self-hosted environment"
        )
    elif mode == "rate-limit":
        hint = (
            "requires a workspace admin-scoped API key and PUT /v1/runtide/admin/limits"
        )
    else:
        hint = (
            "requires vault/credential write scopes and a configured KMS provider "
            "(MA_KMS_PROVIDER=local|vault) with Vault Transit reachable when used"
        )
    return f"{message} ({hint})"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True)
    parser.add_argument(
        "--append-base-url",
        default=None,
        help="optional second replica URL used for event appends in sse mode",
    )
    parser.add_argument("--api-key", required=True)
    parser.add_argument(
        "--mode",
        choices=[
            "append",
            "sse",
            "turn",
            "work-poll",
            "heartbeat",
            "rate-limit",
            "kms-vault",
        ],
        default="append",
    )
    parser.add_argument(
        "--append-event",
        choices=["user.message", "user.interrupt"],
        default="user.message",
        help="event appended in append mode (default: user.message)",
    )
    parser.add_argument("--sessions", type=int, default=1)
    parser.add_argument("--concurrency", type=int, default=1)
    parser.add_argument("--events-per-session", type=int, default=20)
    parser.add_argument("--batch", type=int, default=1)
    parser.add_argument("--subscribers", type=int, default=1)
    parser.add_argument(
        "--processes",
        type=int,
        default=1,
        help="number of independent load-generator processes (default: 1; append/sse/turn only)",
    )
    parser.add_argument("--timeout", type=float, default=30.0)
    parser.add_argument("--no-cleanup", action="store_true")
    parser.add_argument(
        "--environment-id",
        default=None,
        help="existing self-hosted environment for work-poll/heartbeat (else create one)",
    )
    parser.add_argument(
        "--environment-key",
        default=None,
        help="existing environment service key (ma_env_...); never printed",
    )
    parser.add_argument(
        "--work-id",
        default=None,
        help="existing acknowledged work item for heartbeat mode",
    )
    parser.add_argument(
        "--work-token",
        default=None,
        help="claim-bound session token (ma_st_...) or poll secret for --work-id; never printed",
    )
    parser.add_argument(
        "--work-items",
        type=int,
        default=0,
        help="work-poll work items to create (default: sessions * events-per-session)",
    )
    parser.add_argument(
        "--block-ms",
        type=int,
        default=0,
        help="work-poll block_ms (0-999; default 0)",
    )
    parser.add_argument(
        "--reclaim-older-than-ms",
        type=int,
        default=5000,
        help="work-poll reclaim_older_than_ms (default 5000)",
    )
    parser.add_argument(
        "--worker-id",
        default=None,
        help="base anthropic-worker-id header value for work-poll/heartbeat",
    )
    parser.add_argument(
        "--heartbeat-ttl-seconds",
        type=int,
        default=None,
        help="optional desired_ttl_seconds passed on heartbeat requests",
    )
    parser.add_argument(
        "--rate-limit-per-minute",
        type=int,
        default=20,
        help="workspace requests_per_minute limit set temporarily in rate-limit mode",
    )
    parser.add_argument(
        "--requests",
        type=int,
        default=0,
        help="rate-limit requests to send (default: twice the configured limit)",
    )
    parser.add_argument(
        "--vault-id",
        default=None,
        help="existing vault for kms-vault mode (else create a benchmark vault)",
    )
    parser.add_argument(
        "--scrape-metrics",
        action="store_true",
        help="scrape /metrics before and after the load phase and report counter deltas and fan-out ratios",
    )
    parser.add_argument(
        "--metrics-token",
        default=None,
        help="optional bearer token for /metrics when --scrape-metrics is set; never printed",
    )
    parser.add_argument(
        "--pg-stat-statements",
        action="store_true",
        help="capture pg_stat_statements top-SQL deltas via psql using --database-url or MA_DATABASE_URL",
    )
    parser.add_argument(
        "--database-url",
        default=None,
        help="optional Postgres URL for --pg-stat-statements (defaults to MA_DATABASE_URL); never printed",
    )
    parser.add_argument(
        "--pg-stat-top-n",
        type=int,
        default=10,
        help="number of top SQL statements to report when --pg-stat-statements is set (default: 10)",
    )
    args = parser.parse_args()
    args.cleanup = not args.no_cleanup
    if (
        args.sessions < 1
        or args.events_per_session < 1
        or args.batch < 1
        or args.subscribers < 1
        or args.processes < 1
        or args.concurrency < 1
    ):
        parser.error(
            "sessions, events-per-session, batch, subscribers, processes, and concurrency must be positive"
        )
    new_modes = {"work-poll", "heartbeat", "rate-limit", "kms-vault"}
    if args.mode in new_modes and args.processes != 1:
        parser.error(
            "--processes greater than 1 is supported for append, sse, and turn modes only"
        )
    if args.block_ms < 0 or args.block_ms > 999:
        parser.error("--block-ms must be between 0 and 999")
    if args.reclaim_older_than_ms < 1:
        parser.error("--reclaim-older-than-ms must be at least 1")
    if args.work_items < 0:
        parser.error("--work-items must be non-negative")
    if args.rate_limit_per_minute < 1:
        parser.error("--rate-limit-per-minute must be positive")
    if args.requests < 0:
        parser.error("--requests must be non-negative")
    if args.heartbeat_ttl_seconds is not None and args.heartbeat_ttl_seconds < 1:
        parser.error("--heartbeat-ttl-seconds must be positive")
    if args.environment_key and not args.environment_id:
        parser.error("--environment-key requires --environment-id")
    if args.work_id and not args.environment_id:
        parser.error("--work-id requires --environment-id")
    if args.work_token and not args.work_id:
        parser.error("--work-token requires --work-id")
    if args.work_id and not args.work_token and not args.environment_key:
        parser.error("--work-id requires --work-token or --environment-key")
    if args.pg_stat_top_n < 1:
        parser.error("--pg-stat-top-n must be positive")
    pg_stat_url = (
        args.database_url or os.environ.get("MA_DATABASE_URL")
        if args.pg_stat_statements
        else None
    )
    if args.pg_stat_statements and not pg_stat_url:
        parser.error("--pg-stat-statements requires --database-url or MA_DATABASE_URL")
    api = Api(args.base_url, args.api_key, timeout=args.timeout)
    prefixes = {
        "append": "append-bench",
        "sse": "sse-bench",
        "turn": "turn-bench",
    }

    def run_measured(load_fn):
        metrics_before = (
            _scrape_metrics(args.base_url, args.metrics_token, timeout=args.timeout)
            if args.scrape_metrics
            else None
        )
        append_metrics_before = (
            _scrape_metrics(
                args.append_base_url, args.metrics_token, timeout=args.timeout
            )
            if args.scrape_metrics and args.append_base_url
            else None
        )
        pg_before = (
            _snapshot_pg_stat_statements(pg_stat_url) if pg_stat_url else None
        )
        measured = load_fn()
        if args.scrape_metrics:
            metrics_after = _scrape_metrics(
                args.base_url, args.metrics_token, timeout=args.timeout
            )
            measured["server_metrics"] = _summarize_metrics_delta(
                metrics_before, metrics_after
            )
            if args.append_base_url:
                append_metrics_after = _scrape_metrics(
                    args.append_base_url, args.metrics_token, timeout=args.timeout
                )
                measured["append_replica_metrics"] = _summarize_metrics_delta(
                    append_metrics_before, append_metrics_after
                )
        if pg_stat_url:
            pg_after = _snapshot_pg_stat_statements(pg_stat_url)
            measured["pg_stat_statements"] = _summarize_pg_stat_delta(
                pg_before, pg_after, args.pg_stat_top_n
            )
        return measured

    try:
        if args.mode in ("append", "sse", "turn"):
            session_ids = api.create_fixture(args.sessions, prefixes[args.mode])
            cleanup = None
            try:
                if args.processes == 1:
                    result = run_measured(
                        lambda: _run_single(args.mode, api, args, session_ids)
                    )
                else:
                    result = run_measured(
                        lambda: _run_multiprocess(args.mode, args, session_ids)
                    )
            finally:
                if args.cleanup:
                    cleanup = api.delete_sessions(session_ids)
            if cleanup is not None:
                result["cleanup"] = cleanup
        elif args.mode == "work-poll":
            work_count = (
                args.work_items
                if args.work_items > 0
                else args.sessions * args.events_per_session
            )
            fixture = _create_work_fixture(api, args, work_count)
            cleanup = None
            try:
                result = run_measured(
                    lambda: _run_single(
                        args.mode,
                        api,
                        args,
                        fixture["session_ids"],
                        {"fixture": fixture, "session_ids": fixture["session_ids"]},
                    )
                )
            finally:
                cleanup = _cleanup_work_fixture(api, args, fixture, [])
            if cleanup is not None:
                result["cleanup"] = cleanup
        elif args.mode == "heartbeat":
            if args.work_id:
                raw_token = args.work_token or args.environment_key
                work_items = [
                    {
                        "environment_id": args.environment_id,
                        "work_id": args.work_id,
                        "token": _normalize_bearer_token(raw_token),
                        "use_expected": False,
                    }
                ]
                result = run_measured(
                    lambda: _run_single(
                        args.mode, api, args, [], {"work_items": work_items}
                    )
                )
            else:
                fixture = _create_work_fixture(api, args, args.sessions)
                work_ids = []
                cleanup = None
                try:
                    claims = _claim_work_items(args, fixture)
                    work_items = [
                        {
                            "environment_id": fixture["environment_id"],
                            "work_id": claim["work_id"],
                            "token": claim["token"],
                            "use_expected": True,
                        }
                        for claim in claims.values()
                    ]
                    work_ids = [item["work_id"] for item in work_items]
                    result = run_measured(
                        lambda: _run_single(
                            args.mode, api, args, [], {"work_items": work_items}
                        )
                    )
                finally:
                    cleanup = _cleanup_work_fixture(api, args, fixture, work_ids)
                if cleanup is not None:
                    result["cleanup"] = cleanup
        else:
            result = run_measured(lambda: _run_single(args.mode, api, args, []))
    except RuntimeError as error:
        if args.mode in new_modes:
            raise SystemExit(_mode_error_hint(args.mode, str(error))) from error
        raise
    finally:
        api.close()
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
