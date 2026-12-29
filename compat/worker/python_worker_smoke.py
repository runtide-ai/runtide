#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official Python EnvironmentWorker compatibility smoke against local Runtide."""

import asyncio
import contextlib
import json
import os
import pathlib
import shutil
import sys
import tempfile
import time
import uuid

import anthropic
import httpx

BASE_URL = os.environ.get("RUNTIDE_BASE_URL", "http://127.0.0.1:8080")
API_KEY = os.environ.get("RUNTIDE_API_KEY")
if not API_KEY:
    print("RUNTIDE_API_KEY is required", file=sys.stderr)
    sys.exit(2)
TIMEOUT_S = float(os.environ.get("RUNTIDE_WORKER_TIMEOUT_MS", "30000")) / 1000.0
STAMP = "%d-%s" % (int(time.time() * 1000), uuid.uuid4().hex[:8])
HEADERS = {
    "x-api-key": API_KEY,
    "anthropic-version": "2023-06-01",
    "anthropic-beta": "managed-agents-2026-04-01",
}
MARKER_NAME = "official-worker-marker.txt"
MARKER_CONTENT = "official-worker-ok"
FINAL_TEXT = "official-worker-done"
PROBE_TOOLS = ("send_to_agent", "web_search")


def assert_true(condition, message):
    if not condition:
        raise AssertionError(message)


def create_environment_key(env_id):
    response = httpx.post(
        f"{BASE_URL}/v1/runtide/admin/environments/{env_id}/keys",
        headers=HEADERS,
        json={},
        timeout=15.0,
    )
    response.raise_for_status()
    payload = response.json()
    key = payload.get("key")
    key_id = payload.get("id")
    assert_true(isinstance(key, str) and key.startswith("ma_env_"), "missing env key")
    assert_true(isinstance(key_id, str) and key_id, "missing env key id")
    return key, key_id


def revoke_environment_key(env_id, key_id):
    response = httpx.delete(
        f"{BASE_URL}/v1/runtide/admin/environments/{env_id}/keys/{key_id}",
        headers=HEADERS,
        timeout=5.0,
    )
    response.raise_for_status()


def session_progress(admin, session_id):
    progress = {
        "saw_tool_result": False,
        "saw_final": False,
        "saw_idle": False,
        "probe_uses": {},
        "probe_results": {},
    }
    for event in admin.beta.sessions.events.list(session_id, limit=100, order="asc"):
        raw = event.model_dump_json()
        payload = json.loads(raw)
        event_type = payload.get("type")
        if event_type == "user.tool_result":
            progress["saw_tool_result"] = True
        if event_type == "session.status_idle":
            progress["saw_idle"] = True
        if event_type == "agent.message" and FINAL_TEXT in raw:
            progress["saw_final"] = True
        if event_type == "agent.tool_use" and payload.get("name") in PROBE_TOOLS:
            tool_use_id = payload.get("id")
            if isinstance(tool_use_id, str):
                progress["probe_uses"][tool_use_id] = payload.get("name")
        if event_type in ("agent.tool_result", "user.tool_result"):
            tool_use_id = payload.get("tool_use_id")
            if isinstance(tool_use_id, str):
                progress["probe_results"].setdefault(tool_use_id, []).append(
                    payload.get("is_error") is True
                )
    return progress


def assert_probe_results(progress):
    seen_names = set(progress["probe_uses"].values())
    for name in PROBE_TOOLS:
        assert_true(name in seen_names, f"session events missing probe tool_use {name}")
    for tool_use_id, name in progress["probe_uses"].items():
        results = progress["probe_results"].get(tool_use_id) or []
        assert_true(bool(results), f"probe tool_use {name} missing tool result")
        assert_true(
            all(results),
            f"probe tool_use {name} was reported as a successful tool result",
        )


async def run():
    from anthropic.lib.environments import EnvironmentWorker

    admin = anthropic.Anthropic(
        api_key=API_KEY,
        base_url=BASE_URL,
        timeout=httpx.Timeout(30.0, connect=5.0),
        max_retries=0,
    )
    env = admin.beta.environments.create(
        name=f"official-worker-env-{STAMP}",
        config={"type": "self_hosted"},
    )
    env_key_id = None
    agent = None
    session = None
    worker_task = None
    worker_client = None
    workdir = None
    try:
        env_key, env_key_id = create_environment_key(env.id)
        agent = admin.beta.agents.create(
            name=f"official-worker-agent-{STAMP}",
            model="claude-sonnet-4-6",
            tools=[{"type": "agent_toolset_20260401"}],
        )
        session = admin.beta.sessions.create(
            agent=agent.id,
            environment_id=env.id,
            title=f"official-worker-{STAMP}",
        )
        workdir = pathlib.Path(tempfile.mkdtemp(prefix="runtide-official-worker-"))
        marker = workdir / MARKER_NAME

        worker_client = anthropic.AsyncAnthropic(
            api_key="unused",
            base_url=BASE_URL,
            timeout=httpx.Timeout(30.0, connect=5.0),
            max_retries=0,
        )
        worker = EnvironmentWorker(
            worker_client,
            environment_id=env.id,
            environment_key=env_key,
            workdir=workdir,
            max_idle=0.5,
            memory_sync_interval=None,
            worker_id=f"official-python-worker-{STAMP}",
        )
        worker_task = asyncio.create_task(worker.run())

        admin.beta.sessions.events.send(
            session.id,
            events=[
                {
                    "type": "user.message",
                    "content": [{"type": "text", "text": "run the worker smoke"}],
                }
            ],
        )

        deadline = time.monotonic() + TIMEOUT_S
        progress = None
        while time.monotonic() < deadline:
            if marker.exists() and marker.read_text() == MARKER_CONTENT:
                progress = session_progress(admin, session.id)
                if (
                    progress["saw_tool_result"]
                    and progress["saw_final"]
                    and progress["saw_idle"]
                ):
                    break
            await asyncio.sleep(0.2)
        assert_true(
            marker.exists() and marker.read_text() == MARKER_CONTENT,
            "official worker did not execute the bash tool",
        )
        if progress is None:
            progress = session_progress(admin, session.id)
        assert_true(progress["saw_tool_result"], "session events missing user.tool_result")
        assert_true(progress["saw_final"], "session events missing final agent.message")
        assert_true(progress["saw_idle"], "session events missing session.status_idle")
        assert_probe_results(progress)
        print("Python EnvironmentWorker smoke passed")
    finally:
        if worker_task is not None:
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await worker_task
        if worker_client is not None:
            with contextlib.suppress(Exception):
                await worker_client.close()
        with contextlib.suppress(Exception):
            if session is not None:
                admin.beta.sessions.delete(session.id)
        with contextlib.suppress(Exception):
            if agent is not None:
                admin.beta.agents.archive(agent.id)
        with contextlib.suppress(Exception):
            if env_key_id is not None:
                revoke_environment_key(env.id, env_key_id)
        with contextlib.suppress(Exception):
            admin.beta.environments.delete(env.id)
        if workdir is not None:
            shutil.rmtree(workdir, ignore_errors=True)
        admin.close()


def main():
    asyncio.run(run())


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(exc, file=sys.stderr)
        sys.exit(1)
