#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official Python EnvironmentWorker compatibility smoke against local Runtide."""

import asyncio
import contextlib
import os
import pathlib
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
    key = response.json().get("key")
    assert_true(isinstance(key, str) and key.startswith("ma_env_"), "missing env key")
    return key


def session_has_final(admin, session_id):
    events = admin.beta.sessions.events.list(session_id, limit=100, order="asc").data
    saw_tool_result = False
    saw_final = False
    for event in events:
        text = event.model_dump_json()
        if event.type == "user.tool_result":
            saw_tool_result = True
        if event.type == "agent.message" and "official-worker-done" in text:
            saw_final = True
    return saw_tool_result, saw_final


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
    agent = None
    session = None
    worker_task = None
    worker_client = None
    try:
        env_key = create_environment_key(env.id)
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
        marker = workdir / "official-worker-marker.txt"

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
        saw_tool_result = False
        saw_final = False
        while time.monotonic() < deadline:
            if marker.exists() and marker.read_text() == "official-worker-ok":
                saw_tool_result, saw_final = session_has_final(admin, session.id)
                if saw_tool_result and saw_final:
                    break
            await asyncio.sleep(0.2)
        assert_true(
            marker.exists() and marker.read_text() == "official-worker-ok",
            "official worker did not execute the bash tool",
        )
        assert_true(saw_tool_result, "session events missing user.tool_result")
        assert_true(saw_final, "session events missing final agent.message")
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
            admin.beta.environments.delete(env.id)
        admin.close()


def main():
    asyncio.run(run())


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(exc, file=sys.stderr)
        sys.exit(1)
