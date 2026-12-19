#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Minimal official-SDK starter for a Runtide workspace.

Creates a self-hosted environment, an agent, and a session, then streams the
session while sending one user message. Requires the official Python SDK:

    python3 -m pip install anthropic

Environment:
    RUNTIDE_BASE_URL (default http://127.0.0.1:8080)
    RUNTIDE_API_KEY  (required workspace API key)
"""

import os
import sys

import anthropic
import httpx

BASE_URL = os.environ.get("RUNTIDE_BASE_URL", "http://127.0.0.1:8080").rstrip("/")
API_KEY = os.environ.get("RUNTIDE_API_KEY")
if not API_KEY:
    print("RUNTIDE_API_KEY is required", file=sys.stderr)
    sys.exit(2)

client = anthropic.Anthropic(
    api_key=API_KEY,
    base_url=BASE_URL,
    timeout=httpx.Timeout(30.0, connect=5.0),
    max_retries=0,
)

environment = client.beta.environments.create(
    name="starter-environment",
    config={"type": "self_hosted"},
)
agent = client.beta.agents.create(
    name="starter-agent",
    model="claude-sonnet-4-6",
    tools=[{"type": "agent_toolset_20260401"}],
)
session = client.beta.sessions.create(
    agent=agent.id,
    environment_id=environment.id,
    title="hello from starter kit",
)

try:
    with client.beta.sessions.events.stream(session.id) as stream:
        client.beta.sessions.events.send(
            session.id,
            events=[
                {
                    "type": "user.message",
                    "content": [{"type": "text", "text": "Say hello from Runtide."}],
                }
            ],
        )
        for event in stream:
            print(event.type, flush=True)
            if event.type in ("session.status_idle", "session.status_terminated"):
                break
finally:
    client.close()
