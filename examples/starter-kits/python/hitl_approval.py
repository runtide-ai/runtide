#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Human-in-the-loop approval starter for a Runtide workspace.

Creates an agent whose `bash` tool is marked `always_ask`, sends one user
message, and watches the session event stream. When the session goes idle with
`session.status_idle.stop_reason.type == "requires_action"`, each id in
`stop_reason.event_ids` refers to a preceding `agent.tool_use` event; this
example matches the id to the recorded tool use and submits a
`user.tool_confirmation` (allow by default, deny with RUNTIDE_DEMO_DENY=1),
then keeps reading until the turn finishes with `end_turn`.

Run with the official Python SDK (a running ma-server AND an ma-worker that
claims tool work for the environment are required):

    python3 -m pip install anthropic
    python3 examples/starter-kits/python/hitl_approval.py

Environment:
    RUNTIDE_BASE_URL              default http://127.0.0.1:8080
    RUNTIDE_API_KEY               required workspace API key
    RUNTIDE_MODEL                 default claude-sonnet-4-6
    RUNTIDE_DEMO_DENY             1 to answer the approval with deny
    RUNTIDE_TURN_TIMEOUT_SECONDS  per-stream read timeout, default 120
"""

import os
import sys

import anthropic
import httpx


def as_mapping(value):
    """Return a plain dict for SDK models, raw dicts, or None."""
    if isinstance(value, dict):
        return value
    if value is None:
        return {}
    dump = getattr(value, "model_dump", None) or getattr(value, "to_dict", None)
    if callable(dump):
        dumped = dump()
        return dumped if isinstance(dumped, dict) else {}
    return {}


def text_of(event):
    content = getattr(event, "content", None)
    blocks = content if isinstance(content, (list, tuple)) else []
    parts = []
    for block in blocks:
        mapping = as_mapping(block)
        if mapping.get("type") == "text" and mapping.get("text"):
            parts.append(str(mapping["text"]))
    return "\n".join(parts)


def run_turn(client, model, deny_demo, timeout_s):
    """Create resources, stream one turn, answer approvals; returns exit code."""
    environment = client.beta.environments.create(
        name="hitl-environment",
        config={"type": "self_hosted"},
    )
    agent = client.beta.agents.create(
        name="hitl-approval-agent",
        model=model,
        tools=[
            {
                "type": "agent_toolset_20260401",
                "configs": [
                    {"name": "bash", "permission_policy": {"type": "always_ask"}}
                ],
            }
        ],
    )
    session = client.beta.sessions.create(
        agent=agent.id,
        environment_id=environment.id,
        title="hitl approval from starter kit",
    )

    tool_uses = {}  # agent.tool_use event id -> display summary
    decisions = 0
    with client.beta.sessions.events.stream(
        session.id,
        timeout=httpx.Timeout(timeout_s, connect=5.0, write=10.0, pool=5.0),
    ) as stream:
        client.beta.sessions.events.send(
            session.id,
            events=[
                {
                    "type": "user.message",
                    "content": [
                        {
                            "type": "text",
                            "text": "Use the bash tool to run exactly: "
                            "echo hello from Runtide",
                        }
                    ],
                }
            ],
        )
        for event in stream:
            if event.type == "agent.tool_use":
                summary = "%s %s" % (
                    getattr(event, "name", "?"),
                    as_mapping(getattr(event, "input", None)),
                )
                tool_uses[event.id] = summary
                print("tool approval requested: %s" % summary, flush=True)
            elif event.type == "agent.message":
                text = text_of(event)
                if text:
                    print("agent: %s" % text, flush=True)
            elif event.type == "session.error":
                error = as_mapping(getattr(event, "error", None))
                print(
                    "session error: %s: %s"
                    % (error.get("type", "unknown"), error.get("message", "")),
                    file=sys.stderr,
                )
                return 1
            elif event.type == "session.status_terminated":
                print("session terminated before the turn completed", file=sys.stderr)
                return 1
            elif event.type == "session.status_idle":
                stop_reason = as_mapping(getattr(event, "stop_reason", None))
                kind = stop_reason.get("type")
                if kind == "requires_action":
                    for tool_use_id in stop_reason.get("event_ids") or []:
                        summary = tool_uses.get(
                            tool_use_id, "pending tool use %s" % tool_use_id
                        )
                        if deny_demo:
                            confirmation = {
                                "type": "user.tool_confirmation",
                                "tool_use_id": tool_use_id,
                                "result": "deny",
                                "deny_message": "Denied by the starter-kit demo.",
                            }
                            verdict = "denied"
                        else:
                            confirmation = {
                                "type": "user.tool_confirmation",
                                "tool_use_id": tool_use_id,
                                "result": "allow",
                            }
                            verdict = "allowed"
                        client.beta.sessions.events.send(
                            session.id, events=[confirmation]
                        )
                        decisions += 1
                        print("%s: %s" % (verdict, summary), flush=True)
                    continue
                print(
                    "turn finished: stop_reason=%s (confirmations sent: %d)"
                    % (kind, decisions),
                    flush=True,
                )
                if decisions == 0:
                    print(
                        "note: the model did not call the always_ask tool this "
                        "turn; re-run to observe the approval flow",
                        file=sys.stderr,
                    )
                return 0
    return 1


def main():
    base_url = os.environ.get("RUNTIDE_BASE_URL", "http://127.0.0.1:8080").rstrip("/")
    api_key = os.environ.get("RUNTIDE_API_KEY")
    if not api_key:
        print("RUNTIDE_API_KEY is required", file=sys.stderr)
        return 2
    model = os.environ.get("RUNTIDE_MODEL", "claude-sonnet-4-6")
    deny_demo = os.environ.get("RUNTIDE_DEMO_DENY", "").lower() in ("1", "true", "yes")
    timeout_s = float(os.environ.get("RUNTIDE_TURN_TIMEOUT_SECONDS", "120"))

    client = anthropic.Anthropic(
        api_key=api_key,
        base_url=base_url,
        timeout=httpx.Timeout(timeout_s, connect=5.0),
        max_retries=0,
    )
    try:
        return run_turn(client, model, deny_demo, timeout_s)
    except anthropic.APIConnectionError as exc:
        print(
            "request to %s failed: %s; is ma-server reachable there and an "
            "ma-worker consuming this environment?" % (base_url, exc),
            file=sys.stderr,
        )
        return 1
    except anthropic.APIStatusError as exc:
        print(
            "Runtide API request failed: HTTP %s: %s" % (exc.status_code, exc.message),
            file=sys.stderr,
        )
        return 1
    finally:
        client.close()


if __name__ == "__main__":
    sys.exit(main())
