#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official anthropic Python SDK compatibility smoke against a local Runtide server."""

import hashlib
import os
import sys
import threading
import time
import uuid

import anthropic
import httpx


BASE_URL = os.environ.get("RUNTIDE_BASE_URL", "http://127.0.0.1:8080")
API_KEY = os.environ.get("RUNTIDE_API_KEY")
if not API_KEY:
    print("RUNTIDE_API_KEY is required", file=sys.stderr)
    sys.exit(2)

SSE_TIMEOUT_S = float(os.environ.get("RUNTIDE_SMOKE_SSE_TIMEOUT_MS", "15000")) / 1000.0
STAMP = "%d-%s" % (int(time.time() * 1000), uuid.uuid4().hex[:8])

client = anthropic.Anthropic(
    api_key=API_KEY,
    base_url=BASE_URL,
    timeout=httpx.Timeout(30.0, connect=5.0),
    max_retries=0,
)
created = []


def assert_true(condition, message):
    if not condition:
        raise AssertionError(message)


def expect_status(fn, status, label):
    try:
        fn()
    except anthropic.APIStatusError as exc:
        assert_true(
            exc.status_code == status,
            "%s: expected HTTP %s, got %s" % (label, status, exc.status_code),
        )
        body = exc.body
        assert_true(isinstance(body, dict), "%s: error body is not an object" % label)
        assert_true(body.get("type") == "error", "%s: missing error envelope type" % label)
        inner = body.get("error")
        assert_true(isinstance(inner, dict), "%s: missing error object" % label)
        assert_true(isinstance(inner.get("message"), str), "%s: missing error message" % label)
        return exc
    raise AssertionError("%s: expected HTTP %s, got success" % (label, status))


def cleanup():
    for step in reversed(created):
        try:
            step()
        except Exception:
            # Best-effort cleanup; CI uses a disposable database.
            pass


def sse_worker(session_id, errors, observed):
    worker_client = anthropic.Anthropic(
        api_key=API_KEY,
        base_url=BASE_URL,
        timeout=httpx.Timeout(SSE_TIMEOUT_S, connect=5.0),
        max_retries=0,
    )
    try:
        with worker_client.beta.sessions.events.stream(
            session_id,
            event_deltas=["agent.message", "agent.thinking"],
            timeout=httpx.Timeout(SSE_TIMEOUT_S, connect=5.0, write=10.0, pool=5.0),
        ) as stream:
            sent = worker_client.beta.sessions.events.send(
                session_id,
                events=[
                    {
                        "type": "user.message",
                        "content": [{"type": "text", "text": "sdk smoke hello"}],
                    }
                ],
            )
            assert_true(sent.data, "session SSE message send returned no events")
            message_id = sent.data[0].id
            saw_message = False
            interrupt_sent = False
            for event in stream:
                observed.append(event.type)
                if event.type == "user.message" and getattr(event, "id", None) == message_id:
                    saw_message = True
                if saw_message and not interrupt_sent:
                    worker_client.beta.sessions.events.send(
                        session_id,
                        events=[{"type": "user.interrupt"}],
                    )
                    interrupt_sent = True
                if event.type == "user.interrupt":
                    observed.append("saw-interrupt")
                    break
            assert_true(saw_message, "session SSE stream did not deliver user.message")
            assert_true(interrupt_sent, "session SSE stream did not send user.interrupt")
    except BaseException as exc:  # surfaced on the main thread
        errors.append(exc)
    finally:
        try:
            worker_client.close()
        except Exception:
            pass


def run_stream_interrupt(session_id):
    errors = []
    observed = []
    thread = threading.Thread(
        target=sse_worker,
        args=(session_id, errors, observed),
        name="sse-smoke",
        daemon=True,
    )
    thread.start()
    thread.join(SSE_TIMEOUT_S + 5.0)
    if thread.is_alive():
        raise AssertionError(
            "session SSE stream timed out after %.1fs (observed %r)" % (SSE_TIMEOUT_S, observed)
        )
    if errors:
        raise errors[0]
    assert_true("saw-interrupt" in observed, "session SSE stream did not deliver user.interrupt")
    return observed


def main():
    # Error envelope: unsupported cloud environments are rejected.
    expect_status(
        lambda: client.beta.environments.create(
            name="sdk-smoke-cloud-%s" % STAMP,
            config={"type": "cloud"},
        ),
        400,
        "cloud environment",
    )

    # Idempotency-Key replay.
    idem_key = "sdk-smoke-%s" % STAMP
    env_payload = {
        "name": "sdk-smoke-env-%s" % STAMP,
        "config": {"type": "self_hosted"},
        "metadata": {"smoke": "1"},
    }
    env = client.beta.environments.create(
        **env_payload, extra_headers={"Idempotency-Key": idem_key}
    )
    created.append(lambda: client.beta.environments.delete(env.id))
    env_replay = client.beta.environments.create(
        **env_payload, extra_headers={"Idempotency-Key": idem_key}
    )
    assert_true(
        env_replay.id == env.id, "idempotent environment create returned a different id"
    )
    env_list = client.beta.environments.list(limit=10).data
    assert_true(
        any(item.id == env.id for item in env_list),
        "environment list missing created item",
    )
    env_fetched = client.beta.environments.retrieve(env.id)
    assert_true(env_fetched.id == env.id, "environment retrieve mismatch")
    env_updated = client.beta.environments.update(env.id, description="sdk smoke")
    assert_true(env_updated.description == "sdk smoke", "environment update mismatch")

    # Agent CRUD, versions, and optimistic concurrency.
    agent = client.beta.agents.create(
        name="sdk-smoke-agent-%s" % STAMP,
        model="claude-sonnet-4-6",
        description="sdk smoke",
        tools=[{"type": "agent_toolset_20260401"}],
        metadata={"smoke": "1"},
    )
    created.append(lambda: client.beta.agents.archive(agent.id))
    assert_true(agent.version == 1, "new agent version should be 1")
    agent_fetched = client.beta.agents.retrieve(agent.id)
    assert_true(agent_fetched.id == agent.id, "agent retrieve mismatch")
    agent_list = client.beta.agents.list(limit=10).data
    assert_true(
        any(item.id == agent.id for item in agent_list),
        "agent list missing created item",
    )
    agent_updated = client.beta.agents.update(
        agent.id, version=1, description="sdk smoke v2"
    )
    assert_true(agent_updated.version == 2, "agent update should create version 2")
    versions = client.beta.agents.versions.list(agent.id, limit=10).data
    assert_true(
        any(item.version == 2 for item in versions), "agent versions missing v2"
    )

    # Files upload/list/metadata/download/delete.
    file_content = "sdk smoke file %s\n" % STAMP
    file_meta = client.beta.files.upload(
        file=("smoke-%s.txt" % STAMP, file_content.encode("utf-8"), "text/plain")
    )
    file_deleted = False

    def delete_file():
        nonlocal file_deleted
        if not file_deleted:
            client.beta.files.delete(file_meta.id)
            file_deleted = True

    created.append(delete_file)
    metadata = client.beta.files.retrieve_metadata(file_meta.id)
    assert_true(metadata.id == file_meta.id, "file metadata mismatch")
    assert_true(
        metadata.size_bytes == len(file_content.encode("utf-8")), "file size mismatch"
    )
    files = client.beta.files.list(limit=10).data
    assert_true(
        any(item.id == file_meta.id for item in files), "file list missing uploaded file"
    )
    download = client.beta.files.download(file_meta.id)
    downloaded = download.read()
    assert_true(
        downloaded == file_content.encode("utf-8"), "file download content mismatch"
    )
    delete_file()

    # Memory store and memories CRUD + versions + delete precondition.
    store = client.beta.memory_stores.create(
        name="sdk-smoke-store-%s" % STAMP,
        description="sdk smoke",
    )
    created.append(lambda: client.beta.memory_stores.delete(store.id))
    store_fetched = client.beta.memory_stores.retrieve(store.id)
    assert_true(store_fetched.id == store.id, "memory store retrieve mismatch")
    stores = client.beta.memory_stores.list(limit=10).data
    assert_true(
        any(item.id == store.id for item in stores), "memory store list missing item"
    )
    memory = client.beta.memory_stores.memories.create(
        store.id,
        path="/notes/smoke-%s.md" % STAMP,
        content="first",
        view="full",
    )
    assert_true(memory.content == "first", "memory create content mismatch")
    memory_fetched = client.beta.memory_stores.memories.retrieve(
        memory.id, memory_store_id=store.id, view="full"
    )
    assert_true(memory_fetched.id == memory.id, "memory retrieve mismatch")
    memory_updated = client.beta.memory_stores.memories.update(
        memory.id,
        memory_store_id=store.id,
        content="second",
        precondition={
            "type": "content_sha256",
            "content_sha256": memory.content_sha256,
        },
    )
    expected_sha = hashlib.sha256(b"second").hexdigest()
    assert_true(memory_updated.content == "second", "memory update content mismatch")
    assert_true(
        memory_updated.content_sha256 == expected_sha, "memory update hash mismatch"
    )
    expect_status(
        lambda: client.beta.memory_stores.memories.update(
            memory.id,
            memory_store_id=store.id,
            content="stale",
            precondition={
                "type": "content_sha256",
                "content_sha256": memory.content_sha256,
            },
        ),
        409,
        "memory update stale precondition",
    )
    memories = client.beta.memory_stores.memories.list(
        store.id, limit=10, view="full"
    ).data
    assert_true(
        any(item.id == memory.id for item in memories), "memory list missing item"
    )
    memory_versions = client.beta.memory_stores.memory_versions.list(
        store.id, limit=10, view="full"
    ).data
    assert_true(
        len(memory_versions) >= 2,
        "memory versions should include create and update",
    )
    expect_status(
        lambda: client.beta.memory_stores.memories.delete(
            memory.id,
            memory_store_id=store.id,
            expected_content_sha256=memory.content_sha256,
        ),
        409,
        "memory delete stale precondition",
    )
    deleted_memory = client.beta.memory_stores.memories.delete(
        memory.id,
        memory_store_id=store.id,
        expected_content_sha256=memory_updated.content_sha256,
    )
    assert_true(deleted_memory.id == memory.id, "memory delete id mismatch")

    # Skill creation, version listing/content, and retrieval.
    skill_manifest = (
        "---\nname: sdk-smoke-%s\ndescription: sdk smoke\n---\n# Smoke\n" % STAMP
    )
    skill = client.beta.skills.create(
        files=[
            (
                "sdk-smoke-%s/SKILL.md" % STAMP,
                skill_manifest.encode("utf-8"),
                "text/markdown",
            )
        ],
        display_title="sdk-smoke-%s" % STAMP,
    )
    created.append(lambda: client.beta.skills.delete(skill.id))
    skill_fetched = client.beta.skills.retrieve(skill.id)
    assert_true(skill_fetched.id == skill.id, "skill retrieve mismatch")
    skill_versions = client.beta.skills.versions.list(skill.id, limit=10).data
    assert_true(len(skill_versions) >= 1, "skill versions missing initial version")
    skill_zip = client.beta.skills.versions.download(
        skill_versions[0].version, skill_id=skill.id
    )
    zip_bytes = skill_zip.read()
    assert_true(len(zip_bytes) > 0, "skill content download empty")

    # Vaults and credentials.
    vault = client.beta.vaults.create(
        display_name="sdk-smoke-vault-%s" % STAMP,
        metadata={"smoke": "1"},
    )
    created.append(lambda: client.beta.vaults.delete(vault.id))
    vault_fetched = client.beta.vaults.retrieve(vault.id)
    assert_true(vault_fetched.id == vault.id, "vault retrieve mismatch")
    credential_secret = "sdk-smoke-secret"
    credential = client.beta.vaults.credentials.create(
        vault.id,
        display_name="sdk-smoke-cred-%s" % STAMP,
        auth={
            "type": "static_bearer",
            "token": credential_secret,
            "mcp_server_url": "https://example.invalid/mcp",
        },
    )
    created.append(
        lambda: client.beta.vaults.credentials.delete(
            credential.id, vault_id=vault.id
        )
    )
    assert_true(
        credential.id.startswith("vcrd_"), "credential id prefix mismatch"
    )
    credential_fetched = client.beta.vaults.credentials.retrieve(
        credential.id, vault_id=vault.id
    )
    assert_true(
        credential_fetched.id == credential.id, "credential retrieve mismatch"
    )
    assert_true(
        credential_secret not in credential_fetched.model_dump_json(),
        "secret leaked in credential response",
    )

    # Session, SSE stream (message -> events -> interrupt), events, and CRUD/archive.
    session = client.beta.sessions.create(
        agent=agent.id,
        environment_id=env.id,
        title="sdk smoke session",
        metadata={"quickstart": "sdk-compat"},
    )
    created.append(lambda: client.beta.sessions.delete(session.id))
    run_stream_interrupt(session.id)

    sent_events = client.beta.sessions.events.list(
        session.id, limit=100, order="asc"
    ).data
    assert_true(
        any(event.type == "user.message" for event in sent_events),
        "event list missing user.message",
    )
    assert_true(
        any(event.type == "user.interrupt" for event in sent_events),
        "event list missing interrupt",
    )
    session_fetched = client.beta.sessions.retrieve(session.id)
    assert_true(
        session_fetched.title == "sdk smoke session", "session retrieve mismatch"
    )
    updated_session = client.beta.sessions.update(
        session.id, title="sdk smoke renamed"
    )
    assert_true(
        updated_session.title == "sdk smoke renamed", "session update mismatch"
    )
    session_list = client.beta.sessions.list(limit=10).data
    assert_true(
        any(item.id == session.id for item in session_list),
        "session list missing item",
    )
    archived_session = client.beta.sessions.archive(session.id)
    assert_true(
        archived_session.archived_at is not None, "session archive missing archived_at"
    )
    session_archived = client.beta.sessions.retrieve(session.id)
    assert_true(
        session_archived.archived_at is not None,
        "archived session retrieve missing archived_at",
    )

    print("Python SDK smoke passed")


try:
    main()
except Exception as exc:
    print(exc, file=sys.stderr)
    sys.exit(1)
finally:
    cleanup()
    try:
        client.close()
    except Exception:
        pass
