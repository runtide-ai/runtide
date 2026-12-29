#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Official ant CLI worker compatibility smoke against local Runtide.

Pins github.com/anthropics/anthropic-cli v2.20.0 (the `ant` binary), creates a
self-hosted environment/agent/session through the HTTP API, runs
`ant beta:worker poll` with the default host toolset, and waits for the bash
tool to write the marker file and the session to finish.
"""

import hashlib
import json
import os
import pathlib
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
import uuid
import zipfile

ANT_VERSION = "2.20.0"
ANT_RELEASE_BASE = (
    f"https://github.com/anthropics/anthropic-cli/releases/download/v{ANT_VERSION}"
)
BASE_URL = os.environ.get("RUNTIDE_BASE_URL", "http://127.0.0.1:8080").rstrip("/")
API_KEY = os.environ.get("RUNTIDE_API_KEY")
TIMEOUT_S = float(os.environ.get("RUNTIDE_WORKER_TIMEOUT_MS", "30000")) / 1000.0
STAMP = "%d-%s" % (int(time.time() * 1000), uuid.uuid4().hex[:8])
HEADERS = {
    "x-api-key": API_KEY or "",
    "anthropic-version": "2023-06-01",
    "anthropic-beta": "managed-agents-2026-04-01",
    "user-agent": "runtide-ant-worker-smoke",
}
MARKER_NAME = "official-worker-marker.txt"
MARKER_CONTENT = "official-worker-ok"
FINAL_TEXT = "official-worker-done"
PROBE_TOOLS = ("send_to_agent", "web_search")


def assert_true(condition, message):
    if not condition:
        raise AssertionError(message)


def request(method, path, body=None, timeout=30.0):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        method=method,
        headers={**HEADERS, **({"content-type": "application/json"} if data else {})},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode("utf-8", "replace")
        raise RuntimeError(f"{method} {path} failed with {exc.code}: {detail}") from exc
    return json.loads(raw) if raw else None


def create_environment_key(env_id):
    response = request(
        "POST",
        f"/v1/runtide/admin/environments/{env_id}/keys",
        {},
        timeout=15.0,
    )
    key = response.get("key")
    key_id = response.get("id")
    assert_true(isinstance(key, str) and key.startswith("ma_env_"), "missing env key")
    assert_true(isinstance(key_id, str) and key_id, "missing env key id")
    return key, key_id


def event_text(event):
    parts = []
    for block in event.get("content") or []:
        if isinstance(block, dict) and block.get("type") == "text":
            text = block.get("text")
            if isinstance(text, str):
                parts.append(text)
    return "".join(parts)


def session_progress(session_id):
    progress = {
        "saw_tool_result": False,
        "saw_final": False,
        "saw_idle": False,
        "probe_uses": {},
        "probe_results": {},
    }
    page = None
    while True:
        query = "limit=100&order=asc"
        if page:
            query += f"&page={page}"
        response = request("GET", f"/v1/sessions/{session_id}/events?{query}")
        for event in response.get("data") or []:
            event_type = event.get("type")
            if event_type == "user.tool_result":
                progress["saw_tool_result"] = True
            if event_type == "session.status_idle":
                progress["saw_idle"] = True
            if event_type == "agent.message" and FINAL_TEXT in event_text(event):
                progress["saw_final"] = True
            if event_type == "agent.tool_use" and event.get("name") in PROBE_TOOLS:
                tool_use_id = event.get("id")
                if isinstance(tool_use_id, str):
                    progress["probe_uses"][tool_use_id] = event.get("name")
            if event_type in ("agent.tool_result", "user.tool_result"):
                tool_use_id = event.get("tool_use_id")
                if isinstance(tool_use_id, str):
                    progress["probe_results"].setdefault(tool_use_id, []).append(
                        event.get("is_error") is True
                    )
        page = response.get("next_page")
        if not page:
            break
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


def release_asset():
    system = platform.system().lower()
    machine = platform.machine().lower()
    arch = {
        "x86_64": "amd64",
        "amd64": "amd64",
        "aarch64": "arm64",
        "arm64": "arm64",
        "armv7l": "armv6",
        "i386": "386",
        "i686": "386",
    }.get(machine)
    if system == "darwin" and arch in ("amd64", "arm64"):
        return f"ant_{ANT_VERSION}_macos_{arch}.zip", "zip"
    if system == "linux" and arch in ("amd64", "arm64", "386", "armv6"):
        return f"ant_{ANT_VERSION}_linux_{arch}.tar.gz", "tar.gz"
    if system == "windows" and arch in ("amd64", "arm64", "386"):
        return f"ant_{ANT_VERSION}_windows_{arch}.zip", "zip"
    raise RuntimeError(f"unsupported platform for ant v{ANT_VERSION}: {system}/{machine}")


def urlopen_with_retries(url, attempts=4, timeout=120.0):
    last_error = None
    for attempt in range(attempts):
        try:
            return urllib.request.urlopen(url, timeout=timeout)
        except Exception as exc:  # noqa: BLE001 - retry transport failures
            last_error = exc
            if attempt + 1 < attempts:
                time.sleep(1 + attempt)
    raise RuntimeError(f"failed to download {url}: {last_error}")


def expected_sha256(asset):
    checksums_url = f"{ANT_RELEASE_BASE}/ant_{ANT_VERSION}_checksums.txt"
    with urlopen_with_retries(checksums_url, timeout=30.0) as response:
        lines = response.read().decode("utf-8").splitlines()
    for line in lines:
        parts = line.split()
        if len(parts) >= 2 and parts[-1].lstrip("*") == asset:
            return parts[0].lower()
    raise RuntimeError(f"checksum for {asset} not found in {checksums_url}")


def download_ant():
    asset, archive_kind = release_asset()
    cache_root = pathlib.Path(
        os.environ.get("ANT_CACHE_DIR")
        or pathlib.Path.home() / ".cache" / "runtide-ant"
    )
    target_dir = cache_root / f"v{ANT_VERSION}"
    binary_name = "ant.exe" if os.name == "nt" else "ant"
    target = target_dir / binary_name
    if target.exists() and os.access(target, os.X_OK):
        return target

    target_dir.mkdir(parents=True, exist_ok=True)
    url = f"{ANT_RELEASE_BASE}/{asset}"
    checksum = expected_sha256(asset)
    archived = pathlib.Path(tempfile.mkstemp(prefix=f"{asset}.", dir=target_dir)[1])
    try:
        digest = hashlib.sha256()
        with urlopen_with_retries(url, attempts=4, timeout=300.0) as response, (
            archived.open("wb")
        ) as out:
            while True:
                chunk = response.read(1024 * 1024)
                if not chunk:
                    break
                digest.update(chunk)
                out.write(chunk)
        actual = digest.hexdigest()
        if actual != checksum:
            raise RuntimeError(
                f"checksum mismatch for {asset}: expected {checksum}, got {actual}"
            )

        extracted = target_dir / f"{binary_name}.tmp"
        if archive_kind == "zip":
            with zipfile.ZipFile(archived) as archive:
                members = [
                    name
                    for name in archive.namelist()
                    if pathlib.PurePosixPath(name).name == binary_name
                ]
                assert_true(bool(members), f"{asset} does not contain {binary_name}")
                with archive.open(members[0]) as src, extracted.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
        else:
            with tarfile.open(archived, "r:gz") as archive:
                members = [
                    member
                    for member in archive.getmembers()
                    if member.isfile()
                    and pathlib.PurePosixPath(member.name).name == binary_name
                ]
                assert_true(bool(members), f"{asset} does not contain {binary_name}")
                src = archive.extractfile(members[0])
                assert_true(src is not None, f"{asset} member {binary_name} unreadable")
                with src, extracted.open("wb") as dst:
                    shutil.copyfileobj(src, dst)
        extracted.chmod(0o755)
        os.replace(extracted, target)
        return target
    finally:
        archived.unlink(missing_ok=True)


def resolve_ant():
    ant_bin = os.environ.get("ANT_BIN")
    if ant_bin:
        path = pathlib.Path(ant_bin)
        if not path.exists():
            raise RuntimeError(f"ANT_BIN does not exist: {ant_bin}")
        return path
    return download_ant()


def ant_version(ant_bin):
    try:
        result = subprocess.run(
            [str(ant_bin), "--version"],
            capture_output=True,
            text=True,
            timeout=15,
            check=False,
        )
    except Exception:  # noqa: BLE001 - version is diagnostic only
        return "unknown"
    output = (result.stdout or result.stderr).strip()
    match = re.search(r"\d+\.\d+\.\d+", output)
    return match.group(0) if match else output


def terminate_process(process):
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pass


def tail(path, limit=4000):
    try:
        text = path.read_text(errors="replace")
    except OSError:
        return ""
    return text[-limit:]


def run():
    ant_bin = resolve_ant()
    version = ant_version(ant_bin)
    if version != "unknown":
        assert_true(
            version == ANT_VERSION,
            f"expected official ant v{ANT_VERSION}, got {version}",
        )
    else:
        print(f"ant version unknown; using {ant_bin}")

    env = request(
        "POST",
        "/v1/environments",
        {"name": f"official-ant-worker-env-{STAMP}", "config": {"type": "self_hosted"}},
    )
    env_id = env["id"]
    env_key_id = None
    agent = None
    session = None
    process = None
    log_path = None
    workdir = pathlib.Path(tempfile.mkdtemp(prefix="runtide-official-ant-worker-"))
    marker = workdir / MARKER_NAME
    try:
        env_key, env_key_id = create_environment_key(env_id)
        agent = request(
            "POST",
            "/v1/agents",
            {
                "name": f"official-ant-worker-agent-{STAMP}",
                "model": "claude-sonnet-4-6",
                "tools": [{"type": "agent_toolset_20260401"}],
            },
        )
        session = request(
            "POST",
            "/v1/sessions",
            {
                "agent": agent["id"],
                "environment_id": env_id,
                "title": f"official-ant-worker-{STAMP}",
            },
        )

        log_path = workdir / "ant-worker.log"
        child_env = dict(os.environ)
        for key in (
            "ANTHROPIC_API_KEY",
            "ANTHROPIC_AUTH_TOKEN",
            "ANTHROPIC_BASE_URL",
            "ANTHROPIC_ENVIRONMENT_ID",
            "ANTHROPIC_ENVIRONMENT_KEY",
            "ANTHROPIC_PROFILE",
            "ANTHROPIC_WORKSPACE_ID",
        ):
            child_env.pop(key, None)
        child_env["ANTHROPIC_ENVIRONMENT_KEY"] = env_key
        child_env["NO_COLOR"] = "1"
        child_env.setdefault("ANTHROPIC_CUSTOM_HEADERS", "")

        command = [
            str(ant_bin),
            "beta:worker",
            "poll",
            "--base-url",
            BASE_URL,
            "--environment-id",
            env_id,
            "--workdir",
            str(workdir),
            "--worker-id",
            f"official-ant-worker-{STAMP}",
            "--max-idle",
            "1s",
            "--log-format",
            "text",
        ]
        with log_path.open("wb") as log_file:
            process = subprocess.Popen(
                command,
                env=child_env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )

        request(
            "POST",
            f"/v1/sessions/{session['id']}/events",
            {
                "events": [
                    {
                        "type": "user.message",
                        "content": [{"type": "text", "text": "run the worker smoke"}],
                    }
                ]
            },
        )

        deadline = time.monotonic() + TIMEOUT_S
        progress = None
        while time.monotonic() < deadline:
            if process.poll() is not None:
                raise AssertionError(
                    f"ant worker exited early with code {process.returncode}:\n"
                    f"{tail(log_path)}"
                )
            if marker.exists() and marker.read_text() == MARKER_CONTENT:
                progress = session_progress(session["id"])
                if (
                    progress["saw_tool_result"]
                    and progress["saw_final"]
                    and progress["saw_idle"]
                ):
                    break
            time.sleep(0.2)
        assert_true(
            marker.exists() and marker.read_text() == MARKER_CONTENT,
            "official ant worker did not execute the bash tool:\n" + tail(log_path),
        )
        if progress is None:
            progress = session_progress(session["id"])
        assert_true(progress["saw_tool_result"], "session events missing user.tool_result")
        assert_true(progress["saw_final"], "session events missing final agent.message")
        assert_true(progress["saw_idle"], "session events missing session.status_idle")
        assert_probe_results(progress)
        print(f"ant v{version} EnvironmentWorker smoke passed")
    finally:
        terminate_process(process)
        if log_path is not None and log_path.exists():
            log_path.unlink(missing_ok=True)
        for method, path in (
            ("DELETE", f"/v1/sessions/{session['id']}" if session else None),
            ("POST", f"/v1/agents/{agent['id']}/archive" if agent else None),
            (
                "DELETE",
                f"/v1/runtide/admin/environments/{env_id}/keys/{env_key_id}"
                if env_key_id
                else None,
            ),
            ("DELETE", f"/v1/environments/{env_id}" if env_id else None),
        ):
            if path is None:
                continue
            try:
                request(method, path)
            except Exception:
                pass
        shutil.rmtree(workdir, ignore_errors=True)


def main():
    if not API_KEY:
        print("RUNTIDE_API_KEY is required", file=sys.stderr)
        return 2
    run()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001 - CLI smoke reports failure clearly
        print(exc, file=sys.stderr)
        sys.exit(1)
