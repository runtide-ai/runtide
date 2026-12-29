#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reports drift between pinned upstream contracts and live upstream releases.

The script checks the canonical official package registries for every pinned official SDK, the
latest GitHub release of the pinned `ant` CLI, and compares the pinned OpenAPI snapshot SHA-256
with a live OpenAPI URL. Anthropic does not publish
the Managed Agents OpenAPI at a stable public URL, so the live OpenAPI source must be configured
through the documented environment override:

  RUNTIDE_UPSTREAM_OPENAPI_URL     URL (http(s) or file) of the upstream OpenAPI JSON document.
  RUNTIDE_UPSTREAM_OPENAPI_TOKEN   Optional bearer token for that URL.

Individual registry URLs may be overridden for mirrors or offline tests:

  RUNTIDE_UPSTREAM_NPM_URL         Default: https://registry.npmjs.org/@anthropic-ai/sdk/latest
  RUNTIDE_UPSTREAM_PYPI_URL        Default: https://pypi.org/pypi/anthropic/json
  RUNTIDE_UPSTREAM_GO_URL          Default: https://proxy.golang.org/github.com/anthropics/anthropic-sdk-go/@latest
  RUNTIDE_UPSTREAM_MAVEN_URL       Default: https://repo1.maven.org/maven2/com/anthropic/anthropic-java/maven-metadata.xml
  RUNTIDE_UPSTREAM_NUGET_URL       Default: https://api.nuget.org/v3-flatcontainer/anthropic/index.json
  RUNTIDE_UPSTREAM_RUBYGEMS_URL    Default: https://rubygems.org/api/v1/gems/anthropic.json
  RUNTIDE_UPSTREAM_PACKAGIST_URL   Default: https://repo.packagist.org/p2/anthropic-ai/sdk.json
  RUNTIDE_UPSTREAM_ANTHROPIC_CLI_URL
                                   Default: https://api.github.com/repos/anthropics/anthropic-cli/releases/latest

Transport failures (timeouts, connection errors, HTTP 403/429/5xx) are attempted up to three
times with jittered exponential backoff, honoring a `Retry-After` header when present.
Deterministic 4xx responses are not retried. The GitHub release lookup authenticates with
`GITHUB_TOKEN` (or `GH_TOKEN`) when the URL host is `api.github.com`.

Exit status is 0 when every source matches its pin, 1 when any source drifted, and 2 when one or
more sources were unavailable. Pass --strict to collapse availability failures into exit status
1 (the historical behavior). The OpenAPI digest check cannot pass silently: when
RUNTIDE_UPSTREAM_OPENAPI_URL is unset the script reports a configuration failure unless
--skip-openapi is passed explicitly. Direct script runs remain fail-closed by default; the
scheduled workflow passes --skip-openapi when the repository variable is unset to run the
SDK/CLI checks and record the OpenAPI check as skipped, and treats exit status 2 as a warning
annotation while drift stays a failing job.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ElementTree
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parent.parent
PINS = ROOT / "spec/pins.md"
SNAPSHOT = ROOT / "spec/anthropic/openapi.json"
DEFAULT_TIMEOUT_S = 30.0
USER_AGENT = "runtide-upstream-drift/1"
RETRY_ATTEMPTS = 3
RETRY_BACKOFF_BASE_S = 1.0
MAX_RETRY_DELAY_S = 60.0
RETRYABLE_HTTP_STATUS = frozenset({403, 429, 500, 502, 503, 504})

ROW = re.compile(r"^\|\s*(.+?)\s*\|\s*`([^`]+)`\s*\|$")
STABLE_VERSION = re.compile(r"^v?(\d+(?:\.\d+)*)$")
HTTP_METHODS = {"get", "post", "put", "patch", "delete"}

SDK_LABELS = [
    "@anthropic-ai/sdk (TypeScript)",
    "anthropic (Python)",
    "anthropic-sdk-go (Go)",
    "anthropic-java (Java)",
    "Anthropic (C#)",
    "anthropic (Ruby)",
    "anthropic-ai/sdk (PHP)",
    "anthropic-cli (ant)",
]


def parse_pins() -> dict[str, str]:
    pins: dict[str, str] = {}
    for line in PINS.read_text(encoding="utf-8").splitlines():
        match = ROW.match(line.strip())
        if match:
            label = match.group(1).replace("`", "").strip()
            pins[label] = match.group(2).strip()
    return pins


def normalize_version(version: str) -> str:
    return version.strip().lstrip("v")


def latest_stable(versions: list[str]) -> str:
    best: str | None = None
    best_key: tuple[int, ...] | None = None
    for version in versions:
        match = STABLE_VERSION.match(version.strip())
        if not match:
            continue
        key = tuple(int(part) for part in match.group(1).split("."))
        if best_key is None or key > best_key:
            best_key = key
            best = match.group(1)
    if best is None:
        raise ValueError("no stable version found")
    return best


def github_token_for(url: str) -> str | None:
    if urllib.parse.urlsplit(url).hostname != "api.github.com":
        return None
    for env_name in ("GITHUB_TOKEN", "GH_TOKEN"):
        token = os.environ.get(env_name, "").strip()
        if token:
            return token
    return None


def retry_delay_seconds(exc: BaseException, attempt: int) -> float:
    delay = RETRY_BACKOFF_BASE_S * (2 ** attempt) * random.uniform(0.8, 1.2)
    if isinstance(exc, urllib.error.HTTPError) and exc.headers is not None:
        header = (exc.headers.get("Retry-After") or "").strip()
        if header:
            retry_after: float | None = None
            try:
                retry_after = float(header)
            except ValueError:
                try:
                    when = parsedate_to_datetime(header)
                except (TypeError, ValueError):
                    when = None
                if when is not None:
                    if when.tzinfo is None:
                        when = when.replace(tzinfo=timezone.utc)
                    retry_after = (
                        when - datetime.now(timezone.utc)
                    ).total_seconds()
            if retry_after is not None:
                delay = max(delay, retry_after)
    return min(max(delay, 0.0), MAX_RETRY_DELAY_S)


def retryable_fetch_error(exc: BaseException) -> bool:
    if isinstance(exc, urllib.error.HTTPError):
        return exc.code in RETRYABLE_HTTP_STATUS
    return isinstance(
        exc,
        (
            urllib.error.URLError,
            TimeoutError,
            OSError,
            http.client.HTTPException,
        ),
    )


def fetch_bytes(url: str, timeout: float, token: str | None = None) -> bytes:
    headers = {"User-Agent": USER_AGENT, "Accept": "*/*"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    for attempt in range(RETRY_ATTEMPTS):
        request = urllib.request.Request(url, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return response.read()
        except Exception as exc:
            if not retryable_fetch_error(exc) or attempt + 1 >= RETRY_ATTEMPTS:
                raise
            time.sleep(retry_delay_seconds(exc, attempt))
    raise RuntimeError(f"failed to fetch {url}")


def parse_npm(data: bytes) -> str:
    payload = json.loads(data)
    version = payload.get("version")
    if not isinstance(version, str):
        raise ValueError("response has no string 'version'")
    return version


def parse_pypi(data: bytes) -> str:
    payload = json.loads(data)
    version = payload.get("info", {}).get("version")
    if not isinstance(version, str):
        raise ValueError("response has no string 'info.version'")
    return version


def parse_go(data: bytes) -> str:
    payload = json.loads(data)
    version = payload.get("Version")
    if not isinstance(version, str):
        raise ValueError("response has no string 'Version'")
    return version


def parse_maven(data: bytes) -> str:
    root = ElementTree.fromstring(data)
    versions = [element.text.strip() for element in root.iter("version") if element.text]
    return latest_stable(versions)


def parse_nuget(data: bytes) -> str:
    payload = json.loads(data)
    versions = payload.get("versions")
    if not isinstance(versions, list) or not all(isinstance(item, str) for item in versions):
        raise ValueError("response has no string 'versions' list")
    return latest_stable(versions)


def parse_rubygems(data: bytes) -> str:
    payload = json.loads(data)
    version = payload.get("version")
    if not isinstance(version, str):
        raise ValueError("response has no string 'version'")
    return version


def parse_packagist(data: bytes) -> str:
    payload = json.loads(data)
    packages = payload.get("packages", {})
    versions = packages.get("anthropic-ai/sdk")
    if not isinstance(versions, list):
        raise ValueError("response has no 'packages.anthropic-ai/sdk' list")
    names = [entry.get("version") for entry in versions if isinstance(entry, dict)]
    string_versions = [name for name in names if isinstance(name, str)]
    if not string_versions:
        raise ValueError("response has no string package versions")
    return latest_stable(string_versions)


def parse_github_release(data: bytes) -> str:
    payload = json.loads(data)
    tag_name = payload.get("tag_name")
    if not isinstance(tag_name, str) or not tag_name.strip():
        raise ValueError("response has no non-empty string 'tag_name'")
    return tag_name


def registry_source(
    label: str,
    env_name: str,
    default_url: str,
    parser: Callable[[bytes], str],
) -> dict[str, object]:
    return {
        "label": label,
        "env": env_name,
        "default_url": default_url,
        "parse": parser,
    }


SOURCES = [
    registry_source(
        "@anthropic-ai/sdk (TypeScript)",
        "RUNTIDE_UPSTREAM_NPM_URL",
        "https://registry.npmjs.org/@anthropic-ai/sdk/latest",
        parse_npm,
    ),
    registry_source(
        "anthropic (Python)",
        "RUNTIDE_UPSTREAM_PYPI_URL",
        "https://pypi.org/pypi/anthropic/json",
        parse_pypi,
    ),
    registry_source(
        "anthropic-sdk-go (Go)",
        "RUNTIDE_UPSTREAM_GO_URL",
        "https://proxy.golang.org/github.com/anthropics/anthropic-sdk-go/@latest",
        parse_go,
    ),
    registry_source(
        "anthropic-java (Java)",
        "RUNTIDE_UPSTREAM_MAVEN_URL",
        "https://repo1.maven.org/maven2/com/anthropic/anthropic-java/maven-metadata.xml",
        parse_maven,
    ),
    registry_source(
        "Anthropic (C#)",
        "RUNTIDE_UPSTREAM_NUGET_URL",
        "https://api.nuget.org/v3-flatcontainer/anthropic/index.json",
        parse_nuget,
    ),
    registry_source(
        "anthropic (Ruby)",
        "RUNTIDE_UPSTREAM_RUBYGEMS_URL",
        "https://rubygems.org/api/v1/gems/anthropic.json",
        parse_rubygems,
    ),
    registry_source(
        "anthropic-ai/sdk (PHP)",
        "RUNTIDE_UPSTREAM_PACKAGIST_URL",
        "https://repo.packagist.org/p2/anthropic-ai/sdk.json",
        parse_packagist,
    ),
    registry_source(
        "anthropic-cli (ant)",
        "RUNTIDE_UPSTREAM_ANTHROPIC_CLI_URL",
        "https://api.github.com/repos/anthropics/anthropic-cli/releases/latest",
        parse_github_release,
    ),
]


def describe_error(exc: BaseException) -> str:
    if isinstance(exc, urllib.error.HTTPError):
        return f"HTTP {exc.code} {exc.reason}"
    if isinstance(exc, urllib.error.URLError):
        return f"URL error: {exc.reason}"
    return f"{type(exc).__name__}: {exc}"


def spec_operations(spec: dict) -> set[tuple[str, str]]:
    operations: set[tuple[str, str]] = set()
    paths = spec.get("paths")
    if not isinstance(paths, dict):
        raise ValueError("OpenAPI document has no 'paths' object")
    for path, item in paths.items():
        if not isinstance(item, dict):
            continue
        for method in item:
            if method.lower() in HTTP_METHODS:
                operations.add((method.upper(), path))
    return operations


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Compare pinned SDK versions and the pinned OpenAPI digest against live upstream "
            "releases and report drift."
        )
    )
    parser.add_argument(
        "--skip-openapi",
        action="store_true",
        help=(
            "Skip the live OpenAPI digest check and record it as skipped. Direct script runs "
            "remain fail-closed by default; the scheduled workflow passes this flag when "
            "RUNTIDE_UPSTREAM_OPENAPI_URL is unset."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=float(os.environ.get("RUNTIDE_UPSTREAM_TIMEOUT_S", DEFAULT_TIMEOUT_S)),
        help="Per-request timeout in seconds (default: 30, or RUNTIDE_UPSTREAM_TIMEOUT_S).",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help=(
            "Exit 1 when one or more upstream sources are unavailable (historical behavior). "
            "Without this flag, unavailable sources exit 2 so scheduled runs can warn while "
            "reported drift still exits 1."
        ),
    )
    args = parser.parse_args()

    pins = parse_pins()
    missing_pins = [label for label in SDK_LABELS if label not in pins]
    if "Anthropic OpenAPI SHA-256" not in pins:
        missing_pins.append("Anthropic OpenAPI SHA-256")
    if missing_pins:
        for label in missing_pins:
            print(f"ERROR: spec/pins.md is missing pin row {label!r}", file=sys.stderr)
        return 1

    print("Upstream drift report")
    drifted = 0
    current = 0
    failed = 0
    skipped = 0

    def probe_source(source: dict[str, object]) -> tuple[str, str | None, str | None]:
        label = str(source["label"])
        env_name = str(source["env"])
        url = os.environ.get(env_name, "").strip() or str(source["default_url"])
        parse = source["parse"]
        assert callable(parse)
        try:
            upstream = parse(
                fetch_bytes(url, args.timeout, token=github_token_for(url))
            )
        except Exception as exc:  # report every upstream failure
            return label, None, f"{describe_error(exc)} from {url}"
        return label, upstream, None

    with ThreadPoolExecutor(max_workers=min(8, len(SOURCES))) as pool:
        results = list(pool.map(probe_source, SOURCES))

    for label, upstream, error in results:
        pinned = pins[label]
        if error is not None:
            print(f"  {label}: pinned {pinned}, upstream FETCH FAILED ({error}) - FAILED")
            failed += 1
            continue
        assert upstream is not None
        if normalize_version(upstream) == normalize_version(pinned):
            print(f"  {label}: pinned {pinned}, upstream {upstream} - ok")
            current += 1
        else:
            print(f"  {label}: pinned {pinned}, upstream {upstream} - DRIFT")
            drifted += 1

    pinned_digest = pins["Anthropic OpenAPI SHA-256"]
    openapi_url = os.environ.get("RUNTIDE_UPSTREAM_OPENAPI_URL", "").strip()
    if args.skip_openapi:
        print(
            "  Anthropic OpenAPI snapshot: SKIPPED (--skip-openapi; "
            "live digest not verified)"
        )
        skipped += 1
    elif not openapi_url:
        print(
            "  Anthropic OpenAPI snapshot: pinned sha256 "
            f"{pinned_digest}, upstream not configured - FAILED "
            "(set RUNTIDE_UPSTREAM_OPENAPI_URL; Anthropic does not publish the Managed Agents "
            "OpenAPI at a stable public URL)"
        )
        failed += 1
    else:
        token = os.environ.get("RUNTIDE_UPSTREAM_OPENAPI_TOKEN", "").strip() or None
        try:
            upstream_bytes = fetch_bytes(openapi_url, args.timeout, token=token)
            upstream_digest = hashlib.sha256(upstream_bytes).hexdigest()
            upstream_spec = json.loads(upstream_bytes)
            if not isinstance(upstream_spec, dict):
                raise ValueError("upstream OpenAPI document is not a JSON object")
            upstream_ops = spec_operations(upstream_spec)
        except Exception as exc:  # report every upstream failure
            print(
                f"  Anthropic OpenAPI snapshot: pinned sha256 {pinned_digest}, "
                f"upstream FETCH FAILED ({describe_error(exc)}) from {openapi_url} - FAILED"
            )
            failed += 1
        else:
            if upstream_digest == pinned_digest:
                print(
                    f"  Anthropic OpenAPI snapshot: pinned sha256 {pinned_digest}, "
                    f"upstream {upstream_digest} - ok"
                )
                current += 1
            else:
                try:
                    local_spec = json.loads(SNAPSHOT.read_text(encoding="utf-8"))
                    local_ops = spec_operations(local_spec)
                except (OSError, ValueError) as exc:
                    print(
                        f"  Anthropic OpenAPI snapshot: pinned sha256 {pinned_digest}, "
                        f"upstream sha256 {upstream_digest} - DRIFT "
                        f"(could not diff local snapshot: {describe_error(exc)})"
                    )
                else:
                    added = sorted(upstream_ops - local_ops)
                    removed = sorted(local_ops - upstream_ops)
                    print(
                        f"  Anthropic OpenAPI snapshot: pinned sha256 {pinned_digest}, "
                        f"upstream sha256 {upstream_digest} - DRIFT "
                        f"({len(added)} upstream operations not in snapshot, "
                        f"{len(removed)} snapshot operations removed upstream)"
                    )
                    for method, path in added[:10]:
                        print(f"    + {method} {path}")
                    for method, path in removed[:10]:
                        print(f"    - {method} {path}")
                    if len(added) > 10 or len(removed) > 10:
                        print("    (operation list truncated)")
                drifted += 1

    print(
        f"Summary: {drifted} drifted, {current} current, {failed} failed, {skipped} skipped"
    )
    if drifted:
        return 1
    if failed:
        return 1 if args.strict else 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
