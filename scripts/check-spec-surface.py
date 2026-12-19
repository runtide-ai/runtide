#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verifies the pinned upstream OpenAPI snapshot against the server router surface."""

from __future__ import annotations

import collections
import hashlib
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SPEC = ROOT / "spec/anthropic/openapi.json"
PINS = ROOT / "spec/pins.md"
SERVER = ROOT / "crates/ma-server/src/router.rs"

# Upstream resource groups that this server implements. Every operation in these
# groups in the pinned OpenAPI snapshot must be wired in `build_router`, and the
# router must not expose operations from these groups that are absent upstream.
IMPLEMENTED_GROUPS = {
    "v1/agents",
    "v1/complete",
    "v1/deployment_runs",
    "v1/deployments",
    "v1/dreams",
    "v1/environments",
    "v1/files",
    "v1/memory_stores",
    "v1/models",
    "v1/skills",
    "v1/tunnels",
    "v1/user_profiles",
    "v1/vaults",
    "v1/sessions",
}

# Local administrative extensions that are not part of the pinned upstream spec.
EXTENSION_PREFIXES = ("/v1/runtide",)

HTTP_METHODS = {"get", "post", "put", "patch", "delete"}
METHOD_CALL = re.compile(r"\b(get|post|put|patch|delete)\s*\(")
PATH_LITERAL = re.compile(r'\s*"((?:[^"\\]|\\.)*)"')


def pinned_digest() -> str:
    text = PINS.read_text(encoding="utf-8")
    match = re.search(r"Anthropic OpenAPI SHA-256\s*\|\s*`([0-9a-f]{64})`", text)
    if not match:
        raise SystemExit("spec/pins.md does not contain the Anthropic OpenAPI SHA-256")
    return match.group(1)


def normalize_path(raw_path: str) -> str:
    return raw_path.split("?", 1)[0]


def group_of(path: str) -> str:
    segments = [part for part in path.strip("/").split("/") if part]
    return "/".join(segments[:2]) if len(segments) >= 2 else "/".join(segments)


def spec_operations(spec: dict) -> set[tuple[str, str]]:
    operations: set[tuple[str, str]] = set()
    for raw_path, item in spec.get("paths", {}).items():
        path = normalize_path(raw_path)
        for method in item:
            if method.lower() in HTTP_METHODS:
                operations.add((method.upper(), path))
    return operations


def find_matching(source: str, start: int, open_char: str, close_char: str) -> int:
    """Returns the index of the matching delimiter, skipping strings and line comments."""
    depth = 0
    in_string = False
    escaped = False
    i = start
    while i < len(source):
        char = source[i]
        if in_string:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                in_string = False
        elif char == '"':
            in_string = True
        elif char == "/" and i + 1 < len(source) and source[i + 1] == "/":
            newline = source.find("\n", i + 2)
            if newline == -1:
                break
            i = newline
        elif char == open_char:
            depth += 1
        elif char == close_char:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    raise SystemExit(f"unbalanced {open_char}{close_char} in router source")


def find_route_calls(source: str, base_offset: int) -> list[tuple[int, int, str, set[str]]]:
    calls: list[tuple[int, int, str, set[str]]] = []
    cursor = 0
    while True:
        index = source.find(".route", cursor)
        if index == -1:
            break
        after = index + len(".route")
        while after < len(source) and source[after].isspace():
            after += 1
        if after >= len(source) or source[after] != "(":
            cursor = after
            continue
        close = find_matching(source, after, "(", ")")
        inner = source[after + 1 : close]
        literal = PATH_LITERAL.match(inner)
        if not literal:
            raise SystemExit(f"unable to parse route path near offset {base_offset + index}")
        path = literal.group(1)
        methods = {match.lower() for match in METHOD_CALL.findall(inner[literal.end() :])}
        if not methods:
            raise SystemExit(f"unable to parse methods for route {path!r}")
        calls.append(
            (
                base_offset + index,
                base_offset + close + 1,
                path,
                methods,
            )
        )
        cursor = close + 1
    return calls


def parse_router(source: str) -> tuple[set[tuple[str, str]], list[tuple[int, int]]]:
    v1_marker = "let v1 = Router::new()"
    v1_marker_index = source.find(v1_marker)
    if v1_marker_index == -1:
        raise SystemExit("router builder does not build the v1 router")

    # Locate the function body that contains the v1 router construction. This
    # stays valid when public router constructors delegate to an inner builder.
    function_start = source.rfind("fn ", 0, v1_marker_index)
    brace = -1
    body_end = -1
    while function_start != -1:
        candidate_brace = source.find("{", function_start)
        if candidate_brace != -1 and candidate_brace < v1_marker_index:
            candidate_end = find_matching(source, candidate_brace, "{", "}")
            if candidate_end > v1_marker_index:
                brace = candidate_brace
                body_end = candidate_end
                break
        function_start = source.rfind("fn ", 0, function_start)
    if brace == -1:
        raise SystemExit(f"{SERVER} router builder has no body around the v1 router")
    body = source[brace + 1 : body_end]
    body_offset = brace + 1

    v1_start = body.find(v1_marker)
    if v1_start == -1:
        raise SystemExit("router builder does not build the v1 router")
    v1_end = body.find(";", v1_start)
    if v1_end == -1:
        raise SystemExit("unable to find the end of the v1 router expression")
    v1_source = body[v1_start:v1_end]
    outer_source = body[v1_end + 1 :]

    operations: set[tuple[str, str]] = set()
    v1_spans: list[tuple[int, int]] = []
    for start, end, path, methods in find_route_calls(
        v1_source, body_offset + v1_start
    ):
        full_path = f"/v1{path}"
        v1_spans.append((start, end))
        for method in methods:
            operations.add((method.upper(), full_path))

    for _, _, path, methods in find_route_calls(
        outer_source, body_offset + v1_end + 1
    ):
        if not path.startswith("/v1/"):
            continue
        for method in methods:
            operations.add((method.upper(), path))

    return operations, v1_spans


def validate_surface(
    router_ops: set[tuple[str, str]],
    spec_ops: set[tuple[str, str]],
) -> tuple[list[str], set[tuple[str, str]], set[tuple[str, str]]]:
    errors: list[str] = []
    upstream_ops: set[tuple[str, str]] = set()
    extension_ops: set[tuple[str, str]] = set()
    for operation in router_ops:
        _, path = operation
        if any(
            path == prefix or path.startswith(prefix + "/")
            for prefix in EXTENSION_PREFIXES
        ):
            extension_ops.add(operation)
        else:
            upstream_ops.add(operation)

    spec_by_group: dict[str, set[tuple[str, str]]] = collections.defaultdict(set)
    for operation in spec_ops:
        spec_by_group[group_of(operation[1])].add(operation)

    router_by_group: dict[str, set[tuple[str, str]]] = collections.defaultdict(set)
    for operation in upstream_ops:
        router_by_group[group_of(operation[1])].add(operation)

    for group in sorted(IMPLEMENTED_GROUPS):
        expected = spec_by_group.get(group, set())
        actual = router_by_group.get(group, set())
        if not expected and not actual:
            errors.append(
                f"configured group {group!r} is absent from both router and pinned OpenAPI"
            )
            continue
        for method, path in sorted(actual - expected):
            errors.append(
                f"router implements {method} {path} not in pinned OpenAPI ({group})"
            )
        for method, path in sorted(expected - actual):
            errors.append(
                f"pinned OpenAPI operation {method} {path} is not implemented ({group})"
            )

    for group in sorted(set(router_by_group) - IMPLEMENTED_GROUPS):
        paths = ", ".join(
            f"{method} {path}" for method, path in sorted(router_by_group[group])
        )
        errors.append(
            f"router implements undeclared group {group!r}: {paths}; "
            "add it to IMPLEMENTED_GROUPS or exclude it as an extension"
        )

    return errors, upstream_ops, extension_ops


def main() -> int:
    digest = hashlib.sha256(SPEC.read_bytes()).hexdigest()
    expected = pinned_digest()
    if digest != expected:
        print(
            f"pinned OpenAPI digest mismatch: expected {expected}, got {digest}",
            file=sys.stderr,
        )
        return 1

    spec = json.loads(SPEC.read_text(encoding="utf-8"))
    spec_ops = spec_operations(spec)
    source = SERVER.read_text(encoding="utf-8")
    router_ops, v1_spans = parse_router(source)

    errors, upstream_ops, extension_ops = validate_surface(router_ops, spec_ops)
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1

    # Self-check: removing a real route from the router source must fail validation.
    if not v1_spans:
        print("router-surface self-check failed: no v1 routes parsed", file=sys.stderr)
        return 1
    start, end = v1_spans[0]
    mutated_source = source[:start] + source[end:]
    mutated_ops, _ = parse_router(mutated_source)
    mutated_errors, _, _ = validate_surface(mutated_ops, spec_ops)
    if not mutated_errors:
        print(
            "router-surface self-check failed: deleting a route did not change validation",
            file=sys.stderr,
        )
        return 1

    spec_by_group: dict[str, set[tuple[str, str]]] = collections.defaultdict(set)
    for operation in spec_ops:
        spec_by_group[group_of(operation[1])].add(operation)
    remaining = sorted(
        (group, len(operations))
        for group, operations in spec_by_group.items()
        if group not in IMPLEMENTED_GROUPS
    )

    print(
        f"pinned OpenAPI verified: router matches {len(upstream_ops)} operations across "
        f"{len(IMPLEMENTED_GROUPS)} implemented resource groups; "
        f"{len(spec_ops)} unique path/method operations in the snapshot "
        f"(self-check passed)"
    )
    if extension_ops:
        print(
            f"non-upstream extension routes excluded: "
            f"{len(extension_ops)} operations"
        )
    if remaining:
        print(
            "unimplemented OpenAPI groups: "
            + ", ".join(f"{group}={count}" for group, count in remaining)
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
