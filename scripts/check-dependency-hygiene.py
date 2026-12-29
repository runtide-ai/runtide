#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Dependency hygiene gate for workspace crates.

Rules:
1. Every external dependency in a crate manifest (``[dependencies]``, ``[dev-dependencies]``,
   ``[build-dependencies]``, and their ``[target.<cfg>...]`` variants) must use
   ``.workspace = true``. Local path dependencies on workspace crates (``ma-*``) are allowed.
2. Every regular ``[dependencies]`` entry must be referenced from the crate's ``src/**/*.rs``
   with comments stripped. Intentional exceptions need an entry in ``UNUSED_ALLOWLIST`` with an
   explicit reason.
3. Workspace dependency direction stays within a fail-closed allow-list per crate
   (``ma-api``/``ma-domain``/``ma-tls``/``ma-probe`` are leaves; ``ma-store``/``ma-harness``/
   ``ma-provider``/``ma-worker`` cannot depend on ``ma-server``; ``ma-worker`` stays
   independent of server/store/harness/provider; unknown crates fail until registered).
 4. Controlled external dependencies stay confined to their owning crate boundary
   (``opencode-ai`` in ``ma-provider`` per ADR 0035; ``sqlx`` production deps in ``ma-store``
   per ADR 0034; ``rmcp`` in ``ma-harness``; ``bollard`` in ``ma-worker``; ``axum`` production
   deps in ``ma-http``/``ma-server`` and explicitly listed test-only dev deps).
5. ``install_default(`` for the rustls crypto provider is only allowed in ``crates/ma-tls/src``;
   all other crates must call ``ma_tls::ensure_crypto_provider()``.

Python 3.9 compatible (no ``tomllib``); parses only the dependency-table subset of TOML.
"""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CRATES_DIR = ROOT / "crates"

# (crate, dependency) -> explicit reason. Keep empty unless a dependency is intentionally
# referenced in a way the source scan cannot see.
UNUSED_ALLOWLIST = {}

DEP_SECTIONS = ("dependencies", "dev-dependencies", "build-dependencies")
ENTRY_RE = re.compile(r"^([A-Za-z0-9_-]+)\s*(?:\.\s*([A-Za-z0-9_-]+)\s*)?=\s*(.*)$")


def dep_table_kind(header):
    """Returns (is_dependency_table, is_regular_dependencies) for a TOML table header."""
    parts = header.split(".")
    if parts == ["dependencies"]:
        return True, True
    if len(parts) == 1 and parts[0] in ("dev-dependencies", "build-dependencies"):
        return True, False
    if len(parts) == 3 and parts[0] == "target" and parts[2] in DEP_SECTIONS:
        return True, False
    return False, False


def parse_manifest(path):
    """Returns dependency entries from one Cargo.toml as dicts.

    Each entry has: line (1-based), name, key (the dotted key before ``=`` or None for an
    inline table), value (inline-table text with continuation lines joined).
    """
    entries = []
    is_dep = False
    is_regular = False
    lines = path.read_text(encoding="utf-8").splitlines()
    index = 0
    while index < len(lines):
        line = lines[index].strip()
        line_no = index + 1
        index += 1
        if not line or line.startswith("#"):
            continue
        if line.startswith("["):
            end = line.find("]")
            header = line[1:end].strip() if end != -1 else line.strip("[]").strip()
            is_dep, is_regular = dep_table_kind(header)
            continue
        if not is_dep:
            continue
        match = ENTRY_RE.match(line)
        if not match:
            continue
        name = match.group(1)
        key = match.group(2)
        value = match.group(3).strip()
        if "{" in value:
            depth = value.count("{") - value.count("}")
            parts = [value]
            while depth > 0 and index < len(lines):
                following = lines[index].strip()
                index += 1
                parts.append(following)
                depth += following.count("{") - following.count("}")
            value = " ".join(parts)
        entries.append(
            {
                "line": line_no,
                "name": name,
                "key": key,
                "value": value,
                "regular": is_regular,
            }
        )
    return entries


def uses_workspace(key, value):
    if key == "workspace":
        return value.strip() == "true"
    if key is None and value.startswith("{"):
        return re.search(r"(^|[{,\s])workspace\s*=\s*true\b", value) is not None
    return False


def is_local_path_dep(name, key, value):
    if not name.startswith("ma-"):
        return False
    if key == "path":
        return True
    if key is None and value.startswith("{"):
        return re.search(r"(^|[{,\s])path\s*=", value) is not None
    return False


def strip_comments(source):
    """Removes Rust line and (nested) block comments, keeping string literals intact."""
    out = []
    index = 0
    length = len(source)
    while index < length:
        char = source[index]
        if char == "/" and index + 1 < length and source[index + 1] == "/":
            index += 2
            while index < length and source[index] != "\n":
                index += 1
            continue
        if char == "/" and index + 1 < length and source[index + 1] == "*":
            depth = 1
            index += 2
            while index < length and depth > 0:
                if source.startswith("/*", index):
                    depth += 1
                    index += 2
                elif source.startswith("*/", index):
                    depth -= 1
                    index += 2
                else:
                    index += 1
            out.append(" ")
            continue
        if char == '"':
            out.append(char)
            index += 1
            while index < length:
                current = source[index]
                out.append(current)
                if current == "\\" and index + 1 < length:
                    out.append(source[index + 1])
                    index += 2
                    continue
                index += 1
                if current == '"':
                    break
            continue
        out.append(char)
        index += 1
    return "".join(out)


def is_referenced(ident, source):
    escaped = re.escape(ident)
    patterns = (
        r"(^|[^A-Za-z0-9_])" + escaped + r"\s*::",
        r"\buse\s+" + escaped + r"\b",
        r"\bextern\s+crate\s+" + escaped + r"\b",
        r"(^|[^A-Za-z0-9_])" + escaped + r"!\s*[\(\[\{]",
        r"#\[\s*" + escaped + r"\s*\(",
        r"#\[\s*derive\s*\([^\)]*\b" + escaped + r"\b",
    )
    return any(re.search(pattern, source, re.MULTILINE) for pattern in patterns)


def load_crate_sources(crate_dir):
    sources = []
    src_dir = crate_dir / "src"
    if src_dir.is_dir():
        for path in sorted(src_dir.rglob("*.rs")):
            sources.append(strip_comments(path.read_text(encoding="utf-8")))
    return "\n".join(sources)


# Fail-closed workspace crate dependency allow-lists: crate -> (allowed regular, allowed dev/build).
ARCH_ALLOWED_WORKSPACE_DEPS = {
    "ma-api": (set(), set()),
    "ma-domain": (set(), set()),
    "ma-tls": (set(), set()),
    "ma-probe": (set(), set()),
    "ma-store": ({"ma-domain", "ma-tls"}, set()),
    "ma-runtime": (
        {"ma-api", "ma-domain", "ma-store", "ma-harness", "ma-provider", "ma-tls"},
        set(),
    ),
    "ma-http": (
        {"ma-api", "ma-domain", "ma-store", "ma-runtime", "ma-harness", "ma-provider"},
        set(),
    ),
    "ma-admin": (
        {"ma-api", "ma-domain", "ma-store", "ma-runtime", "ma-tls"},
        set(),
    ),
    "ma-harness": ({"ma-api", "ma-domain", "ma-tls"}, set()),
    "ma-provider": ({"ma-harness"}, set()),
    "ma-worker": ({"ma-api", "ma-domain", "ma-tls", "ma-probe"}, set()),
    "ma-worker-launcher": ({"ma-api", "ma-domain", "ma-tls", "ma-probe"}, set()),
    "ma-server": (
        {
            "ma-api",
            "ma-domain",
            "ma-tls",
            "ma-store",
            "ma-runtime",
            "ma-http",
            "ma-admin",
            "ma-harness",
            "ma-provider",
        },
        # ma-worker and ma-worker-launcher are test-only clients for the real
        # server/worker and server/launcher HTTP contract suites.
        {"ma-worker", "ma-worker-launcher"},
    ),
}

# Controlled external crates confined to specific architectural layers:
# dep_name -> (allowed regular crates, allowed dev/build crates, reason).
CONTROLLED_EXTERNAL_DEPS = {
    "opencode-ai": (
        {"ma-provider"},
        set(),
        "ADR 0035 confines opencode-ai behind ma-provider's anti-corruption layer",
    ),
    "sqlx": (
        {"ma-store"},
        {"ma-server", "ma-runtime", "ma-http"},
        "ADR 0034 confines database queries and sqlx production dependencies to ma-store",
    ),
    "rmcp": (
        {"ma-harness"},
        set(),
        "MCP transport protocol stays confined to ma-harness",
    ),
    "agent-client-protocol-schema": (
        {"ma-harness"},
        set(),
        "ADR 0037 confines Zed ACP v1 schema types to ma-harness",
    ),
    "bollard": (
        {"ma-worker"},
        set(),
        "container runtime API stays confined to ma-worker",
    ),
    "axum": (
        {"ma-server", "ma-http"},
        {"ma-provider", "ma-runtime"},
        "HTTP server framework stays confined to ma-http/ma-server in production dependencies",
    ),
}


def check_dependency_boundaries(manifest, crate, entries, errors):
    rel = manifest.relative_to(ROOT)
    if crate not in ARCH_ALLOWED_WORKSPACE_DEPS:
        errors.append(
            "{}: workspace crate `{}` is not registered in ARCH_ALLOWED_WORKSPACE_DEPS "
            "(declare its dependency boundary explicitly)".format(rel, crate)
        )
        return
    allowed_regular, allowed_non_regular = ARCH_ALLOWED_WORKSPACE_DEPS[crate]
    for entry in entries:
        name = entry["name"]
        regular = entry["regular"]
        if is_local_path_dep(name, entry["key"], entry["value"]):
            allowed = allowed_regular if regular else (allowed_regular | allowed_non_regular)
            if name not in allowed:
                section = "[dependencies]" if regular else "[dev/build-dependencies]"
                errors.append(
                    "{}:{}: crate `{}` must not depend on workspace crate `{}` in {}".format(
                        rel, entry["line"], crate, name, section
                    )
                )
        if name in CONTROLLED_EXTERNAL_DEPS:
            ext_regular, ext_non_regular, reason = CONTROLLED_EXTERNAL_DEPS[name]
            allowed_crates = ext_regular if regular else (ext_regular | ext_non_regular)
            if crate not in allowed_crates:
                section = "[dependencies]" if regular else "[dev/build-dependencies]"
                errors.append(
                    "{}:{}: crate `{}` must not depend on `{}` in {} ({})".format(
                        rel, entry["line"], crate, name, section, reason
                    )
                )


def check_architecture_hooks(errors):
    for path in sorted((CRATES_DIR).glob("*/src/**/*.rs")):
        rel = path.relative_to(ROOT)
        if rel.parts[:3] == ("crates", "ma-tls", "src"):
            continue
        for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            if re.search(r"\.install_default\s*\(", line):
                errors.append(
                    "{}:{}: rustls install_default must live in crates/ma-tls; call ma_tls::ensure_crypto_provider()".format(
                        rel, line_no
                    )
                )


def main():
    manifests = sorted(CRATES_DIR.glob("*/Cargo.toml"))
    if not manifests:
        print("dependency hygiene gate: no crates/*/Cargo.toml manifests found", file=sys.stderr)
        return 1

    errors = []
    checked = 0
    for manifest in manifests:
        crate_dir = manifest.parent
        crate = crate_dir.name
        entries = parse_manifest(manifest)

        regular_deps = []
        for entry in entries:
            checked += 1
            name = entry["name"]
            if entry["regular"]:
                regular_deps.append(name)
            if uses_workspace(entry["key"], entry["value"]):
                continue
            if is_local_path_dep(name, entry["key"], entry["value"]):
                continue
            errors.append(
                "{}:{}: dependency `{}` must use `.workspace = true` "
                "(only local ma-* path dependencies are allowed)".format(
                    manifest.relative_to(ROOT), entry["line"], name
                )
            )

        check_dependency_boundaries(manifest, crate, entries, errors)

        source = load_crate_sources(crate_dir)
        for name in regular_deps:
            ident = name.replace("-", "_")
            if is_referenced(ident, source):
                continue
            reason = UNUSED_ALLOWLIST.get((crate, name), "")
            if reason.strip():
                continue
            errors.append(
                "{}: dependency `{}` in [dependencies] is not referenced in {}/src/**/*.rs "
                "(remove it or add an allowlist entry with an explicit reason)".format(
                    manifest.relative_to(ROOT), name, crate
                )
            )

    for key, reason in sorted(UNUSED_ALLOWLIST.items()):
        if not str(reason).strip():
            errors.append(
                "UNUSED_ALLOWLIST entry {}:{} is missing an explicit reason".format(
                    key[0], key[1]
                )
            )

    check_architecture_hooks(errors)

    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        print(
            "dependency hygiene gate: {} violation(s) across {} crates".format(
                len(errors), len(manifests)
            ),
            file=sys.stderr,
        )
        return 1

    print(
        "dependency hygiene gate: OK ({} dependency entries across {} crates)".format(
            checked, len(manifests)
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
