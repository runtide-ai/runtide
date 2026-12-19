#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Structural complexity and maintainability ratchet gate.

Prevents silent complexity creep across human and AI contributions by freezing
existing debt in `scripts/complexity-baseline.json` and failing any growth:

1. File length caps:
   - Production Rust files (`crates/*/src/**/*.rs`, excluding dedicated test modules)
     must stay <= 500 lines unless grandfathered in `files` (cannot grow further).
   - Test Rust files (`crates/*/tests/**/*.rs` and `crates/*/src/**/tests*.rs`)
     must stay <= 800 lines unless grandfathered in `files` (cannot grow further).
2. Integration test binary count:
   - Top-level `crates/<crate>/tests/*.rs` targets cannot grow beyond
     `integration_test_binaries` (add new tests to existing suites/submodules).
3. Complexity/singleton lint escape hatches:
   - Production occurrences of `clippy::too_many_lines`,
     `clippy::cognitive_complexity`, and `clippy::disallowed_types` allow
     attributes cannot grow beyond `complexity_allows`.

Bidirectional ratchet: when a grandfathered file drops at or below its cap, or a
grandfathered allow count reaches zero, CI asks you to run `--write-baseline` so
the ratchet tightens permanently.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASELINE_REL = Path("scripts/complexity-baseline.json")

MAX_PROD_LINES = 500
MAX_TEST_LINES = 800

TEST_SRC_RE = re.compile(
    r"/src/(?:tests\.rs|.*/tests\.rs|tests/.*\.rs|.*/tests/.*\.rs)$"
)
COMPLEXITY_ALLOW_RE = re.compile(
    r"\bclippy::(?:too_many_lines|cognitive_complexity|disallowed_types)\b"
)


def is_test_file(rel: str) -> bool:
    return "/tests/" in rel or bool(TEST_SRC_RE.search(rel))


def strip_line_comments(text: str) -> str:
    return re.sub(r"//[^\n]*", "", text)


def scan(root: Path) -> dict[str, dict[str, int]]:
    files_over_cap: dict[str, int] = {}
    integration_test_binaries: dict[str, int] = {}
    complexity_allows: dict[str, int] = {}

    crates_dir = root / "crates"
    for crate_dir in sorted(p for p in crates_dir.iterdir() if p.is_dir()):
        crate = crate_dir.name
        tests_dir = crate_dir / "tests"
        if tests_dir.is_dir():
            top_level = sorted(p for p in tests_dir.glob("*.rs") if p.is_file())
            if top_level:
                integration_test_binaries[crate] = len(top_level)

        for path in sorted(crate_dir.rglob("*.rs")):
            rel = path.relative_to(root).as_posix()
            text = path.read_text(encoding="utf-8")
            line_count = len(text.splitlines())
            is_test = is_test_file(rel)
            cap = MAX_TEST_LINES if is_test else MAX_PROD_LINES
            if line_count > cap:
                files_over_cap[rel] = line_count

            if not is_test:
                # Count allow hits in non-test source lines.
                allow_hits = len(COMPLEXITY_ALLOW_RE.findall(strip_line_comments(text)))
                if allow_hits:
                    complexity_allows[rel] = allow_hits

    return {
        "files": files_over_cap,
        "integration_test_binaries": integration_test_binaries,
        "complexity_allows": complexity_allows,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args()

    root = args.root.resolve()
    baseline_path = root / BASELINE_REL
    current = scan(root)

    if args.write_baseline:
        baseline_path.write_text(
            json.dumps(current, indent=2, sort_keys=True) + "\n", encoding="utf-8"
        )
        print(
            f"wrote {baseline_path} "
            f"({len(current['files'])} grandfathered files, "
            f"{sum(current['integration_test_binaries'].values())} integration test targets, "
            f"{sum(current['complexity_allows'].values())} complexity allows)"
        )
        return 0

    if not baseline_path.is_file():
        print(
            f"missing {baseline_path}; run with --write-baseline first",
            file=sys.stderr,
        )
        return 1

    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    base_files: dict[str, int] = baseline.get("files", {})
    base_bins: dict[str, int] = baseline.get("integration_test_binaries", {})
    base_allows: dict[str, int] = baseline.get("complexity_allows", {})

    failures: list[str] = []

    # 1. File length ratchet.
    for rel, lines in sorted(current["files"].items()):
        cap = MAX_TEST_LINES if is_test_file(rel) else MAX_PROD_LINES
        allowed = base_files.get(rel)
        if allowed is None:
            failures.append(
                f"{rel}: {lines} lines exceeds cap of {cap}; split into focused submodules"
            )
        elif lines > allowed:
            failures.append(
                f"{rel}: grew from {allowed} to {lines} lines (cap {cap}); "
                "extract new logic into a submodule instead of growing grandfathered files"
            )
    for rel, allowed in sorted(base_files.items()):
        if rel not in current["files"]:
            failures.append(
                f"{rel}: grandfathered entry ({allowed} lines) is now at/under cap or deleted; "
                "run `python3 scripts/check-complexity-ratchet.py --write-baseline` to tighten"
            )

    # 2. Integration test binary count ratchet.
    for crate, count in sorted(current["integration_test_binaries"].items()):
        allowed = base_bins.get(crate, 0)
        if count > allowed:
            failures.append(
                f"crates/{crate}/tests: top-level integration test binaries grew from {allowed} to {count}; "
                "add new tests to an existing suite/submodule to avoid extra link targets"
            )
    for crate, allowed in sorted(base_bins.items()):
        current_count = current["integration_test_binaries"].get(crate, 0)
        if current_count < allowed:
            failures.append(
                f"crates/{crate}/tests: integration test binaries shrank from {allowed} to {current_count}; "
                "run `python3 scripts/check-complexity-ratchet.py --write-baseline` to tighten"
            )

    # 3. Complexity/singleton allow-attribute ratchet.
    for rel, count in sorted(current["complexity_allows"].items()):
        allowed = base_allows.get(rel, 0)
        if count > allowed:
            failures.append(
                f"{rel}: production complexity/singleton #[allow] count grew from {allowed} to {count}; "
                "refactor the function or inject dependencies instead of adding new allows"
            )
    for rel, allowed in sorted(base_allows.items()):
        if rel not in current["complexity_allows"]:
            failures.append(
                f"{rel}: grandfathered complexity #[allow] count ({allowed}) dropped to 0; "
                "run `python3 scripts/check-complexity-ratchet.py --write-baseline` to tighten"
            )

    if failures:
        for failure in failures:
            print(failure, file=sys.stderr)
        print(
            f"complexity ratchet gate: {len(failures)} violation(s)",
            file=sys.stderr,
        )
        return 1

    print(
        "complexity ratchet gate: OK "
        f"({len(current['files'])} grandfathered files, "
        f"{sum(current['integration_test_binaries'].values())} integration test targets, "
        f"{sum(current['complexity_allows'].values())} complexity allows)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
