#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Prevents growing inline #[cfg(test)] code in production source files.

Existing inline test blocks are grandfathered in `scripts/inline-test-baseline.json`
so legacy files cannot be used to inflate coverage further. New unit tests belong
in `tests.rs` modules or integration tests under `crates/*/tests/`.

Run with `--write-baseline` only after moving inline tests out (reducing a count).
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BASELINE = ROOT / "scripts/inline-test-baseline.json"
CFG_TEST = re.compile(r"^[ \t]*#\[cfg\(test\)\]")


def is_external_test_file(path: Path, root: Path) -> bool:
    relative = path.relative_to(root).as_posix()
    if relative.endswith("/src/main.rs"):
        return True
    return bool(
        re.search(r"/src/(?:tests\.rs|.*/tests\.rs|tests/.*\.rs|.*/tests/.*\.rs)$", relative)
    )


def strip_line(line: str) -> str:
    line = re.sub(r"//.*$", "", line)
    line = re.sub(r'"[^"]*"', "", line)
    return line


def brace_delta(line: str) -> int:
    stripped = strip_line(line)
    return stripped.count("{") - stripped.count("}")


def count_inline_test_lines(path: Path) -> int:
    active = False
    depth = 0
    expect_item = False
    count = 0
    for line in path.read_text(encoding="utf-8").splitlines():
        if not active:
            if not CFG_TEST.match(line):
                continue
            active = True
            depth = 0
            expect_item = True
            count += 1
            rest = strip_line(line)
            rest = CFG_TEST.sub("", rest, count=1).strip()
            if rest and rest.endswith(";") and "{" not in rest:
                active = False
            elif "{" in rest and brace_delta(rest) <= 0:
                active = False
            continue
        count += 1
        depth += brace_delta(line)
        if depth == 0:
            if "{" in line or (expect_item and strip_line(line).rstrip().endswith(";")):
                active = False
        if "{" in line:
            expect_item = False
    return count


def scan(root: Path) -> dict[str, int]:
    counts: dict[str, int] = {}
    for path in sorted((root / "crates").glob("*/src/**/*.rs")):
        if is_external_test_file(path, root):
            continue
        count = count_inline_test_lines(path)
        if count:
            counts[path.relative_to(root).as_posix()] = count
    return counts


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--write-baseline", action="store_true")
    args = parser.parse_args()
    root = args.root.resolve()
    current = scan(root)
    if args.write_baseline:
        target = root / "scripts/inline-test-baseline.json"
        target.write_text(json.dumps(current, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print(f"wrote {target} ({len(current)} files, {sum(current.values())} lines)")
        return 0
    baseline_path = root / "scripts/inline-test-baseline.json"
    if not baseline_path.is_file():
        print(f"missing {baseline_path}; run with --write-baseline first", file=sys.stderr)
        return 1
    baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
    failures: list[str] = []
    for path, count in sorted(current.items()):
        allowed = int(baseline.get(path, 0))
        if count > allowed:
            failures.append(
                f"{path}: inline #[cfg(test)] grew from {allowed} to {count} line(s); "
                "move new tests to tests.rs or crates/*/tests/"
            )
    for path, allowed in sorted(baseline.items()):
        if path not in current:
            failures.append(
                f"{path}: stale baseline entry ({int(allowed)} line(s)) has no inline "
                "#[cfg(test)] code; run with --write-baseline to prune"
            )
    if failures:
        for failure in failures:
            print(failure, file=sys.stderr)
        return 1
    print("inline #[cfg(test)] baseline respected")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
