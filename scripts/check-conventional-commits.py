#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks crate-scoped imperative commit subjects in a git revision range.

Subjects take the form `<scope>: <description>` (for example
`ma-server: add readiness probe`). Allowed scopes are the workspace crates in
Cargo.toml plus the repository scopes docs, ci, test, deploy, charts, scripts,
and repo; comma-separated scopes are accepted for changes spanning crates.
Merge commits with multiple parents are skipped because their subjects come
from the merged branch history.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

REPO_SCOPES = (
    "docs",
    "ci",
    "test",
    "deploy",
    "charts",
    "scripts",
    "repo",
)
RECORD_SEPARATOR = "\x1e"
FIELD_SEPARATOR = "\x1f"
SUBJECT_PATTERN = re.compile(r"^(?P<scopes>[a-z][a-z0-9-]*(?:,[a-z][a-z0-9-]*)*): \S.*$")
MEMBERS_BLOCK = re.compile(r"members\s*=\s*\[(.*?)\]", re.DOTALL)
MEMBER_ENTRY = re.compile(r'"([^"]+)"')


def allowed_scopes(root: Path) -> set[str]:
    manifest = root / "Cargo.toml"
    try:
        text = manifest.read_text(encoding="utf-8")
    except OSError as error:
        raise SystemExit(f"failed to read {manifest}: {error}") from error
    match = MEMBERS_BLOCK.search(text)
    if match is None:
        raise SystemExit(f"{manifest} has no workspace members list")
    crates = {entry.rstrip("/").rsplit("/", 1)[-1] for entry in MEMBER_ENTRY.findall(match.group(1))}
    return crates | set(REPO_SCOPES)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="repository root",
    )
    parser.add_argument(
        "--range",
        dest="revision_range_option",
        default=None,
        help="git revision range (for example origin/main..HEAD)",
    )
    parser.add_argument(
        "revision_range",
        nargs="?",
        default=None,
        help="git revision range (for example origin/main..HEAD)",
    )
    args = parser.parse_args()
    args.revision_range = args.revision_range_option or args.revision_range
    if not args.revision_range:
        parser.error("a git revision range is required (for example --range origin/main..HEAD)")
    return args


def collect_commits(
    root: Path,
    revision_range: str,
) -> list[tuple[str, list[str], str]]:
    format_string = (
        f"%H{FIELD_SEPARATOR}%P{FIELD_SEPARATOR}%s{RECORD_SEPARATOR}"
    )
    try:
        completed = subprocess.run(
            ["git", "-C", str(root), "log", f"--format={format_string}", revision_range],
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as error:
        raise SystemExit(f"failed to run git log: {error}") from error
    if completed.returncode != 0:
        if completed.stderr:
            sys.stderr.write(completed.stderr)
        raise SystemExit(
            f"git log failed for revision range {revision_range!r} "
            f"with exit code {completed.returncode}"
        )
    commits: list[tuple[str, list[str], str]] = []
    for record in completed.stdout.split(RECORD_SEPARATOR):
        record = record.strip("\n")
        if not record:
            continue
        fields = record.split(FIELD_SEPARATOR)
        if len(fields) != 3:
            raise SystemExit(f"unexpected git log record format: {record!r}")
        commit_hash, parents, subject = fields
        commits.append((commit_hash, parents.split(), subject))
    return commits


def subject_problem(
    subject: str, parents: list[str], scopes: set[str]
) -> str | None:
    if len(parents) > 1:
        return None
    match = SUBJECT_PATTERN.match(subject)
    if match is None:
        return "subject does not match '<scope>: <description>'"
    for scope in match.group("scopes").split(","):
        if scope not in scopes:
            return f"scope {scope!r} is not a workspace crate or allowed repository scope"
    return None


def main() -> int:
    args = parse_args()
    root = args.root.resolve()
    scopes = allowed_scopes(root)
    commits = collect_commits(root, args.revision_range)
    checked = 0
    violations: list[tuple[str, str, str]] = []
    for commit_hash, parents, subject in commits:
        if len(parents) > 1:
            continue
        checked += 1
        problem = subject_problem(subject, parents, scopes)
        if problem is not None:
            violations.append((commit_hash, subject, problem))
    if violations:
        print(
            f"commit messages: {len(violations)} of {checked} checked commit(s) "
            f"in {args.revision_range!r} are invalid:",
            file=sys.stderr,
        )
        for commit_hash, subject, problem in violations:
            print(f"  {commit_hash[:12]} {subject}", file=sys.stderr)
            print(f"    - {problem}", file=sys.stderr)
        print(f"Allowed scopes: {', '.join(sorted(scopes))}", file=sys.stderr)
        return 1
    print(
        f"commit messages: {checked} commit(s) in {args.revision_range!r} are valid"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
