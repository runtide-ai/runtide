#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Checks Conventional Commit subjects for commits in a git revision range.

Allowed types are feat, fix, docs, test, refactor, perf, build, ci, chore,
revert, and merge. The legacy "tests" type already present in repository
history is accepted as an alias for "test". Merge commits with multiple
parents are skipped because their subjects come from the merged branch history.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ALLOWED_TYPES = (
    "feat",
    "fix",
    "docs",
    "test",
    "tests",
    "refactor",
    "perf",
    "build",
    "ci",
    "chore",
    "revert",
    "merge",
)
RECORD_SEPARATOR = "\x1e"
FIELD_SEPARATOR = "\x1f"
SUBJECT_PATTERN = re.compile(r"^(?P<type>[a-z]+)(?:\([^()\r\n]+\))?!?: \S.*$")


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


def subject_problem(subject: str, parents: list[str]) -> str | None:
    if len(parents) > 1:
        return None
    match = SUBJECT_PATTERN.match(subject)
    if match is None:
        return "subject does not match '<type>[(scope)][!]: <description>'"
    commit_type = match.group("type")
    if commit_type not in ALLOWED_TYPES:
        return f"type {commit_type!r} is not allowed"
    return None


def main() -> int:
    args = parse_args()
    root = args.root.resolve()
    commits = collect_commits(root, args.revision_range)
    checked = 0
    violations: list[tuple[str, str, str]] = []
    for commit_hash, parents, subject in commits:
        if len(parents) > 1:
            continue
        checked += 1
        problem = subject_problem(subject, parents)
        if problem is not None:
            violations.append((commit_hash, subject, problem))
    if violations:
        print(
            f"conventional commits: {len(violations)} of {checked} checked commit(s) "
            f"in {args.revision_range!r} are invalid:",
            file=sys.stderr,
        )
        for commit_hash, subject, problem in violations:
            print(f"  {commit_hash[:12]} {subject}", file=sys.stderr)
            print(f"    - {problem}", file=sys.stderr)
        print(f"Allowed types: {', '.join(ALLOWED_TYPES)}", file=sys.stderr)
        return 1
    print(
        f"conventional commits: {checked} commit(s) in {args.revision_range!r} are valid"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
