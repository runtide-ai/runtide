#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Offline hygiene checks for the compat smoke scripts and coverage matrix."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

COMPAT = Path(__file__).resolve().parent
ROOT = COMPAT.parent
COVERAGE = COMPAT / "coverage.json"

RESOURCE_PATTERNS = {
    "typescript": {
        "environments": r"\bbeta\.environments\.",
        "agents": r"\bbeta\.agents\.",
        "files": r"\bbeta\.files\.",
        "memory_stores": r"\bbeta\.memoryStores\.",
        "skills": r"\bbeta\.skills\.",
        "vaults": r"\bbeta\.vaults\.",
        "sessions": r"\bbeta\.sessions\.(?:create|retrieve|update|list|delete|archive|events)",
        "threads": r"\bbeta\.sessions\.threads\.",
        "session_resources": r"\bbeta\.sessions\.resources\.",
    },
    "python": {
        "environments": r"\bbeta\.environments\.",
        "agents": r"\bbeta\.agents\.",
        "files": r"\bbeta\.files\.",
        "memory_stores": r"\bbeta\.memory_stores\.",
        "skills": r"\bbeta\.skills\.",
        "vaults": r"\bbeta\.vaults\.",
        "sessions": r"\bbeta\.sessions\.(?:create|retrieve|update|list|delete|archive|events)",
    },
    "go": {
        "environments": r"\bBeta\.Environments\.",
        "agents": r"\bBeta\.Agents\.",
        "files": r"\bBeta\.Files\.",
        "memory_stores": r"\bBeta\.MemoryStores\.",
        "skills": r"\bBeta\.Skills\.",
        "vaults": r"\bBeta\.Vaults\.",
        "sessions": r"\bBeta\.Sessions\.(?:New|Get|Update|List|Archive|Delete|Events)",
    },
    "java": {
        "environments": r"\.beta\(\)\.environments\(\)",
        "agents": r"\.beta\(\)\.agents\(\)",
        "files": r"\.beta\(\)\.files\(\)",
        "memory_stores": r"\.beta\(\)\.memoryStores\(\)",
        "skills": r"\.beta\(\)\.skills\(\)",
        "vaults": r"\.beta\(\)\.vaults\(\)",
        "sessions": r"\.beta\(\)\.sessions\(\)",
    },
    "csharp": {
        "environments": r"\bclient\.Beta\.Environments\.",
        "agents": r"\bclient\.Beta\.Agents\.",
        "files": r"\bclient\.Beta\.Files\.",
        "sessions": r"\bclient\.Beta\.Sessions\.",
    },
    "ruby": {
        "environments": r"\bclient\.beta\.environments\.",
        "agents": r"\bclient\.beta\.agents\.",
        "files": r"\bclient\.beta\.files\.",
        "sessions": r"\bclient\.beta\.sessions\.",
    },
    "php": {
        "environments": r"\$client->beta->environments->",
        "agents": r"\$client->beta->agents->",
        "files": r"\$client->beta->files->",
        "sessions": r"\$client->beta->sessions->",
    },
}

TEMP_DIR_CHECKS = {
    "worker/python_worker_smoke.py": (r"mkdtemp\(", r"shutil\.rmtree\(workdir"),
    "worker/ant/smoke.py": (r"mkdtemp\(", r"shutil\.rmtree\(workdir"),
    "worker/go/main.go": (r"os\.MkdirTemp\(", r"os\.RemoveAll\(workdir"),
    "worker/typescript/smoke.mjs": (r"mkdtemp\(", r"rm\(workdir"),
}

WORKER_PAGE_MARKERS = {
    "worker/python_worker_smoke.py": "for event in admin.beta.sessions.events.list(",
    "worker/typescript/smoke.mjs": "for await (const event of admin.beta.sessions.events.list(",
    "worker/go/main.go": ".ListAutoPaging(",
    "worker/ant/smoke.py": "next_page",
}

CLIENT_RETRY_CHECKS = {
    "typescript/smoke.mjs": ("typescript", 1),
    "worker/typescript/smoke.mjs": ("typescript", 2),
    "go/main.go": ("go", 1),
    "worker/go/main.go": ("go", 2),
    "python/smoke.py": ("python", 2),
    "worker/python_worker_smoke.py": ("python", 2),
    "ruby/smoke.rb": ("ruby", 1),
    "php/smoke.php": ("php", 1),
    "java/src/main/java/Smoke.java": ("java", 1),
    "csharp/Program.cs": ("csharp", 1),
}


def check_coverage(errors: list[str]) -> None:
    try:
        coverage = json.loads(COVERAGE.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        errors.append(f"coverage: cannot read compat/coverage.json: {exc}")
        return
    expected_tiers = {
        "tier1": {"typescript", "python", "go", "java"},
        "tier2": {"csharp", "ruby", "php"},
    }
    for tier, expected_languages in expected_tiers.items():
        entries = coverage.get(tier)
        if not isinstance(entries, dict):
            errors.append(f"coverage: missing {tier} object")
            continue
        if set(entries) != expected_languages:
            errors.append(
                f"coverage: {tier} languages {sorted(entries)} do not match {sorted(expected_languages)}"
            )
        for language, entry in sorted(entries.items()):
            if not isinstance(entry, dict):
                errors.append(f"coverage: {tier}.{language} must be an object")
                continue
            source = entry.get("source")
            declared = entry.get("resources")
            if not isinstance(source, str) or not isinstance(declared, list):
                errors.append(f"coverage: {tier}.{language} needs source and resources")
                continue
            path = COMPAT / source
            try:
                text = path.read_text(encoding="utf-8")
            except OSError as exc:
                errors.append(f"coverage: cannot read {path.relative_to(ROOT)}: {exc}")
                continue
            patterns = RESOURCE_PATTERNS.get(language)
            if patterns is None:
                errors.append(f"coverage: no resource detector for {language}")
                continue
            detected = {
                group
                for group, pattern in patterns.items()
                if re.search(pattern, text)
            }
            declared_set = set(declared)
            if detected != declared_set:
                missing = sorted(declared_set - detected)
                extra = sorted(detected - declared_set)
                errors.append(
                    f"coverage: {language} declares {declared_set} but script covers "
                    f"{detected} (missing from script: {missing}; undeclared: {extra})"
                )
    for language, entry in (coverage.get("tier2") or {}).items():
        readme = COMPAT / language / "README.md"
        try:
            text = readme.read_text(encoding="utf-8").lower()
        except OSError as exc:
            errors.append(f"coverage: cannot read {readme.relative_to(ROOT)}: {exc}")
            continue
        for group in entry.get("resources", []):
            label = group.replace("_", " ")
            if label not in text:
                errors.append(
                    f"coverage: {readme.relative_to(ROOT)} does not document Tier 2 resource {label!r}"
                )


def client_block(text: str, start: str, end: str) -> list[str]:
    return re.findall(rf"{re.escape(start)}(.*?){re.escape(end)}", text, re.DOTALL)


def check_clients(errors: list[str]) -> None:
    for relative, (language, expected_count) in CLIENT_RETRY_CHECKS.items():
        path = COMPAT / relative
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            errors.append(f"retries: cannot read {path.relative_to(ROOT)}: {exc}")
            continue
        if language == "typescript":
            blocks = re.findall(r"new Anthropic\(\{(.*?)\}\);", text, re.DOTALL)
            if len(blocks) != expected_count:
                errors.append(
                    f"retries: {path.relative_to(ROOT)} has {len(blocks)} client constructions, expected {expected_count}"
                )
            for block in blocks:
                if "maxRetries: 0" not in block:
                    errors.append(
                        f"retries: {path.relative_to(ROOT)} constructs a client without maxRetries: 0"
                    )
        elif language == "go":
            blocks = re.findall(r"anthropic\.NewClient\((.*?)\n\t\)", text, re.DOTALL)
            if len(blocks) != expected_count:
                errors.append(
                    f"retries: {path.relative_to(ROOT)} has {len(blocks)} client constructions, expected {expected_count}"
                )
            for block in blocks:
                if "option.WithMaxRetries(0)" not in block:
                    errors.append(
                        f"retries: {path.relative_to(ROOT)} constructs a client without option.WithMaxRetries(0)"
                    )
        elif language == "python":
            count = len(re.findall(r"anthropic\.(?:Async)?Anthropic\(", text))
            if count != expected_count:
                errors.append(
                    f"retries: {path.relative_to(ROOT)} has {count} client constructions, expected {expected_count}"
                )
            if text.count("max_retries=0") < expected_count:
                errors.append(
                    f"retries: {path.relative_to(ROOT)} does not disable retries on every client"
                )
        elif language == "ruby":
            if "Anthropic::Client.new(" not in text or "max_retries: 0" not in text:
                errors.append(f"retries: {path.relative_to(ROOT)} does not disable retries")
        elif language == "php":
            if "$client = new Client(" not in text or "'maxRetries' => 0" not in text:
                errors.append(f"retries: {path.relative_to(ROOT)} does not disable retries")
        elif language == "java":
            if ".maxRetries(0)" not in text:
                errors.append(f"retries: {path.relative_to(ROOT)} does not disable retries")
        elif language == "csharp":
            if "MaxRetries = 0" not in text:
                errors.append(f"retries: {path.relative_to(ROOT)} does not disable retries")


def check_worker_hygiene(errors: list[str]) -> None:
    ant_path = COMPAT / "worker/ant/smoke.py"
    ant_text = ant_path.read_text(encoding="utf-8")
    if re.search(r"""["']--environment-key["']""", ant_text):
        errors.append("worker/ant/smoke.py: environment key flag must not be passed on argv")
    if 'child_env["ANTHROPIC_ENVIRONMENT_KEY"] = env_key' not in ant_text:
        errors.append("worker/ant/smoke.py: environment key must be set in child env")
    for relative, (create_pattern, cleanup_pattern) in TEMP_DIR_CHECKS.items():
        path = COMPAT / relative
        text = path.read_text(encoding="utf-8")
        if re.search(create_pattern, text) and not re.search(cleanup_pattern, text):
            errors.append(
                f"worker cleanup: {path.relative_to(ROOT)} creates a temp dir without removing it"
            )
    for relative, page_marker in WORKER_PAGE_MARKERS.items():
        path = COMPAT / relative
        text = path.read_text(encoding="utf-8")
        for marker in ("send_to_agent", "web_search", "session.status_idle", page_marker):
            if marker not in text:
                errors.append(
                    f"worker assertions: {path.relative_to(ROOT)} missing {marker!r}"
                )


def main() -> int:
    errors: list[str] = []
    check_coverage(errors)
    check_clients(errors)
    check_worker_hygiene(errors)
    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1
    print("compat smoke coverage and hygiene verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
