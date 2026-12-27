#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verifies pinned SDK, CLI, container-image, and Rust toolchain versions match their manifests."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PINS = ROOT / "spec/pins.md"
CI = ROOT / ".github/workflows/ci.yml"
RELEASE = ROOT / ".github/workflows/release-binaries.yml"
TOOLCHAIN = ROOT / "rust-toolchain.toml"

ROW = re.compile(r"^\|\s*(.+?)\s*\|\s*`([^`]+)`\s*\|$")


def parse_pins() -> dict[str, str]:
    pins: dict[str, str] = {}
    for line in PINS.read_text(encoding="utf-8").splitlines():
        match = ROW.match(line.strip())
        if match:
            label = match.group(1).replace("`", "").strip()
            pins[label] = match.group(2).strip()
    return pins


def package_json_versions(path: Path, package: str) -> list[tuple[str, str]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    values: list[tuple[str, str]] = []
    declared = data.get("dependencies", {}).get(package)
    if isinstance(declared, str):
        values.append((f"{path.relative_to(ROOT)} dependencies", declared))
    lock = path.parent / "package-lock.json"
    if lock.exists():
        lock_data = json.loads(lock.read_text(encoding="utf-8"))
        packages = lock_data.get("packages", {})
        root_deps = packages.get("", {}).get("dependencies", {})
        if isinstance(root_deps.get(package), str):
            values.append((f"{lock.relative_to(ROOT)} packages[''].dependencies", root_deps[package]))
        installed = packages.get(f"node_modules/{package}", {}).get("version")
        if isinstance(installed, str):
            values.append((f"{lock.relative_to(ROOT)} node_modules/{package}", installed))
    if not values:
        values.append((f"{path.relative_to(ROOT)}", "<missing>"))
    return values


def check_all(errors: list[str], label: str, expected: str, actuals: list[tuple[str, str]]) -> None:
    for location, actual in actuals:
        if actual != expected:
            errors.append(f"{label}: {location} is {actual!r}, expected {expected!r}")


def go_mod_version(path: Path, module: str) -> str:
    text = path.read_text(encoding="utf-8")
    match = re.search(
        rf"^\s*(?:require\s+)?{re.escape(module)}\s+(v\S+)\s*$",
        text,
        re.MULTILINE,
    )
    return match.group(1) if match else "<missing>"


def java_version(path: Path, artifact: str) -> str:
    text = path.read_text(encoding="utf-8")
    match = re.search(
        rf"<artifactId>{re.escape(artifact)}</artifactId>\s*<version>([^<]+)</version>",
        text,
    )
    return match.group(1).strip() if match else "<missing>"


def python_version(path: Path, package: str) -> str:
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        if line.startswith(f"{package}=="):
            return line.split("==", 1)[1].strip()
    return "<missing>"


def csproj_package_version(path: Path, package: str) -> str:
    text = path.read_text(encoding="utf-8")
    for tag in re.findall(r"<PackageReference\b[^>]*>", text):
        if not re.search(rf'\bInclude\s*=\s*"{re.escape(package)}"', tag):
            continue
        match = re.search(r'\bVersion\s*=\s*"([^"]+)"', tag)
        if match:
            return match.group(1).strip()
    return "<missing>"


def gemfile_version(path: Path, gem_name: str) -> str:
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.split("#", 1)[0].strip()
        match = re.match(
            rf"""gem\s+["']{re.escape(gem_name)}["']\s*,\s*["']([^"']+)["']""",
            line,
        )
        if match:
            return match.group(1).strip()
    return "<missing>"


def composer_require_version(path: Path, package: str) -> str:
    data = json.loads(path.read_text(encoding="utf-8"))
    declared = data.get("require", {}).get(package)
    return declared.strip() if isinstance(declared, str) else "<missing>"


def occurrences(path: Path, pattern: str) -> list[str]:
    return re.findall(pattern, path.read_text(encoding="utf-8"))


def job_needs(ci_text: str, job: str) -> set[str]:
    job_match = re.search(rf"^  {re.escape(job)}:\n(.*?)(?=^  \S|\Z)", ci_text, re.MULTILINE | re.DOTALL)
    if not job_match:
        return set()
    needs_match = re.search(r"^    needs:\n((?:      - \S+\n?)+)", job_match.group(1), re.MULTILINE)
    if not needs_match:
        return set()
    return set(re.findall(r"-\s+(\S+)", needs_match.group(1)))


def toolchain_channel() -> str:
    text = TOOLCHAIN.read_text(encoding="utf-8")
    section = re.search(r"^\[toolchain\]\n(.*?)(?=^\[|\Z)", text, re.MULTILINE | re.DOTALL)
    if not section:
        return "<missing>"
    match = re.search(r'^\s*channel\s*=\s*"([^"]+)"\s*$', section.group(1), re.MULTILINE)
    return match.group(1) if match else "<missing>"


def workflow_toolchains(path: Path, text: str) -> list[tuple[str, str]]:
    values: list[tuple[str, str]] = []
    for lineno, line in enumerate(text.splitlines(), start=1):
        match = re.match(r"^\s+toolchain:\s*(.+?)\s*$", line)
        if match:
            raw = match.group(1).split("#", 1)[0].strip().strip("\"'")
            values.append((f"{path.relative_to(ROOT)}:{lineno}", raw))
    return values


def check_toolchains(errors: list[str]) -> None:
    channel = toolchain_channel()
    if channel == "<missing>":
        errors.append("Rust toolchain: rust-toolchain.toml is missing a [toolchain] channel")
        return
    for workflow in [CI, RELEASE]:
        text = workflow.read_text(encoding="utf-8")
        location = str(workflow.relative_to(ROOT))
        values = workflow_toolchains(workflow, text)
        if "dtolnay/rust-toolchain@" in text and not values:
            errors.append(f"Rust toolchain: {location} uses dtolnay/rust-toolchain without a pinned toolchain")
        check_all(errors, "Rust toolchain", channel, values)


def main() -> int:
    pins = parse_pins()
    errors: list[str] = []

    required = [
        "@anthropic-ai/sdk (TypeScript)",
        "anthropic (Python)",
        "anthropic-sdk-go (Go)",
        "anthropic-java (Java)",
        "Anthropic (C#)",
        "anthropic (Ruby)",
        "anthropic-ai/sdk (PHP)",
        "anthropic-cli (ant)",
        "MinIO image",
    ]
    for label in required:
        if label not in pins:
            errors.append(f"spec/pins.md is missing pin row {label!r}")

    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1

    ts_expected = pins["@anthropic-ai/sdk (TypeScript)"]
    for manifest in [
        ROOT / "compat/typescript/package.json",
        ROOT / "compat/worker/typescript/package.json",
    ]:
        check_all(
            errors,
            "@anthropic-ai/sdk",
            ts_expected,
            package_json_versions(manifest, "@anthropic-ai/sdk"),
        )

    python_expected = pins["anthropic (Python)"]
    check_all(
        errors,
        "anthropic (Python)",
        python_expected,
        [(str((ROOT / "compat/python/requirements.txt").relative_to(ROOT)), python_version(ROOT / "compat/python/requirements.txt", "anthropic"))],
    )

    go_expected = pins["anthropic-sdk-go (Go)"]
    for manifest in [ROOT / "compat/go/go.mod", ROOT / "compat/worker/go/go.mod"]:
        check_all(
            errors,
            "anthropic-sdk-go",
            go_expected,
            [(str(manifest.relative_to(ROOT)), go_mod_version(manifest, "github.com/anthropics/anthropic-sdk-go"))],
        )

    java_expected = pins["anthropic-java (Java)"]
    check_all(
        errors,
        "anthropic-java",
        java_expected,
        [(str((ROOT / "compat/java/pom.xml").relative_to(ROOT)), java_version(ROOT / "compat/java/pom.xml", "anthropic-java"))],
    )

    cs_expected = pins["Anthropic (C#)"]
    cs_manifest = ROOT / "compat/csharp/RuntideCompat.csproj"
    check_all(
        errors,
        "Anthropic (C#)",
        cs_expected,
        [(str(cs_manifest.relative_to(ROOT)), csproj_package_version(cs_manifest, "Anthropic"))],
    )

    ruby_expected = pins["anthropic (Ruby)"]
    ruby_manifest = ROOT / "compat/ruby/Gemfile"
    check_all(
        errors,
        "anthropic (Ruby)",
        ruby_expected,
        [(str(ruby_manifest.relative_to(ROOT)), gemfile_version(ruby_manifest, "anthropic"))],
    )

    php_expected = pins["anthropic-ai/sdk (PHP)"]
    php_manifest = ROOT / "compat/php/composer.json"
    check_all(
        errors,
        "anthropic-ai/sdk (PHP)",
        php_expected,
        [(str(php_manifest.relative_to(ROOT)), composer_require_version(php_manifest, "anthropic-ai/sdk"))],
    )

    ant_pin = pins["anthropic-cli (ant)"]
    ant_expected = ant_pin[1:] if ant_pin.startswith("v") else ant_pin
    ant_smoke = ROOT / "compat/worker/ant/smoke.py"
    match = re.search(r'^ANT_VERSION\s*=\s*"([^"]+)"', ant_smoke.read_text(encoding="utf-8"), re.MULTILINE)
    check_all(
        errors,
        "anthropic-cli",
        ant_expected,
        [(str(ant_smoke.relative_to(ROOT)), match.group(1) if match else "<missing>")],
    )
    ci_text = CI.read_text(encoding="utf-8")
    ant_refs = re.findall(r"anthropic-cli/v\d+/cmd/ant@(v\S+)", ci_text)
    if not ant_refs:
        errors.append("anthropic-cli: .github/workflows/ci.yml does not pin the ant CLI version")
    for ref in ant_refs:
        check_all(errors, "anthropic-cli", ant_pin, [(".github/workflows/ci.yml", ref)])

    for marker in ["compat/csharp", "compat/ruby", "compat/php"]:
        if marker not in ci_text:
            errors.append(
                f"Tier 2 compat: .github/workflows/ci.yml does not reference {marker}"
            )
    if not re.search(r"^  sdk-compat-tier2:\s*$", ci_text, re.MULTILINE):
        errors.append("Tier 2 compat: .github/workflows/ci.yml is missing the sdk-compat-tier2 job")
    if "sdk-compat-tier2" not in job_needs(ci_text, "release-gate"):
        errors.append("Tier 2 compat: release-gate does not require sdk-compat-tier2")

    minio_expected = pins["MinIO image"]
    for path in [ROOT / "docker-compose.yml", ROOT / ".github/workflows/ci.yml"]:
        refs = occurrences(path, r"bitnamilegacy/minio:[^\s\"']+")
        if not refs:
            errors.append(f"MinIO image: {path.relative_to(ROOT)} has no MinIO image reference")
        for ref in refs:
            check_all(errors, "MinIO image", minio_expected, [(str(path.relative_to(ROOT)), ref)])

    check_toolchains(errors)

    if errors:
        for error in errors:
            print(error, file=sys.stderr)
        return 1

    print("pinned SDK, CLI, image, and Rust toolchain versions verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
