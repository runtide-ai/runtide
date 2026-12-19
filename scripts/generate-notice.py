#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generates a deterministic third-party NOTICE summary from locked Cargo metadata.

The script runs `cargo metadata --locked` against the workspace and writes a
stable, sorted summary of third-party package names, versions, licenses, and
sources. It does not require network access beyond cargo metadata and does not
depend on third-party Python packages.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="repository root containing Cargo.toml and Cargo.lock",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="output path (default: <root>/NOTICE)",
    )
    parser.add_argument(
        "--version",
        default=None,
        help="workspace version override (default: [workspace.package].version)",
    )
    return parser.parse_args()


def workspace_metadata(root: Path) -> tuple[str, str]:
    text = (root / "Cargo.toml").read_text(encoding="utf-8")
    version_match = re.search(
        r'^\[workspace\.package\][^\[]*?^version\s*=\s*"([^"]+)"',
        text,
        re.MULTILINE | re.DOTALL,
    )
    if not version_match:
        raise SystemExit("workspace.package version not found in Cargo.toml")
    license_match = re.search(
        r'^\[workspace\.package\][^\[]*?^license\s*=\s*"([^"]+)"',
        text,
        re.MULTILINE | re.DOTALL,
    )
    return version_match.group(1), (license_match.group(1) if license_match else "")


def load_metadata(root: Path) -> dict[str, object]:
    command = [
        "cargo",
        "metadata",
        "--locked",
        "--format-version",
        "1",
        "--manifest-path",
        str(root / "Cargo.toml"),
    ]
    try:
        completed = subprocess.run(
            command,
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
    except OSError as error:
        raise SystemExit(f"failed to run cargo metadata: {error}") from error
    if completed.returncode != 0:
        if completed.stderr:
            sys.stderr.write(completed.stderr)
        raise SystemExit(f"cargo metadata failed with exit code {completed.returncode}")
    try:
        metadata = json.loads(completed.stdout)
    except json.JSONDecodeError as error:
        raise SystemExit(f"cargo metadata output is not valid JSON: {error}") from error
    if not isinstance(metadata, dict):
        raise SystemExit("cargo metadata output is not a JSON object")
    return metadata


def license_label(package: dict[str, object]) -> str:
    license_value = package.get("license")
    if isinstance(license_value, str) and license_value.strip():
        return license_value.strip()
    license_file = package.get("license_file")
    if isinstance(license_file, str) and license_file.strip():
        return f"see license file {Path(license_file).name}"
    return "UNKNOWN"


def source_label(source: object) -> str:
    if not isinstance(source, str) or not source.strip():
        return "local path"
    if source.startswith("registry+"):
        url = source[len("registry+") :]
        if "crates.io" in url:
            return "crates.io"
        return url
    if source.startswith("sparse+"):
        url = source[len("sparse+") :]
        if "crates.io" in url:
            return "crates.io"
        return url
    return source


def third_party_components(metadata: dict[str, object]) -> list[tuple[str, str, str, str]]:
    workspace_members = metadata.get("workspace_members")
    members = set(workspace_members) if isinstance(workspace_members, list) else set()
    packages = metadata.get("packages")
    if not isinstance(packages, list):
        raise SystemExit("cargo metadata output has no packages list")
    components: dict[tuple[str, str, str], tuple[str, str, str, str]] = {}
    for package in packages:
        if not isinstance(package, dict):
            continue
        if package.get("id") in members:
            continue
        name = package.get("name")
        version = package.get("version")
        if not isinstance(name, str) or not isinstance(version, str):
            continue
        source = source_label(package.get("source"))
        key = (name, version, source)
        components[key] = (name, version, license_label(package), source)
    return [components[key] for key in sorted(components)]


def render(
    version: str,
    workspace_license: str,
    components: list[tuple[str, str, str, str]],
) -> str:
    license_text = workspace_license or "the workspace license"
    lines = [
        "Runtide NOTICE",
        "==============",
        "",
        f"Runtide {version} is licensed under {license_text} (see LICENSE).",
        "",
        "This NOTICE file summarizes third-party software included in Runtide release",
        "artifacts. It is generated deterministically from the locked Cargo dependency",
        "metadata (cargo metadata --locked) by scripts/generate-notice.py.",
        "Do not edit this file manually.",
        "",
        f"Third-party components ({len(components)})",
        "----------------------------------------",
        "",
    ]
    for name, component_version, license_name, source in components:
        lines.append(f"{name} {component_version}")
        lines.append(f"  License: {license_name}")
        lines.append(f"  Source: {source}")
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    args = parse_args()
    root = args.root.resolve()
    version, workspace_license = workspace_metadata(root)
    version = args.version or version
    metadata = load_metadata(root)
    components = third_party_components(metadata)
    if not components:
        raise SystemExit("cargo metadata contains no third-party packages")
    output = args.output or (root / "NOTICE")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(render(version, workspace_license, components), encoding="utf-8")
    print(f"wrote NOTICE with {len(components)} third-party components to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
