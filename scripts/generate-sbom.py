#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generates a CycloneDX 1.5 SBOM from Cargo.lock without network access.

The script reads the workspace Cargo.toml and Cargo.lock directly so it works
in offline release environments and does not depend on third-party Python
packages.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys
import urllib.parse
import uuid
from pathlib import Path

CYCLONEDX_SPEC = "1.5"
TOOL_NAME = "runtide-generate-sbom"
TOOL_VERSION = "1.0.0"
ROOT_BOM_REF = "runtide"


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
        help="output path (default: <root>/sbom.cdx.json)",
    )
    parser.add_argument(
        "--version",
        default=None,
        help="artifact version (default: [workspace.package].version)",
    )
    parser.add_argument(
        "--revision",
        default=os.environ.get("GITHUB_SHA"),
        help="source revision recorded on the root component",
    )
    return parser.parse_args()


def workspace_metadata(root: Path) -> tuple[str, list[str], str]:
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
    members_match = re.search(
        r"^\[workspace\][^\[]*?^members\s*=\s*\[(.*?)\]",
        text,
        re.MULTILINE | re.DOTALL,
    )
    members: list[str] = []
    if members_match:
        members = re.findall(r'"([^"]+)"', members_match.group(1))
    return version_match.group(1), members, (license_match.group(1) if license_match else "")


def parse_lock(text: str) -> list[dict[str, object]]:
    packages: list[dict[str, object]] = []
    current: dict[str, object] | None = None
    in_dependencies = False
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if line == "[[package]]":
            current = {"dependencies": []}
            packages.append(current)
            in_dependencies = False
            continue
        if current is None:
            continue
        if in_dependencies:
            if line == "]":
                in_dependencies = False
                continue
            dep_match = re.match(r'^"([^"]+)",?$', line)
            if dep_match:
                current["dependencies"].append(dep_match.group(1))
                continue
        if line.startswith("dependencies = ["):
            in_dependencies = True
            remainder = line[len("dependencies = [") :].strip()
            if remainder.endswith("]"):
                in_dependencies = False
                for dep in re.findall(r'"([^"]+)"', remainder):
                    current["dependencies"].append(dep)
            continue
        for field in ("name", "version", "source", "checksum"):
            prefix = field + " = "
            if line.startswith(prefix):
                value = line[len(prefix) :].strip()
                if value.startswith('"') and value.endswith('"'):
                    value = value[1:-1]
                current[field] = value
                break
    return [package for package in packages if "name" in package and "version" in package]


def purl_for(name: str, version: str) -> str:
    return f"pkg:cargo/{urllib.parse.quote(name, safe='-._~')}@{urllib.parse.quote(version, safe='-._~')}"


def component_for(package: dict[str, object], workspace_license: str) -> dict[str, object]:
    name = str(package["name"])
    version = str(package["version"])
    bom_ref = f"{name}@{version}"
    component: dict[str, object] = {
        "type": "library",
        "bom-ref": bom_ref,
        "name": name,
        "version": version,
        "purl": purl_for(name, version),
        "properties": [
            {"name": "cdx:cargo:name", "value": name},
            {"name": "cdx:cargo:version", "value": version},
        ],
    }
    source = package.get("source")
    if source:
        component["properties"].append({"name": "cdx:cargo:source", "value": str(source)})
    checksum = package.get("checksum")
    if checksum:
        component["hashes"] = [{"alg": "SHA-256", "content": str(checksum)}]
    elif workspace_license:
        # Path/workspace packages inherit the workspace license.
        component["licenses"] = [{"license": {"id": workspace_license.split()[0]}}]
    return component


def resolve_dependency(
    dep: str,
    by_name: dict[str, list[dict[str, object]]],
) -> list[str]:
    parts = dep.split()
    name = parts[0]
    version = parts[1] if len(parts) > 1 else None
    matches = by_name.get(name, [])
    if version is not None:
        matches = [pkg for pkg in matches if str(pkg["version"]) == version]
    return [f"{pkg['name']}@{pkg['version']}" for pkg in matches]


def main() -> int:
    args = parse_args()
    root = args.root.resolve()
    lock_path = root / "Cargo.lock"
    if not lock_path.is_file():
        print(f"Cargo.lock not found at {lock_path}", file=sys.stderr)
        return 1
    version, members, workspace_license = workspace_metadata(root)
    version = args.version or version
    packages = parse_lock(lock_path.read_text(encoding="utf-8"))
    if not packages:
        print("Cargo.lock contains no packages", file=sys.stderr)
        return 1

    by_name: dict[str, list[dict[str, object]]] = {}
    for package in packages:
        by_name.setdefault(str(package["name"]), []).append(package)

    components = [component_for(package, workspace_license) for package in packages]
    dependencies: list[dict[str, object]] = []

    member_names = {Path(member).name for member in members}
    root_refs: list[str] = []
    for package in packages:
        name = str(package["name"])
        version_str = str(package["version"])
        bom_ref = f"{name}@{version_str}"
        refs: list[str] = []
        for dep in package.get("dependencies", []):  # type: ignore[union-attr]
            refs.extend(resolve_dependency(str(dep), by_name))
        dependencies.append({"ref": bom_ref, "dependsOn": sorted(set(refs))})
        if name in member_names or name in {"ma-server", "ma-worker"}:
            if name in {"ma-server", "ma-worker"}:
                root_refs.append(bom_ref)

    if not root_refs:
        root_refs = [comp["bom-ref"] for comp in components[:1]]  # type: ignore[index]

    root_component: dict[str, object] = {
        "type": "application",
        "bom-ref": ROOT_BOM_REF,
        "name": "runtide",
        "version": version,
        "purl": f"pkg:cargo/runtide@{urllib.parse.quote(version, safe='-._~')}",
        "properties": [{"name": "cdx:cargo:workspace-members", "value": ",".join(members)}],
    }
    if args.revision:
        root_component["properties"].append(
            {"name": "cdx:runtide:revision", "value": args.revision}
        )
    dependencies.append({"ref": ROOT_BOM_REF, "dependsOn": sorted(set(root_refs))})

    source_date_epoch = os.environ.get("SOURCE_DATE_EPOCH")
    if source_date_epoch and source_date_epoch.strip().isdigit():
        timestamp = dt.datetime.fromtimestamp(
            int(source_date_epoch.strip()), tz=dt.timezone.utc
        )
    else:
        timestamp = dt.datetime.now(tz=dt.timezone.utc)
    timestamp_text = timestamp.replace(microsecond=0).isoformat().replace("+00:00", "Z")

    digest_input = json.dumps(
        {"version": version, "components": components, "timestamp": timestamp_text},
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    serial = uuid.uuid5(
        uuid.NAMESPACE_URL,
        "runtide-sbom:" + hashlib.sha256(digest_input).hexdigest(),
    )

    document = {
        "bomFormat": "CycloneDX",
        "specVersion": CYCLONEDX_SPEC,
        "serialNumber": f"urn:uuid:{serial}",
        "version": 1,
        "metadata": {
            "timestamp": timestamp_text,
            "tools": [{"vendor": "runtide", "name": TOOL_NAME, "version": TOOL_VERSION}],
            "component": root_component,
        },
        "components": components,
        "dependencies": sorted(dependencies, key=lambda item: str(item["ref"])),
    }

    output = args.output or (root / "sbom.cdx.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote CycloneDX {CYCLONEDX_SPEC} SBOM with {len(components)} components to {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
