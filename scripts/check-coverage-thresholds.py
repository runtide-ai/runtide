#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Enforces per-crate line coverage ratchets from a cargo-llvm-cov JSON report.

Generate the report with the same targets as CI, for example:

  cargo llvm-cov --locked --workspace --all-features \\
    --json --summary-only --output-path target/coverage.json \\
    --ignore-filename-regex 'crates/.*/src/main\\.rs'

Then run:

  python3 scripts/check-coverage-thresholds.py target/coverage.json

After intentionally improving coverage, refresh the baselines with:

  python3 scripts/check-coverage-thresholds.py target/coverage.json --update

`--update` only raises thresholds; it never lowers an existing threshold. Use an
explicit, time-bounded line waiver in `coverage-thresholds.json` when a known
shortfall needs to be tracked instead of silently tolerated.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import math
import re
import sys
from collections import defaultdict
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CONFIG = ROOT / "coverage-thresholds.json"
DEFAULT_REPORT = ROOT / "target/coverage.json"
CRATE_PATH = re.compile(r"(?:^|/)crates/([^/]+)/src/")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", nargs="?", type=Path, default=None)
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument(
        "--update",
        action="store_true",
        help="refresh baselines and raise thresholds from the report (never lowers)",
    )
    parser.add_argument(
        "--margin",
        type=float,
        default=0.5,
        help="percentage points subtracted from measured coverage when updating (default 0.5)",
    )
    return parser.parse_args()


def normalize(path_text: str, root: Path) -> str:
    path = path_text.replace("\\", "/")
    root_text = str(root.resolve()).replace("\\", "/").rstrip("/") + "/"
    if path.startswith(root_text):
        return path[len(root_text) :]
    marker = "/crates/"
    if marker in path:
        return "crates/" + path.split(marker, 1)[1]
    return path


def aggregate(
    report: dict, root: Path, excludes: list[str]
) -> tuple[dict[str, dict[str, float | int]], dict[str, dict[str, float | int]]]:
    data = report.get("data")
    if not isinstance(data, list) or not data:
        raise SystemExit("coverage report has no data array")
    files = data[0].get("files")
    if not isinstance(files, list):
        raise SystemExit(
            "coverage report has no per-file data; regenerate with --json --summary-only"
        )
    totals: dict[str, list[int]] = defaultdict(lambda: [0, 0])
    file_totals: dict[str, dict[str, float | int]] = {}
    for entry in files:
        filename = normalize(str(entry.get("filename", "")), root)
        if any(fnmatch.fnmatch(filename, pattern) for pattern in excludes):
            continue
        match = CRATE_PATH.search(filename)
        if not match:
            continue
        crate = match.group(1)
        lines = entry.get("summary", {}).get("lines", {})
        covered = int(lines.get("covered", 0))
        count = int(lines.get("count", 0))
        totals[crate][0] += covered
        totals[crate][1] += count
        file_totals[filename] = {
            "covered": covered,
            "count": count,
            "percent": round(100.0 * covered / count, 3) if count else 0.0,
        }
    crate_totals = {
        crate: {
            "covered": covered,
            "count": count,
            "percent": round(100.0 * covered / count, 3) if count else 0.0,
        }
        for crate, (covered, count) in totals.items()
    }
    return crate_totals, file_totals


def validate_config(config: dict) -> None:
    if "tolerance_percent" in config:
        raise SystemExit(
            "coverage-thresholds.json must not use global tolerance_percent; "
            "use a time-bounded per-crate line waiver"
        )
    waivers = config.get("waivers", {})
    if not isinstance(waivers, dict):
        raise SystemExit("coverage-thresholds.json waivers must be an object")
    today = date.today()
    for crate, waiver in waivers.items():
        if not isinstance(waiver, dict):
            raise SystemExit(f"waiver for {crate} must be an object")
        for field in ("owner", "reason", "expires_on"):
            if not isinstance(waiver.get(field), str) or not waiver[field].strip():
                raise SystemExit(f"waiver for {crate} requires a non-empty {field}")
        try:
            expires_on = date.fromisoformat(waiver["expires_on"])
        except ValueError as error:
            raise SystemExit(f"waiver for {crate} has invalid expires_on: {error}") from error
        if expires_on < today:
            raise SystemExit(f"waiver for {crate} expired on {waiver['expires_on']}")
        allowance = waiver.get("max_lines_below_threshold")
        if (
            not isinstance(allowance, int)
            or isinstance(allowance, bool)
            or allowance < 0
        ):
            raise SystemExit(
                f"waiver for {crate} requires a non-negative integer "
                "max_lines_below_threshold"
            )
    critical_files = config.get("critical_files", {})
    if not isinstance(critical_files, dict):
        raise SystemExit("coverage-thresholds.json critical_files must be an object")
    for path, threshold in critical_files.items():
        if not isinstance(path, str) or not path:
            raise SystemExit("critical_files keys must be non-empty paths")
        if not isinstance(threshold, (int, float)) or not 0.0 <= float(threshold) <= 100.0:
            raise SystemExit(f"critical file {path} must have a threshold in 0..100")


def required_covered(threshold_percent: float, count: int) -> int:
    if count <= 0:
        return 0
    return math.ceil(threshold_percent * count / 100.0 - 1e-9)


def main() -> int:
    args = parse_args()
    root = args.root.resolve()
    config_path = args.config if args.config.is_absolute() else root / args.config
    config = json.loads(config_path.read_text(encoding="utf-8"))
    validate_config(config)
    report_path = args.report or DEFAULT_REPORT
    if not report_path.is_absolute():
        report_path = root / report_path
    if not report_path.is_file():
        print(
            f"coverage report not found: {report_path} "
            f"(run cargo llvm-cov --json --summary-only --output-path {report_path})",
            file=sys.stderr,
        )
        return 1
    report = json.loads(report_path.read_text(encoding="utf-8"))
    excludes = list(config.get("exclude", []))
    measured, files = aggregate(report, root, excludes)
    configured = config.get("crates", {})

    if args.update:
        missing = sorted(set(configured) - set(measured))
        if missing:
            print(
                "refusing --update: configured crate(s) missing from report: "
                + ", ".join(missing),
                file=sys.stderr,
            )
            return 1
        updated: dict[str, dict[str, object]] = {}
        for crate in sorted(measured):
            stats = measured[crate]
            percent = float(stats["percent"])
            computed = math.floor(max(percent - args.margin, 0.0) * 10 + 1e-9) / 10
            if computed <= 0.0:
                computed = round(max(percent, 0.0), 1)
            entry = dict(configured.get(crate, {}))
            old_min = float(entry.get("min_lines_percent", 0.0))
            entry["min_lines_percent"] = max(old_min, computed)
            entry["baseline"] = {
                "covered": int(stats["covered"]),
                "count": int(stats["count"]),
                "percent": percent,
            }
            updated[crate] = entry
        config["crates"] = updated
        config["schema_version"] = 2
        config_path.write_text(json.dumps(config, indent=2) + "\n", encoding="utf-8")
        print(f"updated {config_path} from {report_path} (margin {args.margin} pts)")
        for crate in sorted(updated):
            baseline = updated[crate]["baseline"]
            print(
                f"  {crate}: measured {baseline['percent']:.3f}% "
                f"({baseline['covered']}/{baseline['count']}), "
                f"threshold {updated[crate]['min_lines_percent']:.1f}%"
            )
        return 0

    failures: list[str] = []
    waivers = config.get("waivers", {})
    missing_config = sorted(set(measured) - set(configured))
    missing_data = sorted(set(configured) - set(measured))
    for crate in missing_config:
        failures.append(f"{crate}: measured in report but missing from {config_path.name}")
    for crate in missing_data:
        failures.append(f"{crate}: configured in {config_path.name} but absent from report")
    for crate in sorted(set(waivers) - set(configured)):
        failures.append(f"{crate}: waiver configured for unknown crate")

    print("per-crate line coverage ratchet:")
    for crate in sorted(measured):
        if crate not in configured:
            continue
        stats = measured[crate]
        percent = float(stats["percent"])
        count = int(stats["count"])
        covered = int(stats["covered"])
        threshold = float(configured[crate]["min_lines_percent"])
        required = required_covered(threshold, count)
        shortfall = max(0, required - covered)
        waiver = waivers.get(crate)
        allowance = int(waiver["max_lines_below_threshold"]) if waiver else 0
        waived = shortfall > 0 and shortfall <= allowance
        status = "ok" if shortfall <= allowance else "FAIL"
        detail = f"{covered:5d}/{count:5d} = {percent:7.3f}%, min {threshold:5.1f}%"
        if shortfall > 0:
            detail += f", {shortfall} line(s) below ({allowance} waived)"
        print(f"  {crate:12s} {detail} {status}")
        if status == "FAIL":
            failures.append(
                f"{crate}: line coverage {percent:.3f}% is {shortfall} line(s) below "
                f"threshold {threshold:.1f}% (waiver allowance {allowance})"
            )

    critical_files = config.get("critical_files", {})
    if critical_files:
        print("critical file coverage floors:")
        for raw_path in sorted(critical_files):
            path = normalize(raw_path, root)
            threshold = float(critical_files[raw_path])
            stats = files.get(path)
            if stats is None:
                failures.append(f"critical file missing from report: {raw_path}")
                print(f"  {raw_path}: missing FAIL")
                continue
            percent = float(stats["percent"])
            status = "ok" if percent + 1e-9 >= threshold else "FAIL"
            print(
                f"  {raw_path}: {stats['covered']}/{stats['count']} "
                f"= {percent:.3f}%, min {threshold:.1f}% {status}"
            )
            if status == "FAIL":
                failures.append(
                    f"critical file {raw_path}: {percent:.3f}% is below {threshold:.1f}%"
                )

    if failures:
        for failure in failures:
            print(failure, file=sys.stderr)
        return 1
    print("all per-crate coverage thresholds satisfied")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
