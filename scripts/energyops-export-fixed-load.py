#!/usr/bin/env python3
"""Refresh optional presentation from persisted evidence; never contact an experiment driver."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import json
import os
from pathlib import Path
import sys
import uuid

import energyops_fixed_load_visualization as report
from energyops_runtime import digest, reason


def write_json(path, value):
    staging = path.with_name(path.name + ".staging-" + uuid.uuid4().hex)
    try:
        with staging.open("x") as handle:
            os.chmod(staging, 0o600)
            handle.write(json.dumps(value, indent=2, allow_nan=False) + "\n")
        os.replace(staging, path)
    finally:
        staging.unlink(missing_ok=True)


def round_paths(directory):
    index = json.loads((directory / "attempts.json").read_bytes()) if (directory / "attempts.json").exists() else {}
    paths = []
    for group in ("P", "F", "K", "G", "V", "W"):
        entries = index.get(group, [])
        path = directory / (entries[-1]["path"] if entries else group) / "summary.json"
        if path.is_file():
            paths.append(path)
    return index, paths


def export_group_visualization(report, summary_path):
    value = report.fixed_load_group_visualization(summary_path)
    write_json(summary_path.parent / "visualization.json", value)
    print(report.format_fixed_load_scaling(value), flush=True)


def export_round_results(report, directory):
    index, paths = round_paths(directory)
    sealed = directory / "round.json"
    if sealed.is_file() and json.loads(sealed.read_bytes()).get("sourcePolicy"):
        status = json.loads((directory / "comparison-status.json").read_bytes())
        if (status["comparisonSHA256"] != digest(directory / "comparison.json") or
                status["summarySHA256"] != {str(p.relative_to(directory)): digest(p) for p in paths}):
            raise ValueError("comparison is not bound to the current summaries; retry export after the group finishes")
        bundle = report.fixed_load_result_bundle(
            paths, comparison_result=json.loads((directory / "comparison.json").read_bytes()),
            expected_groups=json.loads(sealed.read_bytes()).get("expectedGroups"))
        if status.get("error"):
            bundle["comparisonError"] = "Comparison evidence unavailable or inconsistent: " + status["error"]
    else:
        bundle = report.fixed_load_result_bundle(paths)
    bundle["source"]["label"] = directory.name
    for group in bundle["visualization"]["groups"]:
        history = [directory / entry["path"] / "summary.json"
                   for entry in index.get(group["group"], [])[:-1]]
        history = [report.fixed_load_group_visualization(path) for path in history if path.is_file()]
        if history:
            group["attemptHistory"] = history
    for name, value in (("visualization.json", bundle["visualization"]), ("result.json", bundle)):
        write_json(directory / name, value)
    return bundle


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--round", type=Path, help="Round directory written by energyops-run-fixed-load.py")
    source.add_argument("--summary", type=Path, help="summary.json of one standalone run")
    args = parser.parse_args()
    if args.round:
        _, paths = round_paths(args.round)
        for path in paths:
            export_group_visualization(report, path)
        export_round_results(report, args.round)
    else:
        export_group_visualization(report, args.summary)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(reason(exc), file=sys.stderr)
        sys.exit(1)
