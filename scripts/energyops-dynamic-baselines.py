#!/usr/bin/env python3
"""Replay the exact trace of a finished dynamic P run with groups F, K and V, one after another.

Run it from the same git clone as the P run: it proves with git that the traffic and
measurement sources did not change in between.
"""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys

from energyops_dynamic_baselines import baseline_config, load, seal, validate_extension
from energyops_fixed_load_comparison import compare_fixed_load
from energyops_runtime import reason

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference-run", type=Path, required=True,
                        help="Evidence directory of a P run that passed every gate")
    parser.add_argument("--kv-config", type=Path, required=True,
                        help='Policy file for V: {"nativeKV": {...}}')
    parser.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    parser.add_argument("--output", type=Path, required=True, help="New evidence directory")
    parser.add_argument("--groups", nargs="+", choices=("F", "K", "V"), default=["F", "K", "V"],
                        help="Explicit sequential execution order; omitted groups are not started")
    parser.add_argument("--grant-seconds", type=int, default=1800,
                        help="Per-group runtime authorization, 900-3600s; use 3600 for long profiles")
    parser.add_argument("--execute", action="store_true", help="Authorize real load and scaling")
    args = parser.parse_args()
    try:
        if len(args.groups) != len(set(args.groups)):
            raise ValueError("execution groups must be distinct; automatic retries are forbidden")
        if not 900 <= args.grant_seconds <= 3600:
            raise ValueError("--grant-seconds must be between 900 and 3600")
        output = args.output.resolve()
        if os.path.lexists(output):
            raise ValueError("output exists; existing experiments are never overwritten or retried")
        extension = seal(ROOT, args.binary, args.reference_run, args.kv_config)
        output.mkdir(parents=True, mode=0o700, exist_ok=False)
        spec = importlib.util.spec_from_file_location("baseline_live_runner",
                                                     ROOT / "scripts/energyops-run-fixed-load.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        runner.exclusive_json(output / "extension.json", extension)
        runner.exclusive_json(output / "execution-plan.json", {
            "groups": args.groups, "sequential": True,
            "deferredGroups": [g for g in ("F", "K", "V") if g not in args.groups]})
        if args.execute and "V" in args.groups:
            from energyops_kv_metrics import precheck
            metrics = output / "V.metrics-precheck"
            metrics.mkdir(mode=0o700)
            evidence = precheck(baseline_config(extension, "V", args.grant_seconds), metrics)
            runner.exclusive_json(metrics / "result.json", {"status": "passed", **evidence})
        paths = [Path(extension["referenceSummary"]["id"])]
        results, status = [], 0
        for group in args.groups:
            cfg = baseline_config(extension, group, args.grant_seconds)
            folder = output / group
            input_path = output / (group + ".input.json")
            runner.exclusive_json(input_path, cfg)
            command = [str(args.binary.resolve()), "fixed-load-live", "-input", str(input_path)]
            preflight = subprocess.run(command, check=False)
            if preflight.returncode:
                raise ValueError("baseline validation failed for " + group)
            if not args.execute:
                continue
            runner.exclusive_json(output / (group + ".sources.json"), {
                "version": "energyops-dynamic-execution-v1",
                "executionSHA256": extension["executionSHA256"],
                "sourceRevision": extension["sourceRevision"], "dashboardPublication": "disabled"})
            print(json.dumps({"event": "group-started", "group": group, "output": str(folder)}), flush=True)
            code = runner.run_live(command + ["-output", str(folder), "-execute"],
                                   output / (group + ".cli-result.json"),
                                   output / (group + ".progress.jsonl"))
            validate_extension(extension)
            summary_path = folder / "summary.json"
            summary = load(summary_path) if summary_path.is_file() else {}
            gates = {k: summary.get(k) is True for k in
                     ("chainPass", "sloPass", "energyValid", "cleanupComplete")}
            result = {"group": group, "returncode": code, "output": str(folder), **gates}
            results.append(result)
            runner.exclusive_json(output / (group + ".result.json"), result)
            print(json.dumps({"event": "group-completed", **result}), flush=True)
            if not all(gates.values()) or code:
                status = 2
            if summary_path.is_file():
                paths.append(summary_path)
                try:
                    comparison = compare_fixed_load(paths, dynamic_extension=extension)
                    runner.exclusive_json(output / ("comparison-through-" + group + ".json"), comparison)
                except (OSError, ValueError, KeyError, TypeError) as exc:
                    status = 2
                    runner.exclusive_json(output / ("comparison-through-" + group + ".error.json"),
                                          {"error": str(exc)})
            if not gates["cleanupComplete"]:
                raise ValueError("cleanup is unproven; subsequent shared-target experiments stopped")
        runner.exclusive_json(output / "results.json", {
            "groups": results, "status": status, "executed": args.execute,
            "dashboardPublication": "disabled"})
        return status
    except KeyboardInterrupt:
        parser.exit(130, "cancelled after coordinator cleanup; evidence retained\n")
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
        parser.exit(1, reason(exc) + "\n")


if __name__ == "__main__":
    sys.exit(main())
