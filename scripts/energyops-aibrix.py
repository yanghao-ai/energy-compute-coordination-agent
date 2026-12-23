#!/usr/bin/env python3
"""Isolated AIBrix baseline. All commands are offline unless run --execute is explicit."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import copy
import datetime as dt
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

from energyops_aibrix import (
    Controller, POLICY, UPSTREAM, import_profile, positive, profile_plan, validate_profile,
)
import energyops_runtime

ROOT = Path(__file__).resolve().parents[1]


def load(path):
    return json.loads(Path(path).read_bytes())


def reference(path):
    path = Path(path).resolve()
    return {"id": str(path), "sha256": energyops_runtime.digest(path)}


def exclusive_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as handle:
        json.dump(value, handle, indent=2, allow_nan=False)
        handle.write("\n")


def config_for_run(config, profile, *, qps=None, duration=None, trace=None):
    from energyops_dynamic_load import reference_window_seconds, validate_stages
    value = copy.deepcopy(config)
    if qps is not None:
        if not positive(qps) or type(duration) is not int or duration < 60:
            raise ValueError("fixed-load AIBrix requires positive --qps and --seconds >= 60")
        stages = [{"name": "constant", "durationSeconds": duration, "startQps": qps, "endQps": qps}]
        value["dynamic"] = {
            "qpsStages": stages, "arrivalMode": "paced", "scaleUpLookahead": 80_000_000_000,
            "reevalCooldown": 0, "observationWindow": 20_000_000_000,
            "referenceWindowSeconds": reference_window_seconds(config)}
        value["request"].update(qps=qps, taskSeconds=duration, windowSeconds=duration)
        value["protocol"]["measurement"] = duration * 1_000_000_000
    elif duration is not None or not value.get("dynamic"):
        raise ValueError("supply a dynamic config, or both --qps and --seconds")
    validate_stages(value["dynamic"]["qpsStages"], allow_steps=trace is not None)
    now = dt.datetime.now(dt.timezone.utc)
    identity = "aibrix-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    value.update(group="A", comparisonID=identity, driver=str(ROOT / "scripts/energyops-fixed-load.py"))
    value["request"].update(runID=identity + "-A", traceID="", observation={})
    for key in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower", "formalTrace", "profileCell"):
        value.pop(key, None)
    if trace is not None:
        value["formalTrace"] = reference(trace)
    value["dynamic"]["observationWindow"] = 20_000_000_000
    value["dynamic"].pop("observationMode", None)
    value["aibrix"] = {
        "strategy": POLICY, "profile": reference(profile), "intervalSeconds": 15,
        "sliceFactor": 4, "lengthPolicy": "completed-upper-bin-v1",
        "rateObservation": "arrival-count-v1", "rateWindowSeconds": 10,
        "lengthWindowSeconds": 20}
    validate_profile(load(profile), value)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan-profile", help="Write an offline plan; never contacts Kubernetes or the model")
    plan.add_argument("--config", type=Path, required=True, help="Bound live configuration")
    plan.add_argument("--input-tokens", nargs="+", type=int, required=True, help="Increasing input lengths")
    plan.add_argument("--output-tokens", nargs="+", type=int, required=True, help="Increasing output lengths")
    plan.add_argument("--rates", nargs="+", type=float, required=True, help="Increasing QPS per cell")
    plan.add_argument("--seconds", type=int, default=180, help="Measurement length per cell")
    plan.add_argument("--output", type=Path, required=True, help="New plan file")
    importing = commands.add_parser("import-profile", help="Build a measured profile from verified per-cell raw evidence")
    importing.add_argument("--plan", type=Path, required=True)
    importing.add_argument("--cells", nargs="+", type=Path, required=True,
                           help="Cell files printed by collect-profile as profileCell")
    importing.add_argument("--gpu", required=True, help="GPU type name used by the solver")
    importing.add_argument("--cost", type=float, default=1, help="Relative cost of one GPU")
    importing.add_argument("--output", type=Path, required=True, help="New profile file")
    collect = commands.add_parser(
        "collect-profile", help="Validate a protected single-replica cell; traffic requires --execute")
    collect.add_argument("--config", type=Path, required=True)
    collect.add_argument("--plan", type=Path, required=True)
    collect.add_argument("--input-tokens", type=int, required=True)
    collect.add_argument("--output-tokens", type=int, required=True)
    collect.add_argument("--qps", type=float, required=True)
    collect.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    collect.add_argument("--grant-seconds", type=int, default=3600)
    collect.add_argument("--output", type=Path, required=True, help="New evidence directory")
    collect.add_argument("--execute", action="store_true", help="Authorize real load")
    solve = commands.add_parser("solve", help="Offline solver check; no cluster reads or writes")
    solve.add_argument("--config", type=Path, required=True)
    solve.add_argument("--qps", type=float, required=True)
    solve.add_argument("--records", type=Path, required=True,
                       help="JSON array of {inputTokens, outputTokens} request lengths")
    run = commands.add_parser("run", help="Validate by default; live execution requires --execute")
    run.add_argument("--config", type=Path, required=True)
    run.add_argument("--profile", type=Path, required=True)
    run.add_argument("--qps", type=float, help="Constant load; needs --seconds")
    run.add_argument("--seconds", type=int, help="Length of the constant load")
    run.add_argument("--trace", type=Path, help="Optional sealed formal trace to replay, never used for decisions")
    run.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    run.add_argument("--grant-seconds", type=int, default=3600)
    run.add_argument("--output", type=Path, required=True, help="New evidence directory")
    run.add_argument("--execute", action="store_true", help="Authorize real load and scaling")
    args = parser.parse_args()
    try:
        if args.command == "plan-profile":
            value = profile_plan(load(args.config), args.input_tokens, args.output_tokens,
                                 args.rates, args.seconds)
            exclusive_json(args.output, value)
            print(json.dumps({"status": value["status"], "cells": len(value["cells"]),
                              "output": str(args.output.resolve()), "executed": False}))
            return 0
        if args.command == "import-profile":
            value = import_profile(load(args.plan), [reference(p) for p in args.cells],
                                   gpu=args.gpu, cost=args.cost)
            exclusive_json(args.output, value)
            print(json.dumps({"status": "measured", "output": str(args.output.resolve())}))
            return 0
        if args.command == "solve":
            print(json.dumps(Controller(load(args.config)).solve(args.qps, load(args.records))))
            return 0
        if not 900 <= args.grant_seconds <= 7200:
            raise ValueError("grant must be between 900 and 7200 seconds")
        output = args.output.resolve()
        if os.path.lexists(output) or os.path.lexists(output.with_name(output.name + ".input.json")):
            raise ValueError("output exists; automatic overwrite or retry is forbidden")
        if args.command == "collect-profile":
            from energyops_aibrix_collection import cell_config
            point = {"inputTokens": args.input_tokens, "outputTokens": args.output_tokens,
                     "qps": args.qps}
            config = cell_config(
                load(args.config), args.plan, point, "aibrix-profile-" + uuid.uuid4().hex,
                ROOT / "scripts/energyops-fixed-load.py")
        else:
            config = config_for_run(load(args.config), args.profile, qps=args.qps,
                                    duration=args.seconds, trace=args.trace)
        config["validUntil"] = (
            dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=args.grant_seconds)).isoformat()
        if args.command != "collect-profile":
            Controller(config)
        binary = args.binary.resolve()
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise ValueError("build the binary first: go build -o bin/energyops ./cmd/energyops")
        input_path = output.with_name(output.name + ".input.json")
        exclusive_json(input_path, config)
        sources = energyops_runtime.source_hashes(ROOT, binary)
        exclusive_json(output.with_name(output.name + ".sources.json"), {
            "version": "energyops-aibrix-execution-v1", "upstreamRevision": UPSTREAM,
            "executionSHA256": sources, "objective": "gpu-cost",
            "sourceRevision": energyops_runtime.source_revision(ROOT),
            "dashboardPublication": "disabled", "historicalComparisonQualified": False})
        command = [str(binary), "fixed-load-live", "-input", str(input_path)]
        os.environ["PATH"] = str(Path(sys.executable).parent) + os.pathsep + os.environ.get("PATH", "")
        if not args.execute:
            return subprocess.run(command, check=False).returncode
        spec = importlib.util.spec_from_file_location("aibrix_live_runner", ROOT / "scripts/energyops-run-fixed-load.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        code = runner.run_live(command + ["-output", str(output), "-execute"],
                               output.with_name(output.name + ".cli-result.json"),
                               output.with_name(output.name + ".progress.jsonl"))
        if sources != energyops_runtime.source_hashes(ROOT, binary):
            raise ValueError("AIBrix execution sources changed during this run")
        summary = load(output / "summary.json")
        gates = {k: summary.get(k) is True for k in ("chainPass", "energyValid", "sloPass", "cleanupComplete")}
        if args.command == "collect-profile":
            from energyops_aibrix_collection import export_cell
            cell = export_cell(config, load(args.plan), point, output, exclusive_json)
            print(json.dumps({"group": "profile-F", "output": str(output), "returncode": code,
                              "profileCell": cell, **gates}))
            return code or (0 if all(gates.values()) else 2)
        print(json.dumps({"group": "A", "output": str(output), "returncode": code,
                          "objective": "gpu-cost", **gates}))
        return code or (0 if all(gates.values()) else 2)
    except KeyboardInterrupt:
        parser.exit(130, "cancelled after coordinator cleanup; evidence retained\n")
    except (OSError, ValueError, KeyError, TypeError, OverflowError, ImportError) as exc:
        parser.exit(1, energyops_runtime.reason(exc) + "\n")


if __name__ == "__main__":
    sys.exit(main())
