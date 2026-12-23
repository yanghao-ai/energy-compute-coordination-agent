#!/usr/bin/env python3
"""Run one dynamic-load experiment for group P, Z or R; validation only without --execute."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import copy
import datetime as dt
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import uuid

import energyops_runtime
from energyops_dynamic_load import reference_window_seconds, validate_stages

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_STAGES = [
    {"name": "valley", "durationSeconds": 60, "startQps": 12, "endQps": 12},
    {"name": "ramp", "durationSeconds": 200, "startQps": 12, "endQps": 30},
    {"name": "peak", "durationSeconds": 20, "startQps": 30, "endQps": 30},
]


def limbo_10m_stages(*, single_cycle=False):
    """LIMBO-style cosine adaptation, not an unmodified production trace."""
    stages = [] if single_cycle else [
        {"name": "limbo-initial-low", "durationSeconds": 60, "startQps": 12, "endQps": 12}]
    for cycle in range(1 if single_cycle else 2):
        for second in range(600):
            stages.append({
                "name": f"limbo-cycle-{cycle + 1}-{second:03d}", "durationSeconds": 1,
                "startQps": 21 - 9 * math.cos(2 * math.pi * second / 600),
                "endQps": 21 - 9 * math.cos(2 * math.pi * (second + 1) / 600)})
    if not single_cycle:
        stages.append({"name": "limbo-final-low", "durationSeconds": 180,
                       "startQps": 12, "endQps": 12})
    return stages


def build_config(config, stages, *, replicas=None, allowed=None, lookahead=80,
                 cooldown=0, observation_window=20, reference_window=None, drain=30,
                 arrival_mode="poisson", observation_mode="linear-current", formal_trace=None):
    duration = validate_stages(stages, allow_steps=formal_trace is not None)
    value = copy.deepcopy(config)
    request = value["request"]
    initial = request["initialReplicas"] if replicas is None else replicas
    candidates = request["allowedReplicas"] if allowed is None else allowed
    if (type(initial) is not int or initial < 1 or initial > value["maxReplicas"]
            or not candidates or initial not in candidates or len(candidates) != len(set(candidates))
            or any(type(n) is not int or not 1 <= n <= value["maxReplicas"] for n in candidates)):
        raise ValueError("initial and allowed replicas must fit the supplied live grant")
    for name, number in (("lookahead", lookahead), ("cooldown", cooldown),
                         ("observation_window", observation_window)):
        if not math.isfinite(number) or number < 0 or name != "cooldown" and number == 0:
            raise ValueError("invalid dynamic control duration: " + name)
    if cooldown != 0:
        raise ValueError("dynamic action cooldown has been removed; cooldown must be 0")
    if reference_window is None:
        reference_window = reference_window_seconds(value)
    if type(reference_window) is not int or reference_window < 1 or type(drain) is not int or drain < 0:
        raise ValueError("invalid reference or drain window")
    if arrival_mode not in ("poisson", "paced", "smoothed-poisson", "hybrid"):
        raise ValueError("unsupported dynamic arrival mode")
    if observation_mode not in ("linear-current", "window-mean-smoothed-trend"):
        raise ValueError("unsupported dynamic observation mode")
    if observation_mode == "window-mean-smoothed-trend" and (
            observation_window < 5 or observation_window % 5):
        raise ValueError("smoothed-trend window must be a positive multiple of five seconds")
    if formal_trace is not None:
        if arrival_mode != "poisson":
            raise ValueError("explicit formal trace replay requires poisson arrival mode")
        if hashlib.sha256(Path(formal_trace["id"]).read_bytes()).hexdigest() != formal_trace["sha256"]:
            raise ValueError("formal trace checksum differs")
    value.pop("formalTrace", None)
    value.pop("comparisonID", None)
    value.pop("validUntil", None)
    value["group"] = "P"
    value["driver"] = str(ROOT / "scripts/energyops-fixed-load.py")
    value["dynamic"] = {
        "qpsStages": copy.deepcopy(stages), "arrivalMode": arrival_mode,
        "scaleUpLookahead": int(lookahead * 1e9),
        "reevalCooldown": int(cooldown * 1e9), "observationWindow": int(observation_window * 1e9),
        "referenceWindowSeconds": reference_window}
    if observation_mode != "linear-current":
        value["dynamic"]["observationMode"] = observation_mode
    if formal_trace is not None:
        value["formalTrace"] = copy.deepcopy(formal_trace)
    request.update(initialReplicas=initial, allowedReplicas=sorted(candidates),
                   qps=stages[0]["startQps"], taskSeconds=duration, windowSeconds=duration,
                   drainSeconds=drain, runID="", traceID="", observation={})
    value["protocol"].update(measurement=duration * 1_000_000_000, drain=drain * 1_000_000_000)
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True, help="Existing approved live configuration")
    parser.add_argument("--group", choices=("P", "Z", "R"), default="P",
                        help="Z requires qualified Zeus measurements; R requires frozen native priority labels")
    parser.add_argument("--preset", choices=("limbo-10m", "limbo-10m-single"),
                        help="Paced 12-30 QPS, 1s linear interpolation: limbo-10m "
                             "has two 600s waves plus 60/180s low holds (1440s total); "
                             "limbo-10m-single is one 600s wave without extra holds")
    parser.add_argument("--qps-stages", type=Path, help="JSON array; defaults to 12 -> 30 QPS over 280s")
    parser.add_argument("--arrival-mode", choices=("poisson", "paced", "smoothed-poisson", "hybrid"),
                        default="paced",
                        help="How requests are spread: paced sends them evenly (default), poisson at random "
                             "(needed to repeat the run later), smoothed-poisson varies around the ramps, "
                             "hybrid combines paced holds with smoothed-poisson ramps")
    parser.add_argument("--valley-seconds", type=int, help="Explicit low-load duration")
    parser.add_argument("--ramp-seconds", type=int, help="Explicit continuous-ramp duration")
    parser.add_argument("--peak-seconds", type=int, help="Explicit high-load hold before stopping arrivals")
    parser.add_argument("--replicas", type=int, help="Initial replicas; defaults to the supplied configuration")
    parser.add_argument("--allowed-replicas", type=int, nargs="+", help="Authorized candidate counts, including initial")
    parser.add_argument("--lookahead-seconds", type=float, default=80)
    parser.add_argument("--cooldown-seconds", type=float, default=0,
                        help="Deprecated compatibility option; only 0 is accepted (no action cooldown)")
    parser.add_argument("--observation-window-seconds", type=float, default=20)
    parser.add_argument("--observation-mode", default="linear-current",
                        choices=("linear-current", "window-mean-smoothed-trend"),
                        help="How the window is read: linear-current estimates the rate at this moment "
                             "(default), window-mean-smoothed-trend uses the mean of the window and a trend "
                             "over two windows")
    parser.add_argument("--formal-trace-index", type=Path,
                        help="formal-trace-index.jsonl of an earlier run; sends the same requests again")
    parser.add_argument("--formal-trace-sha256", help="SHA-256 of --formal-trace-index")
    parser.add_argument("--reference-window-seconds", type=int,
                        help="Measurement window of the profile; defaults to the one in the configuration")
    parser.add_argument("--drain-seconds", type=int, help="Explicit drain duration; validation default is 30s")
    parser.add_argument("--grant-seconds", type=int, default=1800)
    parser.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    parser.add_argument("--output", type=Path, help="New isolated evidence directory")
    parser.add_argument("--execute", action="store_true", help="Explicitly authorize real traffic and Scale writes")
    args = parser.parse_args()
    try:
        if bool(args.formal_trace_index) != bool(args.formal_trace_sha256):
            parser.error("--formal-trace-index and --formal-trace-sha256 must be supplied together")
        durations = (args.valley_seconds, args.ramp_seconds, args.peak_seconds)
        if args.preset and (args.qps_stages or any(d is not None for d in durations)):
            parser.error("--preset cannot be combined with --qps-stages or individual stage durations")
        if args.preset and args.arrival_mode != "paced":
            parser.error("the LIMBO preset requires --arrival-mode paced")
        if args.qps_stages and any(d is not None for d in durations):
            parser.error("use --qps-stages or individual stage durations, not both")
        if args.execute and (not args.preset and not args.qps_stages and any(d is None for d in durations)
                             or args.drain_seconds is None):
            parser.error("--execute requires explicitly chosen stage durations and --drain-seconds")
        stages = (limbo_10m_stages(single_cycle=args.preset == "limbo-10m-single") if args.preset else
                  json.loads(args.qps_stages.read_bytes()) if args.qps_stages else
                  copy.deepcopy(DEFAULT_STAGES))
        if not args.preset and not args.qps_stages:
            for stage, duration in zip(stages, durations):
                if duration is not None:
                    stage["durationSeconds"] = duration
        config = build_config(json.loads(args.config.read_bytes()), stages, replicas=args.replicas,
                              allowed=args.allowed_replicas, lookahead=args.lookahead_seconds,
                              cooldown=args.cooldown_seconds, observation_window=args.observation_window_seconds,
                              reference_window=args.reference_window_seconds,
                              drain=30 if args.drain_seconds is None else args.drain_seconds,
                              arrival_mode=args.arrival_mode, observation_mode=args.observation_mode,
                              formal_trace=({"id": str(args.formal_trace_index.expanduser().resolve()),
                                             "sha256": args.formal_trace_sha256}
                                            if args.formal_trace_index else None))
        binary = args.binary.expanduser().resolve()
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise ValueError("build the binary first: go build -o bin/energyops ./cmd/energyops")
        now = dt.datetime.now(dt.timezone.utc)
        run_id = "dynamic-" + now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
        config.update(comparisonID=run_id, validUntil=(
            now + dt.timedelta(seconds=args.grant_seconds)).isoformat())
        config["group"] = args.group
        from energyops_priority import validate_config
        validate_config(config)
        if args.group == "Z":
            from energyops_zeus_power import load_profile
            load_profile(config)
        config["request"]["runID"] = run_id + "-" + args.group
        output = (args.output or Path.home() / ".local/state/energyops/dynamic-runs" / run_id
                  ).expanduser().absolute()
        if os.path.lexists(output):
            raise ValueError("output exists; use a new round")
        output.parent.mkdir(parents=True, exist_ok=True)
        spec = importlib.util.spec_from_file_location("dynamic_live_runner", ROOT / "scripts/energyops-run-fixed-load.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        input_path = output.with_name(output.name + ".input.json")
        runner.exclusive_json(input_path, config)
        sources = energyops_runtime.source_hashes(ROOT, binary)
        runner.exclusive_json(output.with_name(output.name + ".sources.json"), {
            "version": "energyops-dynamic-execution-v1", "executionSHA256": sources,
            "sourceRevision": energyops_runtime.source_revision(ROOT),
            "dashboardPublication": "disabled"})
        command = [str(binary), "fixed-load-live", "-input", str(input_path)]
        if not args.execute:
            return subprocess.run(command, check=False).returncode
        result = runner.run_live(command + ["-output", str(output), "-execute"],
                                 output.with_name(output.name + ".cli-result.json"),
                                 output.with_name(output.name + ".progress.jsonl"))
        if sources != energyops_runtime.source_hashes(ROOT, binary):
            runner.exclusive_json(output.with_name(output.name + ".source-error.json"),
                                  {"error": "execution sources changed during this run"})
            return 1
        summary_path = output / "summary.json"
        summary = json.loads(summary_path.read_bytes()) if summary_path.is_file() else {}
        gates = {key: summary.get(key) is True for key in
                 ("chainPass", "sloPass", "energyValid", "cleanupComplete")}
        status = result or (0 if all(gates.values()) else 2)
        print(json.dumps({"output": str(output), "returncode": status, **gates,
                          "dashboardPublication": "disabled"}))
        return status
    except KeyboardInterrupt:
        parser.exit(130, "cancelled after coordinator cleanup; evidence retained\n")
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
        parser.exit(1, energyops_runtime.reason(exc) + "\n")


if __name__ == "__main__":
    sys.exit(main())
