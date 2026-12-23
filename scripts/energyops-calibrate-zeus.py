#!/usr/bin/env python3
"""Prepare and execute independent fixed-power measurements, never formal Z evaluation."""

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
import os
from pathlib import Path
import subprocess
import sys

import energyops_zeus_power as power
from energyops_dynamic_load import dynamic_schedule
from energyops_formal_trace import without_text
from energyops_runtime import reason

ROOT = Path(__file__).resolve().parents[1]


def ref(path):
    path = Path(path).resolve()
    return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def write(path, value):
    with Path(path).open("x") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def stages(qps, duration):
    return [{"name": "independent-calibration", "durationSeconds": duration,
             "startQps": qps, "endQps": qps}]


def trace_file(path, dataset, qps, duration, seed, tokens, reuse):
    rows = dynamic_schedule(dataset, stages(qps, duration), seed, tokens, reuse)
    with path.open("x") as stream:
        for i, row in enumerate(rows):
            row["requestID"] = "formal-request-%06d" % i
            raw = json.dumps(row, sort_keys=True, ensure_ascii=False).encode()
            index = without_text(row)
            index["requestBodySHA256"] = hashlib.sha256(raw).hexdigest()
            stream.write(json.dumps(index, ensure_ascii=False) + "\n")
    return ref(path)


def prepare(config, output, replicas, watts, cells, duration, seed):
    if (replicas < 1 or duration < 60 or len(set(watts)) != len(watts) or len(watts) < 2 or
            min(watts) < 1 or any(not power.number(q) for q in cells) or
            cells != sorted(set(cells))):
        raise ValueError("invalid explicit calibration matrix")
    if config.get("seed") in range(seed, seed + len(cells)):
        raise ValueError(f"seed {config['seed']} belongs to the evaluation; choose another --seed")
    c = copy.deepcopy(config)
    evaluation = c["formalTrace"]
    power.raw_ref(evaluation)
    manifest = power.read_ref(c["manifest"])
    dataset_path = Path(c["manifest"]["id"]).parent / manifest["dataset"]["file"]
    if ref(dataset_path)["sha256"] != manifest["dataset"]["sha256"]:
        raise ValueError("dataset checksum changed")
    dataset = [json.loads(line) for line in dataset_path.read_bytes().splitlines()]
    output.mkdir(mode=0o700, exist_ok=False)
    plans = []
    for index, qps in enumerate(cells):
        trace = trace_file(output / f"qps-{qps:g}-trace.jsonl", dataset, qps, duration,
                           seed + index, manifest["inference"]["maxTokens"], c["allowQuestionReuse"])
        for w in sorted(watts, reverse=True):
            run = copy.deepcopy(c)
            for key in ("zeusPower", "nativeKeda", "nativeGPU", "nativeKV", "nativePower", "aibrix", "profileCell"):
                run.pop(key, None)
            run.update(group="Z", comparisonID=output.name, formalTrace=trace,
                       maxReplicas=max(replicas, c["maxReplicas"]),
                       driver=str(ROOT / "scripts/energyops-fixed-load.py"), seed=seed + index,
                       executionEnabled=True, referenceExperiment=True)
            run["lifecycleScript"] = ref(ROOT / "scripts/energyops-vllm-lifecycle.py")
            run["request"].update(initialReplicas=replicas, allowedReplicas=[replicas], qps=qps,
                                  taskSeconds=duration, windowSeconds=duration,
                                  runID=f"{output.name}-q{qps:g}-w{w}", traceID="", observation={})
            run["protocol"]["measurement"] = duration * 1_000_000_000
            run["dynamic"]["qpsStages"] = stages(qps, duration)
            run["dynamic"]["arrivalMode"] = "poisson"
            run["zeusCalibration"] = {
                "sourceContract": "zeus-independent-calibration-v1", "powerWatts": w,
                "referenceWatts": max(watts), "qpsMax": qps, "durationSeconds": duration,
                "evaluationTrace": evaluation, "workloadSHA256": run["request"]["workloadDigest"].removeprefix("sha256:"),
                "recoveryProbe": not plans, **({} if plans else {"recoveryProbeWatts": min(watts)})}
            # Execution grants are minted only by the explicit execute operation.
            run["executionEnabled"] = False
            path = output / f"qps-{qps:g}-watts-{w}.pending.json"
            write(path, run)
            plans.append({"qpsMax": qps, "watts": w, "config": ref(path),
                          "output": str(output / f"qps-{qps:g}-watts-{w}")})
    write(output / "plan.json", {"version": "zeus-calibration-plan-v1", "replicas": replicas,
                                "watts": watts, "cells": cells, "durationSeconds": duration,
                                "formalEvaluation": "not-executed", "runs": plans})


def evidence(folder):
    if not (folder / "summary.json").exists():
        raise ValueError(f"{folder} is not finished; to measure it again, move it and the {folder.name}.* files away")
    c = json.loads((folder / "input.json").read_bytes())
    z = c["zeusCalibration"]
    summary = json.loads((folder / "summary.json").read_bytes())
    hardware = json.loads((folder / "calibration-hardware.json").read_bytes())
    energy_path = folder / "calibration-energy.json"
    energy = json.loads(energy_path.read_bytes())
    if "energyJ" in energy["beginJ"] or "energyJ" in energy["endJ"]:
        energy = {"beginAt": energy["beginAt"], "endAt": energy["endAt"],
                  "beginJ": energy["beginJ"]["energyJ"], "endJ": energy["endJ"]["energyJ"],
                  "rawSource": ref(energy_path)}
        energy_path = folder / "calibration-energy.normalized.json"
        if energy_path.exists():
            if json.loads(energy_path.read_bytes()) != energy:
                raise ValueError("existing derived energy evidence changed")
        else:
            write(energy_path, energy)
    boundary = json.loads((folder / "formal-boundary.json").read_bytes())
    trace = [json.loads(line) for line in power.raw_ref(c["formalTrace"]).splitlines()]
    ids = {r["requestID"] for r in trace}
    records = [json.loads(line) for line in (folder / "requests.jsonl").read_bytes().splitlines()]
    formal = [r for r in records if r["requestID"] in ids]
    state = json.loads((folder / "zeus-power/state.json").read_bytes())
    if not all(summary.get(k) is True for k in ("chainPass", "sloPass", "energyValid", "cleanupComplete")):
        raise ValueError("calibration run did not pass execution/SLO/energy/cleanup gates")
    if state["status"] != "restored" or set(state["expected"].values()) != {z["referenceWatts"] * 1000}:
        raise ValueError("calibration original-power recovery is not verified")
    decisions = [json.loads(line) for line in (folder / "zeus-power/decisions.jsonl").read_bytes().splitlines()]
    if (not decisions or any(row["watts"] != z["powerWatts"] or
            set(row["powerMilliwatts"].values()) != {z["powerWatts"] * 1000} for row in decisions)):
        raise ValueError("calibration fixed-power readback evidence differs")
    if len(formal) != len(trace) or any(r.get("success") is not True for r in formal):
        raise ValueError("calibration did not successfully complete identical frozen work")
    result = {
        "version": "zeus-independent-power-run-v1", "independent": True,
        "chainPass": True, "cleanupComplete": True, "liveSLOPass": True,
        "powerReadbackPass": True, "identityPass": True, "energyValid": True,
        "timeIncludesQueueAndDrain": True, "replicas": c["request"]["initialReplicas"],
        "targetUID": c["request"]["target"]["uid"], "runtimeImage": c["runtimeImage"],
        "manifestSHA256": c["manifest"]["sha256"], "workloadSHA256": z["workloadSHA256"],
        **hardware, "powerWatts": z["powerWatts"], "qpsMax": z["qpsMax"],
        "traceSHA256": c["formalTrace"]["sha256"], "t0": boundary["t0"],
        "expectedRequests": len(trace), "completedRequests": len(formal),
        "successfulRequests": len(formal), "failedRequests": 0, "cancelledRequests": 0,
        "timeSeconds": max(power.instant(r["finishedAt"]) for r in formal) -
                       (power.instant(boundary["t0"]) + trace[0]["atSeconds"]),
        "energyJ": sum(energy["endJ"][gpu] - energy["beginJ"][gpu] for gpu in hardware["gpuUUIDs"]),
        "requests": ref(folder / "requests.jsonl"), "energy": ref(energy_path)}
    power.verify_run(result, trace, result["replicas"])
    target = folder / "independent-measurement.json"
    if target.exists():
        if json.loads(target.read_bytes()) != result:
            raise ValueError("existing qualified measurement changed")
    else:
        write(target, result)
    return ref(folder / "independent-measurement.json")


def grant_end(config):
    """End of the grant of one measurement: 30 minutes from now, or later if the configured timeouts need more."""
    protocol = config["protocol"]
    needed = sum((protocol["preparationTimeout"], protocol["measurement"], protocol["drain"],
                  protocol["resultTimeout"], config["request"]["actionTimeout"])) / 1_000_000_000
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=max(1800, needed + 300))).isoformat()


def execute(plan_path, binary, resume=False):
    plan = json.loads(plan_path.read_bytes())
    results = []
    for item in plan["runs"]:
        c = power.read_ref(item["config"])
        folder = Path(item["output"])
        if folder.exists():
            if not resume:
                raise ValueError("output exists; use explicit --resume for completed qualified measurements")
            measured = evidence(folder)
            observed = power.read_ref(measured)
            if (observed["powerWatts"] != item["watts"] or observed["qpsMax"] != item["qpsMax"] or
                    observed["traceSHA256"] != c["formalTrace"]["sha256"] or
                    observed["replicas"] != plan["replicas"] or
                    observed["manifestSHA256"] != c["manifest"]["sha256"]):
                raise ValueError("completed measurement does not match the unchanged frozen plan")
            results.append({**item, "measurement": measured})
            continue
        c["executionEnabled"] = True
        c["driver"] = str(ROOT / "scripts/energyops-fixed-load.py")
        c["validUntil"] = grant_end(c)
        path = folder.with_name(folder.name + ".input.json")
        write(path, c)
        print(json.dumps({"phase": "calibration-start", "qps": item["qpsMax"],
                          "watts": item["watts"], "output": str(folder)}), flush=True)
        check = subprocess.run([str(binary), "fixed-load-live", "-input", str(path)], check=False)
        if check.returncode:
            raise RuntimeError("independent calibration config validation failed")
        spec = importlib.util.spec_from_file_location("zeus_calibration_runner", ROOT / "scripts/energyops-run-fixed-load.py")
        runner = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(runner)
        status = runner.run_live([str(binary), "fixed-load-live", "-input", str(path),
                                  "-output", str(folder), "-execute"],
                                 folder.with_name(folder.name + ".cli-result.json"), folder.with_name(folder.name + ".progress.jsonl"))
        if status:
            raise RuntimeError("calibration failed; evidence retained and no later runs started: " + str(folder))
        results.append({**item, "measurement": evidence(folder)})
        write(plan_path.parent / f"completed-{len(results):02d}.json", results)
    profiles = []
    for qps in plan["cells"]:
        matches = [r for r in results if r["qpsMax"] == qps]
        profiles.append({"qpsMax": qps, "trace": power.read_ref(matches[0]["config"])["formalTrace"],
                         "runs": [r["measurement"] for r in matches]})
    first = power.read_ref(results[0]["measurement"])
    profile = {k: first[k] for k in ("replicas", "targetUID", "runtimeImage", "manifestSHA256",
               "workloadSHA256", "gpuClass", "engineTemplateSHA256", "protocolSHA256", "sloSHA256")}
    profile.update(version=power.VERSION, zeusVersion=power.ZEUS_VERSION, independent=True,
                   selectionTraceSHA256=profiles[0]["trace"]["sha256"],
                   referenceWatts=max(plan["watts"]), cells=profiles)
    write(plan_path.parent / "measurements.json", profile)
    print(json.dumps({"phase": "calibration-complete", "profile": ref(plan_path.parent / "measurements.json"),
                      "formalEvaluation": "not-executed"}), flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", type=Path,
                   help="Dynamic live configuration holding the formal trace that calibration must not reuse")
    p.add_argument("--output", type=Path, help="New plan directory")
    p.add_argument("--replicas", type=int, help="Fixed replicas; defaults to the configuration")
    p.add_argument("--watts", type=int, nargs="+",
                   help="Power limits to measure; the highest must be the GPUs' current limit")
    p.add_argument("--qps", type=float, nargs="+",
                   help="Increasing total QPS cells; the last one must cover the formal peak")
    p.add_argument("--seconds", type=int, default=180, help="Measurement length per cell")
    p.add_argument("--seed", type=int, default=1042,
                   help="Seed of the requests at the first rate, one higher for each further rate. "
                        "It must not be the seed of the evaluation (default: %(default)s)")
    p.add_argument("--execute-plan", type=Path, help="plan.json from a finished preparation")
    p.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    p.add_argument("--execute", action="store_true", help="Authorize real load and power writes")
    p.add_argument("--resume", action="store_true", help="Reuse only completed qualified runs; never overwrite failed evidence")
    a = p.parse_args()
    if a.execute_plan:
        if not a.execute:
            p.error("--execute-plan requires explicit --execute")
        execute(a.execute_plan.resolve(), a.binary.resolve(), resume=a.resume)
    else:
        if a.execute or not a.config or not a.output or not a.watts or not a.qps:
            p.error("preparation requires --config, a new --output, --watts and --qps; "
                    "execution uses --execute-plan")
        config = json.loads(a.config.read_bytes())
        prepare(config, a.output.resolve(), a.replicas or config["request"]["initialReplicas"],
                a.watts, a.qps, a.seconds, a.seed)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError, subprocess.SubprocessError) as exc:
        print(reason(exc), file=sys.stderr)
        sys.exit(1)
