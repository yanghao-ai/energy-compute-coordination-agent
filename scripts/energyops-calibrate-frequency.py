#!/usr/bin/env python3
"""Independent paired fixed-replica SM-frequency screening; never a formal Z power profile."""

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
from pathlib import Path
import signal
import subprocess
import sys
import time
import uuid

import energyops_sm_clocks as clocks
import energyops_zeus_power as power
from energyops_priority_deployment import Kubernetes, atomic
from energyops_runtime import reason

ROOT = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), ROOT / "scripts" / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def prepare(config, output, replicas, qps_values, frequencies, seconds, seed, confirmed,
            power_watts, short_budget_seconds=0):
    if short_budget_seconds and (short_budget_seconds != 120 or not 30 <= seconds <= 60):
        raise ValueError("short SM screening requires an explicit 120s budget and 30-60s formal duration")
    if (confirmed is not True or replicas < 1 or type(power_watts) is not int or power_watts < 1 or
            seconds < (30 if short_budget_seconds else 60) or
            frequencies[0:1] != [0] or len(frequencies) < 2 or
            len(set(frequencies)) != len(frequencies) or any(f < 0 for f in frequencies) or
            not qps_values or qps_values != sorted(set(qps_values)) or
            any(not power.number(q) for q in qps_values)):
        raise ValueError("explicit original-auto consent and an auto-first paired matrix are required")
    if config.get("seed") in range(seed, seed + len(qps_values)):
        raise ValueError(f"seed {config['seed']} belongs to the evaluation; choose another --seed")
    tool = load("energyops-calibrate-zeus")
    power.raw_ref(config["formalTrace"])
    manifest = power.read_ref(config["manifest"])
    dataset_path = Path(config["manifest"]["id"]).parent / manifest["dataset"]["file"]
    if tool.ref(dataset_path)["sha256"] != manifest["dataset"]["sha256"]:
        raise ValueError("dataset checksum changed")
    dataset = [json.loads(line) for line in dataset_path.read_bytes().split(b"\n") if line.strip()]
    output.mkdir(mode=0o700, exist_ok=False)
    rows = []
    for index, qps in enumerate(qps_values):
        trace = tool.trace_file(output / f"qps-{qps:g}-trace.jsonl", dataset, qps, seconds,
                                seed + index, manifest["inference"]["maxTokens"],
                                config["allowQuestionReuse"])
        for mhz in frequencies:
            mode = "auto" if mhz == 0 else f"sm{mhz}"
            c = copy.deepcopy(config)
            for key in ("zeusPower", "zeusCalibration", "nativeKeda", "nativeGPU",
                        "nativeKV", "nativePower", "aibrix", "profileCell", "priority"):
                c.pop(key, None)
            c.update(group="Z", comparisonID=output.name, formalTrace=trace,
                     maxReplicas=max(replicas, c["maxReplicas"]),
                     driver=str(ROOT / "scripts/energyops-fixed-load.py"),
                     lifecycleScript=tool.ref(ROOT / "scripts/energyops-vllm-lifecycle.py"),
                     seed=seed + index, executionEnabled=False, referenceExperiment=True)
            c["request"].update(initialReplicas=replicas, allowedReplicas=[replicas], qps=qps,
                                taskSeconds=seconds, windowSeconds=seconds,
                                runID=f"{output.name}-q{qps:g}-{mode}", traceID="", observation={})
            c["protocol"]["measurement"] = seconds * 1_000_000_000
            c["dynamic"].update(qpsStages=tool.stages(qps, seconds), arrivalMode="poisson")
            sm = clocks.validate({"mode": "auto" if mhz == 0 else "locked", "mhz": mhz,
                                  "originalAutoConfirmed": confirmed, "restoreMode": "auto",
                                  "sampleSeconds": 5})
            c["zeusCalibration"] = {
                "sourceContract": "zeus-independent-calibration-v1",
                "powerWatts": power_watts, "referenceWatts": power_watts, "qpsMax": qps,
                "durationSeconds": seconds, "evaluationTrace": config["formalTrace"],
                "workloadSHA256": c["request"]["workloadDigest"].removeprefix("sha256:"),
                "recoveryProbe": False, "smClocks": sm}
            if short_budget_seconds:
                c["zeusCalibration"]["shortRunBudgetSeconds"] = short_budget_seconds
                c["request"].update(drainSeconds=10, actionTimeout=10_000_000_000)
                for key, value in {
                        "preparationTimeout": 45, "readyTimeout": 10, "warmupTimeout": 10,
                        "steadyWindow": 10, "requestTimeout": 10, "drain": 10,
                        "resultTimeout": 10}.items():
                    c["protocol"][key] = value * 1_000_000_000
                c["protocol"].update(warmupRequests=2, warmupConcurrency=2, queueBlocks=2)
                c["slo"].update(window=10_000_000_000, step=5_000_000_000, minRequests=50)
                power.calibration_min_duration(c)
            path = output / f"qps-{qps:g}-{mode}.pending.json"
            tool.write(path, c)
            rows.append({"qps": qps, "mhz": mhz, "config": tool.ref(path),
                         "output": str(output / f"qps-{qps:g}-{mode}")})
    tool.write(output / "plan.json", {
        "version": "energyops-sm-frequency-screening-plan-v1", "replicas": replicas,
        "qps": qps_values, "frequenciesMHz": frequencies, "seconds": seconds,
        "originalAutoConfirmed": confirmed, "runs": rows,
        "scope": "screening-only; no capacity confirmation or online controller activation"})


def evidence(folder):
    tool = load("energyops-calibrate-zeus")
    measurement = tool.evidence(folder)
    base = power.read_ref(measurement)
    config = json.loads((folder / "input.json").read_bytes())
    state = json.loads((folder / "zeus-power/state.json").read_bytes())["smClocks"]
    sm = clocks.validate(config["zeusCalibration"]["smClocks"])
    if (state["config"] != sm or not state.get("armed") or state.get("restored") is not True or
            set(state["writeIntents"]) != set(state["resetAcknowledged"])):
        raise ValueError("SM-clock restoration or arming evidence incomplete")
    samples = [json.loads(line) for line in (folder / "zeus-power/sm-clocks.jsonl").read_bytes().split(b"\n")
               if line.strip()]
    energy = power.read_ref(base["energy"])
    start, stop = power.instant(energy["beginAt"]), power.instant(energy["endAt"])
    formal = [r for r in samples if start <= power.instant(r["at"]) <= stop]
    covered = set(base["gpuUUIDs"])
    if (len(formal) < 2 or any({g["uuid"] for g in r["gpus"]} != covered for r in formal) or
            any(r["mode"] != sm["mode"] or r["requestedMHz"] != sm["mhz"] for r in formal)):
        raise ValueError("SM frequency samples do not cover the formal GPU pool")
    times = [start, *(power.instant(r["at"]) for r in formal), stop]
    if any(b - a > 10 for a, b in zip(times, times[1:])):
        raise ValueError("SM frequency sampling gap exceeds 10s")
    distributions = {}
    for gpu in covered:
        active = [g["smMHz"] for r in formal for g in r["gpus"]
                  if g["uuid"] == gpu and g["gpuUtilPercent"] > 0]
        if not active or (sm["mode"] == "locked" and any(f != sm["mhz"] for f in active)):
            raise ValueError("requested SM frequency not achieved under load; retain unqualified evidence")
        distributions[gpu] = {"samples": len(active), "minMHz": min(active),
                              "maxMHz": max(active), "meanMHz": sum(active) / len(active)}
    tokens = json.loads((folder / "calibration-tokens.json").read_bytes())
    if (set(tokens["begin"]) != set(tokens["end"]) or
            len(tokens["begin"]) != base["replicas"] or
            any(tokens["end"][uid] < value for uid, value in tokens["begin"].items()) or
            not power.number(tokens["serverOutputTokens"]) or
            sum(tokens["end"][uid] - value for uid, value in tokens["begin"].items()) !=
            tokens["serverOutputTokens"]):
        raise ValueError("formal-only server token counters are invalid")
    result = {**base, "version": "energyops-sm-frequency-screening-run-v1",
              "smClocks": sm, "underLoadClocks": distributions,
              "frequencySamples": tool.ref(folder / "zeus-power/sm-clocks.jsonl"),
              "frequencyRestoration": state["restorationVerification"],
              "powerMeasurement": measurement, "confirmedCapacity": False,
              "energyScope": "independent-fixed-target-pool; formal-boundary-through-complete-drain",
              "serverOutputTokens": tokens["serverOutputTokens"],
              "tokenCounters": tool.ref(folder / "calibration-tokens.json"),
              "joulesPerOutputToken": base["energyJ"] / tokens["serverOutputTokens"]}
    path = folder / "independent-frequency-measurement.json"
    tool.write(path, result)
    return tool.ref(path)


def restore_replicas(config, before, output, timeout=900):
    live_config = copy.deepcopy(config)
    client = Kubernetes(live_config)
    target = config["request"]["target"]["name"]
    allowed = copy.deepcopy(before["spec"])
    allowed["replicas"] = config["request"]["initialReplicas"]
    deployment = client.get("deployment", target)
    if deployment["metadata"]["uid"] != before["metadata"]["uid"] or deployment["spec"] not in (
            before["spec"], allowed):
        raise ValueError("foreign Deployment UID/spec; refusing restoration")
    live_config["request"]["initialReplicas"] = max(
        deployment["spec"]["replicas"], before["spec"]["replicas"])
    client.guard(deployment, False)
    owner = "frequency-restore/" + uuid.uuid4().hex
    lease = client.get("lease", config["leaseName"])
    if lease["spec"].get("holderIdentity"):
        raise ValueError("experiment Lease remains held; restoration not authorized")
    journal = output / "replica-restoration.json"
    output.mkdir(mode=0o700, exist_ok=False)
    def update_lease(action):
        value = client.get("lease", config["leaseName"])
        expected = "" if action == "acquire" else owner
        if value["spec"].get("holderIdentity", "") != expected:
            raise ValueError("restoration Lease changed")
        client.patch("lease", config["leaseName"], [
            {"op": "test", "path": "/metadata/resourceVersion", "value": value["metadata"]["resourceVersion"]},
            {"op": "test", "path": "/spec", "value": value["spec"]},
            {"op": "add", "path": "/spec/holderIdentity", "value": "" if action == "release" else owner},
            {"op": "add", "path": "/spec/leaseDurationSeconds", "value": 60},
            {"op": "add", "path": "/spec/renewTime", "value": dt.datetime.now(dt.timezone.utc).isoformat()}])
    atomic(journal, {"phase": "lease-intent", "owner": owner, "before": before["spec"]}, exclusive=True)
    update_lease("acquire")
    deployment = client.get("deployment", target)
    if deployment["metadata"]["uid"] != before["metadata"]["uid"] or deployment["spec"] not in (
            before["spec"], allowed):
        raise ValueError("Deployment changed after acquiring restoration Lease")
    if deployment["spec"] != before["spec"]:
        client.guard(deployment, False)
        atomic(journal, {"phase": "replica-write-intent", "owner": owner, "before": before["spec"]})
        client.patch("deployment", target, [
            {"op": "test", "path": "/metadata/uid", "value": before["metadata"]["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": deployment["metadata"]["resourceVersion"]},
            {"op": "test", "path": "/spec", "value": deployment["spec"]},
            {"op": "replace", "path": "/spec/replicas", "value": before["spec"]["replicas"]}])
    original_config = copy.deepcopy(live_config)
    original_config["request"]["initialReplicas"] = before["spec"]["replicas"]
    original_client = Kubernetes(original_config)
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        update_lease("renew")
        deployment = client.get("deployment", target)
        if deployment["metadata"]["uid"] != before["metadata"]["uid"] or deployment["spec"] != before["spec"]:
            raise ValueError("foreign spec change during replica restoration; Lease retained")
        client.guard(deployment, False)
        if original_client.ready(deployment):
            original_client.guard(deployment, True)
            update_lease("release")
            if client.get("lease", config["leaseName"])["spec"].get("holderIdentity"):
                raise ValueError("restoration Lease release verification failed")
            atomic(journal, {"phase": "restored", "originalSpecRestored": True,
                             "originalReadyReplicas": before["spec"]["replicas"],
                             "leaseEmpty": True, "exitOwnerAbsent": True})
            return
        time.sleep(3)
    raise TimeoutError("original replicas not Ready; restoration Lease retained")


def execute(plan_path, binary):
    plan = json.loads(plan_path.read_bytes())
    if plan["version"] != "energyops-sm-frequency-screening-plan-v1" or not plan["originalAutoConfirmed"]:
        raise ValueError("unsupported or unauthorized frequency plan")
    tool = load("energyops-calibrate-zeus")
    runner = load("energyops-run-fixed-load")
    results = []
    before = None
    for row in plan["runs"]:
        config = power.read_ref(row["config"])
        folder = Path(row["output"])
        if folder.exists():
            raise ValueError("frequency evidence exists; no automatic resume or retry")
        check_config = copy.deepcopy(config)
        client = Kubernetes(check_config)
        current = client.get("deployment", config["request"]["target"]["name"])
        check_config["request"]["initialReplicas"] = current["spec"]["replicas"]
        client.guard(current, True)
        client.ensure_lease()
        if client.get("lease", config["leaseName"])["spec"].get("holderIdentity"):
            raise ValueError("target Lease is busy")
        if before is None:
            before = current
            tool.write(plan_path.parent / "deployment.before.json", before)
        if current["metadata"]["uid"] != before["metadata"]["uid"] or current["spec"] != before["spec"]:
            raise ValueError("original Deployment was not restored between cells")
        config["executionEnabled"] = True
        config["validUntil"] = tool.grant_end(config)
        path = folder.with_name(folder.name + ".input.json")
        tool.write(path, config)
        print(json.dumps({"phase": "frequency-cell-start", **row}), flush=True)
        status = 1
        try:
            subprocess.run([str(binary), "fixed-load-live", "-input", str(path)], check=True)
            status = runner.run_live([str(binary), "fixed-load-live", "-input", str(path),
                                      "-output", str(folder), "-execute"],
                                     folder.with_name(folder.name + ".cli-result.json"), folder.with_name(folder.name + ".progress.jsonl"))
            if status:
                raise RuntimeError("frequency cell failed; no later cells or retries: " + str(folder))
            results.append({**row, "measurement": evidence(folder)})
        finally:
            restore_replicas(config, before, folder.parent / (folder.name + "-restoration"),
                             timeout=max(900, config["protocol"]["readyTimeout"] / 1_000_000_000))
        tool.write(plan_path.parent / f"completed-{len(results):02d}.json", results)
        print(json.dumps({"phase": "frequency-cell-complete", "qps": row["qps"], "mhz": row["mhz"],
                          "measurement": power.read_ref(results[-1]["measurement"])}), flush=True)
    tool.write(plan_path.parent / "frequency-screening-results.json", {
        "version": "energyops-sm-frequency-screening-results-v1", "runs": results,
        "confirmedCapacity": False, "onlineControllerActivated": False})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path,
                        help="Dynamic live configuration holding the formal trace that screening must not reuse")
    parser.add_argument("--output", type=Path, help="New plan directory")
    parser.add_argument("--replicas", type=int, help="Fixed replicas; defaults to the configuration")
    parser.add_argument("--qps", type=float, nargs="+", help="Increasing total QPS values to measure")
    parser.add_argument("--frequencies", type=int, nargs="+",
                        help="SM clocks in MHz, starting with 0 for the automatic reference")
    parser.add_argument("--power-watts", type=int,
                        help="Current power limit of the target GPUs; it stays unchanged")
    parser.add_argument("--seconds", type=int, default=180, help="Measurement length per cell")
    parser.add_argument("--seed", type=int, default=2042,
                        help="Seed of the requests at the first rate, one higher for each further rate. "
                             "It must not be the seed of the evaluation (default: %(default)s)")
    parser.add_argument("--confirm-original-sm-auto", action="store_true",
                        help="Confirm that no SM clock lock is active now; recovery resets clocks to automatic")
    parser.add_argument("--short-run-budget-seconds", type=int, default=0,
                        help="Opt into a 120s short screening budget; requires --seconds 30-45")
    parser.add_argument("--execute-plan", type=Path, help="plan.json from a finished preparation")
    parser.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    parser.add_argument("--execute", action="store_true", help="Authorize real load and clock writes")
    args = parser.parse_args()
    if args.execute_plan:
        if not args.execute:
            parser.error("--execute-plan requires explicit --execute")
        def interrupt(signum, frame):
            raise KeyboardInterrupt("frequency screening interrupted")
        signal.signal(signal.SIGTERM, interrupt)
        execute(args.execute_plan.resolve(), args.binary.resolve())
    else:
        if (args.execute or not args.config or not args.output or not args.qps or
                not args.frequencies or not args.power_watts):
            parser.error("preparation requires --config, a new --output, --qps, --frequencies "
                         "and --power-watts")
        config = json.loads(args.config.read_bytes())
        prepare(config, args.output.resolve(), args.replicas or config["request"]["initialReplicas"],
                args.qps, args.frequencies, args.seconds, args.seed, args.confirm_original_sm_auto,
                args.power_watts, args.short_run_budget_seconds)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError, subprocess.SubprocessError) as exc:
        print(reason(exc), file=sys.stderr)
        sys.exit(1)
