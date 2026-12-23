"""Fixed-length characterization using the existing protected experiment coordinator."""

import copy
import datetime as dt
import hashlib
import json
import math
from pathlib import Path

from energyops_aibrix import (
    cohort_evidence, digest, read_reference, serving_contract,
)
from energyops_dynamic_load import reference_window_seconds


def reference(path):
    path = Path(path).resolve()
    return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def profiling_records(config, records):
    point = config["profileCell"]
    plan = read_reference(point["plan"])
    cell = {key: point[key] for key in ("inputTokens", "outputTokens")}
    cell["qps"] = config["request"]["qps"]
    manifest = read_reference(config["manifest"])
    inference = manifest["inference"]
    if (config["group"] != "F" or config["request"]["initialReplicas"] != 1 or
            config["request"]["allowedReplicas"] != [1] or config["maxReplicas"] != 1 or
            plan["servingContract"] != serving_contract(config) or cell not in plan["cells"] or
            plan["secondsPerCell"] != config["request"]["taskSeconds"] or
            inference["api"] != "completions" or
            point["outputTokens"] < 2 or point["outputTokens"] > inference["maxTokens"] or
            point["inputTokens"] + point["outputTokens"] > inference["contextLength"]):
        raise ValueError("fixed-length profiling grant, serving contract or context differs")
    selected = [copy.deepcopy(r) for r in records if r["inputTokens"] == point["inputTokens"]]
    if not selected or any(not isinstance(r.get("prompt"), str) for r in selected):
        raise ValueError("no exact-length completions prompt in the frozen dataset")
    for row in selected:
        row.pop("expectedContains", None)
    return selected


def cell_config(config, plan_path, point, identity, driver):
    plan = read_reference(reference(plan_path))
    if plan["servingContract"] != serving_contract(config) or point not in plan["cells"]:
        raise ValueError("profiling plan or point differs from the experiment")
    value = copy.deepcopy(config)
    for key in ("aibrix", "nativeKeda", "nativeGPU", "nativeKV", "nativePower", "formalTrace"):
        value.pop(key, None)
    value.update(group="F", comparisonID=identity, maxReplicas=1, driver=str(driver))
    value["request"].update(
        runID=identity + "-F", traceID="", observation={}, initialReplicas=1,
        allowedReplicas=[1], qps=point["qps"], taskSeconds=plan["secondsPerCell"],
        windowSeconds=plan["secondsPerCell"])
    value["protocol"]["measurement"] = plan["secondsPerCell"] * 1_000_000_000
    value["dynamic"] = {
        "arrivalMode": "paced", "scaleUpLookahead": 80_000_000_000,
        "observationWindow": 20_000_000_000,
        "referenceWindowSeconds": reference_window_seconds(config),
        "qpsStages": [{"name": "profile", "durationSeconds": plan["secondsPerCell"],
                       "startQps": point["qps"], "endQps": point["qps"]}]}
    value["profileCell"] = {
        "plan": reference(plan_path), "inputTokens": point["inputTokens"],
        "outputTokens": point["outputTokens"]}
    return value


def parse_time(value):
    import re
    value = re.sub(r"\.(\d+)(?=Z|[+-]\d\d:\d\d$)",
                   lambda m: "." + (m[1] + "000000")[:6], value)
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def export_cell(config, plan, point, output, write_json):
    output = Path(output)
    summary = json.loads((output / "summary.json").read_bytes())
    if summary.get("chainPass") is not True or summary.get("cleanupComplete") is not True:
        raise ValueError("profiling run lacks successful execution and cleanup evidence")
    boundary = json.loads((output / "formal-boundary.json").read_bytes())
    start, stop = parse_time(boundary["t0"]), parse_time(boundary["stopAt"])
    records = [json.loads(line) for line in (output / "requests.jsonl").read_text().split("\n") if line]
    formal = [json.loads(line) for line in
              (output / "formal-trace-index.jsonl").read_text().split("\n") if line]
    schedule = {row["requestID"]: row["atSeconds"] for row in formal}
    records = [{**row, "scheduledAtSeconds": schedule[row["requestID"]]}
               for row in records if row["requestID"] in schedule]
    queues = []
    for line in (output / "profile-queues.jsonl").read_text().split("\n"):
        if not line:
            continue
        row = json.loads(line)
        at = (parse_time(row["at"]) - start).total_seconds()
        queues.append({"atSeconds": at, "waiting": row["waiting"], "replicas": row["replicas"]})
    duration = (stop - start).total_seconds()
    before = [q for q in queues if q["atSeconds"] < 0]
    after = [q for q in queues if q["atSeconds"] > duration]
    queues = before[-1:] + [q for q in queues if 0 <= q["atSeconds"] <= duration] + after[:1]
    preflight = json.loads((output / "preflight.json").read_bytes())
    # Hardware fields are obtained by the same live driver that verified the run.
    hardware = json.loads((output / "profile-hardware.json").read_bytes())
    evidence = output / "profile-evidence"
    evidence.mkdir(exist_ok=False)
    write_json(evidence / "requests.json", records)
    write_json(evidence / "queues.json", queues)
    sample = {
        "version": "energyops-aibrix-profile-cell-v1", "planSHA256": digest(plan),
        "replicas": 1, "servingContract": serving_contract(config), **point,
        "deploymentTemplateSHA256": digest(preflight["deploymentTemplate"]),
        "hardwareClass": hardware, "requests": reference(evidence / "requests.json"),
        "queueSamples": reference(evidence / "queues.json"),
        "measurementSeconds": plan["secondsPerCell"],
        "windowStartedAt": start.isoformat(), "windowEndedAt": stop.isoformat(),
        "expectedRequests": math.ceil(point["qps"] * plan["secondsPerCell"] - .5),
        "pendingRequests": boundary["formalRequests"] - len(records),
        "queuesStable": True, "cleanupComplete": True,
        "protocol": "exact-frozen-prompts-ignore-eos-characterization-v1",
        "executionEvidence": reference(output / "summary.json"),
        "exporter": reference(__file__),
    }
    sample["queuesStable"] = cohort_evidence(plan, sample, point, records)
    write_json(output / "profile-cell.json", sample)
    return reference(output / "profile-cell.json")
