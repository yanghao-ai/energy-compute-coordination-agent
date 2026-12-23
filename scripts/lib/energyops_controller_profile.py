#!/usr/bin/env python3
"""Replay a sealed capacity run and export a reference without live authorization."""
import argparse
import hashlib
import json
from pathlib import Path
import sys

from energyops_bench import experiment, workload


def export_profile(directory, output):
    directory = Path(directory).resolve()
    profile = experiment.analyze(directory)
    experiment.require(profile["version"] == "energyops-capacity-profile-v1",
                       "controller export requires an adaptive capacity run")
    planned = json.loads((directory / "plan.json").read_bytes())
    config = planned["config"]
    energy = profile["energyCalibration"]
    sums = json.loads((directory / "checksums.json").read_bytes())

    def ref(name):
        path = directory / name
        experiment.require(path.is_file() and not path.is_symlink(), "regular evidence file required: " + name)
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
        experiment.require(name == "checksums.json" or sums.get(name) == sha,
                           "export source checksum mismatch: " + name)
        return {"id": str(path), "sha256": sha}

    layouts, capacities, brackets, cells = [], {}, [], []
    pool, counts, scope = set(), set(), None
    main, boundary = ref("profile.json"), ref("energy-profile.json")
    for history, calibration in zip(profile["layouts"], energy["layouts"]):
        layout = history["layout"]
        gpu = sorted(layout["gpuUUIDs"])
        energy_scope = layout["energyScope"]
        experiment.require(energy_scope in ("resident-active-fixed-pool", "layout-gpus")
                           and (scope is None or scope == energy_scope),
                           "controller layouts must use one consistent supported energy scope")
        experiment.require(gpu and len(set(gpu)) == len(gpu),
                           "layout requires distinct GPU UUIDs")
        if energy_scope == "resident-active-fixed-pool":
            experiment.require(not pool or pool == set(gpu),
                               "fixed-pool layouts must share one common fixed GPU pool")
        else:
            experiment.require(len(gpu) == layout["replicas"],
                               "layout-gpus requires one exclusive GPU per replica")
        experiment.require(layout["replicas"] not in counts, "multiple layouts for the same replica count")
        scope = energy_scope
        pool.update(gpu)
        counts.add(layout["replicas"])
        normalized = {key: layout[key] for key in
                      ("name", "replicas", "deploymentIdentity", "energyScope", "gpuUUIDs")}
        normalized["gpuUUIDs"] = gpu
        normalized["endpoints"] = [{key: endpoint[key] for key in ("url", "identity")}
                                   for endpoint in layout["endpoints"]]
        layouts.append(normalized)
        capacity = history["capacity"]
        brackets.append({"layout": layout["name"], "replicas": layout["replicas"],
                         "status": capacity["status"],
                         "lowerQps": capacity["lowerConfirmedQPS"],
                         "upperQps": capacity["upperConfirmedRejectedQPS"]})
        if (capacity["status"] in ("bracket-confirmed", "inconclusive")
                and capacity["lowerConfirmedQPS"] is not None):
            capacities[str(layout["replicas"])] = capacity["lowerConfirmedQPS"]
        trials = history.get("calibrationTrials", history["trials"])
        experiment.require(len(trials) == len(calibration["points"]),
                           "energy and capacity point coverage differs")
        for trial, point in zip(trials, calibration["points"]):
            repeats = []
            for observation in point["observations"]:
                source = ref(observation["id"] + ".json")
                raw = json.loads(Path(source["id"]).read_bytes())
                repeat = {
                    "id": observation["id"], "source": source,
                    "status": observation["status"], "servicePass": observation["servicePass"],
                    "capacityPass": observation["capacityPass"], "energyValid": observation["energyValid"],
                    "energyJ": observation["energyJ"], "accountingSeconds": observation["accountingSeconds"],
                    "outputTokens": observation["outputTokens"], "traceSHA256": observation["traceSHA256"],
                    "tokenUsageComplete": raw.get("stats", {}).get("tokenUsageComplete", False),
                    "errors": observation["errors"], "energyIssues": observation["energyIssues"]}
                if observation["traceSHA256"] is not None:
                    repeat["trace"] = ref(observation["id"] + "-trace.json")
                    experiment.require(repeat["trace"]["sha256"] == observation["traceSHA256"],
                                       "trace content differs from its canonical digest")
                repeats.append(repeat)
            usable = point["calibrationValid"]
            status = "pass" if usable else point["capacityStatus"]
            if not usable and status == "pass":
                status = "invalid"
            cell = {
                "qps": point["qps"], "activeReplicas": layout["replicas"], "status": status,
                "measurementValid": usable,
                "servicePass": bool(repeats) and all(r["servicePass"] for r in repeats),
                "noAccumulationObserved": bool(repeats) and all(r["capacityPass"] for r in repeats),
                "profile": main, "source": boundary,
                "benchmarkLayout": layout["name"], "benchmarkCapacityStatus": point["capacityStatus"],
                "invalidReasons": point["invalidReasons"], "repeats": repeats}
            if usable:
                joules = point["energyJ"]
                cell["windows"] = [{
                    "seconds": point["measurementSeconds"], "accountingSeconds": point["accountingSeconds"],
                    "energy": {"joules": joules, "conditionalLowerJ": joules, "conditionalUpperJ": joules,
                               "averageWatts": joules / point["accountingSeconds"]},
                    "outputTokens": point["outputTokens"],
                    "joulesPerOutputToken": point["joulesPerOutputToken"]}]
            cells.append(cell)
    experiment.require(capacities, "no confirmed passing lower bound available for admission")
    identity = {"model": config["model"], "engine": planned["boundaries"]["engine"],
                "task": config["workload"]["task"], "request": config["workload"],
                "tokenizer": planned["manifest"]["tokenizer"], "manifest": planned["manifest"],
                "slo": config["slo"], "protocol": config["protocol"]}
    result = {
        "version": "energyops-fixed-load-reference-v3",
        "inputs": {"main": main, "boundary": boundary,
                   "maxSupportedQps": config["capacitySearch"]["maxQPS"]},
        "scope": scope, "residentReplicas": max(counts), "gpuUUIDs": sorted(pool),
        "workloadDigest": "sha256:" + planned["workloadDigest"],
        "identityCoverage": "frozen-model-engine-task-tokenizer-request; declared endpoints/GPU pool; live binding required",
        "repeatsPerCell": config["protocol"]["repeats"], "eligibleForAutomaticScaling": False,
        "capacityReferences": capacities,
        "cells": sorted(cells, key=lambda cell: (cell["qps"], cell["activeReplicas"])),
        "benchmark": {
            "runDirectory": str(directory), "plan": ref("plan.json"), "checksums": ref("checksums.json"),
            "evidence": [ref(name) for name in sorted(set(sums) | {"checksums.json"})],
            "identity": identity, "layouts": layouts, "brackets": brackets,
            "capacityPolicy": "confirmed-passing-lower-exact-point-v1",
            "measurementSeconds": config["protocol"]["measurementSeconds"],
            "includesIdleDrain": True, "excludesWarmup": True,
            "aggregation": "ratio-of-sums-across-prescribed-repeats",
            "energyBounds": "measured-point-only; no confidence or transition bounds"},
        "limitations": [
            "Export replayed raw measurements offline; SHA256 is integrity, not authenticity or authorization.",
            "Each repeat has its own formal window and full idle-drain energy envelope.",
            "Energy/token totals aggregate repeats; accountingSeconds is their sum, not a task duration.",
            "Only confirmed passing lower bounds from confirmed or inconclusive brackets authorize capacity coverage; exact-QPS qualified measurements are also required.",
            "Bracket status and rejected upper bounds remain unchanged; capacity coverage is not a precise maximum or a guarantee for every smaller QPS.",
            "Missing same-QPS candidates remain missing; no interpolation or additional measurements.",
            "Each layout retains its measured GPU scope; top-level GPU UUIDs are the inventory union, not the energy accounting scope.",
            "Deployment identities are declared; live use requires independent deployment binding and authorization."],
        "digest": ""}
    experiment.write_json(output, result)
    return {"output": str(Path(output).resolve()), "sha256": hashlib.sha256(Path(output).read_bytes()).hexdigest(),
            "cells": len(cells), "offlineOnly": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True, help="sealed capacity-run directory; sources must match")
    parser.add_argument("--output", required=True, help="new unsealed reference export; never overwrites")
    args = parser.parse_args()
    print(json.dumps(export_profile(args.input, args.output), ensure_ascii=False, allow_nan=False))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
