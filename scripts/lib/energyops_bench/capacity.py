"""Bounded coarse-to-fine capacity search with repeated, evidence-bound trials."""
import asyncio
from decimal import Decimal, ROUND_FLOOR
import hashlib
import json
import math
from pathlib import Path
import random
import time

from . import matrix, workload


def validate(search, protocol, layout_count, layouts=None):
    from .experiment import finite, require
    fields = {"minQPS", "maxQPS", "coarseStepQPS", "resolutionQPS", "maxTrialsPerLayout", "budgetSeconds"}
    require(isinstance(search, dict) and fields <= set(search)
            and not set(search) - fields - {"strategy", "verifyAdjacent", "expandBeyondPrediction",
                                           "expansionStepQPS", "exploreAroundPrediction", "reuseFrom"},
            "explicit capacitySearch bounds and budget required")
    require(all(finite(search[k]) and search[k] > 0 for k in fields), "search bounds must be positive and finite")
    strategy = search.get("strategy", "independent")
    require(strategy in ("independent", "single-replica-scaled") and
            type(search.get("verifyAdjacent", False)) is bool and
            type(search.get("expandBeyondPrediction", False)) is bool and
            type(search.get("exploreAroundPrediction", False)) is bool,
            "invalid search strategy, expansion or adjacency policy")
    expansion_step = search.get("expansionStepQPS", 1)
    require(finite(expansion_step) and expansion_step > 0, "expansionStepQPS must be positive and finite")
    require(not search.get("expandBeyondPrediction", False) or strategy == "single-replica-scaled",
            "prediction expansion requires single-replica-scaled search")
    require(not search.get("exploreAroundPrediction", False) or
            (strategy == "single-replica-scaled" and search.get("expandBeyondPrediction", False)),
            "exploreAroundPrediction requires single-replica-scaled search and expandBeyondPrediction")
    if "reuseFrom" in search:
        require(isinstance(search["reuseFrom"], str) and Path(search["reuseFrom"]).is_absolute()
                and search.get("exploreAroundPrediction", False),
                "reuseFrom requires an absolute sealed-run path and exploreAroundPrediction")
    if search.get("expandBeyondPrediction", False):
        require(expansion_step >= math.ulp(search["maxQPS"]), "expansion step is below representable QPS precision")
    if strategy == "single-replica-scaled":
        require(layouts is not None and 1 in {l["replicas"] for l in layouts}
                and len({l["replicas"] for l in layouts}) == len(layouts),
                "single-replica-scaled search requires one unique layout per count, including one replica")
    require(not search.get("verifyAdjacent", False) or strategy == "single-replica-scaled",
            "adjacent verification requires single-replica-scaled search")
    require(search["maxQPS"] > search["minQPS"] and search["coarseStepQPS"] >= search["resolutionQPS"]
            and type(search["maxTrialsPerLayout"]) is int, "invalid search interval, precision or trial limit")
    require(protocol["measurementSeconds"] >= 60 and protocol["repeats"] >= 2,
            "capacity search requires at least 60 seconds and two confirmation repeats")
    require(search["budgetSeconds"] >= protocol["measurementSeconds"] + protocol["drainSeconds"],
            "search total budget cannot cover even one measurement/drain")
    extra = 2 * max(0, layout_count - 1) if search.get("verifyAdjacent", False) else 0
    require((layout_count * search["maxTrialsPerLayout"] + extra) * protocol["repeats"] <= protocol["maxCells"],
            "search worst-case repeat count exceeds maxCells")
    request_count = search["maxQPS"] * protocol["measurementSeconds"]
    require(finite(request_count) and request_count <= protocol["maxRequestsPerCell"],
            "search maximum expected request count exceeds maxRequestsPerCell")
    # Float request rates must still distinguish neighboring precision points.
    require(search["resolutionQPS"] >= math.ulp(search["maxQPS"]),
            "search resolution is below representable request-rate precision")


class CapacitySearch:
    def __init__(self, bounds):
        self.bounds = bounds
        self.minimum = Decimal(str(bounds["minQPS"]))
        self.maximum = Decimal(str(bounds["maxQPS"]))
        self.step = Decimal(str(bounds["coarseStepQPS"]))
        self.resolution = Decimal(str(bounds["resolutionQPS"]))
        self.prediction_maximum = (Decimal(str(bounds["predictionMaxQPS"]))
                                   if "predictionMaxQPS" in bounds else None)
        self.expansion_step = Decimal(str(bounds.get("expansionStepQPS", 1)))
        self.starting_qps = Decimal(str(bounds["startingQPS"])) if "startingQPS" in bounds else None
        self.lower = self.upper = None
        self.trials = []
        self.reason = None

    def next(self):
        if self.reason:
            return None
        if len(self.trials) >= self.bounds["maxTrialsPerLayout"]:
            self.reason = "trial-budget-exhausted"
            return None
        if self.starting_qps is not None:
            return self.next_guided()
        if not self.trials:
            candidate, phase = self.minimum, "coarse"
        elif self.upper is None:
            if self.prediction_maximum is not None:
                if self.lower < self.prediction_maximum:
                    candidate, phase = self.prediction_maximum, "coarse"
                else:
                    candidate, phase = min(self.maximum, self.lower + self.expansion_step), "expand"
            else:
                candidate, phase = min(self.maximum, self.lower + self.step), "coarse"
        else:
            width = self.upper - self.lower
            if width <= self.resolution:
                self.reason = "bracket-confirmed"
                return None
            steps = (width / 2 / self.resolution).to_integral_value(rounding=ROUND_FLOOR)
            candidate, phase = self.lower + max(Decimal(1), steps) * self.resolution, "refine"
        return {"index": len(self.trials), "qps": float(candidate), "phase": phase}

    def next_guided(self):
        if not self.trials:
            return {"index": 0, "qps": float(self.starting_qps), "phase": "coarse"}
        tried = {Decimal(str(t["qps"])) for t in self.trials}
        offsets = range(1, len(self.trials) + 2)
        if self.lower is not None and self.upper is not None:
            candidates = (self.lower + i * self.resolution for i in offsets)
            phase = "refine"
        elif self.lower is not None:
            candidates = (min(self.maximum, self.lower + i * self.resolution) for i in offsets)
            phase = "expand"
        elif self.upper is not None:
            candidates = (max(self.minimum, self.upper - i * self.resolution) for i in offsets)
            phase = "descend"
        else:
            candidates = (q for i in offsets for q in (
                max(self.minimum, self.starting_qps - i * self.resolution),
                min(self.maximum, self.starting_qps + i * self.resolution)))
            phase = "explore"
        for candidate in candidates:
            if (self.minimum <= candidate <= self.maximum and candidate not in tried
                    and (self.lower is None or candidate > self.lower)
                    and (self.upper is None or candidate < self.upper)):
                return {"index": len(self.trials), "qps": float(candidate), "phase": phase}
        # Uncertain points remain holes, never inferred passing or rejected bounds.
        self.reason = "inconclusive"
        return None

    def record(self, trial, status):
        from .experiment import require
        require(self.next() == trial, "capacity trial differs from bounded search transition")
        require(status in ("pass", "rejected", "inconclusive", "invalid"), "invalid capacity trial classification")
        self.trials.append(dict(trial, status=status))
        qps = Decimal(str(trial["qps"]))
        if status == "pass":
            self.lower = max(self.lower, qps) if self.lower is not None else qps
            if qps == self.maximum and self.upper is None:
                self.reason = "search-ceiling-passed"
        elif status == "rejected":
            self.upper = min(self.upper, qps) if self.upper is not None else qps
            if self.lower is None and (self.starting_qps is None or qps == self.minimum):
                self.reason = "minimum-rejected"
        elif status == "invalid" or self.starting_qps is None:
            self.reason = status
        if self.lower is not None and self.upper is not None and self.upper - self.lower <= self.resolution:
            self.reason = "bracket-confirmed"

    def summary(self):
        self.next()
        return {"status": self.reason, "lowerConfirmedQPS": float(self.lower) if self.lower is not None else None,
                "upperConfirmedRejectedQPS": float(self.upper) if self.upper is not None else None,
                "intervalWidthQPS": float(self.upper - self.lower) if self.lower is not None and self.upper is not None else None,
                "resolutionQPS": float(self.resolution), "trialCount": len(self.trials),
                "claim": "finite repeated SLO/queue evidence; coarse-to-fine refinement assumes local monotonicity"}


def classify(statuses, repeats):
    if len(statuses) == repeats and all(s == "pass" for s in statuses):
        return "pass"
    if len(statuses) == repeats and all(s == "rejected" for s in statuses):
        return "rejected"
    return "invalid" if "invalid" in statuses else "inconclusive"


def trace_seed(config, qps, repeat):
    salt = hashlib.sha256(f"{qps:.17g}/{repeat}".encode()).hexdigest()
    return config["seed"] + int(salt[:8], 16)


def trace_for(config, records, qps, repeat):
    from .experiment import REQUEST
    w = dict(REQUEST, **config["workload"])
    seed = trace_seed(config, qps, repeat)
    trace = workload.schedule(records, qps, config["protocol"]["measurementSeconds"],
                              seed, w["maxTokens"], w["allowReuse"],
                              max_requests=config["protocol"]["maxRequestsPerCell"])
    for row in trace:
        row.update(temperature=w["temperature"], ignoreEos=w["ignoreEos"], minOutputTokens=w["minOutputTokens"])
    return trace


def verify_trace(config, identity, trace):
    from .experiment import require
    seed = trace_seed(config, identity["qps"], identity["repeat"])
    rng, at = random.Random(seed), 0.0
    w, protocol = config["workload"], config["protocol"]
    require(trace and len(trace) <= protocol["maxRequestsPerCell"], "invalid search request count")
    for index, row in enumerate(trace):
        at += rng.expovariate(identity["qps"])
        require(row["requestID"] == "request-%06d" % index and row["atSeconds"] == at
                and at < protocol["measurementSeconds"] and row["seed"] == seed,
                "search trace does not match the prescribed QPS/seed schedule")
        require(row["maxTokens"] == w["maxTokens"] and row["minOutputTokens"] == w["minOutputTokens"]
                and row["temperature"] == w["temperature"] and row["ignoreEos"] == w["ignoreEos"]
                and w["minInputTokens"] <= row["inputTokens"] <= w["maxInputTokens"]
                and row["inputTokens"] + row["maxTokens"] <= w["contextLength"]
                and ("messages" if w["api"] == "chat" else "prompt") in row,
                "search trace request policy mismatch")
    require(at + rng.expovariate(identity["qps"]) >= protocol["measurementSeconds"],
            "search trace omits scheduled arrivals")


def plan(config, records, manifest):
    from . import experiment
    validate(config["capacitySearch"], config["protocol"], len(config["layouts"]), config["layouts"])
    maximum_counts = [len(trace_for(config, records, config["capacitySearch"]["maxQPS"], repeat))
                      for repeat in range(config["protocol"]["repeats"])]
    result = {"version": "energyops-capacity-plan-v1", "config": config, "manifest": manifest,
              "boundaries": experiment.boundary_contract(config, records),
              "workloadDigest": workload.digest({"manifest": manifest, "request": config["workload"]}),
              "search": config["capacitySearch"], "maxQPSRequestCounts": maximum_counts,
              "executionEnabled": False, "deploymentWrites": False,
              "layoutOrder": [l["name"] for l in execution_layouts(config)],
              "schedule": "adaptive; seal each trace before any trial requests"}
    if "energyMatrix" in config:
        matrix.validate(config)
        result["energyMatrix"] = {
            "rowPolicy": "union-of-capacity-trials-and-additionalQPS",
            "additionalQPS": config["energyMatrix"].get("additionalQPS", []),
            "reuse": "qualified same-run same-layout same-QPS repeats",
            "budget": "shared capacitySearch.budgetSeconds and protocol.maxCells"}
    reused = load_reuse(config)
    if reused is not None:
        result["reuse"] = reused["provenance"]
    result["digest"] = workload.digest(result)
    return result


def cell_identity(layout, trial, repeat):
    stage = "a" if trial["phase"] == "adjacent" else "m" if trial["phase"] == "matrix" else "t"
    return {"id": f"{layout['name']}-{stage}{trial['index']}-r{repeat}", "layout": layout["name"],
            "replicas": layout["replicas"], "trial": trial["index"], "qps": trial["qps"],
            "phase": trial["phase"], "repeat": repeat}


def execution_layouts(config):
    if config["capacitySearch"].get("strategy") == "single-replica-scaled":
        return sorted(config["layouts"], key=lambda layout: layout["replicas"])
    return config["layouts"]


def layout_search(config, layout, baseline):
    bounds = dict(config["capacitySearch"])
    evidence = {"source": "user-bounds", "minQPS": bounds["minQPS"], "maxQPS": bounds["maxQPS"]}
    if bounds.get("strategy") != "single-replica-scaled" or layout["replicas"] == 1:
        return CapacitySearch(bounds), evidence
    evidence["source"] = "single-replica-multiple"
    if baseline is None or baseline["capacity"]["status"] != "bracket-confirmed":
        search = CapacitySearch(bounds)
        search.reason = "single-replica-unconfirmed"
        return search, evidence
    lower = Decimal(str(baseline["capacity"]["lowerConfirmedQPS"])) * layout["replicas"]
    upper = Decimal(str(baseline["capacity"]["upperConfirmedRejectedQPS"])) * layout["replicas"]
    evidence.update(baselineLayout=baseline["layout"]["name"],
                    baselineLowerQPS=baseline["capacity"]["lowerConfirmedQPS"],
                    baselineUpperQPS=baseline["capacity"]["upperConfirmedRejectedQPS"],
                    predictedMinQPS=float(lower), predictedMaxQPS=float(upper),
                    minQPS=float(max(lower, Decimal(str(bounds["minQPS"])))),
                    maxQPS=float(min(upper, Decimal(str(bounds["maxQPS"])))),
                    expansionAllowed=bounds.get("expandBeyondPrediction", False))
    if bounds.get("exploreAroundPrediction", False):
        starting = min(max(lower, Decimal(str(bounds["minQPS"]))), Decimal(str(bounds["maxQPS"])))
        evidence.update(minQPS=bounds["minQPS"], maxQPS=bounds["maxQPS"],
                        startingQPS=float(starting), exploreAroundPrediction=True,
                        explorationStepQPS=bounds["resolutionQPS"])
        bounds["startingQPS"] = float(starting)
        return CapacitySearch(bounds), evidence
    if evidence["minQPS"] > evidence["maxQPS"]:
        search = CapacitySearch(bounds)
        search.reason = "predicted-range-outside-user-bounds"
        return search, evidence
    bounds.update(minQPS=evidence["minQPS"], maxQPS=evidence["maxQPS"],
                  coarseStepQPS=max(bounds["resolutionQPS"], float(
                      Decimal(str(evidence["maxQPS"])) - Decimal(str(evidence["minQPS"])))))
    if evidence["expansionAllowed"]:
        evidence.update(expansionMaxQPS=config["capacitySearch"]["maxQPS"],
                        expansionStepQPS=bounds.get("expansionStepQPS", 1))
        bounds.update(predictionMaxQPS=evidence["maxQPS"], maxQPS=evidence["expansionMaxQPS"])
    return CapacitySearch(bounds), evidence


def layout_summary(layout, search, evidence):
    result = search.summary()
    if evidence["source"] == "single-replica-multiple" and not evidence.get("exploreAroundPrediction", False) and (
            result["status"] == "minimum-rejected" or
            result["status"] == "search-ceiling-passed" and not evidence.get("expansionAllowed", False)):
        result["rangeOutcome"] = result["status"]
        result["status"] = "predicted-range-unconfirmed"
    return {"layout": layout, "capacity": result, "searchRange": evidence}


def load_reuse(config):
    from . import experiment
    source = config["capacitySearch"].get("reuseFrom")
    if source is None:
        return None
    directory = Path(source).resolve()
    sums_raw = (directory / "checksums.json").read_bytes()
    sums = json.loads(sums_raw)
    experiment.require(isinstance(sums, dict) and {"plan.json", "sources.json", "search.json"} <= set(sums),
                       "reuse source requires sealed capacity evidence")
    for name, expected in sums.items():
        experiment.require(Path(name).name == name and
                           hashlib.sha256((directory / name).read_bytes()).hexdigest() == expected,
                           "reuse source checksum mismatch: " + name)
    planned = json.loads((directory / "plan.json").read_bytes())
    seal = planned.pop("digest")
    experiment.require(workload.digest(planned) == seal and planned["version"] == "energyops-capacity-plan-v1",
                       "reuse source capacity plan mismatch")
    planned["digest"] = seal
    previous = planned["config"]
    experiment.require("reuseFrom" not in previous["capacitySearch"], "chained capacity reuse is not supported")
    ignored = {"experimentID", "capacitySearch"}
    experiment.require({k: v for k, v in previous.items() if k not in ignored} ==
                       {k: v for k, v in config.items() if k not in ignored},
                       "reuse measurement boundary differs from the current config")
    ignored_search = {"reuseFrom", "exploreAroundPrediction"}
    experiment.require({k: v for k, v in previous["capacitySearch"].items() if k not in ignored_search} ==
                       {k: v for k, v in config["capacitySearch"].items() if k not in ignored_search},
                       "reuse search bounds, precision or budget differ from the current config")
    recorded = json.loads((directory / "sources.json").read_bytes())
    current = experiment.source_hashes()
    # Only the search transition implementation may differ; measurement and assessment must match.
    experiment.require(isinstance(recorded, dict) and recorded.keys() == current.keys() and all(
        recorded[name] == value for name, value in current.items() if name != "lib/energyops_bench/capacity.py"),
        "reuse measurement/analysis implementation differs from recorded sources")
    original = analyze(directory, planned, sums)
    journal = json.loads((directory / "search.json").read_bytes())
    experiment.require(journal["globalStopReason"] is None, "cannot reuse a safety/budget-stopped capacity run")
    experiment.require(original["layouts"][0]["capacity"]["status"] == "bracket-confirmed",
                       "reuse requires a confirmed single-replica baseline")
    histories = {h["name"]: h["trials"] for h in journal["layouts"]}
    cells, summaries = {}, []
    for layout in execution_layouts(config):
        search, evidence = layout_search(config, layout, summaries[0] if summaries else None)
        for trial in histories[layout["name"]]:
            expected = search.next()
            experiment.require(expected is not None and all(trial.get(k) == v for k, v in expected.items()),
                               "reuse trials are not a prefix of the current search policy")
            repeats = [json.loads((directory / (name + ".json")).read_bytes()) for name in trial["cells"]]
            experiment.require(all(c["status"] in ("pass", "rejected", "inconclusive") for c in repeats),
                               "reuse requires completed valid measurement repeats")
            cells.update((c["id"], c) for c in repeats)
            search.record(expected, classify([c["status"] for c in repeats], config["protocol"]["repeats"]))
        summaries.append(layout_summary(layout, search, evidence))
    return {"directory": directory, "checksums": sums, "histories": histories, "cells": cells,
            "provenance": {"directory": str(directory), "checksumsSHA256": hashlib.sha256(sums_raw).hexdigest(),
                           "planDigest": seal, "cells": sorted(cells),
                           "policy": "replayed capacity prefix; only search implementation may differ"}}


def adjacent_plan(config, summaries):
    if not config["capacitySearch"].get("verifyAdjacent", False):
        return []
    by_count = {s["layout"]["replicas"]: s for s in summaries}
    pairs = []
    for index, source in enumerate(summaries):
        n = source["layout"]["replicas"]
        target = by_count.get(n + 1)
        confirmed = source["capacity"]["status"] == "bracket-confirmed"
        reason = "next-layout-missing" if target is None else "source-capacity-unconfirmed" if not confirmed else None
        pairs.append({"index": index, "fromLayout": source["layout"]["name"],
                      "toLayout": target["layout"]["name"] if target else None,
                      "fromReplicas": n, "toReplicas": n + 1,
                      "qps": source["capacity"]["upperConfirmedRejectedQPS"] if confirmed else None,
                      "eligibilityReason": reason})
    return pairs


def adjacent_status(source, target, repeats):
    left, right = classify(source, repeats), classify(target, repeats)
    if left == "invalid" or right == "invalid":
        return "invalid"
    if left == "rejected" and right == "pass":
        return "verified"
    if left == "pass":
        return "current-replica-not-rejected"
    if left == "rejected" and right == "rejected":
        return "next-replica-not-sufficient"
    return "inconclusive"


async def execute(config, records, manifest, output, enabled=False, progress=None, clock=None):
    from . import experiment
    experiment.require(enabled, "capacity run requires --execute")
    planned = plan(config, records, manifest)
    reused = load_reuse(config)
    experiment.require(planned.get("reuse") == (reused["provenance"] if reused else None),
                       "reuse source changed after planning")
    output = Path(output)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    experiment.write_json(output / "plan.json", planned)
    experiment.write_json(output / "sources.json", experiment.source_hashes())
    clock = clock or time.monotonic
    started = clock()
    budget = config["capacitySearch"]["budgetSeconds"]
    results, histories, summaries, pairs, global_stop = [], [], [], [], None

    async def measure_repeats(layout, trial):
        nonlocal global_stop
        ids, statuses = [], []
        for repeat in range(config["protocol"]["repeats"]):
            identity = cell_identity(layout, trial, repeat)
            before = max(0, clock() - started)
            trace = None
            if global_stop:
                result = {"status": "not-run", "errors": [global_stop]}
            else:
                try:
                    trace = trace_for(config, records, trial["qps"], repeat)
                    experiment.write_json(output / (identity["id"] + "-trace.json"), trace)
                    remaining = budget - (clock() - started)
                    if remaining <= 0:
                        global_stop = "time-budget-exhausted"
                        result = {"status": "not-run", "errors": [global_stop]}
                    else:
                        async def measure():
                            await experiment.prepare(config, layout, records)
                            return await experiment.run_cell(config, layout, trace)
                        result = await asyncio.wait_for(measure(), remaining)
                except asyncio.TimeoutError:
                    result = {"status": "invalid", "errors": ["total search budget exhausted during trial"]}
                    global_stop = "time-budget-exhausted"
                except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
                    result = {"status": "invalid", "errors": [str(exc)]}
                if result["status"] == "invalid" and global_stop is None:
                    global_stop = "invalid"
            after = max(0, clock() - started)
            if after >= budget:
                global_stop = "time-budget-exhausted"
            result = dict(identity, **result, elapsedBeforeSeconds=before, elapsedAfterSeconds=after,
                          expectedRequests=len(trace) if trace is not None else 0,
                          traceSHA256=workload.digest(trace) if trace is not None else None)
            experiment.write_json(output / (identity["id"] + ".json"), result)
            results.append(result)
            ids.append(identity["id"])
            statuses.append(result["status"])
        return ids, statuses

    try:
        for layout in execution_layouts(config):
            search, evidence = layout_search(config, layout, summaries[0] if summaries else None)
            history = {"name": layout["name"], "trials": [], "stopReason": None, "searchRange": evidence}
            histories.append(history)
            for trial in reused["histories"][layout["name"]] if reused else []:
                for name in trial["cells"]:
                    for suffix in (".json", "-trace.json"):
                        filename = name + suffix
                        raw = (reused["directory"] / filename).read_bytes()
                        experiment.require(hashlib.sha256(raw).hexdigest() == reused["checksums"][filename],
                                           "reuse cell changed after planning")
                        with (output / filename).open("xb") as stream:
                            stream.write(raw)
                    results.append(reused["cells"][name])
                status = classify([reused["cells"][name]["status"] for name in trial["cells"]],
                                  config["protocol"]["repeats"])
                search.record(search.next(), status)
                history["trials"].append(trial)
                if progress:
                    progress({"event": "capacity-trial-reused", "layout": layout["name"], **trial,
                              "classification": status})
            if global_stop:
                search.reason = "not-run"
            while search.next() is not None:
                if clock() - started >= budget:
                    global_stop = search.reason = "time-budget-exhausted"
                    break
                trial = search.next()
                ids, statuses = await measure_repeats(layout, trial)
                status = classify(statuses, config["protocol"]["repeats"])
                search.record(trial, status)
                history["trials"].append(dict(trial, cells=ids))
                if global_stop:
                    search.reason = global_stop
                if progress:
                    errors = [e for r in results if r["id"] in ids and r["status"] == "invalid" for e in r["errors"]]
                    progress({"event": "capacity-trial-complete", "layout": layout["name"], **trial,
                              "repeatStatuses": statuses, "classification": status, "capacity": search.summary(),
                              **({"errors": errors} if errors else {})})
            history["stopReason"] = search.reason
            indexed = {r["id"]: r for r in results}
            trials = [dict(t, status=classify([indexed[r]["status"] for r in t["cells"]],
                                              config["protocol"]["repeats"])) for t in history["trials"]]
            summaries.append(dict(layout_summary(layout, search, evidence), trials=trials))
            if progress:
                progress({"event": "capacity-layout-complete", "layout": layout["name"],
                          "capacity": summaries[-1]["capacity"], "searchRange": evidence})
        layouts_by_name = {l["name"]: l for l in config["layouts"]}
        for expected in adjacent_plan(config, summaries):
            pair = dict(expected, sourceCells=[], targetCells=[], stopReason=expected["eligibilityReason"])
            pairs.append(pair)
            if pair["stopReason"] is None:
                if global_stop:
                    pair["stopReason"] = "not-run"
                elif clock() - started >= budget:
                    pair["stopReason"] = global_stop = "time-budget-exhausted"
                else:
                    trial = {"index": pair["index"], "qps": pair["qps"], "phase": "adjacent"}
                    left_ids, left = await measure_repeats(layouts_by_name[pair["fromLayout"]], trial)
                    right_ids, right = await measure_repeats(layouts_by_name[pair["toLayout"]], trial)
                    pair.update(sourceCells=left_ids, targetCells=right_ids,
                                stopReason=global_stop or adjacent_status(left, right, config["protocol"]["repeats"]))
            if progress:
                progress({"event": "capacity-adjacent-complete", **pair,
                          "verified": pair["stopReason"] == "verified"})
        journal = {"version": "energyops-capacity-search-v1", "planDigest": planned["digest"], "layouts": histories,
                   "adjacentVerifications": pairs,
                   "elapsedSeconds": max(0, clock() - started), "globalStopReason": global_stop}
        if "energyMatrix" in config:
            indexed = {r["id"]: r for r in results}
            entries = []
            for spec in matrix.plan(config, summaries, pairs, indexed):
                refs, stop = spec["cells"], None
                if spec["status"] == "measure":
                    if global_stop is None and clock() - started >= budget:
                        global_stop = "time-budget-exhausted"
                    if global_stop:
                        stop = global_stop
                    else:
                        trial = {"index": spec["index"], "qps": spec["qps"], "phase": "matrix"}
                        refs, _ = await measure_repeats(layouts_by_name[spec["layout"]], trial)
                        stop = global_stop
                entries.append(dict(spec, cells=refs, stopReason=stop))
                if progress:
                    progress({"event": "energy-matrix-cell-complete", **entries[-1]})
            journal.update(matrixCells=entries, elapsedSeconds=max(0, clock() - started),
                           globalStopReason=global_stop)
        experiment.write_json(output / "search.json", journal)
        profile = profile_for(planned, results, journal)
        experiment.write_json(output / "energy-profile.json", profile["energyCalibration"])
        if "energyMatrix" in config:
            with (output / "energy-matrix.csv").open("x", encoding="utf-8", newline="") as stream:
                stream.write(matrix.csv_text(profile["energyCalibration"]["matrix"]))
        experiment.write_json(output / "profile.json", profile)
        sums = {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in output.iterdir() if f.is_file()}
        experiment.write_json(output / "checksums.json", sums)
        return profile
    except BaseException:
        experiment.write_json(output / "interrupted.json", {"status": "interrupted",
                                                           "elapsedSeconds": max(0, clock() - started)})
        raise


def profile_for(planned, results, journal):
    from . import experiment
    config = planned["config"]
    layouts = execution_layouts(config)
    experiment.require(journal["planDigest"] == planned["digest"]
                       and [h["name"] for h in journal["layouts"]] == [l["name"] for l in layouts],
                       "search history differs from configured layout boundary")
    experiment.require(experiment.finite(journal["elapsedSeconds"]) and journal["elapsedSeconds"] >= 0
                       and journal["globalStopReason"] in (None, "invalid", "time-budget-exhausted"),
                       "invalid global search stop or elapsed budget")
    indexed = {r["id"]: r for r in results}
    experiment.require(len(indexed) == len(results), "duplicate search cell")
    used, summaries, preceding_stop = set(), [], None
    reused = load_reuse(config)
    experiment.require(planned.get("reuse") == (reused["provenance"] if reused else None),
                       "reuse source differs from the sealed plan")
    reused_cells = reused["cells"] if reused else {}
    experiment.require(all(indexed.get(name) == cell for name, cell in reused_cells.items()),
                       "reused measurements differ from their original evidence")

    def consume(layout, trial, refs):
        cells = []
        for repeat in range(config["protocol"]["repeats"]):
            identity = cell_identity(layout, trial, repeat)
            cell = indexed.get(identity["id"])
            experiment.require(cell is not None and identity["id"] not in used
                               and all(cell.get(k) == v for k, v in identity.items()),
                               "missing or rebound search repeat")
            experiment.require(cell["status"] in ("pass", "rejected", "inconclusive", "invalid", "not-run"),
                               "unsupported search outcome")
            cells.append(cell)
            used.add(identity["id"])
        experiment.require(refs == [c["id"] for c in cells], "trial repeat references differ")
        return cells

    for layout, history in zip(layouts, journal["layouts"]):
        only_reused = all(name in reused_cells for t in history["trials"] for name in t["cells"])
        experiment.require(preceding_stop is None or only_reused,
                           "search continued after a global safety/budget stop")
        search, evidence = layout_search(config, layout, summaries[0] if summaries else None)
        experiment.require(history["searchRange"] == evidence, "search range differs from confirmed single-replica evidence")
        trials = []
        for trial in history["trials"]:
            expected = search.next()
            experiment.require(expected is not None and all(trial.get(k) == v for k, v in expected.items()),
                               "search history violates coarse/refine transition")
            cells = consume(layout, expected, trial["cells"])
            status = classify([c["status"] for c in cells], config["protocol"]["repeats"])
            search.record(expected, status)
            trials.append(dict(expected, status=status, repeatStatuses=[c["status"] for c in cells],
                               cells=trial["cells"]))
        natural = search.summary()["status"]
        stop = history["stopReason"]
        if stop == "time-budget-exhausted":
            experiment.require(journal["globalStopReason"] == stop and
                               journal["elapsedSeconds"] >= config["capacitySearch"]["budgetSeconds"],
                               "unsubstantiated time-budget stop")
        elif stop == "not-run":
            experiment.require(only_reused and preceding_stop is not None,
                               "unsubstantiated unrun layout")
        else:
            experiment.require(stop == natural and stop is not None, "search stop contradicts trial evidence")
        if stop in ("invalid", "time-budget-exhausted"):
            preceding_stop = stop
        search.reason = stop
        summaries.append(dict(layout_summary(layout, search, evidence), trials=trials))
    expected_pairs = adjacent_plan(config, summaries)
    recorded_pairs = journal.get("adjacentVerifications", [])
    experiment.require(len(recorded_pairs) == len(expected_pairs), "missing or extra adjacent verifications")
    pairs = []
    by_name = {l["name"]: l for l in layouts}
    for expected, pair in zip(expected_pairs, recorded_pairs):
        experiment.require(all(pair.get(k) == v for k, v in expected.items()),
                           "adjacent verification is not bound to the current replica rejection boundary")
        stop = pair["stopReason"]
        left, right = [], []
        if expected["eligibilityReason"]:
            experiment.require(stop == expected["eligibilityReason"] and
                               not pair["sourceCells"] and not pair["targetCells"],
                               "ineligible adjacent layout was measured")
        elif not pair["sourceCells"] and not pair["targetCells"]:
            if stop == "not-run":
                experiment.require(preceding_stop is not None, "unsubstantiated unrun adjacent verification")
            else:
                experiment.require(stop == "time-budget-exhausted" and
                                   journal["elapsedSeconds"] >= config["capacitySearch"]["budgetSeconds"],
                                   "unsubstantiated adjacent budget stop")
                preceding_stop = stop
        else:
            experiment.require(preceding_stop is None, "adjacent measurement continued after a global stop")
            trial = {"index": expected["index"], "qps": expected["qps"], "phase": "adjacent"}
            left = consume(by_name[expected["fromLayout"]], trial, pair["sourceCells"])
            right = consume(by_name[expected["toLayout"]], trial, pair["targetCells"])
            natural = adjacent_status([c["status"] for c in left], [c["status"] for c in right],
                                      config["protocol"]["repeats"])
            if stop == "time-budget-exhausted":
                experiment.require(journal["elapsedSeconds"] >= config["capacitySearch"]["budgetSeconds"],
                                   "unsubstantiated adjacent budget stop")
            else:
                experiment.require(stop == natural, "adjacent conclusion contradicts paired trial outcomes")
            if stop in ("time-budget-exhausted", "invalid"):
                preceding_stop = stop
            if stop == "verified":
                experiment.require(all(a["traceSHA256"] is not None and a["traceSHA256"] == b["traceSHA256"]
                                       for a, b in zip(left, right)), "adjacent layouts used different request traces")
        pairs.append(dict(expected, status=stop, verified=stop == "verified",
                          sourceCells=pair["sourceCells"], targetCells=pair["targetCells"],
                          sourceRepeatStatuses=[c["status"] for c in left],
                          targetRepeatStatuses=[c["status"] for c in right],
                          claim="only this measured QPS under the frozen workload/SLO, not all higher loads"))
    matrix_report = None
    entries = journal.get("matrixCells", [])
    if "energyMatrix" in config:
        specs = matrix.plan(config, summaries, recorded_pairs, indexed)
        experiment.require(len(specs) == len(entries), "missing or extra energy matrix cells")
        for spec, entry in zip(specs, entries):
            experiment.require(all(entry.get(k) == v for k, v in spec.items() if k != "cells"),
                               "energy matrix differs from the shared QPS/capacity plan")
            refs, stop = entry["cells"], entry["stopReason"]
            if spec["status"] != "measure":
                experiment.require(refs == spec["cells"] and stop is None,
                                   "energy matrix reused invalid or rebound evidence")
            elif refs:
                experiment.require(preceding_stop is None, "matrix measurement continued after a global stop")
                trial = {"index": spec["index"], "qps": spec["qps"], "phase": "matrix"}
                cells = consume(by_name[spec["layout"]], trial, refs)
                natural = "invalid" if any(c["status"] == "invalid" for c in cells) else None
                if stop == "time-budget-exhausted":
                    experiment.require(journal["elapsedSeconds"] >= config["capacitySearch"]["budgetSeconds"],
                                       "unsubstantiated matrix budget stop")
                else:
                    experiment.require(stop == natural, "matrix stop contradicts repeat evidence")
                if stop is not None:
                    preceding_stop = stop
            else:
                if stop == "time-budget-exhausted":
                    experiment.require(journal["elapsedSeconds"] >= config["capacitySearch"]["budgetSeconds"],
                                       "unsubstantiated unrun matrix budget stop")
                    preceding_stop = stop
                else:
                    experiment.require(stop is not None and stop == preceding_stop,
                                       "unsubstantiated unrun matrix cell")
        matrix_report = matrix.report(config, specs, entries, summaries, indexed)
    else:
        experiment.require(not entries, "energy matrix was not authorized by the plan")
    experiment.require(used == set(indexed), "extra or unreferenced search cells")
    experiment.require(journal["globalStopReason"] == preceding_stop, "global stop contradicts layout outcomes")
    from . import efficiency
    profile = {"version": "energyops-capacity-profile-v1", "planDigest": planned["digest"],
               "workloadDigest": planned["workloadDigest"], "boundaries": planned["boundaries"],
               "search": config["capacitySearch"], "protocol": config["protocol"], "slo": config["slo"],
               "layouts": summaries, "adjacentVerifications": pairs, "elapsedSeconds": journal["elapsedSeconds"],
               "energyCalibration": efficiency.profile_for(planned, summaries, indexed),
               "eligibleForAutomaticScaling": False, "deploymentWrites": False,
               "limitations": ["Search results are finite-condition bounds, not universal capacity.",
                               "Unmeasured intermediate rates rely on a local monotonicity assumption.",
                               "Declared endpoint/GPU identities are not independently deployment-bound.",
                               "Measured energy points are recorded, not used to rank replica candidates or generate a scaling plan."]}
    if matrix_report is not None:
        profile["energyCalibration"]["matrix"] = matrix_report
        profile["energyCalibration"]["digest"] = workload.digest({
            k: v for k, v in profile["energyCalibration"].items() if k != "digest"})
    if reused is not None:
        profile["reuse"] = reused["provenance"]
    profile["digest"] = workload.digest(profile)
    return profile


def analyze(directory, planned, sums):
    from . import experiment
    experiment.require("search.json" in sums, "unsealed capacity history")
    journal = json.loads((directory / "search.json").read_bytes())
    results = []

    def read_repeats(layout, trial):
        for repeat in range(planned["config"]["protocol"]["repeats"]):
            identity = cell_identity(layout, trial, repeat)
            name = identity["id"] + ".json"
            experiment.require(name in sums, "unsealed search cell")
            result = json.loads((directory / name).read_bytes())
            trace_name = identity["id"] + "-trace.json"
            if result["traceSHA256"] is not None:
                experiment.require(trace_name in sums, "unsealed search trace")
                trace = json.loads((directory / trace_name).read_bytes())
                experiment.require(workload.digest(trace) == result["traceSHA256"]
                                   and len(trace) == result["expectedRequests"], "search trace seal mismatch")
                verify_trace(planned["config"], identity, trace)
                if "requests" in result:
                    computed = experiment.assess(planned["config"], layout, trace, result["requests"],
                                                 result["samples"], result["errors"])
                    experiment.require(all(result.get(k) == value for k, value in computed.items()),
                                       "search summary contradicts raw evidence")
                else:
                    experiment.require(result["status"] in ("invalid", "not-run"),
                                       "measured search outcome requires raw request/telemetry evidence")
            else:
                experiment.require(result["status"] in ("invalid", "not-run"), "measured cell has no trace")
            results.append(result)

    by_name = {l["name"]: l for l in planned["config"]["layouts"]}
    for history in journal["layouts"]:
        layout = by_name[history["name"]]
        for trial in history["trials"]:
            read_repeats(layout, trial)
    for pair in journal.get("adjacentVerifications", []):
        trial = {"index": pair["index"], "qps": pair["qps"], "phase": "adjacent"}
        if pair["sourceCells"]:
            read_repeats(by_name[pair["fromLayout"]], trial)
        if pair["targetCells"]:
            read_repeats(by_name[pair["toLayout"]], trial)
    for cell in journal.get("matrixCells", []):
        if cell["status"] == "measure" and cell["cells"]:
            read_repeats(by_name[cell["layout"]],
                         {"index": cell["index"], "qps": cell["qps"], "phase": "matrix"})
    profile = profile_for(planned, results, journal)
    experiment.require("energy-profile.json" in sums and
                       json.loads((directory / "energy-profile.json").read_bytes()) == profile["energyCalibration"],
                       "saved energy calibration contradicts raw search evidence")
    experiment.require("profile.json" in sums and json.loads((directory / "profile.json").read_bytes()) == profile,
                       "saved capacity profile contradicts recomputed evidence")
    if "energyMatrix" in planned["config"]:
        experiment.require("energy-matrix.csv" in sums and
                           (directory / "energy-matrix.csv").read_bytes().decode("utf-8") ==
                           matrix.csv_text(profile["energyCalibration"]["matrix"]),
                           "saved energy matrix contradicts recomputed evidence")
    return profile
