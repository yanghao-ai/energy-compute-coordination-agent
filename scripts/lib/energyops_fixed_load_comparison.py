"""Measurement and comparison rules; no visualization or publication dependencies."""

import datetime as dt
import json
import math
from pathlib import Path
import random
import re
import statistics

GROUPS = ("fixed", "keda", "energyops")
RESIDENT_SCOPE = "target-gpu-residency-v2"


def fixed_load_instant(value):
    if not value or value.startswith("0001-"):
        return None
    value = re.sub(r"\.(\d+)(?=Z|[+-]\d\d:\d\d$)",
                   lambda m: "." + (m[1] + "000000")[:6], value)
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("fixed-load timestamps require a timezone")
    return parsed.timestamp()


def paired_statistics(values, seed, samples=5000):
    result = {"pairs": len(values), "meanJ": statistics.mean(values),
              "medianJ": statistics.median(values), "ci95J": None}
    if len(values) >= 5:
        rng = random.Random(seed)
        means = sorted(statistics.mean(rng.choices(values, k=len(values))) for _ in range(samples))
        result["ci95J"] = [means[math.floor(0.025 * samples)],
                          means[math.ceil(0.975 * samples) - 1]]
    else:
        result["limitation"] = "Fewer than five blocks; no inferential interval reported."
    return result


def compare(summaries, seed=42):
    blocks = {}
    run_ids = set()
    for summary in summaries:
        if (summary.get("schemaVersion") != 1 or summary.get("group") not in GROUPS or
                not summary.get("pairID") or not summary.get("runID") or
                not summary.get("configurationID") or not summary.get("manifestSHA256")):
            raise ValueError("summaries require frozen workload, configuration, block and group IDs")
        if summary["runID"] in run_ids:
            raise ValueError("run IDs must be distinct, including across groups")
        run_ids.add(summary["runID"])
        block = blocks.setdefault(summary["pairID"], {})
        if summary["group"] in block:
            raise ValueError("duplicate group in block " + summary["pairID"])
        block[summary["group"]] = summary
    if not blocks:
        raise ValueError("no measurement blocks")
    pairs = {"fixed": [], "keda": []}
    rows = []
    all_measurement_gates = True
    all_request_gates = True
    for block_id, block in sorted(blocks.items()):
        if set(block) != set(GROUPS):
            raise ValueError("block %s must contain all three groups; do not silently drop runs" % block_id)
        reference = block["fixed"]
        first = summaries[0]
        for key in ("configurationID", "model", "slo", "retries", "experimentID", "replaySettings"):
            if reference.get(key) != first.get(key):
                raise ValueError("do not combine different frozen configurations in one estimate")
        if (sorted(reference.get("energy", {}).get("gpuUUIDs", [])) !=
                sorted(first.get("energy", {}).get("gpuUUIDs", []))):
            raise ValueError("fixed physical GPU pool differs between blocks")
        for group, summary in block.items():
            for key in ("traceSHA256", "manifestSHA256", "requestIDs", "configurationID",
                        "model", "slo", "retries", "experimentID", "replaySettings"):
                if summary.get(key) != reference.get(key):
                    raise ValueError("block %s has mismatched %s in %s" % (block_id, key, group))
            if (sorted(summary.get("energy", {}).get("gpuUUIDs", [])) !=
                    sorted(reference.get("energy", {}).get("gpuUUIDs", []))):
                raise ValueError("fixed physical GPU pool differs between groups")
        measurements_valid = True
        for summary in block.values():
            energy = summary["energy"]
            value = energy.get("totalJ")
            if (not summary.get("replayValid") or not energy.get("valid") or
                    len(set(energy.get("gpuUUIDs", []))) != 2 or
                    isinstance(value, bool) or not isinstance(value, (float, int)) or
                    not math.isfinite(value) or value < 0):
                measurements_valid = False
            expected_duration = summary.get("manifest", {}).get("trace", {}).get("durationSeconds")
            actual_duration = energy.get("durationSeconds")
            if (any(isinstance(v, bool) or not isinstance(v, (int, float)) or
                    not math.isfinite(v) or v <= 0
                    for v in (expected_duration, actual_duration)) or
                    abs(actual_duration - expected_duration) > 1):
                measurements_valid = False
        all_measurement_gates &= measurements_valid
        request_gates = all(
            s.get("requestSloPass") and s.get("stats", {}).get("tokenUsageComplete")
            for s in block.values())
        all_request_gates &= request_gates
        row = {"pairID": block_id, "measurementGatesPass": measurements_valid,
               "requestGatesPass": request_gates, "comparisons": {}}
        for group in ("fixed", "keda"):
            baseline, candidate = block[group], block["energyops"]
            if measurements_valid:
                delta = baseline["energy"]["totalJ"] - candidate["energy"]["totalJ"]
                pairs[group].append(delta)
                ratio = delta / baseline["energy"]["totalJ"] if baseline["energy"]["totalJ"] else None
            else:
                delta, ratio = None, None
            service_noninferior = all(
                candidate["stats"][key] >= baseline["stats"][key] - 0.01
                for key in ("successRate", "goodputRatio"))
            all_request_gates &= service_noninferior
            row["comparisons"][group] = {
                "energyDeltaJ": delta, "energyDeltaRatio": ratio,
                "serviceNoninferiorityPass": service_noninferior}
        rows.append(row)
    statistics_by_group = {}
    for group, values in pairs.items():
        if not all_measurement_gates:
            statistics_by_group[group] = {
                "ci95J": None, "reason": "At least one block failed; no selected-subset estimate."}
        else:
            statistics_by_group[group] = paired_statistics(values, seed)
    return {
        "schemaVersion": 1, "blocks": rows, "pairedEnergyDifferences": statistics_by_group,
        "measurementGatesPass": bool(all_measurement_gates),
        "requestGatesPass": bool(all_request_gates),
        "formalConclusionSupported": False,
        "semanticCorrectnessAssessed": False,
        "limitations": [
            "Control actions, GPU placement, queue trends and environmental comparability "
            "must be verified from independent evidence before a formal conclusion.",
            "KEDA/EnergyOps group labels and configuration IDs are operator declarations, not proof.",
            "Decision-model energy is not included; measured savings concern the fixed two-GPU pool.",
            "Known-window and unknown-future strategies must not be mixed in one estimate.",
        ],
    }


def fixed_load_acquisition_window(summary, config, formal):
    duration = fixed_load_instant(summary["windowEndedAt"]) - fixed_load_instant(summary["windowStartedAt"])
    protocol, request = config["protocol"], config["request"]
    expected = request["taskSeconds"] + request["drainSeconds"]
    tolerance = (2 * protocol["maxReadSkew"] + protocol["sampleInterval"]) / 1e9
    result = {"actualSeconds": duration, "protocolSeconds": expected,
              "boundaryEvidence": "legacy-duration-only",
              "pass": duration > 0 and abs(duration - expected) <= tolerance}
    if "acquisitionBoundary" not in summary:
        return result
    result.update({"boundaryEvidence": "fixed-load-acquisition-boundary-v1", "pass": False})
    try:
        evidence = summary["acquisitionBoundary"]
        if evidence["version"] != result["boundaryEvidence"]:
            return result
        begin, end = (fixed_load_instant(summary[k]) for k in ("windowStartedAt", "windowEndedAt"))
        baseline = fixed_load_instant(evidence["baselineCompletedAt"])
        final = fixed_load_instant(evidence["finalSampleStartedAt"])
        t0, stop = (fixed_load_instant(formal[k]) for k in ("t0", "stopAt"))
        deadline = stop + request["drainSeconds"]
        spans = {"baselineReadSeconds": baseline - begin, "baselineToT0Seconds": t0 - baseline,
                 "finalStartAfterDeadlineSeconds": final - deadline, "finalReadSeconds": end - final}
        result.update(spans)
        skew, age = protocol["maxReadSkew"] / 1e9, protocol["maxSourceAge"] / 1e9
        result["pass"] = (
            duration > 0 and math.isclose(t0, fixed_load_instant(summary["t0"]), abs_tol=1e-6, rel_tol=0) and
            math.isclose(stop - t0, request["taskSeconds"], abs_tol=1e-6, rel_tol=0) and
            all(math.isfinite(v) and v >= -1e-6 for v in spans.values()) and
            spans["baselineReadSeconds"] <= skew + 1e-6 and
            spans["finalReadSeconds"] <= skew + 1e-6 and
            spans["baselineToT0Seconds"] <= age + 1e-6 and
            spans["finalStartAfterDeadlineSeconds"] <= age + 1e-6)
    except (KeyError, TypeError, ValueError, OverflowError):
        pass
    return result


def compare_fixed_load(paths, *, dynamic_extension=None):
    paths = list(paths)
    if dynamic_extension is not None:
        from energyops_dynamic_baselines import validate_extension as validate_dynamic
        validate_dynamic(dynamic_extension, paths)
    blocks, inputs, traces, folders = {}, {}, {}, {}
    groups = ("P", "F", "K", "V") if dynamic_extension is not None else ("P", "F", "K", "G")
    for path in paths:
        path = Path(path)
        summary = json.loads(path.read_bytes())
        cfg = json.loads((path.parent / "input.json").read_bytes())
        group = summary.get("group")
        if (summary.get("sourceMode") != "live" or group not in groups or
                group in blocks or not summary.get("comparisonID") or
                cfg.get("comparisonID") != summary["comparisonID"] or cfg.get("group") != group):
            raise ValueError("fixed-load comparison requires three distinct, run-bound P/F/native-K results")
        blocks[group], inputs[group] = summary, cfg
        folders[group] = path.parent
        traces[group] = [json.loads(line) for line in
                         (path.parent / "formal-trace-index.jsonl").read_text().split("\n") if line]
    if "P" not in blocks or not set(blocks) & (set(groups) - {"P"}):
        raise ValueError("comparison requires P and at least one distinct F/K baseline")
    reference = blocks["P"]
    digests, durations, rows, measurement, service = [], [], [], True, True
    group_durations, window_checks = {}, {}
    for group in (g for g in groups if g in blocks):
        s, c = blocks[group], inputs[group]
        for key in ("comparisonID", "comparisonDigest", "formalTraceID", "formalRequests",
                    "gpuUUIDs", "templateDigest"):
            if dynamic_extension is not None and key == "comparisonDigest":
                continue
            if not s.get(key) or s[key] != reference.get(key):
                raise ValueError("fixed-load groups differ in " + key)
        if traces[group] != traces["P"] or len(traces[group]) != s["formalRequests"]:
            raise ValueError("sealed formal request indexes differ")
        boundary = json.loads((folders[group] / "formal-boundary.json").read_bytes())
        preflight = json.loads((folders[group] / "preflight.json").read_bytes())
        if (boundary["formalTraceID"] != s["formalTraceID"] or boundary["loadReset"] is not False or
                preflight["formalTraceSHA256"] != s["formalTraceID"]):
            raise ValueError("formal boundary is not bound to the sealed continuous-load trace")
        records = [json.loads(line) for line in (folders[group] / "requests.jsonl").read_text().split("\n")
                   if line]
        formal_records = {r["requestID"]: r for r in records if r["requestID"].startswith("formal-")}
        if (len(formal_records) != len([r for r in records if r["requestID"].startswith("formal-")]) or
                set(formal_records) != {r["requestID"] for r in traces[group]} or
                any(not math.isclose(formal_records[r["requestID"]]["scheduledAtSeconds"] -
                                     boundary["formalOffsetSeconds"], r["atSeconds"], abs_tol=1e-8)
                    for r in traces[group])):
            raise ValueError("actual formal request IDs/times differ from the frozen trace")
        common = json.loads(json.dumps(c))
        if dynamic_extension is not None:
            from energyops_dynamic_baselines import common_contract
            common = common_contract(c)
        else:
            for key in ("group", "validUntil"):
                common.pop(key, None)
            for key in ("runID", "traceID", "observation"):
                common["request"].pop(key, None)
        digests.append(json.dumps(common, sort_keys=True))
        formal = s["formalRequests"]
        quality = s["quality"]
        resident = s.get("energyScope") == RESIDENT_SCOPE
        measured = (resident and s.get("energyValid") is True and s.get("chainPass") is True and
                    s.get("cleanupComplete") is True and not s.get("error") and
                    not s.get("energyIssues") and quality["expected"] == formal)
        for key in ("energyJ", "serverOutputTokens", "joulesPerOutputToken"):
            value = s.get(key)
            valid_number = (not isinstance(value, bool) and isinstance(value, (int, float)) and
                            math.isfinite(value) and value > 0)
            measured = measured and valid_number
        if measured:
            bounds = [s.get("energyLowerJ"), s.get("energyUpperJ")]
            measured = all(not isinstance(v, bool) and isinstance(v, (int, float))
                           and math.isfinite(v) and v >= 0 for v in bounds)
            if measured:
                measured = (bounds[0] <= s["energyJ"] <= bounds[1] and
                            math.isclose(sum(bounds) / 2, s["energyJ"], rel_tol=1e-10))
            devices = s.get("replicaGPUEnergy") or []
            measured = measured and bool(devices) and len({d["gpuUUID"] for d in devices}) == len(devices)
            if measured:
                measured = all(d["gpuUUID"] in s["gpuUUIDs"] and
                               isinstance(d["lowerJ"], (int, float)) and
                               isinstance(d["upperJ"], (int, float)) and
                               math.isfinite(d["lowerJ"]) and math.isfinite(d["upperJ"]) and
                               0 <= d["lowerJ"] <= d["upperJ"] for d in devices)
                measured = measured and all(math.isclose(sum(d[key] for d in devices), value,
                                                        rel_tol=1e-10, abs_tol=1e-8)
                                            for key, value in zip(("lowerJ", "upperJ"), bounds))
        if measured:
            measured = math.isclose(s["energyJ"] / s["serverOutputTokens"],
                                    s["joulesPerOutputToken"], rel_tol=1e-10)
            lifecycles = s.get("tokenLifecycles") or []
            measured = measured and bool(lifecycles) and (
                len({p["uid"] for p in lifecycles}) == len(lifecycles) and
                math.isclose(sum(p["delta"] for p in lifecycles), s["serverOutputTokens"], rel_tol=1e-10))
        if group == "F":
            measured = measured and s.get("decision") is None and (
                s["finalReplicas"] == c["request"]["initialReplicas"])
        if group in ("K", "G", "V"):
            measured = measured and s.get("decision") is None and (
                bool(s.get("nativeReleasedAt")) and bool(s.get("nativeFrozenAt")) and
                not s.get("nativeReleasedAt", "").startswith("0001-") and
                not s.get("nativeFrozenAt", "").startswith("0001-"))
        passed = (s.get("sloPass") is True and quality["completed"] == formal and
                  quality["pending"] == 0 and quality["rollingPass"] is True)
        measurement &= measured
        service &= passed
        if not s["windowStartedAt"].startswith("0001-") and not s["windowEndedAt"].startswith("0001-"):
            durations.append(fixed_load_instant(s["windowEndedAt"]) - fixed_load_instant(s["windowStartedAt"]))
            group_durations[group] = durations[-1]
            window_checks[group] = fixed_load_acquisition_window(s, c, boundary)
        energy_valid = resident and s.get("energyValid") is True
        rows.append({"group": group, "energyJ": s["energyJ"] if energy_valid else None,
                     "energyLowerJ": s.get("energyLowerJ") if energy_valid else None,
                     "energyUpperJ": s.get("energyUpperJ") if energy_valid else None,
                     "serverOutputTokens": s["serverOutputTokens"],
                     "joulesPerOutputToken": s["joulesPerOutputToken"] if energy_valid else None,
                     "measurementPass": bool(measured), "sloPass": bool(passed),
                     "finalReplicas": s["finalReplicas"], "quality": quality,
                     "windowStartedAt": s["windowStartedAt"], "windowEndedAt": s["windowEndedAt"]})
    if len(set(digests)) != 1 or len({c["request"]["runID"] for c in inputs.values()}) != len(blocks):
        raise ValueError("frozen inputs differ or run IDs were reused")
    tolerance = (2 * inputs["P"]["protocol"]["maxReadSkew"] +
                 inputs["P"]["protocol"]["sampleInterval"]) / 1e9
    if len(durations) != len(blocks) or min(durations) <= 0 or max(durations) - min(durations) > tolerance:
        measurement = False
    if not all(window_checks.get(g, {}).get("pass") is True for g in blocks):
        measurement = False
    deltas = {}
    by_group = {row["group"]: row for row in rows}
    for group in (g for g in groups if g != "P" and g in blocks):
        baseline, p = blocks[group], blocks["P"]
        noninferior = all(p["quality"][k] >= baseline["quality"][k] - 0.01
                          for k in ("successRate", "goodputRate"))
        service &= noninferior
        pair_measurement = all(by_group[g]["measurementPass"] and g in group_durations and
                               group_durations[g] > 0 and
                               window_checks.get(g, {}).get("pass") is True
                               for g in ("P", group))
        pair_measurement = pair_measurement and (
            abs(group_durations["P"] - group_durations[group]) <= tolerance)
        pair_service = noninferior and all(by_group[g]["sloPass"] for g in ("P", group))
        qualified = pair_measurement and pair_service
        deltas[group] = {
            "measurementGatesPass": bool(pair_measurement),
            "requestGatesPass": bool(pair_service),
            "energyReductionJ": baseline["energyJ"] - p["energyJ"] if qualified else None,
            "energyReductionPercent": (
                (1 - p["energyJ"] / baseline["energyJ"]) * 100 if qualified else None),
            "jPerTokenReductionPercent": (
                (1 - p["joulesPerOutputToken"] / baseline["joulesPerOutputToken"]) * 100
                if qualified else None),
            "energyReductionLowerJ": baseline["energyLowerJ"] - p["energyUpperJ"] if qualified else None,
            "energyReductionUpperJ": baseline["energyUpperJ"] - p["energyLowerJ"] if qualified else None,
            "boundaryQualifiedAdvantage": bool(qualified and
                p["energyUpperJ"] < baseline["energyLowerJ"] and
                p["energyUpperJ"] / p["serverOutputTokens"] <
                baseline["energyLowerJ"] / baseline["serverOutputTokens"]),
            "serviceNoninferiorityPass": noninferior}
    return {"schemaVersion": ("dynamic-load-pfkv-comparison-v1" if dynamic_extension else
                             "fixed-load-g-comparison-v1" if "G" in blocks else
                             "fixed-load-pfk-comparison-v2"), "energyScope": RESIDENT_SCOPE,
            "comparisonID": reference["comparisonID"],
            **({"dynamicCompatibilityPass": True,
                "sourceCompatibility": dynamic_extension["measurementCompatibility"],
                "extensionComplete": set(blocks) == set(groups)}
               if dynamic_extension else {}),
            "formalTraceID": reference["formalTraceID"],
            "formalRequests": reference["formalRequests"], "gpuUUIDs": reference["gpuUUIDs"],
            "rows": rows, "pVersusBaselines": deltas,
            "acquisitionWindows": window_checks,
            "measurementGatesPass": bool(measurement), "requestGatesPass": bool(service),
            "formalConclusionSupported": False,
            "limitations": [
                "One sequential block: descriptive measured differences, not statistical savings evidence.",
                "Energy and primary server tokens cover acquisition bounds including pre-t0 in-flight work and drain.",
                "Actual acquisition durations are reported; the sealed formal arrival trace is identical.",
                "Only target GPU residence, including startup/drain/release waits within the acquisition window.",
                "Energy is a midpoint estimate with conditional allocation/source-age bounds, not exact event-time attribution.",
                "Historical fixed-pool summaries without residency proof are unavailable, never relabelled.",
                "Unallocated GPUs, protected workloads, CPU and whole-machine energy are excluded."]}


def fixed_load_comparison_result(paths):
    paths = list(paths)
    summaries = [json.loads(Path(p).read_bytes()) for p in paths]
    names = {s.get("group") for s in summaries}
    if "P" not in names or not names & {"F", "K", "G"}:
        return None, None
    try:
        return compare_fixed_load(paths), None
    except (OSError, ValueError, KeyError, TypeError) as exc:
        error = "Comparison evidence unavailable or inconsistent: " + str(exc)
    if names not in ({"P", "F", "K"}, {"P", "F", "K", "G"}) or len(paths) != len(names):
        return None, error
    pairs = []
    by_name = {s["group"]: p for s, p in zip(summaries, paths)}
    for baseline in (name for name in ("F", "K", "G") if name in names):
        try:
            pairs.append(compare_fixed_load([by_name["P"], by_name[baseline]]))
        except (OSError, ValueError, KeyError, TypeError):
            pass
    if not pairs:
        return None, error
    comparison = dict(pairs[0])
    if "G" in names:
        comparison["schemaVersion"] = "fixed-load-g-comparison-v1"
    comparison.pop("formalRequests", None)
    comparison.update(measurementGatesPass=False, requestGatesPass=False)
    comparison["pVersusBaselines"] = {
        name: delta for pair in pairs for name, delta in pair["pVersusBaselines"].items()}
    rows = {row["group"]: row for pair in pairs for row in pair["rows"]}
    comparison["rows"] = [rows.get(s["group"], {
        "group": s["group"], "measurementPass": False, "sloPass": False,
        "finalReplicas": s.get("finalReplicas"), **{
            key: s.get(key) if (s.get("energyScope") == RESIDENT_SCOPE and
                               s.get("energyValid") is True) else None
            for key in ("energyJ", "energyLowerJ", "energyUpperJ", "joulesPerOutputToken")},
        "serverOutputTokens": s.get("serverOutputTokens"), "quality": s.get("quality")})
        for s in summaries]
    comparison["limitations"] = comparison["limitations"] + [
        "Some arms failed comparison checks; only independently verified pairs have benefits."]
    return comparison, error


def format_fixed_load_row(summary):
    ratio = summary.get("joulesPerOutputToken")
    valid = summary.get("energyScope") == RESIDENT_SCOPE and summary.get("energyValid") is True
    energy = ("~{:.3f} J [{:.3f}, {:.3f}]".format(
        summary["energyJ"], summary["energyLowerJ"], summary["energyUpperJ"]) if valid else
        "N/A (no valid target GPU residency measurement)")
    return "{}: target-replica-GPU-energy={}, server-output-tokens={:.0f}, J/token={}, SLO={}, metering={}".format(
        summary["group"], energy, summary["serverOutputTokens"],
        "~{:.9f}".format(ratio) if valid and ratio is not None else "N/A",
        summary["sloPass"], valid)


def format_fixed_load_comparison(result):
    lines = ["Scope: target replica GPU residence through release; excludes unallocated/protected GPUs.",
             "Group | GPU energy estimate(J) [bounds] | Server output tokens | J/token estimate | SLO | Metering"]
    for row in result["rows"]:
        ratio = row["joulesPerOutputToken"]
        energy = ("~{:.3f} [{:.3f}, {:.3f}]".format(
            row["energyJ"], row["energyLowerJ"], row["energyUpperJ"])
                  if row["measurementPass"] else "N/A")
        lines.append("{} | {} | {:.0f} | {} | {} | {}".format(
            row["group"], energy, row["serverOutputTokens"],
            "~{:.9f}".format(ratio) if ratio is not None else "N/A",
            row["sloPass"], row["measurementPass"]))
    for group, delta in result["pVersusBaselines"].items():
        energy, ratio = delta["energyReductionPercent"], delta["jPerTokenReductionPercent"]
        lines.append("P vs {}: estimated energy reduction={}, J/token reduction={}, boundary-qualified={}".format(
            group, "{:+.3f}%".format(energy) if energy is not None else "UNQUALIFIED",
            "{:+.3f}%".format(ratio) if ratio is not None else "UNQUALIFIED",
            delta["boundaryQualifiedAdvantage"]))
    lines.append("Single-block descriptive comparison; no statistical savings claim.")
    return "\n".join(lines)

