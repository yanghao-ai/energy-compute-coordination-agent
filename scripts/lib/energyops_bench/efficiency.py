"""Qualified energy calibration at measured operating points, without interpolation."""
import math

from . import workload


def positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def point_for(config, trial, results):
    repetitions = config["protocol"]["repeats"]
    cells = [results[identity] for identity in trial["cells"]]
    reasons, observations = [], []
    if len(cells) != repetitions:
        reasons.append("incomplete prescribed repeat set")
    for cell in cells:
        energy, stats = cell.get("energy", {}), cell.get("stats", {})
        identity = cell["id"]
        if (cell["status"] != "pass" or not cell.get("servicePass") or not cell.get("capacityPass")):
            reasons.append(identity + ": SLO/queue classification is not confirmed pass")
        if (not energy.get("valid") or not positive(energy.get("totalJ"))
                or not positive(energy.get("durationSeconds"))):
            reasons.append(identity + ": missing, invalid or nonpositive energy window")
        if not stats.get("tokenUsageComplete") or not positive(stats.get("totalOutputTokens")):
            reasons.append(identity + ": incomplete output usage")
        observations.append({
            "id": identity, "status": cell["status"],
            "servicePass": cell.get("servicePass", False), "capacityPass": cell.get("capacityPass", False),
            "energyValid": energy.get("valid", False), "energyJ": energy.get("totalJ"),
            "accountingSeconds": energy.get("durationSeconds"),
            "inputTokens": stats.get("totalInputTokens"), "outputTokens": stats.get("totalOutputTokens"),
            "successRate": stats.get("successRate"), "goodputRatio": stats.get("goodputRatio"),
            "ttftP99Ms": stats.get("p99TtftMs"), "tpotP99Ms": stats.get("p99TpotMs"),
            "traceSHA256": cell["traceSHA256"], "errors": cell.get("errors", []),
            "energyIssues": energy.get("errors", [])})
    valid = not reasons
    joules = sum(c["energy"]["totalJ"] for c in cells) if valid else None
    tokens = sum(c["stats"]["totalOutputTokens"] for c in cells) if valid else None
    seconds = sum(c["energy"]["durationSeconds"] for c in cells) if valid else None
    if valid and not all(positive(v) for v in (joules, tokens, seconds)):
        valid = False
        reasons.append("aggregate measurement overflow or nonpositive totals")
        joules = tokens = seconds = None
    joules_per_token = joules / tokens if valid else None
    tokens_per_joule = tokens / joules if valid else None
    tokens_per_second = tokens / seconds if valid else None
    if valid and not all(positive(v) for v in (joules_per_token, tokens_per_joule, tokens_per_second)):
        valid = False
        reasons.append("nonfinite or nonpositive calibration ratio")
        joules = tokens = seconds = joules_per_token = tokens_per_joule = tokens_per_second = None
    return {
        "qps": trial["qps"], "phase": trial["phase"], "capacityStatus": trial["status"],
        "calibrationValid": valid, "invalidReasons": reasons,
        "measurementSeconds": config["protocol"]["measurementSeconds"],
        "requiredRepeats": repetitions, "observations": observations,
        "energyJ": joules, "outputTokens": tokens, "accountingSeconds": seconds,
        "joulesPerOutputToken": joules_per_token, "tokensPerJoule": tokens_per_joule,
        "outputTokensPerSecond": tokens_per_second}


def profile_for(planned, layouts, results):
    config = planned["config"]
    summaries = []
    for layout in layouts:
        points = [point_for(config, trial, results)
                  for trial in layout.get("calibrationTrials", layout["trials"])]
        summaries.append({"layout": layout["layout"], "points": points})
    result = {
        "version": "energyops-measured-energy-profile-v1", "capacityPlanDigest": planned["digest"],
        "workloadDigest": planned["workloadDigest"], "boundaries": planned["boundaries"],
        "protocol": config["protocol"], "slo": config["slo"], "layouts": summaries,
        "completeCurve": False, "interpolation": "none", "selectionUse": "record-and-verification-only",
        "eligibleForAutomaticScaling": False,
        "measurementBoundary": "idle baseline after warmup through cohort completion and idle drain",
        "includesIdleDrain": True, "excludesWarmup": True,
        "limitations": [
            ("Only capacity-search operating points are calibrated; unmeasured rates remain absent."
             if "energyMatrix" not in config else
             "The shared finite QPS grid is measured without interpolation; unresolved cells remain explicit."),
            "Configured GPU accounting includes all declared GPUs, not active-replica-exclusive energy by inference.",
            "TPOT is a whole-response estimate; outputTokensPerSecond uses the complete energy accounting window.",
            "Nonpositive energy is not accepted as an efficiency calibration.",
            "This evidence does not authorize scaling or replace the existing fixed-load controller profile."]}
    result["digest"] = workload.digest(result)
    return result
