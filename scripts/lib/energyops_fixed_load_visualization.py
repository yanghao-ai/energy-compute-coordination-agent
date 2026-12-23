"""Read-only presentation derived from persisted experiment evidence."""

import json
import copy
import contextlib
import math
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile

from energyops_fixed_load_comparison import (
    RESIDENT_SCOPE, fixed_load_comparison_result, fixed_load_instant,
)


@contextlib.contextmanager
def evidence_ledger(path):
    # WAL-mode readers may need writable sidecars even with mode=ro.
    with tempfile.TemporaryDirectory(prefix="energyops-ledger-") as directory:
        snapshot = Path(directory) / "ledger.db"
        shutil.copyfile(path, snapshot)
        wal = Path(str(path) + "-wal")
        if wal.is_file():
            shutil.copyfile(wal, Path(str(snapshot) + "-wal"))
        connection = sqlite3.connect(snapshot.as_uri() + "?mode=ro", uri=True)
        try:
            yield connection
        finally:
            connection.close()


def fixed_load_analysis(summary, cfg, samples):
    """Export measured trends without substituting pool-wide energy for target energy."""
    t0 = fixed_load_instant(summary.get("t0"))
    begin = fixed_load_instant(summary.get("windowStartedAt"))
    end = fixed_load_instant(summary.get("windowEndedAt"))
    service = []
    for sample in samples:
        at = fixed_load_instant(sample["at"])
        if t0 is None or at < t0 or end is not None and at > end:
            continue
        pods = sample.get("pods")
        quality = sample.get("quality")
        service.append({
            "at": sample["at"], "tSeconds": round(at - t0, 6),
            "quality": quality if quality and quality.get("expected", 0) > 0 else None,
            "running": sum(p["running"] for p in pods)
                if pods and all("running" in p for p in pods) else None,
            "waiting": sum(p["waiting"] for p in pods)
                if pods and all("waiting" in p for p in pods) else None})
    decision = summary.get("decision")
    if decision:
        # Do not expose host paths from the original profile provenance.
        decision = {key: decision.get(key) for key in
                    ("outcome", "reason", "initialReplicas", "targetReplicas", "qps",
                     "referenceQps", "decisionCompletedAt")}
        decision["candidates"] = [
            {"replicas": c["replicas"], "eligible": c["eligible"], "reason": c["reason"],
             "joulesPerOutputToken": (c.get("window") or {}).get("joulesPerOutputToken")}
            for c in summary["decision"].get("candidates") or []]
    analysis = {
        "decision": decision, "slo": cfg.get("slo"),
        "windowStartedAt": summary.get("windowStartedAt") if begin is not None else None,
        "windowEndedAt": summary.get("windowEndedAt") if end is not None else None,
        "serviceSeries": service,
        "energySeries": {"status": "unavailable", "reason": "Missing valid target-residency energy evidence.",
                         "points": []}}
    if (summary.get("energyScope") != RESIDENT_SCOPE or not summary.get("energyValid") or
            begin is None or end is None or t0 is None):
        return analysis
    measured = [s for s in samples if fixed_load_instant(s["startedAt"]) >= begin and
                fixed_load_instant(s["at"]) <= end]
    try:
        if (len(measured) < 2 or fixed_load_instant(measured[0]["startedAt"]) != begin or
                fixed_load_instant(measured[-1]["at"]) != end):
            raise ValueError("Measurement boundaries are missing from the observation ledger.")
        protocol = cfg["protocol"]
        padding = (protocol["maxSourceAge"] + protocol["maxReadSkew"]) / 1e9
        pool = summary["gpuUUIDs"]
        lower = upper = 0.0
        points = [{"at": measured[0]["at"],
                   "tSeconds": round(fixed_load_instant(measured[0]["at"]) - t0, 6),
                   "energyJ": 0.0, "energyLowerJ": 0.0, "energyUpperJ": 0.0,
                   "averageWatts": None}]
        # Replay the interval attribution in MeasureFixedLoadResidentEnergy.
        # All neighboring samples participate, including source-age/read-skew padding.
        for i in range(1, len(measured)):
            previous, current = measured[i-1], measured[i]
            seconds = fixed_load_instant(current["at"]) - fixed_load_instant(previous["at"])
            if not 0 < seconds <= protocol["maxSourceAge"] / 1e9:
                raise ValueError("Energy samples are unordered or exceed the source-age bound.")
            interval_lower = interval_upper = 0.0
            for gpu in pool:
                delta = current["energyJ"][gpu] - previous["energyJ"][gpu]
                if not math.isfinite(delta) or delta < 0:
                    raise ValueError("Missing or reset GPU energy counter.")
                owned = unowned = False
                owner = None
                for j, sample in enumerate(measured):
                    if j not in (i, i-1) and (
                            fixed_load_instant(sample["at"]) <
                            fixed_load_instant(previous["startedAt"]) - padding or
                            fixed_load_instant(sample["startedAt"]) >
                            fixed_load_instant(current["at"]) + padding):
                        continue
                    for key in ("gpuAllocationsBefore", "gpuAllocationsAfter"):
                        uid = sample[key].get(gpu)
                        if uid:
                            if owner is not None and owner != uid:
                                unowned = True
                            owner, owned = uid, True
                        else:
                            unowned = True
                if owned:
                    interval_upper += delta
                    if not unowned:
                        interval_lower += delta
            lower += interval_lower
            upper += interval_upper
            points.append({
                "at": current["at"], "tSeconds": round(fixed_load_instant(current["at"]) - t0, 6),
                "energyJ": (lower + upper) / 2, "energyLowerJ": lower, "energyUpperJ": upper,
                "averageWatts": (interval_lower + interval_upper) / 2 / seconds})
        if not (math.isclose(lower, summary["energyLowerJ"], rel_tol=1e-8, abs_tol=1e-5) and
                math.isclose(upper, summary["energyUpperJ"], rel_tol=1e-8, abs_tol=1e-5) and
                math.isclose((lower + upper) / 2, summary["energyJ"], rel_tol=1e-8, abs_tol=1e-5)):
            raise ValueError("Replayed energy does not match the sealed run summary.")
        analysis["energySeries"] = {"status": "available", "reason": None, "points": points}
    except (KeyError, TypeError, ValueError):
        analysis["energySeries"]["reason"] = "Observation energy could not be reconciled with the run summary."
    return analysis


def fixed_load_group_visualization(path, *, include_power_priority=False):
    path = Path(path)
    summary = json.loads(path.read_bytes())
    cfg = json.loads((path.parent / "input.json").read_bytes())
    group, t0 = summary.get("group", "P"), fixed_load_instant(summary.get("t0"))
    groups = ("P", "F", "K", "G", "V", "W", "A") + (("Z", "R") if include_power_priority else ())
    if group not in groups or group != (cfg.get("group") or "P"):
        raise ValueError("visualization group is not bound to its input")
    run_id = cfg["request"]["runID"]
    if cfg.get("comparisonID") != summary.get("comparisonID"):
        raise ValueError("visualization comparison identity differs")
    samples = []
    ledger = path.parent / "ledger.db"
    if ledger.is_file():
        with evidence_ledger(ledger) as connection:
            samples = [json.loads(row[0]) for row in connection.execute(
                "SELECT details_json FROM audit_events WHERE event_type="
                "'fixed-load-live/observation' ORDER BY id")]

    def relative(at):
        instant = fixed_load_instant(at)
        return round(instant - t0, 6) if instant is not None and t0 is not None else None

    def elapsed(begin, end):
        a, b = fixed_load_instant(begin), fixed_load_instant(end)
        return round(b - a, 6) if a is not None and b is not None and b >= a else None

    points, controllers, owned_hpas = [], {}, set()
    for sample in samples:
        at = sample["at"]
        before, after = sample.get("gpuAllocationsBefore"), sample.get("gpuAllocationsAfter")
        residence = isinstance(before, dict) and isinstance(after, dict)
        observed_at = sample.get("deploymentObservedAt")
        if fixed_load_instant(observed_at) is None:
            observed_at = sample["startedAt"]
            desired_source = "legacy-acquisition-approximation"
        else:
            desired_source = "deployment-read"
        points.append({
            "at": at, "tSeconds": relative(at), "acquisitionStartedAt": sample["startedAt"],
            "desiredObservedAt": observed_at, "desiredTimeSource": desired_source,
            "desiredReplicas": sample["deploymentDesired"],
            "readyReplicas": (sum(bool(p.get("ready")) and not p.get("deleting", False)
                                  for p in sample["pods"]) if sample.get("pods") is not None else None),
            "readySource": "pod-ready-and-service-endpoint",
            "residentGPUCount": len(after) if residence and before == after else None,
            "residentGPUCountBounds": [min(len(before), len(after)), max(len(before), len(after))]
                if residence else None,
            "gpuAllocationsBefore": before, "gpuAllocationsAfter": after,
            "gpuReleaseProofs": sample.get("gpuReleases") or []})
        native = sample.get("nativeKeda") or {}
        hpa = native.get("hpa") or {}
        meta, status = hpa.get("metadata", {}), hpa.get("status", {})
        if (group in ("K", "G", "V", "W") and native.get("hpaUID") and native["hpaUID"] == meta.get("uid") and
                meta.get("annotations", {}).get("energyops/run-id") == run_id):
            owned_hpas.add(native["hpaUID"])
            scaled_at = status.get("lastScaleTime")
            desired = status.get("desiredReplicas")
            if fixed_load_instant(scaled_at) is not None and desired is not None:
                controllers[(fixed_load_instant(scaled_at), desired)] = {
                    "at": scaled_at, "tSeconds": relative(scaled_at), "toReplicas": desired,
                    "source": "hpa-status-lastScaleTime", "hpaUID": native["hpaUID"],
                    "timeResolutionSeconds": 1}
    event_path = path.parent / "native-scale-events.json"
    if group in ("K", "G", "V", "W") and event_path.is_file():
        for event in json.loads(event_path.read_bytes())["items"]:
            match = re.match(r"New size: (\d+);", event.get("message", ""))
            at = event.get("lastTimestamp") or event.get("eventTime")
            if (event.get("reason") == "SuccessfulRescale" and match and
                    event.get("involvedObject", {}).get("uid") in owned_hpas and
                    event.get("source", {}).get("component") == "horizontal-pod-autoscaler" and
                    fixed_load_instant(at) is not None):
                desired = int(match[1])
                controllers[(fixed_load_instant(at), desired)] = {
                    "at": at, "tSeconds": relative(at), "toReplicas": desired,
                    "source": "hpa-SuccessfulRescale-event",
                    "hpaUID": event["involvedObject"]["uid"], "timeResolutionSeconds": 1}
    controllers = sorted((v for v in controllers.values() if v["tSeconds"] is not None
                          and v["tSeconds"] >= 0), key=lambda v: fixed_load_instant(v["at"]))
    if t0 is not None:
        before = [p for p in points if fixed_load_instant(p["at"]) <= t0]
        points = before[-1:] + [p for p in points if fixed_load_instant(p["at"]) > t0]
    else:
        points = []
    changes = [i for i in range(1, len(points))
               if points[i]["desiredReplicas"] != points[i-1]["desiredReplicas"]]
    actions = []
    request_at = summary.get("scaleRequestedAt")
    request_at = request_at if fixed_load_instant(request_at) is not None else None
    for number, index in enumerate(changes):
        previous, current = points[index-1], points[index]
        old, target = previous["desiredReplicas"], current["desiredReplicas"]
        end = changes[number+1] if number+1 < len(changes) else len(points)
        following = points[index:end]
        ready = next((p for p in following if p["readyReplicas"] == target), None)
        origin = next((p for p in reversed(points[:index])
                       if len(p.get("gpuAllocationsBefore") or {}) >= old), previous)
        origin_uids = set((origin.get("gpuAllocationsBefore") or {}).values())

        def release_proven(point):
            departed = origin_uids - set((point.get("gpuAllocationsAfter") or {}).values())
            proofs = {p["uid"] for p in point["gpuReleaseProofs"] if
                      p.get("gpuProcessesGone") is True and p.get("containerState") in
                      ("absent", "exited", "dead") and p.get("sha256") and
                      fixed_load_instant(p.get("at")) is not None and
                      fixed_load_instant(p["at"]) <= fixed_load_instant(point["at"])}
            return (old > target and point["residentGPUCount"] == target and
                    len(departed & proofs) >= old - target)

        released = next((p for p in following if release_proven(p)), None)
        controller = next((e for e in reversed(controllers) if e["toReplicas"] == target and
                           fixed_load_instant(previous["desiredObservedAt"]) - 1 <=
                           fixed_load_instant(e["at"]) <= fixed_load_instant(current["at"])), None)
        requested = (request_at if group == "P" and number == 0 and
                     fixed_load_instant(request_at) is not None and
                     (summary.get("decision") or {}).get("targetReplicas") == target and
                     fixed_load_instant(request_at) <= fixed_load_instant(current["at"]) else None)
        ready_at, released_at = (ready["at"] if ready else None), (released["at"] if released else None)
        controller_at = controller["at"] if controller else None
        actions.append({
            "id": number + 1, "direction": "down" if target < old else "up",
            "fromReplicas": old, "toReplicas": target,
            "requestAt": requested, "controllerScaleAt": controller_at,
            "decisionAt": (summary.get("decision") or {}).get("decisionCompletedAt") if requested else None,
            "approvedAt": summary.get("approvedAt") if requested else None,
            "controllerEvidence": controller,
            "desiredObservedAt": current["desiredObservedAt"],
            "desiredChangeObservedWithin": {
                "after": previous["desiredObservedAt"], "by": current["desiredObservedAt"]},
            "readyObservedAt": ready_at, "gpuReleaseObservedAt": released_at,
            "desiredFromT0Seconds": relative(current["desiredObservedAt"]),
            "readyFromT0Seconds": relative(ready_at), "gpuReleaseFromT0Seconds": relative(released_at),
            "requestToReadySeconds": elapsed(requested, ready_at),
            "controllerScaleToReadySeconds": elapsed(controller_at, ready_at),
            "observedDesiredToReadySeconds": elapsed(current["desiredObservedAt"], ready_at),
            "requestToGPUReleaseSeconds": elapsed(requested, released_at),
            "controllerScaleToGPUReleaseSeconds": elapsed(controller_at, released_at),
            "observedDesiredToGPUReleaseSeconds": elapsed(current["desiredObservedAt"], released_at),
            "status": ("completed" if ready and (target > old or released) else
                       "superseded" if end < len(points) else "incomplete"),
            "missingEvidence": ([] if ready else ["target Ready not observed before the next action/end"]) +
                ([] if target > old or released else ["target GPU release not observed; no Pod-deletion fallback"])})
    down = [a for a in actions if a["direction"] == "down"]
    known = t0 is not None and len(points) >= 2
    complete = summary.get("chainPass") is True and summary.get("cleanupComplete") is True
    requested_without_change = group == "P" and request_at is not None and not actions
    status = ("unavailable" if not known else "no-action" if not actions and complete else
              "completed" if actions and all(a["status"] == "completed" for a in actions) else "incomplete")
    if requested_without_change or group == "F" and actions:
        status = "incomplete"
    energy_valid = summary.get("energyScope") == RESIDENT_SCOPE and summary.get("energyValid") is True
    target = cfg["request"].get("target") or {}
    deployment = ({**{key: target[key] for key in ("clusterID", "namespace", "name", "uid")},
                   "servedModel": cfg.get("servedModel") or None}
                  if all(isinstance(target.get(key), str) and target[key].strip()
                         for key in ("clusterID", "namespace", "name", "uid")) else None)
    return {
        "schemaVersion": "fixed-load-group-visualization-v1", "group": group, "runID": run_id,
        **({"deployment": deployment} if deployment else {}),
        "comparisonID": summary.get("comparisonID"), "t0": summary.get("t0"),
        "initialReplicas": cfg["request"]["initialReplicas"], "qps": cfg["request"]["qps"],
        "formalSeconds": cfg["request"]["taskSeconds"], "finalReplicas": summary.get("finalReplicas"),
        **({"gpuPolicy": cfg.get("nativeGPU")} if group == "G" else {}),
        **({"kvPolicy": cfg.get("nativeKV")} if group == "V" else {}),
        **({"powerPolicy": cfg.get("nativePower")} if group == "W" else {}),
        "metrics": {"energyScope": RESIDENT_SCOPE, "energyValid": energy_valid,
                    "energyJ": summary.get("energyJ") if energy_valid else None,
                    "energyLowerJ": summary.get("energyLowerJ") if energy_valid else None,
                    "energyUpperJ": summary.get("energyUpperJ") if energy_valid else None,
                    "joulesPerOutputToken": summary.get("joulesPerOutputToken") if energy_valid else None,
                    "serverOutputTokens": summary.get("serverOutputTokens"), "quality": summary.get("quality"),
                    "chainPass": summary.get("chainPass"), "sloPass": summary.get("sloPass"),
                    "cleanupComplete": summary.get("cleanupComplete"), "error": summary.get("error")},
        "analysis": fixed_load_analysis(summary, cfg, samples),
        "timeline": points, "controllerEvents": controllers, "actions": actions,
        "unobservedRequestAt": request_at if requested_without_change else None,
        "scaling": {"status": status, "downscaleCount": len(down) if known else None,
                    "firstDownscaleFromT0Seconds": down[0]["desiredFromT0Seconds"] if down else None,
                    "lastDownscaleReadyFromT0Seconds": down[-1]["readyFromT0Seconds"] if down else None,
                    "lastGPUReleaseFromT0Seconds": down[-1]["gpuReleaseFromT0Seconds"] if down else None},
        "limitations": [
            "Times are seconds relative to t0; Ready/release are observations, not exact event times.",
            "HPA controller times are not API request timestamps; their resolution is one second.",
            "GPU release requires allocation snapshots, never Pod disappearance or stopped tokens.",
            "Overlapping actions are censored at the next desired change; missing durations remain null.",
            "Preparation before t0 is excluded; no-action durations are null, not zero."]}


def fixed_load_visualization(paths, *, expected_groups=None):
    groups = [fixed_load_group_visualization(path) for path in paths]
    if len({g["group"] for g in groups}) != len(groups) or len({g["comparisonID"] for g in groups}) != 1:
        raise ValueError("visualization groups have duplicate or different identities")
    expected_groups = expected_groups or (["P", "F", "K", "G"] if any(
        g["group"] == "G" for g in groups) else ["P", "F", "K"])
    versioned = "G" in expected_groups or "V" in expected_groups or "W" in expected_groups
    return {"schemaVersion": "fixed-load-visualization-v2" if versioned else "fixed-load-pfk-visualization-v1",
            "comparisonID": groups[0]["comparisonID"],
            **({"expectedGroups": expected_groups} if versioned else {}),
            "groups": groups,
            "completeGroupSet": {g["group"] for g in groups} == set(expected_groups)}


_UNSET_COMPARISON = object()


def fixed_load_result_bundle(paths, *, comparison_result=_UNSET_COMPARISON, expected_groups=None):
    paths = list(paths)
    visualization = fixed_load_visualization(paths, expected_groups=expected_groups)
    comparison, error = None, None
    if comparison_result is not _UNSET_COMPARISON:
        comparison = copy.deepcopy(comparison_result)
    else:
        comparison, error = fixed_load_comparison_result(paths)
    if comparison is not None:
        comparison["visualizationFile"] = "visualization.json"
    return {"visualization": visualization,
            "comparison": comparison,
            "audit": None,
            "source": {"kind": "bundled-import", "label": Path(paths[0]).parent.parent.name},
            **({"comparisonError": error} if error else {})}


def format_fixed_load_scaling(group):
    scaling = group["scaling"]
    if not group["actions"]:
        return "{} scaling: {}; durations=N/A".format(group["group"], scaling["status"])
    lines = []
    for action in group["actions"]:
        def display(value):
            return "{:.3f}s".format(value) if value is not None else "N/A"
        lines.append("{} {} {}->{}: desired(t0+)={}, Ready(t0+)={}, GPU-release(t0+)={}, "
                     "request->Ready={}, HPA-scale->Ready={} [{}]".format(
                         group["group"], action["direction"], action["fromReplicas"], action["toReplicas"],
                         display(action["desiredFromT0Seconds"]), display(action["readyFromT0Seconds"]),
                         display(action["gpuReleaseFromT0Seconds"]), display(action["requestToReadySeconds"]),
                         display(action["controllerScaleToReadySeconds"]), action["status"]))
    return "\n".join(lines)

