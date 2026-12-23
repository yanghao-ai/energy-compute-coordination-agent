"""Read-only dynamic-run presentation; never invokes a runner or changes evidence."""

import datetime as dt
import copy
import hashlib
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import sys
import tempfile

from energyops_dynamic_load import validate_stages
from energyops_fixed_load_visualization import evidence_ledger, fixed_load_group_visualization
from energyops_priority import formal_priority_run, priority_scheduling
from energyops_runtime import reason

VERSION = "energyops-dynamic-dashboard-v1"
GROUPS = ("P", "F", "K", "V", "A", "W", "G")
COMPARISON_LIMIT = 4


def load(path):
    return json.loads(Path(path).read_bytes())


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def instant(value):
    if not isinstance(value, str) or value.startswith("0001-"):
        return None
    try:
        normalized = re.sub(r"\.(\d+)", lambda match: "." + (match[1] + "000000")[:6], value)
        return dt.datetime.fromisoformat(normalized.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def timestamp(value):
    return value if instant(value) is not None else None


def initial_observation(visual, summary):
    baseline = instant((summary.get("acquisitionBoundary") or {}).get("baselineCompletedAt"))
    if baseline is None:
        return None
    for point in visual["timeline"]:
        if point["tSeconds"] < 0 and instant(point.get("at")) == baseline:
            return {key: point.get(key) for key in
                    ("at", "tSeconds", "desiredReplicas", "readyReplicas", "residentGPUCount",
                     "residentGPUCountBounds")}
    return None


def percentile(values):
    return sorted(values)[math.ceil(len(values) * .99) - 1] if values else None


def cohort(trace, records, begin, end, slo):
    ids = {row["requestID"] for row in trace if begin <= row["atSeconds"] < end}
    rows = [row for key, row in records.items() if key in ids]
    successful = [row for row in rows if row.get("success") is True]
    good = [row for row in successful if row.get("ttftMs") is not None
            and row["ttftMs"] <= slo["ttftP99MaxMs"]
            and (row.get("tpotMs") is None or row["tpotMs"] <= slo["tpotP99MaxMs"])]
    expected = len(ids)
    return {
        "expected": expected, "completed": len(rows), "pending": expected - len(rows),
        "successRate": len(successful) / expected if expected else None,
        "goodputRate": len(good) / expected if expected else None,
        "ttftP99Ms": percentile([row["ttftMs"] for row in successful if row.get("ttftMs") is not None]),
        "tpotP99Ms": percentile([row["tpotMs"] for row in successful if row.get("tpotMs") is not None]),
    }


def lines(path):
    if not path.is_file():
        return []
    with path.open() as stream:
        return [json.loads(line) for line in stream if line.strip()]


def presentation_config(config):
    if config.get("dynamic"):
        return config
    result = copy.deepcopy(config)
    result["dynamic"] = {
        "arrivalMode": "fixed-qps",
        "qpsStages": [{"name": "fixed", "durationSeconds": config["request"]["taskSeconds"],
                       "startQps": config["request"]["qps"], "endQps": config["request"]["qps"]}],
    }
    return result


def completed_formal(summary):
    return summary.get("phase") == "finished" and instant(summary.get("t0")) is not None


def request_evidence(directory, config, summary, duration):
    trace_path = directory / "formal-trace-index.jsonl"
    trace = lines(trace_path)
    if len({row["requestID"] for row in trace}) != len(trace) or any(
            not row["requestID"].startswith("formal-request-")
            or not 0 <= row["atSeconds"] < duration for row in trace):
        raise ValueError("invalid or duplicate formal trace")
    boundary_path = directory / "formal-boundary.json"
    boundary = load(boundary_path) if boundary_path.is_file() else {}
    trace_verified = bool(trace and boundary.get("formalTraceID") == summary.get("formalTraceID")
                          and boundary.get("formalRequests") == summary.get("formalRequests") == len(trace)
                          and boundary.get("loadReset") is False
                          and instant(boundary.get("t0")) == instant(summary.get("t0")))
    reference = config.get("formalTrace")
    if reference and trace_verified:
        reference_path = Path(reference["id"])
        if not reference_path.is_file() or digest(reference_path) != reference["sha256"]:
            raise ValueError("sealed replay reference changed")
        if trace != lines(reference_path):
            raise ValueError("baseline does not replay the exact P request trace")
    records = {}
    formal_ids = {row["requestID"] for row in trace}
    for row in lines(directory / "requests.jsonl"):
        if row.get("requestID") in formal_ids:
            if row["requestID"] in records:
                raise ValueError("duplicate final formal request record")
            records[row["requestID"]] = row
    stages, offset = [], 0
    for stage in config["dynamic"]["qpsStages"]:
        end = offset + stage["durationSeconds"]
        stages.append({**stage, "beginSeconds": offset, "endSeconds": end,
                       "quality": cohort(trace, records, offset, end, config["slo"]) if trace_verified and records else None})
        offset = end
    offset = boundary.get("formalOffsetSeconds")
    arrivals = []
    if trace_verified and records:
        offered = [row["offeredAtSeconds"] - offset for row in records.values()
                   if isinstance(row.get("offeredAtSeconds"), (float, int))
                   and isinstance(offset, (float, int))]
        begin_at, end_at = instant(summary.get("t0")), instant(summary.get("windowEndedAt"))
        horizon = max(duration, math.ceil(end_at - begin_at) if begin_at is not None and end_at is not None else duration)
        horizon = max(horizon, math.ceil(max(offered, default=duration)))
        for at in range(horizon):
            arrivals.append({
                "tSeconds": at, "scheduledQps": sum(at <= row["atSeconds"] < at + 1 for row in trace),
                "recordedOfferedQps": sum(at <= value < at + 1 for value in offered) if offered else None})
    window, step = config["slo"]["window"] / 1e9, config["slo"]["step"] / 1e9
    quality_series = []
    if trace_verified and records:
        at = window
        while at <= duration:
            quality_series.append({"tSeconds": at, "beginSeconds": at - window,
                                   "quality": cohort(trace, records, at - window, at, config["slo"])})
            at += step
    return {"stages": stages, "arrivalSeries": arrivals, "qualitySeries": quality_series,
            "traceVerified": trace_verified,
            "formalTraceID": summary.get("formalTraceID") if trace_verified else None,
            "traceSHA256": digest(trace_path) if trace_verified else None,
            "formalRequests": len(trace) if trace_verified else None,
            "recordedRequests": len(records) if trace_verified else None}


def zeus_power_control(directory, config, summary):
    unavailable = {"status": "unavailable", "initialLimitsWatts": {}, "events": []}
    try:
        state = load(directory / "zeus-power/state.json")
        if not isinstance(state, dict):
            return unavailable
        rows = [json.loads(line) for line in (directory / "zeus-power/decisions.jsonl").read_text().splitlines() if line.strip()]
        base = instant(summary.get("t0"))
        original = state["original"]
        if (base is None or state.get("version") != "zeus-power-session-v1" or
                state.get("runID") != config["request"]["runID"] or not rows or
                not isinstance(original, dict) or not original or
                not set(original) <= set(summary.get("gpuUUIDs") or [])):
            return unavailable

        def limits(values):
            if (not isinstance(values, dict) or set(values) != set(original) or
                    any(type(value) is not int or value <= 0 for value in values.values())):
                raise ValueError("invalid physical GPU power limits")
            return {uuid: value / 1000 for uuid, value in values.items()}

        previous = limits(original)
        events, last_at = [], -math.inf
        for row in rows:
            at = row["at"]
            if type(at) not in (int, float) or not math.isfinite(at) or at < last_at:
                return unavailable
            current = limits(row["powerMilliwatts"])
            if not all(value == row["watts"] for value in current.values()):
                return unavailable
            if current != previous:
                events.append({"tSeconds": round(at - base, 6), "previousLimitsWatts": previous,
                               "limitsWatts": current, "kind": "decision", "timeSource": "decision-start"})
            previous, last_at = current, at
        if state.get("status") == "restored":
            at = state["restoredAt"]
            if (type(at) not in (int, float) or not math.isfinite(at) or at < last_at or
                    limits(state["expected"]) != limits(original)):
                return unavailable
            if previous != limits(original):
                events.append({"tSeconds": round(at - base, 6), "previousLimitsWatts": previous,
                               "limitsWatts": limits(original), "kind": "restoration",
                               "timeSource": "restoration-complete"})
        return {"status": "available", "initialLimitsWatts": limits(original), "events": events}
    except (OSError, ValueError, KeyError, TypeError):
        return unavailable


def export_attempt(directory, root, *, include_power_priority=False):
    summary_path, input_path = directory / "summary.json", directory / "input.json"
    before = {path: digest(path) for path in (summary_path, input_path, directory / "ledger.db",
                                             directory / "ledger.db-wal",
                                             directory / "requests.jsonl", directory / "formal-boundary.json",
                                             directory / "formal-trace-index.jsonl") if path.is_file()}
    config, summary = load(input_path), load(summary_path)
    group = summary.get("group")
    if group == "Z" and include_power_priority:
        before.update({path: digest(path) for path in (
            directory / "zeus-power/state.json", directory / "zeus-power/decisions.jsonl") if path.is_file()})
    if group == "R" and include_power_priority:
        paths = [directory / "preflight.json", directory / "priority-preflight.json"]
        label_path = (config.get("priority") or {}).get("labels", {}).get("id")
        if label_path:
            paths.append(Path(label_path))
        before.update({path: digest(path) for path in paths if path.is_file()})
    groups = GROUPS + (("Z", "R") if include_power_priority else ())
    if group not in groups or group != config.get("group"):
        raise ValueError("not a supported experiment run")
    if group == "Z" and (config.get("zeusCalibration") or
                         (config.get("zeusPower") or {}).get("sourceContract") != "zeus-max-slowdown-power-v1"):
        raise ValueError("Z display requires formal power optimization, not calibration")
    if group == "R" and (config.get("priority") or {}).get("sourceContract") != "vllm-native-priority-v1":
        raise ValueError("R display requires the native request-priority contract")
    if summary.get("comparisonID") != config.get("comparisonID") or summary.get("phase") != "finished":
        raise ValueError("dynamic run identity differs or is not finalized")
    config = presentation_config(config)
    duration = validate_stages(config["dynamic"]["qpsStages"], allow_steps=bool(config.get("formalTrace")))
    if duration != config["request"]["taskSeconds"]:
        raise ValueError("dynamic stage duration differs from task duration")
    evidence = request_evidence(directory, config, summary, duration)
    visual = (fixed_load_group_visualization(summary_path, include_power_priority=True)
              if group in ("Z", "R") else fixed_load_group_visualization(summary_path))
    base = instant(summary.get("t0"))
    end = instant(summary.get("windowEndedAt"))
    timeline = [{key: point.get(key) for key in
                 ("at", "tSeconds", "desiredReplicas", "readyReplicas", "residentGPUCount",
                  "residentGPUCountBounds")} for point in visual["timeline"]
                if base is not None and 0 <= point["tSeconds"] and
                (end is None or instant(point["at"]) <= end)]
    observed = []
    ledger = directory / "ledger.db"
    if ledger.is_file() and base is not None:
        with evidence_ledger(ledger) as db:
            for (raw,) in db.execute("SELECT details_json FROM audit_events WHERE "
                                    "event_type='fixed-load-live/observation' ORDER BY id"):
                sample = json.loads(raw)
                at = instant(sample.get("at"))
                if at is None or at < base or end is not None and at > end:
                    continue
                pods = sample.get("pods")
                load_observation = sample.get("load") or {}
                task_quality = sample.get("taskQuality")
                if not task_quality or task_quality.get("expected", 0) <= 0:
                    task_quality = None
                observed.append({"at": sample["at"], "tSeconds": round(at - base, 6),
                                 **{key: sum(row[key] for row in pods)
                                    if pods and all(row.get(key) is not None for row in pods) else None
                                    for key in ("running", "waiting")},
                                 "observedQps": sample.get("observedQps", load_observation.get("observedQps")),
                                 "quality": task_quality})
    decisions = []
    for action in summary.get("actions") or []:
        decision = action.get("decision") or {}
        decisions.append({key: action.get(key) for key in
                          ("id", "fromReplicas", "toReplicas", "observationAt", "observedQps",
                           "observedQpsSlope", "scaleRequestedAt", "readyObservedAt", "status")} | {
                              "predictedQps": decision.get("predictedQps"),
                              "protectedQps": decision.get("qps"),
                              "decisionAt": timestamp(decision.get("decisionCompletedAt"))})
    valid_energy = summary.get("energyValid") is True and summary.get("energyScope") == "target-gpu-residency-v2"
    quality = summary.get("quality")
    if not quality or quality.get("expected", 0) <= 0 or base is None:
        quality = None
    relative = str(directory.relative_to(root))
    file_id = "attempt-" + hashlib.sha256(relative.encode()).hexdigest()
    error = summary.get("error")
    if error:
        error = error.replace(str(root), "[archive]")
    result = {
        "id": file_id, "group": group, "runID": config["request"]["runID"],
        "comparisonID": summary["comparisonID"], "t0": timestamp(summary.get("t0")),
        "initialReplicas": config["request"]["initialReplicas"],
        "finalReplicas": summary.get("finalReplicas") if base is not None else None,
        "finalReadyReplicas": summary.get("finalReadyReplicas") if base is not None else None,
        "formalSeconds": duration, "drainSeconds": config["request"]["drainSeconds"],
        "arrivalMode": config["dynamic"].get("arrivalMode", "unrecorded"),
        "deployment": {**config["request"]["target"], "servedModel": config.get("servedModel")},
        "slo": config["slo"], "control": {key: config["dynamic"].get(key) for key in
                                       ("scaleUpLookahead", "reevalCooldown", "observationWindow")},
        "metrics": {**{key: summary.get(key) for key in ("chainPass", "sloPass", "cleanupComplete")},
                    "energyValid": valid_energy, "error": error, "quality": quality,
                    **{key: summary.get(key) if valid_energy else None for key in
                       ("energyJ", "energyLowerJ", "energyUpperJ", "joulesPerOutputToken")},
                    "serverOutputTokens": summary.get("serverOutputTokens") if valid_energy else None},
        "windowStartedAt": timestamp(summary.get("windowStartedAt")),
        "windowEndedAt": timestamp(summary.get("windowEndedAt")),
        "timeline": timeline, "initialObservation": initial_observation(visual, summary),
        "serviceSeries": observed,
        "energySeries": visual["analysis"]["energySeries"],
        "actions": [{key: action.get(key) for key in
                     ("id", "fromReplicas", "toReplicas", "desiredFromT0Seconds",
                      "readyFromT0Seconds", "gpuReleaseFromT0Seconds", "status")}
                    for action in visual["actions"]], "decisions": decisions,
        "evidence": {"summarySHA256": before[summary_path], "inputSHA256": before[input_path],
                     "ledgerSHA256": before.get(ledger),
                     "requestsSHA256": before.get(directory / "requests.jsonl"),
                     "boundarySHA256": before.get(directory / "formal-boundary.json")},
        **evidence}
    if group == "Z":
        result["powerControl"] = zeus_power_control(directory, config, summary)
        result["evidence"].update({
            "powerStateSHA256": before.get(directory / "zeus-power/state.json"),
            "powerDecisionsSHA256": before.get(directory / "zeus-power/decisions.jsonl"),
        })
    if group == "R":
        result["priorityScheduling"] = priority_scheduling(
            directory, config, summary, trace_verified=evidence["traceVerified"],
            arrival_horizon=len(evidence["arrivalSeries"]))
        result["evidence"].update({"priorityPreflightSHA256": before.get(directory / "priority-preflight.json"),
                                   "routePreflightSHA256": before.get(directory / "preflight.json"),
                                   "priorityLabelsSHA256": before.get(Path(label_path)) if label_path else None})
    if any(digest(path) != value for path, value in before.items()):
        raise ValueError("evidence changed during export")
    return result


def export_dynamic(root, *, finalized_only=False, attempt_cache=None, all_formal=False,
                   include_power_priority=False):
    root = Path(root).resolve(strict=True)
    rounds, skipped, seen = {}, [], {}
    legacy = root / "dynamic"
    paths = sorted(root.rglob("summary.json"), key=lambda path: (
        not (all_formal and path.is_relative_to(legacy)), str(path)))
    for summary_path in paths:
        directory = summary_path.parent
        if summary_path.is_symlink() or any(parent.is_symlink() for parent in
                                           (directory, directory / "input.json")):
            continue
        try:
            config = load(directory / "input.json")
            summary = load(summary_path)
            if include_power_priority and summary.get("group") == "R" and not formal_priority_run(summary, config):
                continue
            if include_power_priority and config.get("zeusCalibration"):
                continue
            if all_formal and not completed_formal(summary):
                continue
            if not all_formal and not config.get("dynamic"):
                continue
            if finalized_only and summary.get("phase") != "finished":
                continue
            identity_root = legacy if all_formal and directory.is_relative_to(legacy) else root
            stamp = (include_power_priority, finalized_fingerprint(directory, all_formal=all_formal)) if attempt_cache is not None else None
            cached = attempt_cache.get(directory) if attempt_cache is not None else None
            if cached is not None and cached[0] == stamp:
                attempt = copy.deepcopy(cached[1])
            else:
                attempt = (export_attempt(directory, identity_root, include_power_priority=True)
                           if include_power_priority else export_attempt(directory, identity_root))
                if attempt_cache is not None:
                    attempt_cache[directory] = (stamp, copy.deepcopy(attempt))
            if all_formal:
                identity = (attempt["comparisonID"], attempt["runID"],
                            json.dumps(attempt["deployment"], sort_keys=True))
                evidence = attempt["evidence"]
                if identity in seen:
                    if seen[identity] != evidence:
                        raise ValueError("duplicate run identity has conflicting evidence")
                    continue
                seen[identity] = evidence
            identity = attempt["comparisonID"]
            round_id = "dynamic-" + hashlib.sha256(identity.encode()).hexdigest()
            round_value = rounds.setdefault(round_id, {"id": round_id, "comparisonID": identity,
                                                       "attempts": [], "startedAt": None})
            attempt["_order"] = summary_path.stat().st_mtime_ns
            round_value["attempts"].append(attempt)
        except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as exc:
            # The message can contain paths, so only the terminal shows it.
            print(f"Skipped {directory}: {reason(exc)}", file=sys.stderr, flush=True)
            skipped.append({"source": str(directory.relative_to(root)), "reason": type(exc).__name__})
    for value in rounds.values():
        value["attempts"].sort(key=lambda attempt: (attempt.pop("_order"), attempt["id"]))
        starts = [attempt["t0"] for attempt in value["attempts"] if attempt["t0"]]
        value["startedAt"] = min(starts, key=instant) if starts else None
        value["defaults"] = [next(attempt["id"] for attempt in reversed(value["attempts"])
                                  if attempt["group"] == group)
                             for group in ("P", "K", "V", "A", "F", "W", "G", "Z", "R") if any(
                                 attempt["group"] == group for attempt in value["attempts"])][:COMPARISON_LIMIT]
        if len(value["defaults"]) < 2:
            value["defaults"] = [attempt["id"] for attempt in value["attempts"][-COMPARISON_LIMIT:]]
    ordered = sorted(rounds.values(), key=lambda value: instant(value["startedAt"]) or 0, reverse=True)
    return {"schemaVersion": VERSION,
            "exportedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            "rounds": ordered, "skipped": skipped}


def export_dynamic_sources(roots, **options):
    roots = list(dict.fromkeys(Path(root).resolve(strict=True) for root in roots))
    if not roots or any(left != right and left.is_relative_to(right) for left in roots for right in roots):
        raise ValueError("archive roots must be nonempty and must not overlap")
    rounds, skipped, attempts = {}, [], set()
    for root in roots:
        snapshot = export_dynamic(root, **options)
        for value in snapshot["rounds"]:
            if value["id"] in rounds or any(attempt["id"] in attempts for attempt in value["attempts"]):
                raise ValueError("archive roots contain conflicting display identities")
            rounds[value["id"]] = value
            attempts.update(attempt["id"] for attempt in value["attempts"])
        skipped.extend({**entry, "source": f"{root}: {entry['source']}"} for entry in snapshot["skipped"])
    return {"schemaVersion": VERSION, "exportedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            "rounds": sorted(rounds.values(), key=lambda value: instant(value["startedAt"]) or 0, reverse=True),
            "skipped": skipped}


def write_snapshot(data, destination):
    destination = Path(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    descriptor, staging = tempfile.mkstemp(prefix=".dynamic-", dir=destination.parent)
    try:
        with os.fdopen(descriptor, "w") as stream:
            json.dump(data, stream, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(staging, destination)
        directory = os.open(destination.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        if os.path.exists(staging):
            os.unlink(staging)
    return data


def write_export(root, destination):
    return write_snapshot(export_dynamic(root), destination)


def finalized_fingerprint(root, *, all_formal=False):
    entries = []
    for summary in sorted(Path(root).resolve(strict=True).rglob("summary.json")):
        config_path = summary.parent / "input.json"
        if summary.is_symlink() or summary.parent.is_symlink() or config_path.is_symlink():
            continue
        files = {summary, config_path}
        try:
            summary_value = load(summary)
            if summary_value.get("phase") != "finished" or all_formal and not completed_formal(summary_value):
                continue
            config = load(config_path)
            if config.get("group") == "Z":
                files.update(summary.parent / name for name in (
                    "zeus-power/state.json", "zeus-power/decisions.jsonl"))
            if config.get("group") == "R":
                files.update(summary.parent / name for name in ("preflight.json", "priority-preflight.json"))
                labels = (config.get("priority") or {}).get("labels", {}).get("id")
                if labels:
                    files.add(Path(labels))
            if not all_formal and not config.get("dynamic"):
                continue
            files.update(summary.parent / name for name in (
                "ledger.db", "ledger.db-wal", "requests.jsonl", "formal-boundary.json",
                "formal-trace-index.jsonl", "native-scale-events.json"))
            reference = (config.get("formalTrace") or {}).get("id")
            if reference:
                files.add(Path(reference))
        except (OSError, ValueError, TypeError):
            pass
        for path in sorted(files):
            try:
                stat = path.stat()
                entries.append((str(path), stat.st_size, stat.st_mtime_ns))
            except OSError:
                entries.append((str(path), None, None))
    return tuple(entries)


def refresh_export(root, destination, *, attempt_cache=None, all_formal=False,
                   include_power_priority=False, additional_roots=()):
    destination = Path(destination)
    previous_bytes = destination.read_bytes() if destination.exists() else None
    previous = json.loads(previous_bytes) if previous_bytes is not None else None
    options = dict(finalized_only=True, attempt_cache=attempt_cache, all_formal=all_formal,
                   include_power_priority=include_power_priority)
    current = (export_dynamic_sources([root, *additional_roots], **options) if additional_roots
               else export_dynamic(root, **options))
    if previous is not None:
        if previous.get("schemaVersion") != VERSION:
            raise ValueError("existing display snapshot has an unsupported schema")
        known = {(row["id"], attempt["id"]) for row in previous["rounds"] for attempt in row["attempts"]
                 if (not all_formal or instant(attempt.get("t0")) is not None)
                 and not (include_power_priority and attempt.get("group") == "R" and (
                     attempt.get("metrics", {}).get("chainPass") is not True or attempt.get("metrics", {}).get("error")))}
        found = {(row["id"], attempt["id"]) for row in current["rounds"] for attempt in row["attempts"]}
        if not known <= found:
            raise ValueError("previous finalized attempts are unavailable; keeping the existing snapshot")
        if all(previous.get(key) == current[key] for key in ("schemaVersion", "rounds", "skipped")):
            return False
    if (destination.read_bytes() if destination.exists() else None) != previous_bytes:
        raise ValueError("display snapshot changed during refresh; retrying on the next scan")
    write_snapshot(current, destination)
    return True
