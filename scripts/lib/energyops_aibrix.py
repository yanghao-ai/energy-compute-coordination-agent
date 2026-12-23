"""Cost-minimizing AIBrix solver adapter; no cluster writes or traffic generation."""

import bisect
from collections import deque
import copy
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

UPSTREAM = "afdb4791527e6039df391cd8a811b6e6c682c975"
SOLVER_FILES = {
    "solver.py": "ba92bc8b64817e8bda0af47916168f87b2897af0456bf2b65a37692c4060bf90",
    "util.py": "d17e20a249ffb19b8b419e5ac0b9851d4d0a62de622fb0ce4e13c3644dc682c1",
}
VERSION = "energyops-aibrix-performance-v1"
POLICY = "aibrix-melange-cost-v1"
SOLVER_TIMEOUT_SECONDS = 5
PROTOCOL_KEYS = ("requestTimeout", "maxInflight", "maxSendLag",
                 "queueBlocks", "maxQueueGrowth", "sampleInterval")


class ArrivalCountObservation:
    def __init__(self, window):
        if not positive(window):
            raise ValueError("AIBrix arrival-count window must be positive")
        self.window = window
        self.events = deque()
        self.last_sample = None

    def emit(self, at):
        if not math.isfinite(at) or at < 0 or self.events and at < self.events[-1]:
            raise ValueError("AIBrix offered arrivals must be finite, nonnegative and ordered")
        self.events.append(at)

    def sample(self, now):
        left = now - self.window
        while self.events and self.events[0] < left:
            self.events.popleft()
        count = bisect.bisect_left(list(self.events), now)
        valid = now >= self.window
        self.last_sample = {"beginSeconds": left, "endSeconds": now,
                            "requestCount": count, "windowSeconds": self.window}
        return {"observedQps": count / self.window if valid else 0,
                "observedQpsSlope": 0, "loadObservationValid": valid}


def digest(value):
    return hashlib.sha256(json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def read_reference(ref):
    raw = Path(ref["id"]).read_bytes()
    if hashlib.sha256(raw).hexdigest() != ref["sha256"]:
        raise ValueError("AIBrix evidence checksum differs: " + ref["id"])
    return json.loads(raw)


def serving_contract(config):
    keys = ("manifest", "servedModel", "runtimeImage", "node", "container", "lifecycleScript")
    result = {k: copy.deepcopy(config[k]) for k in keys}
    result["target"] = copy.deepcopy(config["request"]["target"])
    result["slo"] = copy.deepcopy(config["slo"])
    result["protocol"] = {key: config["protocol"][key] for key in PROTOCOL_KEYS}
    return result


def verify_solver():
    root = Path(__file__).with_name("energyops_aibrix_solver")
    for name, expected in SOLVER_FILES.items():
        if hashlib.sha256((root / name).read_bytes()).hexdigest() != expected:
            raise ValueError("pinned AIBrix solver source changed: " + name)


def positive(value):
    return type(value) in (int, float) and math.isfinite(value) and value > 0


def validate_profile(profile, config):
    if (not isinstance(profile, dict) or profile.get("version") != VERSION or profile.get("status") != "measured" or
            profile.get("upstreamRevision") != UPSTREAM or profile.get("objective") != "gpu-cost" or
            profile.get("servingContract") != serving_contract(config)):
        raise ValueError("AIBrix requires a measured, matching performance profile, not a P energy profile")
    indexes, tputs = profile.get("indexes"), profile.get("tputs")
    if not isinstance(indexes, list) or len(indexes) != 2 or any(
            not isinstance(axis, list) or
            not axis or any(type(n) is not int or n < 1 for n in axis) or
            axis != sorted(set(axis)) for axis in indexes):
        raise ValueError("AIBrix indexes must be increasing positive [output,input] token lengths")
    if (not isinstance(tputs, list) or len(tputs) != len(indexes[0]) or any(
            not isinstance(row, list) or len(row) != len(indexes[1]) or
            any(not positive(n) for n in row) for row in tputs) or
            not positive(profile.get("cost")) or not isinstance(profile.get("gpu"), str) or
            not profile["gpu"].strip() or profile["gpu"] == "cost"):
        raise ValueError("AIBrix requires a complete positive throughput matrix and GPU cost")
    if (not profile.get("deploymentTemplateSHA256") or not profile.get("hardwareClass") or
            not profile.get("evidence") or len(profile.get("cells", [])) !=
            len(indexes[0]) * len(indexes[1])):
        raise ValueError("AIBrix profile lacks measured cell, deployment or hardware evidence")
    for ref in profile["evidence"]:
        read_reference(read_reference(ref)["requests"])
    if profile.get("sha256") != digest({k: v for k, v in profile.items() if k != "sha256"}):
        raise ValueError("AIBrix profile seal differs")
    if import_profile(profile["plan"], profile["evidence"],
                      gpu=profile["gpu"], cost=profile["cost"]) != profile:
        raise ValueError("AIBrix profile no longer reproduces from measured request evidence")


def profile_plan(config, input_tokens, output_tokens, rates, seconds):
    return _profile_plan(serving_contract(config), input_tokens, output_tokens, rates, seconds)


def _profile_plan(contract, input_tokens, output_tokens, rates, seconds):
    protocol = contract["protocol"]
    if (type(protocol["queueBlocks"]) is not int or protocol["queueBlocks"] < 2 or
            not positive(protocol["sampleInterval"]) or not positive(protocol["maxSendLag"]) or
            not positive(protocol["requestTimeout"]) or
            type(protocol["maxQueueGrowth"]) not in (int, float) or
            not math.isfinite(protocol["maxQueueGrowth"]) or protocol["maxQueueGrowth"] < 0):
        raise ValueError("invalid profiling queue, send-lag or timeout policy")
    for axis in (input_tokens, output_tokens):
        if not axis or axis != sorted(set(axis)) or any(type(n) is not int or n < 1 for n in axis):
            raise ValueError("explicit, increasing positive token lengths are required")
    if (not rates or any(not positive(v) for v in rates) or rates != sorted(set(rates)) or
            type(seconds) is not int or seconds < 60):
        raise ValueError("positive increasing rates and at least 60 seconds per cell are required")
    return {
        "version": "energyops-aibrix-profile-plan-v1", "status": "planned-not-measured",
        "executionEnabled": False, "upstreamRevision": UPSTREAM,
        "servingContract": contract, "replicas": 1, "arrivalMode": "paced",
        "indexes": [output_tokens, input_tokens], "rates": rates,
        "secondsPerCell": seconds,
        "maxSendLagMs": contract["protocol"]["maxSendLag"] / 1e6,
        "cells": [{"inputTokens": i, "outputTokens": o, "qps": rate}
                  for o in output_tokens for i in input_tokens for rate in rates],
        "limitations": [
            "offline plan only; it cannot be used as a measured solver profile",
            "profile collection requires separate approval after the current experiment finishes",
            "collect actual request lengths, successful throughput, P99 TTFT/TPOT, queues and binding evidence",
            "fixed-length profiling is a performance characterization; do not change formal QA inference parameters"],
    }


def cohort_evidence(plan, sample, point, records):
    protocol = plan["servingContract"]["protocol"]
    duration, rate = sample["measurementSeconds"], point["qps"]
    count = max(0, math.ceil(rate * duration - .5))
    if (type(sample.get("expectedRequests")) is not int or
            sample["expectedRequests"] != count or len(records) != count or
            type(sample.get("pendingRequests")) is not int or sample["pendingRequests"] != 0):
        raise ValueError("profiling request cohort is incomplete or differs from offered QPS")
    start = dt.datetime.fromisoformat(sample["windowStartedAt"].replace("Z", "+00:00"))
    end = dt.datetime.fromisoformat(sample["windowEndedAt"].replace("Z", "+00:00"))
    if start.tzinfo is None or end.tzinfo is None or abs((end - start).total_seconds() - duration) > 1e-6:
        raise ValueError("profiling measurement timestamps differ from the declared duration")
    for i, record in enumerate(sorted(records, key=lambda r: r["scheduledAtSeconds"])):
        scheduled, lag = record["scheduledAtSeconds"], record.get("sendLagMs")
        finished = dt.datetime.fromisoformat(record["finishedAt"].replace("Z", "+00:00"))
        if (type(scheduled) not in (int, float) or not math.isfinite(scheduled) or
                abs(scheduled - (i + .5) / rate) > 1e-6 or
                type(lag) not in (int, float) or not math.isfinite(lag) or lag < 0 or
                finished.tzinfo is None or
                not scheduled + lag / 1000 <= (finished - start).total_seconds() <=
                scheduled + protocol["requestTimeout"] / 1e9):
            raise ValueError("profiling request schedule, finish time or send lag is invalid")
    queues = read_reference(sample["queueSamples"])
    interval = protocol["sampleInterval"] / 1e9
    if (not isinstance(queues, list) or len(queues) < 2 or
            any(not isinstance(q, dict) or q.get("replicas") != 1 or
                type(q.get("atSeconds")) not in (int, float) or not math.isfinite(q["atSeconds"]) or
                not -2 * interval <= q["atSeconds"] <= duration + 2 * interval or
                type(q.get("waiting")) not in (int, float) or not math.isfinite(q["waiting"]) or
                q["waiting"] < 0 for q in queues) or
            queues[0]["atSeconds"] > interval or queues[-1]["atSeconds"] < duration - interval or
            any(not 0 < b["atSeconds"] - a["atSeconds"] <= 2 * interval
                for a, b in zip(queues, queues[1:]))):
        raise ValueError("profiling requires complete, ordered single-replica raw queue samples")
    width = duration / protocol["queueBlocks"]
    blocks = [[q["waiting"] for q in queues if b * width <= q["atSeconds"] < (b + 1) * width]
              for b in range(protocol["queueBlocks"])]
    if any(not block for block in blocks):
        raise ValueError("profiling queue blocks are incomplete")
    means = [sum(block) / len(block) for block in blocks]
    center = (len(means) - 1) / 2
    slope = sum((i - center) * v for i, v in enumerate(means)) / sum(
        (i - center) ** 2 for i in range(len(means))) / width
    return slope <= protocol["maxQueueGrowth"]


def import_profile(plan, evidence_refs, *, gpu, cost):
    """Admit only measured cells with raw request records and stable queue evidence."""
    if (plan.get("version") != "energyops-aibrix-profile-plan-v1" or
            plan.get("status") != "planned-not-measured" or not positive(cost) or
            not isinstance(gpu, str) or not gpu.strip() or gpu == "cost"):
        raise ValueError("invalid AIBrix profiling plan or GPU cost")
    if plan != _profile_plan(plan["servingContract"], plan["indexes"][1],
                             plan["indexes"][0], plan["rates"], plan["secondsPerCell"]):
        raise ValueError("AIBrix plan differs from the frozen upstream, axes or cell schedule")
    samples = [read_reference(ref) for ref in evidence_refs]
    chosen, binding = {}, None
    slo = plan["servingContract"]["slo"]
    for ref, sample in zip(evidence_refs, samples):
        if (sample.get("version") != "energyops-aibrix-profile-cell-v1" or
                sample.get("planSHA256") != digest(plan) or sample.get("replicas") != 1 or
                sample.get("servingContract") != plan["servingContract"] or
                sample.get("cleanupComplete") is not True):
            raise ValueError("profiling cell identity, plan, single-replica or cleanup proof differs")
        point = {k: sample[k] for k in ("inputTokens", "outputTokens", "qps")}
        if point not in plan["cells"]:
            raise ValueError("profiling cell was not in the sealed plan")
        identity = (sample["deploymentTemplateSHA256"], sample["hardwareClass"])
        if not identity[0] or not identity[1] or binding is not None and identity != binding:
            raise ValueError("profiling deployment/hardware changed between cells")
        binding = identity
        records = read_reference(sample["requests"])
        if not isinstance(records, list) or not records:
            raise ValueError("profiling requires raw request records, not aggregate capacity claims")
        duration = sample["measurementSeconds"]
        if not positive(duration) or duration < plan["secondsPerCell"]:
            raise ValueError("profiling measurement window is incomplete")
        if (any(not isinstance(r.get("requestID"), str) or not r["requestID"] for r in records) or
                len({r["requestID"] for r in records}) != len(records)):
            raise ValueError("duplicate or missing profiling request identity")
        stable = cohort_evidence(plan, sample, point, records)
        successful = [r for r in records if r.get("success") is True]
        if not successful or sample.get("queuesStable") is not True or not stable:
            continue
        for r in successful:
            if (r.get("inputTokens") != point["inputTokens"] or r.get("outputTokens") != point["outputTokens"] or
                    any(not positive(r.get(k)) for k in ("ttftMs", "tpotMs")) or
                    type(r.get("sendLagMs")) not in (int, float) or
                    not math.isfinite(r["sendLagMs"]) or r["sendLagMs"] < 0):
                raise ValueError("profiling request token lengths or timing are invalid")
        throughput = len(successful) / duration
        good = sum(r["ttftMs"] <= slo["ttftP99MaxMs"] and r["tpotMs"] <= slo["tpotP99MaxMs"]
                   for r in successful)
        p99 = lambda key: sorted(r[key] for r in successful)[math.ceil(len(successful) * .99) - 1]
        if (len(records) < slo["minRequests"] or
                len(successful) / len(records) < slo["minCompletionRate"] or
                good / len(records) < slo["minGoodputRate"] or
                p99("ttftMs") > slo["ttftP99MaxMs"] or p99("tpotMs") > slo["tpotP99MaxMs"] or
                max(r["sendLagMs"] for r in records) > plan["maxSendLagMs"] or
                throughput < point["qps"] * slo["minCompletionRate"]):
            continue
        key = (point["outputTokens"], point["inputTokens"])
        if key not in chosen or throughput > chosen[key]["throughput"]:
            chosen[key] = {**point, "throughput": throughput, "source": ref}
    outputs, inputs = plan["indexes"]
    if len(chosen) != len(outputs) * len(inputs):
        raise ValueError("measured AIBrix matrix is incomplete; missing cells cannot be interpolated or copied")
    result = {
        "version": VERSION, "status": "measured", "upstreamRevision": UPSTREAM,
        "objective": "gpu-cost", "gpu": gpu, "cost": cost,
        "servingContract": plan["servingContract"], "indexes": plan["indexes"],
        "tputs": [[chosen[o, i]["throughput"] for i in inputs] for o in outputs],
        "deploymentTemplateSHA256": binding[0], "hardwareClass": binding[1],
        "cells": list(chosen.values()), "evidence": evidence_refs,
        "plan": plan,
        "admission": "P99-and-goodput-with-no-observed-queue-accumulation; stricter than upstream 90-percent throughput tolerance",
    }
    result["sha256"] = digest(result)
    return result


def solve_upstream(distribution, qps, gpu_info, slice_factor):
    command = [sys.executable, str(Path(__file__).with_name("energyops_aibrix_worker.py"))]
    payload = json.dumps([distribution, qps, gpu_info, slice_factor], allow_nan=False)
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE, text=True, start_new_session=True) as process:
        try:
            output, error = process.communicate(payload, timeout=SOLVER_TIMEOUT_SECONDS)
        except BaseException as exc:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.communicate()
            if isinstance(exc, subprocess.TimeoutExpired):
                raise ValueError("AIBrix solver exceeded its five-second deadline") from exc
            raise
        if process.returncode:
            raise ValueError("AIBrix CBC worker failed: " + error[-2000:])
    result = json.loads(output)
    if result is None:
        raise ValueError("AIBrix solver did not return an optimal solution")
    return result


class Controller:
    def __init__(self, config):
        self.config = config
        self.policy = config["aibrix"]
        mode = self.policy.get("rateObservation")
        if mode not in (None, "", "arrival-count-v1") or (
                mode == "arrival-count-v1" and any(
                    not positive(self.policy.get(key)) for key in
                    ("rateWindowSeconds", "lengthWindowSeconds"))):
            raise ValueError("invalid independent AIBrix observation policy")
        self.profile = read_reference(self.policy["profile"])
        validate_profile(self.profile, config)
        if (self.policy.get("strategy") != POLICY or
                self.policy.get("lengthPolicy") != "completed-upper-bin-v1" or
                type(self.policy.get("sliceFactor")) is not int or not 1 <= self.policy["sliceFactor"] <= 16 or
                not positive(self.policy.get("intervalSeconds"))):
            raise ValueError("invalid frozen AIBrix policy")
        verify_solver()
        if solve_upstream([[1.0]], 1, {"probe": {"cost": 1, "tputs": [[1.0]]}}, 1)["probe"] != 1:
            raise ValueError("AIBrix CBC preflight failed")

    def check_deployment(self, template, hardware_class):
        if (digest(template) != self.profile["deploymentTemplateSHA256"] or
                list(hardware_class) != self.profile["hardwareClass"]):
            raise ValueError("AIBrix profiling deployment template or GPU hardware class differs")

    def solve(self, qps, records):
        if not positive(qps) or not records:
            raise ValueError("AIBrix requires positive offered QPS and observed completed requests")
        counts = [[0 for _ in self.profile["indexes"][1]] for _ in self.profile["indexes"][0]]
        for record in records:
            coordinates = []
            for key, axis in zip(("outputTokens", "inputTokens"), self.profile["indexes"]):
                n = record.get(key)
                if type(n) is not int or n < 1:
                    raise ValueError("AIBrix cannot infer missing request token lengths")
                index = bisect.bisect_left(axis, n)
                if index == len(axis):
                    raise ValueError("observed request length exceeds the measured AIBrix profile")
                coordinates.append(index)
            counts[coordinates[0]][coordinates[1]] += 1
        distribution = [[n / len(records) for n in row] for row in counts]
        started = time.monotonic()
        result = solve_upstream(distribution, qps, {
            self.profile["gpu"]: {"cost": self.profile["cost"], "tputs": copy.deepcopy(self.profile["tputs"])}},
            self.policy["sliceFactor"])
        raw = result[self.profile["gpu"]]
        allowed = self.config["request"]["allowedReplicas"]
        target = max(min(allowed), raw)
        if type(raw) is not int or raw < 0 or target not in allowed:
            raise ValueError("AIBrix recommendation exceeds the granted replica range; not silently clipped")
        return {
            "targetReplicas": target, "rawReplicas": raw, "cost": result["cost"],
            "qps": qps, "sampleCount": len(records), "workloadDistribution": distribution,
            "profileSHA256": self.policy["profile"]["sha256"], "upstreamRevision": UPSTREAM,
            "objective": "gpu-cost", "solverSeconds": time.monotonic() - started,
            "lengthPolicy": self.policy["lengthPolicy"],
        }
