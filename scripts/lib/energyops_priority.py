"""Opt-in native priority baseline; no gateway queuing or resource optimization."""

import collections
import copy
import hashlib
import json
import math
from pathlib import Path

CONTRACT = "vllm-native-priority-v1"
ROUTER = "priority-binary-threshold-v1"


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def read_ref(reference):
    path = Path(reference["id"])
    expected = reference["sha256"]
    if (not path.is_absolute() or len(expected) != 64 or
            any(c not in "0123456789abcdef" for c in expected)):
        raise ValueError("priority evidence requires an absolute path and pinned SHA256")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("priority evidence checksum changed")
    return raw


def load_labels(trace_ref, labels_ref):
    trace = [json.loads(line) for line in read_ref(trace_ref).splitlines()]
    value = json.loads(read_ref(labels_ref))
    if (value["version"] != "frozen-workload-class-labels-v1" or
            value["traceSHA256"] != trace_ref["sha256"] or not trace or
            value["requests"] != len(trace) or len(value["labels"]) != len(trace)):
        raise ValueError("priority labels do not match the frozen trace")
    labels, previous = {}, -1
    for row, label in zip(trace, value["labels"]):
        at = row["atSeconds"]
        if (not row["requestID"] or row["requestID"] in labels or type(at) not in (int, float) or
                not math.isfinite(at) or at < previous or at < 0 or
                any(row[k] != label[k] for k in ("requestID", "atSeconds", "requestBodySHA256")) or
                label["workloadClass"] not in ("live", "batch")):
            raise ValueError("priority label identity, arrival or request body differs")
        labels[row["requestID"]] = label["workloadClass"]
        previous = at
    if (sum(v == "live" for v in labels.values()) != value["liveRequests"] or
            sum(v == "batch" for v in labels.values()) != value["batchRequests"]):
        raise ValueError("priority class counts differ")
    return labels


def validate_config(config):
    policy = config.get("priority")
    if config.get("group") != "R":
        if policy is not None:
            raise ValueError("priority policy is exclusive to group R")
        return None
    request = config["request"]
    if (not policy or policy["sourceContract"] != CONTRACT or policy["router"] != ROUTER or
            type(policy["fixedPowerWatts"]) is not int or policy["fixedPowerWatts"] < 1 or
            len(policy["engineTemplateSHA256"]) != 64 or
            any(c not in "0123456789abcdef" for c in policy["engineTemplateSHA256"]) or
            type(request["initialReplicas"]) is not int or request["initialReplicas"] < 1 or
            request["allowedReplicas"] != [request["initialReplicas"]] or
            config["maxReplicas"] < request["initialReplicas"] or
            not config.get("comparisonID") or not config.get("formalTrace") or
            (config.get("dynamic") or {}).get("arrivalMode") != "poisson" or
            any(config.get(k) for k in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower",
                                       "aibrix", "profileCell", "zeusPower", "zeusCalibration"))):
        raise ValueError("R requires exclusive fixed replicas, a fixed power cap and native priority routing")
    return load_labels(config["formalTrace"], policy["labels"])


def scheduling_policy(container):
    args = container.get("command", []) + container.get("args", [])
    policies = [arg.split("=", 1)[1] for arg in args if arg.startswith("--scheduling-policy=")]
    for index, arg in enumerate(args):
        if arg == "--scheduling-policy":
            if index + 1 == len(args):
                raise ValueError("missing scheduling policy value")
            policies.append(args[index + 1])
    return policies


def priority_template(template, name):
    value = copy.deepcopy(template)
    container = next(c for c in value["spec"]["containers"] if c["name"] == name)
    policies = scheduling_policy(container)
    if len(policies) > 1 or policies and policies != ["fcfs"]:
        raise ValueError("priority preparation requires an unmodified FCFS baseline")
    for field in ("command", "args"):
        args = container.get(field, [])
        cleaned = []
        index = 0
        while index < len(args):
            if args[index] == "--scheduling-policy":
                index += 2
            elif args[index].startswith("--scheduling-policy="):
                index += 1
            else:
                cleaned.append(args[index])
                index += 1
        if field in container:
            container[field] = cleaned
    container.setdefault("args", []).extend(["--scheduling-policy", "priority"])
    return value


class NativePriority:
    def __init__(self, config):
        self.config = config
        self.labels = validate_config(config)
        self.cursor = 0

    def classify(self, item):
        kind = self.labels.get(item["requestID"])
        return (kind, -1 if kind == "live" else 1 if kind == "batch" else 0)

    def select(self, item, routes, pod_tasks):
        if not routes:
            return None
        _, priority = self.classify(item)
        if priority < 0 and len(routes) > 1:
            return min(routes, key=lambda route: len(pod_tasks.get(route[2], ())))
        route = routes[self.cursor % len(routes)]
        self.cursor += 1
        return route

    def check_engine(self, template):
        policy = self.config["priority"]
        container = next(c for c in template["spec"]["containers"]
                         if c["name"] == self.config["container"])
        if (digest(template) != policy["engineTemplateSHA256"] or
                scheduling_policy(container) != ["priority"]):
            raise ValueError("R requires the sealed priority engine template; no automatic Pod update")

    def check_power(self, hardware, uuids):
        watts = self.config["priority"]["fixedPowerWatts"]
        if any(uuid not in hardware or float(hardware[uuid][4]) != watts for uuid in uuids):
            raise ValueError(f"R requires every target GPU to remain at {watts}W; no power writes")


def formal_priority_run(summary, config):
    request = config.get("request") or {}
    replicas, seconds = request.get("initialReplicas"), request.get("taskSeconds")
    return (type(seconds) is int and seconds > 0 and type(replicas) is int and replicas > 0
            and request.get("allowedReplicas") == [replicas]
            and summary.get("phase") == "finished" and summary.get("chainPass") is True
            and not summary.get("error"))


def priority_scheduling(directory, config, summary, *, trace_verified, arrival_horizon):
    unavailable = {"status": "unavailable", "reason": "Missing or inconsistent formal routing evidence."}
    try:
        if not trace_verified or not formal_priority_run(summary, config):
            return unavailable
        policy = config["priority"]
        if policy["router"] != ROUTER:
            return unavailable
        labels = load_labels(config["formalTrace"], policy["labels"])
        boundary = json.loads((directory / "formal-boundary.json").read_text())
        offset = boundary["formalOffsetSeconds"]
        if type(offset) not in (int, float) or not math.isfinite(offset):
            return unavailable
        preflight = json.loads((directory / "preflight.json").read_text())
        if preflight["target"]["uid"] != config["request"]["target"]["uid"]:
            return unavailable
        replicas = sorted([{"uid": row["uid"], "name": row["pod"]} for row in preflight["assignments"]],
                          key=lambda row: row["uid"])
        uids = {row["uid"] for row in replicas}
        count = config["request"]["initialReplicas"]
        if len(replicas) != count or len(uids) != count:
            return unavailable
        records = {}
        with (directory / "requests.jsonl").open() as stream:
            for line in stream:
                row = json.loads(line)
                key = row.get("requestID")
                if key not in labels:
                    continue
                at = row.get("offeredAtSeconds")
                kind = labels[key]
                if (key in records or row.get("success") is not True or row.get("attempt") != 0
                        or row.get("workloadClass") != kind or row.get("priority") != (-1 if kind == "live" else 1)
                        or row.get("routingPolicy") != policy["router"] or row.get("gatewayWaitMs") != 0
                        or row.get("podUID") not in uids or type(at) not in (int, float)
                        or not math.isfinite(at) or at < offset):
                    return unavailable
                records[key] = {"class": kind, "uid": row["podUID"], "t": at - offset}
        if records.keys() != labels.keys() or len(records) != summary["formalRequests"]:
            return unavailable
        max_at = max(row["t"] for row in records.values())
        horizon = max(arrival_horizon, math.floor(max_at) + 1)
        offered = collections.Counter((row["class"], math.floor(row["t"])) for row in records.values())
        bin_count = max(math.ceil(config["request"]["taskSeconds"] / 30), math.floor(max_at / 30) + 1)
        counts = collections.Counter((row["class"], math.floor(row["t"] / 30), row["uid"]) for row in records.values())
        totals = collections.Counter(row["class"] for row in records.values())
        return {
            "status": "available", "binSeconds": 30, "fixedReplicas": count,
            "powerLimitWatts": policy["fixedPowerWatts"],
            "gatewayWaitMs": 0,
            "timeSource": "offeredAtSeconds-after-route-selection-minus-formalOffsetSeconds",
            "replicas": replicas, "totals": {"live": totals["live"], "batch": totals["batch"]},
            "arrivalSeries": [{"tSeconds": at, "liveQps": offered["live", at], "batchQps": offered["batch", at]}
                              for at in range(horizon)],
            "bins": {kind: [{"beginSeconds": index * 30, "endSeconds": (index + 1) * 30,
                            "counts": {uid: counts[kind, index, uid] for uid in sorted(uids)}}
                           for index in range(bin_count)] for kind in ("live", "batch")},
        }
    except (OSError, ValueError, KeyError, TypeError):
        return unavailable
