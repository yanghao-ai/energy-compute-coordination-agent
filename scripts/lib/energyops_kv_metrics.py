"""Owned, fresh, complete per-Pod KV windows on the existing K/G Prometheus."""

import math
import time

import energyops_gpu_metrics as gpu

CONTRACT = "prometheus-kv-cache-v1"


def precheck(config, output):
    from energyops_keda import FixedLoadKVKeda
    native = FixedLoadKVKeda(config, output, "readonly-precheck")
    native.writers()
    return native.check_gpu_source()


def queries(policy, target, container, node):
    base = gpu.queries(policy, target, container, node)
    raw = gpu.selector(policy["metricName"], job=policy["metricJob"], engine="0")
    window = "[" + str(policy["windowSeconds"]) + "s]"
    age = str(policy["metricMaxAgeSeconds"])
    info = gpu.selector("kube_pod_info", job=policy["identityJob"],
                        namespace=target["namespace"], node=node)
    history = "count_over_time(" + info + "[30s]) >= 6"
    identity = ("max by(pod_ip,namespace,pod,uid)(" + base["info"] +
                " and (" + history + ") and on(namespace,pod,uid) " + base["pods"] + ")")

    def owned(value):
        # Existing vLLM scrapes have instance=PodIP:8000, not Kubernetes labels.
        return ('label_replace(' + value + ',"pod_ip","$1","instance","([^:]+):[0-9]+")'
                " * on(pod_ip) group_left(namespace,pod,uid) " + identity)

    valid = ("(avg_over_time(" + raw + window + ")"
             " and (min_over_time(" + raw + window + ") >= 0)"
             " and (max_over_time(" + raw + window + ") <= 1)"
             " and (count_over_time(" + raw + window + ") >= " +
             str(policy["windowSeconds"] // policy["scrapeSeconds"]) + ")"
             " and (time()-timestamp(" + raw + ") >= 0)"
             " and (time()-timestamp(" + raw + ") <= " + age + "))")
    values = owned(valid)
    per_pod = "max by(namespace,pod,uid)(" + values + ")"
    consistent = per_pod + " == min by(namespace,pod,uid)(" + values + ")"
    gates = [
        "count(" + consistent + ") == scalar(" + base["desired"] + ")",
        "count(" + base["pods"] + ") == scalar(" + base["desired"] + ")",
        "count(" + values + ") == scalar(" + base["desired"] + ")",
        "max(" + base["available"] + ") == scalar(" + base["desired"] + ")",
        "count(" + base["desired"] + ") == 1",
    ]
    aggregate = "sum(" + consistent + ")"
    for gate in gates:
        aggregate += " and on() (" + gate + ")"
    return {"raw": values, "aggregate": aggregate,
            "timestamps": owned("timestamp(" + raw + ")")}


def validate_samples(samples, timestamps, assignments, max_age, now=None):
    now = time.time() if now is None else now
    expected = {(r["pod"], r["uid"]) for r in assignments}
    if not expected or len(expected) != len(assignments):
        raise ValueError("invalid KV target Pod assignments")
    times = {}
    for row in timestamps:
        labels = row["metric"]
        key = labels.get("pod"), labels.get("uid")
        if key in times:
            raise ValueError("duplicate KV source series")
        times[key] = float(row["value"][1])
    seen = {}
    for row in samples:
        labels = row["metric"]
        key = labels.get("pod"), labels.get("uid")
        value, at = float(row["value"][1]), times.get(key)
        if key not in expected:
            raise ValueError("incomplete target KV population changed during acquisition")
        if (key in seen or not math.isfinite(value) or not 0 <= value <= 1 or
                at is None or not math.isfinite(at) or not 0 <= now - at <= max_age):
            raise ValueError("invalid, duplicate, foreign or stale KV fraction")
        seen[key] = value
    if set(seen) != expected or set(times) != expected:
        raise ValueError("incomplete target KV windows; missing is never zero")
    return {"sumFraction": sum(seen.values()), "pods": len(seen),
            "oldestSourceAt": min(times.values()), "sourceContract": CONTRACT}
