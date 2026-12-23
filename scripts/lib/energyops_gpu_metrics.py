"""GPU signal and coverage gates on the Prometheus path that all KEDA groups share."""

import json
import math
import re
import time

CONTRACT = "prometheus-gpu-utilization-v1"


def precheck(config, output):
    from energyops_keda import FixedLoadGPUKeda
    native = FixedLoadGPUKeda(config, output, "readonly-precheck")
    native.writers()
    return native.check_gpu_source()


def selector(name, **labels):
    if not re.fullmatch(r"[a-zA-Z_:][a-zA-Z0-9_:]*", name):
        raise ValueError("invalid GPU metric name")
    return name + "{" + ",".join(k + "=" + json.dumps(v) for k, v in labels.items()) + "}"


def queries(policy, target, container, node, *, metric_name="DCGM_FI_DEV_GPU_UTIL",
            window_seconds=0, maximum=100):
    age = policy["metricMaxAgeSeconds"]
    namespace = target["namespace"]
    identity = {"job": policy["identityJob"], "namespace": namespace}

    def fresh(metric):
        return "(" + metric + " and (time()-timestamp(" + metric + ") >= 0) and (time()-timestamp(" + metric + ") <= " + str(age) + "))"

    rs = fresh(selector("kube_replicaset_owner", **identity, owner_kind="Deployment",
                        owner_name=target["name"], owner_is_controller="true"))
    owners = fresh(selector("kube_pod_owner", **identity, owner_kind="ReplicaSet",
                            owner_is_controller="true"))
    owners = ("max by(namespace,pod)(" + owners +
              " * on(namespace,owner_name) group_left() max by(namespace,owner_name)(" +
              'label_replace(' + rs + ',"owner_name","$1","replicaset","(.+)")))')
    info = fresh(selector("kube_pod_info", **identity, node=node))
    ready = fresh(selector("kube_pod_status_ready", **identity, condition="true")) + " == 1"
    deleted = selector("kube_pod_deletion_timestamp", **identity)
    limits = fresh(selector("kube_pod_container_resource_limits", **identity,
                            resource="nvidia_com_gpu"))
    one_gpu = "sum by(namespace,pod)(" + limits + ") == 1"
    container_gpu = fresh(selector("kube_pod_container_resource_limits", **identity,
                                  resource="nvidia_com_gpu", container=container)) + " == 1"
    pods = ("max by(namespace,pod,uid)(" + info + " and on(namespace,pod) " + owners +
            " and on(namespace,pod) (" + ready + ")" +
            " and on(namespace,pod) (" + one_gpu + ")" +
            " and on(namespace,pod) (" + container_gpu + ")" +
            " unless on(namespace,pod) (" + deleted + " > 0))")
    raw = selector(metric_name, job=policy["metricJob"],
                   namespace=namespace, container=container)
    current = "(" + fresh(raw) + " and on(namespace,pod) " + pods + ")"
    valid = current
    if window_seconds:
        window = "[" + str(window_seconds) + "s]"
        count = str(window_seconds // policy["scrapeSeconds"])
        # Retain the same Pod UID for a full window; startup power is not serving load.
        history = ("count_over_time(" + selector("kube_pod_info", **identity, node=node) +
                   window + ") >= " + count)
        coverage = "max by(namespace,pod,uid)(" + history + ") and on(namespace,pod,uid) " + pods
        ready_series = selector("kube_pod_status_ready", **identity, condition="true")
        serving = ("(min_over_time(" + ready_series + window + ") == 1)"
                   " and (count_over_time(" + ready_series + window + ") >= " + count + ")")
        valid = ("(avg_over_time(" + raw + window + ")"
                 " and (min_over_time(" + raw + window + ") >= 0)"
                 " and (max_over_time(" + raw + window + ") <= " + str(maximum) + ")"
                 " and (count_over_time(" + raw + window + ") >= " + count + ")"
                 " and (" + fresh(raw) + ")"
                 " and on(namespace,pod) (" + coverage + ")"
                 " and on(namespace,pod) (" + serving + "))")
    devices = "max by(namespace,pod,UUID)(" + valid + ")"
    same = devices + " == min by(namespace,pod,UUID)(" + valid + ")"
    valid_devices = "((" + same + ") >= 0) <= " + str(maximum)
    desired = "max by(namespace,deployment)(" + fresh(selector(
        "kube_deployment_spec_replicas", **identity, deployment=target["name"])) + ")"
    available = "max by(namespace,deployment)(" + fresh(selector(
        "kube_deployment_status_replicas_available", **identity, deployment=target["name"])) + ")"
    gates = [
        "count(" + valid_devices + ") == scalar(" + desired + ")",
        "count(" + pods + ") == scalar(" + desired + ")",
        "count(count by(UUID)(" + valid_devices + ")) == scalar(" + desired + ")",
        "count(count by(namespace,pod)(" + valid_devices + ") == 1) == scalar(" + desired + ")",
        "max(" + available + ") == scalar(" + desired + ")",
        "count(" + desired + ") == 1",
    ]
    if window_seconds:
        gates.append("count(" + valid + ") == scalar(" + desired + ")")
    aggregate = "sum(" + valid_devices + ")"
    for gate in gates:
        aggregate += " and on() (" + gate + ")"
    return {"raw": valid, "aggregate": aggregate, "pods": pods,
            "desired": desired, "available": available, "info": info,
            "timestamps": "timestamp(" + raw + ") and on(namespace,pod) " + pods}


def validate_samples(samples, timestamps, assignments, max_age, now=None, namespace=None, container=None,
                     maximum=100):
    now = time.time() if now is None else now
    expected = {(r["pod"], r["uuid"]) for r in assignments}
    if (not assignments or len(expected) != len(assignments) or
            len({r["pod"] for r in assignments}) != len(assignments) or
            len({r["uuid"] for r in assignments}) != len(assignments)):
        raise ValueError("G requires exactly one exclusive GPU per target Pod")

    def key(row):
        return tuple(sorted((k, v) for k, v in row["metric"].items() if k != "__name__"))

    source_times = {}
    for row in timestamps:
        k = key(row)
        if k in source_times:
            raise ValueError("duplicate source timestamp series")
        source_times[k] = float(row["value"][1])
    seen = {}
    for row in samples:
        labels = row["metric"]
        identity = labels.get("pod"), labels.get("UUID")
        at = source_times.get(key(row))
        value = float(row["value"][1])
        if (identity not in expected or namespace is not None and labels.get("namespace") != namespace or
                container is not None and labels.get("container") != container or
                not math.isfinite(value) or not 0 <= value <= maximum or
                at is None or not math.isfinite(at) or not 0 <= now - at <= max_age):
            raise ValueError("missing, stale, invalid or foreign GPU utilization")
        if identity in seen and seen[identity] != value:
            raise ValueError("conflicting duplicate GPU utilization")
        seen[identity] = value
    if set(seen) != expected:
        raise ValueError("incomplete target GPU utilization; never replace missing values with zero")
    return {"sumPercent": sum(seen.values()), "devices": len(seen),
            "oldestSourceAt": min(source_times.values()), "sourceContract": CONTRACT}


def exclusive_checkpoint(checkpoint, assignments):
    data = checkpoint["Data"]
    if isinstance(data, str):
        data = json.loads(data)

    def flatten(value):
        if isinstance(value, str):
            return [value]
        return [v for item in (value.values() if isinstance(value, dict) else value)
                for v in flatten(item)]

    for row in assignments:
        if not row["uuid"].startswith("GPU-"):
            raise ValueError("G does not support MIG or time-sliced GPUs")
        owners = {e["PodUID"] for e in data["PodDeviceEntries"] if
                  e["ResourceName"] == "nvidia.com/gpu" and row["uuid"] in flatten(e["DeviceIDs"])}
        if owners != {row["uid"]}:
            raise ValueError("G target GPU is shared or no longer allocated")
