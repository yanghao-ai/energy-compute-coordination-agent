"""GPU board-power windows for the independent native W baseline (watts, not joules)."""

import math

import energyops_gpu_metrics as gpu

CONTRACT = "prometheus-gpu-power-watts-v1"


class PowerWindowIncomplete(ValueError):
    pass


def validate_policy(policy):
    if (policy.get("sourceContract") != CONTRACT or
            policy.get("metricName") != "DCGM_FI_DEV_POWER_USAGE" or
            policy.get("windowSeconds") != 30 or policy.get("scrapeSeconds") != 5 or
            not isinstance(policy.get("threshold"), (int, float)) or
            isinstance(policy["threshold"], bool) or not math.isfinite(policy["threshold"]) or
            not isinstance(policy.get("maxPowerWatts"), (int, float)) or
            isinstance(policy["maxPowerWatts"], bool) or not math.isfinite(policy["maxPowerWatts"]) or
            not 0 < policy["threshold"] <= policy["maxPowerWatts"]):
        raise ValueError("W requires an explicit watts target, finite power validity bound and complete 30s/5s window")


def queries(policy, target, container, node):
    validate_policy(policy)
    return gpu.queries(policy, target, container, node, metric_name=policy["metricName"],
                       window_seconds=policy["windowSeconds"], maximum=policy["maxPowerWatts"])


def validate_samples(samples, timestamps, assignments, max_age, now=None, *,
                     namespace=None, container=None, maximum):
    # Validate labels/UUIDs using the same physical GPU contract as G, but never its percent bound.
    try:
        result = gpu.validate_samples(samples, timestamps, assignments, max_age, now,
                                      namespace, container, maximum=maximum)
    except ValueError as exc:
        if str(exc) == "incomplete target GPU utilization; never replace missing values with zero":
            raise PowerWindowIncomplete(
                "incomplete target power window; never replace missing values with zero") from exc
        raise
    if len(samples) != len(assignments) or len(timestamps) != len(assignments):
        raise ValueError("W requires exactly one power series and timestamp per exclusive GPU")
    return {"sumWatts": result["sumPercent"], "devices": result["devices"],
            "oldestSourceAt": result["oldestSourceAt"], "sourceContract": CONTRACT}


def precheck(config, output):
    from energyops_keda import FixedLoadPowerKeda
    native = FixedLoadPowerKeda(config, output, "readonly-precheck")
    native.writers()
    return native.check_gpu_source()
