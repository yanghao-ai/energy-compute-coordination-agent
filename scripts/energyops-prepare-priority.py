#!/usr/bin/env python3
"""Prepare disabled native priority inputs and engine patch proposals, never deploy or send load."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import copy
import hashlib
import json
from pathlib import Path

from energyops_priority import CONTRACT, ROUTER, digest, priority_template, validate_config
from energyops_runtime import reason

ROOT = Path(__file__).resolve().parents[1]


def ref(path):
    path = Path(path).resolve()
    return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def write(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")


def prepare(config, labels, deployment, output, power_watts, replicas=None):
    replicas = config["request"]["initialReplicas"] if replicas is None else replicas
    if type(replicas) is not int or replicas < 1:
        raise ValueError("priority preparation requires a positive replica count")
    c = copy.deepcopy(config)
    target = c["request"]["target"]
    if (deployment["metadata"]["uid"] != target["uid"] or
            deployment["metadata"]["name"] != target["name"] or
            deployment["metadata"]["namespace"] != target["namespace"]):
        raise ValueError("Deployment snapshot does not identify the experiment target")
    template = deployment["spec"]["template"]
    candidate = priority_template(template, c["container"])
    model = next(v for v in candidate["spec"]["containers"] if v["name"] == c["container"])
    if model["image"] != c["runtimeImage"]:
        raise ValueError("priority baseline must preserve the pinned model image")
    for key in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower", "aibrix",
                "profileCell", "zeusPower", "zeusCalibration"):
        c.pop(key, None)
    c.update(group="R", comparisonID=output.name, executionEnabled=False,
             maxReplicas=max(replicas, c.get("maxReplicas", replicas)),
             driver=str(ROOT / "scripts/energyops-fixed-load.py"))
    c["request"].update(initialReplicas=replicas, allowedReplicas=[replicas], runID=output.name, traceID="", observation={})
    c["lifecycleScript"] = ref(ROOT / "scripts/energyops-vllm-lifecycle.py")
    c["priority"] = {"sourceContract": CONTRACT, "router": ROUTER, "labels": ref(labels),
                     "fixedPowerWatts": power_watts, "engineTemplateSHA256": digest(candidate)}
    classes = validate_config(c)
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    patch = [
        {"op": "test", "path": "/metadata/uid", "value": target["uid"]},
        {"op": "test", "path": "/metadata/resourceVersion", "value": deployment["metadata"]["resourceVersion"]},
        {"op": "test", "path": "/spec/template", "value": template},
        {"op": "replace", "path": "/spec/template", "value": candidate}]
    write(output / "input.pending.json", c)
    write(output / "engine-original.template.json", template)
    write(output / "engine-priority.template.json", candidate)
    write(output / "engine-patch.pending.json", patch)
    write(output / "preparation.json", {
        "version": "energyops-native-priority-preparation-v1", "group": "R",
        "implementation": "production-stack priority-routing proposal Option A adapted to existing adapter",
        "reference": "https://github.com/vllm-project/production-stack/blob/main/proposals/priority-routing.md",
        "input": ref(output / "input.pending.json"), "labels": ref(labels),
        "formalTrace": c["formalTrace"], "initialReplicas": replicas, "fixedPowerWatts": power_watts,
        "requests": len(classes), "liveRequests": sum(v == "live" for v in classes.values()),
        "batchRequests": sum(v == "batch" for v in classes.values()),
        "gatewayQueuing": False, "nativePreemptionModified": False,
        "sloPolicy": "unchanged all-request SLO; per-class reporting only",
        "deploymentModified": False, "executionStarted": False,
        "remaining": ["authorize and verify engine capability and rolling update",
                      "refresh patch resourceVersion and revalidate target before applying",
                      "restore original template after the priority experiment",
                      "short online priority smoke test before formal evaluation"]})
    return c


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True,
                        help="Dynamic live configuration with the formal trace to replay")
    parser.add_argument("--labels", type=Path, required=True,
                        help="Live/batch labels written by label-workload-classes.py for the same trace")
    parser.add_argument("--deployment-snapshot", type=Path, required=True,
                        help="JSON from: kubectl get deployment NAME -o json")
    parser.add_argument("--output", type=Path, required=True, help="New preparation directory")
    parser.add_argument("--power-watts", type=int, required=True,
                        help="Current power limit of the target GPUs; R verifies it and never changes it")
    parser.add_argument("--replicas", type=int, help="Fixed replicas; defaults to the configuration")
    args = parser.parse_args()
    try:
        prepare(json.loads(args.config.read_bytes()), args.labels.resolve(),
                json.loads(args.deployment_snapshot.read_bytes()), args.output.resolve(),
                args.power_watts, args.replicas)
        print(json.dumps({"prepared": True, "output": str(args.output.resolve()),
                          "executionEnabled": False, "deploymentModified": False}))
    except (OSError, ValueError, KeyError, TypeError, StopIteration) as exc:
        parser.exit(1, reason(exc) + "\n")


if __name__ == "__main__":
    main()
