#!/usr/bin/env python3
"""Load/sensor adapter and native-K resource handoff for the Go experiment coordinator."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import asyncio
import argparse
import bisect
import copy
from collections import deque
import datetime as dt
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import sys
import subprocess
import time
from types import SimpleNamespace
import urllib.request
import uuid

from energyops_bench import requests as benchmark_requests
from energyops_bench import workload
from energyops_dynamic_load import ArrivalObservation, dynamic_schedule, paced_schedule, validate_stages
from energyops_formal_trace import replay, without_text


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name(filename))
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


legacy = module("fixed_load_inspector", "energyops-k8s-capacity.py")
capacity = legacy.capacity
lifecycle = module("fixed_load_lifecycle", "energyops-vllm-lifecycle.py")
GPU_CLASS_POLICY = "same-node-equivalent-gpu-class-v1"
GPU_COUNT_AUTHORIZATION = "equivalent-class-count-v1"



def observe_meter_snapshot(meter_cfg):
    if not isinstance(meter_cfg, dict) or not meter_cfg.get("url") or not meter_cfg.get("meterID") or not meter_cfg.get("scopeID"):
        raise RuntimeError("meter config with url, meterID and scopeID is required (direct DCGM/vLLM scraping fallback is disabled)")
    base = meter_cfg["url"].rstrip("/")
    url = base if base.endswith("/api/v1/snapshot") else base + "/api/v1/snapshot"
    headers = {"Accept": "application/json"}
    token_env = (meter_cfg.get("tokenEnv") or "").strip()
    if token_env:
        token = os.environ.get(token_env, "")
        if token:
            headers["Authorization"] = "Bearer " + token
    req = urllib.request.Request(url, headers=headers, method="GET")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(req, timeout=10) as resp:
        snap = json.loads(resp.read().decode("utf-8"))
    if snap.get("meterID") != meter_cfg["meterID"] or snap.get("scopeID") != meter_cfg["scopeID"]:
        raise RuntimeError("meter snapshot identity mismatch")
    if meter_cfg.get("requireDurable") and not snap.get("persisted"):
        raise RuntimeError("meter snapshot is not durably persisted")
    return snap


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def seconds(value):
    return value / 1e9


def timestamp(value):
    value = re.sub(r"\.(\d+)(?=Z|[+-]\d\d:\d\d$)",
                   lambda m: "." + (m[1] + "000000")[:6], value)
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def binding_resources(driver, template):
    references = set()
    for volume in template.get("volumes", []):
        if "configMap" in volume:
            references.add(("configmap", volume["configMap"]["name"]))
        if "secret" in volume:
            references.add(("secret", volume["secret"]["secretName"]))
        for source in volume.get("projected", {}).get("sources", []):
            for kind, resource in (("configMap", "configmap"), ("secret", "secret")):
                if kind in source:
                    references.add((resource, source[kind]["name"]))
    for container in template.get("containers", []) + template.get("initContainers", []):
        for env in container.get("env", []):
            for kind, resource in (("configMapKeyRef", "configmap"), ("secretKeyRef", "secret")):
                if kind in env.get("valueFrom", {}):
                    references.add((resource, env["valueFrom"][kind]["name"]))
        for env in container.get("envFrom", []):
            for kind, resource in (("configMapRef", "configmap"), ("secretRef", "secret")):
                if kind in env:
                    references.add((resource, env[kind]["name"]))
    result = {}
    for kind, name in sorted(references):
        value = driver.get(kind, name)
        content = {key: value.get(key, {}) for key in ("data", "binaryData", "type", "immutable")}
        result[kind + "/" + name] = hashlib.sha256(
            json.dumps(content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return result


def gpu_hardware():
    hardware = {}
    for line in capacity.command([
            "nvidia-smi", "--query-gpu=uuid,name,pci.bus_id,memory.total,driver_version,"
            "power.limit,clocks.applications.graphics,clocks.applications.memory",
            "--format=csv,noheader,nounits"]).splitlines():
        values = [v.strip() for v in line.split(",")]
        if len(values) != 8 or values[0] in hardware:
            raise RuntimeError("missing or duplicate GPU hardware fields")
        hardware[values[0]] = values[1:]
    return hardware


def gpu_class(fields):
    if len(fields) != 7 or not fields[0] or not fields[3]:
        raise RuntimeError("GPU class requires model, memory, driver, power limit and application clocks")
    numeric = [float(fields[i]) for i in (2, 4, 5, 6)]
    if any(not math.isfinite(v) or v <= 0 for v in numeric):
        raise RuntimeError("invalid GPU class memory/power/application clocks")
    return (fields[0], numeric[0], fields[3], *numeric[1:])


def uniform_gpu_class(hardware):
    classes = {gpu_class(fields) for fields in hardware.values()}
    if len(classes) != 1:
        raise RuntimeError("heterogeneous or missing GPUs cannot define a portable hardware class")
    return classes.pop()


def gpu_class_confirmation(hardware):
    from decimal import Decimal
    result = []
    for value in uniform_gpu_class(hardware):
        if isinstance(value, float):
            text = format(Decimal(str(value)), "f")
            value = text.rstrip("0").rstrip(".") if "." in text else text
        result.append(value)
    return result


def verified_gpu_binding_rows(config):
    def evidence(reference):
        raw = Path(reference["id"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != reference["sha256"]:
            raise RuntimeError("historical GPU binding checksum differs")
        return json.loads(raw)

    bindings = []
    if config.get("binding"):
        bindings.append(evidence(config["binding"]))
    if config.get("gpuCandidateConfirmation"):
        confirmation = evidence(config["gpuCandidateConfirmation"])
        if confirmation["version"] not in ("energyops-gpu-candidate-confirmation-v1",
                                            "energyops-gpu-candidate-confirmation-v2") or confirmation["confirmed"] is not True:
            raise RuntimeError("historical GPU bindings require confirmed source evidence")
        proposal = evidence(confirmation["proposal"])
        if proposal["version"] not in ("energyops-gpu-candidate-proposal-v1", "energyops-gpu-candidate-proposal-v2"):
            raise RuntimeError("historical GPU proposal version differs")
        bindings.append(proposal["binding"])
    known = {}
    for bound in bindings:
        if (bound["version"] != "energyops-deployment-binding-v3" or
                bound["context"] != config["context"] or
                bound["target"] != config["request"]["target"] or
                bound["profileDigest"] != config["request"]["profileDigest"] or
                bound["workloadDigest"] != config["request"]["workloadDigest"] or
                bound["rebinding"]["policy"] != GPU_CLASS_POLICY):
            raise RuntimeError("historical GPU bindings differ from the current target/profile")
        rows = bound["rebinding"]["inspection"]["pods"]
        if len({row["uid"] for row in rows}) != len(rows):
            raise RuntimeError("duplicate historical GPU binding UID")
        for row in rows:
            previous = known.get(row["uid"])
            if previous and (previous["gpuUUID"], previous["container"]) != (row["gpuUUID"], row["container"]):
                raise RuntimeError("historical GPU assignment identity differs")
            if previous and previous.get("name") and row.get("name") and previous["name"] != row["name"]:
                raise RuntimeError("historical GPU Pod name differs")
            known[row["uid"]] = {**row, "name": row.get("name") or (previous or {}).get("name")}
    return known


def foreign_gpu_claims(driver, data, own_uids, gpu_scope=None):
    entries = [entry for entry in data["PodDeviceEntries"]
               if entry["ResourceName"] == "nvidia.com/gpu" and entry["PodUID"] not in own_uids
               and (gpu_scope is None or gpu_scope.intersection(legacy.flatten_ids(entry["DeviceIDs"])))]
    if not entries:
        return set()
    known = verified_gpu_binding_rows(driver.cfg)
    live_uids = None
    count_only = driver.cfg.get("gpuCandidateAuthorization") == GPU_COUNT_AUTHORIZATION
    foreign = set()
    for entry in entries:
        devices = legacy.flatten_ids(entry["DeviceIDs"])
        row = known.get(entry["PodUID"])
        if (row and entry.get("ContainerName") == driver.cfg["container"] and
                devices == [row["gpuUUID"]] and row.get("container")):
            if count_only:
                if not row.get("name"):
                    foreign.update(devices)
                    continue
                live_uids = {pod["metadata"]["uid"] for pod in driver.get(
                    "pods", "--field-selector=metadata.name=" + row["name"])["items"]}
            elif live_uids is None:
                live_uids = {pod["metadata"]["uid"] for pod in driver.get("pods")["items"]}
            # Checkpoint cleanup may lag behind an authenticated target Pod's actual removal.
            if (entry["PodUID"] not in live_uids and
                    driver.container_state(row["container"]) in ("exited", "dead", "absent")):
                continue
        foreign.update(devices)
    return foreign


def class_gpu_inventory(driver, rows, hardware, template, expected, frozen_pool=None):
    data = json.loads(Path(driver.cfg["checkpoint"]).read_bytes())["Data"]
    if isinstance(data, str):
        data = json.loads(data)
    registered = set(legacy.flatten_ids(data["RegisteredDevices"]["nvidia.com/gpu"]))
    own_uids = {r["uid"] for r in rows}
    foreign = foreign_gpu_claims(driver, data, own_uids)
    own_gpus = {r["uuid"] for r in rows}
    count_only = driver.cfg.get("gpuCandidateAuthorization") == GPU_COUNT_AUTHORIZATION
    model = next(c for c in template["containers"] if c["name"] == driver.cfg["container"])
    scopes = [env for env in model.get("env", []) if env["name"] == "ENERGYOPS_ALLOWED_GPU_UUIDS"]
    if len(scopes) > 1 or scopes and ("value" not in scopes[0] or "valueFrom" in scopes[0]):
        raise RuntimeError("GPU startup scope must be one literal allowed-device list")
    scope = set(scopes[0]["value"].split(",")) if scopes else set(hardware)
    idle = {}
    for line in capacity.command([
            "nvidia-smi", "--query-gpu=uuid,memory.used,utilization.gpu",
            "--format=csv,noheader,nounits"]).splitlines():
        gpu, memory, utilization = (v.strip() for v in line.split(","))
        idle[gpu] = float(memory) <= 32 and float(utilization) == 0
    busy = {gpu for gpu, pid in driver.processes()}
    candidates = set()
    class_scope = set()
    for gpu, fields in hardware.items():
        if not gpu.startswith("GPU-") or gpu not in registered or gpu not in scope:
            continue
        try:
            equivalent = gpu_class(fields) == expected
        except (ValueError, RuntimeError):
            continue
        if equivalent:
            class_scope.add(gpu)
        if equivalent and gpu not in foreign and (gpu in own_gpus or idle.get(gpu) and gpu not in busy):
            candidates.add(gpu)
    if count_only:
        count = driver.cfg.get("gpuCandidateCount", 0)
        if (not isinstance(count, int) or isinstance(count, bool) or count < 1 or
                len(own_gpus) > count or len(class_scope) < count or
                not own_gpus.issubset(candidates) or
                len(candidates) < driver.cfg["request"]["initialReplicas"]):
            raise RuntimeError("insufficient exclusive equivalent-class GPUs within the approved count")
        return class_scope
    if frozen_pool is not None:
        selected = set(frozen_pool)
    else:
        count = driver.cfg.get("gpuCandidateCount", 0)
        if not isinstance(count, int) or isinstance(count, bool) or count < len(own_gpus) or count < 1:
            raise RuntimeError("explicit candidate count must cover all currently resident target GPUs")
        selected = own_gpus | set(sorted(candidates - own_gpus)[:max(0, count - len(own_gpus))])
    if (not selected.issubset(candidates) or not own_gpus.issubset(selected) or
            len(selected) != driver.cfg.get("gpuCandidateCount") or
            len(selected) < driver.cfg["request"]["initialReplicas"]):
        raise RuntimeError("insufficient exclusive, approved, equivalent-class GPU inventory; unavailable=" +
                           ",".join(sorted(selected - candidates)))
    return selected


def confirmed_gpu_pool(config):
    reference = config.get("gpuCandidateConfirmation")
    if not reference:
        return None
    raw = Path(reference["id"]).read_bytes()
    if hashlib.sha256(raw).hexdigest() != reference["sha256"]:
        raise RuntimeError("GPU confirmation checksum differs")
    confirmed = json.loads(raw)
    if config.get("gpuCandidateAuthorization") == GPU_COUNT_AUTHORIZATION:
        if (confirmed["version"] != "energyops-gpu-candidate-confirmation-v2" or not confirmed["confirmed"] or
                confirmed.get("authorization") != GPU_COUNT_AUTHORIZATION or
                confirmed["candidateCount"] != config["gpuCandidateCount"] or not confirmed.get("gpuClass")):
            raise RuntimeError("explicit GPU class/count confirmation differs")
        return None
    if (confirmed["version"] != "energyops-gpu-candidate-confirmation-v1" or not confirmed["confirmed"]
            or confirmed["candidateCount"] != config["gpuCandidateCount"]
            or len(set(confirmed["gpuUUIDs"])) != config["gpuCandidateCount"]):
        raise RuntimeError("explicit GPU candidate confirmation differs from count")
    return confirmed["gpuUUIDs"]


def inspect_binding(config, benchmark, pool, frozen_pool=False):
    driver = Driver()
    driver.cfg, driver.benchmark = config, benchmark
    driver.inspector = legacy.Experiment(SimpleNamespace(
        output=None, kubeconfig=Path(config["kubeconfig"]), context=config["context"],
        namespace=config["request"]["target"]["namespace"], checkpoint=Path(config["checkpoint"]),
        node=config["node"], container=config["container"]))
    target = config["request"]["target"]
    deployment = driver.get("deployment", target["name"])
    if deployment["metadata"]["uid"] != target["uid"]:
        raise RuntimeError("inspection Deployment UID differs")
    selector = deployment["spec"]["selector"]
    if selector.get("matchExpressions"):
        raise RuntimeError("inspection requires a simple exclusive selector")
    driver.selector = ",".join(k + "=" + v for k, v in selector["matchLabels"].items())
    sets = driver.get("replicasets", "-l", driver.selector)["items"]
    driver.replica_sets = {r["metadata"]["uid"] for r in sets if any(
        o.get("controller") and o.get("kind") == "Deployment" and o["uid"] == target["uid"]
        for o in r["metadata"].get("ownerReferences", []))}
    driver.check_writers()
    pods = driver.pods()
    if any("deletionTimestamp" in p["metadata"] or not any(
            c["type"] == "Ready" and c["status"] == "True"
            for c in p["status"].get("conditions", [])) for p in pods):
        raise RuntimeError("inspection requires ready, non-terminating Pods")
    rows = driver.inspector.assignments(pods)
    template = deployment["spec"]["template"]["spec"]
    hardware = gpu_hardware()
    if config.get("rebindingPolicy") == GPU_CLASS_POLICY:
        source = config["rebindingBaseline"]
        raw = Path(source["id"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != source["sha256"]:
            raise RuntimeError("original GPU class baseline checksum differs")
        baseline = json.loads(raw)
        if (baseline["version"] != "energyops-deployment-binding-v2" or
                baseline["profileDigest"] != config["request"]["profileDigest"] or
                baseline["rebinding"]["policy"] != "exit-budget-only-same-hardware-v1" or
                baseline["rebinding"].get("baseline", {}).get("id")):
            raise RuntimeError("GPU class requires the original strict calibration baseline")
        expected = uniform_gpu_class(baseline["rebinding"]["inspection"]["hardware"])
        confirmed_pool = confirmed_gpu_pool(config)
        count_only = config.get("gpuCandidateAuthorization") == GPU_COUNT_AUTHORIZATION
        if frozen_pool and not count_only and (confirmed_pool is None or set(confirmed_pool) != set(pool)):
            raise RuntimeError("runtime GPU inventory differs from the user's confirmed proposal")
        pool = class_gpu_inventory(driver, rows, hardware, template, expected,
                                   frozen_pool=pool if frozen_pool else confirmed_pool)
    if not rows or not {r["uuid"] for r in rows}.issubset(set(pool)):
        raise RuntimeError("inspection found an unmeasured physical GPU")
    snapshot_pool = {r["uuid"] for r in rows} if config.get("gpuCandidateAuthorization") == GPU_COUNT_AUTHORIZATION else pool
    max_temperature = config["protocol"]["maxTemperatureC"]
    capacity.gpu_snapshot([(r["url"], r["uuid"], r["container"]) for r in rows], snapshot_pool, max_temperature)
    for row in rows:
        capacity.gpu_snapshot([(row["url"], row["uuid"], row["container"])], [row["uuid"]], max_temperature)
    hardware = {gpu: fields for gpu, fields in hardware.items() if gpu in pool}
    versions, inspected = set(), []
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    for row in rows:
        metrics = driver.metrics(row["url"])
        if metrics["running"] or metrics["waiting"]:
            raise RuntimeError("inspection target has active inference traffic")
        identity = driver.identity(row["url"], row["uid"])
        if (identity.get("admissionClosed") is not False or identity.get("enginePaused") is not False or
                identity.get("inflight") != 0):
            raise RuntimeError("inspection lifecycle is draining, frozen or has active requests")
        with opener.open(row["url"] + "/version", timeout=5) as response:
            versions.add(json.load(response)["version"])
        name = next(p["metadata"]["name"] for p in pods if p["metadata"]["uid"] == row["uid"])
        inspected.append({"name": name, "uid": row["uid"], "url": row["url"], "gpuUUID": row["uuid"],
                          "container": row["container"], "bootID": identity["bootID"]})
    if versions != {benchmark["engine"]["version"]} or set(hardware) != set(pool):
        raise RuntimeError("inspection runtime version or physical GPU inventory differs")
    machine = Path("/etc/machine-id").read_bytes() + repr(os.uname()).encode()
    resources = binding_resources(driver, template)
    after = driver.get("deployment", target["name"])
    if (after["metadata"]["resourceVersion"] != deployment["metadata"]["resourceVersion"] or
            {p["metadata"]["uid"] for p in driver.pods()} != {r["uid"] for r in rows}):
        raise RuntimeError("deployment or Pod membership changed during inspection")
    return {"at": utc(), "deploymentResourceVersion": deployment["metadata"]["resourceVersion"],
            "nodeIdentity": hashlib.sha256(machine).hexdigest(), "runtimeVersion": versions.pop(),
            "lifecycleSHA256": config["lifecycleScript"]["sha256"], "hardware": hardware,
            "resources": resources, "pods": inspected}


class Driver:
    def __init__(self):
        self.benchmark = None
        self.started = None
        self.stop_at = math.inf
        self.formal = None
        self.sender = None
        self.tasks = set()
        self.records = {}
        self.routes = []
        self.history = {}
        self.bindings = {}
        self.known_uids = set()
        self.closed = False
        self.fenced = set()
        self.pod_tasks = {}
        self.identities = {}
        self.exits = {}
        self.exit_error = None
        self.monitor = None
        self.control = None
        self.native = None
        self.native_check_at = 0
        self.entries = {}
        self.admitted = set()
        self.next_index = 0
        self.gpu_pids = {}
        self.gpu_releases = {}
        self.hardware_class = None
        self.load_observation = None
        self.formal_rps_dist = None
        self.formal_arrival_modes = None
        self.aibrix = None
        self.aibrix_observation = None
        self.profile_hardware = None
        self.zeus_power = None
        self.frequency_control = None
        self.clock_monitor = None
        self.power_monitor = None
        self.power_error = None
        self.power_arrivals = deque()
        self.zeus_owner = None
        self.calibration_energy = None
        self.calibration_ids = None
        self.calibration_ending = False
        self.priority = None

    def get(self, *args):
        return json.loads(subprocess.check_output(
            self.inspector.kube + ["get", *args, "-o", "json"],
            text=True, timeout=20, stderr=subprocess.PIPE))

    def processes(self):
        return self.inspector.processes()

    def initialize(self, value):
        self.cfg = c = value["config"]
        self.benchmark = value.get("benchmark")
        self.group = c.get("group") or "P"
        from energyops_priority import validate_config
        validate_config(c)
        if self.group == "R":
            from energyops_priority import NativePriority
            self.priority = NativePriority(c)
        if self.group == "Z":
            from energyops_zeus_power import load_profile, calibration_profile
            (calibration_profile if c.get("zeusCalibration") else load_profile)(c)
        from energyops_frequency_control import validate_config as validate_frequency
        self.frequency_identity = validate_frequency(c)
        if self.group == "A":
            from energyops_aibrix import Controller
            self.aibrix = Controller(c)
        self.protocol, self.slo = c["protocol"], c["slo"]
        self.count_only = c.get("gpuCandidateAuthorization") == GPU_COUNT_AUTHORIZATION
        self.pool = set(value["gpuUUIDs"])
        self.output = Path(value["output"])
        self.inspector = legacy.Experiment(SimpleNamespace(
            output=self.output, kubeconfig=Path(c["kubeconfig"]), context=c["context"],
            namespace=c["request"]["target"]["namespace"], checkpoint=Path(c["checkpoint"]),
            node=c["node"], container=c["container"]))
        target = c["request"]["target"]
        deployment = self.get("deployment", target["name"])
        if deployment["metadata"]["uid"] != target["uid"]:
            raise RuntimeError("Deployment UID differs")
        if self.priority:
            self.priority.check_engine(deployment["spec"]["template"])
        if self.aibrix:
            self.aibrix.check_deployment(deployment["spec"]["template"], gpu_class_confirmation(gpu_hardware()))
        self.exit_root = Path(c["drainDirectory"])
        if hashlib.sha256(Path(c["lifecycleScript"]["id"]).read_bytes()).hexdigest() != c["lifecycleScript"]["sha256"]:
            raise RuntimeError("lifecycle script checksum differs")
        container = next(v for v in deployment["spec"]["template"]["spec"]["containers"]
                         if v["name"] == c["container"])
        env = {v["name"]: v.get("value") for v in container["env"]}
        if (env.get("ENERGYOPS_EXIT_DIRECTORY") != str(self.exit_root) or
                env.get("ENERGYOPS_TARGET_UID") != target["uid"] or
                float(env.get("ENERGYOPS_EXIT_TIMEOUT_SECONDS", "0")) != seconds(c["exitTimeout"]) or
                deployment["spec"]["template"]["spec"].get("terminationGracePeriodSeconds", 0) <
                seconds(c["exitTimeout"]) + seconds(c["protocol"]["requestTimeout"])):
            raise RuntimeError("Deployment exit protocol/deadline differs")
        selector = deployment["spec"]["selector"]
        if selector.get("matchExpressions"):
            raise RuntimeError("expression selectors are not supported by this adapter")
        self.selector = ",".join(k + "=" + v for k, v in selector["matchLabels"].items())
        self.inspector.selector = self.selector
        service = self.get("service", c["service"])
        if service["spec"]["selector"] != selector["matchLabels"]:
            raise RuntimeError("Service is not exclusively bound to the target")
        sets = self.get("replicasets", "-l", self.selector)["items"]
        self.replica_sets = {r["metadata"]["uid"] for r in sets
                             if any(o.get("controller") and o["uid"] == target["uid"]
                                    for o in r["metadata"].get("ownerReferences", []))}
        self.check_writers()
        if c.get("rebindingBaseline", {}).get("id"):
            binding_path = Path(c["binding"]["id"])
            raw = binding_path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != c["binding"]["sha256"]:
                raise RuntimeError("rebinding checksum differs")
            document = json.loads(raw)
            bound = document["rebinding"]["inspection"]
            if c.get("rebindingPolicy") == GPU_CLASS_POLICY:
                if (document["version"] != "energyops-deployment-binding-v3" or
                        document["rebinding"]["policy"] != GPU_CLASS_POLICY):
                    raise RuntimeError("runtime GPU reuse policy differs from binding evidence")
                self.hardware_class = uniform_gpu_class(bound["hardware"])
            current = inspect_binding(c, self.benchmark, sorted(self.pool), frozen_pool=True)
            for key in ("nodeIdentity", "runtimeVersion", "lifecycleSHA256", "hardware", "resources"):
                if key == "hardware" and self.count_only:
                    matches = uniform_gpu_class(current[key]) == uniform_gpu_class(bound[key])
                else:
                    matches = current[key] == bound[key]
                if not matches:
                    raise RuntimeError("runtime equivalence inspection differs: " + key)
        manifest_path = Path(c["manifest"]["id"])
        manifest_bytes = manifest_path.read_bytes()
        if hashlib.sha256(manifest_bytes).hexdigest() != c["manifest"]["sha256"]:
            raise RuntimeError("workload manifest checksum differs")
        manifest = json.loads(manifest_bytes)
        dataset = manifest_path.parent / manifest["dataset"]["file"]
        if hashlib.sha256(dataset.read_bytes()).hexdigest() != manifest["dataset"]["sha256"]:
            raise RuntimeError("frozen QA dataset checksum differs")
        for name, expected in manifest["tokenizer"]["fileSHA256"].items():
            if hashlib.sha256((Path(manifest["tokenizer"]["path"]) / name).read_bytes()).hexdigest() != expected:
                raise RuntimeError("frozen tokenizer checksum differs")
        self.data = [json.loads(line) for line in dataset.read_text().split("\n") if line]
        if len(self.data) != manifest["dataset"]["records"]:
            raise RuntimeError("frozen QA record count differs from manifest")
        inference = manifest["inference"]
        if self.benchmark:
            if self.benchmark["manifest"] != manifest:
                raise RuntimeError("benchmark manifest differs")
            self.request_policy = self.benchmark["request"]
            self.data = [r for r in self.data if self.request_policy["minInputTokens"] <= r["inputTokens"]
                         <= self.request_policy["maxInputTokens"]]
            if not self.data or inference["api"] != self.request_policy["api"]:
                raise RuntimeError("benchmark workload/API differs")
        else:
            if (inference["api"] != "completions" or not inference["chatTemplateApplied"] or
                    inference["temperature"] != 0 or inference["ignoreEos"]):
                raise RuntimeError("unsupported frozen inference protocol")
            self.request_policy = inference
        if c.get("profileCell"):
            from energyops_aibrix_collection import profiling_records
            self.data = profiling_records(c, self.data)
        self.max_tokens = self.request_policy["maxTokens"]
        if c.get("profileCell"):
            self.max_tokens = c["profileCell"]["outputTokens"]
        horizon = (seconds(self.protocol["preparationTimeout"]) +
                   c["request"]["taskSeconds"] + c["request"]["drainSeconds"] +
                   seconds(self.protocol["resultTimeout"]))
        self.trace = self.schedule(horizon)
        if c.get("dynamic"):
            if self.aibrix and c["aibrix"].get("rateObservation") == "arrival-count-v1":
                from energyops_aibrix import ArrivalCountObservation
                self.load_observation = ArrivalCountObservation(c["aibrix"]["rateWindowSeconds"])
            else:
                self.load_observation = ArrivalObservation(
                    seconds(c["dynamic"].get("observationWindow") or 20_000_000_000),
                    c["dynamic"].get("observationMode") or "linear-current")
        self.arrivals = [r["atSeconds"] for r in self.trace]
        digest = hashlib.sha256()
        with (self.output / "trace-index.jsonl").open("x") as handle:
            for item in self.trace:
                raw = json.dumps(item, sort_keys=True, ensure_ascii=False).encode()
                digest.update(raw + b"\n")
                index = without_text(item)
                index["requestBodySHA256"] = hashlib.sha256(raw).hexdigest()
                handle.write(json.dumps(index) + "\n")
        self.trace_id = digest.hexdigest()
        self.formal_trace = None
        if c.get("comparisonID"):
            replayed_digest = None
            if c.get("formalTrace"):
                self.formal_trace, replayed_digest = replay(
                    c["formalTrace"], self.data, c["request"]["taskSeconds"])
            else:
                self.formal_trace = self.schedule(c["request"]["taskSeconds"], formal=True)
            formal_digest = hashlib.sha256()
            with (self.output / "formal-trace-index.jsonl").open("x") as handle:
                for item in self.formal_trace:
                    if not c.get("formalTrace"):
                        item["requestID"] = "formal-" + item["requestID"]
                    raw = json.dumps(item, sort_keys=True, ensure_ascii=False).encode()
                    formal_digest.update(raw + b"\n")
                    index = without_text(item)
                    index["requestBodySHA256"] = hashlib.sha256(raw).hexdigest()
                    handle.write(json.dumps(index) + "\n")
            self.formal_trace_id = formal_digest.hexdigest()
            if replayed_digest is not None and replayed_digest != self.formal_trace_id:
                raise RuntimeError("formal replay digest differs")
            if self.formal_rps_dist is not None:
                plan = {"version": "energyops-rps-dist-v1",
                        "arrivalMode": c["dynamic"]["arrivalMode"],
                        "bucketSeconds": 1, "changingStageNoiseSigma": 0.1,
                        "smoothWindowSeconds": 10, "risingStagesMonotonic": True,
                        "expectedRequests": math.fsum(self.formal_rps_dist),
                        "rpsDist": self.formal_rps_dist}
                if self.formal_arrival_modes is not None:
                    plan["arrivalModes"] = self.formal_arrival_modes
                with (self.output / "formal-rps-dist.json").open("xb") as handle:
                    handle.write(workload.json_bytes(plan))
            self.trace_id = hashlib.sha256(
                ("atomic-formal-splice-v1:" + self.trace_id + ":" + self.formal_trace_id).encode()).hexdigest()
        pods = self.pods()
        rows = self.inspector.assignments(pods)
        self.bindings = {r["uid"]: r for r in rows}
        self.known_uids = set(self.bindings)
        if (len(rows) != value["initialReplicas"] or
                not 1 <= len(rows) <= c["maxReplicas"] or
                not {r["uuid"] for r in rows}.issubset(self.pool)):
            raise RuntimeError("initial replica/GPU assignment differs")
        ours = {r["uuid"] for r in rows}
        self.protected = {p for p in self.processes() if p[0] not in ours}
        for row in rows:
            metrics = self.metrics(row["url"])
            if metrics["running"] or metrics["waiting"]:
                raise RuntimeError("target already has inference traffic")
        self.log = (self.output / "requests.jsonl").open("x")
        if self.priority:
            lifecycle.atomic_json(self.output / "priority-preflight.json", {
                "sourceContract": self.cfg["priority"]["sourceContract"],
                "router": self.cfg["priority"]["router"],
                "labels": self.cfg["priority"]["labels"], "formalTrace": self.cfg["formalTrace"],
                "liveRequests": sum(v == "live" for v in self.priority.labels.values()),
                "batchRequests": sum(v == "batch" for v in self.priority.labels.values()),
                "gatewayQueuing": False, "nativePreemptionModified": False,
                "sloPolicy": "unchanged-all-requests"})
        if c.get("profileCell"):
            self.profile_hardware = gpu_class_confirmation(gpu_hardware())
            with (self.output / "profile-hardware.json").open("x") as handle:
                json.dump(self.profile_hardware, handle)
        snap = observe_meter_snapshot(c.get("meter"))
        energy_j = snap.get("energyJoules") or {}
        if not set(self.pool).issubset(energy_j):
            raise RuntimeError("cpca-meter snapshot missing configured GPU UUIDs")
        self.inventory()
        self.exit_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        if (self.exit_root / "active.json").exists():
            raise RuntimeError("an unresolved exit-protocol owner remains; no takeover")
        self.control = {"runID": c["request"]["runID"], "nonce": uuid.uuid4().hex,
                        "targetUID": target["uid"], "scriptSHA256": c["lifecycleScript"]["sha256"]}
        lifecycle.atomic_json(self.exit_root / "active.json", self.control)
        lifecycle.atomic_json(self.output / "exit-owner.json", self.control)
        if self.group in ("Z", "P-f"):
            self.zeus_owner = value["leaseOwner"]
        if self.group in ("K", "G", "V", "W"):
            import energyops_keda as native
            cls = (native.FixedLoadPowerKeda if self.group == "W" else
                   native.FixedLoadKVKeda if self.group == "V" else
                   native.FixedLoadGPUKeda if self.group == "G" else native.FixedLoadKeda)
            self.native = cls(c, self.output, value["leaseOwner"])
        capacity.write_json(self.output / "preflight.json", {
            "sourceMode": "live", "target": target, "deploymentTemplate": deployment["spec"]["template"],
            "serviceUID": service["metadata"]["uid"], "assignments": rows,
            "protectedProcesses": sorted(self.protected), "datasetSHA256": manifest["dataset"]["sha256"],
            "traceSHA256": self.trace_id, "questionReuse": c["allowQuestionReuse"],
            "formalTraceSHA256": self.formal_trace_id if self.formal_trace is not None else None,
            "arrivalModel": (c.get("dynamic") or {}).get("arrivalMode") or "poisson",
            "offeredQps": c["request"]["qps"],
            "semanticCorrectnessAssessed": False})
        return {}

    def check_writers(self):
        target = self.cfg["request"]["target"]["name"]
        for obj in self.get("hpa")["items"]:
            if obj["spec"]["scaleTargetRef"]["name"] == target:
                raise RuntimeError("competing target HPA")
        try:
            objects = self.get("scaledobjects.keda.sh")["items"]
        except subprocess.CalledProcessError as exc:
            output = exc.stderr.decode() if isinstance(exc.stderr, bytes) else str(exc.stderr)
            if not re.fullmatch(r'error: the server doesn\'t have a resource type "[^"]+"(?: in group "[^"]+")?', output.strip()):
                raise
            objects = []
        for obj in objects:
            if obj["spec"]["scaleTargetRef"]["name"] == target:
                raise RuntimeError("competing target ScaledObject")

    def schedule(self, duration, formal=False):
        dynamic = self.cfg.get("dynamic") or {}
        mode = dynamic.get("arrivalMode")
        if mode == "smoothed-poisson" or mode == "hybrid" and formal:
            stages = dynamic["qpsStages"] if formal else None
            if formal:
                validate_stages(stages)
            rates = workload.build_rps_dist(
                duration, self.cfg["request"]["qps"], stages=stages, seed=self.cfg["seed"])
            paced_seconds = None
            if mode == "hybrid":
                paced_seconds, offset = [], 0
                for stage in stages:
                    count = stage["durationSeconds"]
                    paced = stage["startQps"] == stage["endQps"]
                    paced_seconds.extend([paced] * count)
                    if paced:
                        rates[offset:offset + count] = [float(stage["startQps"])] * count
                    offset += count
            trace = workload.schedule(
                self.data, self.cfg["request"]["qps"], duration, self.cfg["seed"],
                self.max_tokens, self.cfg["allowQuestionReuse"], rps_dist=rates,
                paced_seconds=paced_seconds)
            if formal:
                self.formal_rps_dist = rates
                self.formal_arrival_modes = (["paced" if paced else "poisson"
                                              for paced in paced_seconds]
                                             if paced_seconds is not None else None)
        elif mode in ("paced", "hybrid"):
            stages = dynamic["qpsStages"] if formal else [
                {"name": "preparation", "durationSeconds": math.ceil(duration),
                 "startQps": self.cfg["request"]["qps"], "endQps": self.cfg["request"]["qps"]}]
            trace = paced_schedule(self.data, stages, self.cfg["seed"],
                                   self.max_tokens, self.cfg["allowQuestionReuse"])
            if not formal:
                trace = [row for row in trace if row["atSeconds"] < duration]
        elif formal and dynamic:
            trace = dynamic_schedule(self.data, self.cfg["dynamic"]["qpsStages"],
                                     self.cfg["seed"], self.max_tokens, self.cfg["allowQuestionReuse"])
        else:
            trace = capacity.schedule(self.data, self.cfg["request"]["qps"], duration,
                                      self.cfg["seed"], self.max_tokens, self.cfg["allowQuestionReuse"])
        if self.benchmark:
            for row in trace:
                row.update(temperature=self.request_policy["temperature"],
                           ignoreEos=self.request_policy["ignoreEos"],
                           minOutputTokens=self.request_policy["minOutputTokens"])
        if self.cfg.get("profileCell"):
            for row in trace:
                row.update(ignoreEos=True, minOutputTokens=self.max_tokens, temperature=0)
        return trace

    async def completion(self, host, port, item, scheduled):
        if self.priority:
            _, priority = self.priority.classify(item)
            return await benchmark_requests.completion(
                host, port, item, scheduled, seconds(self.protocol["requestTimeout"]),
                self.cfg["servedModel"], api=self.request_policy["api"], priority=priority)
        if self.benchmark or self.cfg.get("profileCell"):
            return await benchmark_requests.completion(
                host, port, item, scheduled, seconds(self.protocol["requestTimeout"]),
                self.cfg["servedModel"], api=self.request_policy["api"])
        return await benchmark_requests.completion(host, port, item, scheduled,
                                                   seconds(self.protocol["requestTimeout"]), self.cfg["servedModel"])

    def verify_model_pod(self, pod):
        model = next((c for c in pod["spec"]["containers"] if c["name"] == self.cfg["container"]), {})
        args = model.get("command", []) + model.get("args", [])
        revisions = [arg.split("=", 1)[1] for arg in args if arg.startswith("--revision=")]
        revisions += [args[i + 1] for i, arg in enumerate(args[:-1]) if arg == "--revision"]
        models = [args[i + 1] for i, arg in enumerate(args[:-1]) if arg == "--model"]
        models += [arg.split("=", 1)[1] for arg in args if arg.startswith("--model=")]
        positional = model.get("args", [])
        if positional and positional[0].startswith("/"):
            models.append(positional[0])
        else:
            models += [args[i + 1] for i, arg in enumerate(args[:-1])
                       if arg == "serve" and args[i + 1].startswith("/")]
        revision = self.benchmark["model"]["revision"]
        pinned = revisions == [revision] if revisions else (
            len(models) == 1 and models[0].rstrip("/").endswith("/" + revision))
        if model.get("image") != self.cfg["runtimeImage"] or not pinned:
            raise RuntimeError("actual Pod model/image differs from the deployment binding")

    def pods(self):
        pods = self.get("pods", "-l", self.selector)["items"]
        for p in pods:
            if self.priority:
                from energyops_priority import scheduling_policy
                model = next(c for c in p["spec"]["containers"] if c["name"] == self.cfg["container"])
                if model["image"] != self.cfg["runtimeImage"] or scheduling_policy(model) != ["priority"]:
                    raise RuntimeError("R Pod image or native scheduling policy differs")
            if self.benchmark:
                self.verify_model_pod(p)
            if not any(o.get("controller") and o["uid"] in self.replica_sets
                       for o in p["metadata"].get("ownerReferences", [])):
                raise RuntimeError("Pod owner is outside the authorized Deployment")
        return sorted(pods, key=lambda p: p["metadata"]["uid"])

    def metrics(self, url):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url + "/metrics", timeout=5) as response:
            lines = response.read().decode().splitlines()
        return lifecycle.counters("\n".join(lines))

    def identity(self, url, uid):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url + "/_energyops/state", timeout=5) as response:
            value = json.load(response)
        if (value.get("version") != lifecycle.VERSION or value.get("podUID") != uid or
                value.get("scriptSHA256") != self.cfg["lifecycleScript"]["sha256"] or
                not value.get("bootID")):
            raise RuntimeError("Pod lifecycle admission helper is missing or differs")
        previous = self.identities.get(uid)
        if previous is not None and value["bootID"] != previous["bootID"]:
            raise RuntimeError("Pod API process restarted")
        self.identities[uid] = value
        return value

    async def watch_exits(self):
        try:
            while True:
                await self.poll_exits()
                if self.native and self.native.uid and not self.native.removing and (
                        time.monotonic() >= self.native_check_at):
                    self.native_check_at = time.monotonic() + 2
                    try:
                        await asyncio.to_thread(self.native.scope)
                    except Exception:
                        await asyncio.to_thread(self.native.freeze)
                        raise
                await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.exit_error = str(exc) or type(exc).__name__
            self.fenced.update(self.bindings)
            self.routes = []

    async def poll_exits(self):
        for uid, identity in list(self.identities.items()):
            folder = self.exit_root / uid / identity["bootID"]
            request_path = folder / "request.json"
            if not request_path.exists():
                continue
            request = await asyncio.to_thread(lifecycle.read_json, request_path)
            binding = {k: self.control[k] for k in ("runID", "nonce", "targetUID")}
            binding.update(podUID=uid, bootID=identity["bootID"])
            if any(request.get(k) != value for k, value in binding.items()):
                raise RuntimeError("exit request has wrong run/Pod/process ownership")
            self.fenced.add(uid)
            self.routes = [route for route in self.routes if route[2] != uid]
            ack_path = folder / "routing-ack.json"
            if not self.pod_tasks.get(uid) and not ack_path.exists():
                await asyncio.to_thread(lifecycle.atomic_json, ack_path, {
                    **request, "at": utc(), "routingFenced": True, "inflight": 0})
            final_path = folder / "final.json"
            if not final_path.exists():
                continue
            final = await asyncio.to_thread(lifecycle.read_json, final_path)
            ack = final.get("routingAck") or {}
            if (any(final.get(k) != value for k, value in binding.items()) or
                    final.get("version") != lifecycle.VERSION or
                    final.get("scriptSHA256") != self.control["scriptSHA256"] or
                    final.get("tokenSource") != "vllm:generation_tokens_total" or
                    final.get("admissionClosed") is not True or final.get("enginePaused") is not True or
                    final.get("inflight") != 0 or final.get("running") != 0 or final.get("waiting") != 0 or
                    not isinstance(final.get("tokens"), (int, float)) or
                    not math.isfinite(final["tokens"]) or final["tokens"] < 0 or
                    any(ack.get(k) != value for k, value in binding.items()) or
                    ack.get("requestedAt") != request["requestedAt"] or
                    ack.get("routingFenced") is not True or ack.get("inflight") != 0 or
                    timestamp(ack["at"]) > timestamp(final["startedAt"]) or
                    timestamp(final["at"]) < timestamp(final["startedAt"]) or
                    timestamp(final["at"]) > time.time() or
                    timestamp(final["at"]) - timestamp(final["startedAt"]) >
                    seconds(self.protocol["maxReadSkew"])):
                raise RuntimeError("exit final counter is not completely proven")
            sha256 = lifecycle.digest(final)
            if uid in self.exits:
                if self.exits[uid]["snapshotSHA256"] != sha256:
                    raise RuntimeError("final snapshot changed after persistence")
                continue
            await asyncio.to_thread(lifecycle.atomic_json, self.output / "exits" / (uid + ".json"), final)
            row = self.bindings[uid]
            self.exits[uid] = {
                "version": lifecycle.VERSION, "runID": binding["runID"],
                "scriptSHA256": final["scriptSHA256"], "snapshotSHA256": sha256,
                "startedAt": final["startedAt"], "at": final["at"], "routingFencedAt": ack["at"],
                "admissionClosed": True, "enginePaused": True, "inflight": 0,
                "pod": {"name": row["pod"], "uid": uid, "bootID": identity["bootID"],
                        "gpuUUID": row["uuid"], "container": row["container"],
                        "deleting": True, "ready": False, "restarts": 0,
                        "tokens": final["tokens"], "running": 0, "waiting": 0}}

    async def confirm_exits(self, values):
        for value in values:
            uid = value["pod"]["uid"]
            expected = self.exits.get(uid)
            if (expected is None or expected["snapshotSHA256"] != value["snapshotSHA256"] or
                    expected["pod"] != value["pod"]):
                raise RuntimeError("Ledger receipt does not match the persisted exit")
            folder = self.exit_root / uid / value["pod"]["bootID"]
            await asyncio.to_thread(lifecycle.atomic_json, folder / "receipt.json", {
                **{k: self.control[k] for k in ("runID", "nonce", "targetUID")},
                "podUID": uid, "bootID": value["pod"]["bootID"],
                "snapshotSHA256": value["snapshotSHA256"], "ledgerPersisted": True, "at": utc()})

    def inventory(self):
        if self.power_error:
            raise RuntimeError("Z power controller failed: " + self.power_error)
        count_only = getattr(self, "count_only", False)
        if self.hardware_class is not None:
            hardware = (self.zeus_power.hardware(gpu_hardware)
                        if self.zeus_power is not None else gpu_hardware())
            if not count_only and any(gpu_class(hardware.get(gpu, [])) != self.hardware_class for gpu in self.pool):
                raise RuntimeError("live GPU hardware class changed during the run")
        if self.group not in ("K", "G", "V", "W"):
            self.check_writers()
        pods = self.pods()
        if self.priority:
            deployment = self.get("deployment", self.cfg["request"]["target"]["name"])
            self.priority.check_engine(deployment["spec"]["template"])
            hardware = gpu_hardware()
        endpoints = self.get("endpointslices", "-l",
                             "kubernetes.io/service-name=" + self.cfg["service"])["items"]
        endpoint_uids = {e["targetRef"]["uid"] for es in endpoints for e in es.get("endpoints", [])
                         if e.get("conditions", {}).get("ready") is True
                         and e.get("targetRef", {}).get("kind") == "Pod"}
        rows, routes = [], []
        for p in pods:
            uid = p["metadata"]["uid"]
            self.known_uids.add(uid)
            status = next((s for s in p["status"].get("containerStatuses", [])
                           if s["name"] == self.cfg["container"]), {})
            deleting = bool(p["metadata"].get("deletionTimestamp"))
            ready = not deleting and uid in endpoint_uids and any(
                c["type"] == "Ready" and c["status"] == "True"
                for c in p["status"].get("conditions", []))
            row = {"name": p["metadata"]["name"], "uid": uid, "ready": ready, "deleting": deleting,
                   "restarts": status.get("restartCount", 0), "metricError": ""}
            if uid in self.bindings:
                cached = self.bindings[uid]
                row.update(gpuUUID=cached["uuid"], container=cached["container"], url=cached["url"])
            try:
                assignment = self.inspector.assignments([p])[0]
                self.bindings[uid] = assignment
                row.update(gpuUUID=assignment["uuid"], container=assignment["container"],
                           url=assignment["url"])
                if assignment["uuid"] not in self.pool:
                    raise RuntimeError("GPU allocation is outside the fixed pool")
                if count_only and gpu_class(hardware.get(assignment["uuid"], [])) != self.hardware_class:
                    raise RuntimeError("allocated GPU differs from the approved hardware class")
            except (KeyError, StopIteration, RuntimeError) as exc:
                if ready:
                    raise
                row["metricError"] = str(exc) or "Pod allocation unavailable"
            if row.get("url"):
                try:
                    identity = self.identity(row["url"], uid)
                    row["bootID"] = identity["bootID"]
                    ready = ready and not identity["admissionClosed"]
                    row["ready"] = ready
                except Exception as exc:
                    if ready:
                        raise
                    row["metricError"] = str(exc)
            if ready and uid not in self.fenced:
                if self.benchmark and uid not in getattr(self, "model_verified", set()):
                    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
                    with opener.open(row["url"] + "/v1/models", timeout=5) as response:
                        models = json.load(response)
                    if not any(model.get("id") == self.cfg["servedModel"] for model in models.get("data", [])):
                        raise RuntimeError("served benchmark model differs")
                    with opener.open(row["url"] + "/version", timeout=5) as response:
                        version = json.load(response)
                    if version.get("version") != self.benchmark["engine"]["version"]:
                        raise RuntimeError("served benchmark engine version differs")
                    self.model_verified = getattr(self, "model_verified", set()) | {uid}
                routes.append((p["status"]["podIP"], 8000, uid))
            rows.append(row)
        if not endpoint_uids.issubset(self.known_uids):
            raise RuntimeError("Service endpoints are outside the bound Deployment")
        allocated = [r["gpuUUID"] for r in rows if r.get("gpuUUID")]
        if self.priority:
            self.priority.check_power(hardware, allocated)
        if len(set(allocated)) != len(allocated):
            raise RuntimeError("GPU sharing between replicas is outside this protocol")
        if count_only and (len(pods) > self.cfg["gpuCandidateCount"] or
                           len(set(allocated)) > self.cfg["gpuCandidateCount"]):
            raise RuntimeError("target residency exceeds the user-approved GPU count")
        ownership_scope = set(allocated) if count_only else self.pool
        if self.hardware_class is not None:
            data = json.loads(Path(self.cfg["checkpoint"]).read_bytes())["Data"]
            if isinstance(data, str):
                data = json.loads(data)
            if ownership_scope.intersection(foreign_gpu_claims(
                    self, data, self.known_uids, ownership_scope if count_only else None)):
                raise RuntimeError("an external Pod acquired the frozen GPU inventory")
        processes = self.processes()
        if not self.protected.issubset(processes):
            raise RuntimeError("a protected pre-existing GPU process disappeared")
        allowed_pids = set()
        for row in rows:
            if row.get("container"):
                try:
                    pids = capacity.container_pids(row["container"])
                    self.gpu_pids.setdefault(row["uid"], set()).update(
                        pid for gpu, pid in processes if gpu == row.get("gpuUUID") and pid in pids)
                    allowed_pids.update(pids)
                except Exception:
                    if not row["deleting"]:
                        raise
        for uid, pids in self.gpu_pids.items():
            if uid not in self.gpu_releases:
                allowed_pids.update(pids)
        if any(uuid in ownership_scope and (count_only or (uuid, pid) not in self.protected) and pid not in allowed_pids
               for uuid, pid in processes):
            raise RuntimeError("unexpected external process occupies the fixed GPU pool")
        temperatures = capacity.command([
            "nvidia-smi", "--query-gpu=uuid,temperature.gpu", "--format=csv,noheader,nounits"])
        for line in temperatures.splitlines():
            uuid, value = (v.strip() for v in line.split(","))
            if uuid in ownership_scope and float(value) >= self.protocol["maxTemperatureC"]:
                raise RuntimeError("GPU temperature safety limit")
        return rows, routes, len(endpoint_uids)

    def container_state(self, container):
        # Docker runs on containerd too, so only the Pod status tells which of the two to ask.
        if self.inspector.runtime == "containerd":
            cmd = ["crictl", "inspect", "--output", "json", container]
            result = subprocess.run(cmd, capture_output=True, text=True, timeout=10)
            if result.returncode != 0 and "permission denied" in result.stderr.lower():
                result = subprocess.run(["sudo", "-n"] + cmd, capture_output=True, text=True, timeout=10)
            if result.returncode == 0:
                raw = json.loads(result.stdout).get("status", {}).get("state", "")
                mapping = {"CONTAINER_RUNNING": "running", "CONTAINER_EXITED": "exited", "CONTAINER_CREATED": "created"}
                return mapping.get(raw, raw.lower() or "unknown")
            if "not found" in result.stderr.lower():
                return "absent"
            raise RuntimeError("cannot prove model container state: " + result.stderr.strip())
        result = subprocess.run(
            ["docker", "inspect", "--type", "container", container, "--format", "{{json .State}}"],
            capture_output=True, text=True, timeout=10)
        if result.returncode == 0:
            return json.loads(result.stdout)["Status"]
        if ("No such object: " + container in result.stderr or
                "No such container: " + container in result.stderr):
            return "absent"
        raise RuntimeError("cannot prove model container state: " + result.stderr.strip())

    def gpu_allocations(self):
        data = json.loads(Path(self.cfg["checkpoint"]).read_bytes())["Data"]
        if isinstance(data, str):
            data = json.loads(data)
        candidates = {}
        for entry in data["PodDeviceEntries"]:
            if (entry["PodUID"] not in self.known_uids or
                    entry["ResourceName"] != "nvidia.com/gpu"):
                continue
            devices = legacy.flatten_ids(entry["DeviceIDs"])
            if entry["ContainerName"] != self.cfg["container"] or len(devices) != 1:
                raise RuntimeError("target GPU residency requires one GPU in the model container")
            uid = entry["PodUID"]
            if uid in candidates:
                raise RuntimeError("duplicate target GPU allocation")
            candidates[uid] = devices[0]
        for uid, binding in self.bindings.items():
            if uid in candidates and candidates[uid] != binding["uuid"]:
                raise RuntimeError("target GPU allocation changed")
            candidates.setdefault(uid, binding["uuid"])
        allocations = {}
        processes = self.processes()
        for uid, gpu in candidates.items():
            if uid in self.gpu_releases:
                continue
            binding = self.bindings.get(uid)
            if binding:
                state = self.container_state(binding["container"])
                if state in ("exited", "dead", "absent"):
                    known = self.gpu_pids.get(uid, set())
                    if not known:
                        raise RuntimeError("cannot prove released GPU process identity")
                    if not any(pid in known for uuid, pid in processes):
                        proof = {"version": "energyops-gpu-release-v1", "runID": self.cfg["request"]["runID"],
                                 "uid": uid, "gpuUUID": gpu, "container": binding["container"], "at": utc(),
                                 "containerState": state, "gpuProcessesGone": True,
                                 "knownGPUPIDs": sorted(known), "observedGPUPIDs": [],
                                 "source": "docker-state+nvml"}
                        lifecycle.atomic_json(self.output / "gpu-releases" / (uid + ".json"), proof)
                        self.gpu_releases[uid] = {**proof, "sha256": lifecycle.digest(proof)}
                        continue
            if gpu not in self.pool or gpu in allocations:
                raise RuntimeError("invalid or shared target GPU residency")
            allocations[gpu] = uid
        if getattr(self, "count_only", False) and len(allocations) > self.cfg["gpuCandidateCount"]:
            raise RuntimeError("target GPU residency exceeds the user-approved count")
        return allocations

    async def sample(self, payload=None):
        if self.exit_error:
            raise RuntimeError("exit protocol failed: " + self.exit_error)
        began = utc()
        if self.profile_hardware is not None:
            hardware = await asyncio.to_thread(gpu_hardware)
            if gpu_class_confirmation(hardware) != self.profile_hardware:
                raise RuntimeError("profiling GPU hardware class changed during the run")
        if self.aibrix:
            deployment = await asyncio.to_thread(self.get, "deployment", self.cfg["request"]["target"]["name"])
            hardware = await asyncio.to_thread(gpu_hardware)
            self.aibrix.check_deployment(deployment["spec"]["template"], gpu_class_confirmation(hardware))
        native_state = None
        if self.native:
            if self.native.uid or self.native.removing:
                native_state = await asyncio.to_thread(self.native.state)
            else:
                await asyncio.to_thread(self.native.writers)
        elif self.group in ("K", "G", "V", "W"):
            await asyncio.to_thread(self.check_writers)
        rows, routes, endpoints = await asyncio.to_thread(self.inventory)

        meter_snapshot = (payload or {}).get("meterSnapshot") if isinstance(payload, dict) else None
        if meter_snapshot is None:
            raise RuntimeError("meterSnapshot is required (direct DCGM/vLLM scraping fallback is disabled)")
        by_uid = {r.get("podUID"): r for r in (meter_snapshot.get("readings") or []) if isinstance(r, dict)}
        for row in rows:
            reading = by_uid.get(row["uid"])
            if reading is None:
                row["metricError"] = "missing meter reading for Pod " + row["uid"]
                continue
            row["running"] = float(reading.get("running", 0))
            row["waiting"] = float(reading.get("waiting", 0))
            row["tokens"] = float(reading.get("outputTokens", 0))
            gpus = reading.get("gpuUUIDs") or []
            if len(gpus) == 1 and gpus[0]:
                row["gpuUUID"] = gpus[0]
            row["metricError"] = ""
        if self.formal is not None:
            for row in rows:
                uid = row["uid"]
                if not row["ready"] or row["metricError"] or uid in self.formal_uids:
                    continue
                if uid not in self.entries:
                    dynamic_p = self.group in ("P", "P-f", "A") and self.cfg.get("dynamic")
                    if not (self.group in ("K", "G", "V", "W") or dynamic_p) or uid in self.admitted or (
                            row["tokens"] != 0 or row["running"] != 0 or row["waiting"] != 0):
                        raise RuntimeError("new Pod must have a proven idle zero counter before routing")
                    entry = {"version": "energyops-vllm-entry-v1",
                             "runID": self.cfg["request"]["runID"], "at": utc(), "routingFenced": True,
                             "pod": {k: v for k, v in row.items() if k != "url"}}
                    await asyncio.to_thread(
                        lifecycle.atomic_json, self.output / "entries" / (uid + ".json"), entry)
                    self.entries[uid] = {**entry, "snapshotSHA256": lifecycle.digest(entry)}
        self.routes = [route for route in routes if route[2] not in self.fenced and
                       any(r["uid"] == route[2] and not r["metricError"] for r in rows)]
        self.admitted.update(r[2] for r in self.routes)
        allocations_before = await asyncio.to_thread(self.gpu_allocations)
        energy = {"energyJ": dict(meter_snapshot.get("energyJoules") or {})}
        allocations_after = await asyncio.to_thread(self.gpu_allocations)
        now = time.monotonic()
        stable = bool(routes)
        for row in rows:
            if row["metricError"] or not row["ready"]:
                stable = False
                continue
            samples = self.history.setdefault(row["uid"], [])
            samples.append({"atSeconds": now, "waiting": row["waiting"]})
            cutoff = now - seconds(self.protocol["steadyWindow"])
            samples[:] = [s for s in samples if s["atSeconds"] >= cutoff]
            duration = samples[-1]["atSeconds"] - samples[0]["atSeconds"]
            stable = stable and len(samples) >= self.protocol["queueBlocks"] + 1 and (
                duration >= seconds(self.protocol["steadyWindow"]) -
                2 * seconds(self.protocol["sampleInterval"]))
            if len(samples) >= 2:
                width = seconds(self.protocol["steadyWindow"]) / self.protocol["queueBlocks"]
                blocks = []
                for block in range(self.protocol["queueBlocks"]):
                    left = cutoff + block * width
                    values = [s["waiting"] for s in samples if left <= s["atSeconds"] < left + width]
                    if not values:
                        stable = False
                        break
                    blocks.append({"atSeconds": left + width / 2, "waiting": sum(values) / len(values)})
                if len(blocks) == self.protocol["queueBlocks"]:
                    stable = stable and capacity.slope(blocks) <= self.protocol["maxQueueGrowth"]
        self.last_rows = rows
        if self.cfg.get("profileCell"):
            with (self.output / "profile-queues.jsonl").open("a") as handle:
                handle.write(json.dumps({"at": utc(), "waiting": sum(r["waiting"] for r in rows),
                                         "replicas": len(rows)}) + "\n")
        observation = (self.load_observation.sample(now - self.started)
                       if self.load_observation and self.started is not None else {})
        if self.load_observation is not None:
            observation["routedPodUIDs"] = [route[2] for route in self.routes]
        if self.aibrix and self.started is not None:
            end = time.time()
            width = (self.cfg["aibrix"].get("lengthWindowSeconds") or
                     seconds(self.cfg["dynamic"]["observationWindow"]))
            self.aibrix_observation = {
                "windowEnd": end, "windowStart": end - width,
                "records": [{"inputTokens": r["inputTokens"], "outputTokens": r["outputTokens"]}
                            for r in self.records.values() if r.get("success") is True
                            and end - width <= timestamp(r["finishedAt"]) <= end]}
            if self.cfg["aibrix"].get("rateObservation") == "arrival-count-v1":
                self.aibrix_observation.update(
                    rateObservation="arrival-count-v1",
                    rateWindow=self.load_observation.last_sample,
                    lengthWindowSeconds=width)
            observation["aibrixObservation"] = self.aibrix_observation
        power_state = await self.read_power_state()
        return {"startedAt": began, "at": utc(), "loadStartedAt": self.started_utc if self.started else None,
                "traceID": self.trace_id, "pods": rows, "energyJ": energy["energyJ"],
                "gpuAllocationsBefore": allocations_before, "gpuAllocationsAfter": allocations_after,
                "gpuReleases": list(self.gpu_releases.values()),
                "exits": list(self.exits.values()), "entries": list(self.entries.values()),
                "nativeKeda": native_state,
                **({"zeusPower": power_state} if power_state is not None else {}),
                **({"frequencyControl": self.frequency_control.audit()}
                   if self.frequency_control is not None else {}),
                "quality": self.quality(), "taskQuality": self.quality(True) if self.formal is not None else None,
                "queuesStable": stable, "inflight": len(self.tasks), "endpoints": endpoints,
                **observation}

    async def read_power_state(self):
        return await asyncio.to_thread(self.zeus_power.audit) if self.zeus_power is not None else None

    def cohort(self, begin, end):
        indexes = range(bisect.bisect_left(self.arrivals, begin), bisect.bisect_left(self.arrivals, end))
        expected = len(indexes)
        records = [self.records[i] for i in indexes if i in self.records]
        successes = [r for r in records if r["success"]]
        good = [r for r in successes if r["ttftMs"] <= self.slo["ttftP99MaxMs"]
                and (r["tpotMs"] is None or r["tpotMs"] <= self.slo["tpotP99MaxMs"])]
        p = capacity.replay.percentile
        return {"expected": expected, "completed": len(records), "pending": expected - len(records),
                "successRate": len(successes) / expected if expected else 0,
                "goodputRate": len(good) / expected if expected else 0,
                "ttftP99Ms": p([r["ttftMs"] for r in successes]) or 0,
                "tpotP99Ms": p([r["tpotMs"] for r in successes if r["tpotMs"] is not None]) or 0,
                "maxSendLagMs": max((r["sendLagMs"] for r in records), default=0),
                "clientOutputTokens": sum(r["outputTokens"] or 0 for r in records)}

    def passes(self, q):
        return (q["expected"] >= self.slo["minRequests"] and not q["pending"] and
                q["successRate"] >= self.slo["minCompletionRate"] and
                q["goodputRate"] >= self.slo["minGoodputRate"] and
                q["ttftP99Ms"] <= self.slo["ttftP99MaxMs"] and
                q["tpotP99Ms"] <= self.slo["tpotP99MaxMs"] and
                q["maxSendLagMs"] <= seconds(self.protocol["maxSendLag"]) * 1000)

    def quality(self, formal=False):
        if not self.started:
            return {"beginAt": utc(), "endAt": utc(), "expected": 0}
        elapsed = time.monotonic() - self.started
        if not formal or self.formal is None:
            end = max(0, elapsed - seconds(self.protocol["requestTimeout"]))
            begin = max(0, end - seconds(self.protocol["steadyWindow"]))
        else:
            begin, end = self.formal, min(elapsed, self.stop_at - self.started)
        q = self.cohort(begin, end)
        q["beginAt"] = dt.datetime.fromtimestamp(self.started_wall + begin, dt.timezone.utc).isoformat()
        q["endAt"] = dt.datetime.fromtimestamp(self.started_wall + end, dt.timezone.utc).isoformat()
        window, step = seconds(self.slo["window"]), seconds(self.slo["step"])
        q["rollingPass"] = True
        at = begin
        checked = 0
        while at + window <= end + 1e-6:
            q["rollingPass"] = q["rollingPass"] and self.passes(self.cohort(at, at + window))
            checked += 1
            at += step
        q["rollingPass"] = q["rollingPass"] and checked > 0
        return q

    async def one(self, index, route, offered_at=None):
        item = self.trace[index]
        if route is None:
            record = {"requestID": item["requestID"], "success": False, "qualityPass": False,
                      "ttftMs": None, "tpotMs": None, "outputTokens": None,
                      "sendLagMs": max(0, (time.monotonic() - self.started - item["atSeconds"]) * 1000),
                      "error": "no ready route or explicit inflight safety limit", "finishedAt": utc()}
        else:
            host, port, uid = route
            record = await self.completion(host, port, item, self.started + item["atSeconds"])
            record["podUID"] = uid
        record["scheduledAtSeconds"] = item["atSeconds"]
        if self.priority:
            kind, priority = self.priority.classify(item)
            record.update(workloadClass=kind or "preparation", priority=priority,
                          routingPolicy="priority-binary-threshold-v1", gatewayWaitMs=0)
        if offered_at is not None:
            record["offeredAtSeconds"] = offered_at
        self.records[index] = record
        self.log.write(json.dumps(record) + "\n")
        if (self.calibration_ids is not None and not self.calibration_ending and
                self.calibration_ids.issubset({r["requestID"] for r in self.records.values()})):
            self.calibration_ending = True
            await asyncio.to_thread(self.calibration_end_energy)

    async def send(self):
        while self.next_index < len(self.trace) and not self.closed:
            index = self.next_index
            scheduled = self.started + self.trace[index]["atSeconds"]
            if scheduled >= self.stop_at:
                return
            delay = scheduled - time.monotonic()
            if delay > 0:
                await asyncio.sleep(min(delay, 0.1))
                continue
            route = None
            if self.routes and len(self.tasks) < self.protocol["maxInflight"]:
                route = (self.priority.select(self.trace[index], self.routes, self.pod_tasks)
                         if self.priority else self.routes[index % len(self.routes)])
            offered_at = None
            if self.load_observation is not None:
                offered_at = time.monotonic() - self.started
                self.load_observation.emit(offered_at)
            if self.zeus_power is not None:
                self.power_arrivals.append(time.monotonic())
            task = asyncio.create_task(self.one(index, route) if offered_at is None
                                       else self.one(index, route, offered_at))
            self.track(task, route)
            self.next_index += 1

    def track(self, task, route):
        self.tasks.add(task)
        owned = self.pod_tasks.setdefault(route[2], set()) if route else set()
        owned.add(task)

        def finished(value):
            self.tasks.discard(value)
            owned.discard(value)

        task.add_done_callback(finished)

    async def warmup(self, payload=None):
        await self.sample(payload)
        if not self.routes:
            raise RuntimeError("no ready routes for warmup")
        semaphore = asyncio.Semaphore(self.protocol["warmupConcurrency"])

        async def warm(route, i):
            async with semaphore:
                item = self.trace[i % len(self.trace)]
                result = await self.completion(route[0], route[1], item, time.monotonic())
                if not result["success"]:
                    raise RuntimeError("warmup completion failed: " + result["error"])

        await asyncio.wait_for(asyncio.gather(*(
            warm(route, i) for route in self.routes
            for i in range(self.protocol["warmupRequests"]))),
            seconds(self.protocol["warmupTimeout"]))
        for route in self.routes:
            q = await asyncio.to_thread(self.metrics, "http://" + route[0] + ":" + str(route[1]))
            if q["running"] or q["waiting"]:
                raise RuntimeError("warmup has not drained")
        self.history.clear()
        return {}

    def arm_power(self):
        if (self.group != "Z" or self.zeus_power is not None or self.started is not None or
                self.control is None or self.zeus_owner is None or self.closed):
            raise RuntimeError("Z power arming is only allowed once after replica preparation")
        from energyops_zeus_power import LiveGuard, PowerSession, CalibrationSession, load_profile, digest, protocol_digest
        c = self.cfg
        self.inventory()
        rows = self.inspector.assignments(self.pods())
        expected = c["request"]["initialReplicas"]
        if (len(rows) != expected or len(self.routes) != expected or
                {r["uid"] for r in rows} != {r[2] for r in self.routes}):
            raise RuntimeError("Z initial replicas must all be ready before power arming")
        for row in rows:
            metrics = self.metrics(row["url"])
            if metrics["running"] or metrics["waiting"]:
                raise RuntimeError("Z power arming requires drained initial replicas")
        deployment = self.get("deployment", c["request"]["target"]["name"])
        if deployment["spec"]["replicas"] != expected:
            raise RuntimeError("Z desired replica count changed before power arming")
        ours = {r["uuid"] for r in rows}
        hardware = gpu_hardware()
        profile = load_profile(c) if not c.get("zeusCalibration") else {
            "gpuClass": gpu_class_confirmation({k: v for k, v in hardware.items() if k in ours}),
            "engineTemplateSHA256": digest(deployment["spec"]["template"])}
        if (profile["gpuClass"] != gpu_class_confirmation(
                {k: v for k, v in hardware.items() if k in ours}) or
                profile["engineTemplateSHA256"] != digest(deployment["spec"]["template"])):
            raise RuntimeError("Z independent measurements differ from prepared GPU hardware")
        processes = capacity.command([
            "nvidia-smi", "--query-compute-apps=gpu_uuid,pid",
            "--format=csv,noheader,nounits"]).splitlines()
        guard = LiveGuard(c, rows, self.zeus_owner, deployment, processes, hardware)
        if (c.get("zeusCalibration") or {}).get("recoveryProbe"):
            probe_config = copy.deepcopy(c)
            probe_config["zeusCalibration"]["powerWatts"] = c["zeusCalibration"]["recoveryProbeWatts"]
            probe = CalibrationSession(probe_config, rows, guard, self.output / "zeus-power-probe")
            try:
                probe.step({"runID": c["request"]["runID"], "targetUID": c["request"]["target"]["uid"],
                            "at": time.time(), "valid": True, "qps": c["request"]["qps"]})
            finally:
                probe.close()
        session = CalibrationSession if c.get("zeusCalibration") else PowerSession
        self.zeus_power = session(c, rows, guard, self.output / "zeus-power")
        if c.get("zeusCalibration"):
            self.calibration_hardware = {k: v for k, v in hardware.items() if k in ours}
            observation = {"runID": c["request"]["runID"], "targetUID": c["request"]["target"]["uid"],
                           "at": time.time(), "valid": True, "qps": c["request"]["qps"]}
            self.zeus_power.step(observation)
            lifecycle.atomic_json(self.output / "calibration-hardware.json", {
                "gpuClass": profile["gpuClass"], "engineTemplateSHA256": profile["engineTemplateSHA256"],
                "gpuUUIDs": sorted(ours), "protocolSHA256": protocol_digest(c["protocol"]),
                "sloSHA256": digest(c["slo"])})

    def frequency_snapshot(self):
        from energyops_zeus_power import digest
        from energyops_frequency_control import ready_frequency_pods
        self.inventory()
        rows = self.inspector.assignments(ready_frequency_pods(self.pods(), self.cfg["container"]))
        deployment = self.get("deployment", self.cfg["request"]["target"]["name"])
        if digest(deployment["spec"]["template"]) != self.frequency_identity["engineTemplateSHA256"]:
            raise RuntimeError("P-f engine template differs from the measured frequency profile")
        hardware = gpu_hardware()
        ours = {row["uuid"] for row in rows}
        if gpu_class_confirmation({key: value for key, value in hardware.items() if key in ours}) != self.frequency_identity["gpuClass"]:
            raise RuntimeError("P-f GPU class differs from its frequency references")
        processes = capacity.command([
            "nvidia-smi", "--query-compute-apps=gpu_uuid,pid",
            "--format=csv,noheader,nounits"]).splitlines()
        return {"assignments": rows, "deployment": deployment, "processes": processes,
                "hardware": hardware, "leaseOwner": self.zeus_owner}

    def arm_frequency(self):
        if (self.group != "P-f" or self.frequency_control is not None or self.started is not None or
                self.control is None or self.zeus_owner is None or self.closed):
            raise RuntimeError("P-f arming requires prepared initial replicas before traffic")
        from energyops_frequency_control import ClockSession
        self.frequency_control = ClockSession(
            self.cfg, self.frequency_snapshot, self.output / "frequency-control")

    def calibration_end_energy(self):
        try:
            if (self.cfg.get("zeusCalibration") or {}).get("smClocks"):
                end = self.calibration_token_counters()
                lifecycle.atomic_json(self.output / "calibration-tokens.json", {
                    "begin": self.calibration_token_begin, "end": end,
                    "scope": "formal-only; preparation drained before baseline",
                    "serverOutputTokens": sum(end[uid] - tokens
                                              for uid, tokens in self.calibration_token_begin.items())})
            uuids = set(self.zeus_power.audit()["original"])
            snap = observe_meter_snapshot(self.cfg.get("meter"))
            ej = {u: float((snap.get("energyJoules") or {})[u]) for u in uuids}
            self.calibration_energy.update(endAt=utc(), endJ=ej, endMeterSnapshotID=snap.get("id"))
            lifecycle.atomic_json(self.output / "calibration-energy.json", self.calibration_energy)
        except Exception as exc:
            self.power_error = "calibration energy acquisition failed: " + str(exc)
            self.closed = True

    def calibration_token_counters(self):
        snap = observe_meter_snapshot(self.cfg.get("meter"))
        by_uid = {r.get("podUID"): r for r in (snap.get("readings") or []) if isinstance(r, dict)}
        values = {}
        for uid in self.formal_uids:
            reading = by_uid.get(uid)
            if reading is None:
                raise RuntimeError("missing meter reading for Pod " + uid)
            if float(reading.get("running", 0)) or float(reading.get("waiting", 0)):
                raise RuntimeError("frequency token boundary requires drained engines")
            values[uid] = float(reading.get("outputTokens", 0))
        return values

    async def watch_power(self):
        try:
            while True:
                now = time.monotonic()
                while self.power_arrivals and self.power_arrivals[0] < now - 20:
                    self.power_arrivals.popleft()
                if self.cfg.get("zeusCalibration") or self.formal is None or now - self.started < 20:
                    await asyncio.to_thread(self.zeus_power.hold)
                elif not self.closed:
                    await asyncio.to_thread(self.zeus_power.step, {
                        "runID": self.cfg["request"]["runID"],
                        "targetUID": self.cfg["request"]["target"]["uid"],
                        "at": time.time(), "valid": True, "qps": len(self.power_arrivals) / 20})
                else:
                    await asyncio.to_thread(self.zeus_power.hold)
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.power_error = str(exc)
            self.closed = True
            self.routes = []
            try:
                await asyncio.to_thread(self.zeus_power.close)
            except Exception as recovery:
                self.power_error += "; recovery: " + str(recovery)

    async def watch_clocks(self):
        deadline = time.monotonic()
        try:
            while True:
                await asyncio.to_thread(self.zeus_power.sample_clocks)
                deadline += 5
                await asyncio.sleep(max(0, deadline - time.monotonic()))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.power_error = "SM frequency acquisition failed: " + str(exc)
            self.closed = True
            self.routes = []

    async def watch_frequency(self):
        deadline = time.monotonic()
        try:
            while True:
                await asyncio.to_thread(self.frequency_control.sample)
                deadline += 5
                await asyncio.sleep(max(0, deadline - time.monotonic()))
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self.power_error = "P-f frequency acquisition failed: " + str(exc)
            self.closed = True
            self.routes = []

    async def call(self, op, value):
        if op in ("warmup", "start", "formal") and getattr(self, "group", "P") == "P-f":
            if self.frequency_control is None or self.power_error:
                raise RuntimeError("P-f load requires armed frequency recovery")
        if (op in ("warmup", "start", "formal") and getattr(self, "group", "P") == "Z" and
                (self.zeus_power is None or self.power_error)):
            raise RuntimeError("Z load requires prepared replicas and armed power recovery")
        if op == "init":
            result = await asyncio.to_thread(self.initialize, value)
            self.monitor = asyncio.create_task(self.watch_exits())
            return result
        if op == "zeus-arm":
            await asyncio.to_thread(self.arm_power)
            self.power_monitor = asyncio.create_task(self.watch_power())
            if (self.cfg.get("zeusCalibration") or {}).get("smClocks"):
                self.clock_monitor = asyncio.create_task(self.watch_clocks())
            return {}
        if op == "frequency-arm":
            await asyncio.to_thread(self.arm_frequency)
            self.clock_monitor = asyncio.create_task(self.watch_frequency())
            return {}
        if op == "frequency-set":
            if self.group != "P-f" or self.formal is None or self.closed or self.frequency_control is None:
                raise RuntimeError("P-f frequency write requires the active formal phase")
            rows = self.inspector.assignments(self.pods())
            mhz = value["mhz"]
            if mhz and (len(rows), mhz) not in (
                    (r["replicas"], r["mhz"]) for r in self.cfg["frequencyControl"]["rules"]):
                raise RuntimeError("P-f cannot lock an unmeasured replica/frequency layout")
            await asyncio.to_thread(self.frequency_control.set, mhz)
            return {}
        if op == "zeus-calibration-boundary":
            if not self.cfg.get("zeusCalibration") or self.formal is not None:
                raise RuntimeError("independent calibration boundary only")
            self.closed = True
            if self.sender:
                await self.sender
            if self.tasks:
                await asyncio.wait_for(asyncio.gather(*self.tasks.copy()),
                                       seconds(self.protocol["requestTimeout"]) + 5)
            for uid, row in self.bindings.items():
                if uid in self.exits:
                    continue
                metrics = await asyncio.to_thread(self.metrics, row["url"])
                if metrics["running"] or metrics["waiting"]:
                    raise RuntimeError("calibration preparation traffic has not drained")
            return {}
        if op == "confirm-exits":
            await self.confirm_exits(value)
            return {}
        if op == "sample":
            return await self.sample(value)
        if op == "aibrix-decide":
            from energyops_aibrix import digest
            if (self.aibrix is None or self.formal is None or self.closed or
                    value.get("observation") is None or
                    digest(value["observation"]) != digest(self.aibrix_observation)):
                raise RuntimeError("AIBrix decision requires the latest acquired live observation")
            observed = value["observation"]
            if len(observed["records"]) < self.slo["minRequests"]:
                raise RuntimeError("AIBrix completed-request length observation is insufficient")
            result = await asyncio.to_thread(self.aibrix.solve, value["qps"], observed["records"])
            return {"observationAt": value["at"], **result, "evidence": result}
        if op == "warmup":
            return await self.warmup(value)
        if op == "start":
            if self.started is not None:
                raise RuntimeError("load cannot restart or reset at t0")
            self.started = time.monotonic()
            self.started_wall = time.time()
            self.started_utc = utc()
            self.sender = asyncio.create_task(self.send())
            return {}
        if op == "formal":
            if self.started is None or self.formal is not None:
                raise RuntimeError("invalid formal boundary")
            self.formal_uids = {r["uid"] for r in self.last_rows}
            if self.formal_trace is not None:
                if self.cfg.get("zeusCalibration"):
                    uuids = set((await self.read_power_state())["original"])
                    if self.cfg["zeusCalibration"].get("smClocks"):
                        self.calibration_token_begin = await asyncio.to_thread(self.calibration_token_counters)
                    begin = utc()
                    snap = await asyncio.to_thread(observe_meter_snapshot, self.cfg.get("meter"))
                    ej = {u: float((snap.get("energyJoules") or {})[u]) for u in uuids}
                    self.calibration_energy = {"beginAt": begin, "beginJ": ej, "beginMeterSnapshotID": snap.get("id")}
                    self.calibration_ids = {r["requestID"] for r in self.formal_trace}
                now = time.time()
                self.formal = now - self.started_wall
                cutoff = bisect.bisect_left(self.arrivals, self.formal)
                if self.next_index > cutoff or value["durationSeconds"] != self.cfg["request"]["taskSeconds"]:
                    raise RuntimeError("formal trace cannot replace already dispatched arrivals")
                self.trace = self.trace[:cutoff] + [
                    {**item, "atSeconds": self.formal + item["atSeconds"]} for item in self.formal_trace]
                self.arrivals = [r["atSeconds"] for r in self.trace]
                self.stop_at = self.started + self.formal + value["durationSeconds"]
                result = {
                    "t0": dt.datetime.fromtimestamp(now, dt.timezone.utc).isoformat(),
                    "stopAt": dt.datetime.fromtimestamp(
                        now + value["durationSeconds"], dt.timezone.utc).isoformat(),
                    "formalTraceID": self.formal_trace_id, "formalRequests": len(self.formal_trace),
                    "steadyPrefixRequests": cutoff, "formalOffsetSeconds": self.formal,
                    "loadReset": False}
                lifecycle.atomic_json(self.output / "formal-boundary.json", result)
                if self.cfg.get("zeusCalibration"):
                    self.next_index = cutoff
                    self.closed = False
                    self.sender = asyncio.create_task(self.send())
                return result
            self.formal = timestamp(value["t0"]) - self.started_wall
            self.stop_at = self.started + timestamp(value["stopAt"]) - self.started_wall
            return {}
        if op in ("native-hold", "native-release", "native-freeze"):
            if self.native is None:
                raise RuntimeError("native resource mutation requires group K")
            return await asyncio.to_thread(getattr(self.native, op.removeprefix("native-")))
        if op == "stop":
            self.closed = True
            if self.sender:
                await self.sender
            return {}
        if op == "finish":
            frequency_error = None
            self.closed = True
            if self.sender:
                await self.sender
            if self.tasks:
                _, pending = await asyncio.wait(self.tasks.copy(),
                                                timeout=seconds(self.protocol["resultTimeout"]))
                for task in pending:
                    task.cancel()
                if pending:
                    await asyncio.gather(*pending, return_exceptions=True)
            if hasattr(self, "log"):
                self.log.flush()
            if self.clock_monitor is not None:
                self.clock_monitor.cancel()
                await asyncio.gather(self.clock_monitor, return_exceptions=True)
                self.clock_monitor = None
            if self.power_monitor is not None:
                self.power_monitor.cancel()
                await asyncio.gather(self.power_monitor, return_exceptions=True)
                self.power_monitor = None
            if self.zeus_power is not None:
                await asyncio.to_thread(self.zeus_power.close)
                if self.power_error:
                    raise RuntimeError("Z failed, original caps restored: " + self.power_error)
            if self.frequency_control is not None:
                await asyncio.to_thread(self.frequency_control.close)
                if self.power_error:
                    frequency_error = "P-f failed, original clocks restored: " + self.power_error
            if self.native and self.native.uid and not self.native.gone:
                raise RuntimeError("owned native writer remains; exit owner retained")
            if self.control is not None:
                if self.exit_error:
                    raise RuntimeError("exit owner retained: " + self.exit_error)
                await self.poll_exits()
                for uid, identity in self.identities.items():
                    folder = self.exit_root / uid / identity["bootID"]
                    if (folder / "request.json").exists() and not (folder / "receipt.json").exists():
                        raise RuntimeError("unacknowledged exit; owner retained for reconciliation")
                if self.monitor is not None:
                    self.monitor.cancel()
                    await asyncio.gather(self.monitor, return_exceptions=True)
                    self.monitor = None
                owner = self.exit_root / "active.json"
                if lifecycle.read_json(owner) != self.control:
                    raise RuntimeError("exit-protocol owner changed")
                owner.unlink()
                fd = os.open(self.exit_root, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
                self.control = None
            if frequency_error:
                raise RuntimeError(frequency_error)
            return {}
        raise RuntimeError("unsupported adapter operation")


async def main():
    driver = Driver()
    try:
        while line := await asyncio.to_thread(sys.stdin.readline):
            try:
                request = json.loads(line)
                if request.get("deadlineAt"):
                    remaining = max(0, timestamp(request["deadlineAt"]) - time.time())
                    result = await asyncio.wait_for(
                        driver.call(request["op"], request.get("input")), remaining)
                else:
                    result = await driver.call(request["op"], request.get("input"))
                reply = {"result": result}
            except Exception as exc:
                reply = {"error": str(exc) or type(exc).__name__}
            print(json.dumps(reply, allow_nan=False), flush=True)
    finally:
        if hasattr(driver, "protocol"):
            await driver.call("finish", None)
        if hasattr(driver, "log"):
            driver.log.close()


if __name__ == "__main__":
    if sys.argv[1:2] == ["--inspect-binding"]:
        parser = argparse.ArgumentParser(description="Read-only local binding inspection; no load or scaling")
        parser.add_argument("--inspect-binding", action="store_true")
        parser.add_argument("--input", type=Path, required=True)
        args = parser.parse_args()
        config = json.loads(args.input.read_bytes())
        raw = Path(config["profile"]["id"]).read_bytes()
        if hashlib.sha256(raw).hexdigest() != config["profile"]["sha256"]:
            raise SystemExit("inspection profile checksum differs")
        profile = json.loads(raw)
        print(json.dumps(inspect_binding(config, profile["benchmark"]["identity"], profile["gpuUUIDs"]),
                         allow_nan=False))
    elif sys.argv[1:] != ["--driver"]:
        raise SystemExit("use energyops fixed-load-live; this adapter has no scale entrypoint")
    else:
        asyncio.run(main())
