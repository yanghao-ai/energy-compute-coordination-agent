"""KEDA resources of the K, G, V and W groups: one run-bound ScaledObject, its HPA and their metrics."""

import datetime as dt
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time
from types import SimpleNamespace
import urllib.error
import urllib.parse
import urllib.request
import uuid

ERRORS = (RuntimeError, ValueError, OSError, subprocess.SubprocessError, KeyError, TypeError)


def module(name, filename):
    spec = importlib.util.spec_from_file_location(name, Path(__file__).resolve().parents[1] / filename)
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


def stamp():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def parsed(value):
    # Go trims fractional trailing zeros; Python 3.10 requires millisecond/microsecond precision.
    normalized = re.sub(r"\.(\d{1,9})(?=Z$|[+-]\d{2}:\d{2}$)",
                        lambda match: "." + match[1][:6].ljust(6, "0"), value)
    result = dt.datetime.fromisoformat(normalized.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("KEDA timestamps require a timezone")
    return result


def waiting_scaled_object(name, namespace, target, annotations, minimum, maximum,
                          polling, metadata, behavior):
    return {"apiVersion": "keda.sh/v1alpha1", "kind": "ScaledObject",
            "metadata": {"name": name, "namespace": namespace, "annotations": annotations},
            "spec": {"scaleTargetRef": {"apiVersion": "apps/v1", "kind": "Deployment", "name": target},
                     "minReplicaCount": minimum, "maxReplicaCount": maximum,
                     "pollingInterval": polling,
                     "advanced": {"restoreToOriginalReplicaCount": False,
                                  "horizontalPodAutoscalerConfig": {"behavior": behavior}},
                     "triggers": [{"type": "prometheus", "metricType": "AverageValue",
                                   "metadata": metadata}]}}


def fixed_load_native_spec(value):
    spec = json.loads(json.dumps(value))
    advanced = spec.get("advanced", {})
    # KEDA's typed round-trip omits false and materializes an empty modifiers struct.
    advanced.setdefault("restoreToOriginalReplicaCount", False)
    if advanced.get("scalingModifiers") == {}:
        advanced.pop("scalingModifiers")
    return spec


def read(path):
    return json.loads(path.read_text())


def digest(data):
    return hashlib.sha256(data).hexdigest()


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temporary = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    try:
        with temporary.open("x", encoding="utf-8") as handle:
            temporary.chmod(0o600)
            json.dump(value, handle, ensure_ascii=False, indent=2, allow_nan=False)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        if temporary.exists():
            temporary.unlink()


def ready(pod):
    return (not pod["metadata"].get("deletionTimestamp") and
            any(c["type"] == "Ready" and c["status"] == "True"
                for c in pod.get("status", {}).get("conditions", [])))


def fixed_load_metric_quantity(value):
    text = str(value)
    divisors = {"m": 1000, "u": 1000000, "n": 1000000000}
    number = float(text[:-1]) / divisors[text[-1]] if text and text[-1] in divisors else float(text)
    if not math.isfinite(number):
        raise ValueError("nonfinite native metric quantity")
    return number


class FixedLoadKeda:
    """Own only a run-bound ScaledObject; the native HPA remains the sole normal Scale writer."""

    def __init__(self, config, output, lease_owner):
        self.cfg, self.output, self.lease_owner = config, Path(output), lease_owner
        self.target, self.policy = config["request"]["target"], config["nativeKeda"]
        self.kube = ["kubectl", "--kubeconfig", config["kubeconfig"], "--context", config["context"],
                     "-n", self.target["namespace"], "--request-timeout=8s"]
        self.name = "fixed-load-" + digest(config["request"]["runID"].encode())[:24]
        self.uid, self.hpa_uid, self.expected = None, None, None
        self.released, self.removing, self.gone = False, False, False
        self.release_at = None
        self.create_unknown = False
        self.last_metric_ok = None
        self.annotations = {"energyops/run-id": config["request"]["runID"],
                            "energyops/target-uid": self.target["uid"],
                            "energyops/lease-owner": lease_owner}
        parsed = urllib.parse.urlparse(self.policy["serverAddress"])
        if parsed.hostname != parsed.hostname.split(".")[0] + "." + self.target["namespace"] + ".svc":
            raise RuntimeError("KEDA metrics server must be a named Service in the target namespace")
        svc = self.obj("get", "service", parsed.hostname.split(".")[0])
        port = parsed.port or 80
        if not any(p["port"] == port for p in svc["spec"]["ports"]):
            raise RuntimeError("KEDA metrics Service port differs")
        self.prom_url = "http://" + svc["spec"]["clusterIP"] + ":" + str(port)
        self.metric = 'vllm:num_requests_waiting{job=' + json.dumps(self.policy["metricJob"]) + '}'

    def command(self, *args, value=None):
        result = subprocess.run(self.kube + list(args),
                                input=json.dumps(value) if value is not None else None,
                                capture_output=True, text=True, timeout=20)
        if result.returncode:
            raise RuntimeError("kubectl " + " ".join(args) + ": " + result.stderr.strip())
        return result.stdout

    def obj(self, *args):
        raw = self.command(*args, "-o", "json")
        if not raw.strip() and "--ignore-not-found" in args:
            return None
        return json.loads(raw)

    def scope(self):
        lease = self.obj("get", "lease", self.cfg["leaseName"])
        spec = lease["spec"]
        renewed = parsed(spec["renewTime"]).timestamp()
        if (spec.get("holderIdentity") != self.lease_owner or
                lease["metadata"]["annotations"].get("energyops/target-uid") != self.target["uid"] or
                time.time() >= renewed + spec["leaseDurationSeconds"] or
                time.time() >= parsed(self.cfg["validUntil"]).timestamp() or
                self.obj("get", "deployment", self.target["name"])["metadata"]["uid"] != self.target["uid"]):
            raise RuntimeError("KEDA grant/Lease/target scope lost")

    def document(self, minimum, maximum):
        p = self.policy
        behavior = {
            "scaleUp": {"stabilizationWindowSeconds": p["upStabilizationSeconds"],
                        "policies": [{"type": "Pods", "value": p["upPods"],
                                      "periodSeconds": p["upPeriodSeconds"]}]},
            "scaleDown": {"stabilizationWindowSeconds": p["downStabilizationSeconds"],
                          "policies": [{"type": "Pods", "value": p["downPods"],
                                        "periodSeconds": p["downPeriodSeconds"]}]}}
        return waiting_scaled_object(
            self.name, self.target["namespace"], self.target["name"], self.annotations,
            minimum, maximum, p["pollingSeconds"],
            {"serverAddress": p["serverAddress"], "query": "sum(" + self.metric + ")",
             "threshold": str(p["threshold"]), "ignoreNullValues": "false"}, behavior)

    def writers(self):
        target = self.target["name"]
        scaled = [s for s in self.obj("get", "scaledobjects.keda.sh")["items"]
                  if s["spec"]["scaleTargetRef"]["name"] == target]
        hpas = [h for h in self.obj("get", "hpa")["items"]
                if h["spec"]["scaleTargetRef"]["name"] == target]
        for obj in scaled:
            if (obj["metadata"]["name"] != self.name or self.uid is None or
                    obj["metadata"]["uid"] != self.uid or
                    any(obj["metadata"].get("annotations", {}).get(k) != v
                        for k, v in self.annotations.items())):
                raise RuntimeError("unknown competing ScaledObject; no adoption or deletion")
            if not self.removing and fixed_load_native_spec(obj["spec"]) != fixed_load_native_spec(
                    self.expected["spec"]):
                raise RuntimeError("KEDA ScaledObject policy changed")
        for hpa in hpas:
            if (not self.uid or not any(o.get("controller") and o["uid"] == self.uid
                                       for o in hpa["metadata"].get("ownerReferences", [])) or
                    self.hpa_uid is not None and hpa["metadata"]["uid"] != self.hpa_uid):
                raise RuntimeError("unknown competing HPA; no adoption or deletion")
            self.hpa_uid = hpa["metadata"]["uid"]
        if len(scaled) > 1 or len(hpas) > 1:
            raise RuntimeError("multiple target writers")
        return scaled, hpas

    def prometheus(self, query):
        parameters = {"query": query}
        if getattr(self, "query_time", None) is not None:
            parameters["time"] = self.query_time
        url = self.prom_url + "/api/v1/query?" + urllib.parse.urlencode(parameters)
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open(url, timeout=3) as response:
            value = json.load(response)
        if value.get("status") != "success" or value["data"]["resultType"] != "vector":
            raise RuntimeError("KEDA Prometheus query failed")
        return value["data"]["result"]

    def metric_freshness_query(self):
        return "min(timestamp(" + self.metric + "))"

    def state(self):
        scaled, hpas = self.writers()
        if self.removing:
            self.gone = not scaled and not hpas
            return {"ready": False, "gone": self.gone, "released": self.released,
                    "scaledUID": self.uid, "hpaUID": self.hpa_uid}
        ready = bool(scaled and hpas)
        value = {"ready": False, "gone": False, "released": self.released,
                 "scaledUID": self.uid, "hpaUID": self.hpa_uid}
        if ready:
            so, hpa = scaled[0], hpas[0]
            expected = self.expected["spec"]
            metrics = hpa["spec"].get("metrics", [])
            if (len(metrics) != 1 or metrics[0].get("type") != "External" or
                    metrics[0]["external"]["target"].get("type") != "AverageValue" or
                    fixed_load_metric_quantity(metrics[0]["external"]["target"].get("averageValue", "nan")) !=
                    self.policy["threshold"]):
                raise RuntimeError("KEDA HPA external AverageValue contract differs")
            behavior = expected["advanced"]["horizontalPodAutoscalerConfig"]["behavior"]
            if hpa["spec"].get("behavior") != behavior:
                # KEDA may still be propagating a range update, never a different queue policy.
                for direction, settings in behavior.items():
                    actual = hpa["spec"].get("behavior", {}).get(direction, {})
                    if (any(actual.get(k) != v for k, v in settings.items()) or
                            actual.get("selectPolicy", "Max") != "Max"):
                        raise RuntimeError("KEDA HPA behavior differs from the frozen policy")
            ready = (
                hpa["spec"]["minReplicas"] == expected["minReplicaCount"] and
                hpa["spec"]["maxReplicas"] == expected["maxReplicaCount"] and
                any(c["type"] == "Ready" and c["status"] == "True"
                    for c in so.get("status", {}).get("conditions", [])) and
                any(c["type"] == "ScalingActive" and c["status"] == "True"
                    for c in hpa.get("status", {}).get("conditions", [])))
            metric = metrics[0]["external"]["metric"]
            path = ("/apis/external.metrics.k8s.io/v1beta1/namespaces/" +
                    self.target["namespace"] + "/" + metric["name"] + "?" +
                    urllib.parse.urlencode({"labelSelector": "scaledobject.keda.sh/name=" + self.name}))
            try:
                external = json.loads(self.command("get", "--raw", path))
                samples = self.prometheus(self.metric_freshness_query())
                fresh = len(samples) == 1 and 0 <= time.time() - float(samples[0]["value"][1]) <= (
                    self.policy["metricMaxAgeSeconds"])
                values = external.get("items", [])
                valid = bool(values) and all(fixed_load_metric_quantity(v["value"]) >= 0 for v in values)
            except ERRORS + (urllib.error.URLError,) as exc:
                fresh, valid, values = False, False, []
                value["metricError"] = str(exc)
            if fresh and valid:
                self.last_metric_ok = time.monotonic()
            ready = ready and fresh and valid
            value.update(metricFresh=fresh, externalMetrics=values, hpa=hpa, scaledObject=so)
            if self.released and ready and self.release_at is None:
                self.release_at = stamp()
                save(self.output / "native-release-observed.json",
                     {"at": self.release_at, "scaledUID": self.uid, "hpaUID": self.hpa_uid})
        if self.released and not getattr(self, "source_transition", False) and getattr(self, "last_metric_ok", None) is not None and (
                time.monotonic() - self.last_metric_ok > self.policy["metricMaxAgeSeconds"]):
            raise RuntimeError("KEDA metric source exceeded the frozen freshness budget")
        value["ready"] = ready
        save(self.output / "native-state.json", value)
        return value

    def hold(self):
        self.scope()
        if self.uid is not None:
            raise RuntimeError("KEDA hold cannot restart")
        self.writers()
        n = self.cfg["request"]["initialReplicas"]
        self.expected = self.document(n, n)
        save(self.output / "native-create-intent.json", self.expected)
        try:
            created = json.loads(self.command("create", "-f", "-", "-o", "json", value=self.expected))
        except ERRORS:
            self.create_unknown = True
            created = self.obj("get", "scaledobjects.keda.sh", self.name, "--ignore-not-found")
            if created is None or fixed_load_native_spec(created["spec"]) != fixed_load_native_spec(
                    self.expected["spec"]):
                raise
        if (created["metadata"]["name"] != self.name or
                any(created["metadata"]["annotations"].get(k) != v for k, v in self.annotations.items())):
            raise RuntimeError("KEDA create ownership readback differs")
        self.uid = created["metadata"]["uid"]
        self.create_unknown = False
        save(self.output / "native-created.json", created)
        return self.state()

    def release(self):
        self.scope()
        scaled, _ = self.writers()
        if self.released or len(scaled) != 1 or not self.state()["ready"]:
            raise RuntimeError("KEDA release requires held, healthy native resources")
        values = self.cfg["request"]["allowedReplicas"]
        expected = self.document(min(values), max(values))
        obj = scaled[0]
        obj["spec"] = expected["spec"]
        save(self.output / "native-release-intent.json", {"at": stamp(), "object": obj})
        self.command("replace", "-f", "-", "-o", "json", value=obj)
        self.expected, self.released = expected, True
        return self.state()

    def freeze(self):
        # Removing our exact writer is a safety action, also after grant or Lease loss.
        obj = self.obj("get", "scaledobjects.keda.sh", self.name, "--ignore-not-found")
        if obj is None and getattr(self, "create_unknown", False):
            raise RuntimeError("unresolved native create; owner/Lease retained, no blind retry")
        if obj is not None:
            if (self.uid is not None and obj["metadata"]["uid"] != self.uid or
                    any(obj["metadata"].get("annotations", {}).get(k) != v
                        for k, v in self.annotations.items()) or
                    not (self.output / "native-create-intent.json").exists()):
                raise RuntimeError("native freeze refuses unknown/replaced resource")
            self.uid = obj["metadata"]["uid"]
            self.create_unknown = False
        if obj is not None and not self.removing:
            save(self.output / "native-freeze-intent.json", {"at": stamp(), "object": obj})
            path = ("/apis/keda.sh/v1alpha1/namespaces/" + self.target["namespace"] +
                    "/scaledobjects/" + self.name)
            try:
                self.command("delete", "--raw", path, "-f", "-", value={
                    "apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Foreground",
                    "preconditions": {"uid": self.uid, "resourceVersion": obj["metadata"]["resourceVersion"]}})
            except RuntimeError as exc:
                if "(Conflict)" not in str(exc):
                    raise
                return {"ready": False, "gone": False, "released": self.released,
                        "scaledUID": self.uid, "hpaUID": self.hpa_uid}
        self.removing = True
        return self.state()


class FixedLoadGPUKeda(FixedLoadKeda):
    """Same native lifecycle/Prometheus path as K, using a guarded sum/replica signal."""

    def __init__(self, config, output, lease_owner):
        import energyops_gpu_metrics as gpu
        policy = config.get("nativeGPU") or {}
        if (policy.get("sourceContract") != gpu.CONTRACT or
                not 0 < policy["threshold"] <= 100):
            raise ValueError("G requires an explicit hardware GPU utilization percent policy")
        if policy["serverAddress"] != config["nativeKeda"]["serverAddress"]:
            raise ValueError("K/G must share the same Prometheus metrics source")
        super().__init__({**config, "nativeKeda": policy}, output, lease_owner)
        self.queries = gpu.queries(policy, self.target, config["container"], config["node"])
        self.metric = self.queries["raw"]
        self.transition_started = None

    def prometheus(self, query):
        previous = getattr(self, "query_time", None)
        self.query_time = previous if previous is not None else time.time()
        try:
            return super().prometheus(query)
        finally:
            self.query_time = previous

    def metric_freshness_query(self):
        return "min(" + self.queries["timestamps"] + ")"

    def document(self, minimum, maximum):
        value = super().document(minimum, maximum)
        value["spec"]["triggers"][0]["metadata"]["query"] = self.queries["aggregate"]
        return value

    def check_gpu_source(self):
        import energyops_gpu_metrics as gpu
        inspector_type = module("gpu_identity", "energyops-k8s-capacity.py").Experiment
        inspector = inspector_type(SimpleNamespace(
            output=self.output, kubeconfig=Path(self.cfg["kubeconfig"]),
            context=self.cfg["context"], namespace=self.target["namespace"],
            checkpoint=Path(self.cfg["checkpoint"]), node=self.cfg["node"],
            container=self.cfg["container"]))
        deployment = self.obj("get", "deployment", self.target["name"])
        if deployment["metadata"]["uid"] != self.target["uid"]:
            raise ValueError("G target Deployment UID changed")
        selector = deployment["spec"]["selector"]
        if selector.get("matchExpressions"):
            raise ValueError("G requires an exact target selector")
        inspector.selector = ",".join(k + "=" + v for k, v in selector["matchLabels"].items())
        sets = {r["metadata"]["uid"] for r in self.obj("get", "replicasets")["items"] if
                any(o.get("controller") and o["uid"] == self.target["uid"]
                    for o in r["metadata"].get("ownerReferences", []))}
        pods = [p for p in self.obj("get", "pods", "-l", inspector.selector)["items"] if
                not p["metadata"].get("deletionTimestamp") and
                any(o.get("controller") and o["uid"] in sets
                    for o in p["metadata"].get("ownerReferences", []))]
        expected = inspector.assignments(pods)
        gpu.exclusive_checkpoint(read(Path(self.cfg["checkpoint"])), expected)
        self.query_time = time.time()
        try:
            values = self.prometheus(self.queries["raw"])
            timestamps = self.prometheus(self.queries["timestamps"])
            evidence = gpu.validate_samples(
                values, timestamps, expected, self.policy["metricMaxAgeSeconds"],
                namespace=self.target["namespace"], container=self.cfg["container"])
            complete = self.prometheus(self.queries["aggregate"])
        finally:
            self.query_time = None
        if inspector.assignments(pods) != expected:
            raise ValueError("GPU ownership changed during metric acquisition")
        if (len(complete) != 1 or not math.isclose(
                float(complete[0]["value"][1]), evidence["sumPercent"], rel_tol=1e-8, abs_tol=1e-8)):
            raise ValueError("G Prometheus coverage/ownership/aggregation gate failed")
        save(self.output / "gpu-metric-evidence.json", {
            "at": stamp(), **evidence, "samples": values, "sourceTimestamps": timestamps,
            "assignments": expected})
        return evidence

    def hold(self):
        # The controller kills this process after warmupTimeout + requestTimeout. Give up before that:
        # only a living process can report the reason and prove the cleanup.
        protocol = self.cfg["protocol"]
        deadline = time.monotonic() + min(protocol["readyTimeout"], protocol["warmupTimeout"]) / 1e9
        while True:
            self.scope()
            try:
                self.check_gpu_source()
                break
            except ValueError as exc:
                transient = (str(exc).startswith("incomplete target GPU utilization") or
                             str(exc).startswith("incomplete target power") or
                             str(exc).startswith("incomplete target KV") or
                             str(exc) == "G Prometheus coverage/ownership/aggregation gate failed")
                if not transient or time.monotonic() >= deadline:
                    raise
                time.sleep(1)
        return super().hold()

    def source_window_incomplete(self, error):
        return False

    def state(self):
        if self.removing:
            return super().state()
        def topology():
            deployment = self.obj("get", "deployment", self.target["name"])
            desired = deployment["spec"]["replicas"]
            selector = ",".join(k + "=" + v for k, v in
                                sorted(deployment["spec"]["selector"]["matchLabels"].items()))
            pods = self.obj("get", "pods", "-l", selector)["items"]
            active = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
            identity = (desired, tuple(sorted(
                (p["metadata"].get("uid", p["metadata"].get("name", "")),
                 bool(p["metadata"].get("deletionTimestamp")), ready(p)) for p in pods)))
            changing = (deployment.get("status", {}).get("readyReplicas", 0) != desired or
                        len(active) != desired or len(active) != len(pods) or
                        any(not ready(p) for p in active))
            return identity, changing

        identity, transitioning = topology()
        previous = getattr(self, "_source_topology", identity)
        transitioning = transitioning or identity != previous
        self._source_topology = identity
        source_error = None
        coverage_started = getattr(self, "_source_coverage_started", None)
        if transitioning:
            self.transition_started = self.transition_started or time.monotonic()
            coverage_started = None
        else:
            try:
                self.check_gpu_source()
                coverage_started = None
            except ERRORS as exc:
                # Scaling can begin between the topology read and the metric query.
                latest, changing = topology()
                if changing or latest != identity:
                    self._source_topology = latest
                    self.transition_started = self.transition_started or time.monotonic()
                    coverage_started = None
                elif self.source_window_incomplete(exc):
                    if coverage_started is None:
                        coverage_started = time.monotonic()
                    coverage_budget = self.policy["metricMaxAgeSeconds"]
                    if self.transition_started is not None:
                        # Newly Ready replicas need a complete serving window before freshness applies.
                        coverage_budget += self.policy["windowSeconds"] + self.policy["scrapeSeconds"]
                    if time.monotonic() - coverage_started > coverage_budget:
                        raise RuntimeError("W power window exceeded the frozen freshness budget") from exc
                elif coverage_started is not None:
                    raise
                if self.transition_started is None and coverage_started is None:
                    raise
                source_error = str(exc)
        self._source_coverage_started = coverage_started
        self.source_transition = self.transition_started is not None or coverage_started is not None
        if self.transition_started is not None and time.monotonic() - self.transition_started > (
                self.cfg["protocol"]["readyTimeout"] / 1e9):
            raise RuntimeError("G transition exceeded the readiness budget")
        value = super().state()
        if transitioning or source_error:
            value.update(ready=False, metricFresh=False, metricError=source_error or
                         "target replicas transitioning; no partial GPU signal")
            if coverage_started is not None:
                value["externalMetrics"] = []
        elif value["ready"]:
            self.transition_started = None
            self.source_transition = False
        return value


class FixedLoadPowerKeda(FixedLoadGPUKeda):
    """Single-metric watts baseline with G's native lifecycle and V-style time windows."""

    def __init__(self, config, output, lease_owner):
        import energyops_power_metrics as power
        policy = config.get("nativePower") or {}
        power.validate_policy(policy)
        if (config.get("nativeGPU") or config.get("nativeKV") or
                policy["serverAddress"] != config["nativeKeda"]["serverAddress"]):
            raise ValueError("W requires its own power policy on K's Prometheus server")
        FixedLoadKeda.__init__(self, {**config, "nativeKeda": policy}, output, lease_owner)
        self.queries = power.queries(policy, self.target, config["container"], config["node"])
        self.metric = self.queries["raw"]
        self.transition_started = None

    def source_window_incomplete(self, error):
        import energyops_power_metrics as power
        return isinstance(error, power.PowerWindowIncomplete)

    def check_gpu_source(self):
        import energyops_gpu_metrics as gpu
        import energyops_power_metrics as power
        inspector_type = module("power_gpu_identity", "energyops-k8s-capacity.py").Experiment
        inspector = inspector_type(SimpleNamespace(
            output=self.output, kubeconfig=Path(self.cfg["kubeconfig"]),
            context=self.cfg["context"], namespace=self.target["namespace"],
            checkpoint=Path(self.cfg["checkpoint"]), node=self.cfg["node"],
            container=self.cfg["container"]))
        deployment = self.obj("get", "deployment", self.target["name"])
        if deployment["metadata"]["uid"] != self.target["uid"]:
            raise ValueError("W target Deployment UID changed")
        selector = deployment["spec"]["selector"]
        if selector.get("matchExpressions"):
            raise ValueError("W requires an exact target selector")
        inspector.selector = ",".join(k + "=" + v for k, v in selector["matchLabels"].items())
        sets = {r["metadata"]["uid"] for r in self.obj("get", "replicasets")["items"] if
                any(o.get("controller") and o["uid"] == self.target["uid"]
                    for o in r["metadata"].get("ownerReferences", []))}
        pods = [p for p in self.obj("get", "pods", "-l", inspector.selector)["items"] if
                not p["metadata"].get("deletionTimestamp") and
                any(o.get("controller") and o["uid"] in sets
                    for o in p["metadata"].get("ownerReferences", []))]
        expected = inspector.assignments(pods)
        gpu.exclusive_checkpoint(read(Path(self.cfg["checkpoint"])), expected)
        self.query_time = time.time()
        try:
            values = self.prometheus(self.queries["raw"])
            timestamps = self.prometheus(self.queries["timestamps"])
            evidence = power.validate_samples(
                values, timestamps, expected, self.policy["metricMaxAgeSeconds"], self.query_time,
                namespace=self.target["namespace"], container=self.cfg["container"],
                maximum=self.policy["maxPowerWatts"])
            complete = self.prometheus(self.queries["aggregate"])
        finally:
            self.query_time = None
        if inspector.assignments(pods) != expected:
            raise ValueError("power GPU ownership changed during acquisition")
        gpu.exclusive_checkpoint(read(Path(self.cfg["checkpoint"])), expected)
        if (len(complete) != 1 or not math.isclose(
                float(complete[0]["value"][1]), evidence["sumWatts"], rel_tol=1e-8, abs_tol=1e-8)):
            raise ValueError("incomplete target power ownership/window/aggregation")
        save(self.output / "power-metric-evidence.json", {
            "at": stamp(), **evidence, "samples": values, "sourceTimestamps": timestamps,
            "assignments": expected, "windowSeconds": self.policy["windowSeconds"],
            "thresholdWatts": self.policy["threshold"]})
        return evidence


class FixedLoadKVKeda(FixedLoadGPUKeda):
    """Independent KV signal, sharing only the guarded native lifecycle with G."""

    def __init__(self, config, output, lease_owner):
        import energyops_kv_metrics as kv
        policy = config.get("nativeKV") or {}
        if (policy.get("sourceContract") != kv.CONTRACT or
                not 0 < policy.get("threshold", 0) <= 1 or
                policy.get("metricName") != "vllm:kv_cache_usage_perc" or
                policy.get("windowSeconds") != 30 or policy.get("scrapeSeconds") != 5):
            raise ValueError("V requires an explicit KV fraction policy with a complete 30s/5s window")
        if policy["serverAddress"] != config["nativeKeda"]["serverAddress"]:
            raise ValueError("K/V must share the same Prometheus metrics source")
        FixedLoadKeda.__init__(self, {**config, "nativeKeda": policy}, output, lease_owner)
        self.queries = kv.queries(policy, self.target, config["container"], config["node"])
        self.metric = self.queries["raw"]
        self.transition_started = None

    def state(self):
        try:
            return super().state()
        except ValueError as exc:
            if not str(exc).startswith("incomplete target KV"):
                raise
            self.transition_started = self.transition_started or time.monotonic()
            return super().state()

    def check_gpu_source(self):
        import energyops_kv_metrics as kv
        deployment = self.obj("get", "deployment", self.target["name"])
        if deployment["metadata"]["uid"] != self.target["uid"]:
            raise ValueError("V target Deployment UID changed")
        sets = {r["metadata"]["uid"] for r in self.obj("get", "replicasets")["items"] if
                any(o.get("controller") and o["uid"] == self.target["uid"]
                    for o in r["metadata"].get("ownerReferences", []))}
        pods = [p for p in self.obj("get", "pods")["items"] if
                not p["metadata"].get("deletionTimestamp") and
                any(o.get("controller") and o["uid"] in sets
                    for o in p["metadata"].get("ownerReferences", []))]
        expected = [{"pod": p["metadata"]["name"], "uid": p["metadata"]["uid"]} for p in pods]
        self.query_time = time.time()
        try:
            values = self.prometheus(self.queries["raw"])
            timestamps = self.prometheus(self.queries["timestamps"])
            try:
                evidence = kv.validate_samples(values, timestamps, expected,
                                               self.policy["metricMaxAgeSeconds"], self.query_time)
            except ValueError as exc:
                save(self.output / "kv-metric-rejected.json", {
                    "at": stamp(), "evaluationTime": self.query_time, "error": str(exc),
                    "samples": values, "sourceTimestamps": timestamps, "assignments": expected})
                raise
            complete = self.prometheus(self.queries["aggregate"])
        finally:
            self.query_time = None
        if (len(complete) != 1 or not math.isclose(
                float(complete[0]["value"][1]), evidence["sumFraction"], rel_tol=1e-8, abs_tol=1e-8)):
            raise ValueError("incomplete target KV ownership/window/aggregation")
        save(self.output / "kv-metric-evidence.json", {
            "at": stamp(), **evidence, "samples": values, "sourceTimestamps": timestamps,
            "assignments": expected})
        return evidence
