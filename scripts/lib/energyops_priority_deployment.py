"""Conditional native-priority rollout and recovery; never changes power or sends inference."""

import copy
import datetime as dt
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import tempfile
import time
import urllib.request
import uuid

from energyops_priority import digest, priority_template, read_ref, scheduling_policy, validate_config

VERSION = "energyops-priority-deployment-v1"
ROLLING = {"type": "RollingUpdate", "rollingUpdate": {"maxSurge": 0, "maxUnavailable": 1}}
RECREATE = {"type": "Recreate"}
spec = importlib.util.spec_from_file_location("priority_lifecycle", (Path(__file__).resolve().parents[1] / "energyops-vllm-lifecycle.py"))
lifecycle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(lifecycle)

def process_identity():
    return {"pid": os.getpid(), "bootID": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "start": process_start(os.getpid())}


def process_start(pid):
    try:
        return Path(f"/proc/{int(pid)}/stat").read_text().rsplit(")", 1)[1].split()[19]
    except FileNotFoundError:
        return None


def coordinator_alive(identity):
    if identity["bootID"] != Path("/proc/sys/kernel/random/boot_id").read_text().strip():
        raise ValueError("recovery journal belongs to another boot; manual reconciliation required")
    return process_start(identity["pid"]) == identity["start"]


def instant(value):
    value = re.sub(r"(\.\d{1,9})(?=Z$|[+-]\d\d:\d\d$)",
                   lambda m: "." + m.group(1)[1:].ljust(6, "0")[:6], value)
    parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Lease timestamp lacks timezone")
    return parsed.timestamp()


def reference(path):
    path = Path(path).resolve()
    return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def atomic(path, value, exclusive=False):
    path = Path(path)
    if not exclusive:
        lifecycle.atomic_json(path, value)
        return
    staging = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
            staging = stream.name
            json.dump(value, stream, indent=2, allow_nan=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.link(staging, path)
    finally:
        if staging is not None:
            os.unlink(staging)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def prepare(preparation, deployment, output, rollout_strategy="RollingUpdate"):
    if rollout_strategy not in ("RollingUpdate", "Recreate"):
        raise ValueError("unsupported priority rollout strategy")
    strategy = RECREATE if rollout_strategy == "Recreate" else ROLLING
    handoff = json.loads(Path(preparation).read_bytes())
    if handoff.get("version") != "energyops-native-priority-preparation-v1" or handoff.get("group") != "R":
        raise ValueError("unsupported native priority preparation")
    config = json.loads(read_ref(handoff["input"]))
    validate_config(config)
    if config.get("executionEnabled") is not False:
        raise ValueError("deployment preparation requires disabled experiment input")
    target = config["request"]["target"]
    if any(deployment["metadata"].get(key) != target[key] for key in ("name", "namespace", "uid")):
        raise ValueError("rollout snapshot identifies another Deployment")
    original = copy.deepcopy(deployment["spec"])
    original_ref = reference(Path(preparation).parent / "engine-original.template.json")
    expected = json.loads(read_ref(original_ref))
    if original["template"] != expected or original["replicas"] != config["request"]["initialReplicas"]:
        raise ValueError("rollout must start from the frozen original template and configured replicas")
    candidate = copy.deepcopy(original)
    candidate["template"] = priority_template(original["template"], config["container"])
    if digest(candidate["template"]) != config["priority"]["engineTemplateSHA256"]:
        raise ValueError("priority input and rollout template differ")
    rolling_priority, rolling_original = copy.deepcopy(candidate), copy.deepcopy(original)
    rolling_priority["strategy"], rolling_original["strategy"] = copy.deepcopy(strategy), copy.deepcopy(strategy)
    value = {"version": VERSION, "config": handoff["input"], "preparation": reference(preparation),
             "originalTemplate": original_ref,
             "target": target, "originalSpec": original, "prioritySpec": candidate,
             "rollingPrioritySpec": rolling_priority, "rollingOriginalSpec": rolling_original,
             "rolloutStrategy": rollout_strategy,
             "executionEnabled": False, "inferenceRequests": 0, "powerWrites": 0}
    atomic(output, value, exclusive=True)
    return value


def load_plan(path):
    value = json.loads(Path(path).read_bytes())
    if value["version"] != VERSION or value["executionEnabled"] is not False:
        raise ValueError("unsupported priority rollout plan")
    rollout_strategy = value.get("rolloutStrategy", "RollingUpdate")
    if rollout_strategy not in ("RollingUpdate", "Recreate"):
        raise ValueError("unsupported priority rollout strategy")
    strategy = RECREATE if rollout_strategy == "Recreate" else ROLLING
    config = json.loads(read_ref(value["config"]))
    validate_config(config)
    handoff = json.loads(read_ref(value["preparation"]))
    if (handoff.get("version") != "energyops-native-priority-preparation-v1" or handoff.get("group") != "R" or
            handoff["input"] != value["config"] or config.get("executionEnabled") is not False):
        raise ValueError("deployment plan differs from its disabled preparation")
    if value["target"] != config["request"]["target"]:
        raise ValueError("rollout target differs from the priority input")
    original = value["originalSpec"]
    if original["template"] != json.loads(read_ref(value["originalTemplate"])):
        raise ValueError("original engine template differs from the frozen preparation")
    expected = copy.deepcopy(original)
    expected["template"] = priority_template(original["template"], config["container"])
    if (value["prioritySpec"] != expected or
            original["replicas"] != config["request"]["initialReplicas"] or
            digest(expected["template"]) != config["priority"]["engineTemplateSHA256"]):
        raise ValueError("rollout plan changes more than the native scheduling policy")
    for key, spec in (("rollingPrioritySpec", expected), ("rollingOriginalSpec", original)):
        rolling = copy.deepcopy(spec)
        rolling["strategy"] = copy.deepcopy(strategy)
        if value[key] != rolling:
            raise ValueError("rollout must not create a surge replica")
    return value, config


class Kubernetes:
    def __init__(self, config):
        self.config = config
        self.command = ["kubectl", "--kubeconfig", config["kubeconfig"], "--context", config["context"],
                        "-n", config["request"]["target"]["namespace"], "--request-timeout=5s"]

    def run(self, args, stdin=None):
        return subprocess.check_output(self.command + args, text=True, timeout=15, stderr=subprocess.PIPE, input=stdin)

    def get(self, kind, *args):
        return json.loads(self.run(["get", kind, *args, "-o", "json"]))

    def patch(self, kind, name, operations):
        return json.loads(self.run(["patch", kind, name, "--type=json", "-p",
                                   json.dumps(operations), "-o", "json"]))

    def ensure_lease(self):
        """Create the Lease, as the controller does, if no experiment ran on this Deployment yet."""
        name = self.config["leaseName"]
        if not self.run(["get", "lease", name, "--ignore-not-found", "-o", "name"]).strip():
            self.run(["create", "-f", "-"], json.dumps({
                "apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
                "metadata": {"name": name, "annotations": {
                    "energyops/target-uid": self.config["request"]["target"]["uid"]}},
                "spec": {"holderIdentity": ""}}))

    def pods(self, deployment):
        selector = deployment["spec"]["selector"]
        if selector.get("matchExpressions"):
            raise ValueError("priority rollout requires a literal target selector")
        return self.get("pods", "-l", ",".join(k + "=" + v for k, v in selector["matchLabels"].items()))["items"]

    def http(self, pod, path):
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        with opener.open("http://" + pod["status"]["podIP"] + ":8000" + path, timeout=5) as response:
            return response.read().decode()

    def guard(self, deployment, require_ready):
        c = self.config
        if (Path(c["drainDirectory"]) / "active.json").exists():
            raise ValueError("an inference experiment still owns the target exit protocol")
        for kind in ("hpa", "scaledobjects.keda.sh"):
            try:
                writers = self.get(kind)["items"]
            except subprocess.CalledProcessError as exc:
                message = exc.stderr.decode() if isinstance(exc.stderr, bytes) else str(exc.stderr)
                if kind == "scaledobjects.keda.sh" and re.fullmatch(
                        r'error: the server doesn\'t have a resource type "scaledobjects(?:\.keda\.sh)?"\s*',
                        message.strip()):
                    writers = []
                else:
                    raise
            if any(row["spec"]["scaleTargetRef"]["name"] == c["request"]["target"]["name"] for row in writers):
                raise ValueError("a competing replica controller targets the priority Deployment")
        pods = self.pods(deployment)
        sets = self.get("replicasets", "-l", ",".join(
            k + "=" + v for k, v in deployment["spec"]["selector"]["matchLabels"].items()))["items"]
        owners = {row["metadata"]["uid"] for row in sets if any(
            o.get("controller") and o["uid"] == deployment["metadata"]["uid"]
            for o in row["metadata"].get("ownerReferences", []))}
        ready = []
        for pod in pods:
            if (pod["spec"].get("nodeName") not in (None, c["node"]) or not any(
                    o.get("controller") and o["uid"] in owners for o in pod["metadata"].get("ownerReferences", []))):
                raise ValueError("priority Pod ownership or node changed")
            model = next(row for row in pod["spec"]["containers"] if row["name"] == c["container"])
            if model["image"] != c["runtimeImage"]:
                raise ValueError("priority Pod model image changed")
            statuses = [s for s in pod["status"].get("containerStatuses", []) if s["name"] == c["container"]]
            if any(s.get("restartCount", 0) for s in statuses):
                raise ValueError("priority Pod has an unexpected process restart")
            if (not pod["metadata"].get("deletionTimestamp") and statuses and statuses[0].get("ready") and
                    any(s["type"] == "Ready" and s["status"] == "True"
                        for s in pod["status"].get("conditions", []))):
                if (pod["spec"].get("nodeName") != c["node"] or
                        c["runtimeImage"].split("@")[-1] not in statuses[0].get("imageID", "") or
                        "running" not in statuses[0].get("state", {})):
                    raise ValueError("Ready priority Pod runtime identity is incomplete")
                ready.append(pod)
                metrics = lifecycle.counters(self.http(pod, "/metrics"))
                if metrics["running"] != 0 or metrics["waiting"] != 0:
                    raise ValueError("priority rollout requires drained inference engines")
        if require_ready and len(ready) != c["request"]["initialReplicas"]:
            raise ValueError("priority rollout requires all initial replicas Ready")
        checkpoint = json.loads(Path(c["checkpoint"]).read_bytes())["Data"]
        if isinstance(checkpoint, str):
            checkpoint = json.loads(checkpoint)
        claims = [e for e in checkpoint["PodDeviceEntries"] if e["ResourceName"] == "nvidia.com/gpu"]
        uids = {pod["metadata"]["uid"] for pod in pods}
        def flatten(value):
            if isinstance(value, str):
                return [value]
            return [gpu for item in (value.values() if isinstance(value, dict) else value) for gpu in flatten(item)]
        owned, assignments = set(), {}
        for entry in claims:
            if entry["PodUID"] in uids:
                devices = flatten(entry["DeviceIDs"])
                if (entry["ContainerName"] != c["container"] or len(devices) != 1 or
                        owned.intersection(devices) or entry["PodUID"] in assignments):
                    raise ValueError("priority rollout target GPU assignments are not exclusive")
                owned.update(devices)
                assignments[entry["PodUID"]] = devices[0]
        if any(owned.intersection(flatten(e["DeviceIDs"])) for e in claims if e["PodUID"] not in uids):
            raise ValueError("another Pod shares a priority target GPU")
        if (len(owned) > c["request"]["initialReplicas"] or
                any(p["metadata"]["uid"] not in assignments for p in ready)):
            raise ValueError("priority rollout would exceed its fixed GPU budget")
        hardware = subprocess.check_output([
            "nvidia-smi", "--query-gpu=uuid,power.limit", "--format=csv,noheader,nounits"],
            text=True, timeout=10)
        caps = {gpu.strip(): float(cap.strip()) for gpu, cap in (line.split(",") for line in hardware.splitlines())}
        # Group R and SM-clock screening both leave the cap alone; each input declares its own.
        watts = (c["priority"]["fixedPowerWatts"] if c.get("priority")
                 else c["zeusCalibration"]["referenceWatts"])
        if any(caps.get(gpu) != watts for gpu in owned):
            raise ValueError(f"priority rollout requires original {watts}W caps; no power writes")

    def capability(self, deployment):
        pod = next(p for p in self.pods(deployment) if not p["metadata"].get("deletionTimestamp") and
                   any(s["type"] == "Ready" and s["status"] == "True"
                       for s in p["status"].get("conditions", [])))
        schema = json.loads(self.http(pod, "/openapi.json"))
        manifest = json.loads(read_ref(self.config["manifest"]))
        name = "ChatCompletionRequest" if manifest["inference"]["api"] == "chat" else "CompletionRequest"
        field = schema["components"]["schemas"][name]["properties"]["priority"]
        if field.get("type") != "integer":
            raise ValueError("served OpenAI API does not expose integer priority")
        help_text = self.run(["exec", pod["metadata"]["name"], "-c", self.config["container"], "--",
                              "python3", "-m", "vllm.entrypoints.openai.api_server", "--help"])
        if "--scheduling-policy" not in help_text or "priority" not in help_text:
            raise ValueError("pinned vLLM image does not advertise native priority scheduling")
        return {"prioritySchema": field, "engineHelpSHA256": hashlib.sha256(help_text.encode()).hexdigest()}

    def ready(self, deployment):
        n = self.config["request"]["initialReplicas"]
        status = deployment.get("status", {})
        if (status.get("observedGeneration", 0) < deployment["metadata"].get("generation", 0) or
                any(status.get(key, 0) != n for key in ("replicas", "updatedReplicas", "readyReplicas", "availableReplicas"))):
            return False
        pods = self.pods(deployment)
        wanted = scheduling_policy(next(c for c in deployment["spec"]["template"]["spec"]["containers"]
                                        if c["name"] == self.config["container"]))
        return len(pods) == n and all(
            not p["metadata"].get("deletionTimestamp") and any(
                s["type"] == "Ready" and s["status"] == "True" for s in p["status"].get("conditions", [])) and any(
                s["name"] == self.config["container"] and s.get("ready")
                for s in p["status"].get("containerStatuses", [])) and
            scheduling_policy(next(c for c in p["spec"]["containers"] if c["name"] == self.config["container"])) == wanted
            for p in pods)


def restart_seconds(config):
    """Longest restart of the Deployment. The Pods restart one after another, and each may take its ready timeout."""
    ready = config["protocol"]["readyTimeout"] / 1_000_000_000
    return int(min(2700, max(900, ready * config["request"]["initialReplicas"])))


class Controller:
    def __init__(self, plan_path, journal, client, grant_seconds=None, timeout_seconds=None, pause=time.sleep):
        self.plan_path, self.journal = Path(plan_path), Path(journal)
        self.plan, self.config = load_plan(plan_path)
        if timeout_seconds is None:
            timeout_seconds = restart_seconds(self.config)
        if grant_seconds is None:
            grant_seconds = timeout_seconds + 900
        if not 900 <= grant_seconds <= 3600 or not 1 <= timeout_seconds < grant_seconds:
            raise ValueError("rollout requires an explicit 900-3600s grant longer than its timeout")
        self.client, self.timeout, self.pause = client, timeout_seconds, pause
        self.until = time.time() + grant_seconds
        self.owner = "priority-rollout/" + uuid.uuid4().hex
        self.state = {}
        self.held = False
        self.recovering = False
        self.coordinating = False

    def save(self, phase, **fields):
        self.state.update(phase=phase, at=dt.datetime.now(dt.timezone.utc).isoformat(), **fields)
        atomic(self.journal, self.state)

    def deployment(self, allowed):
        value = self.client.get("deployment", self.plan["target"]["name"])
        if any(value["metadata"].get(k) != self.plan["target"][k] for k in ("name", "namespace", "uid")):
            raise ValueError("priority Deployment identity changed")
        if not any(value["spec"] == self.plan[key] for key in allowed):
            raise ValueError("foreign Deployment spec change; refusing overwrite")
        return value

    def lease(self, action):
        name = self.config["leaseName"]
        if action == "acquire":
            self.client.ensure_lease()
        lease = self.client.get("lease", name)
        current = lease["spec"].get("holderIdentity", "")
        if action == "acquire" and current:
            if not self.recovering or current != self.state.get("leaseOwner"):
                raise ValueError("target Lease is owned by another operation")
            if self.state.get("coordinatorActive", True) and coordinator_alive(self.state["coordinator"]):
                raise ValueError("previous priority coordinator is still alive")
        if action != "acquire" and current != self.owner:
            raise ValueError("priority rollout Lease ownership changed")
        if (action == "renew" and not self.recovering and
                time.time() >= instant(lease["spec"]["renewTime"]) + lease["spec"]["leaseDurationSeconds"]):
            raise ValueError("priority rollout Lease expired; only scoped recovery is permitted")
        if action != "release" and time.time() >= self.until and not self.recovering:
            raise ValueError("priority rollout authorization expired")
        operations = [
            {"op": "test", "path": "/metadata/resourceVersion", "value": lease["metadata"]["resourceVersion"]},
            {"op": "test", "path": "/spec", "value": lease["spec"]},
            {"op": "add", "path": "/spec/holderIdentity", "value": "" if action == "release" else self.owner}]
        if action != "release":
            operations.extend([
                {"op": "add", "path": "/spec/leaseDurationSeconds", "value": 60},
                {"op": "add", "path": "/spec/renewTime", "value": dt.datetime.now(dt.timezone.utc).isoformat()}])
        if action == "acquire":
            self.save("lease-intent", previousLeaseOwner=current, leaseOwner=self.owner,
                      coordinator=process_identity(), coordinatorActive=True)
            self.coordinating = True
        try:
            observed = self.client.patch("lease", name, operations)
        except BaseException:
            observed = self.client.get("lease", name)
            if observed["spec"].get("holderIdentity") == self.owner:
                self.held = True
                self.save("lease-write-ambiguous", leaseOwner=self.owner)
            raise
        if observed["spec"]["holderIdentity"] != ("" if action == "release" else self.owner):
            raise ValueError("priority rollout Lease readback failed")
        self.held = action != "release"
        if self.held:
            self.save("lease-held" if action == "acquire" else self.state["phase"], leaseOwner=self.owner)

    def change(self, allowed, target, recovery=False):
        self.lease("renew")
        current = self.deployment(allowed)
        self.client.guard(current, require_ready=not recovery)
        self.lease("renew")
        self.save("write-intent", nextSpec=target, writeAttempted=True)
        value = self.client.patch("deployment", self.plan["target"]["name"], [
            {"op": "test", "path": "/metadata/uid", "value": self.plan["target"]["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": current["metadata"]["resourceVersion"]},
            {"op": "test", "path": "/spec", "value": current["spec"]},
            {"op": "replace", "path": "/spec", "value": self.plan[target]}])
        if value["spec"] != self.plan[target]:
            raise ValueError("priority Deployment patch readback differs")
        self.save("write-confirmed", nextSpec=target)

    def wait(self, key):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            self.lease("renew")
            value = self.deployment([key])
            self.client.guard(value, require_ready=False)
            if self.client.ready(value):
                self.client.guard(value, require_ready=True)
                self.save("rollout-ready", nextSpec=key)
                return
            self.pause(3)
        raise TimeoutError("priority rollout did not become fully Ready")

    def restore(self):
        self.recovering = True
        allowed = ["originalSpec", "prioritySpec", "rollingPrioritySpec", "rollingOriginalSpec"]
        current = self.deployment(allowed)
        if current["spec"] != self.plan["originalSpec"]:
            if current["spec"] != self.plan["rollingOriginalSpec"]:
                self.change(allowed, "rollingOriginalSpec", recovery=True)
            self.wait("rollingOriginalSpec")
            self.change(["rollingOriginalSpec"], "originalSpec")
        self.wait("originalSpec")
        self.save("restored")

    def run(self, operation):
        with self.journal.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            previous = signal.getsignal(signal.SIGTERM)
            def interrupt(signum, frame):
                raise KeyboardInterrupt("priority deployment interrupted")
            signal.signal(signal.SIGTERM, interrupt)
            try:
                return self._run(operation)
            finally:
                signal.signal(signal.SIGTERM, previous)
                if self.coordinating:
                    self.save(self.state["phase"], coordinatorActive=False)

    def _run(self, operation):
        if operation not in ("apply", "restore"):
            raise ValueError("unsupported priority rollout operation")
        if operation == "apply":
            atomic(self.journal, {"version": VERSION, "plan": reference(self.plan_path),
                                  "phase": "prepared", "writeAttempted": False}, exclusive=True)
            self.state = json.loads(self.journal.read_bytes())
            self.deployment(["originalSpec"])
        else:
            self.state = json.loads(self.journal.read_bytes())
            if self.state["version"] != VERSION or self.state["plan"] != reference(self.plan_path):
                raise ValueError("priority recovery journal does not match the frozen plan")
            self.recovering = True
        success = False
        try:
            self.lease("acquire")
            if operation == "restore":
                self.restore()
            else:
                current = self.deployment(["originalSpec"])
                self.client.guard(current, require_ready=True)
                self.state["capability"] = self.client.capability(current)
                self.change(["originalSpec"], "rollingPrioritySpec")
                self.wait("rollingPrioritySpec")
                self.change(["rollingPrioritySpec"], "prioritySpec")
                self.wait("prioritySpec")
                self.save("priority-ready")
            success = True
        except BaseException as exc:
            self.save("failed", error=str(exc))
            if operation == "apply" and self.held and self.state.get("writeAttempted"):
                try:
                    self.restore()
                    success = True
                except BaseException as recovery:
                    self.save("recovery-failed", recoveryError=str(recovery))
            raise
        finally:
            if self.held and (success or not self.state.get("writeAttempted")):
                phase = self.state["phase"]
                self.lease("release")
                self.save(phase, leaseReleased=True)
