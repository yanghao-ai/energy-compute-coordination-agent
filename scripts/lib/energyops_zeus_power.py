"""Opt-in fixed-replica power control using Zeus's unmodified slowdown selector."""

import contextlib
import fcntl
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time

VERSION = "zeus-inference-power-measurements-v1"
ZEUS_VERSION = "0.17.0"


def raw_ref(ref):
    if (not ref.get("id") or not Path(ref["id"]).is_absolute() or
            len(ref.get("sha256", "")) != 64 or
            any(c not in "0123456789abcdef" for c in ref["sha256"])):
        raise ValueError("Zeus evidence requires an absolute file path and pinned SHA256")
    raw = Path(ref["id"]).read_bytes()
    if hashlib.sha256(raw).hexdigest() != ref["sha256"]:
        raise ValueError("Zeus evidence checksum changed")
    return raw


def read_ref(ref):
    return json.loads(raw_ref(ref))


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                                     allow_nan=False).encode()).hexdigest()


def protocol_digest(protocol):
    return digest({k: v for k, v in protocol.items() if k != "measurement"})


def instant(value):
    import datetime
    import re
    value = re.sub(r"(\d{2}:\d{2}:\d{2})\.(\d{1,9})(?=Z$|[+-]\d{2}:\d{2}$)",
                   lambda match: match[1] + "." + match[2][:6].ljust(6, "0"), value)
    return datetime.datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def verify_run(run, trace, replicas):
    records = [json.loads(line) for line in raw_ref(run["requests"]).splitlines()]
    expected = {row["requestID"] for row in trace}
    completed = [r for r in records if r["requestID"] in expected]
    if (len(expected) != len(trace) or len(completed) != len(trace) or
            {r["requestID"] for r in completed} != expected or
            any(r.get("success") is not True for r in completed)):
        raise ValueError("Zeus raw request evidence does not complete all frozen work successfully")
    first = instant(run["t0"]) + min(row["atSeconds"] for row in trace)
    scheduled = {row["requestID"]: instant(run["t0"]) + row["atSeconds"] for row in trace}
    if any(instant(row["finishedAt"]) < scheduled[row["requestID"]] for row in completed):
        raise ValueError("Zeus completion precedes its frozen scheduled arrival")
    last = max(instant(row["finishedAt"]) for row in completed)
    if abs(run["timeSeconds"] - (last - first)) > 0.001 or last <= first:
        raise ValueError("Zeus measured time must include scheduled waiting through last completion")
    energy = read_ref(run["energy"])
    uuids = set(run["gpuUUIDs"])
    if (len(uuids) != replicas or any(not uuid.startswith("GPU-") for uuid in uuids) or
            set(energy["beginJ"]) != uuids or set(energy["endJ"]) != uuids or
            not first - 2 <= instant(energy["beginAt"]) <= first or
            not last <= instant(energy["endAt"]) <= last + 2 or
            any(not number(energy[k][uuid], positive=False)
                for k in ("beginJ", "endJ") for uuid in uuids) or
            any(energy["endJ"][uuid] <= energy["beginJ"][uuid] for uuid in uuids)):
        raise ValueError("Zeus energy readings must cover all exclusive GPUs and full completion")
    joules = sum(energy["endJ"][uuid] - energy["beginJ"][uuid] for uuid in uuids)
    if abs(joules - run["energyJ"]) > 0.001:
        raise ValueError("Zeus measured energy differs from raw cumulative counters")


def number(value, positive=True):
    return (not isinstance(value, bool) and isinstance(value, (int, float)) and
            math.isfinite(value) and (value > 0 if positive else value >= 0))


def atomic(path, value):
    temporary = path.with_suffix(".staging")
    with temporary.open("w") as stream:
        os.chmod(temporary, 0o600)
        json.dump(value, stream, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def load_profile(config):
    policy = config["zeusPower"]
    if (config.get("group") != "Z" or policy["sourceContract"] != "zeus-max-slowdown-power-v1" or
            policy["slowdownFactor"] != 1.10 or policy["intervalSeconds"] != 2 or
            policy["observationSeconds"] != 20 or policy["watchdogSeconds"] != 10):
        raise ValueError("invalid explicit Zeus policy")
    profile = read_ref(policy["measurements"])
    n = config["request"]["initialReplicas"]
    if (config["request"]["allowedReplicas"] != [n] or config["maxReplicas"] < n or
            any(config.get(k) for k in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower",
                                        "aibrix", "profileCell")) or
            profile["version"] != VERSION or profile["zeusVersion"] != ZEUS_VERSION or
            profile["independent"] is not True or profile["replicas"] != n or
            profile["targetUID"] != config["request"]["target"]["uid"] or
            profile["runtimeImage"] != config["runtimeImage"] or
            profile["manifestSHA256"] != config["manifest"]["sha256"] or
            type(profile.get("referenceWatts")) is not int or profile["referenceWatts"] <= 0 or
            profile.get("protocolSHA256") != protocol_digest(config["protocol"]) or
            profile.get("sloSHA256") != digest(config["slo"]) or
            profile["selectionTraceSHA256"] == config["formalTrace"]["sha256"] or
            not profile.get("gpuClass") or not profile["cells"]):
        raise ValueError("Zeus measurements are not qualified for this fixed-replica run")
    previous = 0
    for cell in profile["cells"]:
        if not number(cell["qpsMax"]) or cell["qpsMax"] <= previous or len(cell["runs"]) < 2:
            raise ValueError("Zeus cells require increasing total-QPS coverage and multiple limits")
        previous = cell["qpsMax"]
        trace = [json.loads(line) for line in raw_ref(cell["trace"]).splitlines()]
        if (not trace or cell["trace"]["sha256"] == config["formalTrace"]["sha256"] or
                any(not number(row["atSeconds"], positive=False) for row in trace) or
                any(b["atSeconds"] < a["atSeconds"] for a, b in zip(trace, trace[1:]))):
            raise ValueError("Zeus cell must have an independent finite ordered trace")
        limits, work = set(), set()
        for ref in cell["runs"]:
            run = read_ref(ref)
            if (run.get("version") != "zeus-independent-power-run-v1" or
                    run.get("independent") is not True or run.get("chainPass") is not True or
                    run.get("cleanupComplete") is not True or run.get("liveSLOPass") is not True or
                    run.get("powerReadbackPass") is not True or run.get("identityPass") is not True or
                    run.get("energyValid") is not True or
                    run.get("replicas") != n or run.get("gpuClass") != profile["gpuClass"] or
                    run.get("runtimeImage") != profile["runtimeImage"] or
                    run.get("manifestSHA256") != profile["manifestSHA256"] or
                    run.get("workloadSHA256") != profile["workloadSHA256"] or
                    run.get("targetUID") != profile["targetUID"] or
                    type(run.get("powerWatts")) is not int or run["powerWatts"] <= 0 or
                    not number(run.get("timeSeconds")) or
                    not number(run.get("energyJ")) or type(run.get("expectedRequests")) is not int or
                    run["expectedRequests"] < 1 or
                    run.get("successfulRequests") != run["expectedRequests"] or
                    run.get("completedRequests") != run["expectedRequests"] or
                    run.get("failedRequests") != 0 or run.get("cancelledRequests") != 0 or
                    run.get("timeIncludesQueueAndDrain") is not True or
                    run.get("traceSHA256") != cell["trace"]["sha256"] or
                    run.get("qpsMax") != cell["qpsMax"] or
                    run.get("engineTemplateSHA256") != profile["engineTemplateSHA256"] or
                    run.get("protocolSHA256") != profile["protocolSHA256"] or
                    run.get("sloSHA256") != profile["sloSHA256"] or
                    run["expectedRequests"] != len(trace) or
                    run.get("powerWatts") in limits):
                raise ValueError("Zeus calibration must finish identical work with valid power/time/energy/SLO evidence")
            limits.add(run["powerWatts"])
            work.add((run["traceSHA256"], run["expectedRequests"]))
            verify_run(run, trace, n)
        if len(work) != 1:
            raise ValueError("Zeus power candidates must measure identical scheduled work")
        if max(limits) != profile["referenceWatts"]:
            raise ValueError("every Zeus cell requires the same highest-power reference")
    if any(max(s["startQps"], s["endQps"]) > previous for s in config["dynamic"]["qpsStages"]):
        raise ValueError("Zeus measurements do not cover offered QPS")
    return profile


def select(profile, qps, factor=1.10):
    if not number(qps, positive=False):
        raise ValueError("observed QPS must be finite and nonnegative")
    if importlib.metadata.version("zeus") != ZEUS_VERSION:
        raise ValueError("Zeus version differs from the pinned selector")
    from zeus.optimizer.power_limit import MaxSlowdownConstraint, PowerLimitMeasurement
    cell = next((c for c in profile["cells"] if qps <= c["qpsMax"]), None)
    if cell is None:
        raise ValueError("observed QPS exceeds qualified power measurements")
    runs = [read_ref(r) for r in cell["runs"]]
    measurements = [PowerLimitMeasurement(power_limit=r["powerWatts"],
                                          energy=r["energyJ"], time=r["timeSeconds"]) for r in runs]
    watts = MaxSlowdownConstraint(factor=factor).select(measurements)
    reference = max(runs, key=lambda r: r["powerWatts"])
    selected = next(r for r in runs if r["powerWatts"] == watts)
    return {"watts": watts, "observedQps": qps, "qpsMax": cell["qpsMax"],
            "slowdownFactor": factor, "referenceWatts": reference["powerWatts"],
            "referenceSeconds": reference["timeSeconds"], "selectedSeconds": selected["timeSeconds"],
            "selector": "zeus.optimizer.power_limit.MaxSlowdownConstraint"}


def calibration_min_duration(config):
    z = config["zeusCalibration"]
    budget = z.get("shortRunBudgetSeconds", 0)
    if not budget:
        return 60
    if (type(budget) is not int or budget != 120 or not z.get("smClocks") or z.get("recoveryProbe") or
            type(z["durationSeconds"]) is not int or not 30 <= z["durationSeconds"] <= 60):
        raise ValueError("short calibration requires an explicit 120s budget and independent 30-60s SM measurement")
    remaining = budget * 1_000_000_000
    for duration in (
            config["protocol"]["preparationTimeout"], z["durationSeconds"] * 1_000_000_000,
            config["protocol"]["drain"], config["protocol"]["resultTimeout"],
            config["request"]["actionTimeout"]):
        if type(duration) is not int or not 0 < duration <= remaining:
            raise ValueError("short calibration budget must reserve preparation, measurement, drain, verification and cleanup")
        remaining -= duration
    return 30


def calibration_profile(config):
    z = config["zeusCalibration"]
    minimum_seconds = calibration_min_duration(config)
    n = config["request"]["initialReplicas"]
    if (config["group"] != "Z" or config.get("zeusPower") or
            z["sourceContract"] != "zeus-independent-calibration-v1" or
            type(z["powerWatts"]) is not int or not 0 < z["powerWatts"] <= z["referenceWatts"] or
            config["request"]["allowedReplicas"] != [n] or
            config["request"]["qps"] != z["qpsMax"] or
            config["request"]["taskSeconds"] != z["durationSeconds"] or
            z["durationSeconds"] < minimum_seconds or z["evaluationTrace"]["sha256"] == config["formalTrace"]["sha256"] or
            any(config.get(k) for k in ("nativeKeda", "nativeGPU", "nativeKV", "nativePower",
                                       "aibrix", "profileCell"))):
        raise ValueError("invalid independent fixed-power calibration contract")
    raw_ref(z["evaluationTrace"])
    raw_ref(config["formalTrace"])
    return {"candidateWatts": [z["powerWatts"], z["referenceWatts"]]}


class ZeusDevice:
    def __init__(self):
        if importlib.metadata.version("zeus") != ZEUS_VERSION:
            raise ValueError("install the isolated scripts/requirements/requirements-zeus-power.txt environment")
        from zeus.device import get_gpus
        if "CUDA_VISIBLE_DEVICES" in os.environ or any(k.startswith("ZEUSD") for k in os.environ):
            raise ValueError("Z requires direct full-host NVML visibility, not remapped CUDA or Zeusd")
        self.gpus = get_gpus()
        lines = subprocess.check_output([
            "nvidia-smi", "--query-gpu=index,uuid", "--format=csv,noheader,nounits"],
            text=True, timeout=10).splitlines()
        self.indices = {}
        for line in lines:
            index, uuid = [v.strip() for v in line.split(",")]
            if uuid in self.indices:
                raise ValueError("duplicate NVML GPU UUID")
            self.indices[uuid] = int(index)
        if len(self.indices) != len(self.gpus):
            raise ValueError("NVML index visibility differs from Zeus")

    def limits(self, uuid):
        self.check_uuid(uuid)
        return self.gpus.get_power_management_limit_constraints(self.indices[uuid])

    def check_uuid(self, uuid):
        import pynvml
        actual = pynvml.nvmlDeviceGetUUID(pynvml.nvmlDeviceGetHandleByIndex(self.indices[uuid]))
        if isinstance(actual, bytes):
            actual = actual.decode()
        if actual != uuid:
            raise ValueError("Zeus GPU index no longer identifies the authorized UUID")

    def current(self, uuid):
        self.check_uuid(uuid)
        return self.gpus.get_power_management_limit(self.indices[uuid])

    def set(self, uuid, milliwatts):
        self.check_uuid(uuid)
        self.gpus.set_power_management_limit(self.indices[uuid], milliwatts, block=True)


class LiveGuard:
    def __init__(self, config, assignments, lease_owner, deployment, processes, hardware):
        self.config, self.assignments, self.lease_owner = config, assignments, lease_owner
        self.deployment, self.processes = deployment, processes
        self.hardware = hardware

    def obj(self, *args):
        c = self.config
        return json.loads(subprocess.check_output([
            "kubectl", "--kubeconfig", c["kubeconfig"], "--context", c["context"],
            "-n", c["request"]["target"]["namespace"], "--request-timeout=5s",
            "get", *args, "-o", "json"], text=True, timeout=8, stderr=subprocess.PIPE))

    def ownership(self):
        c = self.config
        deployment = self.obj("deployment", c["request"]["target"]["name"])
        if (deployment["metadata"]["uid"] != c["request"]["target"]["uid"] or
                deployment["spec"] != self.deployment["spec"]):
            raise ValueError("Z Deployment UID/spec/replicas changed")
        pods = self.obj("pods", "-l", ",".join(
            k + "=" + v for k, v in deployment["spec"]["selector"]["matchLabels"].items()))["items"]
        active = [p for p in pods if not p["metadata"].get("deletionTimestamp")]
        if {p["metadata"]["uid"] for p in active} != {r["uid"] for r in self.assignments}:
            raise ValueError("Z Pod membership changed")
        for pod in active:
            row = next(r for r in self.assignments if r["uid"] == pod["metadata"]["uid"])
            status = next(s for s in pod["status"]["containerStatuses"] if s["name"] == c["container"])
            if (status["containerID"].split("://", 1)[-1] != row["container"] or
                    status.get("restartCount") != 0 or not status.get("ready") or
                    pod["spec"]["nodeName"] != c["node"] or
                    c["runtimeImage"].split("@")[-1] not in status["imageID"]):
                raise ValueError("Z engine container changed or is not ready")
        checkpoint = json.loads(Path(c["checkpoint"]).read_bytes())["Data"]
        if isinstance(checkpoint, str):
            checkpoint = json.loads(checkpoint)
        from energyops_gpu_metrics import exclusive_checkpoint
        exclusive_checkpoint({"Data": checkpoint}, self.assignments)
        claims = [e for e in checkpoint["PodDeviceEntries"] if e["ResourceName"] == "nvidia.com/gpu"]
        def flatten(value):
            if isinstance(value, str):
                return [value]
            return [x for item in (value.values() if isinstance(value, dict) else value) for x in flatten(item)]
        for row in self.assignments:
            mine = [e for e in claims if e["PodUID"] == row["uid"] and e["ContainerName"] == c["container"]]
            if len(mine) != 1 or flatten(mine[0]["DeviceIDs"]) != [row["uuid"]]:
                raise ValueError("Z checkpoint GPU assignment changed")
        current = [line.strip() for line in subprocess.check_output([
            "nvidia-smi", "--query-compute-apps=gpu_uuid,pid", "--format=csv,noheader,nounits"],
            text=True, timeout=10).splitlines()]
        owned = {r["uuid"] for r in self.assignments}
        if ({line for line in current if line.split(",")[0].strip() in owned} !=
                {line.strip() for line in self.processes if line.split(",")[0].strip() in owned}):
            raise ValueError("GPU processes changed; no unverified power write")
        actual = {}
        for line in subprocess.check_output([
                "nvidia-smi", "--query-gpu=uuid,name,pci.bus_id,memory.total,driver_version,"
                "power.limit,clocks.applications.graphics,clocks.applications.memory",
                "--format=csv,noheader,nounits"], text=True, timeout=10).splitlines():
            fields = [v.strip() for v in line.split(",")]
            if len(fields) != 8 or fields[0] in actual:
                raise ValueError("Z hardware UUID is missing or duplicated")
            actual[fields[0]] = fields[1:]
        for uuid in owned:
            if uuid not in actual or actual[uuid][:4] + actual[uuid][5:] != (
                    self.hardware[uuid][:4] + self.hardware[uuid][5:]):
                raise ValueError("Z hardware class changed beyond authorized power limits")

    def granted(self):
        self.ownership()
        c = self.config
        lease = self.obj("lease", c["leaseName"])["spec"]
        if (lease.get("holderIdentity") != self.lease_owner or
                time.time() >= instant(lease["renewTime"]) + lease["leaseDurationSeconds"] or
                time.time() >= instant(c["validUntil"])):
            raise ValueError("Z Lease/grant expired")
        for kind in ("hpa", "scaledobjects.keda.sh"):
            try:
                writers = self.obj(kind)["items"]
            except subprocess.CalledProcessError as exc:
                import re
                if kind == "scaledobjects.keda.sh" and re.fullmatch(
                        r'error: the server doesn\'t have a resource type "[^"]+"',
                        exc.stderr.strip()):
                    writers = []
                else:
                    raise
            if any(row["spec"]["scaleTargetRef"]["name"] == c["request"]["target"]["name"]
                   for row in writers):
                raise ValueError("Z has a competing replica controller")


class PowerSession:
    def profile_for(self, config):
        return load_profile(config)

    def decision(self, observation):
        return select(self.profile, observation["qps"])

    def __init__(self, config, assignments, guard, output, device=None, spawn=True):
        self.config, self.guard = config, guard
        self.profile = self.profile_for(config)
        self.device = device if device is not None else ZeusDevice()
        self.output = Path(output)
        self.output.mkdir(mode=0o700, exist_ok=False)
        self.journal = self.output / "state.json"
        self.lock_path = self.output / "power.lock"
        self.watchdog = None
        self.state = {"version": "zeus-power-session-v1", "runID": config["request"]["runID"],
                      "heartbeat": time.time(), "status": "armed", "original": {}, "expected": {}}
        guard.granted()
        for row in assignments:
            uuid = row["uuid"]
            if uuid not in self.device.indices:
                raise ValueError("target UUID missing from Zeus visibility")
            low, high = self.device.limits(uuid)
            original = self.device.current(uuid)
            all_limits = ([w * 1000 for w in self.profile["candidateWatts"]] if "candidateWatts" in self.profile
                          else [read_ref(r)["powerWatts"] * 1000
                                for cell in self.profile["cells"] for r in cell["runs"]])
            if not low <= original <= high or any(not low <= cap <= high for cap in all_limits):
                raise ValueError("measured power limits exceed this GPU's actual constraints")
            if max(all_limits) != original:
                raise ValueError("highest measured power must match the original reference cap")
            self.state["original"][uuid] = original
            self.state["expected"][uuid] = original
        clocks = (config.get("zeusCalibration") or {}).get("smClocks")
        if clocks is not None:
            from energyops_sm_clocks import prepare
            self.state["smClocks"] = prepare(clocks, list(self.state["original"]))
        atomic(self.journal, self.state)
        if spawn:
            payload = {"config": config, "assignments": assignments, "leaseOwner": guard.lease_owner,
                       "deployment": guard.deployment, "processes": guard.processes,
                       "hardware": guard.hardware,
                       "parent": os.getpid(), "parentStart": process_start(os.getpid()),
                       "journal": str(self.journal), "lock": str(self.lock_path)}
            atomic(self.output / "watchdog.json", payload)
            self.watchdog = subprocess.Popen(
                [sys.executable, str(Path(__file__).resolve()), "--watchdog",
                 str(self.output / "watchdog.json"),
                 hashlib.sha256((self.output / "watchdog.json").read_bytes()).hexdigest()],
                stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            deadline = time.monotonic() + 10
            while not json.loads(self.journal.read_bytes()).get("watchdogReady"):
                if self.watchdog.poll() is not None or time.monotonic() >= deadline:
                    raise ValueError("Z recovery watchdog did not acknowledge readiness")
                time.sleep(0.05)

    def hold(self):
        with self.locked():
            if self.state["status"] not in ("armed", "active"):
                raise ValueError("Z watchdog has fenced power control")
            if self.watchdog is not None and self.watchdog.poll() is not None:
                raise ValueError("Z recovery watchdog died")
            self.guard.granted()
            if any(self.device.current(uuid) != cap for uuid, cap in self.state["expected"].items()):
                raise ValueError("Z power limit changed externally")
            self.state["heartbeat"] = time.time()
            atomic(self.journal, self.state)

    def audit(self):
        with self.locked():
            return dict(self.state)

    @contextlib.contextmanager
    def locked(self):
        with self.lock_path.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            self.state = json.loads(self.journal.read_bytes())
            yield

    def step(self, observation, now=None):
        now = time.time() if now is None else now
        if (observation.get("runID") != self.state["runID"] or
                observation.get("targetUID") != self.config["request"]["target"]["uid"] or
                not number(observation.get("at")) or not 0 <= now - observation["at"] <= 10 or
                observation.get("valid") is not True):
            raise ValueError("missing, stale or foreign Z QPS observation")
        decision = self.decision(observation)
        with self.locked():
            if self.state["status"] not in ("armed", "active"):
                raise ValueError("Z watchdog has fenced power control")
            if self.watchdog is not None and self.watchdog.poll() is not None:
                raise ValueError("Z recovery watchdog died")
            self.guard.granted()
            for uuid, expected in self.state["expected"].items():
                if self.device.current(uuid) != expected:
                    raise ValueError("GPU power limit changed externally")
            try:
                for uuid in self.state["expected"]:
                    cap = int(decision["watts"] * 1000)
                    if self.state["expected"][uuid] == cap:
                        continue
                    # Persist intent before the hardware write so the watchdog can recover partial writes.
                    self.state["expected"][uuid] = cap
                    atomic(self.journal, self.state)
                    self.guard.granted()
                    self.device.set(uuid, cap)
                    if self.device.current(uuid) != cap:
                        raise ValueError("GPU power limit readback differs")
                self.state.update(status="active", heartbeat=now, decision=decision)
                atomic(self.journal, self.state)
                with (self.output / "decisions.jsonl").open("a") as stream:
                    stream.write(json.dumps({"at": now, **decision, "powerMilliwatts": self.state["expected"]}) + "\n")
                    stream.flush()
                    os.fsync(stream.fileno())
            except BaseException:
                restore(self.state, self.device, self.guard, self.journal)
                raise
        return decision

    def hardware(self, values):
        with self.locked():
            values = values() if callable(values) else values
            normalized = {uuid: list(fields) for uuid, fields in values.items()}
            if self.state["status"] == "recovery-failed":
                raise ValueError("Z recovery requires operator reconciliation")
            for uuid, expected in self.state["expected"].items():
                if uuid not in normalized or float(normalized[uuid][4]) * 1000 != expected:
                    raise ValueError("Z hardware power limit differs from the audited intent")
                normalized[uuid][4] = str(self.state["original"][uuid] / 1000)
        return normalized

    def close(self):
        with self.locked():
            if self.state["status"] != "restored":
                restore(self.state, self.device, self.guard, self.journal)
        if self.watchdog is not None:
            self.watchdog.wait(timeout=15)


class CalibrationSession(PowerSession):
    def profile_for(self, config):
        return calibration_profile(config)

    def decision(self, observation):
        if not number(observation.get("qps"), positive=False):
            raise ValueError("invalid calibration observation")
        return {"watts": self.config["zeusCalibration"]["powerWatts"],
                "qpsMax": self.config["zeusCalibration"]["qpsMax"],
                "selector": "independent-fixed-power-measurement"}

    def step(self, observation, now=None):
        decision = super().step(observation, now)
        if "smClocks" in self.state:
            with self.locked():
                if self.state["status"] not in ("armed", "active"):
                    raise ValueError("SM clock control fenced by recovery watchdog")
                from energyops_sm_clocks import arm
                try:
                    arm(self.state, self.guard, self.journal, atomic)
                except BaseException:
                    restore(self.state, self.device, self.guard, self.journal)
                    raise
        return decision

    def sample_clocks(self):
        if "smClocks" in self.state:
            with self.locked():
                if self.state["status"] not in ("armed", "active"):
                    raise ValueError("SM sampling fenced by recovery watchdog")
                self.guard.granted()
                from energyops_sm_clocks import sample
                sample(self.state, self.output, self.config["protocol"]["maxTemperatureC"])
                atomic(self.journal, self.state)


def restore(state, device, guard, journal):
    try:
        guard.ownership()
        if "smClocks" in state:
            from energyops_sm_clocks import restore as restore_clocks
            restore_clocks(state, guard, journal, atomic)
        for uuid, cap in state["original"].items():
            current = device.current(uuid)
            if current not in (cap, state["expected"][uuid]):
                raise ValueError("foreign power writer detected; refusing unverified restoration")
            if current != cap:
                device.set(uuid, cap)
            if device.current(uuid) != cap:
                raise ValueError("original power restoration readback failed")
            state["expected"][uuid] = cap
        state.update(status="restored", restoredAt=time.time())
        atomic(journal, state)
    except BaseException as exc:
        state.update(status="recovery-failed", recoveryError=str(exc))
        atomic(journal, state)
        raise


def process_start(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def watchdog(path, checksum):
    data = read_ref({"id": path, "sha256": checksum})
    guard = LiveGuard(data["config"], data["assignments"], data["leaseOwner"],
                      data["deployment"], data["processes"], data["hardware"])
    device = ZeusDevice()
    journal = Path(data["journal"])
    while True:
        with Path(data["lock"]).open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = json.loads(journal.read_bytes())
            if state["status"] in ("restored", "recovery-failed"):
                return
            recover = (time.time() - state["heartbeat"] > 10 or
                       process_start(data["parent"]) != data["parentStart"])
            try:
                guard.granted()
            except Exception:
                recover = True
            if recover:
                restore(state, device, guard, journal)
                return
            if not state.get("watchdogReady"):
                state["watchdogReady"] = True
                atomic(journal, state)
        time.sleep(2)


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--watchdog":
        watchdog(sys.argv[2], sys.argv[3])
    elif len(sys.argv) == 3 and sys.argv[1] == "--check-config":
        try:
            profile = load_profile(json.loads(Path(sys.argv[2]).read_bytes()))
        except (OSError, ValueError, KeyError, TypeError) as exc:
            raise SystemExit("Zeus power evidence refused: " + str(exc)) from exc
        print(json.dumps({"qualified": True, "zeusVersion": ZEUS_VERSION,
                          "cells": len(profile["cells"]), "replicas": profile["replicas"]}))
    else:
        raise SystemExit("internal Z recovery helper; use the guarded experiment coordinator")
