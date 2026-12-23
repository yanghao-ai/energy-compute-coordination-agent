"""Independent P-f measured-reference control with UUID-scoped clock recovery."""

from contextlib import contextmanager
import copy
import datetime as dt
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys
import time

import energyops_sm_clocks as clocks
from energyops_zeus_power import (LiveGuard, atomic, digest, instant, number, process_start,
                                  protocol_digest, raw_ref, read_ref)


def ready_frequency_pods(pods, container):
    ready = []
    for pod in pods:
        statuses = [s for s in pod.get("status", {}).get("containerStatuses", [])
                    if s["name"] == container and s.get("ready")]
        if (pod["metadata"].get("deletionTimestamp") or not statuses or not any(
                c["type"] == "Ready" and c["status"] == "True"
                for c in pod.get("status", {}).get("conditions", []))):
            continue
        if not statuses[0].get("containerID"):
            raise ValueError("Ready P-f Pod lacks its container identity")
        ready.append(pod)
    return ready


def validate_config(config):
    policy = config.get("frequencyControl")
    if config.get("group") != "P-f":
        if policy is not None:
            raise ValueError("frequency control is exclusive to P-f")
        return None
    if (not policy or policy.get("originalAutoConfirmed") is not True or
            policy.get("sampleSeconds") != 5 or
            any(config.get(key) for key in ("zeusPower", "zeusCalibration", "nativeKeda",
                                           "nativeGPU", "nativeKV", "nativePower",
                                           "aibrix", "profileCell", "priority")) or
            config["dynamic"]["arrivalMode"] != "poisson" or not config.get("comparisonID")):
        raise ValueError("P-f requires exclusive original-auto-confirmed dynamic frequency control")
    profile = read_ref(policy["profile"])
    if profile["version"] != "energyops-sparse-sm-frequency-profile-v1":
        raise ValueError("P-f requires independent measured SM screening evidence")
    rules = [(r["replicas"], r["mhz"], r["coverageQps"]) for r in policy["rules"]]
    if (not rules or any(type(n) is not int or n < 1 or type(mhz) is not int or mhz < 0 or
                         not number(qps) for n, mhz, qps in rules) or
            any(later[2] <= earlier[2] or later[0] < earlier[0]
                for earlier, later in zip(rules, rules[1:]))):
        raise ValueError("P-f rules require increasing measured coverage and never fewer replicas")
    identity = None
    for rule in policy["rules"]:
        if rule["measurement"] not in [cell["measurement"] for cell in profile["cells"]]:
            raise ValueError("P-f rule is not a member of its sealed frequency profile")
        measured = read_ref(rule["measurement"])
        source = read_ref(rule["sourceInput"])
        thresholds = ("ttftP99MaxMs", "tpotP99MaxMs", "minCompletionRate", "minGoodputRate")
        if (measured["version"] != "energyops-sm-frequency-screening-run-v1" or
                not all(measured.get(k) is True for k in (
                    "chainPass", "cleanupComplete", "liveSLOPass", "energyValid",
                    "identityPass", "powerReadbackPass")) or
                (measured["replicas"], measured["smClocks"]["mhz"], measured["qpsMax"]) !=
                (rule["replicas"], rule["mhz"], rule["coverageQps"]) or
                type(measured["powerWatts"]) is not int or measured["powerWatts"] < 1 or
                measured["runtimeImage"] != config["runtimeImage"] or
                measured["manifestSHA256"] != config["manifest"]["sha256"] or
                measured["workloadSHA256"] != config["request"]["workloadDigest"].removeprefix("sha256:") or
                measured["targetUID"] != config["request"]["target"]["uid"] or
                measured["sloSHA256"] != digest(source["slo"]) or
                measured["protocolSHA256"] != protocol_digest(source["protocol"]) or
                measured["manifestSHA256"] != source["manifest"]["sha256"] or
                measured["runtimeImage"] != source["runtimeImage"] or
                measured["traceSHA256"] != source["formalTrace"]["sha256"] or
                source["request"]["initialReplicas"] != rule["replicas"] or
                source["zeusCalibration"]["qpsMax"] != rule["coverageQps"] or
                source["zeusCalibration"]["smClocks"] != measured["smClocks"] or
                any(source["slo"][k] != config["slo"][k] for k in thresholds)):
            raise ValueError("P-f rule differs from qualified model/workload/SLO/power evidence")
        if (source["slo"] != config["slo"] or
                protocol_digest(source["protocol"]) != protocol_digest(config["protocol"])):
            if policy.get("mixedDurationAuthorized") is not True:
                raise ValueError("P-f mixed-duration references require explicit consent")
        fields = {key: measured[key] for key in (
            "targetUID", "runtimeImage", "manifestSHA256", "workloadSHA256",
            "engineTemplateSHA256", "gpuClass", "powerWatts")}
        if identity is not None and fields != identity:
            raise ValueError("P-f rule identities differ")
        identity = fields
        for key in ("requests", "energy", "frequencySamples", "tokenCounters", "powerMeasurement"):
            raw_ref(measured[key])
    return identity


def make_guard(config, snapshot):
    return LiveGuard(config, snapshot["assignments"], snapshot["leaseOwner"],
                     snapshot["deployment"], snapshot["processes"], snapshot["hardware"])


def restore_pending(state, config, journal, device):
    pending = state.get("smClocks")
    if pending and not pending.get("restored"):
        guard = make_guard(config, state["guard"])
        clocks.restore(state, guard, journal, atomic, device)
        state["sessions"].append(copy.deepcopy(state["smClocks"]))
    state["currentMHz"] = 0
    atomic(journal, state)


class ClockSession:
    def __init__(self, config, snapshot_factory, output, device=None, spawn=True):
        self.cap_milliwatts = validate_config(config)["powerWatts"] * 1000
        self.config, self.snapshot_factory = config, snapshot_factory
        self.device = device or clocks.Device()
        self.output = Path(output)
        self.output.mkdir(mode=0o700, exist_ok=False)
        self.journal, self.lock = self.output / "state.json", self.output / "clock.lock"
        self.watchdog = None
        snapshot = snapshot_factory()
        make_guard(config, snapshot).granted()
        for row in snapshot["assignments"]:
            if self.device.sample(row["uuid"])["powerLimitMilliwatts"] != self.cap_milliwatts:
                raise ValueError("P-f target does not have the power cap its rules were measured at")
        self.state = {
            "version": "energyops-pf-frequency-session-v1", "runID": config["request"]["runID"],
            "status": "active", "heartbeat": time.time(), "currentMHz": 0,
            "guard": snapshot, "sessions": [], "watchdogReady": not spawn}
        atomic(self.journal, self.state)
        if spawn:
            payload = {"config": config, "journal": str(self.journal), "lock": str(self.lock),
                       "parent": os.getpid(), "parentStart": process_start(os.getpid())}
            path = self.output / "watchdog.json"
            atomic(path, payload)
            with (self.output / "watchdog.log").open("xb") as log:
                self.watchdog = subprocess.Popen(
                    [sys.executable, str(Path(__file__).resolve()), "--watchdog", str(path),
                     digest(payload)], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                    stderr=log)
            deadline = time.monotonic() + 10
            try:
                while not json.loads(self.journal.read_bytes())["watchdogReady"]:
                    if self.watchdog.poll() is not None or time.monotonic() > deadline:
                        raise ValueError("P-f recovery watchdog did not acknowledge readiness")
                    time.sleep(0.05)
            except BaseException as exc:
                with self.lock.open("a") as stream:
                    fcntl.flock(stream, fcntl.LOCK_EX)
                    state = json.loads(self.journal.read_bytes())
                    state.update(status="restored", currentMHz=0, restoredAt=time.time(),
                                 startupError=str(exc), noClockWrites=True)
                    atomic(self.journal, state)
                self.watchdog.wait(timeout=15)
                raise

    @contextmanager
    def locked(self):
        with self.lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            self.state = json.loads(self.journal.read_bytes())
            if self.state["status"] != "active":
                raise ValueError("P-f frequency control fenced")
            if self.watchdog is not None and self.watchdog.poll() is not None:
                raise ValueError("P-f frequency recovery watchdog died")
            yield

    def set(self, mhz):
        if mhz not in {0, *(r["mhz"] for r in self.config["frequencyControl"]["rules"])}:
            raise ValueError("P-f frequency is outside the measured choices")
        with self.locked():
            self.state["heartbeat"] = time.time()
            restore_pending(self.state, self.config, self.journal, self.device)
            if mhz:
                snapshot = self.snapshot_factory()
                guard = make_guard(self.config, snapshot)
                guard.granted()
                if (len(snapshot["assignments"]), mhz) not in (
                        (r["replicas"], r["mhz"]) for r in self.config["frequencyControl"]["rules"]):
                    raise ValueError("P-f only locks clocks on measured replica layouts")
                self.state["guard"] = snapshot
                self.state["smClocks"] = clocks.prepare({
                    "mode": "locked", "mhz": mhz, "originalAutoConfirmed": True,
                    "restoreMode": "auto", "sampleSeconds": 5},
                    [row["uuid"] for row in snapshot["assignments"]], self.device)
                atomic(self.journal, self.state)
                clocks.arm(self.state, guard, self.journal, atomic, self.device)
            self.state["currentMHz"] = mhz
            atomic(self.journal, self.state)
            self._sample()

    def _sample(self):
        if not self.state["currentMHz"]:
            self.state["guard"] = self.snapshot_factory()
        else:
            make_guard(self.config, self.state["guard"]).ownership()
        values = [self.device.sample(row["uuid"]) for row in self.state["guard"]["assignments"]]
        mhz = self.state["currentMHz"]
        for gpu in values:
            if (gpu["powerLimitMilliwatts"] != self.cap_milliwatts or
                    gpu["temperatureC"] >= self.config["protocol"]["maxTemperatureC"]):
                raise ValueError("P-f power cap or temperature safety guard failed")
            if mhz and gpu["smMHz"] > mhz:
                raise ValueError("P-f frequency readback exceeds the applied lock")
        with (self.output / "sm-clocks.jsonl").open("a") as stream:
            stream.write(json.dumps({
                "at": dt.datetime.now(dt.timezone.utc).isoformat(), "requestedMHz": mhz,
                "gpus": values}, allow_nan=False) + "\n")
            stream.flush()
            os.fsync(stream.fileno())
        self.state["heartbeat"] = time.time()
        atomic(self.journal, self.state)

    def sample(self):
        with self.locked():
            self._sample()

    def audit(self):
        state = json.loads(self.journal.read_bytes())
        if state["status"] != "active" or time.time() - state["heartbeat"] > 10:
            raise ValueError("P-f recovery audit stale or fenced")
        return {key: state[key] for key in ("runID", "status", "heartbeat", "watchdogReady", "currentMHz")}

    def close(self):
        with self.lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            state = json.loads(self.journal.read_bytes())
            if state["status"] != "restored":
                restore_pending(state, self.config, self.journal, self.device)
                state.update(status="restored", restoredAt=time.time())
                atomic(self.journal, state)
        if self.watchdog is not None:
            self.watchdog.wait(timeout=15)


def watchdog(path, checksum):
    data = json.loads(Path(path).read_bytes())
    if digest(data) != checksum:
        raise ValueError("P-f watchdog configuration changed")
    journal, lock = Path(data["journal"]), Path(data["lock"])
    device = clocks.Device()
    while True:
        with lock.open("a") as stream:
            fcntl.flock(stream, fcntl.LOCK_EX)
            state = json.loads(journal.read_bytes())
            if state["status"] in ("restored", "recovery-failed"):
                return
            expired = time.time() >= instant(data["config"]["validUntil"])
            recover = (time.time() - state["heartbeat"] > 10 or expired or
                       process_start(data["parent"]) != data["parentStart"])
            if not recover:
                try:
                    lease = make_guard(data["config"], state["guard"]).obj(
                        "lease", data["config"]["leaseName"])["spec"]
                    renewed = instant(lease["renewTime"])
                    recover = (lease.get("holderIdentity") != state["guard"]["leaseOwner"] or
                               time.time() >= renewed + lease["leaseDurationSeconds"])
                except Exception:
                    recover = True
            if recover:
                try:
                    restore_pending(state, data["config"], journal, device)
                    state.update(status="restored", restoredAt=time.time(), watchdogRecovered=True)
                except Exception as exc:
                    state.update(status="recovery-failed", recoveryError=str(exc))
                atomic(journal, state)
                return
            if not state["watchdogReady"]:
                state["watchdogReady"] = True
                atomic(journal, state)
        time.sleep(2)


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--watchdog":
        watchdog(sys.argv[2], sys.argv[3])
