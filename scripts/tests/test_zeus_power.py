import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import asyncio
import copy
import datetime as dt
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess
from types import SimpleNamespace
import tempfile
import time
import unittest
from unittest.mock import patch

import energyops_zeus_power as power


def stamp(seconds):
    return (dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc) +
            dt.timedelta(seconds=seconds)).isoformat()


class Guard:
    valid = True
    lease_owner = "lease"
    deployment = {}
    processes = []
    hardware = {}

    def granted(self):
        self.ownership()

    def ownership(self):
        if not self.valid:
            raise ValueError("GPU belongs to a different Pod")


class Device:
    def __init__(self, original=400000):
        self.indices = {"GPU-1": 0, "GPU-2": 1}
        self.caps = {uuid: original for uuid in self.indices}
        self.writes = []
        self.fail = None

    def limits(self, uuid):
        return 100000, 400000

    def current(self, uuid):
        return self.caps[uuid]

    def set(self, uuid, cap):
        if self.fail == uuid:
            self.fail = None
            raise ValueError("injected setter failure")
        self.writes.append((uuid, cap))
        self.caps[uuid] = cap


class PowerTests(unittest.TestCase):
    def test_go_rfc3339_fractional_timestamps_accept_variable_precision(self):
        for fraction in ("9", "97", "977", "9777", "97774", "977740", "977740123"):
            for zone in ("Z", "+00:00", "+08:00"):
                with self.subTest(fraction=fraction, zone=zone):
                    normalized = fraction[:6].ljust(6, "0")
                    expected = dt.datetime.fromisoformat(
                        "2026-11-24T02:10:24." + normalized + zone.replace("Z", "+00:00")).timestamp()
                    self.assertEqual(power.instant("2026-11-24T02:10:24." + fraction + zone), expected)
        with self.assertRaises(ValueError):
            power.instant("not-a-timestamp")

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.cfg = {
            "group": "Z", "maxReplicas": 2, "runtimeImage": "image@sha256:test",
            "manifest": {"sha256": "a" * 64}, "formalTrace": {"sha256": "f" * 64},
            "protocol": {"requestTimeout": 120}, "slo": {"ttftP99MaxMs": 2000},
            "request": {"initialReplicas": 2, "allowedReplicas": [2], "runID": "run-Z",
                        "target": {"uid": "target"}},
            "dynamic": {"qpsStages": [{"startQps": 12, "endQps": 30}]},
            "zeusPower": {"sourceContract": "zeus-max-slowdown-power-v1",
                          "slowdownFactor": 1.10, "intervalSeconds": 2,
                          "observationSeconds": 20, "watchdogSeconds": 10},
        }
        self.trace = [{"requestID": "r1", "atSeconds": 0}, {"requestID": "r2", "atSeconds": 2}]
        trace_ref = self.ref("trace.jsonl", self.trace, lines=True)
        self.profile = {
            "version": power.VERSION, "zeusVersion": "0.17.0", "independent": True,
            "replicas": 2, "targetUID": "target", "manifestSHA256": "a" * 64,
            "workloadSHA256": "b" * 64, "selectionTraceSHA256": trace_ref["sha256"],
            "referenceWatts": 400,
            "runtimeImage": self.cfg["runtimeImage"], "gpuClass": ["A100", "400"],
            "engineTemplateSHA256": "c" * 64, "protocolSHA256": power.digest(self.cfg["protocol"]),
            "sloSHA256": power.digest(self.cfg["slo"]),
            "cells": [{"qpsMax": 40, "trace": trace_ref, "runs": []}],
        }
        self.runs = []
        for watts, seconds, energy in ((220, 112, 2000), (300, 110, 3000), (400, 100, 1000)):
            run = {key: self.profile[key] for key in (
                "replicas", "targetUID", "manifestSHA256", "workloadSHA256", "runtimeImage",
                "gpuClass", "engineTemplateSHA256", "protocolSHA256", "sloSHA256")}
            run.update(
                version="zeus-independent-power-run-v1", independent=True, chainPass=True,
                cleanupComplete=True, liveSLOPass=True, powerReadbackPass=True,
                identityPass=True, energyValid=True, powerWatts=watts, timeSeconds=seconds,
                energyJ=energy, expectedRequests=2, successfulRequests=2, completedRequests=2,
                failedRequests=0, cancelledRequests=0, timeIncludesQueueAndDrain=True,
                traceSHA256=trace_ref["sha256"], qpsMax=40, t0=stamp(0), gpuUUIDs=["GPU-1", "GPU-2"])
            run["requests"] = self.ref(f"requests-{watts}.jsonl", [
                {"requestID": "r1", "success": True, "finishedAt": stamp(seconds - 1)},
                {"requestID": "r2", "success": True, "finishedAt": stamp(seconds)}], lines=True)
            run["energy"] = self.ref(f"energy-{watts}.json", {
                "beginAt": stamp(0), "endAt": stamp(seconds),
                "beginJ": {"GPU-1": 100, "GPU-2": 100},
                "endJ": {"GPU-1": 100 + energy / 2, "GPU-2": 100 + energy / 2}})
            self.runs.append(run)
        self.save_profile()

    def ref(self, name, value, lines=False):
        path = self.root / name
        raw = ("".join(json.dumps(row) + "\n" for row in value) if lines else json.dumps(value)).encode()
        path.write_bytes(raw)
        return {"id": str(path), "sha256": hashlib.sha256(raw).hexdigest()}

    def save_profile(self):
        self.profile["cells"][0]["runs"] = [
            self.ref(f"run-{i}.json", run) for i, run in enumerate(self.runs)]
        self.cfg["zeusPower"]["measurements"] = self.ref("profile.json", self.profile)

    def session(self, device=None):
        self.guard, self.device = Guard(), device or Device()
        return power.PowerSession(self.cfg, [{"uuid": "GPU-1"}, {"uuid": "GPU-2"}],
                                  self.guard, self.root / "session", device=self.device, spawn=False)

    def observation(self, qps=12):
        return {"runID": "run-Z", "targetUID": "target", "at": 100, "qps": qps, "valid": True}

    def test_native_selector_boundary_highest_power_reference_not_energy_minimum(self):
        profile = power.load_profile(self.cfg)
        decision = power.select(profile, 12)
        self.assertEqual(decision["watts"], 300)
        self.assertEqual(decision["referenceWatts"], 400)
        # 220W is within 1.10 of highest-power time, but not within 1.10 of the fastest time.
        for run, seconds in zip(self.runs, (109, 90, 100)):
            run["timeSeconds"] = seconds
            run["requests"] = self.ref(f"fast-{run['powerWatts']}.jsonl", [
                {"requestID": "r1", "success": True, "finishedAt": stamp(seconds)},
                {"requestID": "r2", "success": True, "finishedAt": stamp(seconds)}], lines=True)
            energy = power.read_ref(run["energy"])
            energy["endAt"] = stamp(seconds)
            run["energy"] = self.ref(f"fast-energy-{run['powerWatts']}.json", energy)
        self.save_profile()
        self.assertEqual(power.select(power.load_profile(self.cfg), 12)["watts"], 220)

    def test_raw_evidence_rejects_incomplete_work_false_time_and_energy(self):
        original = copy.deepcopy(self.runs)
        for field, value in (("completedRequests", 1), ("timeSeconds", 10), ("energyJ", 10),
                             ("independent", False), ("cleanupComplete", False), ("powerWatts", 300.1)):
            with self.subTest(field=field):
                self.runs = copy.deepcopy(original)
                self.runs[0][field] = value
                self.save_profile()
                with self.assertRaises(ValueError):
                    power.load_profile(self.cfg)

    def test_checksum_formal_trace_and_other_group_cannot_admit(self):
        self.cfg["maxReplicas"] = 3
        power.load_profile(self.cfg)
        self.cfg["group"] = "P"
        with self.assertRaises(ValueError):
            power.load_profile(self.cfg)
        self.cfg["group"] = "Z"
        self.cfg["formalTrace"]["sha256"] = self.profile["selectionTraceSHA256"]
        with self.assertRaises(ValueError):
            power.load_profile(self.cfg)
        self.cfg["formalTrace"]["sha256"] = "f" * 64
        Path(self.cfg["zeusPower"]["measurements"]["id"]).write_text("{}")
        with self.assertRaisesRegex(ValueError, "checksum"):
            power.load_profile(self.cfg)

    def test_partial_write_restores_all_original_limits(self):
        session = self.session()
        self.device.fail = "GPU-2"
        with self.assertRaisesRegex(ValueError, "setter"):
            session.step(self.observation(), now=100)
        self.assertEqual(self.device.caps, {"GPU-1": 400000, "GPU-2": 400000})
        self.assertEqual(session.audit()["status"], "restored")

    def test_stale_nan_foreign_and_overrange_observations_do_not_write(self):
        session = self.session()
        for changed in ({"at": 80}, {"qps": math_nan()}, {"targetUID": "foreign"},
                        {"qps": 41}, {"valid": False}):
            with self.subTest(changed=changed), self.assertRaises(ValueError):
                session.step({**self.observation(), **changed}, now=100)
        self.assertFalse(self.device.writes)
        session.close()

    def test_nondefault_original_and_power_only_hardware_exception(self):
        self.runs = [self.runs[0], self.runs[1]]
        self.runs[0]["powerWatts"] = 200
        self.profile["referenceWatts"] = 300
        self.save_profile()
        session = self.session(Device(original=300000))
        session.step(self.observation(), now=100)
        self.assertEqual(self.device.current("GPU-1"), 200000)
        self.assertEqual(session.hardware({"GPU-1": ["A100", "pci", "80", "d", "200", "1", "1"],
                                          "GPU-2": ["A100", "pci", "80", "d", "200", "1", "1"],
                                          "GPU-foreign": ["unchanged"]})["GPU-foreign"], ["unchanged"])
        session.close()
        self.assertEqual(set(self.device.caps.values()), {300000})

    def test_foreign_ownership_and_writer_block_restoration_without_blind_reset(self):
        session = self.session()
        session.step(self.observation(), now=100)
        self.guard.valid = False
        before = list(self.device.writes)
        with self.assertRaises(ValueError):
            session.close()
        self.assertEqual(before, self.device.writes)
        self.assertEqual(session.audit()["status"], "recovery-failed")

    def test_watchdog_parent_death_recovers_from_persisted_intent(self):
        session = self.session()
        session.step(self.observation(), now=100)
        payload = self.ref("watchdog.json", {
            "config": self.cfg, "assignments": [], "leaseOwner": "lease",
            "deployment": {}, "processes": [], "hardware": {}, "parent": 123,
            "parentStart": "original", "journal": str(session.journal), "lock": str(session.lock_path)})
        with patch.object(power, "LiveGuard", return_value=self.guard), patch.object(
                power, "ZeusDevice", return_value=self.device), patch.object(
                power, "process_start", return_value=None), patch.object(power.time, "time", return_value=100):
            power.watchdog(payload["id"], payload["sha256"])
        self.assertEqual(set(self.device.caps.values()), {400000})
        self.assertEqual(session.audit()["status"], "restored")

    def test_dead_watchdog_cannot_allow_the_first_power_write(self):
        device, guard = Device(), Guard()
        class DeadChild:
            def poll(self):
                return 1
        with patch.object(power.subprocess, "Popen", return_value=DeadChild()), self.assertRaisesRegex(
                ValueError, "readiness"):
            power.PowerSession(self.cfg, [{"uuid": "GPU-1"}, {"uuid": "GPU-2"}],
                               guard, self.root / "no-watchdog", device=device)
        self.assertEqual(device.writes, [])

    def test_power_readback_failure_recovers_original_caps(self):
        class BadReadback(Device):
            wrong_once = False

            def set(self, uuid, cap):
                super().set(uuid, cap)
                self.wrong_once = cap == 300000

            def current(self, uuid):
                value = super().current(uuid)
                if self.wrong_once:
                    self.wrong_once = False
                    return value - 1000
                return value
        session = self.session(BadReadback())
        with self.assertRaisesRegex(ValueError, "readback"):
            session.step(self.observation(), now=100)
        self.assertEqual(set(self.device.caps.values()), {400000})
        self.assertEqual(session.audit()["status"], "restored")

    def test_real_guard_rejects_shared_checkpoint_before_any_power_operation(self):
        config = copy.deepcopy(self.cfg)
        config.update(container="vllm", node="gpu-node", checkpoint=str(self.root / "checkpoint.json"))
        config["request"]["target"].update(name="model", namespace="energyops")
        assignments = [{"uid": f"pod-{i}", "uuid": f"GPU-{i}", "container": f"container-{i}"}
                       for i in (1, 2)]
        deployment = {"metadata": {"uid": "target"}, "spec": {
            "replicas": 2, "selector": {"matchLabels": {"app": "model"}}}}
        pods = [{"metadata": {"uid": row["uid"]}, "spec": {"nodeName": "gpu-node"}, "status": {
            "containerStatuses": [{"name": "vllm", "containerID": "docker://" + row["container"],
                                   "restartCount": 0, "ready": True, "imageID": config["runtimeImage"]}]}}
                for row in assignments]
        hardware = {r["uuid"]: ["A100", "pci", "80", "driver", "400", "1", "1"] for r in assignments}
        checkpoint = {"Data": {"PodDeviceEntries": [
            {"PodUID": r["uid"], "ContainerName": "vllm", "ResourceName": "nvidia.com/gpu",
             "DeviceIDs": [r["uuid"]]} for r in assignments]}}
        Path(config["checkpoint"]).write_text(json.dumps(checkpoint))
        guard = power.LiveGuard(config, assignments, "lease", deployment, [], hardware)
        def query(command, **kwargs):
            if "--query-compute-apps=gpu_uuid,pid" in command:
                return ""
            return "".join(uuid + "," + ",".join(fields) + "\n" for uuid, fields in hardware.items())
        with patch.object(guard, "obj", side_effect=lambda kind, *args: (
                deployment if kind == "deployment" else {"items": pods})), patch.object(
                power.subprocess, "check_output", side_effect=query):
            guard.ownership()
            checkpoint["Data"]["PodDeviceEntries"].append(
                {"PodUID": "foreign", "ContainerName": "other", "ResourceName": "nvidia.com/gpu",
                 "DeviceIDs": ["GPU-1"]})
            Path(config["checkpoint"]).write_text(json.dumps(checkpoint))
            with self.assertRaisesRegex(ValueError, "shared"):
                guard.ownership()

    def test_guard_accepts_a_cluster_without_keda_but_no_other_lookup_failure(self):
        config = dict(copy.deepcopy(self.cfg), kubeconfig="config", context="context",
                      leaseName="lease", validUntil=stamp(60))
        config["request"]["target"].update(name="model", namespace="energyops")
        guard = power.LiveGuard(config, [], "owner", {}, [], {})
        lease = {"spec": {"holderIdentity": "owner", "renewTime": stamp(0), "leaseDurationSeconds": 60}}
        message = 'error: the server doesn\'t have a resource type "scaledobjects"\n'

        def kubectl(command, **kwargs):
            kind = command[command.index("get") + 1]
            if kind == "scaledobjects.keda.sh":
                raise subprocess.CalledProcessError(1, command, stderr=message)
            return json.dumps(lease if kind == "lease" else {"items": []})

        with patch.object(guard, "ownership"), patch.object(power.time, "time", return_value=power.instant(stamp(1))), \
                patch.object(power.subprocess, "check_output", side_effect=kubectl):
            guard.granted()
            message = "Error from server (Forbidden)"
            with self.assertRaises(subprocess.CalledProcessError):
                guard.granted()


class DriverTests(unittest.IsolatedAsyncioTestCase):
    def driver(self):
        spec = importlib.util.spec_from_file_location(
            "zeus_test_driver", (Path(__file__).resolve().parents[1] / ("energyops-fixed-load.py")))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module, module.Driver()

    async def test_load_cannot_start_before_final_replica_power_arming(self):
        _, driver = self.driver()
        driver.group = "Z"
        for op in ("warmup", "start", "formal"):
            with self.subTest(op=op), self.assertRaisesRegex(RuntimeError, "prepared replicas"):
                await driver.call(op, {})

    async def test_slow_power_audit_does_not_block_arrival_dispatch(self):
        _, driver = self.driver()
        def audit():
            time.sleep(0.1)
            return {"status": "active"}
        driver.zeus_power = SimpleNamespace(audit=audit)
        ticks = []
        async def arrivals():
            for _ in range(5):
                await asyncio.sleep(0.01)
                ticks.append(time.monotonic())
        start = time.monotonic()
        state, _ = await asyncio.gather(driver.read_power_state(), arrivals())
        self.assertEqual(state["status"], "active")
        self.assertLess(ticks[-1] - start, 0.09)

    async def test_power_arming_binds_prepared_pods_not_initial_membership(self):
        module, driver = self.driver()
        driver.group, driver.control, driver.zeus_owner = "Z", {}, "lease"
        driver.cfg = {"request": {"initialReplicas": 2, "target": {"uid": "target", "name": "model"}}}
        driver.output = Path("/unused/fake-run")
        prepared = [{"uid": "prepared-1", "uuid": "GPU-1", "url": "u1"},
                    {"uid": "prepared-2", "uuid": "GPU-2", "url": "u2"}]
        driver.bindings = {"old-pod": {"uuid": "GPU-old"}}
        driver.routes = [("host", 8000, row["uid"]) for row in prepared]
        driver.inventory = lambda: None
        driver.pods = lambda: ["prepared-pod-objects"]
        driver.inspector = SimpleNamespace(assignments=lambda pods: prepared)
        driver.metrics = lambda url: {"running": 0, "waiting": 0}
        deployment = {"spec": {"replicas": 2, "template": {"containers": []}}}
        driver.get = lambda *args: deployment
        hardware = {r["uuid"]: ["A100", "pci", "80", "driver", "400", "1", "1"] for r in prepared}
        profile = {"gpuClass": module.gpu_class_confirmation(hardware),
                   "engineTemplateSHA256": power.digest(deployment["spec"]["template"])}
        with patch.object(module, "gpu_hardware", return_value=hardware), patch.object(
                power, "load_profile", return_value=profile), patch.object(
                module.capacity, "command", return_value=""), patch.object(power, "PowerSession") as session:
            driver.arm_power()
            self.assertEqual(session.call_args.args[1], prepared)
            guard = session.call_args.args[2]
            self.assertEqual(guard.assignments, prepared)
            self.assertEqual(guard.deployment["spec"]["replicas"], 2)
            self.assertIs(driver.zeus_power, session.return_value)
            with self.assertRaisesRegex(RuntimeError, "only allowed once"):
                driver.arm_power()

    async def test_unready_final_replicas_do_not_arm_power(self):
        _, driver = self.driver()
        driver.group, driver.control, driver.zeus_owner = "Z", {}, "lease"
        driver.cfg = {"request": {"initialReplicas": 2}}
        driver.inventory = lambda: None
        driver.pods = lambda: []
        driver.inspector = SimpleNamespace(assignments=lambda pods: [])
        with patch.object(power, "PowerSession") as session, self.assertRaisesRegex(RuntimeError, "all be ready"):
            driver.arm_power()
        session.assert_not_called()

    async def test_control_failure_stops_arrivals_and_restores_without_changing_requests(self):
        _, driver = self.driver()
        driver.cfg = {"request": {"runID": "Z", "target": {"uid": "target"}}}
        driver.started, driver.formal = 0, 1
        driver.routes = [("host", 8000, "pod")]

        class FailingPower:
            restored = False

            def step(self, observation):
                raise ValueError("stale observation")

            def close(self):
                self.restored = True

        driver.zeus_power = FailingPower()
        await driver.watch_power()
        self.assertTrue(driver.closed)
        self.assertEqual(driver.routes, [])
        self.assertEqual(driver.power_error, "stale observation")
        self.assertTrue(driver.zeus_power.restored)


def math_nan():
    return float("nan")


if __name__ == "__main__":
    unittest.main()
