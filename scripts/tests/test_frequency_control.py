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
import json
from pathlib import Path
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import energyops_frequency_control as control
from energyops_priority_deployment import reference
from test_sm_clocks import ClockDevice
from test_zeus_power import Guard


class FrequencyControlTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = {
            "group": "P-f", "comparisonID": "pf", "dynamic": {"arrivalMode": "poisson"},
            "leaseName": "lease",
            "runtimeImage": "image", "manifest": {"sha256": "manifest"},
            "request": {"runID": "pf", "workloadDigest": "sha256:workload",
                        "target": {"uid": "target"}},
            "slo": {"ttftP99MaxMs": 2000, "tpotP99MaxMs": 100,
                    "minCompletionRate": .99, "minGoodputRate": .95,
                    "window": 60, "step": 30, "minRequests": 100},
            "protocol": {"measurement": 720, "requestTimeout": 60, "maxTemperatureC": 80}}
        rules, cells = [], []
        empty = self.write("empty.json", {})
        for i, (n, mhz, qps) in enumerate([(1, 1050, 18), (1, 1200, 24), (1, 0, 25), (2, 1050, 42)]):
            source = copy.deepcopy(self.config)
            source["request"]["initialReplicas"] = n
            source["formalTrace"] = empty
            sm = {"mode": "locked" if mhz else "auto", "mhz": mhz,
                  "originalAutoConfirmed": True, "restoreMode": "auto", "sampleSeconds": 5}
            source["zeusCalibration"] = {"qpsMax": qps, "smClocks": sm}
            if qps == 42:
                source["protocol"].update(measurement=30, requestTimeout=20)
                source["slo"].update(window=10, step=5, minRequests=50)
            src = self.write(f"source-{i}.json", source)
            measured = {
                "version": "energyops-sm-frequency-screening-run-v1",
                "replicas": n, "qpsMax": qps, "smClocks": sm, "powerWatts": 400,
                "targetUID": "target", "runtimeImage": "image",
                "manifestSHA256": "manifest", "workloadSHA256": "workload",
                "engineTemplateSHA256": "engine", "gpuClass": ["A100"],
                "protocolSHA256": control.protocol_digest(source["protocol"]),
                "sloSHA256": control.digest(source["slo"]), "traceSHA256": empty["sha256"],
                **{k: True for k in ("chainPass", "cleanupComplete", "liveSLOPass",
                                    "energyValid", "identityPass", "powerReadbackPass")},
                **{k: empty for k in ("requests", "energy", "frequencySamples",
                                     "tokenCounters", "powerMeasurement")}}
            ref = self.write(f"measurement-{i}.json", measured)
            cells.append({"measurement": ref})
            rules.append({"replicas": n, "mhz": mhz, "coverageQps": qps,
                          "measurement": ref, "sourceInput": src})
        profile = self.write("profile.json", {
            "version": "energyops-sparse-sm-frequency-profile-v1", "cells": cells})
        self.config["frequencyControl"] = {
            "profile": profile, "originalAutoConfirmed": True, "sampleSeconds": 5,
            "rules": rules, "mixedDurationAuthorized": True}

    def write(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value))
        return reference(path)

    def test_mixed_protocol_requires_consent_without_weakening_slo(self):
        self.assertEqual(control.validate_config(self.config)["gpuClass"], ["A100"])
        self.config["frequencyControl"]["mixedDurationAuthorized"] = False
        with self.assertRaises(ValueError):
            control.validate_config(self.config)
        self.config["frequencyControl"]["mixedDurationAuthorized"] = True
        self.config["slo"]["minCompletionRate"] = .9
        with self.assertRaises(ValueError):
            control.validate_config(self.config)

    def test_rules_follow_the_measurements_of_any_gpu_model(self):
        policy = self.config["frequencyControl"]
        rules = policy["rules"]
        for invalid in ([], [rules[1], rules[0]], [rules[0], rules[0]], [rules[3], rules[2]]):
            policy["rules"] = invalid
            with self.subTest(rules=len(invalid)), self.assertRaisesRegex(ValueError, "increasing"):
                control.validate_config(self.config)
        policy["rules"] = [rules[0], rules[3]]
        self.assertEqual(control.validate_config(self.config)["powerWatts"], 400)
        profile = control.read_ref(policy["profile"])
        lower = {**control.read_ref(rules[3]["measurement"]), "powerWatts": 300}
        rules[3]["measurement"] = self.write("lower-cap.json", lower)
        profile["cells"].append({"measurement": rules[3]["measurement"]})
        policy["profile"] = self.write("mixed-cap.json", profile)
        with self.assertRaisesRegex(ValueError, "identities differ"):
            control.validate_config(self.config)
        policy["rules"] = [rules[3]]
        self.assertEqual(control.validate_config(self.config)["powerWatts"], 300)

    def test_auto_transition_skips_pending_and_terminating_pods_without_container_ids(self):
        ready = {"metadata": {"uid": "ready"}, "status": {
            "conditions": [{"type": "Ready", "status": "True"}],
            "containerStatuses": [{"name": "vllm", "ready": True, "containerID": "docker://current"}]}}
        pending = {"metadata": {"uid": "pending"}, "status": {
            "conditions": [{"type": "Ready", "status": "False"}],
            "containerStatuses": [{"name": "vllm", "ready": False, "state": {"waiting": {}}}]}}
        terminating = copy.deepcopy(ready)
        terminating["metadata"].update(uid="terminating", deletionTimestamp="now")
        self.assertEqual(control.ready_frequency_pods([pending, ready, terminating], "vllm"), [ready])
        del ready["status"]["containerStatuses"][0]["containerID"]
        with self.assertRaises(ValueError):
            control.ready_frequency_pods([ready], "vllm")

    def test_unqualified_foreign_or_tampered_sources_refused(self):
        rule = self.config["frequencyControl"]["rules"][-1]
        original = control.read_ref(rule["measurement"])
        for key, value in (("liveSLOPass", False), ("targetUID", "foreign"),
                           ("engineTemplateSHA256", "foreign"), ("protocolSHA256", "bad")):
            changed = copy.deepcopy(original)
            changed[key] = value
            rule["measurement"] = self.write("changed.json", changed)
            profile = control.read_ref(self.config["frequencyControl"]["profile"])
            profile["cells"][-1]["measurement"] = rule["measurement"]
            self.config["frequencyControl"]["profile"] = self.write("updated-profile.json", profile)
            with self.subTest(key=key), self.assertRaises(ValueError):
                control.validate_config(self.config)

    def session(self, device=None):
        self.device = device or ClockDevice()
        self.device.supported = lambda uuid: [1050, 1200, 1410]
        self.snapshot = {"assignments": [{"uuid": "GPU-1"}]}
        with patch.object(control, "make_guard", return_value=Guard()):
            return control.ClockSession(self.config, lambda: copy.deepcopy(self.snapshot),
                                        self.root / "session", self.device, spawn=False)

    def test_reset_before_new_pool_and_no_external_gpu_writes(self):
        session = self.session()
        with patch.object(control, "make_guard", return_value=Guard()):
            session.set(1200)
            session.set(0)
            self.assertEqual(self.device.resets, ["GPU-1"])
            self.snapshot = {"assignments": [{"uuid": "GPU-2"}, {"uuid": "GPU-3"}]}
            with self.assertRaises(ValueError):
                session.set(1200)
            self.device.mhz = 1050
            session.set(1050)
            session.close()
        self.assertEqual(self.device.writes, [("GPU-1", 1200), ("GPU-2", 1050), ("GPU-3", 1050)])
        self.assertEqual(self.device.resets, ["GPU-1", "GPU-2", "GPU-3"])

    def test_temperature_limit_is_the_one_of_the_protocol(self):
        session = self.session()
        with patch.object(control, "make_guard", return_value=Guard()):
            session.set(1200)
            self.config["protocol"]["maxTemperatureC"] = 51
            session.sample()
            self.config["protocol"]["maxTemperatureC"] = 50
            with self.assertRaisesRegex(ValueError, "temperature"):
                session.sample()

    def test_partial_write_recovered_and_foreign_identity_refuses_reset(self):
        session = self.session(ClockDevice(fail_second=True))
        self.snapshot = {"assignments": [{"uuid": "GPU-1"}, {"uuid": "GPU-2"}]}
        with patch.object(control, "make_guard", return_value=Guard()):
            with self.assertRaises(RuntimeError):
                session.set(1050)
        class Foreign(Guard):
            def ownership(self):
                raise ValueError("foreign assignment")
        with patch.object(control, "make_guard", return_value=Foreign()):
            with self.assertRaises(ValueError):
                session.close()
        self.assertEqual(self.device.resets, [])
        with patch.object(control, "make_guard", return_value=Guard()):
            session.close()
        self.assertEqual(self.device.resets, ["GPU-1", "GPU-2"])

    def test_watchdog_recovers_only_recorded_locks_after_parent_exit(self):
        session = self.session()
        with patch.object(control, "make_guard", return_value=Guard()):
            session.set(1200)
        payload = {"config": self.config, "journal": str(session.journal),
                   "lock": str(session.lock), "parent": 999999, "parentStart": "old"}
        self.config["validUntil"] = "2099-01-01T00:00:00.12345+00:00"
        path = self.root / "watchdog.json"
        path.write_text(json.dumps(payload))
        with patch.object(control, "make_guard", return_value=Guard()), \
                patch.object(control.clocks, "Device", return_value=self.device), \
                patch.object(control, "process_start", return_value=None):
            control.watchdog(path, control.digest(payload))
        state = json.loads(session.journal.read_bytes())
        self.assertEqual(state["status"], "restored")
        self.assertTrue(state["watchdogRecovered"])
        self.assertEqual(self.device.resets, ["GPU-1"])

    def test_frequency_failure_releases_finished_exit_owner_before_reporting_error(self):
        from test_energyops_dynamic_load import driver
        instance = driver.Driver()
        instance.control = {"runID": "pf"}
        instance.exit_root = self.root
        active = self.root / "active.json"
        active.write_text(json.dumps(instance.control))
        instance.poll_exits = AsyncMock()
        instance.identities = {}
        instance.exit_error = None
        instance.frequency_control = SimpleNamespace(close=Mock())
        instance.power_error = "frequency acquisition failed"
        with self.assertRaisesRegex(RuntimeError, "original clocks restored"):
            asyncio.run(instance.call("finish", None))
        instance.frequency_control.close.assert_called_once()
        self.assertIsNone(instance.control)
        self.assertFalse(active.exists())

    def test_watchdog_accepts_go_fractional_lease_timestamps(self):
        session = self.session()
        self.config["validUntil"] = "2099-01-01T00:00:00.12345Z"
        payload = {"config": self.config, "journal": str(session.journal),
                   "lock": str(session.lock), "parent": 999999, "parentStart": "old"}
        session.state["guard"]["leaseOwner"] = "ours"
        control.atomic(session.journal, session.state)
        path = self.root / "watchdog.json"
        path.write_text(json.dumps(payload))
        guard = Guard()
        guard.obj = Mock(return_value={"spec": {
            "holderIdentity": "ours", "leaseDurationSeconds": 15,
            "renewTime": "2099-01-01T00:00:00.12345Z"}})
        with patch.object(control, "make_guard", return_value=guard), \
                patch.object(control.clocks, "Device", return_value=self.device), \
                patch.object(control, "process_start", side_effect=["old", None]), \
                patch.object(control.time, "sleep"):
            control.watchdog(path, control.digest(payload))
        self.assertEqual(guard.obj.call_count, 1)
        self.assertEqual(json.loads(session.journal.read_bytes())["status"], "restored")

    def test_failed_watchdog_start_keeps_zero_write_terminal_journal_and_log(self):
        process = Mock()
        process.poll.return_value = 1
        device = ClockDevice()
        with patch.object(control, "make_guard", return_value=Guard()), \
                patch.object(control.subprocess, "Popen", return_value=process):
            with self.assertRaisesRegex(ValueError, "did not acknowledge"):
                control.ClockSession(self.config, lambda: {"assignments": [{"uuid": "GPU-1"}]},
                                     self.root / "startup", device)
        state = json.loads((self.root / "startup/state.json").read_bytes())
        self.assertEqual(state["status"], "restored")
        self.assertTrue(state["noClockWrites"])
        self.assertEqual(device.writes, [])
        self.assertTrue((self.root / "startup/watchdog.log").exists())


if __name__ == "__main__":
    unittest.main()
