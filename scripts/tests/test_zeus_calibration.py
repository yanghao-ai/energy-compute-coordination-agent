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
import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import energyops_zeus_power as power
from test_zeus_power import Device, Guard


def load(name):
    spec = importlib.util.spec_from_file_location(name.replace("-", "_"), (Path(__file__).resolve().parents[1] / (name + ".py")))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class CalibrationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.tool = load("energyops-calibrate-zeus")
        self.evaluation = self.ref("heldout.jsonl", {"requestID": "heldout", "atSeconds": 0})
        self.trace = self.ref("independent.jsonl", {"requestID": "formal-request-000000", "atSeconds": 0})
        self.config = {
            "group": "Z", "maxReplicas": 2, "request": {"initialReplicas": 2, "allowedReplicas": [2],
                "runID": "cal", "target": {"uid": "target"}, "qps": 16, "taskSeconds": 180,
                "actionTimeout": 10_000_000_000},
            "protocol": {"preparationTimeout": 660_000_000_000, "measurement": 180_000_000_000,
                         "drain": 60_000_000_000, "resultTimeout": 60_000_000_000},
            "formalTrace": self.trace,
            "zeusCalibration": {"sourceContract": "zeus-independent-calibration-v1",
                "referenceWatts": 400, "powerWatts": 220, "qpsMax": 16,
                "durationSeconds": 180, "evaluationTrace": self.evaluation, "workloadSHA256": "a" * 64}}

    def ref(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value) + "\n")
        return self.tool.ref(path)

    def test_fixed_cap_mode_never_calls_native_selector_and_restores_original(self):
        device = Device()
        session = power.CalibrationSession(self.config, [{"uuid": "GPU-1"}, {"uuid": "GPU-2"}],
                                           Guard(), self.root / "power", device=device, spawn=False)
        with patch.object(power, "select", side_effect=AssertionError("calibration is not optimizer")):
            session.step({"runID": "cal", "targetUID": "target", "at": 100,
                          "valid": True, "qps": 16}, now=100)
        self.assertEqual(set(device.caps.values()), {220000})
        session.close()
        self.assertEqual(set(device.caps.values()), {400000})

    def test_calibration_rejects_holdout_reuse_and_out_of_range_before_writes(self):
        self.config["formalTrace"] = self.evaluation
        device = Device()
        with self.assertRaises(ValueError):
            power.CalibrationSession(self.config, [], Guard(), self.root / "bad", device=device, spawn=False)
        self.assertEqual(device.writes, [])

    def test_prepare_seals_identical_work_per_cell_and_disables_execution(self):
        dataset = [{"sourceID": "s", "prompt": "hello", "inputTokens": 1}]
        dataset_path = self.root / "dataset.jsonl"
        dataset_path.write_text(json.dumps(dataset[0]) + "\n")
        manifest = self.ref("manifest.json", {
            "dataset": {"file": dataset_path.name, "sha256": self.tool.ref(dataset_path)["sha256"]},
            "inference": {"maxTokens": 16}})
        c = copy.deepcopy(self.config)
        c.update(manifest=manifest, allowQuestionReuse=True, protocol={"measurement": 720_000_000_000},
                 dynamic={}, lifecycleScript={})
        c["formalTrace"] = self.evaluation
        c["request"]["workloadDigest"] = "sha256:" + "a" * 64
        self.tool.prepare(c, self.root / "plan", 2, [220, 300, 400], [16, 28, 40], 180, 11)
        plan = json.loads((self.root / "plan/plan.json").read_bytes())
        self.assertEqual(len(plan["runs"]), 9)
        for qps in (16, 28, 40):
            configs = [power.read_ref(row["config"]) for row in plan["runs"] if row["qpsMax"] == qps]
            self.assertEqual(len({row["formalTrace"]["sha256"] for row in configs}), 1)
            self.assertTrue(all(not row["executionEnabled"] for row in configs))
            self.assertTrue(all(row["formalTrace"]["sha256"] != self.evaluation["sha256"] for row in configs))
        probes = [power.read_ref(r["config"])["zeusCalibration"] for r in plan["runs"]]
        self.assertEqual([z["recoveryProbe"] for z in probes], [True] + [False] * 8)
        self.assertEqual([z.get("recoveryProbeWatts") for z in probes], [220] + [None] * 8)
        # The third rate would get seed 13 and with it the prompts of the evaluation.
        with self.assertRaisesRegex(ValueError, "belongs to the evaluation"):
            self.tool.prepare({**c, "seed": 13}, self.root / "same", 2, [300, 400], [16, 28, 40], 180, 11)

    def test_protocol_contract_excludes_only_measurement_length(self):
        c = {"measurement": 180, "drain": 30, "requestTimeout": 60}
        self.assertEqual(power.protocol_digest(c), power.protocol_digest({**c, "measurement": 720}))
        self.assertNotEqual(power.protocol_digest(c), power.protocol_digest({**c, "requestTimeout": 10}))

    def test_calibration_boundary_drains_preparation_without_setting_formal_time(self):
        driver = load("energyops-fixed-load").Driver()
        driver.cfg, driver.protocol = self.config, {"requestTimeout": 1_000_000_000}
        driver.bindings = {"p": {"url": "http://fake"}}
        driver.metrics = lambda url: {"running": 0, "waiting": 0}
        asyncio.run(driver.call("zeus-calibration-boundary", {}))
        self.assertTrue(driver.closed)
        self.assertIsNone(driver.formal)
        self.assertIsNone(driver.calibration_ids)

    def test_formal_measurement_captures_energy_then_restarts_only_frozen_work(self):
        module = load("energyops-fixed-load")
        driver = module.Driver()
        driver.cfg = copy.deepcopy(self.config)
        driver.cfg["dcgmURL"] = "fake"
        driver.group = "Z"
        driver.started, driver.started_wall = time.monotonic() - 5, time.time() - 5
        driver.trace, driver.arrivals, driver.next_index = [{"atSeconds": 0.1}], [0.1], 1
        driver.formal_trace = [{"requestID": "formal-request-000000", "atSeconds": 0.1}]
        driver.formal_trace_id, driver.last_rows = "a" * 64, [{"uid": "pod"}]
        driver.closed = True
        driver.output = self.root
        driver.zeus_power = SimpleNamespace(audit=lambda: {"original": {"GPU-1": 400000}})
        async def send():
            self.assertEqual(driver.next_index, 1)
            self.assertFalse(driver.closed)
        driver.send = send
        with patch.object(module, "observe_meter_snapshot", return_value={
                "energyJoules": {"GPU-1": 10}, "completedAt": "2026-01-01T00:00:00+00:00",
                "readings": []}):
            boundary = asyncio.run(driver.call("formal", {"durationSeconds": 180}))
        self.assertLessEqual(power.instant(driver.calibration_energy["beginAt"]), power.instant(boundary["t0"]))
        self.assertEqual(driver.calibration_ids, {"formal-request-000000"})
        self.assertEqual(driver.calibration_energy["beginJ"], {"GPU-1": 10})

    def test_boundary_ignores_only_confirmed_exited_preparation_pods(self):
        driver = load("energyops-fixed-load").Driver()
        driver.cfg, driver.protocol = self.config, {"requestTimeout": 1_000_000_000}
        driver.bindings = {"live": {"url": "http://live"}, "retired": {"url": "http://retired"}}
        driver.exits = {"retired": {"snapshotSHA256": "a" * 64}}
        def metrics(url):
            if url == "http://retired":
                raise OSError("retired Pod endpoint unavailable")
            return {"running": 0, "waiting": 0}
        driver.metrics = metrics
        asyncio.run(driver.call("zeus-calibration-boundary", {}))
        self.assertIn("retired", driver.bindings)
        driver.exits.clear()
        with self.assertRaises(OSError):
            asyncio.run(driver.call("zeus-calibration-boundary", {}))
        driver.exits = {"retired": {"snapshotSHA256": "a" * 64}}
        driver.metrics = lambda url: {"running": 1, "waiting": 0}
        with self.assertRaisesRegex(RuntimeError, "has not drained"):
            asyncio.run(driver.call("zeus-calibration-boundary", {}))

    def test_wrapped_energy_is_derived_without_overwriting_raw_measurement(self):
        folder = self.root / "run"
        folder.mkdir()
        c = copy.deepcopy(self.config)
        c["runtimeImage"], c["manifest"] = "pinned-image", {"sha256": "b" * 64}
        self.tool.write(folder / "input.json", c)
        self.tool.write(folder / "summary.json", {
            "chainPass": True, "sloPass": True, "energyValid": True, "cleanupComplete": True})
        self.tool.write(folder / "calibration-hardware.json", {
            "gpuUUIDs": ["GPU-1", "GPU-2"], "gpuClass": ["A100", "400"],
            "engineTemplateSHA256": "c" * 64, "protocolSHA256": "d" * 64, "sloSHA256": "e" * 64})
        start, end = "2026-01-01T00:00:00+00:00", "2026-01-01T00:00:10+00:00"
        raw = {"beginAt": start, "endAt": end,
               "beginJ": {"energyJ": {"GPU-1": 10, "GPU-2": 20}, "sampledAt": start},
               "endJ": {"energyJ": {"GPU-1": 100, "GPU-2": 120}, "sampledAt": end}}
        self.tool.write(folder / "calibration-energy.json", raw)
        before = self.tool.ref(folder / "calibration-energy.json")
        self.tool.write(folder / "formal-boundary.json", {"t0": start})
        self.ref(folder / "requests.jsonl", {
            "requestID": "formal-request-000000", "success": True, "finishedAt": end})
        (folder / "zeus-power").mkdir()
        self.tool.write(folder / "zeus-power/state.json", {
            "status": "restored", "expected": {"GPU-1": 400000, "GPU-2": 400000}})
        self.ref(folder / "zeus-power/decisions.jsonl", {
            "watts": 220, "powerMilliwatts": {"GPU-1": 220000, "GPU-2": 220000}})
        measured = self.tool.evidence(folder)
        self.assertEqual(power.read_ref(measured)["energyJ"], 190)
        derived = power.read_ref(power.read_ref(measured)["energy"])
        self.assertEqual(derived["rawSource"], before)
        self.assertEqual(self.tool.ref(folder / "calibration-energy.json"), before)
        self.assertEqual(self.tool.evidence(folder), measured)

    @unittest.skipUnless(shutil.which("true"), "the program true stands in for the controller")
    def test_measurements_of_a_fractional_rate_keep_separate_files(self):
        config, plan = self.ref("pending.json", self.config), self.root / "plan.json"
        self.tool.write(plan, {"replicas": 2, "cells": [6.5], "watts": [250, 400], "runs": [
            {"qpsMax": 6.5, "watts": watts, "config": config,
             "output": str(self.root / f"qps-6.5-watts-{watts}")} for watts in (400, 250)]})
        measured = self.ref("measured.json", dict.fromkeys(
            ("replicas", "targetUID", "runtimeImage", "manifestSHA256", "workloadSHA256", "gpuClass",
             "engineTemplateSHA256", "protocolSHA256", "sloSHA256")))
        with patch.object(self.tool, "evidence", return_value=measured):
            self.tool.execute(plan, Path(shutil.which("true")))
        for watts in (250, 400):
            for suffix in (".input.json", ".cli-result.json", ".progress.jsonl"):
                self.assertTrue((self.root / f"qps-6.5-watts-{watts}{suffix}").is_file())

    def test_grant_covers_the_configured_timeouts(self):
        for preparation, expected in ((660, 1800), (2400, 3010)):
            self.config["protocol"]["preparationTimeout"] = preparation * 1_000_000_000
            self.assertAlmostEqual(power.instant(self.tool.grant_end(self.config)) - time.time(), expected, delta=5)

    def test_resume_never_reuses_failed_measurement(self):
        folder = self.root / "failed"
        folder.mkdir()
        plan = self.root / "plan.json"
        self.tool.write(plan, {"runs": [{"config": self.ref("pending.json", self.config),
                                       "output": str(folder)}], "replicas": 2})
        with patch.object(self.tool, "evidence", side_effect=ValueError("cleanup failed")), self.assertRaisesRegex(
                ValueError, "cleanup failed"):
            self.tool.execute(plan, Path("/unused/binary"), resume=True)

    def test_resume_says_what_to_do_with_an_interrupted_measurement(self):
        folder = self.root / "interrupted"
        folder.mkdir()
        plan = self.root / "plan.json"
        self.tool.write(plan, {"runs": [{"config": self.ref("pending.json", self.config),
                                       "output": str(folder)}], "replicas": 2})
        with self.assertRaisesRegex(ValueError, "interrupted is not finished; .* move it"):
            self.tool.execute(plan, Path("/unused/binary"), resume=True)


if __name__ == "__main__":
    unittest.main()
