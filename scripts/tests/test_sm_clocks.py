import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import energyops_sm_clocks as clocks
import energyops_zeus_power as power
from test_zeus_power import Device as PowerDevice, Guard
import test_zeus_calibration as calibration_tests
from test_zeus_calibration import load


class ClockDevice:
    def __init__(self, fail_second=False):
        self.writes, self.resets = [], []
        self.fail_second = fail_second
        self.mhz = 1200

    def supported(self, uuid):
        return [1200, 1410]

    def sample(self, uuid):
        return {"uuid": uuid, "smMHz": self.mhz, "memoryMHz": 1593,
                "applicationSMMHz": 1155, "applicationMemoryMHz": 1593,
                "powerLimitMilliwatts": 400000, "temperatureC": 50,
                "gpuUtilPercent": 99, "powerMilliwatts": 300000,
                "clockEventReasonsMask": 0}

    def lock(self, uuid, mhz):
        self.writes.append((uuid, mhz))
        if self.fail_second and len(self.writes) == 2:
            raise RuntimeError("ambiguous second write")

    def reset(self, uuid):
        self.resets.append(uuid)


class SMClockTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = {"mode": "locked", "mhz": 1200, "originalAutoConfirmed": True,
                       "restoreMode": "auto", "sampleSeconds": 5}
        self.device = ClockDevice()
        self.journal = self.root / "state.json"

    def state(self):
        return {"smClocks": clocks.prepare(self.config, ["GPU-1", "GPU-2"], self.device)}

    def test_original_unknown_and_unsupported_frequency_refuse_before_write(self):
        for field, value in (("originalAutoConfirmed", False), ("mhz", 1050), ("sampleSeconds", 2)):
            config = {**self.config, field: value}
            with self.assertRaises(ValueError):
                clocks.prepare(config, ["GPU-1"], self.device)
        self.assertEqual(self.device.writes, [])

    def test_partial_write_intent_recovers_both_uuids_and_never_non_target(self):
        state = self.state()
        self.device.fail_second = True
        with self.assertRaises(RuntimeError):
            clocks.arm(state, Guard(), self.journal, power.atomic, self.device)
        persisted = json.loads(self.journal.read_bytes())
        self.assertEqual(persisted["smClocks"]["writeIntents"], ["GPU-1", "GPU-2"])
        clocks.restore(persisted, Guard(), self.journal, power.atomic, self.device)
        self.assertEqual(self.device.resets, ["GPU-1", "GPU-2"])
        self.assertTrue(persisted["smClocks"]["restored"])

    def test_identity_change_refuses_lock_and_reset(self):
        class Foreign(Guard):
            def granted(self):
                raise ValueError("foreign")
            def ownership(self):
                raise ValueError("foreign")
        state = self.state()
        with self.assertRaises(ValueError):
            clocks.arm(state, Foreign(), self.journal, power.atomic, self.device)
        self.assertEqual(self.device.writes, [])
        state["smClocks"]["writeIntents"] = ["GPU-1"]
        with self.assertRaises(ValueError):
            clocks.restore(state, Foreign(), self.journal, power.atomic, self.device)
        self.assertEqual(self.device.resets, [])

    def test_auto_mode_does_not_set_or_reset_clocks(self):
        self.config.update(mode="auto", mhz=0)
        state = self.state()
        clocks.arm(state, Guard(), self.journal, power.atomic, self.device)
        clocks.restore(state, Guard(), self.journal, power.atomic, self.device)
        self.assertEqual(self.device.writes, [])
        self.assertEqual(self.device.resets, [])

    def test_readback_exceeding_lock_is_retained_and_rejected(self):
        state = self.state()
        clocks.arm(state, Guard(), self.journal, power.atomic, self.device)
        self.device.mhz = 1410
        with self.assertRaises(ValueError):
            clocks.sample(state, self.root, 80, self.device, now=100)
        self.assertEqual(len((self.root / "sm-clocks.jsonl").read_text().splitlines()), 1)

    def test_temperature_limit_is_the_one_of_the_protocol(self):
        state = self.state()
        clocks.sample(state, self.root, 51, self.device, now=100)
        with self.assertRaisesRegex(ValueError, "temperature"):
            clocks.sample(state, self.root, 50, self.device, now=105)

    def test_calibration_session_recovers_frequency_on_close(self):
        fixture = calibration_tests.CalibrationTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        config = copy.deepcopy(fixture.config)
        config["zeusCalibration"].update(powerWatts=400, smClocks=self.config)
        with patch.object(clocks, "Device", return_value=self.device):
            session = power.CalibrationSession(config, [{"uuid": "GPU-1"}, {"uuid": "GPU-2"}],
                                               Guard(), self.root / "power",
                                               device=PowerDevice(), spawn=False)
            session.step({"runID": "cal", "targetUID": "target", "at": 100,
                          "valid": True, "qps": 16}, now=100)
            session.close()
        self.assertEqual(self.device.writes, [("GPU-1", 1200), ("GPU-2", 1200)])
        self.assertEqual(self.device.resets, ["GPU-1", "GPU-2"])
        self.assertEqual(session.state["status"], "restored")

    def test_frequency_plan_pairs_unicode_prompts_without_splitting_json(self):
        fixture = calibration_tests.CalibrationTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        dataset = fixture.root / "dataset.jsonl"
        dataset.write_text(json.dumps({"sourceID": "s", "prompt": "hello\u2028world", "inputTokens": 2},
                                     ensure_ascii=False) + "\n")
        manifest = fixture.ref("manifest.json", {
            "dataset": {"file": dataset.name, "sha256": fixture.tool.ref(dataset)["sha256"]},
            "inference": {"maxTokens": 16}})
        config = copy.deepcopy(fixture.config)
        config.update(manifest=manifest, allowQuestionReuse=True, protocol={}, dynamic={})
        config["request"]["workloadDigest"] = "sha256:" + "a" * 64
        config["formalTrace"] = fixture.evaluation
        tool = load("energyops-calibrate-frequency")
        tool.prepare(config, self.root / "plan", 2, [16, 28, 40], [0, 1200], 180, 11, True, 400)
        plan = json.loads((self.root / "plan/plan.json").read_bytes())
        self.assertEqual([(r["qps"], r["mhz"]) for r in plan["runs"]],
                         [(16, 0), (16, 1200), (28, 0), (28, 1200), (40, 0), (40, 1200)])
        for index in (0, 2, 4):
            auto, locked = [power.read_ref(r["config"]) for r in plan["runs"][index:index + 2]]
            self.assertEqual(auto["formalTrace"], locked["formalTrace"])
            self.assertFalse(auto["executionEnabled"])
            self.assertEqual(auto["zeusCalibration"]["powerWatts"], 400)
            self.assertEqual(locked["zeusCalibration"]["smClocks"]["mhz"], 1200)
        with self.assertRaisesRegex(ValueError, "belongs to the evaluation"):
            tool.prepare({**config, "seed": 12}, self.root / "same", 2, [16, 28], [0, 1200], 180, 11, True, 400)

    def test_token_boundary_rejects_undrained_engine(self):
        module = load("energyops-fixed-load")
        driver = module.Driver()
        driver.cfg, driver.formal_uids = {}, {"pod"}
        reading = {"podUID": "pod", "running": 1, "waiting": 0, "outputTokens": 100}
        with patch.object(module, "observe_meter_snapshot", return_value={"readings": [reading]}):
            with self.assertRaises(RuntimeError):
                driver.calibration_token_counters()
            reading["running"] = 0
            self.assertEqual(driver.calibration_token_counters(), {"pod": 100})

    def test_short_frequency_plan_reserves_verification_and_cleanup(self):
        fixture = calibration_tests.CalibrationTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        dataset = fixture.root / "dataset.jsonl"
        dataset.write_text(json.dumps({"sourceID": "s", "prompt": "hello", "inputTokens": 1}) + "\n")
        manifest = fixture.ref("manifest.json", {
            "dataset": {"file": dataset.name, "sha256": fixture.tool.ref(dataset)["sha256"]},
            "inference": {"maxTokens": 16}})
        config = copy.deepcopy(fixture.config)
        config.update(manifest=manifest, allowQuestionReuse=True, protocol={}, dynamic={}, slo={})
        config["request"]["workloadDigest"] = "sha256:" + "a" * 64
        config["formalTrace"] = fixture.evaluation
        tool = load("energyops-calibrate-frequency")
        with self.assertRaises(ValueError):
            tool.prepare(config, self.root / "ordinary", 1, [8], [0, 810], 40, 11, True, 300)
        tool.prepare(config, self.root / "short", 1, [8], [0, 810], 40, 11, True, 300, 120)
        plan = json.loads((self.root / "short/plan.json").read_bytes())
        prepared = power.read_ref(plan["runs"][1]["config"])
        self.assertEqual(prepared["request"]["taskSeconds"], 40)
        self.assertEqual(prepared["zeusCalibration"]["shortRunBudgetSeconds"], 120)
        self.assertEqual(prepared["zeusCalibration"]["referenceWatts"], 300)
        self.assertEqual(prepared["protocol"]["steadyWindow"], 10_000_000_000)
        self.assertEqual(prepared["protocol"]["drain"], 10_000_000_000)
        self.assertEqual(prepared["zeusCalibration"]["smClocks"]["mhz"], 810)
        power.calibration_profile(prepared)
        for field in ("preparationTimeout", "resultTimeout"):
            invalid = copy.deepcopy(prepared)
            invalid["protocol"][field] = 100_000_000_000
            with self.assertRaises(ValueError):
                power.calibration_profile(invalid)
        for field, value in (("shortRunBudgetSeconds", 110), ("smClocks", None),
                             ("recoveryProbe", True)):
            invalid = copy.deepcopy(prepared)
            invalid["zeusCalibration"][field] = value
            with self.assertRaises(ValueError):
                power.calibration_profile(invalid)
        invalid = copy.deepcopy(prepared)
        invalid["zeusCalibration"].pop("shortRunBudgetSeconds")
        with self.assertRaises(ValueError):
            power.calibration_profile(invalid)

    def test_first_measurement_of_a_deployment_creates_the_lock_before_reading_it(self):
        tool = load("energyops-calibrate-frequency")
        calls = []
        class Client:
            def __init__(self, config):
                pass
            def get(self, kind, *args):
                calls.append(kind)
                return {"spec": {"holderIdentity": "another run", "replicas": 1}}
            def guard(self, deployment, require_ready):
                pass
            def ensure_lease(self):
                calls.append("ensure lease")
        config = self.root / "run.json"
        config.write_text(json.dumps({"leaseName": "lease", "request": {"target": {"name": "model"}}}))
        plan = self.root / "plan.json"
        plan.write_text(json.dumps({
            "version": "energyops-sm-frequency-screening-plan-v1", "originalAutoConfirmed": True,
            "runs": [{"config": load("energyops-calibrate-zeus").ref(config), "output": str(self.root / "run")}]}))
        with patch.object(tool, "Kubernetes", Client), self.assertRaisesRegex(ValueError, "Lease is busy"):
            tool.execute(plan, Path("/unused/binary"))
        self.assertEqual(calls, ["deployment", "ensure lease", "lease"])

    def test_replica_restoration_keeps_transition_budget_then_checks_original_ready(self):
        for start, destination in ((2, 1), (1, 2)):
            with self.subTest(start=start, destination=destination):
                self.check_replica_transition(start, destination)

    def check_replica_transition(self, start, destination):
        tool = load("energyops-calibrate-frequency")
        before = {"metadata": {"uid": "target", "resourceVersion": "1"},
                  "spec": {"replicas": destination}}
        live = copy.deepcopy(before)
        live["spec"]["replicas"] = start
        lease = {"metadata": {"resourceVersion": "1"}, "spec": {"holderIdentity": ""}}
        checks = []
        class Client:
            def __init__(self, config):
                self.config = config
            def get(self, kind, *args):
                return copy.deepcopy(lease if kind == "lease" else live)
            def guard(self, deployment, require_ready):
                checks.append((self.config["request"]["initialReplicas"], require_ready))
                if self.config["request"]["initialReplicas"] < deployment["spec"]["replicas"]:
                    raise ValueError("fixed GPU budget exceeded")
            def ready(self, deployment):
                return deployment["spec"]["replicas"] == self.config["request"]["initialReplicas"]
            def patch(self, kind, name, operations):
                if kind == "deployment":
                    live["spec"]["replicas"] = operations[-1]["value"]
                else:
                    for operation in operations:
                        if operation["op"] == "add":
                            lease["spec"][operation["path"].split("/")[-1]] = operation["value"]
        config = {"request": {"initialReplicas": start, "target": {"name": "target"}},
                  "leaseName": "lease"}
        output = self.root / f"restore-{start}-{destination}"
        with patch.object(tool, "Kubernetes", Client):
            tool.restore_replicas(config, before, output)
        self.assertEqual(live["spec"], before["spec"])
        self.assertEqual(lease["spec"]["holderIdentity"], "")
        self.assertIn((2, False), checks)
        self.assertEqual(checks[-1], (destination, True))
        self.assertTrue(json.loads((output / "replica-restoration.json").read_bytes())[
            "originalSpecRestored"])


if __name__ == "__main__":
    unittest.main()
