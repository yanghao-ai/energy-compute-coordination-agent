import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import hashlib
import json
import os
from pathlib import Path
import subprocess
import unittest

import energyops_controller_profile as bridge
import test_energyops_capacity_search as search_tests
from energyops_bench import workload


class ControllerProfileTests(unittest.TestCase):
    def setUp(self):
        self.fixture = search_tests.CapacityRunnerTests()
        self.fixture.setUp()
        self.fixture.config["capacitySearch"]["maxQPS"] = 8
        self.root = self.fixture.root

    def tearDown(self):
        self.fixture.tearDown()

    def export(self):
        self.fixture.scaled_run({1: 2.6, 2: 5.1})
        path = self.root / "controller-export.json"
        bridge.export_profile(self.root / "scaled-run", path)
        return path, json.loads(path.read_bytes())

    def test_export_preserves_repeat_accounting_and_does_not_infer_replicas_from_gpus(self):
        path, profile = self.export()
        self.assertEqual(profile["residentReplicas"], 2)
        self.assertEqual(profile["gpuUUIDs"], ["GPU-one"])
        self.assertEqual(profile["capacityReferences"], {"1": 2.5, "2": 5.0})
        for cell in profile["cells"]:
            self.assertEqual(len(cell["repeats"]), 2)
            if cell["status"] == "pass":
                window = cell["windows"][0]
                self.assertEqual(window["seconds"], 180)
                self.assertEqual(window["accountingSeconds"], 360)
                self.assertEqual(window["energy"]["averageWatts"], 10)
                self.assertEqual(window["outputTokens"], sum(r["outputTokens"] for r in cell["repeats"]))
            else:
                self.assertNotIn("windows", cell)
                self.assertTrue(cell["invalidReasons"])
        with self.assertRaises(FileExistsError):
            bridge.export_profile(self.root / "scaled-run", path)

    def test_unconfirmed_layout_is_retained_but_not_an_admission_reference(self):
        self.fixture.scaled_run({1: 2.6, 2: 100})
        path = self.root / "controller-export.json"
        bridge.export_profile(self.root / "scaled-run", path)
        profile = json.loads(path.read_bytes())
        self.assertEqual(profile["capacityReferences"], {"1": 2.5})
        self.assertTrue(any(c["activeReplicas"] == 2 for c in profile["cells"]))

    def test_layout_gpu_scope_preserves_individual_accounting_and_inventory_union(self):
        for layout in self.fixture.config["layouts"]:
            layout["energyScope"] = "layout-gpus"
            layout["gpuUUIDs"] = ["GPU-one", "GPU-two"][:layout["replicas"]]
        path, profile = self.export()
        self.assertEqual(profile["version"], "energyops-fixed-load-reference-v3")
        self.assertEqual(profile["scope"], "layout-gpus")
        self.assertEqual(profile["gpuUUIDs"], ["GPU-one", "GPU-two"])
        for layout in profile["benchmark"]["layouts"]:
            self.assertEqual(len(layout["gpuUUIDs"]), layout["replicas"])
        for cell in profile["cells"]:
            if cell["status"] == "pass":
                self.assertEqual(cell["windows"][0]["energy"]["averageWatts"], 10 * cell["activeReplicas"])
        if os.environ.get("ENERGYOPS_TEST_BINARY"):
            result = subprocess.run(
                [os.environ["ENERGYOPS_TEST_BINARY"], "fixed-load-profile-import",
                 "-input", str(path), "-sha256", hashlib.sha256(path.read_bytes()).hexdigest(),
                 "-output", str(self.root / "layout-controller.json")],
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)

    def test_inconclusive_bracket_keeps_confirmed_lower_without_promoting_mixed_point(self):
        self.fixture.scaled_run({1: 2.6, 2: 4.6}, outcomes={(2, 5): ["pass", "rejected"]})
        path = self.root / "controller-export.json"
        bridge.export_profile(self.root / "scaled-run", path)
        profile = json.loads(path.read_bytes())
        self.assertEqual(profile["capacityReferences"], {"1": 2.5, "2": 3.0})
        bracket = next(b for b in profile["benchmark"]["brackets"] if b["replicas"] == 2)
        self.assertEqual(bracket["status"], "inconclusive")
        self.assertEqual(bracket["lowerQps"], 3)
        mixed = next(c for c in profile["cells"] if c["qps"] == 5 and c["activeReplicas"] == 2)
        self.assertFalse(mixed["measurementValid"])
        self.assertNotIn("windows", mixed)
        if os.environ.get("ENERGYOPS_TEST_BINARY"):
            binary = os.environ["ENERGYOPS_TEST_BINARY"]
            sealed = self.root / "conservative-controller.json"
            result = subprocess.run(
                [binary, "fixed-load-profile-import", "-input", str(path),
                 "-sha256", hashlib.sha256(path.read_bytes()).hexdigest(), "-output", str(sealed)],
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            result = subprocess.run(
                [binary, "fixed-load-admit", "-profile", str(sealed),
                 "-sha256", hashlib.sha256(sealed.read_bytes()).hexdigest(), "-qps", "3", "-replicas", "1"],
                capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)["targetReplicas"], 2)

    def test_resealed_summary_cannot_replace_raw_replay(self):
        self.fixture.scaled_run({1: 2.6, 2: 5.1})
        path = self.root / "scaled-run/energy-profile.json"
        document = json.loads(path.read_bytes())
        document["layouts"][0]["points"][0]["joulesPerOutputToken"] += 1
        path.write_bytes(workload.json_bytes(document))
        sums_path = self.root / "scaled-run/checksums.json"
        sums = json.loads(sums_path.read_bytes())
        sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "contradicts raw"):
            bridge.export_profile(self.root / "scaled-run", self.root / "controller-export.json")

    def test_matrix_low_load_points_are_exported_with_original_repeat_provenance(self):
        self.fixture.enable_matrix([1.5])
        self.fixture.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True)
        path, profile = self.export()
        low = next(c for c in profile["cells"] if c["qps"] == 1.5 and c["activeReplicas"] == 2)
        self.assertTrue(low["measurementValid"])
        self.assertTrue(all("-m" in r["id"] for r in low["repeats"]))
        adjacent = next(c for c in profile["cells"] if c["qps"] == 2.75 and c["activeReplicas"] == 2)
        self.assertTrue(all("-a" in r["id"] for r in adjacent["repeats"]))
        if os.environ.get("ENERGYOPS_TEST_BINARY"):
            result = subprocess.run(
                [os.environ["ENERGYOPS_TEST_BINARY"], "fixed-load-profile-import",
                 "-input", str(path), "-sha256", hashlib.sha256(path.read_bytes()).hexdigest(),
                 "-output", str(self.root / "matrix-controller.json")],
                capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, 0, result.stderr)

    @unittest.skipUnless(os.environ.get("ENERGYOPS_TEST_BINARY"), "set ENERGYOPS_TEST_BINARY to a v2-capable CLI")
    def test_export_import_load_and_admission_chain(self):
        self.fixture.enable_matrix([2.5])
        path, export = self.export()
        binary = os.environ["ENERGYOPS_TEST_BINARY"]
        sealed = self.root / "controller-profile.json"

        def command(*args, returncode=0):
            result = subprocess.run([binary, *args], capture_output=True, text=True, check=False)
            self.assertEqual(result.returncode, returncode, result.stderr)
            return json.loads(result.stdout)

        command("fixed-load-profile-import", "-input", str(path),
                "-sha256", hashlib.sha256(path.read_bytes()).hexdigest(), "-output", str(sealed))
        reference = ("-profile", str(sealed), "-sha256", hashlib.sha256(sealed.read_bytes()).hexdigest())
        profile = command("fixed-load-profile", *reference)
        self.assertTrue(profile["digest"])
        self.assertFalse(profile["eligibleForAutomaticScaling"])
        for qps, replicas, target in ((2.5, 2, 2), (2.5, 1, 1), (4, 1, 2)):
            admitted = command("fixed-load-admit", *reference, "-qps", str(qps), "-replicas", str(replicas))
            self.assertEqual((admitted["outcome"], admitted["targetReplicas"]), ("admit", target))
            self.assertEqual(admitted["profileDigest"], profile["digest"])
        refused = command("fixed-load-admit", *reference, "-qps", "6", "-replicas", "2", returncode=1)
        self.assertEqual((refused["outcome"], refused["reason"]),
                         ("refuse", "load-exceeds-max-replica-capacity"))

    @unittest.skipUnless(os.environ.get("ENERGYOPS_TEST_BINARY"), "set ENERGYOPS_TEST_BINARY to a v2-capable CLI")
    def test_import_rejects_foreign_identity_and_changed_source(self):
        path, profile = self.export()
        binary = os.environ["ENERGYOPS_TEST_BINARY"]

        def rejected(input_path, message):
            output = self.root / "must-not-be-created.json"
            result = subprocess.run(
                [binary, "fixed-load-profile-import", "-input", str(input_path),
                 "-sha256", hashlib.sha256(input_path.read_bytes()).hexdigest(), "-output", str(output)],
                capture_output=True, text=True, check=False)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(message, result.stderr)
            self.assertFalse(output.exists())

        profile["benchmark"]["identity"]["model"]["name"] = "another-model"
        foreign = self.root / "foreign-export.json"
        foreign.write_bytes(workload.json_bytes(profile))
        rejected(foreign, "identity differs")
        raw_source = Path(profile["cells"][0]["repeats"][0]["source"]["id"])
        raw_source.write_bytes(raw_source.read_bytes() + b"\n")
        rejected(path, "SHA256 mismatch")


if __name__ == "__main__":
    unittest.main()
