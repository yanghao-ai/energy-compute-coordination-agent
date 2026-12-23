import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, (Path(__file__).resolve().parents[1] / (filename)))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


report = load("p_analysis_report", "energyops-compare-groups.py")
runner = load("p_analysis_exporter", "energyops-export-fixed-load.py")


def at(seconds):
    return f"2026-11-11T00:00:{seconds:02d}Z"


class PAnalysisExportTests(unittest.TestCase):
    def setUp(self):
        self.cfg = {
            "group": "P", "comparisonID": "round-test",
            "request": {"runID": "p-test", "initialReplicas": 4, "qps": 15, "taskSeconds": 180},
            "protocol": {"maxSourceAge": 10_000_000_000, "maxReadSkew": 1_000_000_000},
            "slo": None,
        }
        self.summary = {
            "group": "P", "comparisonID": "round-test", "t0": at(1),
            "gpuUUIDs": ["GPU-target", "GPU-unallocated"],
            "windowStartedAt": at(0), "windowEndedAt": at(5),
            "energyScope": report.RESIDENT_SCOPE, "energyValid": True,
            "energyLowerJ": 20, "energyUpperJ": 20, "energyJ": 20,
            "chainPass": True, "cleanupComplete": True,
        }
        self.samples = [{
            "startedAt": at(i * 2), "at": at(i * 2 + 1),
            "energyJ": {"GPU-target": 100 + i * 10, "GPU-unallocated": i * 1000},
            "gpuAllocationsBefore": {"GPU-target": "pod-a"},
            "gpuAllocationsAfter": {"GPU-target": "pod-a"},
            "quality": {"expected": 0}, "pods": [],
        } for i in range(3)]

    def test_energy_trend_matches_summary_and_excludes_unallocated_gpus(self):
        result = report.fixed_load_analysis(self.summary, self.cfg, self.samples)
        energy = result["energySeries"]
        self.assertEqual(energy["status"], "available")
        self.assertEqual([p["energyJ"] for p in energy["points"]], [0, 10, 20])
        self.assertEqual(energy["points"][-1]["averageWatts"], 5)
        self.assertIsNone(result["serviceSeries"][0]["quality"])

    def test_independent_power_group_export_retains_watts_policy(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder)
            cfg, summary = copy.deepcopy(self.cfg), copy.deepcopy(self.summary)
            cfg["group"] = summary["group"] = "W"
            cfg["nativePower"] = {"threshold": 250, "metricName": "DCGM_FI_DEV_POWER_USAGE"}
            (path / "input.json").write_text(json.dumps(cfg))
            (path / "summary.json").write_text(json.dumps(summary))
            view = report.fixed_load_group_visualization(path / "summary.json")
            self.assertEqual(view["group"], "W")
            self.assertEqual(view["powerPolicy"], cfg["nativePower"])
            bundle = report.fixed_load_visualization([path / "summary.json"], expected_groups=["W"])
            self.assertTrue(bundle["completeGroupSet"])
            self.assertEqual(bundle["schemaVersion"], "fixed-load-visualization-v2")

    def test_release_padding_retains_conditional_bounds(self):
        self.samples[-1]["gpuAllocationsBefore"] = {}
        self.samples[-1]["gpuAllocationsAfter"] = {}
        self.summary.update(energyLowerJ=0, energyUpperJ=20, energyJ=10)
        energy = report.fixed_load_analysis(self.summary, self.cfg, self.samples)["energySeries"]
        self.assertEqual(energy["status"], "available")
        self.assertEqual(energy["points"][-1]["energyJ"], 10)

    def test_bad_or_missing_counter_evidence_never_fabricates_curve(self):
        cases = []
        reset = copy.deepcopy(self.samples)
        reset[1]["energyJ"]["GPU-target"] = 0
        cases.append(reset)
        missing = copy.deepcopy(self.samples)
        del missing[1]["energyJ"]["GPU-target"]
        cases.append(missing)
        cases.append(self.samples[:-1])
        mismatch = copy.deepcopy(self.samples)
        mismatch[-1]["energyJ"]["GPU-target"] += 1
        cases.append(mismatch)
        for samples in cases:
            with self.subTest(samples=samples):
                energy = report.fixed_load_analysis(self.summary, self.cfg, samples)["energySeries"]
                self.assertEqual((energy["status"], energy["points"]), ("unavailable", []))

    def test_invalid_energy_does_not_hide_service_metrics(self):
        self.summary["energyValid"] = False
        self.samples[1]["quality"] = {"expected": 3, "successRate": 0.5}
        self.samples[1]["pods"] = [{"running": 2, "waiting": 1}]
        result = report.fixed_load_analysis(self.summary, self.cfg, self.samples)
        self.assertEqual(result["energySeries"]["points"], [])
        self.assertEqual(result["serviceSeries"][1]["quality"]["successRate"], 0.5)
        self.assertEqual(result["serviceSeries"][1]["waiting"], 1)

    def test_single_p_export_and_round_updates_leave_summary_untouched(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            p = root / "P"
            p.mkdir()
            raw = json.dumps(self.summary)
            (p / "summary.json").write_text(raw)
            (p / "input.json").write_text(json.dumps(self.cfg))
            bundle = runner.export_round_results(report, root)
            self.assertFalse(bundle["visualization"]["completeGroupSet"])
            self.assertEqual(bundle["visualization"]["groups"][0]["group"], "P")
            self.assertIsNone(bundle["comparison"])
            self.assertTrue((root / "result.json").is_file())
            f = root / "F"
            f.mkdir()
            cfg, summary = copy.deepcopy(self.cfg), copy.deepcopy(self.summary)
            cfg["group"] = summary["group"] = "F"
            cfg["request"]["runID"] = "f-test"
            (f / "summary.json").write_text(json.dumps(summary))
            (f / "input.json").write_text(json.dumps(cfg))
            updated = runner.export_round_results(report, root)
            self.assertEqual([g["group"] for g in updated["visualization"]["groups"]], ["P", "F"])
            self.assertEqual((p / "summary.json").read_text(), raw)
            self.assertEqual(list(root.glob("*.staging-*")), [])

    def test_deployment_identity_comes_only_from_complete_run_target(self):
        target = {"clusterID": "cluster-a", "namespace": "models", "name": "model-a", "uid": "uid-a"}
        self.cfg["request"]["target"] = target
        self.cfg["servedModel"] = "served-a"
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "summary.json").write_text(json.dumps(self.summary))
            (root / "input.json").write_text(json.dumps(self.cfg))
            view = report.fixed_load_group_visualization(root / "summary.json")
            self.assertEqual(view["deployment"], {**target, "servedModel": "served-a"})
            del self.cfg["request"]["target"]["uid"]
            (root / "input.json").write_text(json.dumps(self.cfg))
            self.assertNotIn("deployment", report.fixed_load_group_visualization(root / "summary.json"))

    def test_new_round_export_uses_backend_comparison_and_refuses_stale_evidence(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            paths = []
            for group in ("P", "F"):
                path = root / group
                path.mkdir()
                cfg, summary = copy.deepcopy(self.cfg), copy.deepcopy(self.summary)
                cfg["group"] = summary["group"] = group
                cfg["request"]["runID"] = group
                (path / "summary.json").write_text(json.dumps(summary))
                (path / "input.json").write_text(json.dumps(cfg))
                paths.append(path / "summary.json")
            (root / "round.json").write_text('{"sourcePolicy":"fixed-load-execution-sources-v1"}')
            comparison = {"measurementGatesPass": False, "requestGatesPass": True, "marker": "backend"}
            (root / "comparison.json").write_text(json.dumps(comparison))
            (root / "comparison-status.json").write_text(json.dumps({
                "comparisonSHA256": runner.digest(root / "comparison.json"),
                "summarySHA256": {str(p.relative_to(root)): runner.digest(p) for p in paths}}))
            with patch("energyops_fixed_load_visualization.fixed_load_comparison_result",
                       side_effect=AssertionError("presentation must not decide comparison")):
                bundle = runner.export_round_results(runner.report, root)
            self.assertEqual(bundle["comparison"]["marker"], "backend")
            self.assertFalse(bundle["comparison"]["measurementGatesPass"])
            self.assertFalse("visualizationFile" in comparison)
            before = (root / "result.json").read_bytes()
            paths[0].write_text(json.dumps({**self.summary, "energyJ": 999}))
            with self.assertRaisesRegex(ValueError, "not bound"):
                runner.export_round_results(runner.report, root)
            self.assertEqual((root / "result.json").read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
