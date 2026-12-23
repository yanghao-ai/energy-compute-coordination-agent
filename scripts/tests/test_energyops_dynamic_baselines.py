import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import unittest
from unittest.mock import patch

import energyops_dynamic_baselines as baselines
from energyops_fixed_load_comparison import compare_fixed_load
import test_energyops_project as fixtures


class DynamicBaselineTests(unittest.TestCase):
    def setUp(self):
        fixture = fixtures.PartialComparisonTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.paths, self.root = fixture.paths, fixture.root
        self.base = baselines.load(self.paths["P"].parent / "input.json")
        self.base.update(dynamic={"arrivalMode": "hybrid"}, driver=str(self.root / "scripts/driver.py"),
                         nativeKeda={"serverAddress": "http://metrics.test.svc:9090", "threshold": 1})
        self.write(self.paths["P"].parent / "input.json", self.base)
        self.write(self.root / "P.sources.json", {"sourceRevision": "old", "executionSHA256": {}})
        kv = self.root / "kv.json"
        self.policy = {"threshold": 0.7, "sourceContract": "prometheus-kv-cache-v1",
                       "serverAddress": "http://metrics.test.svc:9090",
                       "metricName": "vllm:kv_cache_usage_perc", "windowSeconds": 30, "scrapeSeconds": 5}
        self.write(kv, {"nativeKV": self.policy})
        for target, result in (
                ("measurement_compatibility", {"pass": True}),
                ("energyops_runtime.source_hashes", {"source": "sealed"}),
                ("subprocess.check_output", "revision\n")):
            stub = patch("energyops_dynamic_baselines." + target, return_value=result)
            stub.start()
            self.addCleanup(stub.stop)
        self.extension = baselines.seal(
            self.root, self.root / "binary", self.paths["P"].parent, kv)
        for group in ("F", "K", "V"):
            if group == "V":
                folder = self.root / group
                folder.mkdir()
                for source in self.paths["K"].parent.iterdir():
                    (folder / source.name).write_bytes(source.read_bytes())
                self.paths[group] = folder / "summary.json"
                summary = baselines.load(self.paths[group])
                summary["group"] = group
                self.write(self.paths[group], summary)
            cfg = baselines.baseline_config(self.extension, group)
            self.write(self.paths[group].parent / "input.json", cfg)
            summary = baselines.load(self.paths[group])
            summary["comparisonDigest"] = "replay-" + group
            self.write(self.paths[group], summary)

    @staticmethod
    def write(path, value):
        Path(path).write_text(json.dumps(value))

    def test_explicit_extension_reuses_measurement_gates_and_preserves_legacy_strictness(self):
        with self.assertRaises(ValueError):
            compare_fixed_load(self.paths.values())
        result = compare_fixed_load(self.paths.values(), dynamic_extension=self.extension)
        self.assertTrue(result["dynamicCompatibilityPass"])
        self.assertTrue(result["measurementGatesPass"])
        self.assertTrue(result["requestGatesPass"])
        self.assertTrue(result["extensionComplete"])
        self.assertEqual(result["pVersusBaselines"]["F"]["energyReductionPercent"], 50)
        summary = baselines.load(self.paths["K"])
        summary["cleanupComplete"] = False
        self.write(self.paths["K"], summary)
        result = compare_fixed_load(self.paths.values(), dynamic_extension=self.extension)
        self.assertFalse(result["measurementGatesPass"])
        self.assertIsNone(result["pVersusBaselines"]["K"]["energyReductionPercent"])
        self.assertEqual(result["pVersusBaselines"]["F"]["energyReductionPercent"], 50)

    def test_sealed_p_evidence_cannot_be_replaced_or_modified(self):
        for name in ("summary.json", "input.json", "formal-trace-index.jsonl", "requests.jsonl"):
            with self.subTest(name=name):
                path = self.paths["P"].parent / name
                original = path.read_bytes()
                path.write_bytes(original + b" ")
                with self.assertRaisesRegex(ValueError, "evidence changed"):
                    baselines.validate_extension(self.extension, self.paths.values())
                path.write_bytes(original)

    def test_only_runtime_grants_and_explicit_v_policy_may_differ(self):
        for group, key, value in (
                ("F", "dynamic", {"arrivalMode": "poisson"}),
                ("F", "nativeKeda", {"threshold": 2}),
                ("K", "protocol", {"measurement": 1}),
                ("F", "formalTrace", {"id": "other", "sha256": "other"}),
                ("V", "nativeKV", {**self.policy, "threshold": 0.71}),
                ("K", "nativeKV", self.policy),
                ("F", "nativeGPU", {"threshold": 70})):
            with self.subTest(group=group, key=key):
                path = self.paths[group].parent / "input.json"
                original = baselines.load(path)
                self.write(path, {**original, key: value})
                with self.assertRaises(ValueError):
                    baselines.validate_extension(self.extension, self.paths.values())
                self.write(path, original)
        with self.assertRaises(ValueError):
            baselines.baseline_config(self.extension, "P")

    def test_body_times_counts_hardware_and_source_changes_remain_disqualifying(self):
        for key, value in (("formalTraceID", "different"), ("formalRequests", 2),
                           ("gpuUUIDs", ["GPU-other"]), ("templateDigest", "different")):
            with self.subTest(key=key):
                path = self.paths["F"]
                original = baselines.load(path)
                self.write(path, {**original, key: value})
                with self.assertRaises(ValueError):
                    compare_fixed_load(self.paths.values(), dynamic_extension=self.extension)
                self.write(path, original)
        trace = self.paths["F"].parent / "formal-trace-index.jsonl"
        original = trace.read_bytes()
        trace.write_text('{"requestID":"formal-one","atSeconds":2}\n')
        with self.assertRaisesRegex(ValueError, "indexes"):
            compare_fixed_load(self.paths.values(), dynamic_extension=self.extension)
        trace.write_bytes(original)
        with patch.object(baselines.energyops_runtime, "source_hashes", return_value={"source": "changed"}):
            with self.assertRaisesRegex(ValueError, "execution sources"):
                baselines.validate_extension(self.extension)
        altered = copy.deepcopy(self.extension)
        altered["measurementCompatibility"]["pass"] = False
        with self.assertRaisesRegex(ValueError, "compatibility"):
            baselines.validate_extension(altered)

    def test_explicit_k_v_plan_never_prepares_or_starts_f(self):
        spec = importlib.util.spec_from_file_location(
            "dynamic_baseline_launcher_test", (Path(__file__).resolve().parents[1] / ("energyops-dynamic-baselines.py")))
        launcher = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(launcher)
        output = self.root / "kv-only"
        seen = []

        def config(extension, group, grant_seconds):
            seen.append((group, grant_seconds))
            return {"group": group}

        with patch("sys.argv", ["baselines", "--reference-run", str(self.root / "P"),
                                "--kv-config", str(self.root / "kv.json"),
                                "--output", str(output), "--groups", "K", "V",
                                "--grant-seconds", "3600"]), \
                patch.object(launcher, "seal", return_value=self.extension), \
                patch.object(launcher, "baseline_config", side_effect=config), \
                patch.object(launcher.subprocess, "run") as run, \
                contextlib.redirect_stdout(io.StringIO()):
            run.return_value.returncode = 0
            self.assertEqual(launcher.main(), 0)
        self.assertEqual(seen, [("K", 3600), ("V", 3600)])
        self.assertFalse((output / "F.input.json").exists())
        self.assertEqual(baselines.load(output / "execution-plan.json"),
                         {"groups": ["K", "V"], "sequential": True, "deferredGroups": ["F"]})


if __name__ == "__main__":
    unittest.main()
