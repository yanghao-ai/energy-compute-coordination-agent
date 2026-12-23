import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import argparse
import contextlib
import hashlib
import importlib.util
import json
import io
from pathlib import Path
import tempfile
import subprocess
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from unittest.mock import Mock

from energyops_dynamic_baselines import reference
import energyops_formal_trace as trace
import energyops_gpu_metrics as gpu
import energyops_fixed_load_comparison as comparison
import energyops_keda as keda


def load(filename):
    spec = importlib.util.spec_from_file_location(filename.replace("-", "_"), (Path(__file__).resolve().parents[1] / (filename)))
    value = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(value)
    return value


class GPUQualityTests(unittest.TestCase):
    def test_hold_waits_for_new_pod_scrapes_before_creating_a_writer(self):
        native = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
        native.cfg = {"protocol": {"readyTimeout": 240e9, "warmupTimeout": 1e9}}
        native.scope = Mock()
        native.check_gpu_source = Mock(side_effect=[
            ValueError("incomplete target GPU utilization; never replace missing values with zero"),
            {"sumPercent": 0}])
        with (patch.object(keda.FixedLoadKeda, "hold", return_value={"ready": True}) as parent,
              patch.object(keda.time, "sleep")):
            self.assertTrue(native.hold()["ready"])
        self.assertEqual(native.scope.call_count, 2)
        parent.assert_called_once()

    def test_hold_reports_a_missing_metric_before_the_controller_gives_up(self):
        native = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
        native.cfg = {"protocol": {"readyTimeout": 240e9, "warmupTimeout": 180e9}}
        native.scope = Mock()
        native.check_gpu_source = Mock(side_effect=ValueError("incomplete target power window"))
        now = [0.0]
        with (patch.object(keda.time, "monotonic", side_effect=lambda: now[0]),
              patch.object(keda.time, "sleep", side_effect=lambda seconds: now.append(now.pop() + seconds)),
              self.assertRaisesRegex(ValueError, "incomplete target power")):
            native.hold()
        self.assertLessEqual(now[0], 180)

    def test_hold_does_not_retry_invalid_metrics_or_an_expired_lease(self):
        for error, lease_error in ((ValueError("foreign GPU"), None),
                                   (ValueError("incomplete target GPU utilization"), RuntimeError("lease expired"))):
            with self.subTest(error=error, lease_error=lease_error):
                native = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
                native.cfg = {"protocol": {"readyTimeout": 240e9, "warmupTimeout": 1e9}}
                native.scope = Mock(side_effect=[None, lease_error] if lease_error else None)
                native.check_gpu_source = Mock(side_effect=error)
                with (patch.object(keda.FixedLoadKeda, "hold") as parent,
                      patch.object(keda.time, "sleep")):
                    with self.assertRaises((ValueError, RuntimeError)):
                        native.hold()
                parent.assert_not_called()

    def setUp(self):
        self.samples, self.timestamps = [], []
        self.assignments = [{"pod": "model-a", "uid": "uid-a", "uuid": "GPU-a"},
                            {"pod": "model-b", "uid": "uid-b", "uuid": "GPU-b"}]
        for i, row in enumerate(self.assignments):
            labels = {"namespace": "test", "pod": row["pod"], "UUID": row["uuid"],
                      "container": "vllm", "instance": "exporter"}
            self.samples.append({"metric": {**labels, "__name__": "DCGM_FI_DEV_GPU_UTIL"},
                                 "value": [1000, str(20 + i * 10)]})
            self.timestamps.append({"metric": labels, "value": [1000, "999"]})

    def validate(self):
        return gpu.validate_samples(self.samples, self.timestamps, self.assignments, 10,
                                    now=1000, namespace="test", container="vllm")

    def test_sums_percent_and_deduplicates_identical_exporter_series(self):
        extra, timestamp = copy.deepcopy(self.samples[0]), copy.deepcopy(self.timestamps[0])
        extra["metric"]["instance"] = timestamp["metric"]["instance"] = "replica-exporter"
        self.samples.append(extra)
        self.timestamps.append(timestamp)
        self.assertEqual(self.validate()["sumPercent"], 50)
        self.assertEqual(self.validate()["devices"], 2)

    def test_missing_stale_future_illegal_and_foreign_are_not_zero(self):
        for case in ("missing", "stale", "future", "range", "nan", "foreign", "namespace", "container"):
            with self.subTest(case=case):
                samples, times = copy.deepcopy(self.samples), copy.deepcopy(self.timestamps)
                try:
                    if case == "missing":
                        self.samples.pop()
                    elif case == "stale":
                        self.timestamps[0]["value"][1] = "980"
                    elif case == "future":
                        self.timestamps[0]["value"][1] = "1001"
                    elif case in ("range", "nan"):
                        self.samples[0]["value"][1] = "101" if case == "range" else "NaN"
                    else:
                        key = "UUID" if case == "foreign" else case
                        self.samples[0]["metric"][key] = "foreign"
                    with self.assertRaises(ValueError):
                        self.validate()
                finally:
                    self.samples, self.timestamps = samples, times

    def test_conflicting_duplicates_and_multi_gpu_pods_are_rejected(self):
        extra, timestamp = copy.deepcopy(self.samples[0]), copy.deepcopy(self.timestamps[0])
        extra["metric"]["instance"] = timestamp["metric"]["instance"] = "duplicate"
        extra["value"][1] = "99"
        self.samples.append(extra)
        self.timestamps.append(timestamp)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            self.validate()
        self.assignments[1]["pod"] = "model-a"
        with self.assertRaisesRegex(ValueError, "one exclusive GPU"):
            self.validate()

    def test_checkpoint_rejects_shared_gpu(self):
        data = {"Data": {"PodDeviceEntries": [{"ResourceName": "nvidia.com/gpu",
                    "PodUID": row["uid"], "DeviceIDs": {"0": [row["uuid"]]}}
                    for row in self.assignments]}}
        gpu.exclusive_checkpoint(data, self.assignments)
        data["Data"]["PodDeviceEntries"].append({
            "ResourceName": "nvidia.com/gpu", "PodUID": "other-user", "DeviceIDs": ["GPU-a"]})
        with self.assertRaisesRegex(ValueError, "shared"):
            gpu.exclusive_checkpoint(data, self.assignments)

    def test_native_gpu_document_uses_sum_averagevalue_and_same_behavior(self):
        policy = {"serverAddress": "http://metrics.test.svc:9090", "metricJob": "gpu",
                  "identityJob": "identity", "threshold": 70, "sourceContract": gpu.CONTRACT,
                  "pollingSeconds": 15, "metricMaxAgeSeconds": 10,
                  "upStabilizationSeconds": 0, "downStabilizationSeconds": 60,
                  "upPods": 1, "downPods": 1, "upPeriodSeconds": 15, "downPeriodSeconds": 60}
        target = {"namespace": "test", "name": "model", "uid": "target"}
        cfg = {"nativeGPU": policy, "nativeKeda": {**policy, "threshold": 1},
               "request": {"target": target}, "container": "vllm", "node": "node"}

        def initialize(instance, config, output, owner):
            instance.cfg, instance.policy, instance.target = config, config["nativeKeda"], target
            instance.name, instance.annotations = "owned", {}

        with patch.object(keda.FixedLoadKeda, "__init__", initialize):
            value = keda.FixedLoadGPUKeda(cfg, Path("."), "owner")
        document = value.document(1, 3)
        trigger = document["spec"]["triggers"][0]
        self.assertEqual(trigger["metricType"], "AverageValue")
        self.assertEqual(trigger["metadata"]["threshold"], "70")
        self.assertFalse("avg(" in trigger["metadata"]["query"])
        self.assertIn("sum(", trigger["metadata"]["query"])
        self.assertIn("kube_deployment_spec_replicas", trigger["metadata"]["query"])
        self.assertIn("kube_pod_deletion_timestamp", trigger["metadata"]["query"])
        self.assertEqual(document["spec"]["advanced"]["horizontalPodAutoscalerConfig"]["behavior"][
            "scaleDown"]["stabilizationWindowSeconds"], 60)
        cfg["nativeGPU"] = {**policy, "serverAddress": "http://other.test.svc:9090"}
        with self.assertRaisesRegex(ValueError, "share the same"):
            keda.FixedLoadGPUKeda(cfg, Path("."), "owner")

    def test_bad_metrics_never_create_a_native_writer_and_transition_is_not_fresh(self):
        value = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
        value.cfg = {"protocol": {"readyTimeout": 240e9, "warmupTimeout": 180e9}}
        value.scope = Mock()
        value.check_gpu_source = Mock(side_effect=ValueError("incomplete GPU population"))
        with patch.object(keda.FixedLoadKeda, "hold") as hold:
            with self.assertRaises(ValueError):
                value.hold()
            hold.assert_not_called()
        value.removing, value.transition_started = False, None
        value.cfg = {"protocol": {"readyTimeout": 240e9}}
        value.target = {"name": "model"}
        deployment = {"spec": {"replicas": 2, "selector": {"matchLabels": {"app": "model"}}},
                      "status": {"readyReplicas": 1}}
        pod = {"metadata": {}, "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        value.obj = Mock(side_effect=[deployment, {"items": [pod]}])
        with patch.object(keda.FixedLoadKeda, "state", return_value={"ready": True, "metricFresh": True}):
            state = value.state()
        self.assertFalse(state["ready"])
        self.assertFalse(state["metricFresh"])

    def test_metric_failure_rechecks_topology_for_scale_down_race(self):
        value = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
        value.cfg = {"protocol": {"readyTimeout": 240e9}}
        value.target = {"name": "model"}
        value.removing, value.transition_started = False, None
        deployment = {"spec": {"replicas": 1, "selector": {"matchLabels": {"app": "model"}}},
                      "status": {"readyReplicas": 1}}
        pod = {"metadata": {"uid": "live"},
               "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        deleted = {"metadata": {"uid": "old", "deletionTimestamp": "now"},
                   "status": {"conditions": [{"type": "Ready", "status": "False"}]}}
        value.obj = Mock(side_effect=[
            deployment, {"items": [pod]}, deployment, {"items": [pod, deleted]}])
        value.check_gpu_source = Mock(side_effect=ValueError(
            "missing, stale, invalid or foreign GPU utilization"))
        with patch.object(keda.FixedLoadKeda, "state", return_value={"ready": True, "metricFresh": True}):
            result = value.state()
        self.assertFalse(result["ready"])
        self.assertFalse(result["metricFresh"])
        self.assertIsNotNone(value.transition_started)

    def test_stable_topology_still_rejects_invalid_metrics(self):
        value = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
        value.cfg = {"protocol": {"readyTimeout": 240e9}}
        value.target = {"name": "model"}
        value.removing, value.transition_started = False, None
        deployment = {"spec": {"replicas": 1, "selector": {"matchLabels": {"app": "model"}}},
                      "status": {"readyReplicas": 1}}
        pod = {"metadata": {"uid": "live"},
               "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        value.obj = Mock(side_effect=[deployment, {"items": [pod]}] * 2)
        value.check_gpu_source = Mock(side_effect=ValueError("invalid metric"))
        with self.assertRaisesRegex(ValueError, "invalid metric"):
            value.state()

    def test_deleting_pod_is_a_transition_even_when_ready_matches_desired(self):
        value = keda.FixedLoadGPUKeda.__new__(keda.FixedLoadGPUKeda)
        value.cfg = {"protocol": {"readyTimeout": 240e9}}
        value.target = {"name": "model"}
        value.removing, value.transition_started = False, None
        deployment = {"spec": {"replicas": 1, "selector": {"matchLabels": {"app": "model"}}},
                      "status": {"readyReplicas": 1}}
        pod = {"metadata": {"uid": "live"},
               "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        deleted = {"metadata": {"uid": "old", "deletionTimestamp": "now"}, "status": {}}
        value.obj = Mock(side_effect=[deployment, {"items": [pod, deleted]}])
        value.check_gpu_source = Mock()
        with patch.object(keda.FixedLoadKeda, "state", return_value={"ready": True, "metricFresh": True}):
            result = value.state()
        self.assertFalse(result["metricFresh"])
        value.check_gpu_source.assert_not_called()


class FormalReplayTests(unittest.TestCase):
    def test_replays_historical_times_and_bodies_and_rejects_tampering(self):
        row = {"requestID": "formal-request-000000", "atSeconds": 0.175, "inputTokens": 1,
               "sourceID": "q", "maxTokens": 2, "prompt": "hello"}
        body = json.dumps(row, sort_keys=True, ensure_ascii=False).encode()
        index = {k: v for k, v in row.items() if k != "prompt"}
        index["requestBodySHA256"] = hashlib.sha256(body).hexdigest()
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            path.write_text(json.dumps(index) + "\n")
            ref = reference(path)
            result, digest = trace.replay(ref, [{"sourceID": "q", "inputTokens": 1, "prompt": "hello"}], 180)
            self.assertEqual(result, [row])
            self.assertEqual(digest, hashlib.sha256(body + b"\n").hexdigest())
            with self.assertRaisesRegex(ValueError, "body"):
                trace.replay(ref, [{"sourceID": "q", "inputTokens": 1, "prompt": "changed"}], 180)
            path.write_text("changed")
            with self.assertRaisesRegex(ValueError, "checksum"):
                trace.replay(ref, [], 180)

    def test_rejects_negative_arrivals_even_with_correct_body_hash(self):
        row = {"requestID": "formal-request-000000", "atSeconds": -0.1, "inputTokens": 1,
               "sourceID": "q", "maxTokens": 2, "prompt": "hello"}
        raw = json.dumps(row, sort_keys=True, ensure_ascii=False).encode()
        row["requestBodySHA256"] = hashlib.sha256(raw).hexdigest()
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            path.write_text(json.dumps(row) + "\n")
            with self.assertRaisesRegex(ValueError, "arrival"):
                trace.replay(reference(path), [
                    {"sourceID": "q", "inputTokens": 1, "prompt": "hello"}], 180)


class GComparisonTests(unittest.TestCase):
    def test_g_native_evidence_is_required_and_invalid_energy_is_not_exported(self):
        from test_energyops_project import PartialComparisonTests
        fixture = PartialComparisonTests("test_partial_pairs_do_not_require_the_missing_baseline")
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        path = fixture.paths["K"]
        for filename in ("summary.json", "input.json"):
            p = path.parent / filename
            value = json.loads(p.read_bytes())
            value["group"] = "G"
            p.write_text(json.dumps(value))
        paths = [fixture.paths["P"], path]
        result = comparison.compare_fixed_load(paths)
        self.assertTrue(result["pVersusBaselines"]["G"]["measurementGatesPass"])
        summary = json.loads(path.read_bytes())
        summary["nativeFrozenAt"] = "0001-01-01T00:00:00Z"
        summary["energyValid"] = False
        path.write_text(json.dumps(summary))
        result = comparison.compare_fixed_load(paths)
        self.assertFalse(result["pVersusBaselines"]["G"]["measurementGatesPass"])
        self.assertIsNone(result["pVersusBaselines"]["G"]["energyReductionPercent"])
        self.assertIsNone(result["rows"][1]["energyJ"])


class GPULaunchTests(unittest.TestCase):
    def test_explicit_four_groups_precheck_gpu_before_starting_any_arm(self):
        runner = load("energyops-run-fixed-load.py")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            binary = root / "energyops"
            binary.write_bytes(b"fixture")
            args = SimpleNamespace(round=None, output=root / "round", group="all-gpu",
                                   replicas=3, qps=4, grant_seconds=1800, execute=True, retry_failed=False)
            with patch.object(runner.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), \
                    patch.object(gpu, "precheck", side_effect=ValueError("missing GPU source")) as precheck, \
                    patch.object(runner, "run_live") as live, \
                    contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit):
                    runner.fixed_load_groups(args, argparse.ArgumentParser(), binary, {"request": {}})
                live.assert_not_called()
                precheck.assert_called_once()
            sealed = json.loads((args.output / "round.json").read_bytes())
            self.assertEqual(sealed["expectedGroups"], ["P", "F", "K", "G"])
            self.assertFalse((args.output / "attempts.json").exists())


if __name__ == "__main__":
    unittest.main()
