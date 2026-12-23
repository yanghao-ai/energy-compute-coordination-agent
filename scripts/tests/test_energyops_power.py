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
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import Mock, patch

import energyops_keda as keda
import energyops_power_metrics as power
from test_energyops_gpu import load

ROOT = Path(__file__).resolve().parents[2]
POLICY = json.loads((ROOT / "examples/energyops/fixed-load-power-policy.json").read_bytes())


class PowerTests(unittest.TestCase):
    def test_watts_not_percent_and_missing_never_zero(self):
        expected = [{"pod": "a", "uid": "uid-a", "uuid": "GPU-a"},
                    {"pod": "b", "uid": "uid-b", "uuid": "GPU-b"}]
        rows = [{"metric": {"pod": r["pod"], "UUID": r["uuid"]},
                 "value": [100, "300"]} for r in expected]
        times = copy.deepcopy(rows)
        for r in times:
            r["value"][1] = "99"
        result = power.validate_samples(rows, times, expected, 10, 100, maximum=1000)
        self.assertEqual(result["sumWatts"], 600)
        self.assertNotIn("sumPercent", result)
        for values, stamps in ((rows[:1], times), (rows + rows[:1], times),
                               (rows, times[:1]), (rows, times + times[:1])):
            with self.assertRaises(ValueError):
                power.validate_samples(values, stamps, expected, 10, 100, maximum=1000)
        for value in ("-1", "NaN", "Inf", "1001"):
            bad = copy.deepcopy(rows)
            bad[0]["value"][1] = value
            with self.assertRaises(ValueError):
                power.validate_samples(bad, times, expected, 10, 100, maximum=1000)
        with self.assertRaises(ValueError):
            power.validate_samples(rows, times, expected, 10, 120, maximum=1000)

    def test_native_uses_power_sum_average_value_and_independent_policy(self):
        target = {"namespace": "energyops", "name": "model", "uid": "target"}
        cfg = {"nativePower": POLICY, "nativeKeda": {**POLICY, "threshold": 1},
               "request": {"target": target}, "container": "vllm", "node": "node"}

        def initialize(instance, config, output, owner):
            instance.cfg, instance.policy, instance.target = config, config["nativeKeda"], target
            instance.name, instance.annotations = "owned", {}

        with patch.object(keda.FixedLoadKeda, "__init__", initialize):
            native = keda.FixedLoadPowerKeda(cfg, Path("."), "owner")
        trigger = native.document(1, 4)["spec"]["triggers"][0]
        self.assertEqual(trigger["metricType"], "AverageValue")
        self.assertEqual(trigger["metadata"]["threshold"], "250")
        self.assertIn("DCGM_FI_DEV_POWER_USAGE", trigger["metadata"]["query"])
        self.assertIn("avg_over_time", trigger["metadata"]["query"])
        self.assertNotIn("DCGM_FI_DEV_GPU_UTIL", trigger["metadata"]["query"])
        self.assertNotIn("vllm:kv", trigger["metadata"]["query"])

    def test_window_gap_is_distinct_from_invalid_or_foreign_power(self):
        assignments = [{"pod": "a", "uid": "uid-a", "uuid": "GPU-a"}]
        with self.assertRaises(power.PowerWindowIncomplete):
            power.validate_samples([], [], assignments, 10, 100, maximum=1000)
        for pod, value in (("a", "NaN"), ("foreign", "300")):
            samples = [{"metric": {"pod": pod, "UUID": "GPU-a"}, "value": [100, value]}]
            timestamps = copy.deepcopy(samples)
            timestamps[0]["value"][1] = "99"
            with self.assertRaises(ValueError) as raised:
                power.validate_samples(samples, timestamps, assignments, 10, 100, maximum=1000)
            self.assertNotIsInstance(raised.exception, power.PowerWindowIncomplete)

    def test_stable_power_window_gap_waits_recovers_and_has_a_deadline(self):
        native = keda.FixedLoadPowerKeda.__new__(keda.FixedLoadPowerKeda)
        native.cfg = {"protocol": {"readyTimeout": 240e9}}
        native.policy = {"metricMaxAgeSeconds": 10}
        native.target = {"name": "model"}
        native.removing, native.transition_started = False, None
        deployment = {"spec": {"replicas": 1, "selector": {"matchLabels": {"app": "model"}}},
                      "status": {"readyReplicas": 1}}
        pod = {"metadata": {"uid": "live"},
               "status": {"conditions": [{"type": "Ready", "status": "True"}]}}
        native.obj = Mock(side_effect=lambda *args: deployment if args[1] == "deployment"
                          else {"items": [pod]})
        gap = power.PowerWindowIncomplete("incomplete target power window")
        native.check_gpu_source = Mock(side_effect=gap)
        with patch.object(keda.FixedLoadKeda, "state", side_effect=lambda: {
                "ready": True, "metricFresh": True, "externalMetrics": [{"value": "123"}]}), \
                patch.object(keda.time, "monotonic", return_value=100) as clock:
            state = native.state()
            self.assertFalse(state["ready"])
            self.assertFalse(state["metricFresh"])
            self.assertEqual(state["externalMetrics"], [])
            self.assertIsNone(native.transition_started)
            native.check_gpu_source.side_effect = None
            clock.return_value = 101
            self.assertTrue(native.state()["ready"])
            self.assertIsNone(native._source_coverage_started)
            native.check_gpu_source.side_effect = gap
            clock.return_value = 102
            self.assertFalse(native.state()["ready"])
            native.check_gpu_source.side_effect = ValueError("foreign power")
            with self.assertRaisesRegex(ValueError, "foreign"):
                native.state()
            native.check_gpu_source.side_effect = gap
            clock.return_value = 113
            with self.assertRaisesRegex(RuntimeError, "freshness budget"):
                native.state()

    def test_scale_up_waits_for_serving_window_without_relaxing_steady_freshness(self):
        for outcome in ("recovered", "expired", "invalid"):
            with self.subTest(outcome=outcome):
                native = keda.FixedLoadPowerKeda.__new__(keda.FixedLoadPowerKeda)
                native.cfg = {"protocol": {"readyTimeout": 240e9}}
                native.policy = {**POLICY, "metricMaxAgeSeconds": 10}
                native.target = {"name": "model"}
                native.removing, native.transition_started = False, None
                deployment = {"spec": {"replicas": 3, "selector": {"matchLabels": {"app": "model"}}},
                              "status": {"readyReplicas": 3}}
                pods = [{"metadata": {"uid": str(i)}, "status": {
                    "conditions": [{"type": "Ready", "status": "True"}]}} for i in range(3)]
                native.obj = Mock(side_effect=lambda *args: deployment if args[1] == "deployment"
                                  else {"items": pods})
                native.check_gpu_source = Mock()
                gap = power.PowerWindowIncomplete("incomplete target power window")
                with patch.object(keda.FixedLoadKeda, "state", side_effect=lambda: {
                        "ready": True, "metricFresh": True, "externalMetrics": [{"value": "1000"}]}), \
                        patch.object(keda.time, "monotonic", return_value=100) as clock:
                    self.assertTrue(native.state()["ready"])
                    deployment["spec"]["replicas"] = 4
                    pods.append({"metadata": {"uid": "new"}, "status": {
                        "conditions": [{"type": "Ready", "status": "False"}]}})
                    clock.return_value = 101
                    self.assertFalse(native.state()["ready"])
                    deployment["status"]["readyReplicas"] = 4
                    pods[-1]["status"]["conditions"][0]["status"] = "True"
                    clock.return_value = 172
                    self.assertFalse(native.state()["ready"])
                    native.check_gpu_source.side_effect = gap
                    clock.return_value = 175
                    self.assertFalse(native.state()["ready"])
                    clock.return_value = 190
                    state = native.state()
                    self.assertFalse(state["ready"])
                    self.assertFalse(state["metricFresh"])
                    self.assertEqual(state["externalMetrics"], [])
                    if outcome == "expired":
                        clock.return_value = 221
                        with self.assertRaisesRegex(RuntimeError, "freshness budget"):
                            native.state()
                    elif outcome == "invalid":
                        native.check_gpu_source.side_effect = ValueError("foreign power")
                        with self.assertRaisesRegex(ValueError, "foreign"):
                            native.state()
                    else:
                        clock.return_value = 207
                        native.check_gpu_source.side_effect = None
                        self.assertTrue(native.state()["ready"])
                        self.assertIsNone(native.transition_started)
                        self.assertIsNone(native._source_coverage_started)
                        native.check_gpu_source.side_effect = gap
                        clock.return_value = 210
                        self.assertFalse(native.state()["ready"])
                        clock.return_value = 221
                        with self.assertRaisesRegex(RuntimeError, "freshness budget"):
                            native.state()

    @unittest.skipUnless(os.environ.get("PROMTOOL"), "requires real PromQL evaluator")
    def test_real_power_window_ownership_startup_invalid_and_missing(self):
        query = power.queries({**POLICY, "metricJob": "gpu", "identityJob": "identity"},
                              {"namespace": "test", "name": "model"}, "vllm", "node")
        rows = []

        def series(metric, labels, value):
            return {"series": metric + "{" + ",".join(k + "=" + json.dumps(v)
                    for k, v in sorted(labels.items())) + "}", "values": str(value) + "+0x24"}

        for metric in ("kube_deployment_spec_replicas", "kube_deployment_status_replicas_available"):
            rows.append(series(metric, {"namespace": "test", "job": "identity", "deployment": "model"}, 2))
        rows.append(series("kube_replicaset_owner", {
            "namespace": "test", "job": "identity", "replicaset": "rs", "owner_kind": "Deployment",
            "owner_name": "model", "owner_is_controller": "true"}, 1))
        for i in ("a", "b"):
            labels = {"namespace": "test", "job": "identity", "pod": i}
            rows.extend([
                series("kube_pod_info", {**labels, "node": "node", "uid": "uid-" + i}, 1),
                series("kube_pod_owner", {**labels, "owner_kind": "ReplicaSet",
                                         "owner_name": "rs", "owner_is_controller": "true"}, 1),
                series("kube_pod_status_ready", {**labels, "condition": "true"}, 1),
                series("kube_pod_container_resource_limits", {
                    **labels, "resource": "nvidia_com_gpu", "container": "vllm"}, 1),
                series("DCGM_FI_DEV_POWER_USAGE", {
                    "namespace": "test", "job": "gpu", "pod": i,
                    "UUID": "GPU-" + i, "container": "vllm", "instance": "exporter"}, 300)])
        cases = []

        def case(name, values, expected, at="100s"):
            cases.append({"name": name, "interval": "5s", "input_series": values,
                          "promql_expr_test": [{"expr": query["aggregate"], "eval_time": at,
                              "exp_samples": [] if expected is None else [{"labels": "{}", "value": expected}]}]})

        case("power above 100 watts is valid", rows, 600)
        case("missing GPU", rows[:-1], None)
        case("insufficient initial window", rows, None, "20s")
        for name, value in (("out of range", "1001+0x24"), ("negative", "-1+0x24"),
                            ("NaN", "NaN+0x24"), ("stale", "300+0x15 _x9"),
                            ("invalid historical spike", "300+0x15 2000 300+0x7")):
            bad = copy.deepcopy(rows)
            bad[-1]["values"] = value
            case(name, bad, None)
        bad = copy.deepcopy(rows)
        bad[-3]["values"] = "0+0x15 1+0x8"
        case("newly Ready must exclude startup power", bad, None)
        duplicate = copy.deepcopy(rows[-1])
        duplicate["series"] = duplicate["series"].replace('instance="exporter"', 'instance="copy"')
        case("duplicate power series rejected", [*rows, duplicate], None)
        foreign = copy.deepcopy(rows[-1])
        foreign["series"] = foreign["series"].replace('pod="b"', 'pod="other-user"')
        case("foreign service excluded", [*rows, foreign], 600)
        bad = copy.deepcopy(rows)
        bad[-1]["series"] = bad[-1]["series"].replace('UUID="GPU-b"', 'UUID="GPU-a"')
        case("shared GPU rejected", bad, None)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "rules.json"
            path.write_text(json.dumps({"rule_files": [], "evaluation_interval": "5s", "tests": cases}))
            result = subprocess.run([os.environ["PROMTOOL"], "test", "rules", str(path)],
                                    text=True, capture_output=True, timeout=60)
            self.assertEqual(result.returncode, 0, (result.stdout + result.stderr)[-8000:])


if __name__ == "__main__":
    unittest.main()
