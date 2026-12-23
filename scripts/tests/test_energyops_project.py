import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import asyncio
import contextlib
import copy
import datetime as dt
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import AsyncMock, patch


def load(name, filename):
    spec = importlib.util.spec_from_file_location(name, (Path(__file__).resolve().parents[1] / (filename)))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


project = load("public_project_test", "energyops-project.py")
runner = load("public_runner_test", "energyops-run-fixed-load.py")
driver = load("public_driver_test", "energyops-fixed-load.py")
report = load("public_comparison_facade", "energyops-compare-groups.py")
release = load("public_release_test", "energyops-release.py")


class PublicProjectTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)

    def test_project_normalizes_manifest_checksum_and_paths_without_machine_defaults(self):
        manifest = self.root / "workload/manifest.json"
        manifest.parent.mkdir()
        manifest.write_text('{"local":"dataset"}')
        (self.root / "benchmark.json").write_text(json.dumps({"workload": {
            "manifest": "ignored-placeholder", "manifestSHA256": "not-manually-entered"},
            "capacitySearch": {"reuseFrom": "runs/previous"}}))
        config = {"version": "energyops-project-v1", "benchmark": "benchmark.json",
                  "workload": {"output": "workload"}}
        path = self.root / "project.json"
        path.write_text(json.dumps(config))
        instance = project.Project(path)
        normalized = json.loads(instance.normalized_benchmark().read_bytes())
        self.assertEqual(normalized["workload"]["manifest"], str(manifest))
        self.assertEqual(normalized["workload"]["manifestSHA256"], project.ref(manifest)["sha256"])
        self.assertEqual(normalized["capacitySearch"]["reuseFrom"], str(self.root / "runs/previous"))
        self.assertEqual(instance.paths["profile"], self.root / "profiles/controller.json")
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            project.main(["--project", str(path), "calibrate"])

    def test_runtime_inputs_are_explicit_and_never_fall_back_to_legacy_project_values(self):
        path = self.root / "project.json"
        path.write_text(json.dumps({
            "version": "energyops-project-v1", "benchmark": "benchmark.json",
            "experiment": {"qps": 5, "initialReplicas": 2, "allowedReplicas": [1, 2]}}))
        instance = project.Project(path)
        args = argparse.Namespace(qps=None, replicas=None, allowed_replicas=None)
        warning = io.StringIO()
        with contextlib.redirect_stderr(warning), self.assertRaisesRegex(ValueError, "explicit"):
            instance.runtime_request(args)
        self.assertIn("are ignored", warning.getvalue())
        args.qps, args.replicas = 50, 3
        with contextlib.redirect_stderr(io.StringIO()):
            runtime = instance.runtime_request(args)
        self.assertEqual(runtime, {"qps": 50, "initialReplicas": 3, "allowedReplicas": [3]})
        args.allowed_replicas = [3, 1, 2]
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(instance.runtime_request(args)["allowedReplicas"], [1, 2, 3])

    def test_misspelled_experiment_field_is_refused(self):
        path = self.root / "project.json"
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json",
                                    "experiment": {"grantSecond": 3600}}))
        with self.assertRaisesRegex(ValueError, "unknown experiment fields: grantSecond"):
            project.Project(path)

    def test_runtime_inputs_reject_invalid_values_and_changed_sealed_rounds(self):
        path = self.root / "project.json"
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json"}))
        instance = project.Project(path)
        previous = {"qps": 50, "initialReplicas": 3, "allowedReplicas": [1, 2, 3]}
        args = argparse.Namespace(qps=None, replicas=None, allowed_replicas=None)
        self.assertEqual(instance.runtime_request(args, previous), previous)
        for values in (
                {"qps": 0}, {"qps": float("nan")}, {"qps": float("inf")}, {"replicas": 0},
                {"allowed_replicas": []}, {"allowed_replicas": [1, 1, 3]},
                {"allowed_replicas": [1, 2]}, {"allowed_replicas": [0, 3]},
                {"allowed_replicas": [3, 4]}):
            with self.subTest(values=values), self.assertRaises(ValueError):
                instance.runtime_request(argparse.Namespace(
                    **{"qps": 50, "replicas": 3, "allowed_replicas": None, **values}))
        for values in ({"qps": 60}, {"replicas": 2}, {"allowed_replicas": [3]}):
            with self.subTest(values=values), self.assertRaisesRegex(ValueError, "sealed"):
                instance.runtime_request(argparse.Namespace(
                    **{"qps": None, "replicas": None, "allowed_replicas": None, **values}), previous)

    def test_no_keda_is_allowed_but_permission_errors_and_competing_writers_are_not(self):
        instance = driver.Driver()
        instance.cfg = {"request": {"target": {"name": "model"}}}
        missing = subprocess.CalledProcessError(
            1, ["kubectl"], stderr='error: the server doesn\'t have a resource type "scaledobjects.keda.sh"\n')
        with patch.object(instance, "get", side_effect=[{"items": []}, missing]):
            instance.check_writers()
        forbidden = subprocess.CalledProcessError(1, ["kubectl"], stderr="Error from server (Forbidden)")
        with patch.object(instance, "get", side_effect=[{"items": []}, forbidden]), \
                self.assertRaises(subprocess.CalledProcessError):
            instance.check_writers()
        with patch.object(instance, "get", return_value={"items": [{"spec": {"scaleTargetRef": {"name": "model"}}}]}), \
                self.assertRaisesRegex(RuntimeError, "competing"):
            instance.check_writers()

    def test_startup_admission_is_saved_and_refusal_never_binds_or_creates_a_round(self):
        path = self.root / "project.json"
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json"}))
        instance = project.Project(path)
        instance.paths["profile"].parent.mkdir()
        instance.paths["profile"].write_text("{}")
        runtime = {"qps": 19, "initialReplicas": 2, "allowedReplicas": [1, 2]}
        admission = {"outcome": "admit", "targetReplicas": 3, "eligibleReplicas": [3]}
        with patch.object(project.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 0, stdout=json.dumps(admission))) as command, contextlib.redirect_stdout(io.StringIO()):
            selected = instance.admit_runtime(runtime)
        self.assertEqual(selected, {"qps": 19, "initialReplicas": 3, "allowedReplicas": [1, 2, 3]})
        self.assertEqual(runtime["initialReplicas"], 2)
        self.assertIn("fixed-load-admit", command.call_args.args[0])
        self.assertEqual(len(list(instance.paths["state"].glob("admission-*.json"))), 1)
        args = argparse.Namespace(qps=29, replicas=3, allowed_replicas=None, round=None,
                                  retry_failed=False, execute=False, group="P")
        refusal = {"outcome": "refuse", "targetReplicas": 3}
        with patch.object(project.subprocess, "run", return_value=subprocess.CompletedProcess(
                [], 1, stdout=json.dumps(refusal))), patch.object(instance, "bind") as bind, \
                patch.object(project.energyops_runtime, "create", return_value=project.ROOT), \
                contextlib.redirect_stdout(io.StringIO()), self.assertRaises(subprocess.CalledProcessError):
            instance.run(args)
        bind.assert_not_called()
        self.assertFalse(instance.paths["rounds"].exists())
        self.assertEqual(len(list(instance.paths["state"].glob("admission-*.json"))), 2)

    def test_fixed_and_native_launches_do_not_consult_profile_admission(self):
        path = self.root / "project.json"
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json"}))
        instance = project.Project(path)
        for group in ("F", "K", "all"):
            args = argparse.Namespace(qps=11, replicas=2, allowed_replicas=[1, 2],
                                      round=None, group=group, execute=False, retry_failed=False)
            with patch.object(project.energyops_runtime, "create", return_value=project.ROOT), \
                    patch.object(instance, "admit_runtime", side_effect=AssertionError("P profile admission leaked")), \
                    patch.object(instance, "bind") as bind, patch.object(instance, "command") as command:
                instance.run(args)
            self.assertEqual(bind.call_args.args[0],
                             {"qps": 11, "initialReplicas": 2, "allowedReplicas": [1, 2]})
            self.assertEqual(bind.call_args.kwargs["group"], "F")
            self.assertIn(group, command.call_args.args)

    def test_binding_baseline_is_explicit_read_only_and_never_overwrites_profile(self):
        path = self.root / "project.json"
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json",
                                    "environment": {}}))
        instance = project.Project(path)
        runtime = {"qps": 10, "initialReplicas": 2, "allowedReplicas": [2]}
        with patch.object(instance, "live_config", return_value={"request": runtime}), \
                patch.object(instance, "command") as command:
            instance.capture_binding_baseline(runtime, "baseline.json")
        args = command.call_args.args
        self.assertIn("-capture-baseline", args)
        self.assertNotIn("-execute", args)
        self.assertEqual(args[1], "fixed-load-bind")
        self.assertEqual(args[args.index("-output") + 1], self.root / "baseline.json")
        candidate = json.loads(Path(args[args.index("-input") + 1]).read_bytes())
        self.assertEqual(candidate["request"], runtime)
        self.assertFalse(instance.paths["profile"].exists())
        instance.config["environment"]["rebindingBaseline"] = "baseline.json"
        with self.assertRaisesRegex(ValueError, "original strict"):
            instance.capture_binding_baseline(runtime, "other-baseline.json")

    def test_power_launch_adds_policy_without_overwriting_binding_input(self):
        policy = {"threshold": 250, "sourceContract": "prometheus-gpu-power-watts-v1"}
        path = self.root / "project.json"
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json",
                                    "environment": {"nativePower": policy}}))
        instance = project.Project(path)
        original = []

        def bind(runtime, output, group):
            self.assertEqual(group, "F")
            project.save(output, {"request": runtime})
            original.append(output)

        args = argparse.Namespace(qps=11, replicas=2, allowed_replicas=[1, 2],
                                  round=None, group="W", execute=False, retry_failed=False)
        with patch.object(project.energyops_runtime, "create", return_value=project.ROOT), \
                patch.object(instance, "admit_runtime", side_effect=AssertionError("P admission leaked")), \
                patch.object(instance, "bind", side_effect=bind), \
                patch.object(instance, "command") as command:
            instance.run(args)
        argv = command.call_args.args
        cfg = json.loads(Path(argv[argv.index("--config") + 1]).read_bytes())
        self.assertEqual(cfg["nativePower"], policy)
        self.assertNotIn("nativePower", json.loads(original[0].read_bytes()))
        self.assertIn("W", argv)

    def test_binding_resource_inspection_hashes_all_references_without_retaining_secret_values(self):
        instance = driver.Driver()
        template = {"volumes": [
            {"configMap": {"name": "lifecycle"}}, {"secret": {"secretName": "mounted"}},
            {"projected": {"sources": [{"configMap": {"name": "projected"}}]}}],
            "containers": [{"env": [{"valueFrom": {"configMapKeyRef": {"name": "env"}}}],
                            "envFrom": [{"secretRef": {"name": "credentials"}}]}]}
        with patch.object(instance, "get", return_value={"data": {"private": "value"}}) as get:
            first = driver.binding_resources(instance, template)
        self.assertEqual(set(first), {"configmap/lifecycle", "secret/mounted",
                                     "configmap/projected", "configmap/env", "secret/credentials"})
        self.assertEqual(get.call_count, 5)
        self.assertNotIn("value", json.dumps(first))
        with patch.object(instance, "get", return_value={"data": {"private": "changed"}}):
            second = driver.binding_resources(instance, template)
        self.assertNotEqual(first, second)

    def test_binding_inspection_proves_runtime_hardware_process_and_original_uid_without_load(self):
        config = {"kubeconfig": str(self.root / "kubeconfig"), "context": "test",
                  "request": {"target": {"name": "model", "uid": "deployment", "namespace": "test"}},
                  "checkpoint": str(self.root / "checkpoint"), "node": "local", "container": "vllm",
                  "lifecycleScript": {"sha256": "a" * 64}, "protocol": {"maxTemperatureC": 85}}
        deployment = {"metadata": {"uid": "deployment", "resourceVersion": "1"},
                      "spec": {"selector": {"matchLabels": {"app": "model"}},
                               "template": {"spec": {}}}}
        pod = {"metadata": {"name": "model-original", "uid": "original"}, "status": {
            "conditions": [{"type": "Ready", "status": "True"}]}}
        row = {"uid": "original", "url": "http://10.0.0.1:8000", "uuid": "GPU-one", "container": "container"}
        with patch.object(driver.legacy, "Experiment") as inspector, \
                patch.object(driver.Driver, "get", side_effect=[deployment, {"items": []}, deployment]), \
                patch.object(driver.Driver, "check_writers"), \
                patch.object(driver.Driver, "pods", return_value=[pod]), \
                patch.object(driver.Driver, "metrics", return_value={"running": 0, "waiting": 0}), \
                patch.object(driver.Driver, "identity", return_value={
                    "bootID": "boot", "admissionClosed": False, "enginePaused": False, "inflight": 0}), \
                patch.object(driver, "binding_resources", return_value={}), \
                patch.object(driver.capacity, "gpu_snapshot") as gpu, \
                patch.object(driver.capacity, "command", return_value="GPU-one,A100,01,81920,driver,300,N/A,N/A"), \
                patch.object(driver.urllib.request, "build_opener") as opener:
            inspector.return_value.assignments.return_value = [row]
            opener.return_value.open.return_value.__enter__.return_value = io.StringIO('{"version":"0.19.0"}')
            result = driver.inspect_binding(config, {"engine": {"version": "0.19.0"}}, ["GPU-one"])
        self.assertEqual(result["pods"], [{"name": "model-original", "uid": "original",
                                         "url": row["url"], "gpuUUID": "GPU-one",
                                         "container": "container", "bootID": "boot"}])
        self.assertEqual(result["hardware"]["GPU-one"][0], "A100")
        self.assertEqual(result["deploymentResourceVersion"], "1")
        self.assertEqual([call.args[1:] for call in gpu.call_args_list], [(["GPU-one"], 85)] * 2)

    def test_benchmark_driver_preserves_chat_policy_and_frozen_schedule(self):
        instance = driver.Driver()
        instance.cfg = {"request": {"qps": 2}, "seed": 42, "allowQuestionReuse": True,
                        "servedModel": "own-model"}
        instance.data = [{"sourceID": "one", "inputTokens": 1,
                          "messages": [{"role": "user", "content": "hello"}]}]
        instance.max_tokens = 20
        instance.protocol = {"requestTimeout": 60e9}
        instance.benchmark = {"verified": True}
        instance.request_policy = {"api": "chat", "temperature": 0.3, "ignoreEos": True, "minOutputTokens": 5}
        trace = instance.schedule(2)
        self.assertEqual(trace, instance.schedule(2))
        self.assertTrue(trace)
        self.assertTrue(all(row["minOutputTokens"] == 5 and row["ignoreEos"] for row in trace))
        with patch.object(driver.benchmark_requests, "completion", new_callable=AsyncMock) as completion:
            asyncio.run(instance.completion("127.0.0.1", 8000, trace[0], 10))
            self.assertEqual(completion.call_args.kwargs, {"api": "chat"})
            self.assertEqual(completion.call_args.args[-1], "own-model")

    def test_gpu_class_inventory_excludes_foreign_devices_and_freezes_approved_candidates(self):
        checkpoint = self.root / "checkpoint"
        hardware = {gpu: ["A100", gpu + "-pci", "81920", "driver", "300", "1155", "1593"]
                    for gpu in ("GPU-current", "GPU-spare", "GPU-foreign", "GPU-outside",
                                "GPU-mismatch", "GPU-unknown", "GPU-unregistered")}
        hardware["GPU-mismatch"][4] = "250"
        hardware["GPU-unknown"][5] = "N/A"
        data = {"RegisteredDevices": {"nvidia.com/gpu": [
            gpu for gpu in hardware if gpu != "GPU-unregistered"]},
            "PodDeviceEntries": [
                {"PodUID": "current", "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-current"]},
                {"PodUID": "other-task", "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-foreign"]}]}
        checkpoint.write_text(json.dumps({"Data": json.dumps(data)}))
        instance = driver.Driver()
        instance.cfg = {"checkpoint": str(checkpoint), "container": "vllm", "service": "model", "gpuCandidateCount": 2,
                        "request": {"initialReplicas": 2}}
        instance.group = "P"
        scope = ",".join(gpu for gpu in hardware if gpu != "GPU-outside")
        template = {"containers": [{"name": "vllm", "env": [
            {"name": "ENERGYOPS_ALLOWED_GPU_UUIDS", "value": scope}]}]}
        rows = [{"uid": "current", "uuid": "GPU-current"}]
        expected = driver.uniform_gpu_class({"GPU-measured": hardware["GPU-current"]})
        idle = "\n".join(gpu + ",0,0" for gpu in hardware)
        with patch.object(driver.capacity, "command", return_value=idle), \
                patch.object(instance, "processes", return_value={("GPU-current", "model-pid")}):
            selected = driver.class_gpu_inventory(instance, rows, hardware, template, expected)
            self.assertEqual(selected, {"GPU-current", "GPU-spare"})
            self.assertEqual(driver.class_gpu_inventory(
                instance, rows, hardware, template, expected, frozen_pool=selected), selected)
            with self.assertRaisesRegex(RuntimeError, "approved"):
                driver.class_gpu_inventory(instance, rows, hardware, template, expected,
                                           frozen_pool=selected | {"GPU-outside"})
            data["PodDeviceEntries"].append({
                "PodUID": "new-task", "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-spare"]})
            checkpoint.write_text(json.dumps({"Data": data}))
            with self.assertRaisesRegex(RuntimeError, "exclusive"):
                driver.class_gpu_inventory(instance, rows, hardware, template, expected, frozen_pool=selected)
        instance.pool, instance.hardware_class = selected, expected
        instance.known_uids = {"current"}
        with patch.object(driver, "gpu_hardware", return_value=hardware), \
                patch.object(instance, "check_writers"), patch.object(instance, "pods", return_value=[]), \
                patch.object(instance, "get", return_value={"items": []}), \
                self.assertRaisesRegex(RuntimeError, "external Pod"):
            instance.inventory()
        hardware["GPU-spare"][5] = "1410"
        with patch.object(driver, "gpu_hardware", return_value=hardware), \
                self.assertRaisesRegex(RuntimeError, "hardware class changed"):
            instance.inventory()

    def test_gpu_class_requires_uniform_known_hardware_not_identical_pci_addresses(self):
        first = ["A100", "01", "81920", "driver", "300", "1155", "1593"]
        second = ["A100", "99", "81920.0", "driver", "300.00", "1155.0", "1593"]
        self.assertEqual(driver.gpu_class(first), driver.gpu_class(second))
        second[4] = "250"
        with self.assertRaisesRegex(RuntimeError, "heterogeneous"):
            driver.uniform_gpu_class({"GPU-first": first, "GPU-second": second})
        first[5] = "N/A"
        with self.assertRaises(ValueError):
            driver.gpu_class(first)

    def test_gpu_count_authorization_accepts_replacement_without_expanding_residency(self):
        instance = driver.Driver()
        checkpoint = self.root / "count-checkpoint"
        hardware = {gpu: ["A100", "pci", "81920", "driver", "300", "1155", "1593"]
                    for gpu in ("GPU-current", "GPU-old", "GPU-new", "GPU-foreign")}
        data = {"RegisteredDevices": {"nvidia.com/gpu": list(hardware)},
                "PodDeviceEntries": [{"PodUID": "other-task", "ContainerName": "other",
                                      "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-foreign"]}]}
        checkpoint.write_text(json.dumps({"Data": data}))
        instance.cfg = {"checkpoint": str(checkpoint), "container": "vllm", "gpuCandidateCount": 2,
                        "gpuCandidateAuthorization": driver.GPU_COUNT_AUTHORIZATION,
                        "request": {"initialReplicas": 2}}
        rows = [{"uid": "one", "uuid": "GPU-current"}, {"uid": "two", "uuid": "GPU-new"}]
        template = {"containers": [{"name": "vllm"}]}
        expected = driver.gpu_class(hardware["GPU-current"])
        with patch.object(instance, "get", return_value={"items": [{"metadata": {"uid": "other-task"}}]}), \
                patch.object(instance, "processes", return_value={
                    ("GPU-current", "one"), ("GPU-new", "two"), ("GPU-foreign", "protected")}), \
                patch.object(driver.capacity, "command", return_value="\n".join(g + ",0,0" for g in hardware)):
            inventory = driver.class_gpu_inventory(instance, rows, hardware, template, expected,
                                                  frozen_pool={"GPU-current", "GPU-old"})
            self.assertEqual(inventory, set(hardware))
            self.assertGreater(len(inventory), instance.cfg["gpuCandidateCount"])
            with self.assertRaisesRegex(RuntimeError, "approved count"):
                driver.class_gpu_inventory(instance, rows + [{"uid": "three", "uuid": "GPU-old"}],
                                           hardware, template, expected)
            hardware["GPU-new"][4] = "250"
            with self.assertRaisesRegex(RuntimeError, "equivalent-class"):
                driver.class_gpu_inventory(instance, rows, hardware, template, expected)
            hardware["GPU-new"][4] = "300"
            data["PodDeviceEntries"][0]["DeviceIDs"] = ["GPU-new"]
            checkpoint.write_text(json.dumps({"Data": data}))
            with self.assertRaisesRegex(RuntimeError, "exclusive"):
                driver.class_gpu_inventory(instance, rows, hardware, template, expected)

    def test_count_authorization_keeps_unknown_claims_without_querying_other_pods(self):
        instance = driver.Driver()
        instance.cfg = {"container": "vllm", "gpuCandidateAuthorization": driver.GPU_COUNT_AUTHORIZATION}
        data = {"PodDeviceEntries": [{"PodUID": "unknown", "ContainerName": "other",
                                     "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-one"]}]}
        with patch.object(instance, "get") as get, \
                patch.object(driver.capacity, "command") as command, \
                patch.object(instance, "container_state") as state:
            self.assertEqual(driver.foreign_gpu_claims(instance, data, set()), {"GPU-one"})
            self.assertEqual(driver.foreign_gpu_claims(
                instance, data, set(), {"GPU-other"}), set())
            get.assert_not_called()
            command.assert_not_called()
            state.assert_not_called()

    def test_count_authorization_releases_only_named_verified_target_claims(self):
        instance = driver.Driver()
        target = {"namespace": "test", "name": "model", "uid": "deployment"}
        instance.cfg = {"container": "vllm", "context": "test",
                        "gpuCandidateAuthorization": driver.GPU_COUNT_AUTHORIZATION,
                        "request": {"target": target, "profileDigest": "profile", "workloadDigest": "work"}}
        row = {"name": "model-retired", "uid": "retired", "gpuUUID": "GPU-one",
               "container": "old-container"}
        bound = {"version": "energyops-deployment-binding-v3", "context": "test", "target": target,
                 "profileDigest": "profile", "workloadDigest": "work",
                 "rebinding": {"policy": driver.GPU_CLASS_POLICY, "inspection": {"pods": [row]}}}
        binding = self.root / "scoped-binding.json"
        binding.write_text(json.dumps(bound))
        instance.cfg["binding"] = project.ref(binding)
        data = {"PodDeviceEntries": [{"PodUID": "retired", "ContainerName": "vllm",
                                     "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-one"]}]}
        with patch.object(instance, "get", return_value={"items": []}) as get, \
                patch.object(instance, "container_state", return_value="absent"):
            self.assertEqual(driver.foreign_gpu_claims(instance, data, set(), {"GPU-one"}), set())
            get.assert_called_once_with("pods", "--field-selector=metadata.name=model-retired")
            with patch.object(instance, "get", return_value={"items": [{"metadata": {"uid": "retired"}}]}):
                self.assertEqual(driver.foreign_gpu_claims(instance, data, set()), {"GPU-one"})
            with patch.object(instance, "get", return_value={"items": [{"metadata": {"uid": "replacement"}}]}):
                self.assertEqual(driver.foreign_gpu_claims(instance, data, set()), set())
            with patch.object(instance, "container_state", return_value="running"):
                self.assertEqual(driver.foreign_gpu_claims(instance, data, set()), {"GPU-one"})
            row.pop("name")
            binding.write_text(json.dumps(bound))
            instance.cfg["binding"] = project.ref(binding)
            get.reset_mock()
            self.assertEqual(driver.foreign_gpu_claims(instance, data, set()), {"GPU-one"})
            get.assert_not_called()

    def test_container_state_asks_the_runtime_that_the_kubelet_reports(self):
        kubeconfig, checkpoint = self.root / "kubeconfig", self.root / "checkpoint"
        kubeconfig.write_text("{}")
        checkpoint.write_text(json.dumps({"Data": {"PodDeviceEntries": [
            {"PodUID": "uid", "ResourceName": "nvidia.com/gpu", "DeviceIDs": ["GPU-one"]}]}}))
        instance = driver.Driver()
        instance.inspector = driver.legacy.Experiment(SimpleNamespace(
            output=None, kubeconfig=kubeconfig, context="test", namespace="test",
            checkpoint=checkpoint, node="node", container="vllm"))
        answers = {"docker": '{"Status": "running"}', "crictl": '{"status": {"state": "CONTAINER_EXITED"}}'}
        for runtime, tool, state in (("docker", "docker", "running"), ("containerd", "crictl", "exited")):
            pod = {"metadata": {"name": "model", "uid": "uid"}, "spec": {"nodeName": "node"},
                   "status": {"podIP": "10.0.0.1", "containerStatuses": [
                       {"name": "vllm", "restartCount": 0, "containerID": runtime + "://abc"}]}}
            with self.subTest(runtime=runtime), patch.object(
                    driver.subprocess, "run", side_effect=lambda command, **_: SimpleNamespace(
                        returncode=0, stdout=answers[command[0]], stderr="")) as run:
                self.assertEqual(instance.inspector.assignments([pod])[0]["container"], "abc")
                self.assertEqual(instance.container_state("abc"), state)
                self.assertEqual([call.args[0][0] for call in run.call_args_list], [tool])

    def test_sample_checks_target_writers_once_and_still_rejects_competing_writer(self):
        instance = driver.Driver()
        instance.group = "P"
        instance.cfg = {"request": {"target": {"name": "model"}}, "dcgmURL": "test"}
        instance.trace_id = "a" * 64

        def inventory():
            instance.check_writers()
            return [], [], 0

        snap = {"meterSnapshot": {
            "id": "snap-1", "digest": "d1", "meterID": "m1", "scopeID": "s1",
            "node": "n1", "persisted": True, "completedAt": "2026-04-17T00:00:00Z",
            "energyJoules": {}, "readings": []}}
        with patch.object(instance, "inventory", side_effect=inventory), \
                patch.object(instance, "get", return_value={"items": []}) as get, \
                patch.object(instance, "gpu_allocations", return_value={}):
            instance.pool = set()
            asyncio.run(instance.sample(snap))
            self.assertEqual([call.args for call in get.call_args_list], [("hpa",), ("scaledobjects.keda.sh",)])
            with patch.object(instance, "get", return_value={"items": [
                    {"spec": {"scaleTargetRef": {"name": "model"}}}]}):
                with self.assertRaisesRegex(RuntimeError, "competing target HPA"):
                    asyncio.run(instance.sample(snap))

    def test_retired_target_checkpoint_claim_requires_bound_identity_and_actual_release(self):
        instance = driver.Driver()
        target = {"namespace": "test", "name": "model", "uid": "deployment"}
        instance.cfg = {"container": "vllm", "context": "test", "gpuCandidateCount": 2,
                        "request": {"target": target, "profileDigest": "profile", "workloadDigest": "work",
                                    "initialReplicas": 2}}
        bound = {"version": "energyops-deployment-binding-v3", "context": "test", "target": target,
                 "profileDigest": "profile", "workloadDigest": "work",
                 "rebinding": {"policy": driver.GPU_CLASS_POLICY, "inspection": {"pods": [
                     {"uid": "retired", "gpuUUID": "GPU-spare", "container": "old-container"}]}}}
        binding = self.root / "binding.json"
        binding.write_text(json.dumps(bound))
        instance.cfg["binding"] = project.ref(binding)
        data = {"RegisteredDevices": {"nvidia.com/gpu": ["GPU-current", "GPU-spare"]},
                "PodDeviceEntries": [
                    {"PodUID": "current", "ContainerName": "vllm", "ResourceName": "nvidia.com/gpu",
                     "DeviceIDs": ["GPU-current"]},
                    {"PodUID": "retired", "ContainerName": "vllm", "ResourceName": "nvidia.com/gpu",
                     "DeviceIDs": {"0": ["GPU-spare"]}}]}
        checkpoint = self.root / "checkpoint"
        checkpoint.write_text(json.dumps({"Data": data}))
        original = checkpoint.read_bytes()
        instance.cfg["checkpoint"] = str(checkpoint)
        hardware = {gpu: ["A100", "pci", "81920", "driver", "300", "1155", "1593"]
                    for gpu in ("GPU-current", "GPU-spare")}
        rows = [{"uid": "current", "uuid": "GPU-current"}]
        template = {"containers": [{"name": "vllm"}]}
        expected = driver.gpu_class(hardware["GPU-current"])
        with patch.object(instance, "get", return_value={"items": []}), \
                patch.object(instance, "container_state", return_value="absent"), \
                patch.object(instance, "processes", return_value={("GPU-current", "model")}), \
                patch.object(driver.capacity, "command", return_value="GPU-current,40000,0\nGPU-spare,1,0"):
            self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), set())
            self.assertEqual(driver.class_gpu_inventory(instance, rows, hardware, template, expected,
                                                       frozen_pool=set(hardware)), set(hardware))
            with patch.object(instance, "get", return_value={"items": [{"metadata": {"uid": "retired"}}]}):
                self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), {"GPU-spare"})
            with patch.object(instance, "container_state", return_value="running"):
                self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), {"GPU-spare"})
            with patch.object(instance, "processes", return_value={("GPU-current", "model"),
                                                                 ("GPU-spare", "foreign")}):
                with self.assertRaisesRegex(RuntimeError, "unavailable=GPU-spare"):
                    driver.class_gpu_inventory(instance, rows, hardware, template, expected,
                                               frozen_pool=set(hardware))
            data["PodDeviceEntries"][1]["PodUID"] = "unknown"
            self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), {"GPU-spare"})
            data["PodDeviceEntries"][1]["PodUID"] = "retired"
            data["PodDeviceEntries"][1]["ContainerName"] = "other-container"
            self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), {"GPU-spare"})
            data["PodDeviceEntries"][1]["ContainerName"] = "vllm"
            reference = instance.cfg.pop("binding")
            self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), {"GPU-spare"})
            proposal = self.root / "proposal.json"
            proposal.write_text(json.dumps({"version": "energyops-gpu-candidate-proposal-v1", "binding": bound}))
            confirmation = self.root / "confirmation.json"
            confirmation.write_text(json.dumps({"version": "energyops-gpu-candidate-confirmation-v1",
                                                 "confirmed": True, "proposal": project.ref(proposal)}))
            instance.cfg["gpuCandidateConfirmation"] = project.ref(confirmation)
            self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), set())
            fresh = copy.deepcopy(bound)
            fresh["rebinding"]["inspection"]["pods"] = []
            binding.write_text(json.dumps(fresh))
            instance.cfg["binding"] = project.ref(binding)
            self.assertEqual(driver.foreign_gpu_claims(instance, data, {"current"}), set())
            fresh["rebinding"]["inspection"]["pods"] = [
                {"uid": "retired", "gpuUUID": "GPU-spare", "container": "different-container"}]
            binding.write_text(json.dumps(fresh))
            instance.cfg["binding"] = project.ref(binding)
            with self.assertRaisesRegex(RuntimeError, "assignment identity differs"):
                driver.foreign_gpu_claims(instance, data, {"current"})
            binding.write_text(json.dumps(bound))
            instance.cfg["binding"] = reference
        self.assertEqual(checkpoint.read_bytes(), original)
        instance.cfg["binding"]["sha256"] = "f" * 64
        with self.assertRaisesRegex(RuntimeError, "checksum"):
            driver.foreign_gpu_claims(instance, data, {"current"})

    def test_gpu_count_preview_requires_explicit_acceptance_before_external_input_changes(self):
        path = self.root / "project.json"
        target = {"namespace": "test", "name": "model"}
        path.write_text(json.dumps({"version": "energyops-project-v1", "benchmark": "benchmark.json",
                                    "environment": {"context": "test", "target": target}}))
        instance = project.Project(path)
        instance.paths["profile"].parent.mkdir()
        instance.paths["profile"].write_text('{"digest":"profile-digest"}')
        before = path.read_bytes()
        devices = ["GPU-a", "GPU-b", "GPU-c", "GPU-d"]

        def cfg(runtime):
            return {"context": "test", "request": {"target": target, **runtime},
                    "gpuCandidateCount": instance.config["environment"]["gpuCandidateCount"]}

        def preview_command(*args):
            self.assertIn("-preview-gpus", args)
            project.save(Path(args[args.index("-output") + 1]), {
                "version": "energyops-gpu-candidate-proposal-v2", "candidateCount": 4,
                "gpuUUIDs": devices, "binding": {"profileDigest": "profile-digest",
                    "rebinding": {"inspection": {"hardware": {
                        gpu: ["A100", "pci", "81920", "driver", "300", "1155", "1593"]
                        for gpu in devices}}}}})

        output = io.StringIO()
        with patch.object(instance, "live_config", side_effect=cfg), \
                patch.object(instance, "command", side_effect=preview_command), \
                contextlib.redirect_stdout(output):
            proposal = instance.preview_gpu_candidates(
                {"qps": 10, "initialReplicas": 2, "allowedReplicas": [2]}, 4)
        self.assertIn(str(instance.binary), json.loads(output.getvalue())["nextCommand"])
        self.assertEqual(path.read_bytes(), before)
        self.assertNotIn("gpuCandidateCount", instance.config["environment"])
        with self.assertRaisesRegex(ValueError, "--accept"):
            instance.confirm_gpu_candidates(proposal, False)
        self.assertEqual(path.read_bytes(), before)
        with patch.object(instance, "command", side_effect=subprocess.CalledProcessError(1, ["binding"])), \
                self.assertRaises(subprocess.CalledProcessError):
            instance.confirm_gpu_candidates(proposal, True)
        self.assertEqual(path.read_bytes(), before)
        with patch.object(instance, "command") as command, contextlib.redirect_stdout(io.StringIO()):
            instance.confirm_gpu_candidates(proposal, True)
        self.assertNotIn("-execute", command.call_args.args)
        environment = json.loads(path.read_bytes())["environment"]
        self.assertEqual(environment["gpuCandidateCount"], 4)
        confirmed = json.loads(instance.resolve(environment["gpuCandidateConfirmation"]).read_bytes())
        self.assertEqual(confirmed["gpuUUIDs"], devices)
        self.assertTrue(confirmed["confirmed"])
        self.assertEqual(confirmed["proposal"], project.ref(proposal))
        self.assertEqual(confirmed["version"], "energyops-gpu-candidate-confirmation-v2")
        self.assertEqual(environment["gpuCandidateAuthorization"], "equivalent-class-count-v1")
        self.assertEqual(confirmed["gpuClass"], ["A100", "81920", "driver", "300", "1155", "1593"])

    def test_driver_rechecks_actual_pod_image_and_model_revision(self):
        instance = driver.Driver()
        revision = "a" * 40
        instance.cfg = {"container": "vllm", "runtimeImage": "runtime@sha256:" + "b" * 64}
        instance.benchmark = {"model": {"revision": revision}}
        container = {"name": "vllm", "image": instance.cfg["runtimeImage"], "args": ["--revision", revision]}
        pod = {"spec": {"containers": [container]}}
        instance.verify_model_pod(pod)
        container["args"] += ["--revision", "main"]
        with self.assertRaisesRegex(RuntimeError, "actual Pod"):
            instance.verify_model_pod(pod)
        container["args"] = ["--model", "/models/snapshots/" + revision]
        instance.verify_model_pod(pod)
        container["args"] = ["/models/snapshots/" + revision, "--served-model-name", "own-model"]
        instance.verify_model_pod(pod)
        container["args"] += ["--revision", "main"]
        with self.assertRaisesRegex(RuntimeError, "actual Pod"):
            instance.verify_model_pod(pod)
        container["args"] = ["--model=/models/snapshots/" + revision]
        instance.verify_model_pod(pod)
        container["image"] = "different-runtime"
        with self.assertRaisesRegex(RuntimeError, "actual Pod"):
            instance.verify_model_pod(pod)

    def test_validation_does_not_consume_attempt_and_retry_keeps_old_files(self):
        binary = self.root / "energyops"
        binary.write_bytes(b"fixture")
        directory = self.root / "round"
        parser = argparse.ArgumentParser()
        args = argparse.Namespace(round=None, output=directory, group="P", replicas=2, qps=1,
                                  grant_seconds=1800, execute=False, retry_failed=False)
        cfg = {"request": {}}
        ok = subprocess.CompletedProcess([], 0, stdout="{}", stderr="")
        with patch.object(runner.subprocess, "run", return_value=ok), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            runner.fixed_load_groups(args, parser, binary, copy.deepcopy(cfg))
            self.assertFalse((directory / "P.input.json").exists())
            args.round, args.output, args.execute = directory, None, True

            def attempt(command, result, progress):
                output = Path(command[command.index("-output") + 1])
                output.mkdir()
                (output / "evidence.txt").write_text(str(output))
                return 1

            with patch.object(runner, "run_live", side_effect=attempt):
                with self.assertRaises(SystemExit):
                    runner.fixed_load_groups(args, parser, binary, copy.deepcopy(cfg))
                original = (directory / "P/evidence.txt").read_bytes()
                with self.assertRaises(SystemExit):
                    runner.fixed_load_groups(args, parser, binary, copy.deepcopy(cfg))
                args.retry_failed = True
                with self.assertRaises(SystemExit):
                    runner.fixed_load_groups(args, parser, binary, copy.deepcopy(cfg))
            index = json.loads((directory / "attempts.json").read_bytes())
            self.assertEqual(len(index["P"]), 2)
            self.assertNotEqual(index["P"][0]["path"], index["P"][1]["path"])
            self.assertEqual((directory / "P/evidence.txt").read_bytes(), original)
            self.assertTrue(all(entry["status"] == "failed" for entry in index["P"]))
            args.group = "V"
            with self.assertRaises(SystemExit):
                runner.fixed_load_groups(args, parser, binary, copy.deepcopy(cfg))
            self.assertFalse((directory / "V.input.json").exists())
            args.group = "P"
            cfg["changed"] = True
            with self.assertRaises(SystemExit):
                runner.fixed_load_groups(args, parser, binary, cfg)

    def test_release_contains_the_binaries_and_tracked_runtime_files_only(self):
        binaries = [self.root / name for name in ("energyops", "cpca-meter")]
        for binary in binaries:
            binary.write_bytes(b"fixture")
        output = self.root / "release"
        text = self.root / "LICENSE"
        text.write_text("terms")
        licenses = {"example.com/module/LICENSE": text}
        manifest = release.build(output, binaries, "test", licenses)
        files = {p.relative_to(output).as_posix() for p in output.rglob("*") if p.is_file()}
        tracked = set(release.git("ls-files", "-z").split("\0"))
        self.assertEqual(files - tracked, {"bin/energyops", "bin/cpca-meter", "release.json",
                                           "third-party-licenses/example.com/module/LICENSE"})
        self.assertEqual(set(manifest["sha256"]), files - {"release.json"})
        # Each of these is read by a script at run time or required by a license.
        for name in ("scripts/energyops-project.py", "scripts/label-workload-classes.py",
                     "scripts/lib/energyops_bench/matrix.py",
                     "scripts/lib/energyops_aibrix_solver/NOTICE",
                     "deploy/energyops/observability/gpu-scrape.json",
                     "examples/energyops/project.json", "showcase-dashboard/package.json",
                     "ARCHITECTURE.md", "LICENSE"):
            self.assertIn(name, files)
        self.assertFalse([name for name in files if "/tests/" in name or name.endswith(".go")])
        with self.assertRaises(FileExistsError):
            release.build(output, binaries, "test", licenses)
        with self.assertRaisesRegex(ValueError, "including energyops"):
            release.build(self.root / "other", binaries[1:], "test", licenses)

    def test_release_passes_on_the_license_texts_of_the_compiled_modules(self):
        module = self.root / "module"
        for name in ("LICENSE", "NOTICE.txt", "SQLITE-LICENSE", "license.go", "README.md",
                     "unused/LICENSE", "forked/LICENSE.other", "forked/package/code.go"):
            (module / name).parent.mkdir(parents=True, exist_ok=True)
            (module / name).write_text(name)
        packages = [("example.com/module", str(module), str(module / "forked/package"))]
        self.assertEqual(release.license_texts(packages), {
            f"example.com/module/{name}": module / name
            for name in ("LICENSE", "NOTICE.txt", "SQLITE-LICENSE", "forked/LICENSE.other")})
        bare = self.root / "bare"
        bare.mkdir()
        with self.assertRaisesRegex(ValueError, "no license file found for example.com/bare"):
            release.license_texts(packages + [("example.com/bare", str(bare), str(bare))])

    @unittest.skipUnless(shutil.which("go"), "Go not installed")
    def test_release_finds_the_licenses_of_go_and_of_every_module(self):
        texts = release.license_texts(release.compiled_packages())
        self.assertIn("go/LICENSE", texts)
        self.assertIn("modernc.org/sqlite/LICENSE", texts)

    def test_completed_groups_do_not_fail_when_comparison_is_unqualified(self):
        binary = self.root / "energyops"
        binary.write_bytes(b"fixture")
        directory = self.root / "round"
        args = argparse.Namespace(round=None, output=directory, group="all", replicas=2, qps=1,
                                  grant_seconds=1800, execute=True, retry_failed=False)
        seen = []

        def attempt(command, result, progress):
            output = Path(command[command.index("-output") + 1])
            output.mkdir()
            seen.append(output.name)
            (output / "summary.json").write_text(json.dumps({"phase": "finished", "group": output.name}))
            return 0

        comparison = {"measurementGatesPass": False, "requestGatesPass": True}
        report_stub = argparse.Namespace(format_fixed_load_row=lambda _: "",
                                         format_fixed_load_comparison=lambda _: "",
                                         fixed_load_comparison_result=lambda _: (comparison, None))
        with patch.object(runner.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), \
                patch.object(runner, "run_live", side_effect=attempt), \
                patch.object(runner, "comparison_report", return_value=report_stub), \
                patch.object(runner, "refresh_presentation"), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            result = runner.fixed_load_groups(args, argparse.ArgumentParser(), binary, {"request": {}})
        self.assertEqual(result, 0)
        self.assertEqual(seen, ["P", "F", "K"])
        self.assertFalse(json.loads((directory / "comparison.json").read_bytes())["measurementGatesPass"])

    def test_presentation_errors_and_timeout_do_not_block_any_group(self):
        for error in (subprocess.CalledProcessError(1, ["export"]),
                      subprocess.TimeoutExpired(["export"], 60)):
            with self.subTest(error=type(error).__name__):
                directory = self.root / type(error).__name__
                binary = self.root / "energyops"
                binary.write_bytes(b"fixture")
                args = argparse.Namespace(round=None, output=directory, group="all", replicas=2, qps=1,
                                          grant_seconds=1800, execute=True, retry_failed=False)
                seen = []
                exports = []

                def attempt(command, result, progress):
                    output = Path(command[command.index("-output") + 1])
                    output.mkdir()
                    seen.append(output.name)
                    (output / "summary.json").write_text(json.dumps({"group": output.name}))
                    return 0

                def command(argv, **kwargs):
                    if "energyops-export-fixed-load.py" in argv[1]:
                        exports.append(argv)
                        raise error
                    return subprocess.CompletedProcess(argv, 0)

                stub = argparse.Namespace(format_fixed_load_row=lambda _: "", fixed_load_comparison_result=lambda _: ({
                    "measurementGatesPass": False, "requestGatesPass": True}, None),
                    format_fixed_load_comparison=lambda _: "")
                with patch.object(runner.subprocess, "run", side_effect=command), \
                        patch.object(runner, "run_live", side_effect=attempt), \
                        patch.object(runner, "comparison_report", return_value=stub), \
                        contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(runner.fixed_load_groups(
                        args, argparse.ArgumentParser(), binary, {"request": {}}), 0)
                self.assertEqual(seen, ["P", "F", "K"])
                self.assertEqual(len(exports), 3)
                self.assertEqual(json.loads((directory / "presentation-status.json").read_bytes())["status"],
                                 "failed")
                self.assertTrue(all(v[-1]["status"] == "succeeded"
                                    for v in json.loads((directory / "attempts.json").read_bytes()).values()))

    def test_snapshot_ignores_live_frontend_changes_but_refuses_runtime_tampering(self):
        source = self.root / "source"
        scripts = source / "scripts"
        scripts.mkdir(parents=True)
        (scripts / "lib").mkdir(parents=True, exist_ok=True)
        core = scripts / "lib/energyops_fixed_load_comparison.py"
        core.write_text("original comparison")
        display = scripts / "lib/energyops_fixed_load_visualization.py"
        display.write_text("original display")
        binary = self.root / "energyops"
        binary.write_bytes(b"binary")
        binary.chmod(0o755)
        runtime = project.energyops_runtime
        with patch.object(runtime.subprocess, "check_output", return_value="revision\n"):
            frozen = runtime.create(source, binary, self.root / "runtime")
        expected = runtime.source_hashes(frozen, frozen / "bin/energyops")
        core.write_text("next backend release")
        display.write_text("next frontend release")
        runtime.verify(frozen)
        self.assertEqual(expected, runtime.source_hashes(frozen, frozen / "bin/energyops"))
        with self.assertRaises(FileExistsError):
            runtime.create(source, binary, frozen)
        frozen_display = frozen / "scripts/lib" / display.name
        frozen_display.chmod(0o644)
        frozen_display.write_text("updated optional export")
        runtime.verify(frozen)
        self.assertEqual(expected, runtime.source_hashes(frozen, frozen / "bin/energyops"))
        directory = self.root / "round"
        args = argparse.Namespace(round=None, output=directory, group="all", replicas=2, qps=1,
                                  grant_seconds=1800, execute=True, retry_failed=False)
        seen = []

        def attempt(command, result, progress):
            self.assertEqual(Path(command[0]), frozen / "bin/energyops")
            output = Path(command[command.index("-output") + 1])
            output.mkdir()
            seen.append(output.name)
            (output / "summary.json").write_text(json.dumps({"group": output.name}))
            if output.name == "P":
                core.write_text("concurrent backend publication")
                display.write_text("concurrent frontend publication")
            return 0

        stub = argparse.Namespace(format_fixed_load_row=lambda _: "", fixed_load_comparison_result=lambda _: ({
            "measurementGatesPass": True, "requestGatesPass": True}, None), format_fixed_load_comparison=lambda _: "")
        with patch.object(runner, "ROOT", frozen), \
                patch.object(runner.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), \
                patch.object(runner, "run_live", side_effect=attempt), \
                patch.object(runner, "comparison_report", return_value=stub), \
                patch.object(runner, "refresh_presentation"), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(runner.fixed_load_groups(
                args, argparse.ArgumentParser(), frozen / "bin/energyops", {"request": {}}), 0)
        self.assertEqual(seen, ["P", "F", "K"])
        self.assertEqual(json.loads((directory / "round.json").read_bytes())["runtime"]["id"],
                         str(frozen / "runtime.json"))
        frozen_core = frozen / "scripts/lib" / core.name
        frozen_core.chmod(0o644)
        frozen_core.write_text("changed comparison")
        with self.assertRaisesRegex(ValueError, "runtime changed"):
            runtime.verify(frozen)
        self.assertNotEqual(expected, runtime.source_hashes(frozen, frozen / "bin/energyops"))


class PartialComparisonTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.paths = {}
        for group in ("P", "F", "K"):
            folder = self.root / group
            folder.mkdir()
            energy = 100 if group == "P" else 200
            cfg = {"group": group, "comparisonID": "round", "request": {
                "runID": group, "initialReplicas": 2, "qps": 1, "taskSeconds": 180, "drainSeconds": 30},
                "protocol": {"maxReadSkew": 1e9, "sampleInterval": 2e9}}
            summary = {"sourceMode": "live", "group": group, "comparisonID": "round",
                       "comparisonDigest": "common", "formalTraceID": "trace", "formalRequests": 1,
                       "gpuUUIDs": ["GPU-one"], "templateDigest": "common", "energyScope": report.RESIDENT_SCOPE,
                       "energyValid": True, "chainPass": True, "cleanupComplete": True, "sloPass": True,
                       "energyJ": energy, "energyLowerJ": energy - 10, "energyUpperJ": energy + 10,
                       "serverOutputTokens": 100, "joulesPerOutputToken": energy / 100,
                       "replicaGPUEnergy": [{"gpuUUID": "GPU-one", "lowerJ": energy - 10, "upperJ": energy + 10}],
                       "tokenLifecycles": [{"uid": "pod", "delta": 100}],
                       "quality": {"expected": 1, "completed": 1, "pending": 0, "rollingPass": True,
                                   "successRate": 1, "goodputRate": 1},
                       "decision": None, "finalReplicas": 2,
                       "nativeReleasedAt": "2026-11-11T00:00:01Z", "nativeFrozenAt": "2026-11-11T00:03:00Z",
                       "windowStartedAt": "2026-11-11T00:00:00Z", "windowEndedAt": "2026-11-11T00:03:30Z"}
            files = {"summary.json": summary, "input.json": cfg, "formal-boundary.json": {
                "formalTraceID": "trace", "loadReset": False, "formalOffsetSeconds": 0},
                "preflight.json": {"formalTraceSHA256": "trace"}}
            for name, value in files.items():
                (folder / name).write_text(json.dumps(value))
            (folder / "formal-trace-index.jsonl").write_text('{"requestID":"formal-one","atSeconds":1}\n')
            (folder / "requests.jsonl").write_text('{"requestID":"formal-one","scheduledAtSeconds":1}\n')
            self.paths[group] = folder / "summary.json"

    def test_partial_pairs_do_not_require_the_missing_baseline(self):
        for baseline in ("F", "K"):
            value = report.compare_fixed_load([self.paths["P"], self.paths[baseline]])
            self.assertTrue(value["measurementGatesPass"])
            self.assertTrue(value["requestGatesPass"])
            self.assertEqual(set(value["pVersusBaselines"]), {baseline})
            self.assertEqual(value["pVersusBaselines"][baseline]["energyReductionPercent"], 50)

    def boundary_evidence(self):
        t0 = dt.datetime(2026, 11, 11, tzinfo=dt.timezone.utc)
        at = lambda seconds: (t0 + dt.timedelta(seconds=seconds)).isoformat()
        for i, path in enumerate(self.paths.values()):
            summary = json.loads(path.read_bytes())
            summary.update(t0=at(0), windowStartedAt=at(-1.8),
                           windowEndedAt=at(244.6 + i * 0.1),
                           acquisitionBoundary={"version": "fixed-load-acquisition-boundary-v1",
                                                "baselineCompletedAt": at(-0.2),
                                                "finalSampleStartedAt": at(243 + i * 0.1)})
            path.write_text(json.dumps(summary))
            cfg_path = path.parent / "input.json"
            cfg = json.loads(cfg_path.read_bytes())
            cfg["request"]["drainSeconds"] = 60
            cfg["protocol"].update(maxReadSkew=2e9, maxSourceAge=10e9)
            cfg_path.write_text(json.dumps(cfg))
            boundary_path = path.parent / "formal-boundary.json"
            boundary = json.loads(boundary_path.read_bytes())
            boundary.update(t0=at(0), stopAt=at(180))
            boundary_path.write_text(json.dumps(boundary))

    def test_acquisition_edges_are_audited_not_treated_as_protocol_overrun(self):
        self.boundary_evidence()
        value = report.compare_fixed_load(list(self.paths.values()))
        self.assertTrue(value["measurementGatesPass"])
        self.assertGreater(value["acquisitionWindows"]["P"]["actualSeconds"], 246)
        self.assertAlmostEqual(value["acquisitionWindows"]["P"]["finalReadSeconds"], 1.6, places=5)
        self.assertEqual(value["acquisitionWindows"]["P"]["protocolSeconds"], 240)
        path = self.paths["F"]
        summary = json.loads(path.read_bytes())
        del summary["acquisitionBoundary"]
        path.write_text(json.dumps(summary))
        value = report.compare_fixed_load([self.paths["P"], path])
        self.assertFalse(value["measurementGatesPass"])
        self.assertIsNone(value["pVersusBaselines"]["F"]["energyReductionPercent"])

    def test_boundary_evidence_does_not_hide_early_stale_or_slow_samples(self):
        for field, timestamp in (
                ("finalSampleStartedAt", "2026-11-11T00:03:59Z"),
                ("finalSampleStartedAt", "2026-11-11T00:04:11Z"),
                ("baselineCompletedAt", "2026-11-11T00:00:01Z"),
                ("baselineCompletedAt", "2026-11-10T23:59:49Z")):
            with self.subTest(field=field, timestamp=timestamp):
                self.boundary_evidence()
                path = self.paths["F"]
                summary = json.loads(path.read_bytes())
                summary["acquisitionBoundary"][field] = timestamp
                path.write_text(json.dumps(summary))
                value = report.compare_fixed_load([self.paths["P"], path])
                self.assertFalse(value["measurementGatesPass"])

    def test_bad_k_does_not_disqualify_good_p_f_and_bad_trace_is_rejected(self):
        path = self.paths["K"]
        summary = json.loads(path.read_bytes())
        summary["quality"]["goodputRate"] = 0.5
        summary["sloPass"] = False
        path.write_text(json.dumps(summary))
        value = report.compare_fixed_load(list(self.paths.values()))
        self.assertFalse(value["requestGatesPass"])
        self.assertTrue(value["pVersusBaselines"]["F"]["requestGatesPass"])
        self.assertEqual(value["pVersusBaselines"]["F"]["energyReductionPercent"], 50)
        self.assertIsNone(value["pVersusBaselines"]["K"]["energyReductionPercent"])
        (path.parent / "requests.jsonl").write_text('{"requestID":"formal-one","scheduledAtSeconds":2}\n')
        with self.assertRaisesRegex(ValueError, "IDs/times"):
            report.compare_fixed_load([self.paths["P"], path])
        bundle = report.fixed_load_result_bundle(list(self.paths.values()))
        self.assertIn("comparisonError", bundle)
        self.assertEqual(set(bundle["comparison"]["pVersusBaselines"]), {"F"})
        self.assertEqual(bundle["comparison"]["pVersusBaselines"]["F"]["energyReductionPercent"], 50)
        self.assertFalse(bundle["comparison"]["measurementGatesPass"])


@unittest.skipUnless(os.environ.get("ENERGYOPS_TEST_BINARY"), "requires built Go CLI")
class BoundProjectIntegrationTests(unittest.TestCase):
    def test_new_matrix_profile_can_be_bound_and_fully_validated_using_only_api_reads(self):
        import test_energyops_capacity_search
        import energyops_controller_profile

        fixture = test_energyops_capacity_search.CapacityRunnerTests()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        root = fixture.root
        revision, image = "a" * 40, "vllm@sha256:" + "b" * 64
        fixture.config["model"].update(revision=revision, runtimeImage=image)
        fixture.config["workload"]["manifest"] = str(root / "manifest.json")
        fixture.config["capacitySearch"]["maxQPS"] = 8
        for layout in fixture.config["layouts"]:
            layout["endpoints"] = [{"url": f"http://10.1.0.{i+1}:8000", "identity": f"pod-{i}"}
                                   for i in range(layout["replicas"])]
        fixture.enable_matrix([1.5, 2, 2.75])
        fixture.scaled_run({1: 2.6, 2: 5.1})
        exported, sealed = root / "export.json", root / "controller.json"
        energyops_controller_profile.export_profile(root / "scaled-run", exported)
        binary = os.environ["ENERGYOPS_TEST_BINARY"]
        subprocess.run([binary, "fixed-load-profile-import", "-input", str(exported),
                        "-sha256", project.ref(exported)["sha256"], "-output", str(sealed)],
                       capture_output=True, check=True)
        deployment = {"apiVersion": "apps/v1", "kind": "Deployment",
                      "metadata": {"name": "model", "namespace": "test", "uid": "declared-uid"},
                      "spec": {"replicas": 2, "selector": {"matchLabels": {"app": "model"}},
                               "template": {"metadata": {"labels": {"app": "model"}},
                                            "spec": {"containers": [{"name": "vllm", "image": image,
                                                                     "args": ["--revision", revision]}]}}}}
        service = {"apiVersion": "v1", "kind": "Service",
                   "metadata": {"name": "model", "namespace": "test", "uid": "service"},
                   "spec": {"selector": {"app": "model"}}}
        sets = {"apiVersion": "apps/v1", "kind": "ReplicaSetList", "items": [{
            "metadata": {"name": "rs", "namespace": "test", "uid": "rs", "ownerReferences": [
                {"kind": "Deployment", "uid": "declared-uid", "controller": True}]}}]}
        pods = {"apiVersion": "v1", "kind": "PodList", "items": [{
            "metadata": {"name": f"pod-{i}", "namespace": "test", "uid": f"pod-{i}",
                         "ownerReferences": [{"kind": "ReplicaSet", "uid": "rs", "controller": True}]},
            "spec": {**deployment["spec"]["template"]["spec"], "nodeName": "local"},
            "status": {"podIP": f"10.1.0.{i+1}"}} for i in range(2)]}
        calls = []

        class API(BaseHTTPRequestHandler):
            def do_GET(self):
                calls.append(self.path)
                value = (deployment if "/deployments/" in self.path else sets if "/replicasets" in self.path
                         else pods if "/pods" in self.path else service)
                raw = json.dumps(value).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), API)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            kubeconfig = root / "kubeconfig"
            kubeconfig.write_text(json.dumps({
                "apiVersion": "v1", "kind": "Config", "current-context": "test",
                "clusters": [{"name": "test", "cluster": {"server": f"http://127.0.0.1:{server.server_port}"}}],
                "users": [{"name": "test", "user": {}}],
                "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}]}))
            config = {"version": "energyops-project-v1", "benchmark": "config.json",
                      "environment": {"kubeconfig": "kubeconfig", "context": "test",
                                      "target": {"clusterID": "test", "namespace": "test", "name": "model"},
                                      "service": "model", "node": "local", "container": "vllm",
                                      "checkpoint": "checkpoint", "drainDirectory": "exits",
                                      "dcgmURL": "http://127.0.0.1:9/metrics", "exitTimeoutSeconds": 120,
                                      "meter": {"url": "http://127.0.0.1:9", "meterID": "meter",
                                                "scopeID": "scope"}},
                      "experiment": {"seed": 42},
                      "paths": {"profile": "controller.json"}}
            path = root / "project.json"
            path.write_text(json.dumps(config))
            instance = project.Project(path, binary)
            instance.command = lambda *args: subprocess.run(
                [str(arg) for arg in args], capture_output=True, text=True, check=True)
            args = argparse.Namespace(qps=1.5, replicas=2, allowed_replicas=[1, 2],
                                      round=None, group="P", execute=False, retry_failed=False)
            subprocess.run(
                [sys.executable, str(Path(project.__file__)), "--project", str(path),
                 "--binary", binary, "run", "--qps", "1.5", "--replicas", "2",
                 "--allowed-replicas", "1", "2"],
                capture_output=True, text=True, check=True)
            directory, = (p for p in (root / "runs/experiments").iterdir() if p.is_dir())
            live = json.loads(next((root / "state").glob("live-*.json")).read_bytes())
            self.assertTrue(live["binding"]["sha256"])
            # The dynamic and the AIBrix entry accept the same bound configuration as it is.
            bound, stages, plan = root / "bound.json", root / "stages.json", root / "aibrix-plan.json"
            bound.write_text(json.dumps(live))
            stages.write_text(json.dumps([
                {"name": "low", "durationSeconds": 60, "startQps": 1.5, "endQps": 1.5},
                {"name": "ramp", "durationSeconds": 60, "startQps": 1.5, "endQps": 3}]))
            for script, *arguments in (
                    ("energyops-dynamic-load.py", "--config", bound, "--qps-stages", stages,
                     "--binary", binary, "--output", root / "dynamic"),
                    ("energyops-aibrix.py", "plan-profile", "--config", bound, "--input-tokens", 3,
                     "--output-tokens", 20, "--rates", 1, "--output", plan),
                    ("energyops-aibrix.py", "collect-profile", "--config", bound, "--plan", plan,
                     "--input-tokens", 3, "--output-tokens", 20, "--qps", 1,
                     "--binary", binary, "--output", root / "cell")):
                with self.subTest(script=script, command=arguments[0]):
                    checked = subprocess.run(
                        [sys.executable, str(project.ROOT / "scripts" / script), *map(str, arguments)],
                        capture_output=True, text=True)
                    self.assertEqual(checked.returncode, 0, checked.stderr)
            self.assertEqual(live["request"]["target"]["uid"], "declared-uid")
            self.assertEqual(live["request"]["qps"], 1.5)
            self.assertEqual(live["request"]["allowedReplicas"], [1, 2])
            self.assertFalse((root / "live.json").exists())
            self.assertFalse((directory / "P.input.json").exists())
            sealed_round = (directory / "round.json").read_bytes()
            self.assertEqual(json.loads(sealed_round)["config"]["request"]["qps"], 1.5)
            self.assertEqual(len(calls), 4)
            self.assertTrue(all(any(resource in p for resource in
                                   ("/deployments/", "/services/", "/replicasets", "/pods")) for p in calls))
            args.round, args.qps, args.replicas, args.allowed_replicas = directory, None, None, None
            with contextlib.redirect_stdout(io.StringIO()):
                instance.run(args)
            self.assertEqual((directory / "round.json").read_bytes(), sealed_round)
            self.assertEqual(len(calls), 4)
            args.qps = 2
            with self.assertRaisesRegex(ValueError, "sealed"):
                instance.run(args)
            args.qps, args.group = None, "F"
            with contextlib.redirect_stdout(io.StringIO()):
                instance.run(args)
            self.assertEqual((directory / "round.json").read_bytes(), sealed_round)
            changed = path.read_bytes()
            modified = json.loads(changed)
            modified["environment"]["node"] = "different-node"
            path.write_text(json.dumps(modified))
            with self.assertRaises(subprocess.CalledProcessError):
                instance.run(args)
            path.write_bytes(changed)
            (root / "live.json").write_text('{"obsolete":"must not be read or overwritten"}')
            obsolete = (root / "live.json").read_bytes()
            args.round, args.qps, args.replicas, args.group = None, 2, 2, "P"
            with contextlib.redirect_stdout(io.StringIO()):
                instance.run(args)
            rounds = [p for p in (root / "runs/experiments").iterdir() if p.is_dir()]
            self.assertEqual(len(rounds), 2)
            other, = (p for p in rounds if p != directory)
            request = json.loads((other / "round.json").read_bytes())["config"]["request"]
            self.assertEqual(request["qps"], 2)
            self.assertEqual(request["allowedReplicas"], [2])
            self.assertEqual((root / "live.json").read_bytes(), obsolete)
            self.assertEqual((directory / "round.json").read_bytes(), sealed_round)
            self.assertEqual(len(calls), 8)
            args.qps, args.replicas = 2.75, 1
            with contextlib.redirect_stdout(io.StringIO()):
                instance.run(args)
            rounds = [p for p in (root / "runs/experiments").iterdir() if p.is_dir()]
            self.assertEqual(len(rounds), 3)
            promoted, = (p for p in rounds if p not in (directory, other))
            request = json.loads((promoted / "round.json").read_bytes())["config"]["request"]
            self.assertEqual(request["qps"], 2.75)
            self.assertEqual(request["initialReplicas"], 2)
            self.assertEqual(request["allowedReplicas"], [1, 2])
            self.assertEqual(len(calls), 12)
            args.qps, args.replicas = 5.25, 2
            with contextlib.redirect_stdout(io.StringIO()), self.assertRaises(subprocess.CalledProcessError):
                instance.run(args)
            self.assertEqual(len([p for p in (root / "runs/experiments").iterdir() if p.is_dir()]), 3)
            self.assertEqual(len(calls), 12)
            admissions = [json.loads(p.read_bytes()) for p in (root / "state").glob("admission-*.json")]
            refused, = (a for a in admissions if a["outcome"] == "refuse")
            self.assertEqual(refused["reason"], "load-exceeds-max-replica-capacity")
            live["request"]["qps"] = 1.2345
            bad = root / "unmeasured.json"
            bad.write_text(json.dumps(live))
            fallback = subprocess.run([binary, "fixed-load-live", "-input", str(bad)],
                                      capture_output=True, text=True)
            self.assertEqual(fallback.returncode, 0, fallback.stderr)
            self.assertEqual(len(calls), 12)
            args.qps, args.replicas, args.allowed_replicas = 1.2345, 2, [1, 2]
            with contextlib.redirect_stdout(io.StringIO()):
                instance.run(args)
            rounds = [p for p in (root / "runs/experiments").iterdir() if p.is_dir()]
            self.assertEqual(len(rounds), 4)
            unmeasured, = (p for p in rounds if p not in (directory, other, promoted))
            request = json.loads((unmeasured / "round.json").read_bytes())["config"]["request"]
            self.assertEqual(request["qps"], 1.2345)
            self.assertEqual(request["initialReplicas"], 2)
            self.assertEqual(request["allowedReplicas"], [1, 2])
            self.assertEqual(len(calls), 16)
            instance.config["experiment"]["drainSeconds"] = 60
            before = (root / "controller.json").read_bytes()
            live = instance.live_config({"qps": 1.2345, "initialReplicas": 2, "allowedReplicas": [1, 2]})
            self.assertEqual(live["request"]["drainSeconds"], 60)
            self.assertEqual(live["protocol"]["drain"], 60_000_000_000)
            self.assertEqual(live["protocol"]["requestTimeout"],
                             json.loads(before)["benchmark"]["identity"]["protocol"]["requestTimeoutSeconds"]
                             * 1_000_000_000)
            self.assertEqual((root / "controller.json").read_bytes(), before)
            common = json.loads(path.read_bytes())
            common["environment"]["nativeKeda"] = {
                "serverAddress": "http://metrics.test:9090", "metricJob": "model-queue",
                "threshold": 1, "pollingSeconds": 15, "upStabilizationSeconds": 0,
                "downStabilizationSeconds": 60, "upPods": 1, "upPeriodSeconds": 15,
                "downPods": 1, "downPeriodSeconds": 60, "metricMaxAgeSeconds": 10}
            path.write_text(json.dumps(common))
            admitted_before = len(list((root / "state").glob("admission-*.json")))
            previous_rounds = {p for p in (root / "runs/experiments").iterdir() if p.is_dir()}
            for group in ("F", "K", "all"):
                subprocess.run(
                    [sys.executable, str(Path(project.__file__)), "--project", str(path),
                     "--binary", binary, "run", "--group", group, "--qps",
                     "2.75" if group == "all" else "5.25", "--replicas", "2",
                     "--allowed-replicas", "1", "2"],
                    capture_output=True, text=True, check=True)
                rounds = {p for p in (root / "runs/experiments").iterdir() if p.is_dir()}
                new, = rounds - previous_rounds
                cfg = json.loads((new / "round.json").read_bytes())["config"]
                self.assertEqual(cfg["request"]["allowedReplicas"], [1, 2])
                self.assertEqual(cfg["request"]["initialReplicas"], 2)
                for arm in (("P", "F", "K") if group == "all" else (group,)):
                    validation, = new.glob("plans/*/" + arm + ".validation.json")
                    self.assertEqual(json.loads(validation.read_bytes())["returncode"], 0)
                previous_rounds = rounds
            refused = subprocess.run(
                [sys.executable, str(Path(project.__file__)), "--project", str(path),
                 "--binary", binary, "run", "--group", "all", "--qps", "5.25", "--replicas", "2",
                 "--allowed-replicas", "1", "2"], capture_output=True, text=True)
            self.assertNotEqual(refused.returncode, 0)
            rejected, = {p for p in (root / "runs/experiments").iterdir() if p.is_dir()} - previous_rounds
            validation, = rejected.glob("plans/*/P.validation.json")
            self.assertNotEqual(json.loads(validation.read_bytes())["returncode"], 0)
            self.assertFalse(list(rejected.glob("*/summary.json")))
            self.assertTrue(all(any(resource in p for resource in
                                   ("/deployments/", "/services/", "/replicasets", "/pods")) for p in calls))
            self.assertEqual(len(list((root / "state").glob("admission-*.json"))), admitted_before)
            self.assertEqual((root / "controller.json").read_bytes(), before)
        finally:
            server.shutdown()
            thread.join()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
