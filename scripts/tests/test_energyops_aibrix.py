import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import datetime as dt
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import energyops_aibrix as aibrix
import energyops_runtime
import energyops_aibrix_collection as collection


def launcher():
    spec = importlib.util.spec_from_file_location("aibrix_cli_test", (Path(__file__).resolve().parents[1] / ("energyops-aibrix.py")))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class AIBrixTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = {
            "manifest": {"id": "/frozen/manifest.json", "sha256": "a" * 64},
            "lifecycleScript": {"id": "/frozen/lifecycle.py", "sha256": "b" * 64},
            "servedModel": "qwen-test", "runtimeImage": "vllm@sha256:test",
            "node": "gpu-node", "container": "vllm", "maxReplicas": 4,
            "request": {"target": {"namespace": "test", "name": "qwen", "uid": "uid"},
                        "qps": 12, "initialReplicas": 4, "allowedReplicas": [1, 2, 3, 4],
                        "taskSeconds": 180, "windowSeconds": 180, "drainSeconds": 30},
            "protocol": {"requestTimeout": 60_000_000_000, "maxInflight": 1024,
                         "maxSendLag": 100_000_000, "queueBlocks": 3,
                         "maxQueueGrowth": 0.1, "sampleInterval": 5_000_000_000},
            "slo": {"minRequests": 10, "ttftP99MaxMs": 200, "tpotP99MaxMs": 30,
                    "minCompletionRate": 1.0, "minGoodputRate": 1.0},
        }
        self.template = {"metadata": {"labels": {"app": "qwen"}}, "spec": {"containers": []}}
        self.hardware = ["GPU-test", "24000", "driver", "300", "1000", "1000"]

    def write(self, name, value):
        path = self.root / name
        path.write_text(json.dumps(value))
        return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}

    def fixture(self):
        plan = aibrix.profile_plan(self.config, [128, 256], [64, 256], [10, 20], 60)
        refs = []
        for i, point in enumerate(plan["cells"]):
            start = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
            records = [
                {"requestID": str(n), "success": True, "inputTokens": point["inputTokens"],
                 "outputTokens": point["outputTokens"], "ttftMs": 100, "tpotMs": 20, "sendLagMs": 1,
                 "scheduledAtSeconds": (n + .5) / point["qps"],
                 "finishedAt": (start + dt.timedelta(seconds=(n + .5) / point["qps"] + 1)).isoformat()}
                for n in range(round(point["qps"] * 60))]
            raw = self.write(f"records-{i}.json", records)
            queues = self.write(f"queues-{i}.json", [
                {"atSeconds": n, "waiting": 0, "replicas": 1} for n in range(0, 61, 5)])
            refs.append(self.write(f"cell-{i}.json", {
                "version": "energyops-aibrix-profile-cell-v1", "planSHA256": aibrix.digest(plan),
                "replicas": 1, "servingContract": plan["servingContract"], **point,
                "deploymentTemplateSHA256": aibrix.digest(self.template),
                "hardwareClass": self.hardware, "requests": raw, "measurementSeconds": 60,
                "expectedRequests": len(records), "pendingRequests": 0, "queueSamples": queues,
                "windowStartedAt": start.isoformat(),
                "windowEndedAt": (start + dt.timedelta(seconds=60)).isoformat(),
                "queuesStable": True, "cleanupComplete": True,
            }))
        profile = aibrix.import_profile(plan, refs, gpu="test-gpu", cost=1.0)
        ref = self.write("profile.json", profile)
        self.config["aibrix"] = {
            "profile": ref, "strategy": aibrix.POLICY, "lengthPolicy": "completed-upper-bin-v1",
            "sliceFactor": 4, "intervalSeconds": 15}
        return plan, refs, profile

    def test_pinned_solver_bytes_and_real_solver_replicas(self):
        self.fixture()
        controller = aibrix.Controller(self.config)
        for qps, expected in ((12, 1), (20, 1), (20.5, 2), (60, 3), (80, 4)):
            with self.subTest(qps=qps):
                result = controller.solve(qps, [{"inputTokens": 100, "outputTokens": 40}])
                self.assertEqual(result["targetReplicas"], expected)
                self.assertEqual(result["objective"], "gpu-cost")
        with self.assertRaisesRegex(ValueError, "exceeds the granted"):
            controller.solve(81, [{"inputTokens": 100, "outputTokens": 40}])

    def test_incomplete_or_failed_matrix_is_never_filled_from_legacy(self):
        plan, refs, _ = self.fixture()
        with self.assertRaisesRegex(ValueError, "incomplete"):
            aibrix.import_profile(plan, refs[:1], gpu="test-gpu", cost=1)
        for ref in refs:
            path = Path(ref["id"])
            cell = json.loads(path.read_bytes())
            cell["queuesStable"] = False
            ref.update(self.write(path.name, cell))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            aibrix.import_profile(plan, refs, gpu="test-gpu", cost=1)

    def test_raw_evidence_tampering_and_model_or_slo_changes_are_rejected(self):
        _, refs, profile = self.fixture()
        for field in ("servedModel", "runtimeImage"):
            config = copy.deepcopy(self.config)
            config[field] += "-changed"
            with self.assertRaisesRegex(ValueError, "matching"):
                aibrix.validate_profile(profile, config)
        config = copy.deepcopy(self.config)
        config["slo"]["ttftP99MaxMs"] = 300
        with self.assertRaisesRegex(ValueError, "matching"):
            aibrix.validate_profile(profile, config)
        sample = json.loads(Path(refs[0]["id"]).read_bytes())
        Path(sample["requests"]["id"]).write_text("[]")
        with self.assertRaisesRegex(ValueError, "checksum"):
            aibrix.validate_profile(profile, self.config)

    def test_p99_not_mean_and_actual_token_lengths_gate_profile(self):
        plan, refs, _ = self.fixture()
        for ref in refs:
            path = Path(ref["id"])
            cell = json.loads(path.read_bytes())
            rows = json.loads(Path(cell["requests"]["id"]).read_bytes())
            for row in rows[:30]:
                row["ttftMs"] = 400
            cell["requests"] = self.write(Path(cell["requests"]["id"]).name, rows)
            ref.update(self.write(path.name, cell))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            aibrix.import_profile(plan, refs, gpu="test-gpu", cost=1)
        cell = json.loads(Path(refs[0]["id"]).read_bytes())
        rows = json.loads(Path(cell["requests"]["id"]).read_bytes())
        rows[0]["outputTokens"] += 1
        cell["requests"] = self.write(Path(cell["requests"]["id"]).name, rows)
        refs[0] = self.write(Path(refs[0]["id"]).name, cell)
        with self.assertRaisesRegex(ValueError, "token lengths"):
            aibrix.import_profile(plan, refs, gpu="test-gpu", cost=1)

    def test_runtime_lengths_cannot_be_clamped_or_fabricated(self):
        self.fixture()
        controller = aibrix.Controller(self.config)
        for record in ({"inputTokens": 257, "outputTokens": 20},
                       {"inputTokens": 10, "outputTokens": 257},
                       {"inputTokens": 10}, {"inputTokens": 10, "outputTokens": 0}):
            with self.subTest(record=record), self.assertRaises(ValueError):
                controller.solve(12, [record])
        controller.check_deployment(self.template, self.hardware)
        with self.assertRaisesRegex(ValueError, "template"):
            controller.check_deployment({"spec": {"changed": True}}, self.hardware)

    def test_profile_plan_is_offline_and_cannot_be_used_as_measured(self):
        plan = aibrix.profile_plan(self.config, [128], [256], [12, 20], 180)
        self.assertFalse(plan["executionEnabled"])
        with self.assertRaisesRegex(ValueError, "measured"):
            aibrix.validate_profile(plan, self.config)
        with self.assertRaisesRegex(ValueError, "measured"):
            aibrix.validate_profile({"version": "energyops-fixed-load-reference-v1"}, self.config)

    def test_collection_grant_is_single_replica_and_preserves_formal_contract(self):
        config = copy.deepcopy(self.config)
        config.update(nativeKeda={"unused": True}, aibrix={"unused": True})
        plan = aibrix.profile_plan(config, [128], [256], [10], 60)
        ref = self.write("plan.json", plan)
        point = plan["cells"][0]
        result = collection.cell_config(config, ref["id"], point, "profile-id", "/driver.py")
        self.assertEqual(result["group"], "F")
        self.assertEqual(result["request"]["allowedReplicas"], [1])
        self.assertEqual(result["maxReplicas"], 1)
        self.assertEqual(aibrix.serving_contract(result), aibrix.serving_contract(config))
        self.assertNotIn("aibrix", result)
        self.assertNotIn("nativeKeda", result)
        self.assertEqual(self.config["request"]["initialReplicas"], 4)
        with self.assertRaisesRegex(ValueError, "point"):
            collection.cell_config(config, ref["id"], {**point, "qps": 11}, "id", "/driver")

    def test_profiling_selects_exact_prompts_without_changing_normal_inference(self):
        config = copy.deepcopy(self.config)
        config["manifest"] = self.write("manifest.json", {"inference": {
            "api": "completions", "maxTokens": 256, "contextLength": 4096,
            "ignoreEos": False}})
        plan = aibrix.profile_plan(config, [128], [256], [10], 60)
        ref = self.write("plan.json", plan)
        config = collection.cell_config(config, ref["id"], plan["cells"][0], "id", "/driver")
        records = [{"inputTokens": 128, "prompt": "frozen", "expectedContains": "answer"},
                   {"inputTokens": 127, "prompt": "other"}]
        selected = collection.profiling_records(config, records)
        self.assertEqual(selected, [{"inputTokens": 128, "prompt": "frozen"}])
        self.assertIn("expectedContains", records[0])
        self.assertFalse(aibrix.read_reference(config["manifest"])["inference"]["ignoreEos"])
        with self.assertRaisesRegex(ValueError, "exact-length"):
            collection.profiling_records(config, records[1:])
        config["group"] = "A"
        with self.assertRaisesRegex(ValueError, "grant"):
            collection.profiling_records(config, records)

    def test_collector_exports_only_formal_cohort_and_checks_cleanup(self):
        plan, refs, _ = self.fixture()
        cell = aibrix.read_reference(refs[0])
        records = aibrix.read_reference(cell["requests"])
        output = self.root / "collected"
        output.mkdir()

        def write(path, value):
            with Path(path).open("x") as handle:
                json.dump(value, handle)

        write(output / "summary.json", {"chainPass": True, "cleanupComplete": True})
        write(output / "formal-boundary.json", {
            "t0": cell["windowStartedAt"], "stopAt": cell["windowEndedAt"],
            "formalRequests": len(records)})
        (output / "requests.jsonl").write_text("\n".join(
            json.dumps(row) for row in [
                {"requestID": "preparation", "success": True}, *records]))
        (output / "formal-trace-index.jsonl").write_text("\n".join(
            json.dumps({"requestID": row["requestID"], "atSeconds": row["scheduledAtSeconds"]})
            for row in records))
        start = collection.parse_time(cell["windowStartedAt"])
        (output / "profile-queues.jsonl").write_text("\n".join(json.dumps({
            "at": (start + dt.timedelta(seconds=q["atSeconds"])).isoformat(),
            "waiting": q["waiting"], "replicas": q["replicas"]})
            for q in aibrix.read_reference(cell["queueSamples"])))
        write(output / "preflight.json", {"deploymentTemplate": self.template})
        write(output / "profile-hardware.json", self.hardware)
        point = {k: cell[k] for k in ("inputTokens", "outputTokens", "qps")}
        ref = collection.export_cell(self.config, plan, point, output, write)
        exported = aibrix.read_reference(ref)
        self.assertEqual(len(aibrix.read_reference(exported["requests"])), len(records))
        self.assertTrue(exported["queuesStable"])
        self.assertEqual(exported["deploymentTemplateSHA256"], aibrix.digest(self.template))
        (output / "summary.json").write_text('{"chainPass":true,"cleanupComplete":false}')
        with self.assertRaisesRegex(ValueError, "cleanup"):
            collection.export_cell(self.config, plan, point, output, write)

    def test_real_queue_boundary_bracketing_does_not_invent_timestamps(self):
        plan, refs, _ = self.fixture()
        cell = aibrix.read_reference(refs[0])
        rows = aibrix.read_reference(cell["requests"])
        queues = aibrix.read_reference(cell["queueSamples"])
        queues = [{**q, "atSeconds": q["atSeconds"] - .5} for q in queues]
        queues.append({"atSeconds": 60.5, "waiting": 0, "replicas": 1})
        cell["queueSamples"] = self.write("bracketed.json", queues)
        point = {k: cell[k] for k in ("inputTokens", "outputTokens", "qps")}
        self.assertTrue(aibrix.cohort_evidence(plan, cell, point, rows))
        queues[-1]["atSeconds"] = 80
        cell["queueSamples"] = self.write("out-of-boundary.json", queues)
        with self.assertRaisesRegex(ValueError, "queue"):
            aibrix.cohort_evidence(plan, cell, point, rows)

    def test_driver_only_overrides_eos_for_explicit_characterization(self):
        spec = importlib.util.spec_from_file_location(
            "aibrix_profile_driver_test", (Path(__file__).resolve().parents[1] / ("energyops-fixed-load.py")))
        driver_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(driver_module)
        driver = driver_module.Driver()
        driver.cfg = {"request": {"qps": 10}, "seed": 1, "allowQuestionReuse": True,
                      "dynamic": {"arrivalMode": "paced", "qpsStages": [
                          {"name": "constant", "durationSeconds": 60, "startQps": 10, "endQps": 10}]}}
        driver.data = [{"sourceID": "frozen", "inputTokens": 128, "prompt": "original"}]
        driver.max_tokens = 128
        normal = driver.schedule(60, formal=True)
        self.assertNotIn("ignoreEos", normal[0])
        driver.cfg["profileCell"] = {"inputTokens": 128, "outputTokens": 128}
        profile = driver.schedule(60, formal=True)
        self.assertEqual(len(profile), 600)
        self.assertTrue(all(r["ignoreEos"] and r["maxTokens"] == 128 and
                            r["inputTokens"] == 128 for r in profile))
        self.assertAlmostEqual(profile[0]["atSeconds"], .05)

    def test_incomplete_cohort_and_declared_but_unproven_queue_stability_are_rejected(self):
        plan, refs, _ = self.fixture()
        cell = json.loads(Path(refs[0]["id"]).read_bytes())
        rows = json.loads(Path(cell["requests"]["id"]).read_bytes())
        cell["requests"] = self.write("partial-requests.json", rows[:-1])
        partial = self.write("partial-cell.json", cell)
        with self.assertRaisesRegex(ValueError, "cohort"):
            aibrix.import_profile(plan, [partial] + refs[1:], gpu="test-gpu", cost=1)
        for ref in refs:
            path = Path(ref["id"])
            cell = json.loads(path.read_bytes())
            queues = json.loads(Path(cell["queueSamples"]["id"]).read_bytes())
            for row in queues:
                row["waiting"] = row["atSeconds"]
            cell["queueSamples"] = self.write(Path(cell["queueSamples"]["id"]).name, queues)
            ref.update(self.write(path.name, cell))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            aibrix.import_profile(plan, refs, gpu="test-gpu", cost=1)

    def test_failed_requests_cannot_hide_excessive_send_lag(self):
        self.config["slo"].update(minCompletionRate=.99, minGoodputRate=.99)
        plan, refs, _ = self.fixture()
        for ref in refs:
            path = Path(ref["id"])
            cell = json.loads(path.read_bytes())
            rows = json.loads(Path(cell["requests"]["id"]).read_bytes())
            rows[0].update(success=False, sendLagMs=200)
            cell["requests"] = self.write(Path(cell["requests"]["id"]).name, rows)
            ref.update(self.write(path.name, cell))
        with self.assertRaisesRegex(ValueError, "incomplete"):
            aibrix.import_profile(plan, refs, gpu="test-gpu", cost=1)

    def test_plan_cannot_silently_change_upstream_or_execution_authority(self):
        plan, refs, _ = self.fixture()
        for key, value in (("replicas", 4), ("executionEnabled", True),
                           ("upstreamRevision", "changed"), ("cells", [])):
            changed = copy.deepcopy(plan)
            changed[key] = value
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "frozen"):
                aibrix.import_profile(changed, refs, gpu="test-gpu", cost=1)

    def test_solver_timeout_terminates_only_its_own_subprocess_group(self):
        import subprocess
        process = MagicMock()
        process.pid = 1234567
        process.communicate.side_effect = [subprocess.TimeoutExpired("worker", 5), ("", "")]
        context = MagicMock()
        context.__enter__.return_value = process
        with patch.object(aibrix.subprocess, "Popen", return_value=context), \
                patch.object(aibrix.os, "killpg") as kill:
            with self.assertRaisesRegex(ValueError, "deadline"):
                aibrix.solve_upstream([[1.0]], 1, {}, 1)
            kill.assert_called_once_with(process.pid, aibrix.signal.SIGKILL)

    def test_run_config_is_isolated_and_source_is_unchanged(self):
        self.fixture()
        before = copy.deepcopy(self.config)
        config = launcher().config_for_run(
            self.config, Path(self.config["aibrix"]["profile"]["id"]), qps=20.5, duration=180)
        self.assertEqual(self.config, before)
        self.assertEqual(config["group"], "A")
        self.assertEqual(config["request"]["initialReplicas"], 4)
        self.assertEqual(config["request"]["allowedReplicas"], [1, 2, 3, 4])
        self.assertNotIn("nativeKV", config)
        self.assertEqual(config["dynamic"]["qpsStages"][0]["startQps"], 20.5)
        for invalid in (float("nan"), float("inf"), -1):
            with self.subTest(qps=invalid), self.assertRaises(ValueError):
                launcher().config_for_run(
                    self.config, Path(self.config["aibrix"]["profile"]["id"]), qps=invalid, duration=180)

    def test_step_bins_require_explicit_sealed_formal_replay(self):
        self.fixture()
        self.config["dynamic"] = {
            "qpsStages": [
                {"name": "low", "durationSeconds": 90, "startQps": 12, "endQps": 12},
                {"name": "high", "durationSeconds": 90, "startQps": 20, "endQps": 20}],
            "arrivalMode": "poisson", "observationWindow": 30_000_000_000,
            "observationMode": "window-mean-smoothed-trend"}
        profile = Path(self.config["aibrix"]["profile"]["id"])
        module = launcher()
        with self.assertRaisesRegex(ValueError, "continuous"):
            module.config_for_run(self.config, profile)
        trace = self.write("sealed-index.jsonl", {
            "requestID": "formal-request-000000", "atSeconds": 0.1})
        before = copy.deepcopy(self.config)
        result = module.config_for_run(self.config, profile, trace=Path(trace["id"]))
        self.assertEqual(self.config, before)
        self.assertEqual(result["dynamic"]["qpsStages"], self.config["dynamic"]["qpsStages"])
        self.assertEqual(result["aibrix"]["rateObservation"], "arrival-count-v1")
        self.assertEqual(result["aibrix"]["rateWindowSeconds"], 10)
        self.assertEqual(result["aibrix"]["lengthWindowSeconds"], 20)
        self.assertNotIn("observationMode", result["dynamic"])
        self.assertEqual(result["formalTrace"], trace)
        self.config["dynamic"]["qpsStages"][1]["endQps"] = 21
        with self.assertRaisesRegex(ValueError, "continuous"):
            module.config_for_run(self.config, profile, trace=Path(trace["id"]))

    def test_independent_arrival_count_has_no_regression_or_future_extrapolation(self):
        observation = aibrix.ArrivalCountObservation(10)
        for at in (0, 5, 9.9, 10, 15, 20):
            observation.emit(at)
        self.assertFalse(observation.sample(9)["loadObservationValid"])
        sample = observation.sample(10)
        self.assertEqual(sample["observedQps"], .3)
        self.assertEqual(sample["observedQpsSlope"], 0)
        self.assertEqual(observation.last_sample["requestCount"], 3)
        self.assertEqual(observation.sample(15)["observedQps"], .3)
        self.assertEqual(observation.sample(20)["observedQps"], .2)
        self.assertEqual(observation.sample(31)["observedQps"], 0)
        for window in (0, -1, float("nan")):
            with self.assertRaises(ValueError):
                aibrix.ArrivalCountObservation(window)

    def test_run_without_execute_only_invokes_offline_validation(self):
        self.fixture()
        module = launcher()
        config = self.write("config.json", self.config)
        binary = self.root / "energyops"
        binary.write_bytes(b"test-binary")
        binary.chmod(0o700)
        argv = ["energyops-aibrix.py", "run", "--config", config["id"],
                "--profile", self.config["aibrix"]["profile"]["id"],
                "--qps", "20.5", "--seconds", "180", "--binary", str(binary),
                "--output", str(self.root / "result")]
        with patch.object(module.sys, "argv", argv), \
                patch.object(module.subprocess, "run") as run, \
                patch.object(module.subprocess, "check_output", return_value="a" * 40), \
                patch.dict(module.os.environ):
            run.return_value.returncode = 0
            self.assertEqual(module.main(), 0)
            command = run.call_args.args[0]
            self.assertEqual(command[1], "fixed-load-live")
            self.assertNotIn("-execute", command)

    def test_controller_cannot_read_future_trace_for_length_observations(self):
        spec = importlib.util.spec_from_file_location(
            "aibrix_driver_test", (Path(__file__).resolve().parents[1] / ("energyops-fixed-load.py")))
        driver = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(driver)
        instance = driver.Driver()
        instance.aibrix = object()
        instance.formal = 1
        instance.aibrix_observation = {"records": [{"inputTokens": 128, "outputTokens": 64}]}
        async def changed():
            return await instance.call("aibrix-decide", {
                "observation": {"records": [{"inputTokens": 128, "outputTokens": 256}]},
                "qps": 12, "at": "2026-01-01T00:00:00Z"})
        import asyncio
        with self.assertRaisesRegex(RuntimeError, "latest acquired"):
            asyncio.run(changed())

    def test_runtime_snapshot_includes_solver_and_detects_tampering(self):
        root = Path(__file__).resolve().parents[2]
        binary = self.root / "binary"
        binary.write_bytes(b"test-binary")
        binary.chmod(0o700)
        output = self.root / "snapshot"
        with patch("energyops_runtime.subprocess.check_output", return_value="a" * 40):
            energyops_runtime.create(root, binary, output)
        manifest = energyops_runtime.verify(output)
        self.assertIn("scripts/lib/energyops_aibrix_solver/solver.py", manifest["executionSHA256"])
        target = output / "scripts/lib/energyops_aibrix_solver/solver.py"
        target.chmod(0o600)
        target.write_text("changed")
        with self.assertRaisesRegex(ValueError, "changed"):
            energyops_runtime.verify(output)

    def test_source_revision_survives_a_source_archive_and_a_release_directory(self):
        self.assertEqual(energyops_runtime.source_revision(self.root), "unknown")
        (self.root / "release.json").write_text('{"sourceRevision": "abc"}')
        self.assertEqual(energyops_runtime.source_revision(self.root), "abc")


if __name__ == "__main__":
    unittest.main()
