#!/usr/bin/env python3
"""Offline tests using synthetic fixtures, never production GPU/model endpoints."""

import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).resolve().parents[1]


def load(name):
    spec = importlib.util.spec_from_file_location(name, ROOT / (name + ".py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


replay = load("energyops-loadgen")
compare = load("energyops-compare-groups")
capacity = load("energyops-qa-capacity")
k8s_capacity = load("energyops-k8s-capacity")


def stream(usage=True):
    chunks = [{"choices": [{"text": "yes"}]}, {"choices": [{"text": " indeed"}]}]
    if usage:
        chunks.append({"choices": [], "usage": {"prompt_tokens": 5, "completion_tokens": 2}})
    return "".join("data: " + json.dumps(c) + "\n\n" for c in chunks).encode() + b"data: [DONE]\n\n"

def http_stream(data):
    response = io.BytesIO(data)
    response.status = 200
    return response


class ReplayTests(unittest.TestCase):
    def test_legacy_substring_trace_keeps_compatible_ingestion_without_usage(self):
        args = SimpleNamespace(
            vllm_url="http://unused", model="mock", model_token="", timeout=1,
            experiment_id="test", run_id="legacy", trace_id="trace", quiet=True,
            energyops_url="http://unused", ingest_token="test", max_send_lag_ms=1000)
        item = {"requestID": "legacy", "atSeconds": 0, "prompt": "q",
                "maxTokens": 8, "expectedContains": "YES"}
        records = []
        with patch.object(replay.urllib.request, "urlopen", return_value=http_stream(stream(False))), \
                patch.object(replay, "post_json") as post:
            self.assertTrue(replay.run_attempt(
                args, item, time.monotonic(), 0, records, threading.Lock()))
        self.assertTrue(records[0]["qualityPass"])
        event = post.call_args.args[1]
        self.assertEqual(set(event), {
            "experimentID", "runID", "traceID", "requestID", "attempt", "occurredAt",
            "success", "qualityPass", "ttftMs"})

    def test_streaming_usage_drives_tpot_and_tokenizer_match(self):
        item = {"prompt": "q", "maxTokens": 8, "qualityMode": "nonempty", "inputTokens": 5}
        with patch.object(replay.urllib.request, "urlopen", return_value=http_stream(stream())), \
                patch.object(replay.time, "monotonic", side_effect=[0, 0.01, 0.03]):
            result = replay.completion("http://unused", "mock", item, "", 1)
        self.assertEqual(result["inputTokens"], 5)
        self.assertEqual(result["outputTokens"], 2)
        self.assertEqual(result["httpStatus"], 200)
        self.assertLessEqual(result["startedAt"], result["completedAt"])
        self.assertAlmostEqual(result["tpotMs"], 20)
        with patch.object(replay.urllib.request, "urlopen", return_value=http_stream(stream(False))):
            with self.assertRaisesRegex(RuntimeError, "token usage"):
                replay.completion("http://unused", "mock", item, "", 1)

    def test_server_tokenizer_mismatch_fails(self):
        item = {"prompt": "q", "maxTokens": 8, "qualityMode": "nonempty", "inputTokens": 6}
        with patch.object(replay.urllib.request, "urlopen", return_value=http_stream(stream())):
            with self.assertRaisesRegex(RuntimeError, "token count differs"):
                replay.completion("http://unused", "mock", item, "", 1)

    def test_incomplete_stream_is_not_a_success(self):
        item = {"prompt": "q", "maxTokens": 8, "expectedContains": "yes"}
        with patch.object(replay.urllib.request, "urlopen",
                          return_value=http_stream(b'data: {"choices":[{"text":"yes"}]}\n')):
            with self.assertRaisesRegex(replay.CompletionError, "without") as caught:
                replay.completion("http://unused", "mock", item, "", 1)
        evidence=caught.exception.evidence
        self.assertEqual(evidence["failureKind"],"incomplete-stream")
        self.assertEqual(evidence["httpStatus"],200)
        self.assertEqual(evidence["receivedChars"],3)
        self.assertEqual(evidence["streamChunks"],1)
        self.assertFalse(evidence["doneReceived"])
        self.assertTrue(evidence["nonempty"])
        self.assertIsNotNone(evidence["ttftMs"])
        self.assertLessEqual(evidence["startedAt"],evidence["completedAt"])

    def test_stream_failure_classes_keep_known_http_status(self):
        item={"prompt":"q","maxTokens":8}
        for data,kind,done in [
                (b"", "incomplete-stream",False),
                (b"data: [DONE]\n\n","empty-output",True),
                (b'data: {"error":{"message":"engine unavailable"}}\n\n',"server-error",False),
                (b"data: not-json\n\n","invalid-stream",False)]:
            with self.subTest(kind=kind),patch.object(replay.urllib.request,"urlopen",return_value=http_stream(data)):
                with self.assertRaises(replay.CompletionError) as caught:
                    replay.completion("http://unused","mock",item,"",1)
                self.assertEqual(caught.exception.evidence["httpStatus"],200)
                self.assertEqual(caught.exception.evidence["failureKind"],kind)
                self.assertEqual(caught.exception.evidence["doneReceived"],done)

    def test_transport_failure_before_response_does_not_invent_http_status(self):
        with patch.object(replay.urllib.request,"urlopen",side_effect=ConnectionResetError("reset")):
            with self.assertRaises(replay.CompletionError) as caught:
                replay.completion("http://unused","mock",{"prompt":"q","maxTokens":8},"",1)
        self.assertIsNone(caught.exception.evidence["httpStatus"])
        self.assertEqual(caught.exception.evidence["failureKind"],"transport-error")

    def test_energy_rejects_counter_resets_and_gaps(self):
        samples = [
            {"monotonicSeconds": 0, "energyJ": {"a": 2, "b": 3}},
            {"monotonicSeconds": 10, "energyJ": {"a": 1, "b": 4}},
        ]
        result = replay.energy_summary(samples, [], ["a", "b"], 5)
        self.assertFalse(result["valid"])
        self.assertIsNone(result["totalJ"])
        self.assertEqual(len(result["errors"]), 2)

    def test_energy_parser_requires_units_distinct_readings_and_both_uuids(self):
        help_line = "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Total energy (in mJ).\n"
        a = 'DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID="a"} 2000\n'
        b = 'DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID="b"} 3000\n'
        for body, message in ((a + b, "mJ"),
                              (help_line + a, "both fixed"),
                              (help_line + a + b + a, "duplicate")):
            with self.subTest(message=message), \
                    patch.object(replay.urllib.request, "build_opener") as opener:
                opener.return_value.open.return_value = io.BytesIO(body.encode())
                with self.assertRaisesRegex(RuntimeError, message):
                    replay.read_energy("http://unused", ["a", "b"])

    def test_send_lag_is_part_of_ttft_and_failed_requests_reduce_goodput(self):
        args = SimpleNamespace(max_ttft_ms=20, max_tpot_ms=100,
                               min_success_rate=0.99, min_goodput_ratio=0.95)
        row = {"requestID": "a", "attempt": 0, "success": True, "qualityPass": True,
               "ttftMs": 10, "sendLagMs": 30, "tpotMs": 5,
               "e2eMs": 15, "inputTokens": 5, "outputTokens": 2}
        result = replay.summarize([row], 2, args)
        self.assertEqual(result["p99TtftMs"], 40)
        self.assertEqual(result["goodputRatio"], 0)
        self.assertFalse(result["requestSloPass"])


def group_summaries():
    summaries = []
    for group, energy in (("fixed", 100), ("keda", 80), ("energyops", 90)):
        summaries.append({
            "schemaVersion": 1, "group": group, "pairID": "block", "runID": group,
            "experimentID": "test", "configurationID": "config", "model": "qwen",
            "traceSHA256": "trace", "manifestSHA256": "manifest", "requestIDs": ["q"],
            "manifest": {"trace": {"durationSeconds": 10}}, "slo": {}, "retries": 0,
            "replayValid": True, "requestSloPass": True,
            "stats": {"successRate": 1, "goodputRatio": 1, "tokenUsageComplete": True},
            "energy": {"valid": True, "totalJ": energy, "gpuUUIDs": ["a", "b"],
                       "durationSeconds": 10},
        })
    return summaries


class ComparisonTests(unittest.TestCase):
    def test_reports_negative_vs_keda_and_no_formal_claim(self):
        result = compare.compare(group_summaries())
        self.assertEqual(result["blocks"][0]["comparisons"]["keda"]["energyDeltaJ"], -10)
        self.assertFalse(result["formalConclusionSupported"])
        self.assertIsNone(result["pairedEnergyDifferences"]["fixed"]["ci95J"])

    def test_rejects_mismatched_workloads_and_missing_groups(self):
        groups = group_summaries()
        groups[-1]["traceSHA256"] = "different"
        with self.assertRaisesRegex(ValueError, "traceSHA256"):
            compare.compare(groups)
        with self.assertRaisesRegex(ValueError, "all three"):
            compare.compare(group_summaries()[:2])

    def test_failed_block_is_not_silently_dropped(self):
        groups = group_summaries()
        extra = copy.deepcopy(groups)
        for row in extra:
            row["pairID"] = "failed"
            row["runID"] += "-failed"
        extra[-1]["replayValid"] = False
        result = compare.compare(groups + extra)
        self.assertFalse(result["measurementGatesPass"])
        self.assertIn("no selected-subset", result["pairedEnergyDifferences"]["fixed"]["reason"])

    def test_rejects_changed_gpu_pool_across_blocks_and_nonfinite_windows(self):
        groups = group_summaries()
        extra = copy.deepcopy(groups)
        for row in extra:
            row["pairID"] = "second"
            row["runID"] += "-second"
            row["energy"]["gpuUUIDs"] = ["c", "d"]
        with self.assertRaisesRegex(ValueError, "GPU pool differs between blocks"):
            compare.compare(groups + extra)
        groups[-1]["manifest"]["trace"]["durationSeconds"] = float("nan")
        self.assertFalse(compare.compare(groups)["measurementGatesPass"])


class CapacityTests(unittest.TestCase):
    def test_rate_changes_preserve_question_order_and_scale_arrivals(self):
        records = [{"sourceID": str(i), "prompt": "q", "inputTokens": 5,
                    "referenceAnswer": "not-for-inference"} for i in range(1000)]
        low = capacity.schedule(records, 2, 10, 42, 8)
        high = capacity.schedule(records, 4, 10, 42, 8)
        self.assertEqual([r["sourceID"] for r in low],
                         [r["sourceID"] for r in high[:len(low)]])
        for a, b in zip(low, high):
            self.assertAlmostEqual(a["atSeconds"], 2 * b["atSeconds"])
            self.assertNotIn("referenceAnswer", a)
        with self.assertRaisesRegex(ValueError, "allow-reuse"):
            capacity.schedule(records[:1], 4, 10, 42, 8)

    def test_queue_growth_gate_uses_measurement_time(self):
        self.assertAlmostEqual(capacity.slope([
            {"atSeconds": 0, "waiting": 0},
            {"atSeconds": 10, "waiting": 2},
            {"atSeconds": 20, "waiting": 4}]), 0.2)
        with self.assertRaisesRegex(ValueError, "two queue"):
            capacity.slope([])

    def test_missing_queue_series_is_not_idle(self):
        running = b'vllm:num_requests_running{model_name="mock"} 0\n'
        for body, message in (
                (running, "missing"),
                (running + b'vllm:num_requests_waiting{model_name="mock"}\n', "no value")):
            with self.subTest(message=message), \
                    patch.object(capacity.urllib.request, "build_opener") as opener:
                opener.return_value.open.return_value = io.BytesIO(body)
                with self.assertRaisesRegex(RuntimeError, message):
                    capacity.queue("http://unused")

    def test_gpu_guard_ignores_other_gpus_but_rejects_pool_intrusion(self):
        replicas = [("http://unused", "a", "test-container")]
        with patch.object(capacity, "command", side_effect=["PID\n1\n", "a, 99\n"]):
            with self.assertRaisesRegex(RuntimeError, "unexpected GPU process"):
                capacity.gpu_snapshot(replicas, ["a", "b"])
        with patch.object(capacity, "command", side_effect=[
                "PID\n1\n", "other-gpu, 99\na, 1\n",
                "a, 40, 100, 64000, 0\nb, 40, 60, 1, 0\n"]):
            self.assertEqual(len(capacity.gpu_snapshot(replicas, ["a", "b"])), 2)

    def test_container_processes_come_from_containerd_before_docker(self):
        with tempfile.TemporaryDirectory() as temp:
            procs = Path(temp) / "pod.slice/cri-containerd-abc.scope/cgroup.procs"
            procs.parent.mkdir(parents=True)
            procs.write_text("11\n12\n")
            with patch.object(capacity, "Path", return_value=Path(temp)), \
                    patch.object(capacity, "command", return_value="PID\n 21\n") as docker:
                self.assertEqual(capacity.container_pids("abc"), {"11", "12"})
                docker.assert_not_called()
                self.assertEqual(capacity.container_pids("other"), {"21"})

    def test_service_routing_keeps_pod_monitoring_and_obeys_safety_abort(self):
        for fail_safety in (False, True):
            with self.subTest(fail_safety=fail_safety), tempfile.TemporaryDirectory() as temp:
                args = SimpleNamespace(
                    replica=[("http://pod-a", "a", "ca"), ("http://pod-b", "b", "cb")],
                    pool_gpu_uuid=["a", "b"], dcgm_url="http://metrics",
                    max_in_flight=2, seed=42, seconds=0.03, drain_seconds=0.02,
                    current_qps=1, model="mock", timeout=1,
                    max_ttft_ms=2000, max_tpot_ms=100, max_temperature_c=80)
                rows = [{"requestID": "r", "atSeconds": 0.01}]
                guard = Mock(side_effect=RuntimeError("protected process vanished")
                             if fail_safety else None)
                def energy(*_):
                    at = time.monotonic()
                    return {"monotonicSeconds": at, "energyJ": {"a": at, "b": at}}
                def attempt(options, item, scheduled, number, records, lock):
                    records.append({"requestID": item["requestID"]})
                stats = {"succeeded": 0 if fail_safety else 1,
                         "goodputRequests": 0 if fail_safety else 1,
                         "maxSendLagMs": 0, "tokenUsageComplete": True,
                         "requestSloPass": not fail_safety}
                with patch.object(capacity.replay, "read_energy", side_effect=energy), \
                        patch.object(capacity, "gpu_snapshot", return_value=[]), \
                        patch.object(capacity, "queue",
                                     return_value={"running": 0, "waiting": 0}) as queue_mock, \
                        patch.object(capacity.replay, "run_attempt",
                                     side_effect=attempt) as request, \
                        patch.object(capacity.replay, "summarize", return_value=stats), \
                        patch("builtins.print"):
                    result = capacity.measure(args, rows, Path(temp) / "run",
                                              "http://service", guard)
                self.assertEqual(result["measurementValid"], not fail_safety)
                self.assertIsNone(result["perReplicaRequests"])
                guard.assert_called()
                if fail_safety:
                    request.assert_not_called()
                    self.assertIn("protected process vanished", result["errors"][0])
                else:
                    self.assertEqual(request.call_args.args[0].vllm_url, "http://service")
                    self.assertEqual(result["requestEndpointCounts"], {"http://service": 1})
                    self.assertEqual({call.args[0] for call in queue_mock.call_args_list},
                                     {"http://pod-a", "http://pod-b"})


class KubernetesCapacityTests(unittest.TestCase):
    def test_checkpoint_device_ids_support_both_numa_shapes(self):
        self.assertEqual(k8s_capacity.flatten_ids({"0": ["a"], "1": ["b"]}), ["a", "b"])
        self.assertEqual(k8s_capacity.flatten_ids(["a", "b"]), ["a", "b"])
        with self.assertRaisesRegex(RuntimeError, "unsupported"):
            k8s_capacity.flatten_ids(None)

    def test_kubernetes_quantities_match_docker_cpu_and_memory(self):
        self.assertEqual([k8s_capacity.quantity(v) for v in ("16", "500m", "64Gi", "1024")],
                         [16, 0.5, 64 * 2**30, 1024])

    def test_deployment_must_run_the_container_that_was_measured(self):
        limits = {"cpu": "16", "memory": "64Gi", "nvidia.com/gpu": "1"}
        model = {"image": "vllm", "args": ["serve"], "resources": {"limits": limits}}
        frozen = {"image": "vllm", "command": ["serve"], "cpuNano": 16 * 10**9, "memoryBytes": 64 * 2**30}
        self.assertTrue(k8s_capacity.same_container(model, frozen))
        for change in ({"image": "other"}, {"args": []}, {"resources": {}},
                       {"resources": {"limits": {**limits, "memory": "32Gi"}}}):
            with self.subTest(change=change):
                self.assertFalse(k8s_capacity.same_container({**model, **change}, frozen))
        unlimited = {**frozen, "cpuNano": 0, "memoryBytes": 0}
        self.assertTrue(k8s_capacity.same_container({**model, "resources": {}}, unlimited))

    def test_success_counter_is_required_and_finite(self):
        for body in (b"", b'vllm:request_success_total{reason="stop"} NaN\n'):
            with patch.object(k8s_capacity.urllib.request, "urlopen",
                              return_value=io.BytesIO(body)):
                with self.assertRaisesRegex(RuntimeError, "missing or invalid"):
                    k8s_capacity.success_count("http://mock")
        body = (b'vllm:request_success_total{reason="stop"} 5\n'
                b'vllm:request_success_total{reason="length"} 2\n')
        with patch.object(k8s_capacity.urllib.request, "urlopen",
                          return_value=io.BytesIO(body)):
            self.assertEqual(k8s_capacity.success_count("http://mock"), 7)

    def test_scan_failure_still_restores_replicas_and_records_failure(self):
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "new"
            argv = ["scan", "--output", str(output), "--dataset-dir", temp,
                    "--reference-config", "reference.json", "--kubeconfig", "config",
                    "--context", "approved", "--dcgm-url", "http://mock", "--deployment", "model",
                    "--node", "node", "--model", "served", "--single-qps", "4", "8",
                    "--dual-qps", "8", "16", "--execute"]
            with patch.object(sys, "argv", argv), \
                    patch.object(k8s_capacity, "Experiment") as factory:
                factory.return_value.scan.side_effect = RuntimeError("scan stopped")
                with self.assertRaisesRegex(RuntimeError, "scan stopped"):
                    k8s_capacity.main()
                factory.return_value.scan.assert_called_once_with("single", 1, [4, 8])
                factory.return_value.close.assert_called_once()
            report = json.loads((output / "capacity-report.json").read_text())
            self.assertFalse(report["completed"])
            self.assertEqual(report["errors"], ["scan stopped"])


class MockHandler(BaseHTTPRequestHandler):
    energy_counter = 100000
    counter_lock = threading.Lock()

    def log_message(self, *args):
        pass

    def do_POST(self):
        payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path != "/v1/completions" or payload.get("stream_options") != {"include_usage": True}:
            self.send_error(400)
            return
        body = stream()
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        with self.counter_lock:
            type(self).energy_counter += 1000
            counter = type(self).energy_counter
        body = (
            "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Total energy (in mJ).\n"
            'DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{gpu="6",UUID="GPU-a"} %d\n'
            'DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{gpu="7",UUID="GPU-b"} %d\n'
            % (counter, counter)).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


class IntegrationTests(unittest.TestCase):
    def test_offline_three_phase_replay_and_fixed_pool_energy(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
        worker = threading.Thread(target=server.serve_forever)
        worker.start()
        try:
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp)
                rows = [{"requestID": str(i), "atSeconds": at, "phase": phase,
                         "prompt": "synthetic\u2028fixture", "maxTokens": 8, "seed": 42,
                         "qualityMode": "nonempty", "inputTokens": 5}
                        for i, (at, phase) in enumerate(
                            [(0.05, "high"), (0.25, "low"), (0.45, "recovery-high")])]
                content = "".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows).encode()
                (root / "trace.jsonl").write_bytes(content)
                manifest = {
                    "schemaVersion": 1, "seed": 42,
                    "inference": {"maxTokens": 8, "temperature": 0,
                                  "contextLength": 4096, "ignoreEos": False},
                    "quality": {"semanticCorrectnessAssessed": False},
                    "trace": {"sha256": hashlib.sha256(content).hexdigest(), "expectedRequests": 3,
                              "durationSeconds": 0.8, "drainSeconds": 0.2,
                              "phases": [
                                  {"name": "high", "startSeconds": 0, "endSeconds": 0.2, "requestCount": 1},
                                  {"name": "low", "startSeconds": 0.2, "endSeconds": 0.4, "requestCount": 1},
                                  {"name": "recovery-high", "startSeconds": 0.4, "endSeconds": 0.6, "requestCount": 1},
                              ]},
                }
                # Use the exact serialized sum, as produced by the freeze script.
                manifest["trace"]["durationSeconds"] = 0.6 + 0.2
                (root / "manifest.json").write_text(json.dumps(manifest))
                invalid = copy.deepcopy(rows)
                invalid[0]["phase"] = "low"
                with self.assertRaisesRegex(ValueError, "phase labels"):
                    replay.validate_manifest(manifest, invalid)
                url = "http://127.0.0.1:%d" % server.server_address[1]
                command = [
                    sys.executable, str(ROOT / "energyops-loadgen.py"),
                    "--trace", str(root / "trace.jsonl"), "--manifest", str(root / "manifest.json"),
                    "--vllm-url", url, "--model", "mock-qwen", "--experiment-id", "offline-test",
                    "--run-id", "fixed-test", "--group", "fixed", "--pair-id", "mock-block",
                    "--configuration-id", "test-only", "--output-dir", str(root / "result"),
                    "--dcgm-url", url + "/metrics", "--gpu-uuid", "GPU-a", "--gpu-uuid", "GPU-b",
                    "--energy-interval", "0.05", "--energy-max-gap", "0.3", "--quiet",
                ]
                process = subprocess.run(command, capture_output=True, text=True, timeout=15)
                self.assertEqual(process.returncode, 0, process.stdout + process.stderr)
                summary = json.loads((root / "result" / "summary.json").read_text())
                self.assertTrue(summary["replayValid"])
                self.assertTrue(summary["energy"]["valid"])
                self.assertEqual(summary["stats"]["totalOutputTokens"], 6)
                self.assertEqual(len(summary["phases"]), 3)
                self.assertFalse(summary["semanticCorrectnessAssessed"])
                self.assertFalse(summary["controlEvidenceVerified"])
                again = subprocess.run(command, capture_output=True, text=True, timeout=15)
                self.assertNotEqual(again.returncode, 0)
                self.assertIn("do not overwrite", again.stderr)
        finally:
            server.shutdown()
            server.server_close()
            worker.join()


if __name__ == "__main__":
    unittest.main()
