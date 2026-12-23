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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import io
import itertools
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from contextlib import redirect_stdout

from energyops_bench import experiment, workload

METER_ERROR = "Meter acquisition unavailable: meter energy: DCGM exporter is down"


class Tokenizer:
    def encode(self, text, add_special_tokens=False):
        return text.split()

    def apply_chat_template(self, messages, tokenize=False, add_generation_prompt=True):
        return " ".join(m["content"] for m in messages) + " assistant"


class FakeEndpoint(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        if self.path.endswith("/v1/models"):
            self.respond(json.dumps({"data": [{"id": self.server.model}]}).encode(), "application/json")
        elif self.path == "/api/v1/snapshot" and next(self.server.meter_refusals, False):
            self.respond(METER_ERROR.encode(), "text/plain", 503)
        elif self.path == "/api/v1/snapshot":
            energy_j = time.monotonic() * 100.0
            snap = {
                "id": "snap-test",
                "digest": "digest-test",
                "meterID": "test-meter",
                "scopeID": "test-scope",
                "node": "test-node",
                "persisted": True,
                "completedAt": "2026-04-17T00:00:00Z",
                "energyJoules": {"GPU-test": energy_j},
                "temperatureC": {"GPU-test": float(self.server.temperature)},
                "readings": [{"podUID": f"replica-{i}", "running": 0, "waiting": 0} for i in range(4)],
            }
            self.respond(json.dumps(snap).encode(), "application/json")
        elif self.path == "/gpu/metrics":
            energy = int(time.monotonic() * 100000)
            text = (f"# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION cumulative mJ\n"
                    f'DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{{UUID="GPU-test"}} {energy}\n'
                    f'DCGM_FI_DEV_GPU_TEMP{{UUID="GPU-test"}} {self.server.temperature}\n')
            self.respond(text.encode(), "text/plain")
        else:
            self.respond(b"vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n", "text/plain")

    def respond(self, content, kind, status=200):
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(content)))
        self.end_headers()
        try:
            self.wfile.write(content)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        raw_body = self.rfile.read(length) if length else b"{}"
        body = json.loads(raw_body.decode() or "{}")
        self.server.received.append((self.path, body))
        time.sleep(self.server.response_delay)
        choice = ({"delta": {"content": "answer"}} if "/chat/" in self.path else {"text": "answer"})
        pieces = [{"choices": [choice]},
                  {"choices": [], "usage": {"prompt_tokens": self.server.input_tokens, "completion_tokens": 4}}]
        raw = b"".join(b"data: " + json.dumps(p).encode() + b"\n\n" for p in pieces) + b"data: [DONE]\n\n"
        self.respond(raw, "text/event-stream")


class BenchmarkTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), FakeEndpoint)
        self.server.model = "alternative-model"
        self.server.temperature = 40
        self.server.meter_refusals = iter(())
        self.server.input_tokens = 3
        self.server.received = []
        self.server.response_delay = 0
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"
        records = [{"sourceID": "prompt-1", "prompt": "a b c", "inputTokens": 3}]
        self.freeze(records, "completions")
        self.config = {
            "version": "energyops-benchmark-v1", "experimentID": "alternative-task",
            "model": {"name": "alternative-model", "revision": "revision-a",
                      "runtime": "vllm", "runtimeImage": "image@digest"},
            "workload": {"manifest": "manifest.json", "manifestSHA256": self.manifest_hash,
                         "task": "summarization", "minInputTokens": 1, "maxInputTokens": 10,
                         "maxTokens": 20, "contextLength": 128, "allowReuse": True},
            "energy": {"source": "cpca-meter", "url": self.url, "meterID": "test-meter", "scopeID": "test-scope"},
            "layouts": [self.layout("single", 1)], "qps": [10], "seed": 41,
            "protocol": {"measurementSeconds": 1, "drainSeconds": 1, "requestTimeoutSeconds": 1,
                         "sampleSeconds": 0.05, "maxSampleGapSeconds": 0.5, "maxReadSkewSeconds": 0.5,
                         "warmupRequests": 0, "settleSeconds": 0, "repeats": 1},
            "slo": {"windowSeconds": 1, "stepSeconds": 1, "minRequests": 1}}

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()
        self.temporary.cleanup()

    def freeze(self, records, api):
        data = b"".join(workload.json_bytes(r) for r in records)
        (self.root / "dataset.jsonl").write_bytes(data)
        manifest = {"dataset": {"file": "dataset.jsonl", "records": len(records),
                                "sha256": hashlib.sha256(data).hexdigest()},
                    "tokenizer": {"digest": "local-tokenizer-v1"}, "inference": {"api": api},
                    "quality": {"semanticCorrectnessAssessed": False}}
        raw = workload.json_bytes(manifest)
        (self.root / "manifest.json").write_bytes(raw)
        self.manifest_hash = hashlib.sha256(raw).hexdigest()

    def layout(self, name, count):
        return {"name": name, "replicas": count, "deploymentIdentity": "externally-checked-uid",
                "energyScope": "resident-active-fixed-pool", "gpuUUIDs": ["GPU-test"],
                "endpoints": [{"url": self.url + f"/replica-{i}", "identity": f"replica-{i}"}
                              for i in range(count)]}

    def load(self):
        (self.root / "config.json").write_bytes(workload.json_bytes(self.config))
        return experiment.load_config(self.root / "config.json")

    def run_local(self):
        config, records, manifest = self.load()
        return asyncio.run(experiment.execute(config, records, manifest, self.root / "run", enabled=True))

    def test_plan_is_offline_and_shares_traces_across_replica_layouts(self):
        self.config["layouts"].append(self.layout("double", 2))
        self.config["qps"] = [5, 7.5]
        self.config["protocol"]["repeats"] = 2
        with patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            config, records, manifest = self.load()
            plan = experiment.plan(config, records, manifest)
        self.assertEqual(len(plan["cells"]), 8)
        self.assertEqual([c["traceSHA256"] for c in plan["cells"][:4]],
                         [c["traceSHA256"] for c in plan["cells"][4:]])
        self.assertFalse(plan["deploymentWrites"])
        self.assertFalse(plan["executionEnabled"])
        self.assertEqual(plan["config"]["workload"]["task"], "summarization")

    def test_execution_requires_authorization_before_network_or_output(self):
        config, records, manifest = self.load()
        with patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            with self.assertRaisesRegex(ValueError, "--execute"):
                asyncio.run(experiment.execute(config, records, manifest, self.root / "run"))
        self.assertFalse((self.root / "run").exists())

    def test_explicit_engine_and_replica_boundaries_are_frozen_offline(self):
        self.config["engine"] = {"type": "vllm", "version": "0.19.0"}
        self.config["replicaBounds"] = {"min": 1, "max": 2, "step": 1}
        self.config["layouts"].append(self.layout("double", 2))
        self.config["workload"]["minOutputTokens"] = 3
        with patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            config, records, manifest = self.load()
            planned = experiment.plan(config, records, manifest)
        boundary = planned["boundaries"]
        self.assertEqual(boundary["replicaCounts"], [1, 2])
        self.assertEqual(boundary["engine"]["queueMetrics"]["waiting"], "vllm:num_requests_waiting")
        self.assertEqual(boundary["outputTokens"]["minimumQualityGate"], 3)
        self.assertFalse(boundary["outputTokens"]["exactLengthGuaranteed"])

    def test_rejects_unsupported_engine_incomplete_replica_range_and_output_bounds(self):
        original = copy.deepcopy(self.config)
        mutations = [
            lambda c: c.update(engine={"type": "other-openai", "version": "1"}),
            lambda c: c["model"].update(runtime="other-runtime"),
            lambda c: c.update(engine={"type": "vllm", "version": ""}),
            lambda c: c.update(replicaBounds={"min": 1, "max": 2, "step": 1}),
            lambda c: c.update(replicaBounds={"min": True, "max": 1, "step": 1}),
            lambda c: c["workload"].update(minOutputTokens=21),
            lambda c: c["model"].update(tokenizerDigest="different-tokenizer"),
        ]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                self.config = copy.deepcopy(original)
                mutation(self.config)
                with self.assertRaises(ValueError):
                    self.load()

    def test_actual_output_below_minimum_is_not_a_passing_profile(self):
        self.config["workload"]["minOutputTokens"] = 5
        profile = self.run_local()
        self.assertFalse(profile["layouts"][0]["cells"][0]["energyProfileValid"])
        evidence = json.loads((self.root / "run/single-q0-r0.json").read_bytes())
        self.assertTrue(all(r["success"] and not r["qualityPass"] for r in evidence["requests"]))
        self.assertEqual(evidence["outputTokenLengths"], {"min": 4, "max": 4})

    def test_run_records_real_local_requests_and_aligned_energy_but_no_short_capacity_claim(self):
        profile = self.run_local()
        cell = profile["layouts"][0]["cells"][0]
        self.assertTrue(cell["energyProfileValid"])
        self.assertGreater(cell["joulesPerOutputToken"], 0)
        self.assertEqual(cell["repeatStatuses"], ["inconclusive"])
        self.assertIsNone(profile["layouts"][0]["capacity"]["highestContiguousConfirmedQPS"])
        self.assertFalse(profile["eligibleForAutomaticScaling"])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))
        self.assertTrue(self.server.received)
        for path, body in self.server.received:
            self.assertEqual(body["model"], "alternative-model")
            self.assertEqual(body["prompt"], "a b c")
            self.assertEqual(body["max_tokens"], 20)
            self.assertNotIn("ignore_eos", body)
            self.assertTrue(path.endswith("/v1/completions"))
        evidence = json.loads((self.root / "run/single-q0-r0.json").read_bytes())
        self.assertEqual(evidence["outputTokenLengths"], {"min": 4, "max": 4})
        self.assertTrue(evidence["energy"]["excludesWarmup"])
        self.assertTrue(evidence["energy"]["includesIdleDrain"])

    def test_chat_payload_and_explicit_substring_quality(self):
        rows = [{"sourceID": "chat-1", "messages": [{"role": "user", "content": "a b c"}],
                 "inputTokens": 3, "expectedContains": "ANSWER"}]
        self.freeze(rows, "chat")
        self.config["workload"].update(api="chat", manifestSHA256=self.manifest_hash)
        profile = self.run_local()
        self.assertTrue(profile["layouts"][0]["cells"][0]["energyProfileValid"])
        self.assertTrue(all("/v1/chat/completions" in path for path, _ in self.server.received))
        self.assertTrue(all("messages" in body and "prompt" not in body for _, body in self.server.received))

    def test_tokenizer_mismatch_cannot_create_efficiency_profile(self):
        self.server.input_tokens = 5
        profile = self.run_local()
        self.assertFalse(profile["layouts"][0]["cells"][0]["energyProfileValid"])
        self.assertIsNone(profile["layouts"][0]["cells"][0]["joulesPerOutputToken"])

    def test_missing_or_unsafe_telemetry_aborts_and_preserves_unrun_cells(self):
        self.config["qps"] = [5, 10]
        self.server.temperature = 85
        profile = self.run_local()
        self.assertEqual([c["repeatStatuses"] for c in profile["layouts"][0]["cells"]],
                         [["invalid"], ["not-run"]])
        self.assertFalse(self.server.received)
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_refused_snapshots_are_read_again_within_the_sample_gap(self):
        for limit, errors in ((2, []), (0.5, ["incomplete telemetry coverage or excessive sample gap"])):
            with self.subTest(maxSampleGapSeconds=limit):
                self.config["protocol"]["maxSampleGapSeconds"] = limit
                # Two refusals in a row, in the middle of the measurement.
                self.server.meter_refusals = iter([False] * 5 + [True] * 2)
                config, records, manifest = self.load()
                output = self.root / f"run-{limit}"
                asyncio.run(experiment.execute(config, records, manifest, output, enabled=True))
                cell = json.loads((output / "single-q0-r0.json").read_bytes())
                self.assertEqual(cell["errors"], errors)

    def test_meter_that_hangs_is_asked_only_once(self):
        protocol = {"maxSampleGapSeconds": 5, "maxReadSkewSeconds": 2}
        clock = itertools.count(0, 10)
        with patch.object(experiment.time, "monotonic", side_effect=clock.__next__), \
                patch.object(experiment, "fetch_meter_snapshot", side_effect=TimeoutError) as fetch, \
                self.assertRaises(TimeoutError):
            experiment.read_meter({"energy": {}, "protocol": protocol})
        self.assertEqual(fetch.call_count, 1)

    def test_invalid_measurement_records_why_the_meter_refused(self):
        self.server.meter_refusals = itertools.repeat(True)
        self.run_local()
        cell = json.loads(next(p for p in (self.root / "run").glob("*.json")
                               if "errors" in p.read_text()).read_bytes())
        self.assertEqual(cell["errors"], ["cpca-meter refused the snapshot: HTTP 503: " + METER_ERROR])
        self.assertFalse(self.server.received)

    def test_served_model_mismatch_stops_before_any_load(self):
        self.server.model = "wrong-model"
        profile = self.run_local()
        self.assertEqual(profile["layouts"][0]["cells"][0]["repeatStatuses"], ["invalid"])
        self.assertFalse(self.server.received)

    def test_evidence_directory_cannot_be_overwritten(self):
        (self.root / "run").mkdir()
        config, records, manifest = self.load()
        with self.assertRaises(FileExistsError):
            asyncio.run(experiment.execute(config, records, manifest, self.root / "run", enabled=True))
        self.assertFalse(self.server.received)

    def test_analysis_rejects_modified_evidence(self):
        self.run_local()
        path = self.root / "run/single-q0-r0.json"
        path.write_bytes(path.read_bytes() + b"\n")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            experiment.analyze(self.root / "run")

    def test_analysis_rejects_summaries_contradicting_sealed_raw_evidence(self):
        self.run_local()
        path = self.root / "run/single-q0-r0.json"
        cell = json.loads(path.read_bytes())
        cell["stats"]["totalOutputTokens"] += 1000
        path.write_bytes(workload.json_bytes(cell))
        checksums = self.root / "run/checksums.json"
        sums = json.loads(checksums.read_bytes())
        sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        checksums.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "contradicts raw"):
            experiment.analyze(self.root / "run")

    def test_inflight_safety_cancels_cohort_and_marks_remaining_cells_not_run(self):
        self.config["qps"] = [50, 60]
        self.config["protocol"]["maxInflight"] = 1
        self.server.response_delay = 0.2
        profile = self.run_local()
        self.assertEqual([c["repeatStatuses"] for c in profile["layouts"][0]["cells"]],
                         [["invalid"], ["not-run"]])
        self.assertLessEqual(len(self.server.received), 1)
        evidence = json.loads((self.root / "run/single-q0-r0.json").read_bytes())
        self.assertTrue(any("inflight" in error for error in evidence["errors"]))
        self.assertFalse(evidence["energy"]["valid"])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_prepare_cli_freezes_local_tokenizer_and_loadable_manifest(self):
        spec = importlib.util.spec_from_file_location(
            "benchmark_cli", Path(__file__).resolve().parents[1] / "energyops-benchmark.py")
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        source = self.root / "source.json"
        source.write_text(json.dumps([{"id": "one", "prompt": "a b c"}]))
        tokenizer = self.root / "tokenizer"
        tokenizer.mkdir()
        (tokenizer / "tokenizer.json").write_text("{}")
        loader = SimpleNamespace(from_pretrained=lambda *args, **kwargs: Tokenizer())
        argv = ["energyops-benchmark.py", "prepare", "--source", str(source), "--tokenizer", str(tokenizer),
                "--task", "code-generation", "--min-input-tokens", "1", "--max-input-tokens", "10",
                "--max-tokens", "20", "--context-length", "128", "--output", str(self.root / "frozen")]
        output = io.StringIO()
        with patch("sys.argv", argv), patch.dict("sys.modules", {"transformers": SimpleNamespace(AutoTokenizer=loader)}):
            with redirect_stdout(output):
                self.assertEqual(cli.main(), 0)
        result = json.loads(output.getvalue())
        self.config["workload"].update(manifest="frozen/manifest.json", manifestSHA256=result["manifestSHA256"],
                                       task="code-generation")
        config, records, manifest = self.load()
        self.assertEqual(records[0]["inputTokens"], 3)
        self.assertEqual(config["workload"]["task"], "code-generation")
        self.assertIn("tokenizer.json", manifest["tokenizer"]["fileSHA256"])

    def test_configuration_rejects_identity_hash_layout_and_protocol_mistakes(self):
        original = copy.deepcopy(self.config)
        mutations = [
            lambda c: c["workload"].update(manifestSHA256="bad"),
            lambda c: c["model"].update(revision=""),
            lambda c: c["layouts"][0].update(replicas=2),
            lambda c: c["layouts"][0].update(energyScope="active-only-guessed"),
            lambda c: c["layouts"][0]["endpoints"][0].update(url="http://user:secret@localhost"),
            lambda c: c["protocol"].update(repeats=True),
            lambda c: c["protocol"].update(drainSeconds=0),
            lambda c: c["protocol"].update(sampelSeconds=1),
            lambda c: c["qps"].append(c["qps"][0]),
            lambda c: c["workload"].update(maxTokens=200),
            lambda c: c["workload"].update(allowReuse=False),
        ]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                self.config = copy.deepcopy(original)
                mutation(self.config)
                with self.assertRaises((ValueError, KeyError)):
                    config, records, manifest = self.load()
                    experiment.plan(config, records, manifest)

    def test_dataset_hash_is_checked_independently_of_manifest(self):
        (self.root / "dataset.jsonl").write_text('{"prompt":"tampered"}\n')
        with self.assertRaisesRegex(ValueError, "dataset checksum"):
            self.load()

    def test_preparation_handles_non_qa_tasks_and_excludes_sharegpt_reference(self):
        source = [{"id": "summary", "prompt": "summarize this text"},
                  {"id": "qa", "conversations": [{"from": "human", "value": "question here"},
                                                {"from": "gpt", "value": "SECRET REFERENCE"}]},
                  {"id": "too-long", "prompt": " ".join(["word"] * 30)}]
        rows, rejected = workload.prepare_records(source, Tokenizer(), 2, 10, 20, 100, "completions")
        self.assertEqual([r["sourceID"] for r in rows], ["summary", "qa"])
        self.assertNotIn("SECRET", rows[1]["prompt"])
        self.assertEqual(rejected, {"input-length": 1})
        self.assertEqual(rows[1]["inputTokens"], 3)

    def test_capacity_does_not_bridge_holes_and_efficiency_uses_ratio_of_sums(self):
        self.config["qps"] = [5, 10, 15]
        self.config["protocol"]["repeats"] = 2
        config, records, manifest = self.load()
        planned = experiment.plan(config, records, manifest)
        results = []
        for cell in planned["cells"]:
            status = "inconclusive" if cell["qps"] == 10 else "pass"
            energy, tokens = ((100, 10) if cell["repeat"] == 0 else (20, 10))
            results.append(dict(cell, status=status, servicePass=True,
                                energy={"valid": True, "totalJ": energy},
                                stats={"totalOutputTokens": tokens}))
        profile = experiment.profile_for(planned, results)
        capacity = profile["layouts"][0]["capacity"]
        self.assertEqual(capacity["highestContiguousConfirmedQPS"], 5)
        self.assertTrue(capacity["holesOrInconclusiveCells"])
        self.assertEqual(profile["layouts"][0]["cells"][0]["joulesPerOutputToken"], 6)

    def test_profile_rejects_missing_or_rebound_repeat(self):
        config, records, manifest = self.load()
        planned = experiment.plan(config, records, manifest)
        with self.assertRaisesRegex(ValueError, "missing"):
            experiment.profile_for(planned, [])
        rebound = dict(planned["cells"][0], qps=99, status="invalid")
        with self.assertRaisesRegex(ValueError, "identity"):
            experiment.profile_for(planned, [rebound])


    def test_direct_dcgm_energy_source_is_rejected(self):
        self.config["energy"] = {"source": "dcgm-counter-mj", "url": self.url + "/gpu/metrics"}
        path = self.root / "bad-energy.json"
        path.write_bytes(workload.json_bytes(self.config))
        with self.assertRaisesRegex(ValueError, "cpca-meter"):
            experiment.load_config(path)


if __name__ == "__main__":
    unittest.main()
