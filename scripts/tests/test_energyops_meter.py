"""CPU-only Meter forwarding tests; every HTTP endpoint is a localhost fake."""

import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import datetime as dt
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import importlib.util
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from energyops_meter import MeterEmitter


spec = importlib.util.spec_from_file_location("meter_replay", (Path(__file__).resolve().parents[1] / ("energyops-loadgen.py")))
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)


class ForwardingTests(unittest.TestCase):
    def setUp(self):
        self.calls, self.events = [], []
        self.reject_arrival, self.reject_result, self.tamper = False, False, False
        owner = self

        class Fake(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                owner.calls.append(self.path)
                if self.path == "/v1/completions":
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(
                        b'data: {"choices":[{"text":"yes"}]}\n\n'
                        b'data: {"choices":[],"usage":{"prompt_tokens":5,"completion_tokens":1}}\n\n'
                        b'data: [DONE]\n\n')
                    return
                if self.path.endswith("/plan"):
                    self.respond({"kind": "request-plan", "id": data["traceID"], "digest": "a" * 64})
                elif self.path.endswith("/events"):
                    event = data["events"][0]
                    owner.events.append(event)
                    if (event["kind"] == "arrival" and owner.reject_arrival or
                            event["kind"] == "result" and owner.reject_result):
                        self.send_error(503)
                        return
                    self.respond([{"kind": "request-event",
                                   "id": event["traceID"] + "/" + event["requestID"] + "/" + event["kind"],
                                   "digest": "b" * 64}])
                elif self.path.endswith("/quality"):
                    value = {"version": "cpca-meter-request-measurement-v1",
                             "id": "q", "meterID": "meter", "node": "node", "sessionID": "session",
                             "query": data, "at": dt.datetime.now(dt.timezone.utc).isoformat(),
                             "kind": "quality", "planDigest": "a" * 64, "eventsDigest": "c" * 64,
                             "persisted": True,
                             "quality": {"source": "client", "traceID": data["traceID"], "pass": True,
                                         "rollingPass": True}, "digest": ""}
                    raw = json.dumps(value, separators=(",", ":")).encode()
                    value["digest"] = "sha256:" + hashlib.sha256(raw).hexdigest()
                    if owner.tamper:
                        value["meterID"] = "different"
                    self.respond(value)

            def respond(self, value):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps(value, separators=(",", ":")).encode() + b"\n")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Fake)
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()
        self.addCleanup(self.close_server)
        self.url = "http://127.0.0.1:%s" % self.server.server_port
        self.item = {"requestID": "r", "atSeconds": 0, "prompt": "q", "maxTokens": 1,
                     "qualityMode": "nonempty", "inputTokens": 5}
        self.args = SimpleNamespace(
            vllm_url=self.url, model="model", model_token="gateway-token", timeout=1,
            experiment_id="experiment", run_id="run", trace_id="f" * 64,
            quiet=True, energyops_url=None, max_send_lag_ms=1000,
            max_ttft_ms=2000, max_tpot_ms=100, min_success_rate=.99, min_goodput_ratio=.95)
        config = {"meterURL": self.url, "gatewayURL": self.url, "meterID": "meter", "node": "node",
                  "scopeID": "scope", "runID": "run", "targetUID": "target",
                  "nonce": "nonce", "timeoutSeconds": 1}
        self.args.meter_emitter = MeterEmitter(
            config, [self.item], self.args.trace_id, dt.datetime.now(dt.timezone.utc),
            time.monotonic(), "read", "write")

    def close_server(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()

    def run_request(self):
        records = []
        result = replay.run_attempt(self.args, self.item, time.monotonic(), 0, records, threading.Lock())
        return result, records

    def test_existing_replay_forwards_without_prompts_and_preserves_single_token_null(self):
        passed, records = self.run_request()
        self.assertTrue(passed)
        self.assertEqual(self.calls, ["/api/v1/requests/plan", "/api/v1/requests/events",
                                      "/v1/completions", "/api/v1/requests/events"])
        self.assertEqual([e["kind"] for e in self.events], ["arrival", "result"])
        self.assertIsNone(self.events[-1]["tpotMs"])
        self.assertGreaterEqual(self.events[-1]["ttftMs"], records[0]["ttftMs"])
        self.assertNotIn("prompt", self.events[-1])
        self.assertEqual(self.args.meter_emitter.pending, {})
        self.args.meter_emitter.quality(0, .000001, self.args)
        self.tamper = True
        with self.assertRaisesRegex(RuntimeError, "digest mismatch"):
            self.args.meter_emitter.quality(0, .000001, self.args)

    def test_meter_arrival_outage_prevents_inference(self):
        self.reject_arrival = True
        with self.assertRaises(OSError):
            self.run_request()
        self.assertNotIn("/v1/completions", self.calls)
        self.reject_arrival = False
        self.args.meter_emitter.flush()
        self.assertEqual(self.args.meter_emitter.pending, {})
        self.assertFalse(self.events[-1]["success"])

    def test_ambiguous_result_delivery_retries_only_identical_event_not_inference(self):
        self.reject_result = True
        with self.assertRaises(OSError):
            self.run_request()
        first = dict(self.events[-1])
        self.reject_result = False
        self.args.meter_emitter.flush()
        self.assertEqual(self.events[-1], first)
        self.assertEqual(self.calls.count("/v1/completions"), 1)
        with self.assertRaisesRegex(RuntimeError, "never retries"):
            replay.run_attempt(self.args, self.item, time.monotonic(), 1, [], threading.Lock())

    def test_cli_rejects_direct_sensor_and_retry_before_any_replay(self):
        for extra in (["--dcgm-url", "http://not-contacted"], ["--retries", "1"]):
            with patch("sys.argv", ["loadgen", "--trace", "/nonexistent", "--vllm-url", self.url,
                                    "--model", "model", "--meter-config", "/nonexistent",
                                    "--experiment-id", "experiment", "--run-id", "run",
                                    "--retries", "0", *extra]), self.assertRaises(SystemExit):
                replay.main()

    def test_existing_default_attempt_does_not_contact_meter(self):
        self.args.meter_emitter = None
        self.calls.clear()
        passed, records = self.run_request()
        self.assertTrue(passed)
        self.assertEqual(self.calls, ["/v1/completions"])
        self.assertNotIn("meterDispatchLagMs", records[0])



    def test_fixed_load_driver_sample_consumes_meter_snapshot_without_direct_scrape(self):
        import asyncio
        import importlib.util
        from unittest import mock

        spec = importlib.util.spec_from_file_location(
            "energyops_fixed_load_under_test",
            Path(__file__).resolve().parents[2] / "scripts" / "energyops-fixed-load.py",
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)

        driver = mod.Driver.__new__(mod.Driver)
        driver.exit_error = ""
        driver.profile_hardware = None
        driver.aibrix = None
        driver.native = None
        driver.group = "P"
        driver.cfg = {
            "request": {"target": {"namespace": "energyops", "name": "capacity-qwen25-7b"}, "runID": "run-1"},
            "container": "vllm",
            "checkpoint": "/unused",
            "dcgmURL": "http://127.0.0.1:9400/metrics",
        }
        driver.protocol = {
            "steadyWindow": 60_000_000_000,
            "queueBlocks": 6,
            "maxQueueGrowth": 0,
            "sampleInterval": 2_000_000_000,
        }
        driver.pool = ["GPU-1"]
        driver.formal = None
        driver.formal_uids = set()
        driver.entries = {}
        driver.fenced = set()
        driver.admitted = set()
        driver.routes = []
        driver.history = {}
        driver.exits = {}
        driver.gpu_releases = {}
        driver.tasks = set()
        driver.started = None
        driver.started_utc = None
        driver.trace_id = ""
        driver.load_observation = None
        driver.zeus_power = None
        driver.frequency_control = None

        snap = {
            "id": "snap-1",
            "digest": "sha256:abc",
            "energyJoules": {"GPU-1": 4321.5},
            "readings": [
                {
                    "podUID": "uid-1",
                    "pod": "capacity-qwen25-7b-a",
                    "gpuUUIDs": ["GPU-1"],
                    "ready": True,
                    "running": 2,
                    "waiting": 0,
                    "outputTokens": 120,
                }
            ],
        }
        rows = [
            {
                "uid": "uid-1",
                "name": "capacity-qwen25-7b-a",
                "url": "http://10.0.0.1:8000",
                "gpuUUID": "GPU-1",
                "ready": True,
                "deleting": False,
                "metricError": "",
            }
        ]
        routes = [("http://10.0.0.1:8000", "capacity-qwen25-7b-a", "uid-1")]
        with mock.patch.object(driver, "inventory", return_value=(rows, routes, [])),              mock.patch.object(driver, "gpu_allocations", return_value={"uid-1": ["GPU-1"]}),              mock.patch.object(driver, "quality", return_value={}),              mock.patch.object(driver, "metrics", side_effect=AssertionError("must not scrape vLLM directly")),              mock.patch.object(mod.capacity.replay, "read_energy", side_effect=AssertionError("must not read DCGM directly")):
            res = asyncio.run(driver.sample({"meterSnapshot": snap}))

        self.assertEqual(res["energyJ"], {"GPU-1": 4321.5})
        self.assertEqual(len(res["pods"]), 1)
        self.assertEqual(res["pods"][0]["running"], 2.0)
        self.assertEqual(res["pods"][0]["tokens"], 120.0)


    def test_sample_without_meter_snapshot_fails_closed(self):
        import asyncio
        from unittest import mock
        spec = importlib.util.spec_from_file_location(
            "energyops_fixed_load_fail_closed",
            Path(__file__).resolve().parents[2] / "scripts" / "energyops-fixed-load.py",
        )
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        driver = mod.Driver()
        driver.group = "P"
        driver.cfg = {"request": {"target": {"name": "model"}}, "dcgmURL": "http://127.0.0.1:9400/metrics"}
        driver.pool = set()
        with mock.patch.object(driver, "inventory", return_value=([], [], [])), \
             mock.patch.object(driver, "gpu_allocations", return_value={}), \
             mock.patch.object(driver, "quality", return_value={}):
            with self.assertRaisesRegex(RuntimeError, "meterSnapshot is required"):
                asyncio.run(driver.sample({}))

if __name__ == "__main__":
    unittest.main()


class LoadgenSloConfigTests(unittest.TestCase):
    def _load_module(self):
        import importlib.util
        spec = importlib.util.spec_from_file_location(
            "energyops_loadgen",
            Path(__file__).resolve().parents[1] / "energyops-loadgen.py",
        )
        mod = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(mod)
        return mod

    def test_slo_config_defaults_and_cli_override(self) -> None:
        import argparse, tempfile
        mod = self._load_module()
        with tempfile.TemporaryDirectory() as td:
            cfg = Path(td) / "slo.json"
            cfg.write_text(
                json.dumps({"maxTtftMs": 1500.0, "max_tpot_ms": 80.0, "maxInFlight": 128}),
                encoding="utf-8",
            )
            args = argparse.Namespace(
                slo_config=str(cfg),
                max_in_flight=None,
                max_ttft_ms=None,
                max_tpot_ms=60.0,
                min_success_rate=None,
                min_goodput_ratio=None,
            )
            resolved = mod.apply_slo_config(args)
            self.assertEqual(resolved.max_ttft_ms, 1500.0)
            self.assertEqual(resolved.max_tpot_ms, 60.0)
            self.assertEqual(resolved.min_success_rate, 0.99)
            self.assertEqual(resolved.min_goodput_ratio, 0.95)
            self.assertEqual(resolved.max_in_flight, 128)
