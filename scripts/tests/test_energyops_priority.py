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
import importlib.util
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from energyops_bench import requests
from energyops_priority import NativePriority, digest, load_labels, priority_template, validate_config


def load(filename):
    spec = importlib.util.spec_from_file_location(filename.replace("-", "_"), (Path(__file__).resolve().parents[1] / (filename + ".py")))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class PriorityTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        trace = [{"requestID": kind, "atSeconds": i, "requestBodySHA256": "a" * 64}
                 for i, kind in enumerate(("live", "batch"))]
        self.trace = self.ref("trace.jsonl", b"".join((json.dumps(row) + "\n").encode() for row in trace))
        self.labels = self.ref("labels.json", json.dumps({
            "version": "frozen-workload-class-labels-v1", "traceSHA256": self.trace["sha256"],
            "requests": 2, "liveRequests": 1, "batchRequests": 1,
            "labels": [{**row, "workloadClass": row["requestID"]} for row in trace]}).encode())
        self.template = {"spec": {"containers": [{"name": "vllm", "image": "pinned",
                                                 "args": ["/models/qwen", "--dtype", "bfloat16"]}]}}
        self.config = {"group": "R", "maxReplicas": 4, "container": "vllm", "runtimeImage": "pinned",
                       "formalTrace": self.trace, "comparisonID": "independent",
                       "dynamic": {"arrivalMode": "poisson"}, "protocol": {"readyTimeout": 240_000_000_000},
                       "request": {"initialReplicas": 4, "allowedReplicas": [4]},
                       "priority": {"sourceContract": "vllm-native-priority-v1",
                                    "router": "priority-binary-threshold-v1", "fixedPowerWatts": 400,
                                    "labels": self.labels,
                                    "engineTemplateSHA256": digest(priority_template(self.template, "vllm"))}}

    def ref(self, name, raw):
        path = self.root / name
        path.write_bytes(raw)
        return {"id": str(path), "sha256": hashlib.sha256(raw).hexdigest()}

    def test_labels_reject_identity_arrival_class_or_checksum_changes(self):
        for key, value in (("requestID", "other"), ("atSeconds", 0.1),
                           ("requestBodySHA256", "b" * 64), ("workloadClass", "other")):
            with self.subTest(key=key):
                labels = json.loads(Path(self.labels["id"]).read_bytes())
                labels["labels"][0][key] = value
                ref = self.ref("changed.json", json.dumps(labels).encode())
                with self.assertRaises(ValueError):
                    load_labels(self.trace, ref)
        Path(self.labels["id"]).write_text("{}")
        with self.assertRaises(ValueError):
            validate_config(self.config)

    def test_policy_rejects_other_groups_scaling_or_combined_optimizers(self):
        for group in ("P", "A", "K", "W", "Z", "F"):
            with self.subTest(group=group), self.assertRaises(ValueError):
                validate_config({**self.config, "group": group})
            self.assertIsNone(validate_config({"group": group}))
        for change in ({"request": {"initialReplicas": 4, "allowedReplicas": [1, 4]}},
                       {"zeusPower": {"enabled": True}}, {"nativePower": {"enabled": True}}):
            with self.assertRaises(ValueError):
                validate_config({**self.config, **change})

    def test_option_a_live_uses_local_inflight_batch_round_robins_all_routes(self):
        policy = NativePriority(self.config)
        routes = [("one", 8000, "a"), ("two", 8000, "b")]
        tasks = {"a": {1, 2}, "b": {3}}
        self.assertEqual(policy.select({"requestID": "live"}, routes, tasks), routes[1])
        self.assertEqual(policy.select({"requestID": "batch"}, routes, tasks), routes[0])
        self.assertEqual(policy.select({"requestID": "batch"}, routes, tasks), routes[1])
        self.assertEqual(policy.classify({"requestID": "preparation"}), (None, 0))
        self.assertIsNone(policy.select({"requestID": "live"}, [], tasks))

    def test_missing_engine_flag_or_changed_template_or_power_blocks_execution(self):
        policy = NativePriority(self.config)
        with self.assertRaises(ValueError):
            policy.check_engine(self.template)
        candidate = priority_template(self.template, "vllm")
        policy.check_engine(candidate)
        candidate["spec"]["containers"][0]["args"].append("--other")
        with self.assertRaises(ValueError):
            policy.check_engine(candidate)
        policy.check_power({"GPU-1": ["model", "pci", "memory", "driver", "400", "1", "1"]}, ["GPU-1"])
        with self.assertRaises(ValueError):
            policy.check_power({"GPU-1": ["model", "pci", "memory", "driver", "220", "1", "1"]}, ["GPU-1"])
        policy.config["priority"]["fixedPowerWatts"] = 220
        policy.check_power({"GPU-1": ["model", "pci", "memory", "driver", "220", "1", "1"]}, ["GPU-1"])

    def test_priority_preparation_changes_only_policy_and_never_mutates_source(self):
        tool = load("energyops-prepare-priority")
        config = copy.deepcopy(self.config)
        config["request"]["target"] = {"uid": "uid", "name": "qwen", "namespace": "test"}
        deployment = {"metadata": {**config["request"]["target"], "resourceVersion": "1"},
                      "spec": {"template": copy.deepcopy(self.template)}}
        before = copy.deepcopy(deployment)
        result = tool.prepare(config, Path(self.labels["id"]), deployment, self.root / "prepared", 220)
        self.assertEqual(deployment, before)
        self.assertFalse(result["executionEnabled"])
        self.assertEqual(result["formalTrace"], config["formalTrace"])
        self.assertEqual(result["priority"]["fixedPowerWatts"], 220)
        candidate = json.loads((self.root / "prepared/engine-priority.template.json").read_bytes())
        candidate["spec"]["containers"][0]["args"] = candidate["spec"]["containers"][0]["args"][:-2]
        self.assertEqual(candidate, self.template)

    def test_http_priority_is_explicit_and_ordinary_calls_do_not_leak_row_priority(self):
        async def scenario():
            received = []
            async def server(reader, writer):
                headers = await reader.readuntil(b"\r\n\r\n")
                length = int(next(line.split(b":")[1] for line in headers.split(b"\r\n")
                                  if line.lower().startswith(b"content-length:")))
                received.append(json.loads(await reader.readexactly(length)))
                body = ('data: {"choices":[{"text":"ok"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}\n\n'
                        'data: [DONE]\n\n').encode()
                writer.write(b"HTTP/1.1 200 OK\r\nContent-Length: " + str(len(body)).encode() +
                             b"\r\n\r\n" + body)
                await writer.drain()
                writer.close()
                await writer.wait_closed()
            listener = await asyncio.start_server(server, "127.0.0.1", 0)
            async with listener:
                port = listener.sockets[0].getsockname()[1]
                item = {"requestID": "q", "atSeconds": 0, "maxTokens": 16, "temperature": 0,
                        "seed": 1, "prompt": "hello", "inputTokens": 1, "priority": -1}
                for priority in (None, -1, 1, 0):
                    result = await requests.completion("127.0.0.1", port, item, time.monotonic(),
                                                       2, "model", priority=priority)
                    self.assertTrue(result["success"], result["error"])
            self.assertNotIn("priority", received[0])
            self.assertEqual([body["priority"] for body in received[1:]], [-1, 1, 0])
        asyncio.run(scenario())

    def test_three_replica_preparation_preserves_trace_and_fixed_policy(self):
        tool = load("energyops-prepare-priority")
        config = copy.deepcopy(self.config)
        config["request"]["target"] = {"uid": "uid", "name": "qwen", "namespace": "test"}
        deployment = {"metadata": {**config["request"]["target"], "resourceVersion": "1"},
                      "spec": {"template": copy.deepcopy(self.template)}}
        result = tool.prepare(config, Path(self.labels["id"]), deployment, self.root / "three", 400, 3)
        self.assertEqual(result["request"]["initialReplicas"], 3)
        self.assertEqual(result["request"]["allowedReplicas"], [3])
        self.assertEqual(result["maxReplicas"], 4)
        self.assertEqual(result["formalTrace"], self.trace)
        self.assertEqual(result["priority"]["labels"], self.labels)
        self.assertEqual(validate_config(result), {"live": "live", "batch": "batch"})
        for invalid in (0, -1, True):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                tool.prepare(config, Path(self.labels["id"]), deployment, self.root / "invalid", 400, invalid)
            with self.subTest(watts=invalid), self.assertRaises(ValueError):
                tool.prepare(config, Path(self.labels["id"]), deployment, self.root / "invalid", invalid, 3)

    def test_three_replica_display_uses_actual_pods_and_rejects_missing_assignment(self):
        from energyops_priority import priority_scheduling
        config = copy.deepcopy(self.config)
        config["request"].update(initialReplicas=3, allowedReplicas=[3], taskSeconds=720,
                                 target={"uid": "target"})
        (self.root / "formal-boundary.json").write_text(json.dumps({"formalOffsetSeconds": 10}))
        preflight = {"target": {"uid": "target"}, "assignments": [
            {"uid": str(i), "pod": "pod-" + str(i)} for i in range(3)]}
        path = self.root / "preflight.json"
        path.write_text(json.dumps(preflight))
        rows = [{"requestID": kind, "success": True, "attempt": 0, "workloadClass": kind,
                 "priority": -1 if kind == "live" else 1,
                 "routingPolicy": config["priority"]["router"], "gatewayWaitMs": 0,
                 "podUID": str(i), "offeredAtSeconds": 10 + i}
                for i, kind in enumerate(("live", "batch"))]
        (self.root / "requests.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
        summary = {"phase": "finished", "chainPass": True, "formalRequests": 2}
        result = priority_scheduling(self.root, config, summary, trace_verified=True, arrival_horizon=720)
        self.assertEqual(result["status"], "available")
        self.assertEqual(result["fixedReplicas"], 3)
        self.assertEqual(len(result["replicas"]), 3)
        self.assertEqual(result["totals"], {"live": 1, "batch": 1})
        self.assertEqual(result["powerLimitWatts"], 400)
        self.assertEqual(len(result["bins"]["live"]), 24)
        preflight["assignments"].pop()
        path.write_text(json.dumps(preflight))
        self.assertEqual(priority_scheduling(self.root, config, summary, trace_verified=True,
                                            arrival_horizon=720)["status"], "unavailable")

    def test_driver_priority_transport_keeps_item_and_arrival_unchanged(self):
        module = load("energyops-fixed-load")
        driver = module.Driver()
        driver.cfg = {**self.config, "servedModel": "model"}
        driver.priority = NativePriority(self.config)
        driver.protocol = {"requestTimeout": 1_000_000_000}
        driver.request_policy = {"api": "completions"}
        item = {"requestID": "live", "atSeconds": 1}
        before = copy.deepcopy(item)
        async def transport(*args, **kwargs):
            self.assertEqual(args[2], item)
            self.assertEqual(args[3], 123)
            self.assertEqual(kwargs["priority"], -1)
            return {"success": True}
        with patch.object(module.benchmark_requests, "completion", side_effect=transport):
            self.assertTrue(asyncio.run(driver.completion("one", 8000, item, 123))["success"])
        self.assertEqual(item, before)

    def test_driver_tracks_routing_load_synchronously_and_releases_completed_tasks(self):
        driver = load("energyops-fixed-load").Driver()
        async def scenario():
            gate = asyncio.Event()
            task = asyncio.create_task(gate.wait())
            driver.track(task, ("one", 8000, "pod"))
            self.assertEqual(len(driver.pod_tasks["pod"]), 1)
            gate.set()
            await task
            await asyncio.sleep(0)
            self.assertEqual(len(driver.pod_tasks["pod"]), 0)
        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
