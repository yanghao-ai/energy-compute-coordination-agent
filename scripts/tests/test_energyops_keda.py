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
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
import shutil
import tempfile
import threading
import time
import unittest

import energyops_keda as keda

ROOT = Path(__file__).resolve().parents[2]
TARGET = {"namespace": "energyops", "name": "model", "uid": "model-uid"}


def stamp(offset):
    return (dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=offset)).isoformat()


class Cluster:
    """The few API objects the K group touches, kept in memory; every write is recorded."""

    def __init__(self):
        self.scaled, self.hpas, self.writes = [], [], []
        self.lease = {"metadata": {"annotations": {"energyops/target-uid": "model-uid"}},
                      "spec": {"holderIdentity": "owner", "renewTime": stamp(0), "leaseDurationSeconds": 60}}

    def command(self, *args, value=None):
        if args[0] in ("create", "replace", "delete"):
            self.writes.append((args[0], copy.deepcopy(value)))
        if args[0] == "create":
            value = copy.deepcopy(value)
            value["metadata"].update(uid="so-uid", resourceVersion="1")
            value["status"] = {"conditions": [{"type": "Ready", "status": "True"}]}
            self.scaled = [value]
            self.reconcile()
            return json.dumps(value)
        if args[0] == "replace":
            self.scaled = [{**copy.deepcopy(value), "metadata": {**value["metadata"], "resourceVersion": "2"}}]
            self.reconcile()
            return json.dumps(value)
        if args[0] == "delete":
            self.scaled, self.hpas = [], []
            return "{}"
        if args[:2] == ("get", "--raw"):
            return json.dumps({"items": [{"value": "0"}]})
        kind = args[1]
        if kind == "scaledobjects.keda.sh" and len(args) > 2 and not args[2].startswith("-"):
            found = [s for s in self.scaled if s["metadata"]["name"] == args[2]]
            return json.dumps(found[0]) if found else ""
        return json.dumps({
            "lease": self.lease, "deployment": {"metadata": {"uid": "model-uid"}},
            "service": {"spec": {"clusterIP": "10.0.0.1", "ports": [{"port": 9090}]}},
            "scaledobjects.keda.sh": {"items": self.scaled}, "hpa": {"items": self.hpas}}[kind])

    def reconcile(self):
        spec = self.scaled[0]["spec"]
        threshold = spec["triggers"][0]["metadata"]["threshold"]
        self.hpas = [{
            "metadata": {"uid": "hpa-uid", "ownerReferences": [{"uid": "so-uid", "controller": True}]},
            "spec": {"scaleTargetRef": {"name": "model"}, "minReplicas": spec["minReplicaCount"],
                     "maxReplicas": spec["maxReplicaCount"],
                     "behavior": spec["advanced"]["horizontalPodAutoscalerConfig"]["behavior"],
                     "metrics": [{"type": "External", "external": {
                         "metric": {"name": "s0-prometheus"},
                         "target": {"type": "AverageValue", "averageValue": threshold}}}]},
            "status": {"conditions": [{"type": "ScalingActive", "status": "True"}]}}]


class QueueGroupTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.output, self.cluster = Path(temporary.name), Cluster()
        policy = json.loads((ROOT / "examples/energyops/fixed-load-queue-policy-down30.json").read_bytes())
        config = {"kubeconfig": "/kubeconfig", "context": "test", "leaseName": "lease", "validUntil": stamp(600),
                  "nativeKeda": policy, "request": {"runID": "run", "target": TARGET, "initialReplicas": 2,
                                                    "allowedReplicas": [1, 2, 4]}}
        cluster = self.cluster

        class Native(keda.FixedLoadKeda):
            def command(self, *args, value=None):
                return cluster.command(*args, value=value)

            def prometheus(self, query):
                return [{"value": [0, str(time.time())]}]

        self.native = Native(config, self.output, "owner")

    def limits(self):
        spec = self.cluster.scaled[0]["spec"]
        return spec["minReplicaCount"], spec["maxReplicaCount"]

    def test_range_opens_only_on_release_and_freeze_removes_the_writer(self):
        self.assertTrue(self.native.hold()["ready"])
        self.assertEqual(self.limits(), (2, 2))
        self.assertTrue(self.native.release()["ready"])
        self.assertEqual(self.limits(), (1, 4))
        self.assertTrue(self.native.freeze()["gone"])
        self.assertEqual(self.cluster.writes[-1], ("delete", {
            "apiVersion": "v1", "kind": "DeleteOptions", "propagationPolicy": "Foreground",
            "preconditions": {"uid": "so-uid", "resourceVersion": "2"}}))

    def test_another_autoscaler_on_the_target_is_never_adopted(self):
        other = {"metadata": {"name": "other", "uid": "x"}, "spec": {"scaleTargetRef": {"name": "model"}}}
        for scaled, hpas in (([other], []), ([], [other])):
            with self.subTest(scaled=bool(scaled)):
                self.cluster.scaled, self.cluster.hpas = scaled, hpas
                with self.assertRaisesRegex(RuntimeError, "unknown competing"):
                    self.native.hold()
        self.assertEqual(self.cluster.writes, [])

    def test_expired_lease_blocks_release_but_not_freeze(self):
        self.native.hold()
        self.cluster.lease["spec"]["renewTime"] = stamp(-120)
        with self.assertRaisesRegex(RuntimeError, "Lease"):
            self.native.release()
        self.assertEqual(self.limits(), (2, 2))
        self.assertTrue(self.native.freeze()["gone"])

    def test_replaced_object_is_not_deleted(self):
        self.native.hold()
        self.cluster.scaled[0]["metadata"]["uid"] = "someone-else"
        with self.assertRaisesRegex(RuntimeError, "refuses unknown/replaced"):
            self.native.freeze()
        self.assertEqual([w[0] for w in self.cluster.writes], ["create"])

    @unittest.skipUnless(shutil.which("kubectl"), "kubectl not installed")
    def test_kubectl_raw_delete_transmits_uid_precondition_in_request_body(self):
        received = []

        class Handler(BaseHTTPRequestHandler):
            def do_DELETE(self):
                if self.headers.get("Transfer-Encoding") == "chunked":
                    chunks = []
                    while True:
                        size = int(self.rfile.readline().split(b";", 1)[0], 16)
                        if size == 0:
                            self.rfile.readline()
                            break
                        chunks.append(self.rfile.read(size))
                        self.rfile.read(2)
                    payload = b"".join(chunks)
                else:
                    payload = self.rfile.read(int(self.headers.get("Content-Length", "0")))
                received.append((self.path, json.loads(payload)))
                body = json.dumps({"apiVersion": "v1", "kind": "Status", "status": "Success", "code": 200}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass

        server = HTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            config = self.output / "config.json"
            keda.save(config, {"apiVersion": "v1", "kind": "Config",
                               "clusters": [{"name": "test", "cluster": {"server": "http://127.0.0.1:" + str(server.server_port)}}],
                               "contexts": [{"name": "test", "context": {"cluster": "test", "user": "test"}}],
                               "users": [{"name": "test", "user": {}}], "current-context": "test"})
            native = keda.FixedLoadKeda.__new__(keda.FixedLoadKeda)
            native.kube = ["kubectl", "--kubeconfig", str(config), "--request-timeout=5s"]
            native.command("delete", "--raw", "/apis/keda.sh/v1alpha1/namespaces/test/scaledobjects/own",
                           "-f", "-", value={"apiVersion": "v1", "kind": "DeleteOptions",
                                             "preconditions": {"uid": "specific-uid"}})
        finally:
            server.shutdown()
            thread.join()
            server.server_close()
        self.assertEqual(received[0][1]["preconditions"], {"uid": "specific-uid"})


if __name__ == "__main__":
    unittest.main()
