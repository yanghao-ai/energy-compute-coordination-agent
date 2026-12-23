import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = (Path(__file__).resolve().parents[1] / ("label-workload-classes.py"))
spec = importlib.util.spec_from_file_location("class_labels", SCRIPT)
labels = importlib.util.module_from_spec(spec)
spec.loader.exec_module(labels)


class ClassLabelTests(unittest.TestCase):
    def setUp(self):
        self.rows = [{"requestID": f"r-{i}", "atSeconds": i / 10,
                      "requestBodySHA256": str(i % 10) * 64} for i in range(40)]

    def test_exact_deterministic_labels_preserve_order_and_request_fields(self):
        original = json.dumps(self.rows)
        value = labels.build(self.rows, "a" * 64, 20261123, 25)
        self.assertEqual(value["batchRequests"], 10)
        self.assertEqual(value["liveRequests"], 30)
        self.assertEqual(value, labels.build(self.rows, "a" * 64, 20261123, 25))
        self.assertEqual(json.dumps(self.rows), original)
        self.assertEqual([r["requestID"] for r in value["labels"]],
                         [r["requestID"] for r in self.rows])
        self.assertTrue(all("priority" not in row for row in value["labels"]))
        self.assertEqual({r["requestID"]: r["workloadClass"] for r in value["labels"]},
                         {r["requestID"]: r["workloadClass"] for r in
                          labels.build(list(reversed(self.rows)), "a" * 64, 20261123, 25)["labels"]})

    def test_cli_sidecar_verification_refuses_tampering_and_overwrite(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace, sidecar = root / "trace.jsonl", root / "labels.json"
            raw = "".join(json.dumps(row) + "\n" for row in self.rows).encode()
            trace.write_bytes(raw)
            command = [sys.executable, str(SCRIPT), "--trace", str(trace),
                       "--trace-sha256", labels.digest(raw)]
            result = subprocess.run(command + ["--output", str(sidecar)], capture_output=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(trace.read_bytes(), raw)
            self.assertEqual(subprocess.run(command + ["--output", str(sidecar)],
                                           capture_output=True).returncode, 1)
            labels.verify(trace, labels.digest(raw), sidecar)
            value = json.loads(sidecar.read_bytes())
            value["labels"][0]["workloadClass"] = "corrupt"
            sidecar.write_text(json.dumps(value))
            with self.assertRaises(ValueError):
                labels.verify(trace, labels.digest(raw), sidecar)
            trace.write_bytes(raw + b"\n")
            with self.assertRaises(ValueError):
                labels.read_trace(trace, labels.digest(raw))

    def test_invalid_trace_and_percent_rejected(self):
        for percent in (-1, 101, True):
            with self.assertRaises(ValueError):
                labels.build(self.rows, "a" * 64, 0, percent)
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "trace.jsonl"
            for bad in ([self.rows[0], self.rows[0]], [],
                        [{**self.rows[0], "atSeconds": float("nan")}],
                        [{**self.rows[0], "requestBodySHA256": "invalid"}]):
                raw = "".join(json.dumps(row) + "\n" for row in bad).encode()
                path.write_bytes(raw)
                with self.assertRaises(ValueError):
                    labels.read_trace(path, labels.digest(raw))

    def test_sidecar_tool_does_not_change_sealed_execution_file_sets(self):
        import energyops_runtime
        paths = energyops_runtime.execution_files(SCRIPT.parents[1])
        self.assertNotIn(SCRIPT, paths)


if __name__ == "__main__":
    unittest.main()
