import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import contextlib
import io
import json
from pathlib import Path
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from energyops_export_dynamic_dashboard import (
    cohort, digest, export_attempt, export_dynamic, export_dynamic_sources, finalized_fingerprint, initial_observation,
    instant, refresh_export, request_evidence, write_export, zeus_power_control,
)
from energyops_fixed_load_visualization import evidence_ledger


class DynamicDashboardExportTests(unittest.TestCase):
    def test_multiple_projects_keep_each_deployment_and_existing_identity_unchanged(self):
        primary = self.directory / "qwen"
        extra = self.directory / "deepseek"
        primary.mkdir()
        extra.mkdir()

        def fake_export(root, **_):
            name = root.name
            return {"schemaVersion": "energyops-dynamic-dashboard-v1", "skipped": [],
                    "rounds": [{"id": f"dynamic-{name}", "comparisonID": name,
                                "startedAt": "2026-11-20T00:00:00Z" if name == "qwen" else "2026-11-16T00:00:00Z",
                                "defaults": [f"attempt-{name}"],
                                "attempts": [{"id": f"attempt-{name}", "t0": self.summary["t0"],
                                              "deployment": {"name": name, "uid": f"uid-{name}"}}]}]}

        destination = self.directory / "display.json"
        with patch("energyops_export_dynamic_dashboard.export_dynamic", side_effect=fake_export):
            original = export_dynamic_sources([primary])
            destination.write_text(json.dumps(original))
            self.assertTrue(refresh_export(primary, destination, additional_roots=[extra], all_formal=True))
            merged = json.loads(destination.read_text())
            self.assertEqual(merged["rounds"][0], original["rounds"][0])
            self.assertEqual(merged["rounds"][1], fake_export(extra)["rounds"][0])
            self.assertFalse(refresh_export(primary, destination, additional_roots=[extra], all_formal=True))
            stable = destination.read_bytes()
            with self.assertRaisesRegex(ValueError, "previous finalized attempts"):
                refresh_export(primary, destination, all_formal=True)
            self.assertEqual(destination.read_bytes(), stable)
            self.assertEqual(export_dynamic_sources([primary, primary])["rounds"], original["rounds"])
        with self.assertRaisesRegex(ValueError, "must not overlap"):
            export_dynamic_sources([self.directory, primary])
        stable = destination.read_bytes()
        with self.assertRaises(FileNotFoundError):
            refresh_export(primary, destination, additional_roots=[extra / "missing"])
        self.assertEqual(destination.read_bytes(), stable)

    def test_conflicting_project_identities_do_not_replace_the_existing_snapshot(self):
        primary = self.directory / "primary"
        extra = self.directory / "extra"
        primary.mkdir()
        extra.mkdir()
        destination = self.directory / "display.json"
        destination.write_text('{"schemaVersion":"energyops-dynamic-dashboard-v1","rounds":[],"skipped":[]}')
        stable = destination.read_bytes()
        row = {"id": "same-round", "attempts": [{"id": "same-attempt"}], "startedAt": self.summary["t0"]}
        with patch("energyops_export_dynamic_dashboard.export_dynamic", return_value={"rounds": [row], "skipped": []}):
            with self.assertRaisesRegex(ValueError, "conflicting display identities"):
                refresh_export(primary, destination, additional_roots=[extra])
        self.assertEqual(destination.read_bytes(), stable)

    def test_wal_archive_without_sidecars_is_read_without_modifying_evidence(self):
        ledger = self.directory / "ledger.db"
        with sqlite3.connect(ledger) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("CREATE TABLE evidence (value TEXT)")
            db.execute("INSERT INTO evidence VALUES ('sealed')")
        db.close()
        before = {p.name: p.read_bytes() for p in self.directory.iterdir() if p.name.startswith("ledger.db")}
        with evidence_ledger(ledger) as snapshot:
            self.assertEqual(snapshot.execute("SELECT value FROM evidence").fetchall(), [("sealed",)])
        after = {p.name: p.read_bytes() for p in self.directory.iterdir() if p.name.startswith("ledger.db")}
        self.assertEqual(after, before)

    def test_ledger_snapshot_preserves_committed_wal_rows(self):
        ledger = self.directory / "ledger.db"
        db = sqlite3.connect(ledger)
        self.addCleanup(db.close)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("CREATE TABLE evidence (value TEXT)")
        db.commit()
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("INSERT INTO evidence VALUES ('in-wal')")
        db.commit()
        self.assertGreater(Path(str(ledger) + "-wal").stat().st_size, 0)
        with evidence_ledger(ledger) as snapshot:
            self.assertEqual(snapshot.execute("SELECT value FROM evidence").fetchall(), [("in-wal",)])

    def test_gpu_limits_use_bound_journals_and_keep_decision_start_distinct_from_restoration(self):
        folder = self.directory / "zeus-power"
        folder.mkdir()
        base = instant(self.summary["t0"])
        original = {"GPU-1": 400000, "GPU-2": 400000}
        state = {"version": "zeus-power-session-v1", "runID": "Z-run", "original": original,
                 "expected": original, "status": "restored", "restoredAt": base + 753}
        rows = [{"at": base + elapsed, "watts": watts,
                 "powerMilliwatts": {gpu: watts * 1000 for gpu in original}}
                for elapsed, watts in [(.4, 220), (3, 220), (50, 300)]]
        self.write("zeus-power/state.json", state)
        self.write("zeus-power/decisions.jsonl", rows, jsonl=True)
        config = {"request": {"runID": "Z-run"}}
        summary = {**self.summary, "gpuUUIDs": list(original)}
        result = zeus_power_control(self.directory, config, summary)
        self.assertEqual(result["status"], "available")
        self.assertEqual([event["tSeconds"] for event in result["events"]], [.4, 50, 753])
        self.assertEqual(result["events"][0]["limitsWatts"]["GPU-1"], 220)
        self.assertEqual(result["events"][0]["timeSource"], "decision-start")
        self.assertEqual(result["events"][-1]["timeSource"], "restoration-complete")
        state["runID"] = "other-run"
        self.write("zeus-power/state.json", state)
        self.assertEqual(zeus_power_control(self.directory, config, summary)["status"], "unavailable")
        state["runID"] = "Z-run"
        self.write("zeus-power/state.json", state)
        rows[0]["powerMilliwatts"]["GPU-1"] = 300000
        self.write("zeus-power/decisions.jsonl", rows, jsonl=True)
        self.assertEqual(zeus_power_control(self.directory, config, summary)["status"], "unavailable")

    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.directory = Path(self.temporary.name)
        self.config = {
            "dynamic": {"qpsStages": [
                {"name": "valley", "durationSeconds": 1, "startQps": 1, "endQps": 1},
                {"name": "peak", "durationSeconds": 1, "startQps": 1, "endQps": 1}]},
            "slo": {"window": 1_000_000_000, "step": 1_000_000_000,
                    "ttftP99MaxMs": 2000, "tpotP99MaxMs": 100}}
        self.trace = [{"requestID": "formal-request-0", "atSeconds": .25},
                      {"requestID": "formal-request-1", "atSeconds": 1}]
        self.summary = {"formalTraceID": "trace-A", "formalRequests": 2, "t0": "2026-11-19T03:00:00Z"}
        self.write("formal-trace-index.jsonl", self.trace, jsonl=True)
        self.write("formal-boundary.json", {**self.summary, "loadReset": False, "formalOffsetSeconds": 200})
        self.records = [
            {"requestID": "request-prefix", "success": True, "offeredAtSeconds": 199.9},
            {"requestID": "formal-request-0", "success": True, "ttftMs": 40, "tpotMs": 10,
             "offeredAtSeconds": 200.3, "atSeconds": 200.25},
            {"requestID": "formal-request-1", "success": True, "ttftMs": 3000, "tpotMs": 20,
             "offeredAtSeconds": 202.1, "atSeconds": 201}]
        self.write("requests.jsonl", self.records, jsonl=True)

    def write(self, name, data, jsonl=False):
        (self.directory / name).write_text(
            "\n".join(json.dumps(row) for row in data) if jsonl else json.dumps(data))

    def test_formal_offsets_half_open_stages_and_late_offers(self):
        result = request_evidence(self.directory, self.config, self.summary, 2)
        self.assertTrue(result["traceVerified"])
        self.assertEqual(result["recordedRequests"], 2)
        self.assertEqual([row["recordedOfferedQps"] for row in result["arrivalSeries"]], [1, 0, 1])
        self.assertEqual([row["scheduledQps"] for row in result["arrivalSeries"]], [1, 1, 0])
        self.assertEqual([row["quality"]["goodputRate"] for row in result["stages"]], [1, 0])
        self.assertEqual(result["qualitySeries"][1]["quality"]["ttftP99Ms"], 3000)

    def test_power_and_priority_are_opt_in_and_preserve_formal_evidence(self):
        for group, policy in [
            ("Z", {"zeusPower": {"sourceContract": "zeus-max-slowdown-power-v1"}}),
            ("R", {"priority": {"sourceContract": "vllm-native-priority-v1"}}),
        ]:
            config = {**self.config, **policy, "group": group, "comparisonID": "new-policy",
                      "request": {"runID": f"formal-{group}", "initialReplicas": 4, "qps": 1,
                                  "taskSeconds": 2, "drainSeconds": 1, "target": {}}}
            self.write("input.json", config)
            self.write("summary.json", {**self.summary, "group": group,
                                       "comparisonID": "new-policy", "phase": "finished"})
            with self.assertRaises(ValueError):
                export_attempt(self.directory, self.directory.parent)
            result = export_attempt(self.directory, self.directory.parent, include_power_priority=True)
            self.assertEqual(result["group"], group)
            self.assertEqual(result["recordedRequests"], 2)
            self.assertTrue(result["traceVerified"])
            expected_rounds = 0 if group == "R" else 1
            self.assertEqual(len(export_dynamic(self.directory, include_power_priority=True)["rounds"]), expected_rounds)
            cache = {}
            self.assertEqual(len(export_dynamic(self.directory, include_power_priority=True,
                                               attempt_cache=cache)["rounds"]), expected_rounds)
            self.assertEqual(export_dynamic(self.directory, attempt_cache=cache)["rounds"], [])

    def test_zeus_calibration_never_becomes_a_formal_policy_run(self):
        config = {**self.config, "group": "Z", "zeusCalibration": {"watts": 300},
                  "zeusPower": {"sourceContract": "zeus-max-slowdown-power-v1"}}
        self.write("input.json", config)
        self.write("summary.json", {**self.summary, "group": "Z", "phase": "finished"})
        with self.assertRaisesRegex(ValueError, "not calibration"):
            export_attempt(self.directory, self.directory.parent, include_power_priority=True)
        result = export_dynamic(self.directory, include_power_priority=True)
        self.assertEqual(result["rounds"], [])
        self.assertEqual(result["skipped"], [])

    def test_unbound_power_or_priority_identity_is_not_admitted(self):
        for group in ("Z", "R"):
            self.write("input.json", {**self.config, "group": group})
            self.write("summary.json", {**self.summary, "group": group})
            with self.assertRaises(ValueError):
                export_attempt(self.directory, self.directory.parent, include_power_priority=True)

    def test_failed_attempt_without_final_requests_is_not_zero_measurement(self):
        (self.directory / "requests.jsonl").unlink()
        result = request_evidence(self.directory, self.config, self.summary, 2)
        self.assertEqual(result["qualitySeries"], [])
        self.assertIsNone(result["stages"][0]["quality"])
        self.assertEqual(result["arrivalSeries"], [])
        self.assertIsNone(cohort([], {}, 0, 1, self.config["slo"])["successRate"])

    def test_identity_mismatch_disables_trace_and_measurements(self):
        result = request_evidence(self.directory, self.config, {**self.summary, "formalTraceID": "other"}, 2)
        self.assertFalse(result["traceVerified"])
        self.assertIsNone(result["formalTraceID"])
        self.assertEqual(result["qualitySeries"], [])
        self.assertIsNone(result["stages"][0]["quality"])

    def test_legacy_records_without_offer_timestamps_remain_missing(self):
        self.write("requests.jsonl", [{key: value for key, value in row.items()
                                      if key != "offeredAtSeconds"} for row in self.records], jsonl=True)
        result = request_evidence(self.directory, self.config, self.summary, 2)
        self.assertTrue(all(row["recordedOfferedQps"] is None for row in result["arrivalSeries"]))

    def test_changed_sealed_reference_is_rejected(self):
        reference = self.directory / "reference.jsonl"
        reference.write_bytes((self.directory / "formal-trace-index.jsonl").read_bytes())
        self.config["formalTrace"] = {"id": str(reference), "sha256": digest(reference)}
        reference.write_text("changed")
        with self.assertRaisesRegex(ValueError, "sealed replay reference changed"):
            request_evidence(self.directory, self.config, self.summary, 2)

    def test_sealed_poisson_steps_export_without_relaxing_unsealed_plan_validation(self):
        reference = self.directory / "sealed.jsonl"
        reference.write_bytes((self.directory / "formal-trace-index.jsonl").read_bytes())
        config = {**self.config, "group": "P", "comparisonID": "round1",
                  "request": {"runID": "stepped-P", "taskSeconds": 2, "initialReplicas": 4,
                              "drainSeconds": 1, "target": {}},
                  "formalTrace": {"id": str(reference), "sha256": digest(reference)},
                  "dynamic": {"arrivalMode": "poisson", "qpsStages": [
                      {"name": "low", "durationSeconds": 1, "startQps": 1, "endQps": 1},
                      {"name": "high", "durationSeconds": 1, "startQps": 2, "endQps": 2}]}}
        self.write("input.json", config)
        self.write("summary.json", {**self.summary, "group": "P", "comparisonID": "round1", "phase": "finished"})
        visual = {"timeline": [], "actions": [], "analysis": {"energySeries": {"points": []}}}
        with patch("energyops_export_dynamic_dashboard.fixed_load_group_visualization", return_value=visual):
            exported = export_attempt(self.directory, self.directory.parent)
        self.assertTrue(exported["traceVerified"])
        self.assertEqual(exported["formalSeconds"], 2)
        self.assertEqual([row["startQps"] for row in exported["stages"]], [1, 2])
        self.assertEqual(exported["recordedRequests"], 2)
        del config["formalTrace"]
        self.write("input.json", config)
        with self.assertRaisesRegex(ValueError, "continuous"):
            export_attempt(self.directory, self.directory.parent)

    def test_duplicate_formal_requests_are_rejected(self):
        self.write("requests.jsonl", self.records + [self.records[-1]], jsonl=True)
        with self.assertRaisesRegex(ValueError, "duplicate final"):
            request_evidence(self.directory, self.config, self.summary, 2)

    def test_new_strategy_exports_preserve_original_group_and_evidence_and_reject_mismatches(self):
        config = {**self.config, "group": "A", "comparisonID": "aibrix-round",
                  "request": {"runID": "aibrix-A", "qps": 1, "taskSeconds": 2,
                              "initialReplicas": 4, "drainSeconds": 1, "target": {}}}
        summary = {**self.summary, "group": "A", "comparisonID": "aibrix-round", "phase": "finished",
                   "decision": {"outcome": "external-controller", "candidates": None}}
        for group in ("A", "W"):
            config["group"] = summary["group"] = group
            config["request"]["runID"] = f"native-{group}"
            self.write("input.json", config)
            self.write("summary.json", summary)
            before = {path: digest(path) for path in self.directory.iterdir() if path.is_file()}
            result = export_attempt(self.directory, self.directory.parent)
            self.assertEqual((result["group"], result["runID"]), (group, f"native-{group}"))
            self.assertTrue(result["traceVerified"])
            self.assertEqual(result["recordedRequests"], 2)
            self.assertEqual(result["evidence"]["summarySHA256"], digest(self.directory / "summary.json"))
            self.assertEqual({path: digest(path) for path in before}, before)
        config["group"] = "P"
        self.write("input.json", config)
        with self.assertRaisesRegex(ValueError, "supported experiment run"):
            export_attempt(self.directory, self.directory.parent)
        config["group"] = summary["group"] = "unknown"
        self.write("input.json", config)
        self.write("summary.json", summary)
        with self.assertRaisesRegex(ValueError, "supported experiment run"):
            export_attempt(self.directory, self.directory.parent)

    def test_round_identity_prevents_same_trace_cross_round_merge_and_retains_retries(self):
        for name in ("p1", "v1", "v-retry", "p2"):
            path = self.directory / name
            path.mkdir()
            (path / "summary.json").write_text("{}")
            (path / "input.json").write_text('{"dynamic":true}')

        def fake_export(path, _):
            name = path.name
            return {"id": name, "group": "V" if name.startswith("v") else "P",
                    "comparisonID": "round2" if name == "p2" else "round1",
                    "t0": "2026-11-19T04:00:00Z" if name == "p2" else "2026-11-19T03:00:00Z",
                    "formalTraceID": "same-trace", "metrics": {"energyJ": None if name.startswith("v") else 100}}

        with patch("energyops_export_dynamic_dashboard.export_attempt", side_effect=fake_export):
            result = export_dynamic(self.directory)
        self.assertEqual(len(result["rounds"]), 2)
        self.assertEqual(result["rounds"][0]["comparisonID"], "round2")
        self.assertEqual(len(result["rounds"][1]["attempts"]), 3)
        self.assertEqual({row["id"] for row in result["rounds"][1]["attempts"]}, {"p1", "v1", "v-retry"})

    def test_new_strategies_count_independent_rounds_until_comparison_identity_matches(self):
        for group in ("A", "W"):
            directory = self.directory / group
            directory.mkdir()
            (directory / "summary.json").write_text("{}")
            (directory / "input.json").write_text('{"dynamic":true}')

        def fake_export(path, _):
            return {"id": path.name, "group": path.name, "comparisonID": path.name,
                    "t0": self.summary["t0"], "formalTraceID": "same-trace"}

        with patch("energyops_export_dynamic_dashboard.export_attempt", side_effect=fake_export):
            independent = export_dynamic(self.directory)
        self.assertEqual(len(independent["rounds"]), 2)
        self.assertTrue(all(len(row["attempts"]) == len(row["defaults"]) == 1
                            for row in independent["rounds"]))
        with patch("energyops_export_dynamic_dashboard.export_attempt",
                   side_effect=lambda path, root: {**fake_export(path, root), "comparisonID": "serial-round"}):
            serial = export_dynamic(self.directory)
        self.assertEqual(len(serial["rounds"]), 1)
        self.assertEqual(serial["rounds"][0]["defaults"], ["A", "W"])

    def test_atomic_export_does_not_change_source(self):
        before = digest(self.directory / "formal-boundary.json")
        output = self.directory / "output" / "dynamic.json"
        with patch("energyops_export_dynamic_dashboard.export_dynamic", return_value={"rounds": []}):
            write_export(self.directory, output)
        self.assertEqual(json.loads(output.read_text()), {"rounds": []})
        self.assertEqual(digest(self.directory / "formal-boundary.json"), before)
        self.assertEqual(list(output.parent.glob(".dynamic-*")), [])

    def test_fixed_baseline_is_selected_with_p_a_and_k_in_the_same_round(self):
        for group in ("P", "A", "F", "K"):
            directory = self.directory / group
            directory.mkdir()
            (directory / "summary.json").write_text("{}")
            (directory / "input.json").write_text('{"dynamic":true}')
        with patch("energyops_export_dynamic_dashboard.export_attempt",
                   side_effect=lambda path, root: {
                       "id": path.name, "group": path.name, "comparisonID": "pafk",
                       "t0": self.summary["t0"]}):
            result = export_dynamic(self.directory)
        self.assertEqual(len(result["rounds"]), 1)
        self.assertEqual(result["rounds"][0]["defaults"], ["P", "K", "A", "F"])

    def test_all_formal_preserves_legacy_ids_deduplicates_copies_and_excludes_initialization(self):
        for name, t0, phase in [
            ("dynamic/P", self.summary["t0"], "finished"),
            ("new-round/P", self.summary["t0"], "finished"),
            ("new-round/F", self.summary["t0"], "finished"),
            ("new-round/A", "0001-01-01T00:00:00Z", "finished"),
            ("new-round/W", self.summary["t0"], "running"),
        ]:
            path = self.directory / name
            path.mkdir(parents=True)
            (path / "input.json").write_text("{}")
            (path / "summary.json").write_text(json.dumps({"t0": t0, "phase": phase}))

        def fake_export(path, root):
            return {"id": str(path.relative_to(root)), "runID": path.name,
                    "group": path.name, "comparisonID": "same-round",
                    "t0": self.summary["t0"], "deployment": {"uid": "same"},
                    "evidence": {"summarySHA256": path.name}}

        with patch("energyops_export_dynamic_dashboard.export_attempt", side_effect=fake_export):
            result = export_dynamic(self.directory, all_formal=True)
        self.assertEqual(len(result["rounds"]), 1)
        self.assertEqual([(a["group"], a["id"]) for a in result["rounds"][0]["attempts"]],
                         [("P", "P"), ("F", "new-round/F")])
        self.assertEqual(result["skipped"], [])

    def test_skipped_run_tells_the_terminal_why_and_the_file_only_the_kind_of_error(self):
        self.write("input.json", self.config)
        self.write("summary.json", self.summary)
        output = io.StringIO()
        with contextlib.redirect_stderr(output), \
                patch("energyops_export_dynamic_dashboard.export_attempt",
                      side_effect=ValueError("sealed replay reference changed: /data/run")):
            result = export_dynamic(self.directory)
        self.assertIn("sealed replay reference changed: /data/run", output.getvalue())
        self.assertEqual(result["skipped"], [{"source": ".", "reason": "ValueError"}])

    def test_fixed_qps_formal_run_uses_recorded_evidence_without_changing_input(self):
        config = {**self.config, "group": "G", "comparisonID": "fixed-gpu"}
        config.pop("dynamic")
        config["request"] = {"runID": "fixed-G", "qps": 1, "taskSeconds": 2,
                             "initialReplicas": 4, "drainSeconds": 1,
                             "target": {"clusterID": "c", "namespace": "n", "name": "d", "uid": "u"}}
        summary = {**self.summary, "group": "G", "comparisonID": "fixed-gpu", "phase": "finished",
                   "sloPass": False}
        self.write("input.json", config)
        self.write("summary.json", summary)
        before = digest(self.directory / "input.json")
        attempt = export_attempt(self.directory, self.directory.parent)
        self.assertEqual(attempt["group"], "G")
        self.assertEqual(attempt["arrivalMode"], "fixed-qps")
        self.assertFalse(attempt["metrics"]["sloPass"])
        self.assertTrue(attempt["traceVerified"])
        self.assertEqual(attempt["stages"][0]["startQps"], 1)
        self.assertEqual(attempt["deployment"], {**config["request"]["target"], "servedModel": None})
        self.assertEqual(digest(self.directory / "input.json"), before)

    def test_round_defaults_include_four_strategies_or_four_latest_retries_but_not_five(self):
        def persist(root, names):
            for name in names:
                directory = root / name
                directory.mkdir(parents=True)
                (directory / "summary.json").write_text("{}")
                (directory / "input.json").write_text('{"dynamic":true}')

        def fake_export(path, _):
            return {"id": path.name, "group": path.name, "comparisonID": "four-way",
                    "t0": self.summary["t0"]}

        persist(self.directory, ("P", "K", "V", "A", "W"))
        with patch("energyops_export_dynamic_dashboard.export_attempt", side_effect=fake_export):
            result = export_dynamic(self.directory)
        self.assertEqual(result["rounds"][0]["defaults"], ["P", "K", "V", "A"])
        retries = self.directory / "retries"
        persist(retries, ("0", "1", "2", "3", "4"))
        with patch("energyops_export_dynamic_dashboard.export_attempt",
                   side_effect=lambda path, root: {**fake_export(path, root), "group": "P"}):
            result = export_dynamic(retries)
        self.assertEqual(result["rounds"][0]["defaults"], ["1", "2", "3", "4"])

    def test_auto_refresh_ignores_active_runs_updates_completed_runs_and_preserves_history(self):
        root = self.directory / "archives"
        root.mkdir()
        destination = self.directory / "display" / "dynamic.json"

        def persist(group, phase):
            path = root / group
            path.mkdir(exist_ok=True)
            (path / "input.json").write_text('{"dynamic":true}')
            (path / "summary.json").write_text(json.dumps({"phase": phase}))
            return path

        def fake_export(path, _):
            self.assertEqual(json.loads((path / "summary.json").read_text())["phase"], "finished")
            return {"id": path.name, "group": path.name, "comparisonID": path.name,
                    "t0": self.summary["t0"]}

        a = persist("A", "finished")
        cache = {}
        with patch("energyops_export_dynamic_dashboard.export_attempt", side_effect=fake_export) as exporter:
            self.assertTrue(refresh_export(root, destination, attempt_cache=cache))
            stable = destination.read_bytes()
            fingerprint = finalized_fingerprint(root)
            self.assertFalse(refresh_export(root, destination, attempt_cache=cache))
            self.assertEqual(exporter.call_count, 1)
            self.assertEqual(destination.read_bytes(), stable)
            persist("W", "running")
            self.assertEqual(finalized_fingerprint(root), fingerprint)
            self.assertFalse(refresh_export(root, destination, attempt_cache=cache))
            self.assertEqual(destination.read_bytes(), stable)
            persist("W", "finished")
            self.assertNotEqual(finalized_fingerprint(root), fingerprint)
            self.assertTrue(refresh_export(root, destination, attempt_cache=cache))
            self.assertEqual(exporter.call_count, 2)
            self.assertEqual(len(json.loads(destination.read_bytes())["rounds"]), 2)
            (a / "requests.jsonl").write_text("changed evidence")
            refresh_export(root, destination, attempt_cache=cache)
            self.assertEqual(exporter.call_count, 3)
            stable = destination.read_bytes()
            (a / "summary.json").unlink()
            with self.assertRaisesRegex(ValueError, "previous finalized attempts"):
                refresh_export(root, destination, attempt_cache=cache)
            self.assertEqual(destination.read_bytes(), stable)
        self.assertEqual(list(destination.parent.glob(".dynamic-*")), [])

    def test_watch_process_automatically_publishes_a_new_finalized_group(self):
        self.assert_watch_publishes(False)

    def test_watch_process_tracks_new_finalized_groups_in_an_additional_project(self):
        self.assert_watch_publishes(True)

    def assert_watch_publishes(self, additional_project):
        extra = tempfile.TemporaryDirectory()
        self.addCleanup(extra.cleanup)
        config = {**self.config, "group": "A", "comparisonID": "standalone-a",
                  "request": {"runID": "native-A", "qps": 1, "taskSeconds": 2,
                              "initialReplicas": 4, "drainSeconds": 1, "target": {}}}
        summary = {**self.summary, "group": "A", "comparisonID": "standalone-a", "phase": "finished"}
        self.write("input.json", config)
        self.write("summary.json", summary)
        destination = self.directory / "display" / "dynamic.json"
        log = tempfile.NamedTemporaryFile()
        self.addCleanup(log.close)
        process = subprocess.Popen(
            [sys.executable, str((Path(__file__).resolve().parents[1] / ("energyops-export-dynamic-dashboard.py"))),
             "--root", str(self.directory), "--output", str(destination), "--watch",
             "--all-formal", "--interval", ".05",
             *(["--additional-root", extra.name] if additional_project else [])],
            stdout=log, stderr=subprocess.PIPE, text=True)

        def updates():
            return Path(log.name).read_text().count("Dynamic archive sync: updated.")

        def wait_for_rounds(count):
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline and process.poll() is None:
                # The snapshot is replaced before the update is reported.
                if (destination.exists() and len(json.loads(destination.read_bytes())["rounds"]) == count
                        and updates() == count):
                    return
                time.sleep(.02)
            self.fail(f"watcher did not publish {count} rounds")

        try:
            wait_for_rounds(1)
            stable = destination.read_bytes()
            w = (Path(extra.name) if additional_project else self.directory) / "W"
            w.mkdir()
            for name in ("requests.jsonl", "formal-boundary.json", "formal-trace-index.jsonl"):
                shutil.copyfile(self.directory / name, w / name)
            config.pop("dynamic")
            config["group"], config["comparisonID"], config["request"]["runID"] = "W", "standalone-w", "native-W"
            summary.update(group="W", comparisonID="standalone-w", phase="running")
            (w / "input.json").write_text(json.dumps(config))
            (w / "summary.json").write_text(json.dumps(summary))
            time.sleep(.15)
            self.assertEqual(destination.read_bytes(), stable)
            summary["phase"] = "finished"
            (w / "summary.json").write_text(json.dumps(summary))
            wait_for_rounds(2)
        finally:
            process.terminate()
            try:
                _, errors = process.communicate(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                _, errors = process.communicate()
        self.assertEqual((process.returncode, errors), (0, ""))
        self.assertEqual(updates(), 2)

    def test_go_fractional_timestamps_and_zero_placeholders(self):
        self.assertEqual(instant("2026-11-19T03:00:00.12345Z"), instant("2026-11-19T03:00:00.123450Z"))
        self.assertEqual(instant("2026-11-19T03:00:00.123456789Z"), instant("2026-11-19T03:00:00.123456Z"))
        self.assertIsNone(instant("0001-01-01T00:00:00Z"))

    def test_initial_observation_is_the_recorded_baseline_without_retiming_or_inventing_values(self):
        baseline = {"at": "2026-11-19T02:59:59.977431Z", "tSeconds": -.022569,
                    "desiredReplicas": 4, "readyReplicas": 4, "residentGPUCount": None,
                    "residentGPUCountBounds": None}
        summary = {**self.summary, "acquisitionBoundary": {"baselineCompletedAt": baseline["at"]}}
        visual = {"timeline": [
            {**baseline, "at": "2026-11-19T02:59:00Z", "tSeconds": -60},
            dict(baseline), {**baseline, "at": self.summary["t0"], "tSeconds": 0}]}
        before = json.dumps(visual)
        self.assertEqual(initial_observation(visual, summary), baseline)
        self.assertEqual(json.dumps(visual), before)
        self.assertIsNone(initial_observation(visual, self.summary))
        self.assertIsNone(initial_observation({"timeline": []}, summary))
        summary["acquisitionBoundary"]["baselineCompletedAt"] = self.summary["t0"]
        self.assertIsNone(initial_observation(visual, summary))


if __name__ == "__main__":
    unittest.main()
