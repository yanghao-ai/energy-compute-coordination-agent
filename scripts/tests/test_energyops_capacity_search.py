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
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch
from contextlib import redirect_stdout, redirect_stderr

from energyops_bench import capacity, experiment, workload


BOUNDS = {"minQPS": 1, "maxQPS": 4, "coarseStepQPS": 2, "resolutionQPS": 0.25,
          "maxTrialsPerLayout": 8, "budgetSeconds": 5000}


class CapacityAlgorithmTests(unittest.TestCase):
    def test_coarse_first_rejection_then_precision_refinement(self):
        search = capacity.CapacitySearch(BOUNDS)
        seen = []
        while search.next() is not None:
            trial = search.next()
            seen.append((trial["qps"], trial["phase"]))
            search.record(trial, "pass" if trial["qps"] <= 2.6 else "rejected")
        self.assertEqual(seen, [(1, "coarse"), (3, "coarse"), (2, "refine"),
                                (2.5, "refine"), (2.75, "refine")])
        summary = search.summary()
        self.assertEqual(summary["status"], "bracket-confirmed")
        self.assertEqual(summary["lowerConfirmedQPS"], 2.5)
        self.assertEqual(summary["upperConfirmedRejectedQPS"], 2.75)
        self.assertLessEqual(summary["intervalWidthQPS"], BOUNDS["resolutionQPS"])

    def test_ceiling_pass_is_only_a_lower_bound(self):
        search = capacity.CapacitySearch(BOUNDS)
        while search.next():
            search.record(search.next(), "pass")
        self.assertEqual([t["qps"] for t in search.trials], [1, 3, 4])
        self.assertEqual(search.summary()["status"], "search-ceiling-passed")
        self.assertIsNone(search.summary()["upperConfirmedRejectedQPS"])

    def test_rejected_minimum_does_not_claim_zero_capacity(self):
        search = capacity.CapacitySearch(BOUNDS)
        search.record(search.next(), "rejected")
        self.assertIsNone(search.next())
        self.assertEqual(search.summary()["status"], "minimum-rejected")
        self.assertIsNone(search.summary()["lowerConfirmedQPS"])

    def test_trial_limit_and_inconclusive_results_stop_without_extrapolation(self):
        for reason in ("trial-budget-exhausted", "inconclusive"):
            search = capacity.CapacitySearch(dict(BOUNDS, maxTrialsPerLayout=1))
            search.record(search.next(), "pass" if reason == "trial-budget-exhausted" else "inconclusive")
            self.assertIsNone(search.next())
            self.assertEqual(search.summary()["status"], reason)

    def test_mixed_repeats_are_not_confirmed_capacity(self):
        self.assertEqual(capacity.classify(["pass", "rejected"], 2), "inconclusive")
        self.assertEqual(capacity.classify(["pass"], 2), "inconclusive")
        self.assertEqual(capacity.classify(["pass", "invalid"], 2), "invalid")

    def test_decimal_midpoints_do_not_accumulate_binary_rounding_errors(self):
        search = capacity.CapacitySearch(dict(BOUNDS, minQPS=0.1, maxQPS=0.9,
                                             coarseStepQPS=0.4, resolutionQPS=0.1))
        while search.next():
            trial = search.next()
            search.record(trial, "pass" if trial["qps"] <= 0.6 else "rejected")
        self.assertEqual(search.summary()["lowerConfirmedQPS"], 0.6)
        self.assertEqual(search.summary()["upperConfirmedRejectedQPS"], 0.7)
        self.assertEqual(search.summary()["intervalWidthQPS"], 0.1)

    def test_predicted_endpoints_expand_one_qps_then_refine_first_rejection(self):
        search = capacity.CapacitySearch(dict(BOUNDS, minQPS=50, maxQPS=100,
                                             predictionMaxQPS=52, expansionStepQPS=1))
        while search.next():
            trial = search.next()
            search.record(trial, "pass" if trial["qps"] <= 53.5 else "rejected")
        self.assertEqual([(t["qps"], t["phase"]) for t in search.trials],
                         [(50, "coarse"), (52, "coarse"), (53, "expand"), (54, "expand"),
                          (53.5, "refine"), (53.75, "refine")])
        self.assertEqual(search.summary()["status"], "bracket-confirmed")

    def test_expansion_clips_last_step_to_user_ceiling_and_respects_trial_limit(self):
        search = capacity.CapacitySearch(dict(BOUNDS, minQPS=50, maxQPS=53.5,
                                             predictionMaxQPS=52, expansionStepQPS=1))
        while search.next():
            search.record(search.next(), "pass")
        self.assertEqual([t["qps"] for t in search.trials], [50, 52, 53, 53.5])
        self.assertEqual(search.summary()["status"], "search-ceiling-passed")
        self.assertIsNone(search.summary()["upperConfirmedRejectedQPS"])
        limited = capacity.CapacitySearch(dict(BOUNDS, minQPS=50, maxQPS=100,
                                              predictionMaxQPS=52, expansionStepQPS=1, maxTrialsPerLayout=3))
        while limited.next():
            limited.record(limited.next(), "pass")
        self.assertEqual([t["qps"] for t in limited.trials], [50, 52, 53])
        self.assertEqual(limited.summary()["status"], "trial-budget-exhausted")

    def guided_search(self):
        return capacity.CapacitySearch(dict(BOUNDS, minQPS=5, maxQPS=40,
                                            startingQPS=18, resolutionQPS=0.5,
                                            maxTrialsPerLayout=12))

    def test_guided_mixed_start_explores_both_sides_without_confirming_the_hole(self):
        search = self.guided_search()
        for expected, status in ((18, "inconclusive"), (17.5, "pass"), (18.5, "pass"),
                                 (19, "pass"), (19.5, "rejected")):
            trial = search.next()
            self.assertEqual(trial["qps"], expected)
            search.record(trial, status)
            if status == "inconclusive":
                self.assertIsNone(search.lower)
                self.assertIsNone(search.upper)
        summary = search.summary()
        self.assertEqual(summary["status"], "bracket-confirmed")
        self.assertEqual((summary["lowerConfirmedQPS"], summary["upperConfirmedRejectedQPS"]), (19, 19.5))
        self.assertEqual(search.trials[0]["status"], "inconclusive")

    def test_guided_rejected_prediction_descends_to_a_measured_passing_bound(self):
        search = self.guided_search()
        while search.next():
            trial = search.next()
            search.record(trial, "pass" if trial["qps"] <= 17 else "rejected")
        self.assertEqual([t["qps"] for t in search.trials], [18, 17.5, 17])
        self.assertEqual(search.summary()["status"], "bracket-confirmed")
        self.assertEqual(search.summary()["upperConfirmedRejectedQPS"], 17.5)

    def test_guided_uncertain_interior_does_not_fabricate_resolution_or_retry_itself(self):
        search = self.guided_search()
        for status in ("inconclusive", "pass", "rejected"):
            search.record(search.next(), status)
        summary = search.summary()
        self.assertEqual(summary["status"], "inconclusive")
        self.assertEqual((summary["lowerConfirmedQPS"], summary["upperConfirmedRejectedQPS"]), (17.5, 18.5))
        self.assertEqual(summary["intervalWidthQPS"], 1)
        self.assertEqual([t["qps"] for t in search.trials], [18, 17.5, 18.5])
        self.assertIsNone(search.next())

    def test_guided_all_uncertain_results_respect_hard_bounds_and_trial_budget(self):
        for limit, reason, rates in ((12, "inconclusive", [18, 17.5, 18.5, 17, 19]),
                                    (3, "trial-budget-exhausted", [18, 17.5, 18.5])):
            search = capacity.CapacitySearch(dict(BOUNDS, minQPS=17, maxQPS=19, startingQPS=18,
                                                  resolutionQPS=0.5, maxTrialsPerLayout=limit))
            while search.next():
                search.record(search.next(), "inconclusive")
            self.assertEqual([t["qps"] for t in search.trials], rates)
            self.assertEqual(search.summary()["status"], reason)
            self.assertIsNone(search.lower)
            self.assertIsNone(search.upper)

    def test_guided_floor_ceiling_and_invalid_results_are_not_relabeled_as_brackets(self):
        for outcome, reason, bound in (("pass", "search-ceiling-passed", "upperConfirmedRejectedQPS"),
                                       ("rejected", "minimum-rejected", "lowerConfirmedQPS"),
                                       ("invalid", "invalid", "lowerConfirmedQPS")):
            search = capacity.CapacitySearch(dict(BOUNDS, minQPS=17.75, maxQPS=18.25,
                                                  startingQPS=18, resolutionQPS=0.5))
            while search.next():
                search.record(search.next(), outcome)
            summary = search.summary()
            self.assertEqual(summary["status"], reason)
            self.assertIsNone(summary[bound])
            self.assertTrue(all(17.75 <= t["qps"] <= 18.25 for t in search.trials))


class CapacityRunnerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        data = workload.json_bytes({"sourceID": "one", "prompt": "a b c", "inputTokens": 3})
        (self.root / "dataset.jsonl").write_bytes(data)
        manifest = {"task": "summarization",
                    "dataset": {"file": "dataset.jsonl", "records": 1, "sha256": hashlib.sha256(data).hexdigest()},
                    "inference": {"api": "completions"}, "tokenizer": {"digest": "local-v1"},
                    "quality": {"semanticCorrectnessAssessed": False}}
        raw = workload.json_bytes(manifest)
        (self.root / "manifest.json").write_bytes(raw)
        self.config = {
            "version": "energyops-benchmark-v1", "experimentID": "capacity-test",
            "engine": {"type": "vllm", "version": "0.19.0"},
            "model": {"name": "alternative", "revision": "local", "runtime": "vllm", "runtimeImage": "local-image"},
            "workload": {"manifest": "manifest.json", "manifestSHA256": hashlib.sha256(raw).hexdigest(),
                         "task": "summarization", "minInputTokens": 1, "maxInputTokens": 10,
                         "maxTokens": 20, "contextLength": 128, "allowReuse": True},
            "layouts": [self.layout("single", 1), self.layout("double", 2)],
            "replicaBounds": {"min": 1, "max": 2, "step": 1},
            "energy": {"source": "cpca-meter", "url": "http://127.0.0.1:9", "meterID": "test-meter", "scopeID": "test-scope"},
            "capacitySearch": dict(BOUNDS), "seed": 42,
            "protocol": {"warmupRequests": 0, "settleSeconds": 0, "repeats": 2},
            "slo": {"minRequests": 10}}

    def tearDown(self):
        self.temporary.cleanup()

    def layout(self, name, count):
        return {"name": name, "replicas": count, "deploymentIdentity": "declared-uid",
                "energyScope": "resident-active-fixed-pool", "gpuUUIDs": ["GPU-one"],
                "endpoints": [{"url": f"http://127.0.0.1:9/replica-{i}", "identity": f"replica-{i}"}
                              for i in range(count)]}

    def load(self):
        (self.root / "config.json").write_bytes(workload.json_bytes(self.config))
        return experiment.load_config(self.root / "config.json")

    def measured(self, config, layout, trace, passing):
        records = [dict(requestID=r["requestID"], attempt=0, atSeconds=r["atSeconds"],
                        success=True, qualityPass=True, inputTokens=3, outputTokens=4,
                        ttftMs=10 if passing else 3000, tpotMs=2, e2eMs=20,
                        sendLagMs=0, error="") for r in trace]
        samples = []
        for at in range(0, config["protocol"]["measurementSeconds"] + 1, 2):
            energy = {"sampledAt": "test", "monotonicSeconds": 1000 + at,
                      "energyJ": {gpu: 100 + 10 * at for gpu in layout["gpuUUIDs"]}}
            samples.append({"atSeconds": at, "monotonicSeconds": 1000 + at, "energy": energy,
                            "pods": {e["identity"]: {"running": 0, "waiting": 0} for e in layout["endpoints"]}})
        return experiment.assess(config, layout, trace, records, samples, [])

    def test_adaptive_plan_is_offline_and_does_not_fabricate_future_trials(self):
        with patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            config, records, manifest = self.load()
            planned = experiment.plan(config, records, manifest)
        self.assertEqual(planned["version"], "energyops-capacity-plan-v1")
        self.assertNotIn("cells", planned)
        self.assertEqual(planned["boundaries"]["replicaCounts"], [1, 2])

    def test_real_assessment_drives_search_and_sealed_offline_replay(self):
        observed, events = [], []

        async def measure(config, layout, trace):
            trial_qps = current_qps[0]
            observed.append((layout["name"], trial_qps))
            return self.measured(config, layout, trace, trial_qps <= (2.6 if layout["replicas"] == 1 else 4))

        original = capacity.trace_for
        current_qps = [None]

        def trace(config, records, qps, repeat):
            current_qps[0] = qps
            return original(config, records, qps, repeat)

        config, records, manifest = self.load()
        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure), \
                patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            profile = asyncio.run(experiment.execute(config, records, manifest, self.root / "run",
                                                     enabled=True, progress=events.append))
        self.assertEqual(profile["layouts"][0]["capacity"]["lowerConfirmedQPS"], 2.5)
        self.assertEqual(profile["layouts"][0]["capacity"]["upperConfirmedRejectedQPS"], 2.75)
        self.assertEqual(profile["layouts"][1]["capacity"]["status"], "search-ceiling-passed")
        self.assertEqual(profile, experiment.analyze(self.root / "run"))
        self.assertEqual(len([e for e in events if e["event"] == "capacity-layout-complete"]), 2)
        self.assertEqual(observed[:4], [("single", 1), ("single", 1), ("single", 3), ("single", 3)])
        self.assertFalse(profile["deploymentWrites"])

    def test_inconclusive_layout_does_not_block_other_layouts(self):
        async def measure(config, layout, trace):
            result = self.measured(config, layout, trace, True)
            if layout["replicas"] == 1:
                means = [0, 0, 0, 5, 0, 2]
                for sample in result["samples"]:
                    if sample["atSeconds"] < 180:
                        for pod in sample["pods"].values():
                            pod["waiting"] = means[sample["atSeconds"] // 30]
                result = experiment.assess(config, layout, trace, result["requests"], result["samples"], [])
            return result

        config, records, manifest = self.load()
        with patch.object(experiment, "prepare", new=AsyncMock()), patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "run", enabled=True))
        self.assertEqual(profile["layouts"][0]["capacity"]["status"], "inconclusive")
        self.assertEqual(profile["layouts"][0]["capacity"]["trialCount"], 1)
        self.assertEqual(profile["layouts"][1]["capacity"]["status"], "search-ceiling-passed")
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_safety_failure_marks_other_layouts_unrun(self):
        config, records, manifest = self.load()
        events = []
        with patch.object(experiment, "prepare", new=AsyncMock(side_effect=ValueError("GPU temperature safety limit"))):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "run",
                                                   enabled=True, progress=events.append))
        self.assertEqual([p["capacity"]["status"] for p in profile["layouts"]], ["invalid", "not-run"])
        self.assertEqual([e["errors"] for e in events if e["event"] == "capacity-trial-complete"],
                         [["GPU temperature safety limit"]])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_total_budget_exhaustion_launches_no_additional_requests(self):
        config, records, manifest = self.load()
        ticks = iter([0, 6000, 6000])
        with patch.object(experiment, "prepare", new=AsyncMock()) as prepare:
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "run",
                                                   enabled=True, clock=lambda: next(ticks)))
        prepare.assert_not_awaited()
        self.assertEqual([p["capacity"]["status"] for p in profile["layouts"]],
                         ["time-budget-exhausted", "not-run"])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_budget_expiring_during_preparation_cancels_work_and_preserves_partial_repeats(self):
        async def slow_prepare(*args):
            await asyncio.sleep(0.1)

        config, records, manifest = self.load()
        ticks = iter([0, 0, 4999.98, 4999.99, 5000.01, 5000.02, 5000.03, 5000.04])
        with patch.object(experiment, "prepare", new=AsyncMock(side_effect=slow_prepare)) as prepare, \
                patch.object(experiment, "run_cell", new=AsyncMock()) as measure:
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "run",
                                                   enabled=True, clock=lambda: next(ticks)))
        self.assertEqual(prepare.await_count, 1)
        measure.assert_not_awaited()
        self.assertEqual(profile["layouts"][0]["capacity"]["status"], "time-budget-exhausted")
        self.assertEqual(profile["layouts"][0]["trials"][0]["repeatStatuses"], ["invalid", "not-run"])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_configuration_rejects_unsafe_search_bounds_and_short_confirmations(self):
        original = copy.deepcopy(self.config)
        mutations = [
            lambda c: c.update(qps=[1, 2]),
            lambda c: c["capacitySearch"].update(minQPS=4),
            lambda c: c["capacitySearch"].update(resolutionQPS=0),
            lambda c: c["capacitySearch"].update(maxTrialsPerLayout=True),
            lambda c: c["capacitySearch"].update(budgetSeconds=1),
            lambda c: c["protocol"].update(repeats=1),
            lambda c: c["protocol"].update(measurementSeconds=59),
            lambda c: c["capacitySearch"].update(maxTrialsPerLayout=100),
            lambda c: c["capacitySearch"].update(maxQPS=1e100),
            lambda c: c["protocol"].update(maxRequestsPerCell=10),
        ]
        for mutation in mutations:
            with self.subTest(mutation=mutation):
                self.config = copy.deepcopy(original)
                mutation(self.config)
                with self.assertRaises(ValueError):
                    self.load()

    def test_search_trace_is_identical_for_same_qps_repeat_across_layouts(self):
        config, records, manifest = self.load()
        first = capacity.trace_for(config, records, 2.5, 0)
        second = capacity.trace_for(config, records, 2.5, 0)
        self.assertEqual(first, second)
        self.assertNotEqual(first, capacity.trace_for(config, records, 2.5, 1))

    def scaled_run(self, thresholds, directory="scaled-run", clock=None, events=None, outcomes=None):
        config, records, manifest = self.load()
        original = capacity.trace_for
        current, seen = [None], []
        overrides = {key: iter(values) for key, values in (outcomes or {}).items()}

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            seen.append((layout["name"], current[0]))
            status = "pass" if current[0] <= thresholds[layout["replicas"]] else "rejected"
            key = (layout["replicas"], current[0])
            if key in overrides:
                status = next(overrides[key], status)
            result = self.measured(config, layout, trace, status != "rejected")
            if status == "inconclusive":
                means = [0, 0, 0, 5, 0, 2]
                for sample in result["samples"]:
                    if sample["atSeconds"] < 180:
                        for pod in sample["pods"].values():
                            pod["waiting"] = means[sample["atSeconds"] // 30]
                result = experiment.assess(config, layout, trace, result["requests"], result["samples"], [])
                self.assertEqual(result["status"], "inconclusive")
            return result

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure), \
                patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / directory,
                                                   enabled=True, progress=events.append if events is not None else None,
                                                   clock=clock))
        self.assertEqual(profile, experiment.analyze(self.root / directory))
        return profile, seen

    def test_single_replica_25_26_guides_double_50_52_and_adjacent_26_is_retested(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True,
                                              minQPS=10, maxQPS=100, coarseStepQPS=10, resolutionQPS=1)
        self.config["layouts"].reverse()
        events = []
        profile, seen = self.scaled_run({1: 25, 2: 50}, events=events)
        first, second = profile["layouts"]
        self.assertEqual(first["layout"]["replicas"], 1)
        self.assertEqual((first["capacity"]["lowerConfirmedQPS"], first["capacity"]["upperConfirmedRejectedQPS"]),
                         (25, 26))
        self.assertEqual((second["searchRange"]["minQPS"], second["searchRange"]["maxQPS"]), (50, 52))
        self.assertEqual([t["qps"] for t in second["trials"]], [50, 52, 51])
        paired = profile["adjacentVerifications"][0]
        self.assertEqual(paired["qps"], 26)
        self.assertTrue(paired["verified"])
        self.assertEqual(paired["sourceRepeatStatuses"], ["rejected", "rejected"])
        self.assertEqual(paired["targetRepeatStatuses"], ["pass", "pass"])
        self.assertEqual(seen.count(("single", 26)), 4)
        self.assertEqual(seen.count(("double", 26)), 2)
        self.assertEqual(profile["adjacentVerifications"][1]["status"], "next-layout-missing")
        self.assertEqual(len([e for e in events if e["event"] == "capacity-adjacent-complete"]), 2)

    def test_multiple_only_range_never_expands_when_both_ends_pass_or_minimum_rejects(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True, maxQPS=8)
        for threshold in (6, 4.9):
            with self.subTest(threshold=threshold):
                profile, seen = self.scaled_run({1: 2.6, 2: threshold}, directory=f"nearby-{threshold}")
                second = profile["layouts"][1]
                self.assertEqual(second["capacity"]["status"], "predicted-range-unconfirmed")
                self.assertTrue(all(5 <= trial["qps"] <= 5.5 for trial in second["trials"]))
                self.assertFalse(second["searchRange"]["expansionAllowed"])
                self.assertTrue(profile["adjacentVerifications"][0]["verified"])

    def test_scaled_25_26_expands_double_through_53_54_to_rejected_55_without_adjacent_trials(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True,
                                              expansionStepQPS=1, verifyAdjacent=False,
                                              minQPS=10, maxQPS=100, coarseStepQPS=10, resolutionQPS=1)
        events = []
        profile, seen = self.scaled_run({1: 25, 2: 54}, events=events)
        second = profile["layouts"][1]
        self.assertEqual([t["qps"] for t in second["trials"]], [50, 52, 53, 54, 55])
        self.assertEqual(second["capacity"]["lowerConfirmedQPS"], 54)
        self.assertEqual(second["capacity"]["upperConfirmedRejectedQPS"], 55)
        self.assertTrue(second["searchRange"]["expansionAllowed"])
        self.assertEqual(second["searchRange"]["expansionMaxQPS"], 100)
        self.assertFalse(profile["adjacentVerifications"])
        self.assertFalse(any(e["event"] == "capacity-adjacent-complete" for e in events))
        self.assertTrue(all(qps >= 50 for name, qps in seen if name == "double"))

    def test_scaled_expansion_ceiling_is_not_a_confirmed_rejection(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True,
                                              maxQPS=6.25, verifyAdjacent=False)
        profile, seen = self.scaled_run({1: 2.6, 2: 10})
        second = profile["layouts"][1]
        self.assertEqual([t["qps"] for t in second["trials"]], [5, 5.5, 6.25])
        self.assertEqual(second["capacity"]["status"], "search-ceiling-passed")
        self.assertIsNone(second["capacity"]["upperConfirmedRejectedQPS"])
        self.assertTrue(all(qps <= 6.25 for _, qps in seen))

    def test_guided_double_and_triple_recover_mixed_predictions_and_replay_raw_evidence(self):
        self.config["layouts"].append(self.layout("triple", 3))
        self.config["replicaBounds"]["max"] = 3
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True,
                                              exploreAroundPrediction=True, minQPS=5, maxQPS=40,
                                              coarseStepQPS=5, resolutionQPS=0.5, maxTrialsPerLayout=12)
        profile, _ = self.scaled_run(
            {1: 9, 2: 19, 3: 28},
            outcomes={(2, 18): ["pass", "rejected"], (3, 27): ["pass", "inconclusive"]})
        for layout, rates, bounds in (
                (profile["layouts"][1], [18, 17.5, 18.5, 19, 19.5], (19, 19.5)),
                (profile["layouts"][2], [27, 26.5, 27.5, 28, 28.5], (28, 28.5))):
            self.assertEqual([t["qps"] for t in layout["trials"]], rates)
            self.assertEqual(layout["capacity"]["status"], "bracket-confirmed")
            self.assertEqual((layout["capacity"]["lowerConfirmedQPS"],
                              layout["capacity"]["upperConfirmedRejectedQPS"]), bounds)
            self.assertEqual(layout["trials"][0]["status"], "inconclusive")
            self.assertEqual((layout["searchRange"]["minQPS"], layout["searchRange"]["maxQPS"]), (5, 40))
        for calibrated in profile["energyCalibration"]["layouts"][1:]:
            self.assertFalse(calibrated["points"][0]["calibrationValid"])
        path = self.root / "scaled-run/search.json"
        history = json.loads(path.read_bytes())
        history["layouts"][1]["trials"][1]["qps"] = 17
        path.write_bytes(workload.json_bytes(history))
        sums_path = self.root / "scaled-run/checksums.json"
        sums = json.loads(sums_path.read_bytes())
        sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "transition|prescribed QPS"):
            experiment.analyze(self.root / "scaled-run")

    def test_guided_rejected_prediction_recovers_lower_capacity_and_completes_matrix(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True,
                                              exploreAroundPrediction=True, maxQPS=8)
        self.enable_matrix([1.5])
        profile, _ = self.scaled_run({1: 2.6, 2: 4.5})
        second = profile["layouts"][1]
        self.assertEqual([t["qps"] for t in second["trials"]], [5, 4.75, 4.5])
        self.assertEqual(second["capacity"]["status"], "bracket-confirmed")
        self.assertEqual(second["capacity"]["lowerConfirmedQPS"], 4.5)
        self.assertTrue(profile["energyCalibration"]["matrix"]["complete"])

    def test_guided_outside_prediction_is_clipped_to_user_ceiling_not_skipped(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True,
                                              exploreAroundPrediction=True, maxQPS=3.5)
        profile, seen = self.scaled_run({1: 2.6, 2: 3})
        second = profile["layouts"][1]
        self.assertEqual(second["searchRange"]["predictedMinQPS"], 5)
        self.assertEqual(second["searchRange"]["startingQPS"], 3.5)
        self.assertEqual([t["qps"] for t in second["trials"]], [3.5, 3.25, 3])
        self.assertEqual(second["capacity"]["status"], "bracket-confirmed")
        self.assertTrue(all(1 <= qps <= 3.5 for _, qps in seen))

    def reuse_source(self):
        self.config["layouts"].append(self.layout("triple", 3))
        self.config["replicaBounds"]["max"] = 3
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True, maxQPS=10)
        sources = dict(experiment.source_hashes(), **{"lib/energyops_bench/capacity.py": "0" * 64})
        with patch.object(experiment, "source_hashes", return_value=sources):
            profile, _ = self.scaled_run(
                {1: 2.6, 2: 5.25, 3: 8}, directory="reuse-source",
                outcomes={(2, 5): ["pass", "rejected"], (3, 7.5): ["pass", "inconclusive"]})
        source = self.root / "reuse-source"
        self.config["capacitySearch"].update(exploreAroundPrediction=True, reuseFrom=str(source))
        self.config["experimentID"] = "continuation"
        return source, profile

    def test_reuse_preserves_single_boundary_and_continues_mixed_multiple_trials_without_remeasurement(self):
        source, previous = self.reuse_source()
        checksums = (source / "checksums.json").read_bytes()
        profile, seen = self.scaled_run({1: 2.6, 2: 5.25, 3: 8}, directory="continued")
        self.assertEqual(profile["layouts"][0]["capacity"], previous["layouts"][0]["capacity"])
        self.assertFalse(any(name == "single" for name, _ in seen))
        self.assertEqual([qps for name, qps in seen if name == "double"], [4.75, 4.75, 5.25, 5.25, 5.5, 5.5])
        self.assertEqual([qps for name, qps in seen if name == "triple"],
                         [7.25, 7.25, 7.75, 7.75, 8, 8, 8.25, 8.25])
        self.assertEqual(profile["reuse"]["directory"], str(source))
        for name in profile["reuse"]["cells"]:
            for suffix in (".json", "-trace.json"):
                self.assertEqual((self.root / "continued" / (name + suffix)).read_bytes(),
                                 (source / (name + suffix)).read_bytes())
        self.assertEqual((source / "checksums.json").read_bytes(), checksums)
        self.assertTrue(all(s["capacity"]["status"] == "bracket-confirmed" for s in profile["layouts"]))
        for s in profile["layouts"][1:]:
            self.assertEqual(s["trials"][0]["status"], "inconclusive")
        path = self.root / "continued" / (profile["reuse"]["cells"][0] + ".json")
        cell = json.loads(path.read_bytes())
        cell["elapsedBeforeSeconds"] += 1
        path.write_bytes(workload.json_bytes(cell))
        sums_path = self.root / "continued/checksums.json"
        sums = json.loads(sums_path.read_bytes())
        sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "reused measurements differ"):
            experiment.analyze(self.root / "continued")

    def test_reuse_rejects_changed_measurement_boundaries_and_search_authorization(self):
        self.reuse_source()
        original = copy.deepcopy(self.config)
        for section, key, value in (("workload", "maxTokens", 21), ("slo", "ttftP99MaxMs", 1900),
                                     ("protocol", "sampleSeconds", 1), ("capacitySearch", "maxQPS", 11)):
            self.config = copy.deepcopy(original)
            self.config[section][key] = value
            config, records, manifest = self.load()
            with self.subTest(section=section), self.assertRaisesRegex(ValueError, "reuse .* differ"):
                capacity.plan(config, records, manifest)

    def test_reuse_rejects_changed_analysis_sources_and_corrupted_evidence(self):
        source, _ = self.reuse_source()
        config, records, manifest = self.load()
        sums_path = source / "checksums.json"
        original_sums = sums_path.read_bytes()
        path = source / "sources.json"
        original_sources = path.read_bytes()
        sources = json.loads(original_sources)
        sources["lib/energyops_bench/analysis.py"] = "0" * 64
        path.write_bytes(workload.json_bytes(sources))
        sums = json.loads(original_sums)
        sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "measurement/analysis implementation differs"):
            capacity.plan(config, records, manifest)
        path.write_bytes(original_sources)
        sums_path.write_bytes(original_sums)
        (source / "single-t0-r0.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "reuse source checksum mismatch"):
            capacity.plan(config, records, manifest)

    def test_reuse_still_stops_new_measurements_on_safety_failure_and_replays_untouched_prior_cells(self):
        self.reuse_source()
        config, records, manifest = self.load()
        with patch.object(experiment, "prepare", new=AsyncMock(side_effect=ValueError("GPU temperature safety limit"))), \
                patch.object(experiment, "run_cell", new=AsyncMock()) as measure:
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "continued", enabled=True))
        measure.assert_not_awaited()
        self.assertEqual([s["capacity"]["status"] for s in profile["layouts"]],
                         ["bracket-confirmed", "invalid", "not-run"])
        self.assertEqual(profile, experiment.analyze(self.root / "continued"))

    def test_capacity_run_calibrates_only_measured_points_and_preserves_rejections(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", expandBeyondPrediction=True, maxQPS=8)
        profile, _ = self.scaled_run({1: 2.6, 2: 5.1})
        energy = profile["energyCalibration"]
        self.assertFalse(energy["completeCurve"])
        self.assertEqual(energy["interpolation"], "none")
        self.assertEqual(energy["selectionUse"], "record-and-verification-only")
        saved = json.loads((self.root / "scaled-run/energy-profile.json").read_bytes())
        self.assertEqual(saved, energy)
        for calibrated, capacity_layout in zip(energy["layouts"], profile["layouts"]):
            self.assertEqual(calibrated["layout"], capacity_layout["layout"])
            self.assertEqual([p["qps"] for p in calibrated["points"]],
                             [t["qps"] for t in capacity_layout["trials"]])
            for point in calibrated["points"]:
                if point["capacityStatus"] == "pass":
                    self.assertTrue(point["calibrationValid"])
                    self.assertGreater(point["joulesPerOutputToken"], 0)
                else:
                    self.assertFalse(point["calibrationValid"])
                    self.assertIsNone(point["joulesPerOutputToken"])
                    self.assertTrue(point["invalidReasons"])

    def test_calibration_uses_ratio_of_sums_and_complete_accounting_duration(self):
        config, records, manifest = self.load()
        from energyops_bench import efficiency
        trial = {"index": 0, "qps": 1.0, "phase": "coarse"}
        cells = {}
        for repeat in range(2):
            trace = capacity.trace_for(config, records, 1.0, repeat)
            result = self.measured(config, config["layouts"][0], trace, True)
            multiplier = 1 if repeat == 0 else 3
            result["energy"]["totalJ"] *= multiplier
            identity = capacity.cell_identity(config["layouts"][0], trial, repeat)
            result.update(identity, traceSHA256=workload.digest(trace))
            cells[identity["id"]] = result
        layout = {"layout": config["layouts"][0],
                  "trials": [dict(trial, status="pass", cells=list(cells))]}
        planned = capacity.plan(config, records, manifest)
        point = efficiency.profile_for(planned, [layout], cells)["layouts"][0]["points"][0]
        tokens = sum(c["stats"]["totalOutputTokens"] for c in cells.values())
        self.assertTrue(point["calibrationValid"])
        self.assertEqual(point["joulesPerOutputToken"], 7200 / tokens)
        self.assertEqual(point["outputTokensPerSecond"], tokens / 360)
        mean = sum(c["energy"]["totalJ"] / c["stats"]["totalOutputTokens"] for c in cells.values()) / 2
        self.assertNotAlmostEqual(point["joulesPerOutputToken"], mean)

    def test_invalid_energy_never_becomes_a_valid_calibration(self):
        from energyops_bench import efficiency
        config, records, manifest = self.load()
        planned = capacity.plan(config, records, manifest)
        for mode in ("zero", "missing", "ratio-overflow"):
            trial = {"index": 0, "qps": 1.0, "phase": "coarse"}
            cells = {}
            for repeat in range(2):
                trace = capacity.trace_for(config, records, 1.0, repeat)
                result = self.measured(config, config["layouts"][0], trace, True)
                if repeat == 1 or mode == "ratio-overflow":
                    if mode == "missing":
                        result.pop("energy")
                    else:
                        result["energy"]["totalJ"] = 0 if mode == "zero" else 5e-324
                identity = capacity.cell_identity(config["layouts"][0], trial, repeat)
                result.update(identity, traceSHA256=workload.digest(trace))
                cells[identity["id"]] = result
            layout = {"layout": config["layouts"][0], "trials": [dict(trial, status="pass", cells=list(cells))]}
            point = efficiency.profile_for(planned, [layout], cells)["layouts"][0]["points"][0]
            self.assertFalse(point["calibrationValid"])
            self.assertIsNone(point["tokensPerJoule"])
            issue = "calibration ratio" if mode == "ratio-overflow" else "energy window"
            self.assertTrue(any(issue in reason for reason in point["invalidReasons"]))

    def test_resealed_calibration_summary_must_match_raw_measurements(self):
        self.scaled_run({1: 2.6, 2: 4})
        path = self.root / "scaled-run/energy-profile.json"
        document = json.loads(path.read_bytes())
        document["layouts"][0]["points"][0]["joulesPerOutputToken"] += 1
        path.write_bytes(workload.json_bytes(document))
        sums_path = self.root / "scaled-run/checksums.json"
        sums = json.loads(sums_path.read_bytes())
        sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "calibration contradicts raw"):
            experiment.analyze(self.root / "scaled-run")

    def test_outward_search_configuration_rejects_bad_flags_and_steps(self):
        original = copy.deepcopy(self.config)
        for update in ({"expandBeyondPrediction": "yes"}, {"expansionStepQPS": 0},
                       {"expansionStepQPS": True}, {"expandBeyondPrediction": True, "strategy": "independent"},
                       {"exploreAroundPrediction": "yes"},
                       {"exploreAroundPrediction": True, "strategy": "single-replica-scaled"},
                       {"exploreAroundPrediction": True, "expandBeyondPrediction": True, "strategy": "independent"}):
            with self.subTest(update=update):
                self.config = copy.deepcopy(original)
                self.config["capacitySearch"].update(update)
                with self.assertRaises(ValueError):
                    self.load()

    def test_unconfirmed_single_replica_prevents_multiple_capacity_search(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True)
        profile, seen = self.scaled_run({1: 10, 2: 10})
        self.assertEqual(profile["layouts"][0]["capacity"]["status"], "search-ceiling-passed")
        self.assertEqual(profile["layouts"][1]["capacity"]["status"], "single-replica-unconfirmed")
        self.assertTrue(all(layout == "single" for layout, _ in seen))
        self.assertEqual(profile["adjacentVerifications"][0]["status"], "source-capacity-unconfirmed")

    def test_user_ceiling_blocks_predicted_search_but_not_an_in_bounds_adjacent_check(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True, maxQPS=3.5)
        profile, seen = self.scaled_run({1: 2.6, 2: 10})
        self.assertEqual(profile["layouts"][1]["capacity"]["status"], "predicted-range-outside-user-bounds")
        self.assertFalse(profile["layouts"][1]["trials"])
        self.assertEqual([qps for name, qps in seen if name == "double"], [2.75, 2.75])
        self.assertTrue(profile["adjacentVerifications"][0]["verified"])

    def test_next_replica_failure_is_not_relabelled_as_sufficient(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True, maxQPS=8)
        profile, seen = self.scaled_run({1: 2.6, 2: 2.6})
        paired = profile["adjacentVerifications"][0]
        self.assertEqual(paired["status"], "next-replica-not-sufficient")
        self.assertFalse(paired["verified"])

    def test_scaled_mode_requires_single_replica_and_counts_adjacent_measurement_budget(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True)
        self.config["protocol"]["maxCells"] = 32
        with self.assertRaisesRegex(ValueError, "maxCells"):
            self.load()
        self.config["protocol"]["maxCells"] = 100
        self.config["layouts"] = [self.layout("double", 2)]
        self.config["replicaBounds"] = {"min": 2, "max": 2, "step": 1}
        with self.assertRaisesRegex(ValueError, "including one replica"):
            self.load()

    def test_adjacent_verification_obeys_the_same_global_time_budget(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True, maxQPS=8)
        config, records, manifest = self.load()
        current, elapsed, at_boundary = [None], [0], [0]
        original = capacity.trace_for

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            if layout["replicas"] == 1 and current[0] == 2.75:
                at_boundary[0] += 1
                if at_boundary[0] > 2:
                    elapsed[0] = 6000
            return self.measured(config, layout, trace, current[0] <= (2.6 if layout["replicas"] == 1 else 5.1))

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "run",
                                                   enabled=True, clock=lambda: elapsed[0]))
        paired = profile["adjacentVerifications"][0]
        self.assertEqual(paired["status"], "time-budget-exhausted")
        self.assertFalse(paired["verified"])
        self.assertEqual(paired["targetRepeatStatuses"], ["not-run", "not-run"])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_new_source_pass_at_rejection_boundary_invalidates_adjacent_claim(self):
        self.config["capacitySearch"].update(strategy="single-replica-scaled", verifyAdjacent=True, maxQPS=8)
        config, records, manifest = self.load()
        current, at_boundary = [None], [0]
        original = capacity.trace_for

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            if layout["replicas"] == 1 and current[0] == 2.75:
                at_boundary[0] += 1
            passed = (current[0] <= 2.6 or at_boundary[0] > 2) if layout["replicas"] == 1 else current[0] <= 5.1
            return self.measured(config, layout, trace, passed)

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "run", enabled=True))
        pair = profile["adjacentVerifications"][0]
        self.assertEqual(pair["status"], "current-replica-not-rejected")
        self.assertFalse(pair["verified"])
        self.assertEqual(profile, experiment.analyze(self.root / "run"))

    def test_cli_emits_layout_conclusions_and_does_not_claim_ceiling_is_capacity(self):
        spec = importlib.util.spec_from_file_location("capacity_cli", Path(__file__).resolve().parents[1] / "energyops-benchmark.py")
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        self.load()

        async def measure(config, layout, trace):
            return self.measured(config, layout, trace, True)

        argv = ["energyops-benchmark.py", "run", "--config", str(self.root / "config.json"),
                "--output", str(self.root / "run"), "--execute"]
        stdout, stderr = io.StringIO(), io.StringIO()
        with patch("sys.argv", argv), patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure), \
                patch.object(experiment, "fetch", side_effect=AssertionError("unexpected network")):
            with redirect_stdout(stdout), redirect_stderr(stderr):
                self.assertEqual(cli.main(), 2)
        events = [json.loads(line) for line in stderr.getvalue().splitlines()]
        completed = [e for e in events if e["event"] == "capacity-layout-complete"]
        self.assertEqual(len(completed), 2)
        self.assertTrue(all(e["capacity"]["status"] == "search-ceiling-passed" for e in completed))
        self.assertEqual(json.loads(stdout.getvalue())["version"], "energyops-capacity-profile-v1")

    def test_resealed_search_history_cannot_skip_the_minimum_trial(self):
        config, records, manifest = self.load()
        with patch.object(experiment, "prepare", new=AsyncMock(side_effect=ValueError("safety failure"))):
            asyncio.run(capacity.execute(config, records, manifest, self.root / "run", enabled=True))
        path = self.root / "run/search.json"
        history = json.loads(path.read_bytes())
        history["layouts"][0]["trials"][0]["qps"] = 2
        path.write_bytes(workload.json_bytes(history))
        sums_path = self.root / "run/checksums.json"
        sums = json.loads(sums_path.read_bytes())
        sums["search.json"] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "transition|prescribed QPS"):
            experiment.analyze(self.root / "run")

    def enable_matrix(self, additional=None):
        self.config["energyMatrix"] = {"additionalQPS": additional or []}
        self.config["protocol"]["maxCells"] = 600

    def test_matrix_measures_low_load_for_all_five_layouts_and_reuses_qualified_repeats(self):
        self.config["layouts"] = [self.layout(f"active-{n}", n) for n in range(1, 6)]
        self.config["replicaBounds"]["max"] = 5
        self.config["capacitySearch"].update(strategy="single-replica-scaled", maxQPS=16)
        self.enable_matrix([1.5])
        events = []
        profile, seen = self.scaled_run({n: n * 2.5 for n in range(1, 6)}, events=events)
        matrix = profile["energyCalibration"]["matrix"]
        self.assertTrue(matrix["complete"])
        self.assertEqual([layout["replicas"] for layout in matrix["layouts"]], [1, 2, 3, 4, 5])
        searched = {trial["qps"] for layout in profile["layouts"] for trial in layout["trials"]}
        self.assertEqual(matrix["qps"], sorted(searched | {1.5}))
        low = next(row for row in matrix["rows"] if row["qps"] == 1)
        self.assertTrue(all(c["status"] == "measured" for c in low["cells"]))
        self.assertTrue(low["cells"][0]["reused"])
        self.assertEqual(seen.count(("active-1", 1)), 2)
        self.assertEqual(seen.count(("active-5", 1)), 2)
        self.assertFalse(low["cells"][4]["reused"])
        high = next(row for row in matrix["rows"] if row["qps"] == 12.5)
        self.assertEqual(high["cells"][0]["status"], "out-of-capacity")
        self.assertIsNone(high["cells"][0]["joulesPerOutputToken"])
        self.assertEqual(high["cells"][4]["status"], "measured")
        self.assertNotIn(("active-1", 12.5), seen)
        csv = (self.root / "scaled-run/energy-matrix.csv").read_text()
        self.assertIn("total QPS,replicas=1,replicas=2,replicas=3,replicas=4,replicas=5", csv)
        self.assertIn("out of capacity", csv)
        self.assertTrue(any(event["event"] == "energy-matrix-cell-complete" for event in events))

    def test_matrix_capacity_gap_is_not_relabelled_as_out_of_capacity(self):
        self.enable_matrix([2.6])
        profile, _ = self.scaled_run({1: 2.6, 2: 4})
        row = next(r for r in profile["energyCalibration"]["matrix"]["rows"] if r["qps"] == 2.6)
        self.assertEqual(row["cells"][0]["status"], "capacity-unconfirmed")
        self.assertIsNone(row["cells"][0]["joulesPerOutputToken"])
        self.assertEqual(row["cells"][1]["status"], "measured")
        self.assertFalse(profile["energyCalibration"]["matrix"]["complete"])

    def test_cli_requires_matrix_completion_even_when_capacity_brackets_are_confirmed(self):
        self.enable_matrix([2.6])
        self.config["capacitySearch"].update(strategy="single-replica-scaled", maxQPS=8)
        profile, _ = self.scaled_run({1: 2.6, 2: 5.1})
        self.assertTrue(all(s["capacity"]["status"] == "bracket-confirmed" for s in profile["layouts"]))
        spec = importlib.util.spec_from_file_location("matrix_cli", Path(__file__).resolve().parents[1] / "energyops-benchmark.py")
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        argv = ["energyops-benchmark.py", "run", "--config", str(self.root / "config.json"),
                "--output", str(self.root / "unused-output"), "--execute"]
        with patch("sys.argv", argv), patch.object(experiment, "execute", new=AsyncMock(return_value=profile)), \
                redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(), 2)

    def test_matrix_rejects_bad_additions_and_counts_worst_case_budget(self):
        original = copy.deepcopy(self.config)
        for additions in ([0], [5], [2, 1], [1, 1], [True], [float("inf")], "all"):
            with self.subTest(additions=additions):
                self.config = copy.deepcopy(original)
                self.enable_matrix(additions)
                with self.assertRaises(ValueError):
                    self.load()
        self.config = copy.deepcopy(original)
        self.config["energyMatrix"] = {}
        self.config["protocol"]["maxCells"] = 33
        with self.assertRaisesRegex(ValueError, "matrix.*maxCells"):
            self.load()
        self.config = copy.deepcopy(original)
        self.enable_matrix()
        self.config.pop("capacitySearch")
        self.config["qps"] = [1]
        with self.assertRaisesRegex(ValueError, "requires capacitySearch"):
            self.load()

    def test_matrix_safety_stop_keeps_slo_and_invalid_cells_without_fabricated_values(self):
        self.enable_matrix([1.5, 2])
        config, records, manifest = self.load()
        original = capacity.trace_for
        current = [None]

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            if current[0] == 1.5:
                raise ValueError("matrix sampling safety failure")
            return self.measured(config, layout, trace, current[0] <= (2.6 if layout["replicas"] == 1 else 4))

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "matrix-stop", enabled=True))
        self.assertEqual(profile, experiment.analyze(self.root / "matrix-stop"))
        row = next(r for r in profile["energyCalibration"]["matrix"]["rows"] if r["qps"] == 1.5)
        self.assertEqual([c["status"] for c in row["cells"]], ["invalid", "not-run"])
        self.assertTrue(all(c["joulesPerOutputToken"] is None for c in row["cells"]))
        self.assertFalse(profile["energyCalibration"]["matrix"]["complete"])

    def test_matrix_remeasures_unqualified_energy_and_preserves_original_search_evidence(self):
        self.enable_matrix([1.5])
        config, records, manifest = self.load()
        original = capacity.trace_for
        current, attempts = [None], [0]

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            result = self.measured(config, layout, trace, current[0] <= (2.6 if layout["replicas"] == 1 else 4))
            if layout["replicas"] == 1 and current[0] == 1:
                attempts[0] += 1
                if attempts[0] <= 2:
                    for sample in result["samples"]:
                        sample["energy"]["energyJ"]["GPU-one"] = 100
                    result = experiment.assess(config, layout, trace, result["requests"], result["samples"], [])
            return result

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "energy-retry", enabled=True))
        self.assertEqual(profile, experiment.analyze(self.root / "energy-retry"))
        row = next(r for r in profile["energyCalibration"]["matrix"]["rows"] if r["qps"] == 1)
        self.assertEqual(row["cells"][0]["status"], "measured")
        self.assertFalse(row["cells"][0]["reused"])
        self.assertEqual(attempts[0], 4)
        layout = profile["layouts"][0]
        self.assertTrue(all("-t" in ref for ref in layout["trials"][0]["cells"]))
        effective = next(t for t in layout["calibrationTrials"] if t["qps"] == 1)
        self.assertTrue(all("-m" in ref for ref in effective["cells"]))

    def test_matrix_slo_rejection_is_not_a_valid_efficiency_and_does_not_stop_other_cells(self):
        self.enable_matrix([1.5])
        config, records, manifest = self.load()
        original = capacity.trace_for
        current = [None]

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            passing = current[0] <= (2.6 if layout["replicas"] == 1 else 4)
            if layout["replicas"] == 1 and current[0] == 1.5:
                passing = False
            return self.measured(config, layout, trace, passing)

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "slo-reject", enabled=True))
        self.assertEqual(profile, experiment.analyze(self.root / "slo-reject"))
        row = next(r for r in profile["energyCalibration"]["matrix"]["rows"] if r["qps"] == 1.5)
        self.assertEqual(row["cells"][0]["status"], "slo-or-queue-rejected")
        self.assertIsNone(row["cells"][0]["joulesPerOutputToken"])
        self.assertEqual(row["cells"][1]["status"], "measured")
        self.assertFalse(profile["energyCalibration"]["matrix"]["complete"])

    def test_matrix_global_budget_stops_new_cells_but_keeps_reusable_evidence(self):
        self.enable_matrix([1.5])
        self.config["capacitySearch"].update(strategy="single-replica-scaled", maxQPS=8)
        config, records, manifest = self.load()
        current, elapsed = [None], [0]
        original = capacity.trace_for

        def trace(config, records, qps, repeat):
            current[0] = qps
            return original(config, records, qps, repeat)

        async def measure(config, layout, trace):
            if layout["replicas"] == 2 and current[0] == 1:
                elapsed[0] = 6000
            return self.measured(config, layout, trace, current[0] <= (2.6 if layout["replicas"] == 1 else 5.1))

        with patch.object(capacity, "trace_for", side_effect=trace), \
                patch.object(experiment, "prepare", new=AsyncMock()), \
                patch.object(experiment, "run_cell", side_effect=measure):
            profile = asyncio.run(capacity.execute(config, records, manifest, self.root / "matrix-budget",
                                                   enabled=True, clock=lambda: elapsed[0]))
        self.assertEqual(profile, experiment.analyze(self.root / "matrix-budget"))
        row = next(r for r in profile["energyCalibration"]["matrix"]["rows"] if r["qps"] == 1.5)
        self.assertTrue(all(c["status"] == "not-run" for c in row["cells"]))
        self.assertFalse(profile["energyCalibration"]["matrix"]["complete"])
        reused = next(r for r in profile["energyCalibration"]["matrix"]["rows"] if r["qps"] == 5)["cells"][1]
        self.assertTrue(reused["reused"])
        self.assertEqual(reused["status"], "measured")

    def test_resealed_matrix_cannot_omit_a_low_load_cell_or_replace_its_efficiency(self):
        self.enable_matrix([1.5])
        self.scaled_run({1: 2.6, 2: 4})
        sums_path = self.root / "scaled-run/checksums.json"
        original_sums = json.loads(sums_path.read_bytes())
        for name in ("search.json", "energy-profile.json", "energy-matrix.csv"):
            with self.subTest(name=name):
                path = self.root / "scaled-run" / name
                raw = path.read_bytes()
                if name == "search.json":
                    doc = json.loads(raw)
                    doc["matrixCells"].pop(0)
                    path.write_bytes(workload.json_bytes(doc))
                elif name == "energy-profile.json":
                    doc = json.loads(raw)
                    doc["matrix"]["rows"][0]["cells"][0]["joulesPerOutputToken"] += 1
                    path.write_bytes(workload.json_bytes(doc))
                else:
                    path.write_bytes(raw.replace(b"J/token", b"fabricated"))
                sums = dict(original_sums, **{name: hashlib.sha256(path.read_bytes()).hexdigest()})
                sums_path.write_bytes(workload.json_bytes(sums))
                with self.assertRaisesRegex(ValueError, "matrix|calibration contradicts"):
                    experiment.analyze(self.root / "scaled-run")
                path.write_bytes(raw)
                sums_path.write_bytes(workload.json_bytes(original_sums))

    def test_resealed_trace_cannot_misrepresent_the_prescribed_qps(self):
        config, records, manifest = self.load()
        with patch.object(experiment, "prepare", new=AsyncMock(side_effect=ValueError("safety failure"))):
            asyncio.run(capacity.execute(config, records, manifest, self.root / "run", enabled=True))
        trace_path = self.root / "run/single-t0-r0-trace.json"
        trace = json.loads(trace_path.read_bytes())
        trace[0]["atSeconds"] += 0.01
        trace_path.write_bytes(workload.json_bytes(trace))
        result_path = self.root / "run/single-t0-r0.json"
        result = json.loads(result_path.read_bytes())
        result["traceSHA256"] = workload.digest(trace)
        result_path.write_bytes(workload.json_bytes(result))
        sums_path = self.root / "run/checksums.json"
        sums = json.loads(sums_path.read_bytes())
        for path in (trace_path, result_path):
            sums[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        sums_path.write_bytes(workload.json_bytes(sums))
        with self.assertRaisesRegex(ValueError, "prescribed QPS"):
            experiment.analyze(self.root / "run")


if __name__ == "__main__":
    unittest.main()
