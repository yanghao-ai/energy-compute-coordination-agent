import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import asyncio
import bisect
import contextlib
import copy
import hashlib
import importlib.util
from pathlib import Path
import io
import json
import math
import random
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from energyops_bench.workload import build_rps_dist, schedule
from energyops_dynamic_load import ArrivalObservation, dynamic_schedule, paced_schedule, validate_stages
from energyops_formal_trace import replay, without_text


def load(name, file):
    spec = importlib.util.spec_from_file_location(name, (Path(__file__).resolve().parents[1] / (file)))
    result = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(result)
    return result


launcher = load("dynamic_launcher_test", "energyops-dynamic-load.py")
driver = load("dynamic_driver_test", "energyops-fixed-load.py")


class DynamicLoadTests(unittest.TestCase):
    def test_single_limbo_cycle_has_no_extra_holds_and_exactly_ten_minutes_of_requests(self):
        stages = launcher.limbo_10m_stages(single_cycle=True)
        self.assertEqual(validate_stages(stages), 600)
        for second, expected in ((0, 12), (150, 21), (300, 30), (450, 21)):
            self.assertAlmostEqual(stages[second]["startQps"], expected)
        self.assertEqual(stages[-1]["endQps"], 12)
        data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        trace = paced_schedule(data, stages, 42, 256, True)
        times = [r["atSeconds"] for r in trace]
        self.assertEqual(len(trace), 12600)
        self.assertEqual(bisect.bisect_left(times, 300), 6300)
        self.assertTrue(all(a < b for a, b in zip(times, times[1:])))
        self.assertGreater(times[0], 0)
        self.assertLess(times[-1], 600)

    def test_limbo_preset_paces_two_full_cycles_with_exact_request_budget(self):
        stages = launcher.limbo_10m_stages()
        self.assertEqual(validate_stages(stages), 1440)
        self.assertEqual(stages[0]["durationSeconds"], 60)
        self.assertEqual(stages[-1]["durationSeconds"], 180)
        for cycle in range(2):
            wave = stages[1 + cycle * 600:1 + (cycle + 1) * 600]
            for second, expected in ((0, 12), (150, 21), (300, 30), (450, 21)):
                self.assertAlmostEqual(wave[second]["startQps"], expected)
            self.assertTrue(all(12 <= s[k] <= 30 for s in wave for k in ("startQps", "endQps")))
        instance = driver.Driver()
        instance.cfg = {"request": {"qps": 12}, "seed": 42, "allowQuestionReuse": True,
                        "dynamic": {"arrivalMode": "paced", "qpsStages": stages}}
        instance.data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        instance.max_tokens = 256
        trace = instance.schedule(1440, formal=True)
        times = [r["atSeconds"] for r in trace]
        self.assertEqual(len(trace), 28080)
        self.assertEqual([bisect.bisect_left(times, right) - bisect.bisect_left(times, left)
                          for left, right in ((0, 60), (60, 660), (660, 1260), (1260, 1440))],
                         [720, 12600, 12600, 2160])
        self.assertTrue(all(a < b for a, b in zip(times, times[1:])))
        self.assertLess(times[-1], 1440)

    def test_limbo_cli_rejects_conflicting_shapes_and_random_arrivals_before_loading_config(self):
        for extra in (["--qps-stages", "/unused"], ["--valley-seconds", "60"],
                      ["--arrival-mode", "poisson"]):
            argv = ["dynamic", "--config", "/unused", "--preset", "limbo-10m", *extra]
            with self.subTest(extra=extra), patch.object(sys, "argv", argv), \
                    contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as exc:
                launcher.main()
            self.assertEqual(exc.exception.code, 2)

    def test_hybrid_driver_paces_preparation_and_plateaus_but_randomizes_ramp(self):
        instance = driver.Driver()
        instance.cfg = {"request": {"qps": 12}, "seed": 42, "allowQuestionReuse": True,
                        "dynamic": {"arrivalMode": "hybrid", "qpsStages": launcher.DEFAULT_STAGES}}
        instance.data = [{"sourceID": str(i), "inputTokens": 16, "prompt": str(i)} for i in range(10)]
        instance.max_tokens = 256
        preparation = instance.schedule(100.23)
        self.assertEqual(len(preparation), 1203)
        self.assertLess(preparation[-1]["atSeconds"], 100.23)
        self.assertIsNone(instance.formal_rps_dist)
        trace = instance.schedule(280, formal=True)
        self.assertEqual(trace, instance.schedule(280, formal=True))
        times = [row["atSeconds"] for row in trace]
        self.assertTrue(all(a < b for a, b in zip(times, times[1:])))
        self.assertLess(times[-1], 280)
        self.assertEqual(instance.formal_arrival_modes,
                         ["paced"] * 60 + ["poisson"] * 200 + ["paced"] * 20)
        self.assertEqual(instance.formal_rps_dist[:60], [12.0] * 60)
        self.assertEqual(instance.formal_rps_dist[260:], [30.0] * 20)
        for start, stop, rate in ((0, 60, 12), (260, 280, 30)):
            for second in range(start, stop):
                self.assertEqual(bisect.bisect_left(times, second + 1) -
                                 bisect.bisect_left(times, second), rate)
        instance.cfg["seed"] = 43
        other = [row["atSeconds"] for row in instance.schedule(280, formal=True)]
        self.assertEqual([at for at in times if at < 60 or at >= 260],
                         [at for at in other if at < 60 or at >= 260])
        self.assertNotEqual([at for at in times if 60 <= at < 260],
                            [at for at in other if 60 <= at < 260])
        self._assert_formal_replay(trace, instance.data)

        observation = ArrivalObservation(20)
        emitted, previous = [], 0
        scheduled = ([row["atSeconds"] for row in preparation] +
                     [100.23 + row["atSeconds"] for row in trace if row["atSeconds"] < 60])
        for i, at in enumerate(scheduled):
            previous = max(previous, at + 0.02 * (1 + math.sin(i)))
            emitted.append(previous)
        index = 0
        for step in range(19):
            now = 100.23 + step * 3.2
            while index < len(emitted) and emitted[index] <= now:
                observation.emit(emitted[index])
                index += 1
            sample = observation.sample(now)
            self.assertTrue(sample["loadObservationValid"])
            lookup = sample["observedQps"] + max(0, sample["observedQpsSlope"]) * 80 + 1
            self.assertLess(lookup, 25)

    def test_hybrid_preserves_fractional_pacing_phase_and_poisson_boundary(self):
        data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        trace = schedule(data, 0.5, 4, 42, 256, True,
                         rps_dist=[0.5] * 4, paced_seconds=[True] * 4)
        self.assertEqual([row["atSeconds"] for row in trace], [1, 3])
        with patch("energyops_bench.workload.random.Random") as factory:
            factory.return_value.expovariate.side_effect = [0.25, 1]
            trace = schedule(data, 2, 3, 42, 256, True,
                             rps_dist=[2, 10, 2], paced_seconds=[True, False, True])
            self.assertEqual([row["atSeconds"] for row in trace], [0.25, 0.75, 1.25, 2.25, 2.75])
            self.assertEqual([call.args[0] for call in
                              factory.return_value.expovariate.call_args_list], [10, 10])
        for flags in ([True], [True, 1]):
            with self.subTest(flags=flags), self.assertRaisesRegex(ValueError, "paced seconds"):
                schedule(data, 2, 2, 42, 256, True, rps_dist=[2, 2], paced_seconds=flags)

    def _assert_formal_replay(self, trace, data):
        sealed = [{**row, "requestID": "formal-" + row["requestID"]} for row in trace]
        body_digest, lines = hashlib.sha256(), []
        for row in sealed:
            raw = json.dumps(row, sort_keys=True, ensure_ascii=False).encode()
            body_digest.update(raw + b"\n")
            index = without_text(row)
            index["requestBodySHA256"] = hashlib.sha256(raw).hexdigest()
            lines.append(json.dumps(index).encode() + b"\n")
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "formal-trace-index.jsonl"
            path.write_bytes(b"".join(lines))
            restored, digest = replay(
                {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}, data, 280)
        self.assertEqual(restored, sealed)
        self.assertEqual(digest, body_digest.hexdigest())
        return b"".join(lines)

    def test_index_leaves_out_the_text_of_prompts_and_chat_messages(self):
        for text in ({"prompt": "private words"}, {"messages": [{"role": "user", "content": "private words"}]}):
            with self.subTest(text=text):
                data = [{"sourceID": "q", "inputTokens": 16, **text}]
                trace = dynamic_schedule(data, [{"name": "constant", "durationSeconds": 10,
                                                 "startQps": 2, "endQps": 2}], 42, 256, True)
                self.assertNotIn(b"private words", self._assert_formal_replay(trace, data))

    def test_smoothed_rates_keep_valley_constant_and_ramp_monotonic_and_bounded(self):
        rates = build_rps_dist(280, 12, launcher.DEFAULT_STAGES, seed=42)
        self.assertEqual(rates, build_rps_dist(280, 12, launcher.DEFAULT_STAGES, seed=42))
        self.assertEqual(rates[:60], [12.0] * 60)
        self.assertTrue(all(a <= b for a, b in zip(rates, rates[1:])))
        self.assertTrue(all(12 <= rate <= 30 for rate in rates))
        self.assertEqual(rates[-10:], [30.0] * 10)
        self.assertNotEqual(rates, build_rps_dist(280, 12, launcher.DEFAULT_STAGES, seed=43))
        falling = [{"durationSeconds": 4, "startQps": 0.5, "endQps": 0.1}]
        for actual, expected in zip(build_rps_dist(
                4, 0.5, falling, noise_sigma=0, smooth_window=1), (0.45, 0.35, 0.25, 0.15)):
            self.assertAlmostEqual(actual, expected)
        for kwargs in ({"smooth_window": 0}, {"noise_sigma": -1},
                       {"noise_sigma": math.nan}):
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                build_rps_dist(280, 12, launcher.DEFAULT_STAGES, **kwargs)
        with self.assertRaisesRegex(ValueError, "entire duration"):
            build_rps_dist(279, 12, launcher.DEFAULT_STAGES)

    def test_per_second_poisson_restarts_with_new_rate_and_respects_partial_second(self):
        data = [{"sourceID": "q", "inputTokens": 16, "messages": [{"role": "user", "content": "q"}],
                 "expectedContains": "answer"}]
        with patch("energyops_bench.workload.random.Random") as factory:
            factory.return_value.expovariate.side_effect = [1.2, 0.25, 1.0]
            trace = schedule(data, 1, 1.5, 42, 256, True, rps_dist=[1, 10])
            self.assertEqual([r["atSeconds"] for r in trace], [1.25])
            self.assertEqual([call.args[0] for call in
                              factory.return_value.expovariate.call_args_list], [1, 10, 10])
            self.assertEqual(trace[0]["messages"], data[0]["messages"])
            self.assertEqual(trace[0]["qualityMode"], "substring")
        for rates in ([12], [12, 0], [12, math.nan]):
            with self.subTest(rates=rates), self.assertRaises(ValueError):
                schedule(data, 12, 1.5, 42, 256, True, rps_dist=rates)

    def test_smoothed_driver_preserves_poisson_counts_and_seeded_formal_trace(self):
        instance = driver.Driver()
        instance.cfg = {"request": {"qps": 12}, "seed": 42, "allowQuestionReuse": True,
                        "dynamic": {"arrivalMode": "smoothed-poisson",
                                    "qpsStages": launcher.DEFAULT_STAGES}}
        instance.data = [{"sourceID": str(i), "inputTokens": 16, "prompt": str(i)} for i in range(10)]
        instance.max_tokens = 256
        preparation = instance.schedule(100.25)
        self.assertLess(preparation[-1]["atSeconds"], 100.25)
        self.assertIsNone(instance.formal_rps_dist)
        trace = instance.schedule(280, formal=True)
        self.assertEqual(trace, instance.schedule(280, formal=True))
        self.assertEqual(len(instance.formal_rps_dist), 280)
        self.assertTrue(all(a["atSeconds"] < b["atSeconds"] for a, b in zip(trace, trace[1:])))
        self._assert_formal_replay(trace, instance.data)
        counts = [sum(second <= row["atSeconds"] < second + 1 for row in trace)
                  for second in range(60)]
        self.assertGreater(len(set(counts)), 1)
        with self.assertRaisesRegex(ValueError, "maxRequests"):
            schedule(instance.data, 12, 280, 42, 256, True, max_requests=1,
                     rps_dist=instance.formal_rps_dist)
        with self.assertRaisesRegex(ValueError, "reuse"):
            schedule(instance.data, 12, 280, 42, 256, False,
                     rps_dist=instance.formal_rps_dist)

    def test_default_fixed_poisson_keeps_original_seeded_arrivals(self):
        rng, at, expected = random.Random(42), 0.0, []
        while True:
            at += rng.expovariate(12)
            if at >= 2.5:
                break
            expected.append(at)
        data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        self.assertEqual([r["atSeconds"] for r in schedule(data, 12, 2.5, 42, 256, True)],
                         expected)

    def test_paced_trace_follows_integrated_ramp_and_seeded_workload(self):
        data = [{"sourceID": str(i), "inputTokens": 16, "prompt": str(i)} for i in range(10)]
        trace = paced_schedule(data, launcher.DEFAULT_STAGES, 42, 256, True)
        self.assertEqual(trace, paced_schedule(data, launcher.DEFAULT_STAGES, 42, 256, True))
        self.assertEqual(len(trace), 5520)
        times = [r["atSeconds"] for r in trace]
        self.assertTrue(all(a < b for a, b in zip(times, times[1:])))
        self.assertLess(times[-1], 280)
        for i, at in enumerate(times):
            if at < 60:
                area = 12 * at
            elif at < 260:
                ramp = at - 60
                area = 720 + 12 * ramp + 0.045 * ramp * ramp
            else:
                area = 4920 + 30 * (at - 260)
            self.assertAlmostEqual(area, i + 0.5, places=8)
        for second in range(60):
            self.assertEqual(bisect.bisect_left(times, second + 1) -
                             bisect.bisect_left(times, second), 12)
        other_seed = paced_schedule(data, launcher.DEFAULT_STAGES, 43, 256, True)
        self.assertEqual(times, [r["atSeconds"] for r in other_seed])
        self.assertNotEqual([r["sourceID"] for r in trace], [r["sourceID"] for r in other_seed])
        with self.assertRaisesRegex(ValueError, "reuse"):
            paced_schedule(data, launcher.DEFAULT_STAGES, 42, 256, False)

    def test_paced_falling_ramp_keeps_cumulative_phase_across_stage_boundaries(self):
        data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        stages = [{"name": "fall", "durationSeconds": 2, "startQps": 3, "endQps": 0.5},
                  {"name": "flat", "durationSeconds": 3, "startQps": 0.5, "endQps": 0.5}]
        trace = paced_schedule(data, stages, 1, 256, True)
        self.assertEqual(len(trace), 5)
        for i, row in enumerate(trace):
            at = row["atSeconds"]
            area = 3 * at - 0.625 * at * at if at < 2 else 3.5 + 0.5 * (at - 2)
            self.assertAlmostEqual(area, i + 0.5)
        self.assertEqual(trace[3]["atSeconds"], 2)

    def test_seeded_trace_covers_continuous_ramp_and_reuses_identical_bodies(self):
        data = [{"sourceID": str(i), "inputTokens": 16, "prompt": "question " + str(i)} for i in range(10)]
        stages = launcher.DEFAULT_STAGES
        trace = dynamic_schedule(data, stages, 42, 256, True)
        self.assertEqual(trace, dynamic_schedule(data, stages, 42, 256, True))
        self.assertEqual([r["atSeconds"] for r in trace], sorted(r["atSeconds"] for r in trace))
        self.assertTrue(all(0 <= r["atSeconds"] < 280 for r in trace))
        counts = [sum(a <= r["atSeconds"] < b for r in trace)
                  for a, b in ((0, 60), (60, 160), (160, 260), (260, 280))]
        self.assertLess(counts[0] / 60, counts[1] / 100)
        self.assertLess(counts[1], counts[2])
        self.assertLess(counts[2] / 100, counts[3] / 20)
        with self.assertRaisesRegex(ValueError, "reuse"):
            dynamic_schedule(data, stages, 42, 256, False)

    def test_invalid_or_discontinuous_stages_are_rejected(self):
        for changes in ({"durationSeconds": 0}, {"startQps": float("nan")}, {"endQps": -1}):
            stages = copy.deepcopy(launcher.DEFAULT_STAGES)
            stages[0].update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                validate_stages(stages)
        stages = copy.deepcopy(launcher.DEFAULT_STAGES)
        stages[1]["startQps"] = 13
        with self.assertRaisesRegex(ValueError, "continuous"):
            validate_stages(stages)

    def test_observation_uses_only_emitted_events_and_projects_window_to_now(self):
        observation = ArrivalObservation(20)
        self.assertFalse(observation.sample(10)["loadObservationValid"])
        # Four realized five-second bins, with rates 10, 11, 12, 13.
        for bin_index, rate in enumerate((10, 11, 12, 13)):
            for i in range(rate * 5):
                observation.emit(bin_index * 5 + (i + 0.5) / rate)
        sample = observation.sample(20)
        self.assertTrue(sample["loadObservationValid"])
        self.assertAlmostEqual(sample["observedQpsSlope"], 0.2)
        self.assertAlmostEqual(sample["observedQps"], 13.5)
        empty = observation.sample(41)
        self.assertEqual(empty["observedQps"], 0)
        self.assertEqual(empty["observedQpsSlope"], 0)

    def test_initial_and_maximum_replicas_are_not_hardcoded(self):
        base = {"maxReplicas": 4, "request": {"initialReplicas": 4, "allowedReplicas": [1, 2, 3, 4],
                                              "windowSeconds": 180}, "protocol": {}}
        original = copy.deepcopy(base)
        result = launcher.build_config(base, launcher.DEFAULT_STAGES)
        self.assertEqual(result["request"]["initialReplicas"], 4)
        self.assertEqual(result["request"]["allowedReplicas"], [1, 2, 3, 4])
        self.assertEqual(result["maxReplicas"], 4)
        self.assertEqual(result["dynamic"]["scaleUpLookahead"], 80_000_000_000)
        self.assertEqual(result["request"]["taskSeconds"], 280)
        self.assertEqual(result["dynamic"]["referenceWindowSeconds"], 180)
        replayed = launcher.build_config(result, launcher.DEFAULT_STAGES)
        self.assertEqual(replayed["request"]["windowSeconds"], 280)
        self.assertEqual(replayed["dynamic"]["referenceWindowSeconds"], 180)
        self.assertEqual(launcher.build_config(base, launcher.DEFAULT_STAGES, reference_window=210)
                         ["dynamic"]["referenceWindowSeconds"], 210)
        self.assertEqual(result["dynamic"]["reevalCooldown"], 0)
        with self.assertRaisesRegex(ValueError, "cooldown has been removed"):
            launcher.build_config(base, launcher.DEFAULT_STAGES, cooldown=30)
        self.assertEqual(result["dynamic"]["arrivalMode"], "poisson")
        self.assertEqual(base, original)
        result = launcher.build_config(base, launcher.DEFAULT_STAGES, replicas=3)
        self.assertEqual(result["request"]["initialReplicas"], 3)
        with self.assertRaisesRegex(ValueError, "grant"):
            launcher.build_config(base, launcher.DEFAULT_STAGES, replicas=5)
        self.assertEqual(launcher.build_config(base, launcher.DEFAULT_STAGES,
                         arrival_mode="paced")["dynamic"]["arrivalMode"], "paced")
        self.assertEqual(launcher.build_config(base, launcher.DEFAULT_STAGES,
                         arrival_mode="smoothed-poisson")["dynamic"]["arrivalMode"],
                         "smoothed-poisson")
        self.assertEqual(launcher.build_config(base, launcher.DEFAULT_STAGES,
                         arrival_mode="hybrid")["dynamic"]["arrivalMode"], "hybrid")
        with self.assertRaisesRegex(ValueError, "arrival mode"):
            launcher.build_config(base, launcher.DEFAULT_STAGES, arrival_mode="unknown")
        stages = copy.deepcopy(launcher.DEFAULT_STAGES)
        stages[-1]["durationSeconds"] = 10
        short = launcher.build_config(base, stages)
        self.assertEqual(short["request"]["taskSeconds"], 270)
        self.assertEqual(short["protocol"]["measurement"], 270_000_000_000)

    def test_smoothed_observation_is_pure_mean_and_preserves_history_across_samples(self):
        observation = ArrivalObservation(30, "window-mean-smoothed-trend")
        arrivals = []
        for second in range(120):
            rate = 8 + second // 10
            arrivals.extend(second + (i + 0.5) / rate for i in range(rate))
        index = 0
        for now in (30, 59, 60, 67, 83, 120):
            while index < len(arrivals) and arrivals[index] <= now:
                observation.emit(arrivals[index])
                index += 1
            sample = observation.sample(now)
            if now < 60:
                self.assertFalse(sample["loadObservationValid"])
                continue
            mean = lambda end: (bisect.bisect_left(arrivals, end) -
                                bisect.bisect_left(arrivals, end - 30)) / 30
            means = [mean(now + offset) for offset in range(-30, 1, 5)]
            expected_slope = sum((x + 15) * (rate - sum(means) / 7)
                                 for x, rate in zip(range(-30, 1, 5), means)) / 700
            self.assertTrue(sample["loadObservationValid"])
            self.assertEqual(sample["observedQps"], mean(now))
            self.assertAlmostEqual(sample["observedQpsSlope"], expected_slope)

    def test_smoothed_observation_rejects_unknown_mode_and_incomplete_grid(self):
        for window, mode in ((30, "unknown"), (3, "window-mean-smoothed-trend"),
                             (31, "window-mean-smoothed-trend")):
            with self.subTest(window=window, mode=mode), self.assertRaises(ValueError):
                ArrivalObservation(window, mode)

    def test_sealed_replay_keeps_step_bins_and_requested_observation_policy(self):
        base = {"maxReplicas": 4, "request": {"initialReplicas": 4, "allowedReplicas": [1, 2, 3, 4],
                                              "windowSeconds": 180}, "protocol": {}}
        stages = [{"name": "a", "durationSeconds": 30, "startQps": 12, "endQps": 12},
                  {"name": "b", "durationSeconds": 30, "startQps": 18, "endQps": 18}]
        with self.assertRaisesRegex(ValueError, "continuous"):
            launcher.build_config(base, stages)
        with tempfile.TemporaryDirectory() as temporary:
            trace = Path(temporary) / "trace.jsonl"
            trace.write_bytes(b"sealed-index")
            ref = {"id": str(trace), "sha256": hashlib.sha256(trace.read_bytes()).hexdigest()}
            config = launcher.build_config(
                base, stages, observation_window=30,
                observation_mode="window-mean-smoothed-trend", formal_trace=ref)
            self.assertEqual(config["dynamic"]["qpsStages"], stages)
            self.assertEqual(config["dynamic"]["observationWindow"], 30_000_000_000)
            self.assertEqual(config["dynamic"]["observationMode"], "window-mean-smoothed-trend")
            self.assertEqual(config["dynamic"]["scaleUpLookahead"], 80_000_000_000)
            self.assertEqual(config["formalTrace"], ref)
            with self.assertRaisesRegex(ValueError, "checksum"):
                launcher.build_config(base, stages, formal_trace={**ref, "sha256": "wrong"})

    def test_execution_requires_user_selected_stage_and_drain_durations(self):
        argv = ["energyops-dynamic-load.py", "--config", "/unused", "--execute"]
        with patch.object(sys, "argv", argv), contextlib.redirect_stderr(io.StringIO()), \
                patch.object(launcher, "build_config") as build, self.assertRaises(SystemExit) as exc:
            launcher.main()
        self.assertEqual(exc.exception.code, 2)
        build.assert_not_called()

    def test_isolated_launcher_does_not_report_slo_failure_as_success_or_publish(self):
        for passes, preset in ((False, None), (True, None), (False, "limbo-10m"),
                               (True, "limbo-10m"), (False, "limbo-10m-single"),
                               (True, "limbo-10m-single")):
            with self.subTest(passes=passes, preset=preset), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                config = root / "config.json"
                config.write_text(json.dumps({"maxReplicas": 4,
                    "request": {"initialReplicas": 4, "allowedReplicas": [1, 2, 3, 4], "windowSeconds": 180},
                    "protocol": {}}))
                output = root / "run"

                def run_live(*_):
                    output.mkdir()
                    (output / "summary.json").write_text(json.dumps({
                        "chainPass": True, "sloPass": passes, "energyValid": True, "cleanupComplete": True}))
                    return 0

                runner = SimpleNamespace(run_live=run_live, exclusive_json=lambda path, value:
                                         path.write_text(json.dumps(value)))
                spec = SimpleNamespace(loader=SimpleNamespace(exec_module=lambda _: None))
                argv = ["energyops-dynamic-load.py", "--config", str(config), "--binary", "/bin/true",
                        "--execute", "--drain-seconds", "30", "--output", str(output)]
                argv += (["--preset", preset, "--grant-seconds", "3600"] if preset else
                         ["--valley-seconds", "100", "--ramp-seconds", "160", "--peak-seconds", "5"])
                with patch.object(sys, "argv", argv), \
                        patch.object(launcher.importlib.util, "spec_from_file_location", return_value=spec), \
                        patch.object(launcher.importlib.util, "module_from_spec", return_value=runner), \
                        patch.object(launcher.energyops_runtime, "source_hashes", return_value={"source": "sealed"}), \
                        patch.object(launcher.subprocess, "check_output", return_value="revision\n"), \
                        contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(launcher.main(), 0 if passes else 2)
                generated = json.loads(output.with_name(output.name + ".input.json").read_bytes())
                self.assertEqual(generated["dynamic"]["arrivalMode"], "paced")
                self.assertEqual(generated["request"]["taskSeconds"],
                                 600 if preset == "limbo-10m-single" else 1440 if preset else 265)
                self.assertEqual(generated["request"]["drainSeconds"], 30)

    def test_preparation_keeps_fixed_rate_and_formal_window_uses_dynamic_trace(self):
        instance = driver.Driver()
        instance.cfg = {"request": {"qps": 12}, "seed": 42, "allowQuestionReuse": True,
                        "dynamic": {"qpsStages": launcher.DEFAULT_STAGES}}
        instance.data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        instance.max_tokens = 256
        with patch.object(driver.capacity, "schedule", return_value=[{"fixed": True}]) as fixed:
            self.assertEqual(instance.schedule(100), [{"fixed": True}])
            fixed.assert_called_once()
            trace = instance.schedule(280, formal=True)
            self.assertGreater(len(trace), 1000)
            fixed.assert_called_once()

    def test_paced_driver_controls_both_preparation_and_formal_arrivals(self):
        instance = driver.Driver()
        instance.cfg = {"request": {"qps": 12}, "seed": 42, "allowQuestionReuse": True,
                        "dynamic": {"arrivalMode": "paced", "qpsStages": launcher.DEFAULT_STAGES}}
        instance.data = [{"sourceID": "q", "inputTokens": 16, "prompt": "hello"}]
        instance.max_tokens = 256
        with patch.object(driver.capacity, "schedule") as poisson:
            preparation = instance.schedule(100.25)
            self.assertEqual(len(preparation), 1203)
            self.assertLess(preparation[-1]["atSeconds"], 100.25)
            self.assertAlmostEqual(preparation[1]["atSeconds"] -
                                   preparation[0]["atSeconds"], 1 / 12)
            formal = instance.schedule(280, formal=True)
            self.assertEqual(len(formal), 5520)
            poisson.assert_not_called()
        self.assertEqual([sum(left <= row["atSeconds"] < right for row in formal)
                          for left, right in ((0, 60), (60, 260), (260, 280))],
                         [720, 4200, 600])
        self._assert_formal_replay(formal, instance.data)
        observation = ArrivalObservation(20)
        emitted, previous = [], 0
        for i, at in enumerate([row["atSeconds"] for row in preparation] +
                               [100.25 + row["atSeconds"] for row in formal]):
            previous = max(previous, at + 0.02 * (1 + math.sin(i)))
            emitted.append(previous)
        index = 0
        for step in range(88):
            now = 100.25 + step * 3.2
            while index < len(emitted) and emitted[index] <= now:
                observation.emit(emitted[index])
                index += 1
            sample = observation.sample(now)
            lookup = sample["observedQps"] + max(0, sample["observedQpsSlope"]) * 80 + 1
            self.assertLess(lookup, 25 if now < 160.25 else 50)

    def test_formal_splice_preserves_seeded_relative_arrivals(self):
        instance = driver.Driver()
        instance.started, instance.started_wall = 10, 100
        instance.cfg = {"request": {"taskSeconds": 360}}
        instance.last_rows = [{"uid": "initial"}]
        instance.trace = [{"atSeconds": 1, "requestID": "prefix"},
                          {"atSeconds": 100, "requestID": "unused"}]
        instance.arrivals = [1, 100]
        instance.next_index = 1
        instance.formal_trace = [{"atSeconds": 0.2, "requestID": "formal-a"},
                                 {"atSeconds": 101.5, "requestID": "formal-b"}]
        instance.formal_trace_id = "a" * 64
        instance.output = Path("/unused")
        with patch.object(driver.time, "time", return_value=120), patch.object(driver.lifecycle, "atomic_json"):
            boundary = asyncio.run(instance.call("formal", {"durationSeconds": 360}))
        self.assertEqual(instance.trace[0]["requestID"], "prefix")
        self.assertEqual(instance.arrivals[1:], [20.2, 121.5])
        self.assertEqual(boundary["formalRequests"], 2)
        self.assertFalse(boundary["loadReset"])


if __name__ == "__main__":
    unittest.main()
