import importlib.util
from pathlib import Path
import random
from types import SimpleNamespace


spec = importlib.util.spec_from_file_location(
    "benchmark_replay", Path(__file__).resolve().parents[2] / "energyops-loadgen.py")
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)


def fit(values):
    middle = (len(values) - 1) / 2
    mean = sum(values) / len(values)
    denominator = sum((i - middle) ** 2 for i in range(len(values)))
    slope = sum((i - middle) * (v - mean) for i, v in enumerate(values)) / denominator
    return mean - slope * middle, slope


def queue_evidence(samples, pod, begin, duration, bootstrap_replicates=1000):
    means = []
    for offset in range(0, duration, 30):
        values = [s["pods"][pod]["waiting"] for s in samples
                  if begin + offset <= s["atSeconds"] < begin + offset + 30]
        if len(values) < 10:
            raise RuntimeError("insufficient queue samples for a 30-second block")
        means.append(sum(values) / len(values))
    if len(means) < 2:
        raise RuntimeError("queue evidence requires at least 60 seconds")
    intercept, slope = fit(means)
    residuals = [v - intercept - slope * i for i, v in enumerate(means)]
    rng = random.Random(20261102)
    slopes = []
    for _ in range(bootstrap_replicates):
        noise = []
        while len(noise) < len(means):
            start = rng.randrange(len(means))
            noise.extend(residuals[(start + k) % len(means)] for k in range(2))
        slopes.append(fit([intercept + slope * i + noise[i]
                           for i in range(len(means))])[1] / 30)
    slopes.sort()
    lower, upper = slopes[int(len(slopes) * 0.025) - 1], slopes[int(len(slopes) * 0.975) - 1]
    if len(means) >= 4:
        first, last = sum(means[:2]) / 2, sum(means[-2:]) / 2
        previous = sum(means[-4:-2]) / 2
    else:
        first, last = means[0], means[-1]
        previous = means[-2]
    growing = slope > 0 and last - first >= 1
    sustained = growing and lower > 0 and last > previous
    status = "ACCUMULATING" if sustained else "INCONCLUSIVE" if growing else "NO_ACCUMULATION_OBSERVED"
    return {"status": status, "blockMeans": means, "slopeRequestsPerSecond": slope / 30,
            "bootstrap95": [lower, upper], "first60Mean": first,
            "last60Mean": last, "preceding60Mean": previous}


def quality_windows(records, trace, begin, duration, options=None, window=60, step=30, minimum=100):
    options = options or SimpleNamespace(max_ttft_ms=2000, max_tpot_ms=100,
                                        min_success_rate=0.99, min_goodput_ratio=0.95)
    windows = [(begin, begin + duration, "whole")]
    windows.extend((start, start + window, "rolling")
                   for start in range(begin, begin + duration - window + 1, step))
    result = []
    for start, end, name in windows:
        cohort = [r for r in records if start <= r["atSeconds"] < end]
        expected = sum(start <= r["atSeconds"] < end for r in trace)
        stats = replay.summarize(cohort, expected, options)
        result.append({"name": "rolling60" if name == "rolling" and window == 60 else name,
                       "startSeconds": start, "endSeconds": end, "stats": stats,
                       "pass": expected >= minimum and stats["requestSloPass"]})
    return result
