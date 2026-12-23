"""Dynamic arrival generation and observation of already emitted demand."""

import bisect
from collections import deque
import math
import random


def reference_window_seconds(config):
    """Measurement window of the bound profile; decisions only use evidence of this length.

    A dynamic configuration states it. A fixed-load configuration runs for exactly that long.
    """
    return ((config.get("dynamic") or {}).get("referenceWindowSeconds")
            or config["request"]["windowSeconds"])


def validate_stages(stages, *, allow_steps=False):
    if not isinstance(stages, list) or not stages:
        raise ValueError("qpsStages must be a nonempty array")
    previous, names, duration = None, set(), 0
    for stage in stages:
        if not isinstance(stage, dict) or set(stage) != {
                "name", "durationSeconds", "startQps", "endQps"}:
            raise ValueError("invalid QPS stage fields")
        if (not isinstance(stage["name"], str) or not stage["name"].strip()
                or stage["name"] in names or type(stage["durationSeconds"]) is not int
                or stage["durationSeconds"] <= 0):
            raise ValueError("stages need unique names and positive integer durations")
        for key in ("startQps", "endQps"):
            value = stage[key]
            if type(value) not in (int, float) or not math.isfinite(value) or value <= 0:
                raise ValueError("stage QPS must be finite and positive")
        if (previous is not None and not math.isclose(
                previous, stage["startQps"], rel_tol=0, abs_tol=1e-9)
                and not (allow_steps and stage["startQps"] == stage["endQps"])):
            raise ValueError("QPS stages must be continuous")
        previous = stage["endQps"]
        names.add(stage["name"])
        duration += stage["durationSeconds"]
    return duration


def dynamic_schedule(records, stages, seed, max_tokens, allow_reuse):
    validate_stages(stages)
    rng, arrivals, offset = random.Random(seed), [], 0
    for stage in stages:
        duration, start, end = (stage[k] for k in ("durationSeconds", "startQps", "endQps"))
        ceiling, at = max(start, end), 0.0
        while True:
            at += rng.expovariate(ceiling)
            if at >= duration:
                break
            rate = start + (end - start) * at / duration
            if rng.random() * ceiling < rate:
                arrivals.append(offset + at)
        offset += duration
    return _build_trace(records, arrivals, seed, max_tokens, allow_reuse)


def paced_schedule(records, stages, seed, max_tokens, allow_reuse):
    validate_stages(stages)
    arrivals, offset, cumulative, target = [], 0.0, 0.0, 0.5
    for stage in stages:
        duration, start, end = (stage[k] for k in ("durationSeconds", "startQps", "endQps"))
        area = duration * (start + end) / 2
        slope = (end - start) / duration
        while target < cumulative + area:
            local_area = target - cumulative
            # Stable inverse of start*t + slope*t*t/2, including falling ramps.
            at = 2 * local_area / (start + math.sqrt(max(0, start * start + 2 * slope * local_area)))
            arrivals.append(offset + at)
            target += 1
        offset += duration
        cumulative += area
    return _build_trace(records, arrivals, seed, max_tokens, allow_reuse)


def _build_trace(records, arrivals, seed, max_tokens, allow_reuse):
    if not arrivals:
        raise ValueError("dynamic schedule contains no requests")
    if not records:
        raise ValueError("dataset contains no records")
    if not allow_reuse and len(arrivals) > len(records):
        raise ValueError("schedule exceeds frozen QA count; explicit reuse required")
    order, rows = list(records), []
    random.Random(seed + 1).shuffle(order)
    for i, at in enumerate(arrivals):
        source = order[i % len(order)]
        row = {"requestID": "request-%06d" % i, "atSeconds": at,
               "inputTokens": source["inputTokens"], "sourceID": source["sourceID"],
               "maxTokens": max_tokens, "temperature": 0, "seed": seed,
               "qualityMode": "substring" if "expectedContains" in source else "nonempty"}
        for key in ("prompt", "messages", "expectedContains"):
            if key in source:
                row[key] = source[key]
        rows.append(row)
    return rows


class ArrivalObservation:
    def __init__(self, window, mode="linear-current"):
        if not math.isfinite(window) or window <= 0:
            raise ValueError("observation window must be positive")
        if mode not in ("linear-current", "window-mean-smoothed-trend"):
            raise ValueError("unsupported arrival observation mode")
        if mode == "window-mean-smoothed-trend" and (window < 5 or window % 5):
            raise ValueError("smoothed-trend window must be a positive multiple of five seconds")
        self.window = window
        self.mode = mode
        self.events = deque()

    def emit(self, at):
        if not math.isfinite(at) or at < 0 or self.events and at < self.events[-1]:
            raise ValueError("arrival events must be finite and ordered")
        self.events.append(at)

    def sample(self, now):
        history = self.window * (2 if self.mode == "window-mean-smoothed-trend" else 1)
        left = now - history
        while self.events and self.events[0] < left:
            self.events.popleft()
        if now < history:
            return {"observedQps": 0, "observedQpsSlope": 0, "loadObservationValid": False}
        events = list(self.events)
        if self.mode == "window-mean-smoothed-trend":
            def mean(end):
                return (bisect.bisect_left(events, end) -
                        bisect.bisect_left(events, end - self.window)) / self.window

            xs = list(range(-int(self.window), 1, 5))
            rates = [mean(now + x) for x in xs]
            xmean, ymean = sum(xs) / len(xs), sum(rates) / len(rates)
            slope = sum((x - xmean) * (rate - ymean) for x, rate in zip(xs, rates)) / sum(
                (x - xmean) ** 2 for x in xs)
            return {"observedQps": mean(now), "observedQpsSlope": slope,
                    "loadObservationValid": True}
        width = self.window / 4
        rates = [(bisect.bisect_left(events, left + (i + 1) * width)
                  - bisect.bisect_left(events, left + i * width)) / width for i in range(4)]
        xs = [(-3.5 + i) * width for i in range(4)]
        xmean, mean = -self.window / 2, sum(rates) / 4
        slope = sum((x - xmean) * (rate - mean) for x, rate in zip(xs, rates)) / sum(
            (x - xmean) ** 2 for x in xs)
        return {"observedQps": max(0, mean - slope * xmean),
                "observedQpsSlope": slope, "loadObservationValid": True}
