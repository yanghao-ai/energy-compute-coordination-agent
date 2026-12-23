import hashlib
import json
import math
from pathlib import Path
import random


def json_bytes(value):
    return (json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False) + "\n").encode()


def digest(value):
    return hashlib.sha256(json_bytes(value)).hexdigest()


def build_rps_dist(seconds, qps, stages=None, seed=0, noise_sigma=0.1, smooth_window=10):
    if not math.isfinite(seconds) or seconds <= 0 or not math.isfinite(qps) or qps <= 0:
        raise ValueError("duration and QPS must be finite and positive")
    if (not math.isfinite(noise_sigma) or noise_sigma < 0 or
            type(smooth_window) is not int or smooth_window < 1):
        raise ValueError("invalid rate noise or smoothing window")
    if stages is None:
        return [float(qps)] * math.ceil(seconds)
    if not isinstance(stages, list) or not stages:
        raise ValueError("QPS stages must be nonempty")
    rng, raw_rates, previous_end = random.Random(seed + 997), [], qps
    for stage in stages:
        duration, start, end = (stage[k] for k in ("durationSeconds", "startQps", "endQps"))
        if (type(duration) is not int or duration <= 0 or
                not all(math.isfinite(v) and v > 0 for v in (start, end)) or
                not math.isclose(start, previous_end, rel_tol=0, abs_tol=1e-9)):
            raise ValueError("invalid or discontinuous QPS stages")
        previous = start
        for second in range(duration):
            trend = start + (end - start) * (second + 0.5) / duration
            value = trend
            if start != end:
                value += rng.gauss(0, noise_sigma) if noise_sigma else 0
                value = max(min(start, end), min(max(start, end), value))
                if end > start:
                    value = max(previous, value)
                previous = value
            raw_rates.append(float(value))
        previous_end = end
    if len(raw_rates) != seconds:
        raise ValueError("QPS stages must cover the entire duration")
    return [math.fsum(raw_rates[max(0, i - smooth_window + 1):i + 1]) /
            min(i + 1, smooth_window) for i in range(len(raw_rates))]


def _arrival_times(qps, seconds, rng, rps_dist, paced_seconds):
    if paced_seconds is not None and (
            rps_dist is None or len(paced_seconds) != len(rps_dist) or
            any(type(value) is not bool for value in paced_seconds)):
        raise ValueError("paced seconds must match the rate distribution")
    if rps_dist is None:
        at = 0.0
        while True:
            at += rng.expovariate(qps)
            if at >= seconds:
                return
            yield at
    else:
        if (len(rps_dist) != math.ceil(seconds) or
                any(not math.isfinite(rate) or rate <= 0 for rate in rps_dist)):
            raise ValueError("rate distribution must cover the duration with positive finite rates")
        area, target = 0.0, 0.5
        for second, rate in enumerate(rps_dist):
            at, stop = float(second), min(second + 1, seconds)
            if paced_seconds is not None and paced_seconds[second]:
                stop_area = area + rate * (stop - second)
                while target < stop_area:
                    yield second + (target - area) / rate
                    target += 1
                area = stop_area
                continue
            area, target = 0.0, 0.5
            while True:
                at += rng.expovariate(rate)
                if at >= stop:
                    break
                yield at


def schedule(records, qps, seconds, seed, max_tokens, allow_reuse=False, *, max_requests=None,
             rps_dist=None, paced_seconds=None):
    order = list(records)
    random.Random(seed + 1).shuffle(order)
    rng = random.Random(seed)
    rows = []
    if not order:
        raise ValueError("dataset contains no records")
    for at in _arrival_times(qps, seconds, rng, rps_dist, paced_seconds):
        if max_requests is not None and len(rows) >= max_requests:
            raise ValueError("schedule exceeds maxRequestsPerCell")
        if len(rows) >= len(order) and not allow_reuse:
            raise ValueError("schedule exceeds frozen QA count; explicit --allow-reuse required")
        source = order[len(rows) % len(order)]
        row = {
            "requestID": "request-%06d" % len(rows), "atSeconds": at,
            "inputTokens": source["inputTokens"], "sourceID": source["sourceID"],
            "maxTokens": max_tokens, "temperature": 0, "seed": seed,
            "qualityMode": "nonempty",
        }
        for key in ("prompt", "messages", "expectedContains"):
            if key in source:
                row[key] = source[key]
        if "expectedContains" in source:
            row["qualityMode"] = "substring"
        rows.append(row)
    if not rows:
        raise ValueError("schedule contains no requests")
    return rows


def load_dataset(manifest_path):
    manifest_path = Path(manifest_path)
    raw = manifest_path.read_bytes()
    manifest = json.loads(raw)
    relative = Path(manifest["dataset"]["file"])
    if relative.is_absolute() or ".." in relative.parts:
        raise ValueError("dataset file must be relative to the manifest")
    data = (manifest_path.parent / relative).read_bytes()
    if hashlib.sha256(data).hexdigest() != manifest["dataset"]["sha256"]:
        raise ValueError("frozen dataset checksum mismatch")
    records = [json.loads(line) for line in data.splitlines() if line.strip()]
    if not records or len(records) != manifest["dataset"]["records"]:
        raise ValueError("dataset record count mismatch")
    ids = set()
    for row in records:
        if (not isinstance(row, dict) or not isinstance(row.get("sourceID"), str)
                or not row["sourceID"] or row["sourceID"] in ids
                or type(row.get("inputTokens")) is not int or row["inputTokens"] < 1):
            raise ValueError("invalid or duplicate dataset identity/token count")
        ids.add(row["sourceID"])
        if "prompt" in row:
            if not isinstance(row["prompt"], str) or not row["prompt"].strip():
                raise ValueError("dataset prompt must be nonempty")
        elif not isinstance(row.get("messages"), list) or not row["messages"]:
            raise ValueError("dataset needs prompt or messages")
    return manifest, records, hashlib.sha256(raw).hexdigest()


def prepare_records(records, tokenizer, minimum, maximum, max_tokens, context_length, api):
    accepted, rejected, seen = [], {}, set()
    for index, source in enumerate(records):
        if not isinstance(source, dict):
            raise ValueError("source records must be JSON objects")
        messages = source.get("messages")
        if messages is None and "conversations" in source:
            roles = {"human": "user", "user": "user", "gpt": "assistant",
                     "assistant": "assistant", "system": "system"}
            turns = source["conversations"]
            # ShareGPT reference answers are evidence, not part of the inference input.
            messages = [{"role": roles.get(turn.get("from")), "content": turn.get("value")}
                        for turn in turns[:1]]
        if messages is not None:
            if not messages or any(not isinstance(m, dict) or
                                   m.get("role") not in ("system", "user", "assistant") or
                                   not isinstance(m.get("content"), str) or not m["content"].strip()
                                   for m in messages):
                raise ValueError("invalid messages; supply only intended inference turns")
            prompt = tokenizer.apply_chat_template(messages, tokenize=False, add_generation_prompt=True)
        else:
            prompt = source.get("prompt")
            if not isinstance(prompt, str) or not prompt.strip() or api == "chat":
                raise ValueError("chat needs messages; completions needs prompt or messages")
        count = len(tokenizer.encode(prompt, add_special_tokens=False))
        key = hashlib.sha256(prompt.encode()).hexdigest()
        reason = ("duplicate" if key in seen else "input-length" if not minimum <= count <= maximum
                  else "context-budget" if count + max_tokens > context_length else "")
        if reason:
            rejected[reason] = rejected.get(reason, 0) + 1
            continue
        seen.add(key)
        row = {"sourceID": str(source.get("sourceID", source.get("id", index))),
               "inputTokens": count}
        row.update({"messages": messages} if api == "chat" else {"prompt": prompt})
        if "expectedContains" in source:
            if not isinstance(source["expectedContains"], str) or not source["expectedContains"]:
                raise ValueError("expectedContains must be a nonempty string")
            row["expectedContains"] = source["expectedContains"]
        accepted.append(row)
    if not accepted:
        raise ValueError("no eligible workload records")
    if len({r["sourceID"] for r in accepted}) != len(accepted):
        raise ValueError("duplicate source IDs")
    return accepted, rejected
