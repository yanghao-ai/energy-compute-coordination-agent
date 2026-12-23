#!/usr/bin/env python3
"""Open-loop, timestamped vLLM completion replay with per-attempt evidence."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import datetime as dt
import hashlib
import http.client
import json
import math
import os
from pathlib import Path
import re
import sys
import threading
import time
import urllib.error
import urllib.request


def post_json(url, payload, token, timeout):
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url, data=data, headers={
            "Authorization": "Bearer " + token,
            "Content-Type": "application/json",
        }, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as response:
        if response.status not in (200, 202):
            raise RuntimeError("HTTP %s from %s" % (response.status, url))
        response.read()


class CompletionError(RuntimeError):
    def __init__(self, message, evidence):
        super().__init__(message)
        self.evidence = evidence


def completion(base_url, model, item, token, timeout, on_sent=None):
    payload = {
        "model": model,
        "prompt": item["prompt"],
        "max_tokens": item["maxTokens"],
        "temperature": item.get("temperature", 0),
        "seed": item.get("seed", 42),
        "stream": True,
        "stream_options": {"include_usage": True},
    }
    body = json.dumps(payload).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if token:
        headers["Authorization"] = "Bearer " + token
    if item.get("_meterTraceID"):
        headers["X-CPCA-Trace-ID"] = item["_meterTraceID"]
        headers["X-CPCA-Request-ID"] = item["requestID"]
    request = urllib.request.Request(
        base_url.rstrip("/") + "/v1/completions", data=body,
        headers=headers, method="POST")
    started_at = dt.datetime.now(dt.timezone.utc).isoformat()
    start = time.monotonic()
    first_token_ms = None
    output = []
    completed = False
    usage = None
    evidence = {"httpStatus": None, "startedAt": started_at, "ttftMs": None,
                "streamChunks": 0, "receivedChars": 0, "doneReceived": False}
    failure_kind = "transport-error"
    try:
        if item.get("_meterTraceID"):
            from energyops_meter import NoRedirect
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
            response_context = opener.open(request, timeout=timeout)
        else:
            response_context = urllib.request.urlopen(request, timeout=timeout)
        with response_context as response:
            evidence["httpStatus"] = response.status
            if on_sent is not None:
                on_sent(started_at)
            for raw_line in response:
                line = raw_line.decode("utf-8").strip()
                if not line.startswith("data:"):
                    continue
                data = line[5:].strip()
                if data == "[DONE]":
                    completed = evidence["doneReceived"] = True
                    break
                failure_kind = "invalid-stream"
                chunk = json.loads(data)
                if not isinstance(chunk, dict):
                    raise RuntimeError("inference stream chunk is not an object")
                evidence["streamChunks"] += 1
                if chunk.get("error"):
                    failure_kind = "server-error"
                    raise RuntimeError("inference stream returned an error: " + str(chunk["error"])[:512])
                if chunk.get("usage"):
                    usage = chunk["usage"]
                choices = chunk.get("choices") or []
                if choices:
                    text = choices[0].get("text", "")
                    if not isinstance(text, str):
                        raise RuntimeError("inference stream text is not a string")
                    if text and first_token_ms is None:
                        first_token_ms = evidence["ttftMs"] = (time.monotonic() - start) * 1000.0
                    output.append(text)
                    evidence["receivedChars"] += len(text)
                failure_kind = "transport-error"
        if not completed:
            failure_kind = "incomplete-stream"
            raise RuntimeError("completion stream ended without [DONE]")
        if first_token_ms is None or item.get("qualityMode") == "nonempty" and not "".join(output).strip():
            failure_kind = "empty-output"
            raise RuntimeError("completion stream ended without nonempty output")
        elapsed_ms = (time.monotonic() - start) * 1000.0
        result = {"text": "".join(output), "ttftMs": first_token_ms,
                  "e2eMs": elapsed_ms, "inputTokens": None,
                  "outputTokens": None, "tpotMs": None}
        failure_kind = "invalid-usage"
        if usage is not None:
            if not isinstance(usage, dict):
                raise RuntimeError("stream usage is not an object")
            for key in ("prompt_tokens", "completion_tokens"):
                if isinstance(usage.get(key), bool) or not isinstance(usage.get(key), int) or usage[key] < 0:
                    raise RuntimeError("stream usage has invalid token counts")
            result["inputTokens"] = usage["prompt_tokens"]
            result["outputTokens"] = usage["completion_tokens"]
            if usage["completion_tokens"] > 1:
                result["tpotMs"] = (elapsed_ms - first_token_ms) / (usage["completion_tokens"] - 1)
        if item.get("qualityMode") == "nonempty":
            if result["outputTokens"] is None or result["outputTokens"] < 1:
                raise RuntimeError("real-QA replay requires streaming token usage")
            if result["inputTokens"] != item["inputTokens"]:
                failure_kind = "tokenizer-mismatch"
                raise RuntimeError("server input token count differs from frozen tokenizer")
        evidence["completedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
        return {**result, **evidence}
    except (http.client.HTTPException, OSError, json.JSONDecodeError, UnicodeDecodeError,
            RuntimeError, KeyError, TypeError, IndexError, AttributeError) as exc:
        if isinstance(exc, urllib.error.HTTPError):
            evidence["httpStatus"] = exc.code
            failure_kind = "http-error"
        elif isinstance(exc, (http.client.HTTPException, OSError)):
            failure_kind = "transport-error"
        evidence.update(completedAt=dt.datetime.now(dt.timezone.utc).isoformat(), failureKind=failure_kind,
                        nonempty=any(text.strip() for text in output))
        raise CompletionError(str(exc), evidence) from exc


def run_attempt(args, item, scheduled_at, attempt, records, lock, rejected=False, on_sent=None,capture_evidence=False):
    actual_at = time.monotonic()
    start_lag_ms = max(0.0, (actual_at - scheduled_at) * 1000.0)
    success = False
    quality_pass = False
    ttft_ms = 0.0
    error = ""
    details={}
    metrics = {"ttftMs": None, "e2eMs": None, "inputTokens": None,
               "outputTokens": None, "tpotMs": None}
    emitter = getattr(args, "meter_emitter", None)
    dispatch_lag_ms = 0.0
    if emitter is not None and attempt != 0:
        raise RuntimeError("Meter mode never retries inference")
    try:
        if emitter is not None:
            emitter.begin(item["requestID"], max(0, actual_at - emitter.origin),
                          dt.datetime.now(dt.timezone.utc).isoformat())
            dispatch_lag_ms = max(0, (time.monotonic() - actual_at) * 1000)
            item = {**item, "_meterTraceID": args.trace_id}
        if rejected:
            raise RuntimeError("load generator exceeded --max-in-flight; replay invalid")
        result = (completion(args.vllm_url, args.model, item, args.model_token, args.timeout,on_sent=on_sent)
                  if on_sent is not None else completion(args.vllm_url, args.model, item, args.model_token, args.timeout))
        metrics = {key: result[key] for key in metrics}
        if capture_evidence:
            details={k:result[k] for k in ("httpStatus","startedAt","completedAt","doneReceived","streamChunks","receivedChars")}
        ttft_ms = result["ttftMs"]
        success = True
        if item.get("qualityMode") == "nonempty":
            quality_pass = bool(result["text"].strip())
        else:
            quality_pass = item["expectedContains"].casefold() in result["text"].casefold()
    except (http.client.HTTPException, OSError, TimeoutError, json.JSONDecodeError, RuntimeError) as exc:
        error = str(exc)
        if capture_evidence and isinstance(exc,CompletionError):
            details=exc.evidence
    event = {
        "experimentID": args.experiment_id,
        "runID": args.run_id,
        "traceID": args.trace_id,
        "requestID": item["requestID"],
        "attempt": attempt,
        "occurredAt": dt.datetime.now(dt.timezone.utc).isoformat(),
        "success": success,
        "qualityPass": quality_pass,
        "ttftMs": ttft_ms,
    }
    record = {
        "requestID": item["requestID"], "attempt": attempt,
        "success": success, "qualityPass": quality_pass,
        **metrics, "sendLagMs": start_lag_ms, "phase": item.get("phase", "unspecified"),
        "atSeconds": item["atSeconds"], "error": error,
        "finishedAt": event["occurredAt"],
        "semanticCorrectnessAssessed": False,
    }
    record.update(details)
    if emitter is not None:
        record["meterDispatchLagMs"] = dispatch_lag_ms
    with lock:
        records.append(record)
    if not args.quiet:
        print(json.dumps(record), flush=True)
    if emitter is not None:
        emitter.complete(record)
    if args.energyops_url:
        post_json(args.energyops_url.rstrip("/") + "/api/v1/workload-events",
                  event, args.ingest_token, args.timeout)
    return success and quality_pass and start_lag_ms <= args.max_send_lag_ms


def percentile(values, quantile=0.99):
    return sorted(values)[math.ceil(len(values) * quantile) - 1] if values else None


def summarize(records, expected, args):
    final = {}
    for record in sorted(records, key=lambda r: (r["requestID"], r["attempt"])):
        final[record["requestID"]] = record
    values = list(final.values())
    successful = [r for r in values if r["success"] and r["qualityPass"]]
    ttfts = [r["ttftMs"] + r["sendLagMs"] for r in successful]
    tpots = [r["tpotMs"] for r in successful if r["tpotMs"] is not None]
    good = sum(
        r["ttftMs"] + r["sendLagMs"] <= args.max_ttft_ms and
        (r["tpotMs"] is not None and r["tpotMs"] <= args.max_tpot_ms or
         r["outputTokens"] == 1)
        for r in successful)
    p99_ttft, p99_tpot = percentile(ttfts), percentile(tpots)
    success_rate = len(successful) / expected if expected else 0
    goodput_ratio = good / expected if expected else 0
    return {
        "requests": len(values), "expectedRequests": expected,
        "succeeded": len(successful), "successRate": success_rate,
        "p99TtftMs": p99_ttft, "p99TpotMs": p99_tpot,
        "p99E2eMs": percentile([r["e2eMs"] + r["sendLagMs"] for r in successful]),
        "goodputRequests": good, "goodputRatio": goodput_ratio,
        "totalInputTokens": sum(r["inputTokens"] or 0 for r in records),
        "totalOutputTokens": sum(r["outputTokens"] or 0 for r in records),
        "maxSendLagMs": max((r["sendLagMs"] for r in values), default=0),
        "tokenUsageComplete": bool(successful) and all(
            r["inputTokens"] is not None and r["outputTokens"] is not None for r in successful),
        "requestSloPass": (
            len(values) == expected and success_rate >= args.min_success_rate and
            goodput_ratio >= args.min_goodput_ratio and p99_ttft is not None and
            p99_ttft <= args.max_ttft_ms and
            (p99_tpot is not None and p99_tpot <= args.max_tpot_ms or
             bool(successful) and all(r["outputTokens"] == 1 for r in successful))),
    }


def read_energy(url, uuids):
    request = urllib.request.Request(url)
    # Node-local monitoring must not be sent through an outbound proxy.
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(request, timeout=5) as response:
        text = response.read().decode("utf-8")
    return parse_energy(text, uuids)


def parse_energy(text, uuids):
    if not any(line.startswith("# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION ") and
               "mJ" in line for line in text.splitlines()):
        raise RuntimeError("exporter must declare cumulative energy in mJ")
    result = {}
    for line in text.splitlines():
        match = re.fullmatch(
            r'DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION\{([^}]*)\}\s+(\S+)(?:\s+\S+)?', line)
        if not match:
            continue
        uuid_match = re.search(r'(?:^|,)UUID="([^"]+)"(?:,|$)', match[1])
        if uuid_match is None or uuid_match[1] not in uuids:
            continue
        uuid = uuid_match[1]
        value = float(match[2]) / 1000
        if not math.isfinite(value) or value < 0 or value >= 9e15 or uuid in result:
            raise RuntimeError("invalid, duplicate or unsupported energy reading for " + uuid)
        result[uuid] = value
    if set(result) != set(uuids):
        raise RuntimeError("exporter does not expose both fixed GPU UUIDs")
    return {"sampledAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            "monotonicSeconds": time.monotonic(), "energyJ": result}


def energy_summary(samples, errors, uuids, max_gap):
    issues = list(errors)
    if len(samples) < 2:
        issues.append("at least two energy samples are required")
    for previous, current in zip(samples, samples[1:]):
        if current["monotonicSeconds"] - previous["monotonicSeconds"] > max_gap:
            issues.append("energy sample gap exceeds limit")
        if any(current["energyJ"][u] < previous["energyJ"][u] for u in uuids):
            issues.append("cumulative energy counter decreased")
    valid = not issues
    deltas = ({u: samples[-1]["energyJ"][u] - samples[0]["energyJ"][u] for u in uuids}
              if valid else {})
    return {"valid": valid, "errors": issues, "gpuUUIDs": sorted(uuids),
            "sampleCount": len(samples), "perGPUJ": deltas,
            "totalJ": sum(deltas.values()) if valid else None,
            "durationSeconds": samples[-1]["monotonicSeconds"] - samples[0]["monotonicSeconds"]
            if len(samples) >= 2 else None}


def validate_manifest(manifest, items):
    trace = manifest["trace"]
    phases = trace["phases"]
    if [p["name"] for p in phases] != ["high", "low", "recovery-high"]:
        raise ValueError("manifest must contain high, low and recovery-high phases")
    previous = 0.0
    for phase in phases:
        start, end = phase["startSeconds"], phase["endSeconds"]
        if (any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v)
                for v in (start, end)) or start != previous or end <= start):
            raise ValueError("manifest phases must be finite, contiguous and positive")
        selected = [r for r in items if start <= r["atSeconds"] < end]
        if (len(selected) != phase["requestCount"] or
                any(r.get("phase") != phase["name"] for r in selected)):
            raise ValueError("trace phase labels or counts differ from manifest")
        previous = end
    duration = trace["durationSeconds"]
    drain = trace["drainSeconds"]
    if (any(isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v)
            for v in (duration, drain)) or drain <= 0 or duration != previous + drain or
            any(r["atSeconds"] >= previous for r in items)):
        raise ValueError("manifest must include an explicit drain tail with no new requests")
    inference = manifest["inference"]
    if (inference.get("ignoreEos") is not False or
            manifest.get("quality", {}).get("semanticCorrectnessAssessed") is not False):
        raise ValueError("real-QA replay requires natural EOS and explicit nonsemantic checks")
    for row in items:
        if (row["maxTokens"] != inference["maxTokens"] or
                row.get("temperature", 0) != inference["temperature"] or
                row.get("seed", 42) != manifest["seed"] or
                row["inputTokens"] + row["maxTokens"] > inference["contextLength"]):
            raise ValueError("trace inference parameters differ from manifest")


SLO_DEFAULTS = {
    "max_in_flight": (1024, int, ("max_in_flight", "maxInFlight")),
    "max_ttft_ms": (2000.0, float, ("max_ttft_ms", "maxTtftMs")),
    "max_tpot_ms": (100.0, float, ("max_tpot_ms", "maxTpotMs")),
    "min_success_rate": (0.99, float, ("min_success_rate", "minSuccessRate")),
    "min_goodput_ratio": (0.95, float, ("min_goodput_ratio", "minGoodputRatio")),
}


def apply_slo_config(args):
    cfg = {}
    if getattr(args, "slo_config", ""):
        raw = json.loads(Path(args.slo_config).read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            raise ValueError("--slo-config must contain a JSON object")
        cfg = raw
    for attr, (default_val, caster, keys) in SLO_DEFAULTS.items():
        if getattr(args, attr, None) is not None:
            continue
        chosen = default_val
        for key in keys:
            if key in cfg and cfg[key] is not None:
                chosen = caster(cfg[key])
                break
        setattr(args, attr, chosen)
    return args


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", required=True, help="JSONL frozen trace")
    parser.add_argument("--vllm-url", required=True, help="OpenAI-compatible vLLM base URL")
    parser.add_argument("--model", required=True)
    parser.add_argument("--energyops-url", help="Optional service that accepts request events at /api/v1/workload-events")
    parser.add_argument("--experiment-id", required=True)
    parser.add_argument("--run-id", required=True, help="Configured run ID for this experimental condition")
    parser.add_argument("--ingest-token", default=os.environ.get("ENERGYOPS_INGEST_TOKEN", ""))
    parser.add_argument("--model-token", default=os.environ.get("VLLM_API_TOKEN", ""))
    parser.add_argument("--timeout", type=float, default=300)
    parser.add_argument("--retries", type=int, default=0)
    parser.add_argument("--start-at", help="UTC ISO8601 start time registered with the experiment")
    parser.add_argument("--end-at", help="UTC ISO8601 end time; keep idle tail inside the run")
    parser.add_argument("--max-send-lag-ms", type=float, default=1000)
    parser.add_argument("--manifest", help="Frozen real-QA manifest")
    parser.add_argument("--group", choices=("fixed", "keda", "energyops",
                                          "capacity-single", "capacity-dual"))
    parser.add_argument("--pair-id", help="Shared ID of the runs that belong together")
    parser.add_argument("--configuration-id", help="Operator-declared frozen deployment configuration ID")
    parser.add_argument("--output-dir", help="New directory for raw local evidence")
    parser.add_argument("--quiet", action="store_true")
    parser.add_argument("--slo-config", default="", help="Optional JSON file defining SLO thresholds; explicit CLI flags override file values")
    parser.add_argument("--max-in-flight", type=int, default=None)
    parser.add_argument("--max-ttft-ms", type=float, default=None)
    parser.add_argument("--max-tpot-ms", type=float, default=None)
    parser.add_argument("--min-success-rate", type=float, default=None)
    parser.add_argument("--min-goodput-ratio", type=float, default=None)
    parser.add_argument("--dcgm-url")
    parser.add_argument("--meter-config", help="Opt-in private Meter/gateway config; no direct sensors or inference retries")
    parser.add_argument("--gpu-uuid", action="append", default=[])
    parser.add_argument("--energy-interval", type=float, default=2)
    parser.add_argument("--energy-max-gap", type=float, default=5)
    args = apply_slo_config(parser.parse_args())
    if args.meter_config and (args.dcgm_url or args.retries != 0):
        parser.error("Meter mode forbids direct DCGM sampling and inference retries; use --retries 0")
    if args.energyops_url and not args.ingest_token:
        parser.error("event ingestion requires ENERGYOPS_INGEST_TOKEN or --ingest-token")
    if args.retries < 0:
        parser.error("--retries cannot be negative")
    if args.timeout <= 0 or not math.isfinite(args.timeout):
        parser.error("--timeout must be a finite positive number")
    if not math.isfinite(args.max_send_lag_ms) or args.max_send_lag_ms <= 0:
        parser.error("--max-send-lag-ms must be finite and positive")
    if (args.max_in_flight < 1 or
            any(not math.isfinite(v) or v <= 0 for v in (
                args.max_ttft_ms, args.max_tpot_ms, args.energy_interval, args.energy_max_gap)) or
            args.energy_max_gap < args.energy_interval or
            any(not math.isfinite(v) or not 0 < v <= 1
                for v in (args.min_success_rate, args.min_goodput_ratio))):
        parser.error("invalid SLO, concurrency or energy sampling limits")
    if args.dcgm_url and (len(args.gpu_uuid) != 2 or len(set(args.gpu_uuid)) != 2):
        parser.error("--dcgm-url requires two distinct --gpu-uuid values")
    manifest = None
    if args.manifest:
        if not all((args.output_dir, args.group, args.pair_id, args.configuration_id)):
            parser.error("real-QA manifest requires output-dir, group, pair-id and configuration-id")
        manifest_bytes = Path(args.manifest).read_bytes()
        manifest = json.loads(manifest_bytes)
        if manifest.get("schemaVersion") != 1:
            parser.error("unsupported workload manifest version")
    output_dir = Path(args.output_dir) if args.output_dir else None
    if output_dir and output_dir.exists():
        parser.error("output directory exists; do not overwrite experimental evidence")
    with open(args.trace, "rb") as trace_file:
        trace_bytes = trace_file.read()
    args.trace_id = hashlib.sha256(trace_bytes).hexdigest()
    if manifest and args.trace_id != manifest["trace"]["sha256"]:
        parser.error("trace SHA256 differs from frozen manifest")
    items = [json.loads(line) for line in trace_bytes.splitlines() if line.strip()]
    if not items:
        parser.error("trace contains no requests")
    ids = set()
    for item in items:
        required = ("requestID", "atSeconds", "prompt", "maxTokens")
        allowed = set(required) | {"temperature", "seed", "expectedContains",
                                   "qualityMode", "inputTokens", "sourceID", "phase"}
        if not isinstance(item, dict) or any(key not in item for key in required):
            parser.error("every trace row must contain %s" % ", ".join(required))
        if set(item) - allowed:
            parser.error("trace row has unsupported fields: %s" % ", ".join(sorted(set(item) - allowed)))
        if (not isinstance(item["requestID"], str) or not item["requestID"] or
                isinstance(item["atSeconds"], bool) or not isinstance(item["atSeconds"], (int, float)) or
                not math.isfinite(item["atSeconds"]) or item["atSeconds"] < 0 or
                not isinstance(item["prompt"], str) or not item["prompt"] or
                isinstance(item["maxTokens"], bool) or
                not isinstance(item["maxTokens"], int) or item["maxTokens"] < 1):
            parser.error("trace row has invalid field types or values")
        if item.get("qualityMode") == "nonempty":
            if (not isinstance(item.get("inputTokens"), int) or
                    isinstance(item["inputTokens"], bool) or item["inputTokens"] < 1):
                parser.error("real-QA rows require positive inputTokens")
        elif (item.get("qualityMode") not in (None, "substring") or
              not isinstance(item.get("expectedContains"), str) or not item["expectedContains"]):
            parser.error("trace requires nonempty mode or an expected substring")
        if manifest and item.get("qualityMode") != "nonempty":
            parser.error("real-QA manifest requires explicit nonsemantic nonempty checks")
        temperature = item.get("temperature", 0)
        if (isinstance(temperature, bool) or not isinstance(temperature, (int, float)) or
                not math.isfinite(temperature) or not 0 <= temperature <= 2):
            parser.error("trace temperature must be finite and in [0,2]")
        seed = item.get("seed", 42)
        if isinstance(seed, bool) or not isinstance(seed, int):
            parser.error("trace seed must be an integer")
        if item["requestID"] in ids:
            parser.error("duplicate requestID %r" % item["requestID"])
        ids.add(item["requestID"])
    if manifest and len(items) != manifest["trace"]["expectedRequests"]:
        parser.error("request count differs from frozen manifest")
    if manifest:
        validate_manifest(manifest, items)
    items.sort(key=lambda row: float(row["atSeconds"]))
    print(json.dumps({
        "event": "trace-loaded", "runID": args.run_id,
        "traceID": args.trace_id, "requestCount": len(items),
    }), flush=True)
    origin = time.monotonic()
    end = None
    if bool(args.start_at) != bool(args.end_at):
        parser.error("--start-at and --end-at must be used together")
    if args.start_at:
        try:
            start_at = dt.datetime.fromisoformat(args.start_at.replace("Z", "+00:00"))
            end_at = dt.datetime.fromisoformat(args.end_at.replace("Z", "+00:00"))
            if start_at.tzinfo is None or end_at.tzinfo is None or end_at <= start_at:
                raise ValueError("timezone-aware start < end required")
            if max(float(item["atSeconds"]) for item in items) >= (end_at-start_at).total_seconds():
                raise ValueError("trace requests must be scheduled before end")
            wait = (start_at-dt.datetime.now(dt.timezone.utc)).total_seconds()
            if wait <= 0:
                raise ValueError("registered start is already in the past")
        except ValueError as exc:
            parser.error(str(exc))
        origin += wait
        end = origin + (end_at-start_at).total_seconds()
        if manifest and abs((end_at-start_at).total_seconds() -
                            manifest["trace"]["durationSeconds"]) > 0.001:
            parser.error("registered interval differs from frozen manifest duration")
    elif manifest:
        end = origin + manifest["trace"]["durationSeconds"]
    scheduled_start = dt.datetime.now(dt.timezone.utc) + dt.timedelta(
        seconds=origin - time.monotonic())
    args.meter_emitter = None
    if args.meter_config:
        from energyops_meter import MeterEmitter
        args.meter_emitter = MeterEmitter.from_file(
            args.meter_config, items, args, scheduled_start, origin)
    if output_dir:
        output_dir.mkdir(parents=True, mode=0o700)
    threads = []
    failures = []
    lock = threading.Lock()
    records = []
    in_flight = threading.BoundedSemaphore(args.max_in_flight)
    energy_samples, energy_errors = [], []
    sampler_stop = threading.Event()
    sampler = None

    def sample_energy():
        while not sampler_stop.wait(args.energy_interval):
            try:
                energy_samples.append(read_energy(args.dcgm_url, args.gpu_uuid))
            except (http.client.HTTPException, OSError, ValueError, RuntimeError) as exc:
                energy_errors.append(str(exc))

    if args.dcgm_url:
        delay = origin - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        # Fail before issuing requests if the fixed-pool exporter is unavailable.
        energy_samples.append(read_energy(args.dcgm_url, args.gpu_uuid))
        sampler = threading.Thread(target=sample_energy, daemon=False)
        sampler.start()

    def task(item, schedule):
        acquired = in_flight.acquire(blocking=False)
        try:
            for attempt in range(args.retries + 1):
                try:
                    if run_attempt(args, item, schedule, attempt, records, lock, not acquired):
                        return
                except Exception as exc:  # reporting failure invalidates the replay result
                    with lock:
                        failures.append("%s attempt %d: %s" % (item["requestID"], attempt, exc))
                    return
                if attempt < args.retries:
                    time.sleep(0.01)
            with lock:
                failures.append("%s exhausted attempts or violated output/send-lag gate" % item["requestID"])
        finally:
            if acquired:
                in_flight.release()

    try:
        for item in items:
            scheduled = origin + float(item["atSeconds"])
            delay = scheduled - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            thread = threading.Thread(target=task, args=(item, scheduled), daemon=False)
            thread.start()
            threads.append(thread)
        for thread in threads:
            thread.join()
        if end is not None:
            if time.monotonic() > end:
                failures.append("requests overran registered run end; paired intervals are not comparable")
            else:
                time.sleep(max(0, end-time.monotonic()))
    except KeyboardInterrupt:
        failures.append("operator interrupted replay; result is invalid")
    finally:
        for thread in threads:
            thread.join()
        if sampler:
            sampler_stop.set()
            sampler.join()
            try:
                energy_samples.append(read_energy(args.dcgm_url, args.gpu_uuid))
            except (http.client.HTTPException, OSError, ValueError, RuntimeError) as exc:
                energy_errors.append(str(exc))
    energy = (energy_summary(energy_samples, energy_errors, args.gpu_uuid, args.energy_max_gap)
              if args.dcgm_url else {"valid": False, "errors": ["energy not collected"], "totalJ": None})
    if args.dcgm_url and not energy["valid"]:
        failures.extend(energy["errors"])
    meter_measurement, meter_phases = None, {}
    if args.meter_emitter is not None:
        args.meter_emitter.flush()
        cohort_end = max(float(i["atSeconds"]) for i in items) + 1e-6
        meter_measurement = args.meter_emitter.quality(0, cohort_end, args)
        if manifest:
            for phase in manifest["trace"]["phases"]:
                if phase["requestCount"] > 0:
                    meter_phases[phase["name"]] = args.meter_emitter.quality(
                        phase["startSeconds"], phase["endSeconds"], args)
        if not (meter_measurement["quality"]["pass"] and meter_measurement["quality"]["rollingPass"]):
            failures.append("Meter request SLO gate did not pass")
    if output_dir:
        stats = summarize(records, len(items), args)
        local_diagnostics = stats if meter_measurement is not None else None
        phase_stats = {}
        if manifest:
            for phase in manifest["trace"]["phases"]:
                selected = [r for r in records if r["phase"] == phase["name"]]
                phase_stats[phase["name"]] = summarize(selected, phase["requestCount"], args)
                duration = phase["endSeconds"] - phase["startSeconds"]
                phase_stats[phase["name"]]["offeredQps"] = phase["requestCount"] / duration
                phase_stats[phase["name"]]["arrivalCohortGoodputQps"] = (
                    phase_stats[phase["name"]]["goodputRequests"] / duration)
            issuing_duration = manifest["trace"]["phases"][-1]["endSeconds"]
            stats["offeredQps"] = len(items) / issuing_duration
            stats["completedQps"] = stats["succeeded"] / manifest["trace"]["durationSeconds"]
            stats["goodputQps"] = stats["goodputRequests"] / manifest["trace"]["durationSeconds"]
        if meter_measurement is not None:
            stats = args.meter_emitter.stats(meter_measurement)
            phase_stats = {name: args.meter_emitter.stats(value) for name, value in meter_phases.items()}
        phases_pass = all(s["requestSloPass"] for s in phase_stats.values()
                          if s["expectedRequests"] > 0)
        summary = {
            "schemaVersion": 1, "runID": args.run_id, "experimentID": args.experiment_id,
            "group": args.group, "pairID": args.pair_id, "configurationID": args.configuration_id,
            "model": args.model, "traceSHA256": args.trace_id,
            "scheduledStartAt": scheduled_start.isoformat(),
            "finishedAt": dt.datetime.now(dt.timezone.utc).isoformat(),
            "manifestSHA256": hashlib.sha256(manifest_bytes).hexdigest()
            if manifest else None,
            "manifest": manifest, "requestIDs": sorted(ids), "stats": stats, "phases": phase_stats,
            "slo": {"ttftMs": args.max_ttft_ms, "tpotMs": args.max_tpot_ms,
                    "minSuccessRate": args.min_success_rate, "minGoodputRatio": args.min_goodput_ratio,
                    "maxSendLagMs": args.max_send_lag_ms},
            "replaySettings": {"timeoutSeconds": args.timeout,
                               "maxInFlight": args.max_in_flight,
                               "energyIntervalSeconds": args.energy_interval,
                               "energyMaxGapSeconds": args.energy_max_gap},
            "retries": args.retries, "energy": energy, "errors": failures,
            "replayValid": not failures and stats["requests"] == len(items),
            "requestSloPass": stats["requestSloPass"] and phases_pass,
            "semanticCorrectnessAssessed": False,
            "controlEvidenceVerified": False, "configurationVerified": False,
            "interpretation": "Workload/performance and optional fixed-pool energy evidence only; "
                              "replica/GPU placement and controller actions require separate verification.",
        }
        if meter_measurement is not None:
            summary["localDiagnostics"] = local_diagnostics
            summary["measurementSource"] = "meter"
            summary["interpretation"] = (
                "Meter-authenticated client request evidence only; GPU energy requires "
                "the separate Meter residency-window adapter. No direct energy fallback.")
        for filename, rows in (("requests.jsonl", records), ("energy.jsonl", energy_samples)):
            with (output_dir / filename).open("w", encoding="utf-8") as handle:
                for row in sorted(rows, key=lambda r: (r.get("atSeconds", 0), r.get("attempt", 0))):
                    handle.write(json.dumps(row, ensure_ascii=False) + "\n")
            (output_dir / filename).chmod(0o600)
        (output_dir / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        (output_dir / "summary.json").chmod(0o600)
        print(json.dumps({"summary": str(output_dir / "summary.json"),
                          "replayValid": summary["replayValid"],
                          "requestSloPass": summary["requestSloPass"],
                          "energyValid": energy["valid"]}))
        if not summary["requestSloPass"]:
            failures.append("request SLO gate did not pass")
    if failures:
        for failure in failures:
            print(failure, file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, KeyError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
