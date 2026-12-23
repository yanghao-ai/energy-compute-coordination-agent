#!/usr/bin/env python3
"""Quick capacity scan of one or two Docker model containers; never deploys or changes replicas."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import http.client
import importlib.util
import json
import math
from pathlib import Path
import random
import subprocess
import sys
import threading
import time
from types import SimpleNamespace
import urllib.request


spec = importlib.util.spec_from_file_location(
    "energyops_replay", Path(__file__).with_name("energyops-loadgen.py"))
replay = importlib.util.module_from_spec(spec)
spec.loader.exec_module(replay)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from energyops_bench.workload import schedule


def write_json(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    path.chmod(0o600)


def slope(rows):
    if len(rows) < 2:
        raise ValueError("at least two queue samples are required")
    xs = [r["atSeconds"] for r in rows]
    ys = [r["waiting"] for r in rows]
    x_mean, y_mean = sum(xs) / len(xs), sum(ys) / len(ys)
    denominator = sum((x - x_mean) ** 2 for x in xs)
    if not denominator:
        raise ValueError("queue samples must span a positive interval")
    return sum((x - x_mean) * (y - y_mean) for x, y in zip(xs, ys)) / denominator


def queue(url):
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(url.rstrip("/") + "/metrics", timeout=5) as response:
        text = response.read().decode()
    result = {}
    for label, metric in (("running", "vllm:num_requests_running"),
                          ("waiting", "vllm:num_requests_waiting")):
        values = []
        for line in text.splitlines():
            if line.startswith(metric + "{") or line.startswith(metric + " "):
                fields = line.split()
                if len(fields) < 2:
                    raise RuntimeError("queue metric has no value: " + metric)
                values.append(float(fields[1]))
        if not values or any(not math.isfinite(v) or v < 0 for v in values):
            raise RuntimeError("missing or invalid queue metric: " + metric)
        result[label] = sum(values)
    return result


def command(args):
    return subprocess.check_output(args, text=True, timeout=15)


def container_pids(container):
    """Host PIDs of one container: from its containerd cgroup, otherwise from Docker."""
    groups = list(Path("/sys/fs/cgroup/kubepods.slice").rglob(f"cri-containerd-{container}.scope/cgroup.procs"))
    lines = (groups[0].read_text().splitlines() if groups else
             command(["docker", "top", container, "-eo", "pid"]).splitlines()[1:])
    return {line.strip() for line in lines if line.strip()}


def gpu_snapshot(replicas, pool, max_temperature=80):
    allowed = set()
    for _, _, container in replicas:
        allowed.update(container_pids(container))
    for line in command([
            "nvidia-smi", "--query-compute-apps=gpu_uuid,pid",
            "--format=csv,noheader,nounits"]).splitlines():
        uuid, pid = (v.strip() for v in line.split(","))
        if uuid in pool and pid not in allowed:
            raise RuntimeError("unexpected GPU process on experiment pool: " + line)
    readings = []
    for line in command([
            "nvidia-smi", "--query-gpu=uuid,temperature.gpu,power.draw,memory.used,utilization.gpu",
            "--format=csv,noheader,nounits"]).splitlines():
        uuid, temperature, power, memory, utilization = (v.strip() for v in line.split(","))
        if uuid in pool:
            reading = {"uuid": uuid, "temperatureC": float(temperature),
                       "powerW": float(power), "memoryMiB": float(memory),
                       "utilizationPercent": float(utilization)}
            if reading["temperatureC"] >= max_temperature:
                raise RuntimeError("experiment GPU temperature reached safety limit")
            readings.append(reading)
    if {r["uuid"] for r in readings} != set(pool):
        raise RuntimeError("experiment GPU UUIDs are missing")
    return readings


def add_limit_options(parser):
    parser.add_argument("--max-ttft-ms", type=float, default=2000,
                        help="Latency limit: 99th percentile of the time to the first token (default: %(default)s)")
    parser.add_argument("--max-tpot-ms", type=float, default=100,
                        help="Latency limit: 99th percentile of the time per further token (default: %(default)s)")
    parser.add_argument("--max-temperature-c", type=float, default=80,
                        help="Stop when a GPU reaches this temperature (default: %(default)s)")


def request_args(args, url):
    return SimpleNamespace(
        vllm_url=url, model=args.model, model_token="", timeout=args.timeout,
        experiment_id="qa-capacity", run_id="capacity", trace_id="frozen",
        quiet=True, energyops_url=None, max_send_lag_ms=1000,
        max_ttft_ms=args.max_ttft_ms, max_tpot_ms=args.max_tpot_ms,
        min_success_rate=0.99, min_goodput_ratio=0.95)


def measure(args, rows, output, request_url=None, safety_check=None):
    output.mkdir(mode=0o700)
    trace_bytes = "".join(json.dumps(r, ensure_ascii=False) + "\n" for r in rows).encode()
    (output / "trace.jsonl").write_bytes(trace_bytes)
    (output / "trace.jsonl").chmod(0o600)
    records, errors, samples = [], [], []
    lock, stop, abort = threading.Lock(), threading.Event(), threading.Event()
    in_flight = threading.BoundedSemaphore(args.max_in_flight)
    replay.read_energy(args.dcgm_url, args.pool_gpu_uuid)
    origin = time.monotonic()

    def snapshot():
        if safety_check is not None:
            safety_check()
        return {
            "atSeconds": time.monotonic() - origin,
            "energy": replay.read_energy(args.dcgm_url, args.pool_gpu_uuid),
            "replicas": {url: queue(url) for url, _, _ in args.replica},
            "gpus": gpu_snapshot(args.replica, args.pool_gpu_uuid, args.max_temperature_c),
        }

    def sample():
        while True:
            try:
                entry = snapshot()
                samples.append(entry)
                if any(v["waiting"] >= 128 for v in entry["replicas"].values()):
                    raise RuntimeError("waiting queue reached engineering safety limit 128")
            except (OSError, ValueError, RuntimeError,
                    subprocess.SubprocessError, http.client.HTTPException) as exc:
                errors.append("monitor/safety failure: " + str(exc))
                abort.set()
                return
            if stop.wait(2):
                return

    sampler = threading.Thread(target=sample)
    sampler.start()
    routing = random.Random(args.seed + 2)

    def run(item, url):
        try:
            local_records = []
            replay.run_attempt(request_args(args, url), item, origin + item["atSeconds"],
                               0, local_records, lock)
            with lock:
                records.extend({**r, "replicaURL": url} for r in local_records)
        finally:
            in_flight.release()

    try:
        with ThreadPoolExecutor(max_workers=args.max_in_flight) as executor:
            futures = []
            for row in rows:
                delay = origin + row["atSeconds"] - time.monotonic()
                if delay > 0 and abort.wait(delay):
                    break
                if abort.is_set():
                    break
                if not in_flight.acquire(blocking=False):
                    errors.append("load generator in-flight limit exceeded")
                    abort.set()
                    break
                url = request_url or args.replica[routing.randrange(len(args.replica))][0]
                row["replicaURL"] = url
                futures.append(executor.submit(run, row, url))
            for future in futures:
                future.result()
            deadline = origin + args.seconds + args.drain_seconds
            if time.monotonic() > deadline:
                errors.append("requests exceeded bounded drain deadline")
            if not abort.is_set():
                abort.wait(max(0, deadline - time.monotonic()))
    finally:
        stop.set()
        sampler.join()
        try:
            samples.append(snapshot())
        except (OSError, ValueError, RuntimeError,
                subprocess.SubprocessError, http.client.HTTPException) as exc:
            errors.append("final monitor/safety failure: " + str(exc))
    if not samples:
        errors.append("no monitoring samples")
    stats = replay.summarize(records, len(rows), request_args(args, args.replica[0][0]))
    duration = time.monotonic() - origin
    stats.update({
        "offeredQps": len(rows) / args.seconds,
        "completedQpsIncludingDrain": stats["succeeded"] / duration,
        "goodputQpsIssuingDenominator": stats["goodputRequests"] / args.seconds,
    })
    queues = {}
    for url, _, _ in args.replica:
        issuing = [{"atSeconds": s["atSeconds"], **s["replicas"][url]}
                   for s in samples if s["atSeconds"] < args.seconds]
        queues[url] = {
            "sampleCount": len(issuing),
            "waitingSlope": slope(issuing) if len(issuing) >= 2 else None,
            "maxWaiting": max((s["waiting"] for s in issuing), default=None),
            "endWaiting": samples[-1]["replicas"][url]["waiting"] if samples else None,
        }
    energy = replay.energy_summary(
        [s["energy"] for s in samples], errors, args.pool_gpu_uuid, 8)
    queue_pass = all(q["waitingSlope"] is not None and q["waitingSlope"] <= 0.05 and
                     q["endWaiting"] == 0 for q in queues.values())
    valid = (not errors and len(records) == len(rows) and energy["valid"] and
             stats["maxSendLagMs"] <= 1000 and stats["tokenUsageComplete"])
    summary = {
        "engineeringOnly": True, "formalCapacitySupported": False,
        "semanticCorrectnessAssessed": False,
        "configuredQps": args.current_qps, "issuingSeconds": args.seconds,
        "drainSeconds": args.drain_seconds, "wallSeconds": duration,
        "traceSHA256": hashlib.sha256(trace_bytes).hexdigest(),
        "stats": stats, "queues": queues, "energy": energy, "errors": errors,
        "measurementValid": valid, "sloPass": valid and stats["requestSloPass"] and queue_pass,
        "perReplicaRequests": (
            None if request_url else
            {url: sum(r.get("replicaURL") == url for r in rows)
             for url, _, _ in args.replica}),
        "requestEndpointCounts": {
            url: sum(r.get("replicaURL") == url for r in records)
            for url in {r.get("replicaURL") for r in records}},
    }
    write_json(output / "summary.json", summary)
    for name, values in (("requests.jsonl", records), ("monitoring.jsonl", samples)):
        path = output / name
        path.write_text("".join(json.dumps(v) + "\n" for v in values), encoding="utf-8")
        path.chmod(0o600)
    print(json.dumps({"output": str(output), **summary}), flush=True)
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-dir", type=Path, required=True,
                        help="Directory written by energyops-benchmark.py prepare")
    parser.add_argument("--output", type=Path, required=True, help="New evidence directory")
    parser.add_argument("--replica", nargs=3, action="append", required=True,
                        metavar=("URL", "GPU_UUID", "CONTAINER"), help="Repeat for a second replica")
    parser.add_argument("--pool-gpu-uuid", action="append", required=True,
                        help="Give the option twice: the two GPUs whose energy is accounted")
    parser.add_argument("--dcgm-url", required=True, help="DCGM exporter /metrics URL")
    parser.add_argument("--qps", nargs="+", type=float, required=True, help="Rates to measure, in order")
    parser.add_argument("--seconds", type=float, default=60)
    parser.add_argument("--drain-seconds", type=float, default=20)
    parser.add_argument("--warmup", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--max-in-flight", type=int, default=256)
    parser.add_argument("--model", required=True, help="Served model name")
    parser.add_argument("--allow-reuse", action="store_true", help="Allow repeated questions in one rate")
    add_limit_options(parser)
    args = parser.parse_args()
    if (any(not math.isfinite(v) or v <= 0 for v in
            [*args.qps, args.seconds, args.drain_seconds, args.timeout,
             args.max_ttft_ms, args.max_tpot_ms, args.max_temperature_c]) or
            args.seconds < 10 or args.warmup < 200 or args.max_in_flight < 1 or
            len(args.pool_gpu_uuid) != 2 or len(set(args.pool_gpu_uuid)) != 2 or
            len(args.replica) not in (1, 2) or
            len({r[0] for r in args.replica}) != len(args.replica) or
            len({r[1] for r in args.replica}) != len(args.replica) or
            any(r[1] not in args.pool_gpu_uuid for r in args.replica)):
        parser.error("invalid durations, rates, warmup, replicas or fixed two-GPU pool")
    manifest_bytes = (args.dataset_dir / "manifest.json").read_bytes()
    manifest = json.loads(manifest_bytes)
    data = (args.dataset_dir / "dataset.jsonl").read_bytes()
    if hashlib.sha256(data).hexdigest() != manifest["dataset"]["sha256"]:
        parser.error("frozen dataset hash mismatch")
    records = [json.loads(line) for line in data.splitlines()]
    max_tokens = manifest["inference"]["maxTokens"]
    traces = [schedule(records, qps, args.seconds, args.seed, max_tokens, args.allow_reuse)
              for qps in args.qps]
    configs = []
    for url, uuid, container in args.replica:
        config = json.loads(command(["docker", "inspect", container]))[0]
        devices = config["HostConfig"]["DeviceRequests"]
        if devices is None or len(devices) != 1 or devices[0]["DeviceIDs"] != [uuid]:
            raise RuntimeError("container does not exclusively select expected GPU UUID")
        if "--no-enable-prefix-caching" not in config["Config"]["Cmd"]:
            raise RuntimeError("capacity scan requires prefix caching explicitly disabled")
        if queue(url)["waiting"] != 0:
            raise RuntimeError("replica has queued work before capacity scan")
        configs.append({"url": url, "uuid": uuid, "container": container,
                        "imageID": config["Image"], "image": config["Config"]["Image"],
                        "command": config["Config"]["Cmd"],
                        "cpuNano": config["HostConfig"]["NanoCpus"],
                        "memoryBytes": config["HostConfig"]["Memory"],
                        "deviceRequests": devices})
    gpu_snapshot(args.replica, args.pool_gpu_uuid, args.max_temperature_c)
    args.output.mkdir(parents=True, mode=0o700)
    write_json(args.output / "configuration.json", {
        "createdAt": dt.datetime.now(dt.timezone.utc).isoformat(),
        "engineeringOnly": True, "replicas": configs,
        "datasetSHA256": hashlib.sha256(data).hexdigest(),
        "manifestSHA256": hashlib.sha256(manifest_bytes).hexdigest(),
        "seed": args.seed, "qps": args.qps, "seconds": args.seconds,
        "drainSeconds": args.drain_seconds, "maxInFlight": args.max_in_flight,
        "timeoutSeconds": args.timeout, "maxTokens": max_tokens, "allowReuse": args.allow_reuse,
        "routing": "seeded uniform random across independent replicas; no K8s proxy",
        "slo": {"successRate": 0.99, "p99TtftMs": args.max_ttft_ms, "p99TpotMs": args.max_tpot_ms,
                "goodputRatio": 0.95, "waitingSlope": 0.05},
        "limitations": [
            "Short engineering measurements, not formal sustainable capacity.",
            "Each rate uses a seeded prefix of the same shuffled frozen dataset; counts differ.",
            "Requests may reuse questions only with explicit approval; prefix cache is disabled.",
            "Whole short issuing window scored; no two-minute stabilization exclusion.",
            "Nonempty checks do not assess semantic correctness.",
        ],
    })
    warmup = []
    for url, _, _ in args.replica:
        items = [{"prompt": records[i % len(records)]["prompt"],
                  "inputTokens": records[i % len(records)]["inputTokens"],
                  "maxTokens": max_tokens, "temperature": 0, "seed": args.seed,
                  "qualityMode": "nonempty"} for i in range(args.warmup)]
        with ThreadPoolExecutor(max_workers=16) as executor:
            futures = [executor.submit(replay.completion, url, args.model, item, "", args.timeout)
                       for item in items[:args.warmup]]
            for future in futures:
                result = future.result()
                if not result["text"].strip():
                    raise RuntimeError("warmup produced empty output")
        warmup.append({"url": url, "requests": args.warmup})
        if queue(url)["waiting"] != 0:
            raise RuntimeError("queue did not drain after warmup")
    write_json(args.output / "warmup.json", warmup)
    summaries = []
    for qps, rows in zip(args.qps, traces):
        args.current_qps = qps
        summary = measure(args, rows, args.output / ("qps-%g" % qps))
        summaries.append(summary)
        write_json(args.output / "summary.json", summaries)
        if not summary["measurementValid"]:
            raise RuntimeError("invalid or safety-aborted measurement; remaining scan stopped")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError,
            subprocess.SubprocessError, http.client.HTTPException) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
