import asyncio
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import time
from types import SimpleNamespace
import urllib.error
import urllib.parse
import urllib.request

from . import analysis, engines, requests, workload


PROTOCOL = {"measurementSeconds": 180, "drainSeconds": 60, "requestTimeoutSeconds": 60,
            "sampleSeconds": 2, "maxSampleGapSeconds": 5, "maxReadSkewSeconds": 2,
            "warmupRequests": 200, "settleSeconds": 30, "repeats": 3,
            "maxInflight": 4096, "maxQueue": 128, "maxSendLagMs": 1000,
            "maxTemperatureC": 80, "maxCells": 100, "maxRequestsPerCell": 100000}
SLO = {"ttftP99MaxMs": 2000, "tpotP99MaxMs": 100, "minCompletionRate": 0.99,
       "minGoodputRate": 0.95, "windowSeconds": 60, "stepSeconds": 30, "minRequests": 100}
REQUEST = {"api": "completions", "temperature": 0, "ignoreEos": False, "allowReuse": False,
           "minOutputTokens": 1}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def url_parts(value):
    require(isinstance(value, str), "URL must be a string")
    parsed = urllib.parse.urlsplit(value)
    require(parsed.scheme in ("http", "https") and parsed.hostname and not parsed.username
            and not parsed.password and not parsed.query and not parsed.fragment
            and not any(c.isspace() for c in value), "invalid or credential-bearing URL")
    parsed.port
    return parsed


def options(config):
    slo = config["slo"]
    return SimpleNamespace(max_ttft_ms=slo["ttftP99MaxMs"], max_tpot_ms=slo["tpotP99MaxMs"],
                           min_success_rate=slo["minCompletionRate"],
                           min_goodput_ratio=slo["minGoodputRate"])


def load_config(path):
    path = Path(path).resolve()
    config = json.loads(path.read_bytes())
    require(isinstance(config, dict) and config.get("version") == "energyops-benchmark-v1",
            "expected energyops-benchmark-v1 JSON config")
    require(not set(config) - {"version", "experimentID", "model", "engine", "replicaBounds", "workload", "layouts",
                              "energy", "qps", "capacitySearch", "energyMatrix", "seed", "protocol", "slo"},
            "unknown config field")
    for section, defaults in (("protocol", PROTOCOL), ("slo", SLO)):
        supplied = config.get(section, {})
        require(isinstance(supplied, dict) and not set(supplied) - set(defaults),
                "unknown " + section + " field")
        config[section] = dict(defaults, **supplied)
    identity = config["model"]
    require(isinstance(config.get("experimentID"), str) and config["experimentID"]
            and isinstance(identity, dict) and all(isinstance(identity.get(k), str) and identity[k]
                                                   and identity[k].strip()
                                                   for k in ("name", "revision", "runtime", "runtimeImage")),
            "explicit experiment/model/revision/runtime identity required")
    config["engine"] = engines.resolve(config)
    w = config["workload"]
    require(isinstance(w, dict) and not set(w) - set(REQUEST) -
            {"manifest", "manifestSHA256", "task", "minInputTokens", "maxInputTokens",
             "maxTokens", "contextLength"}, "unknown workload field")
    w = config["workload"] = dict(REQUEST, **w)
    require(isinstance(w.get("task"), str) and w["task"] and w["api"] in ("completions", "chat"),
            "task and supported API required")
    for k in ("minInputTokens", "maxInputTokens", "minOutputTokens", "maxTokens", "contextLength"):
        require(type(w.get(k)) is int and w[k] > 0, "positive integer required: " + k)
    require(w["minInputTokens"] <= w["maxInputTokens"]
            and w["minOutputTokens"] <= w["maxTokens"]
            and w["maxInputTokens"] + w["maxTokens"] <= w["contextLength"]
            and finite(w["temperature"]) and 0 <= w["temperature"] <= 2
            and type(w["ignoreEos"]) is bool and type(w["allowReuse"]) is bool,
            "invalid lengths, temperature or reuse/EOS policy")
    manifest_path = (path.parent / w["manifest"]).resolve()
    manifest, records, manifest_hash = workload.load_dataset(manifest_path)
    require(manifest_hash == w["manifestSHA256"], "manifest checksum mismatch")
    require(manifest.get("inference", {}).get("api") == w["api"], "manifest API mismatch")
    require(manifest.get("tokenizer"), "frozen tokenizer identity required")
    require(not manifest.get("task") or manifest["task"] == w["task"], "manifest task differs from requested task")
    if "tokenizerDigest" in identity:
        tokenizer = manifest["tokenizer"]
        frozen = tokenizer.get("digest") or workload.digest(tokenizer.get("fileSHA256", {}))
        require(identity["tokenizerDigest"] == frozen, "requested tokenizer identity differs from frozen tokenizer")
    require(manifest.get("quality", {}).get("semanticCorrectnessAssessed") is False,
            "workload must explicitly describe nonsemantic checks")
    records = [r for r in records if w["minInputTokens"] <= r["inputTokens"] <= w["maxInputTokens"]]
    require(records and all(r["inputTokens"] + w["maxTokens"] <= w["contextLength"] for r in records),
            "no eligible workload or context budget exceeded")
    require(all(("messages" if w["api"] == "chat" else "prompt") in r for r in records),
            "dataset payload does not match request API")
    for row in records:
        if "expectedContains" in row:
            require(isinstance(row["expectedContains"], str) and row["expectedContains"],
                    "invalid substring quality check")
    p, s = config["protocol"], config["slo"]
    for k, v in p.items():
        if k in ("warmupRequests", "settleSeconds"):
            require(type(v) is int and v >= 0, "nonnegative integer protocol required: " + k)
        else:
            require(finite(v) and v > 0, "positive finite protocol required: " + k)
    for k in ("measurementSeconds", "drainSeconds", "repeats", "maxInflight", "maxQueue", "maxCells", "maxRequestsPerCell"):
        require(type(p[k]) is int, "integer protocol required: " + k)
    require(p["drainSeconds"] >= p["requestTimeoutSeconds"]
            and p["settleSeconds"] < p["drainSeconds"]
            and p["sampleSeconds"] < p["measurementSeconds"]
            and p["maxSampleGapSeconds"] >= p["sampleSeconds"]
            and (p["measurementSeconds"] < 180 or p["measurementSeconds"] % 30 == 0),
            "invalid drain, sampling or 30-second queue blocks")
    for k, v in s.items():
        require(finite(v) and v > 0, "invalid SLO: " + k)
    for k in ("windowSeconds", "stepSeconds", "minRequests"):
        require(type(s[k]) is int, "integer SLO required: " + k)
    require(s["windowSeconds"] <= p["measurementSeconds"] and s["stepSeconds"] <= s["windowSeconds"]
            and s["minCompletionRate"] <= 1 and s["minGoodputRate"] <= 1, "invalid rolling SLO")
    require(type(config.get("seed")) is int, "integer experiment seed required")
    require(("qps" in config) != ("capacitySearch" in config), "choose qps grid or capacitySearch, not both")
    if "qps" in config:
        require(isinstance(config["qps"], list) and config["qps"]
                and all(finite(q) and q > 0 for q in config["qps"])
                and config["qps"] == sorted(set(config["qps"])), "explicit increasing unique QPS grid required")
    energy = config["energy"]
    require(isinstance(energy, dict) and energy.get("source") == "cpca-meter",
            "supported energy source: cpca-meter (direct DCGM/vLLM scraping is disabled)")
    url_parts(energy["url"])
    require(isinstance(energy.get("meterID"), str) and energy["meterID"].strip() and
            isinstance(energy.get("scopeID"), str) and energy["scopeID"].strip(),
            "cpca-meter energy config requires meterID and scopeID")
    layouts, names = config["layouts"], set()
    require(isinstance(layouts, list) and layouts, "explicit endpoint layouts required")
    if "replicaBounds" in config:
        bounds = config["replicaBounds"]
        require(isinstance(bounds, dict) and set(bounds) == {"min", "max", "step"}
                and all(type(v) is int and v > 0 for v in bounds.values())
                and bounds["max"] >= bounds["min"]
                and (bounds["max"] - bounds["min"]) % bounds["step"] == 0, "invalid replica min/max/step")
        require((bounds["max"] - bounds["min"]) // bounds["step"] + 1 == len(layouts),
                "replica range must match the number of provided layouts")
        counts = list(range(bounds["min"], bounds["max"] + 1, bounds["step"]))
        require(sorted(l["replicas"] for l in layouts) == counts,
                "provide exactly one predeployed endpoint layout for every requested replica count")
    for layout in layouts:
        name, replicas, endpoints, uuids = layout["name"], layout["replicas"], layout["endpoints"], layout["gpuUUIDs"]
        require(isinstance(name, str) and re.fullmatch(r"[A-Za-z0-9_-]+", name) and name not in names,
                "invalid or duplicate layout name")
        names.add(name)
        require(len({e.get("identity") for e in endpoints}) == len(endpoints),
                "replica endpoint identities must be unique")
        require(type(replicas) is int and replicas > 0 and isinstance(endpoints, list)
                and len(endpoints) == replicas, "one explicit direct endpoint per declared replica required")
        require(isinstance(uuids, list) and uuids and len(set(uuids)) == len(uuids)
                and all(isinstance(u, str) and u for u in uuids), "unique GPU accounting scope required")
        require(layout.get("energyScope") in ("layout-gpus", "resident-active-fixed-pool"),
                "declare energy scope; active replicas do not imply exclusive GPU energy")
        require(isinstance(layout.get("deploymentIdentity"), str) and layout["deploymentIdentity"],
                "record externally verified deployment identity")
        seen = set()
        for endpoint in endpoints:
            parsed = url_parts(endpoint["url"])
            normalized = parsed.geturl().rstrip("/")
            require(normalized not in seen and isinstance(endpoint.get("identity"), str) and endpoint["identity"],
                    "duplicate endpoint or missing replica identity")
            seen.add(normalized)
            require("tokenEnv" not in endpoint or re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", endpoint["tokenEnv"]),
                    "invalid token environment variable")
    if "capacitySearch" in config:
        from . import capacity
        capacity.validate(config["capacitySearch"], p, len(layouts), layouts)
    else:
        require(len(layouts) * len(config["qps"]) * p["repeats"] <= p["maxCells"], "experiment exceeds maxCells")
    if "energyMatrix" in config:
        from . import matrix
        matrix.validate(config)
    return config, records, manifest


def trace_for(config, records, qps_index, repeat):
    w, p = config["workload"], config["protocol"]
    seed = config["seed"] + qps_index * p["repeats"] + repeat
    trace = workload.schedule(records, config["qps"][qps_index], p["measurementSeconds"],
                              seed, w["maxTokens"], w["allowReuse"], max_requests=p["maxRequestsPerCell"])
    for row in trace:
        row.update(temperature=w["temperature"], ignoreEos=w["ignoreEos"], minOutputTokens=w["minOutputTokens"])
    return trace


def plan(config, records, manifest):
    if "capacitySearch" in config:
        from . import capacity
        return capacity.plan(config, records, manifest)
    cells = []
    for layout in config["layouts"]:
        for qi, qps in enumerate(config["qps"]):
            for repeat in range(config["protocol"]["repeats"]):
                trace = trace_for(config, records, qi, repeat)
                cells.append({"id": f"{layout['name']}-q{qi}-r{repeat}", "layout": layout["name"],
                              "qps": qps, "qpsIndex": qi, "repeat": repeat,
                              "expectedRequests": len(trace), "traceSHA256": workload.digest(trace)})
    result = {"version": "energyops-benchmark-plan-v1", "config": config, "cells": cells,
              "boundaries": boundary_contract(config, records),
              "manifest": manifest, "workloadDigest": workload.digest({"manifest": manifest, "request": config["workload"]}),
              "executionEnabled": False, "deploymentWrites": False,
              "identityVerification": "declared; model names checked on run, UID/GPU binding not independently verified",
              "outputLength": "maxTokens is a cap, not a guarantee; actual usage is recorded"}
    result["digest"] = workload.digest(result)
    return result


def boundary_contract(config, records):
    w = config["workload"]
    return {"engine": engines.contract(config), "model": config["model"], "task": w["task"],
            "replicaCounts": sorted({layout["replicas"] for layout in config["layouts"]}),
            "replicaBounds": config.get("replicaBounds"), "eligibleRecords": len(records),
            "inputTokens": {"min": w["minInputTokens"], "max": w["maxInputTokens"]},
            "outputTokens": {"minimumQualityGate": w["minOutputTokens"], "cap": w["maxTokens"],
                             "exactLengthGuaranteed": False},
            "deploymentManagement": "external; no deployment, scale or routing writes"}


def fetch(url, token=""):
    require("\r" not in token and "\n" not in token, "invalid authorization token")
    headers = {"Authorization": "Bearer " + token} if token else {}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    with opener.open(urllib.request.Request(url, headers=headers), timeout=5) as response:
        raw = response.read(8 * 1024 * 1024 + 1)
    require(len(raw) <= 8 * 1024 * 1024, "telemetry/model response exceeds limit")
    return raw.decode("utf-8")


def metric_values(text, name, uuid=None):
    result = []
    for line in text.splitlines():
        match = re.fullmatch(re.escape(name) + r'(?:\{([^}]*)\})?\s+(\S+)(?:\s+\S+)?', line)
        if not match:
            continue
        if uuid is not None and not re.search(r'(?:^|,)UUID="' + re.escape(uuid) + r'"(?:,|$)', match[1] or ""):
            continue
        value = float(match[2])
        require(finite(value) and value >= 0, "invalid telemetry: " + name)
        result.append(value)
    require(result, "missing telemetry: " + name)
    return result


def fetch_meter_snapshot(energy_cfg):
    base = energy_cfg["url"].rstrip("/")
    url = base if base.endswith("/api/v1/snapshot") else base + "/api/v1/snapshot"
    headers = {"Accept": "application/json"}
    token_env = (energy_cfg.get("tokenEnv") or "").strip()
    if token_env:
        token = os.environ.get(token_env, "")
        if token:
            headers["Authorization"] = "Bearer " + token
    request = urllib.request.Request(url, headers=headers, method="GET")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
    try:
        with opener.open(request, timeout=10) as response:
            snap = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        reason = exc.read(512).decode("utf-8", "replace").strip()
        raise RuntimeError(f"cpca-meter refused the snapshot: HTTP {exc.code}: {reason}") from exc
    require(snap.get("meterID") == energy_cfg["meterID"] and snap.get("scopeID") == energy_cfg["scopeID"],
            "cpca-meter snapshot identity mismatch")
    if energy_cfg.get("node"):
        require(snap.get("node") == energy_cfg["node"], "cpca-meter snapshot node mismatch")
    if energy_cfg.get("requireDurable"):
        require(bool(snap.get("persisted")), "cpca-meter snapshot is not durably persisted")
    return snap


def read_meter(config, attempts=3, backoff=0.3):
    """One snapshot, with the same retries as the controller. The gap to the previous sample is judged later.

    A meter that hangs is not asked again: the gap is then too long anyway, and nobody watches the queues.
    """
    deadline = time.monotonic() + config["protocol"]["maxSampleGapSeconds"]
    while True:
        attempts -= 1
        started = time.monotonic()
        try:
            snap = fetch_meter_snapshot(config["energy"])
            finished = time.monotonic()
            require(finished - started <= config["protocol"]["maxReadSkewSeconds"], "telemetry read skew exceeds limit")
            return snap, started, finished
        except (OSError, ValueError, RuntimeError):
            if attempts == 0 or time.monotonic() > deadline:
                raise
            time.sleep(backoff)


def sample(config, layout):
    snap, started, finished = read_meter(config)
    raw_energy = snap.get("energyJoules") or {}
    energy_j = {}
    for uuid in layout["gpuUUIDs"]:
        require(uuid in raw_energy, "cpca-meter snapshot missing GPU energy: " + uuid)
        val = float(raw_energy[uuid])
        require(finite(val) and val >= 0, "invalid cpca-meter GPU energy: " + uuid)
        energy_j[uuid] = val
    energy = {
        "sampledAt": snap.get("completedAt") or dt.datetime.now(dt.timezone.utc).isoformat(),
        "monotonicSeconds": finished,
        "energyJ": energy_j,
    }
    raw_temps = snap.get("temperatureC") or {}
    temperatures = {}
    for uuid in layout["gpuUUIDs"]:
        if uuid in raw_temps:
            val = float(raw_temps[uuid])
            require(finite(val) and val >= 0, "invalid cpca-meter GPU temperature: " + uuid)
            temperatures[uuid] = val
    readings = [r for r in (snap.get("readings") or []) if isinstance(r, dict)]
    by_uid = {r.get("podUID"): r for r in readings if r.get("podUID")}
    pods = {}
    for endpoint in layout["endpoints"]:
        identity = endpoint["identity"]
        reading = by_uid.get(identity)
        if reading is None and len(layout["endpoints"]) == 1 and len(readings) == 1:
            reading = readings[0]
        require(reading is not None, "cpca-meter snapshot missing endpoint reading: " + identity)
        running = float(reading.get("running", 0))
        waiting = float(reading.get("waiting", 0))
        require(finite(running) and running >= 0 and finite(waiting) and waiting >= 0,
                "invalid cpca-meter queue reading: " + identity)
        pods[identity] = {"running": running, "waiting": waiting}
    if temperatures:
        require(max(temperatures.values()) < config["protocol"]["maxTemperatureC"], "GPU temperature safety limit")
    require(max(v["waiting"] for v in pods.values()) <= config["protocol"]["maxQueue"], "queue safety limit")
    return {"monotonicSeconds": finished, "pods": pods, "energy": energy,
            "temperaturesC": temperatures, "readStarted": started, "readFinished": finished,
            "meterSnapshotID": snap.get("id"), "meterSnapshotDigest": snap.get("digest")}


def idle(value):
    return all(p["waiting"] == 0 and p["running"] == 0 for p in value["pods"].values())


async def send(config, endpoint, row, scheduled):
    parsed = url_parts(endpoint["url"])
    record = await requests.completion(
        parsed.hostname, parsed.port or (443 if parsed.scheme == "https" else 80), row, scheduled,
        config["protocol"]["requestTimeoutSeconds"], config["model"]["name"],
        api=config["workload"]["api"], base_path=parsed.path, tls=parsed.scheme == "https",
        token=os.environ.get(endpoint.get("tokenEnv", ""), ""))
    record["endpointIdentity"] = endpoint["identity"]
    return record


async def prepare(config, layout, records):
    for endpoint in layout["endpoints"]:
        token = os.environ.get(endpoint.get("tokenEnv", ""), "")
        require(not endpoint.get("tokenEnv") or token, "configured model token is absent")
        doc = json.loads(await asyncio.to_thread(fetch, endpoint["url"].rstrip("/") + "/v1/models", token))
        require(any(row.get("id") == config["model"]["name"] for row in doc.get("data", [])),
                "served model mismatch")
    require(idle(await asyncio.to_thread(sample, config, layout)), "deployment must be idle before warmup")
    p, w = config["protocol"], config["workload"]
    for index in range(p["warmupRequests"]):
        source = records[index % len(records)]
        row = {k: v for k, v in source.items() if k in ("prompt", "messages", "inputTokens", "expectedContains")}
        row.update(requestID=f"warmup-{index}", atSeconds=0, maxTokens=w["maxTokens"],
                   minOutputTokens=w["minOutputTokens"], temperature=w["temperature"],
                   ignoreEos=w["ignoreEos"], seed=config["seed"])
        result = await send(config, layout["endpoints"][index % layout["replicas"]], row, time.monotonic())
        require(result["success"] and result["qualityPass"], "warmup failed: " + result["error"])
        await asyncio.to_thread(sample, config, layout)
    deadline = time.monotonic() + p["drainSeconds"]
    stable = None
    while True:
        value = await asyncio.to_thread(sample, config, layout)
        now = time.monotonic()
        stable = stable if idle(value) else None
        if idle(value) and stable is None:
            stable = now
        if stable is not None and now - stable >= p["settleSeconds"]:
            return
        require(now < deadline, "warmup queues did not settle within bounded drain")
        await asyncio.sleep(p["sampleSeconds"])


async def run_cell(config, layout, trace):
    p = config["protocol"]
    samples, records, tasks, errors = [], [], set(), []
    baseline = await asyncio.to_thread(sample, config, layout)
    require(idle(baseline), "non-idle cohort baseline")
    start = time.monotonic()
    baseline["atSeconds"] = baseline["monotonicSeconds"] - start
    samples.append(baseline)
    stop = asyncio.Event()

    async def telemetry():
        while not stop.is_set():
            try:
                value = await asyncio.to_thread(sample, config, layout)
                value["atSeconds"] = value["monotonicSeconds"] - start
                samples.append(value)
            except (OSError, ValueError, RuntimeError) as exc:
                errors.append(str(exc))
                stop.set()
                return
            try:
                await asyncio.wait_for(stop.wait(), p["sampleSeconds"])
            except asyncio.TimeoutError:
                pass

    async def request(row, endpoint, scheduled):
        records.append(await send(config, endpoint, row, scheduled))

    monitor = asyncio.create_task(telemetry())
    try:
        for index, row in enumerate(trace):
            scheduled = start + row["atSeconds"]
            try:
                await asyncio.wait_for(stop.wait(), max(0, scheduled - time.monotonic()))
            except asyncio.TimeoutError:
                pass
            if stop.is_set():
                break
            tasks = {t for t in tasks if not t.done()}
            if len(tasks) >= p["maxInflight"] or (time.monotonic() - scheduled) * 1000 > p["maxSendLagMs"]:
                errors.append("inflight or send-lag safety limit")
                stop.set()
                break
            tasks.add(asyncio.create_task(request(row, layout["endpoints"][index % layout["replicas"]], scheduled)))
        if tasks and not stop.is_set():
            waiter = asyncio.create_task(stop.wait())
            while not stop.is_set() and any(not task.done() for task in tasks):
                remaining = max(0, start + p["measurementSeconds"] + p["drainSeconds"] - time.monotonic())
                if remaining <= 0:
                    errors.append("bounded cohort drain deadline")
                    stop.set()
                    break
                await asyncio.wait({t for t in tasks if not t.done()} | {waiter},
                                   timeout=remaining, return_when=asyncio.FIRST_COMPLETED)
            waiter.cancel()
            await asyncio.gather(waiter, return_exceptions=True)
        if stop.is_set():
            for task in tasks:
                if not task.done():
                    task.cancel()
        await asyncio.gather(*tasks, return_exceptions=False)
        if not stop.is_set():
            await asyncio.sleep(max(0, start + p["measurementSeconds"] - time.monotonic()))
            deadline = start + p["measurementSeconds"] + p["drainSeconds"]
            while True:
                final = await asyncio.to_thread(sample, config, layout)
                final["atSeconds"] = final["monotonicSeconds"] - start
                samples.append(final)
                if idle(final):
                    break
                require(time.monotonic() < deadline, "server queue not drained; energy cohort incomplete")
                await asyncio.sleep(p["sampleSeconds"])
    except (OSError, ValueError, RuntimeError) as exc:
        errors.append(str(exc))
    finally:
        stop.set()
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await monitor
    return assess(config, layout, trace, records, samples, errors)


def assess(config, layout, trace, records, samples, errors):
    p = config["protocol"]
    errors = list(errors)
    samples.sort(key=lambda s: s["monotonicSeconds"])
    if (not samples or samples[0]["atSeconds"] > 0
            or samples[-1]["atSeconds"] < p["measurementSeconds"]
            or any(current["monotonicSeconds"] - previous["monotonicSeconds"] > p["maxSampleGapSeconds"]
                   for previous, current in zip(samples, samples[1:]))):
        issue = "incomplete telemetry coverage or excessive sample gap"
        if issue not in errors:
            errors.append(issue)
    energies = [s["energy"] for s in samples]
    energy = analysis.replay.energy_summary(energies, errors, layout["gpuUUIDs"], p["maxSampleGapSeconds"])
    energy.update(scope=layout["energyScope"], boundary="idle baseline through cohort completion and idle drain",
                  includesIdleDrain=True, excludesWarmup=True)
    windows = analysis.quality_windows(records, trace, 0, p["measurementSeconds"], options(config),
                                       config["slo"]["windowSeconds"], config["slo"]["stepSeconds"],
                                       config["slo"]["minRequests"])
    queues = {}
    for endpoint in layout["endpoints"]:
        identity = endpoint["identity"]
        try:
            queues[identity] = analysis.queue_evidence(samples, identity, 0, p["measurementSeconds"])
        except RuntimeError as exc:
            queues[identity] = {"status": "INCONCLUSIVE", "reason": str(exc)}
    service_pass = not errors and all(w["pass"] for w in windows)
    capacity_pass = service_pass and all(q["status"] == "NO_ACCUMULATION_OBSERVED" for q in queues.values())
    stats = windows[0]["stats"]
    token_complete = len(records) == len(trace) and all(r["success"] for r in records)
    aligned = energy["valid"] and token_complete and bool(samples) and idle(samples[-1])
    total_tokens = stats["totalOutputTokens"]
    if not aligned:
        energy["valid"] = False
        energy["errors"].append("incomplete token usage or idle-drain envelope")
    status = ("invalid" if errors else "pass" if capacity_pass else "rejected" if not service_pass or
              any(q["status"] == "ACCUMULATING" for q in queues.values()) else "inconclusive")
    return {"status": status, "errors": errors, "requests": sorted(records, key=lambda r: r["requestID"]),
            "samples": samples, "windows": windows, "queues": queues, "stats": stats,
            "servicePass": service_pass, "capacityPass": capacity_pass, "energy": energy,
            "joulesPerOutputToken": energy["totalJ"] / total_tokens if aligned and total_tokens else None,
            "outputTokenLengths": {"min": min((r["outputTokens"] for r in records if r["success"]), default=None),
                                   "max": max((r["outputTokens"] for r in records if r["success"]), default=None)}}


def source_hashes():
    files = sorted(Path(__file__).parent.glob("*.py"))
    files += [Path(__file__).resolve().parents[2] / name
              for name in ("energyops-loadgen.py", "energyops-benchmark.py")]
    return {str(f.relative_to(Path(__file__).resolve().parents[2])):
            hashlib.sha256(f.read_bytes()).hexdigest() for f in files}


def write_json(path, value):
    with Path(path).open("xb") as stream:
        os.chmod(path, 0o600)
        stream.write(workload.json_bytes(value))


async def execute(config, records, manifest, output, enabled=False, progress=None):
    require(enabled, "run requires --execute; plan is offline")
    if "capacitySearch" in config:
        from . import capacity
        return await capacity.execute(config, records, manifest, output, enabled, progress)
    planned = plan(config, records, manifest)
    output = Path(output)
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    write_json(output / "plan.json", planned)
    write_json(output / "sources.json", source_hashes())
    results, aborted = [], False
    try:
        for cell in planned["cells"]:
            if aborted:
                result = {"status": "not-run", "errors": ["earlier preparation or safety failure"]}
            else:
                layout = next(l for l in config["layouts"] if l["name"] == cell["layout"])
                try:
                    await prepare(config, layout, records)
                    trace = trace_for(config, records, cell["qpsIndex"], cell["repeat"])
                    require(workload.digest(trace) == cell["traceSHA256"], "trace seal mismatch")
                    write_json(output / (cell["id"] + "-trace.json"), trace)
                    result = await run_cell(config, layout, trace)
                except (OSError, ValueError, RuntimeError, KeyError, TypeError) as exc:
                    result = {"status": "invalid", "errors": [str(exc)]}
                aborted = result["status"] == "invalid"
            result = dict(cell, **result)
            write_json(output / (cell["id"] + ".json"), result)
            results.append(result)
        profile = profile_for(planned, results)
        write_json(output / "profile.json", profile)
        sums = {f.name: hashlib.sha256(f.read_bytes()).hexdigest() for f in output.iterdir() if f.is_file()}
        write_json(output / "checksums.json", sums)
        return profile
    except BaseException:
        write_json(output / "interrupted.json", {"status": "interrupted", "at": dt.datetime.now(dt.timezone.utc).isoformat()})
        raise


def profile_for(planned, results):
    config = planned["config"]
    expected = {c["id"]: c for c in planned["cells"]}
    require(len(results) == len(expected) and {r["id"] for r in results} == set(expected),
            "missing or duplicate experiment cells")
    for result in results:
        require(all(result.get(k) == v for k, v in expected[result["id"]].items()), "cell identity differs from plan")
        require(result["status"] in ("pass", "rejected", "inconclusive", "invalid", "not-run"), "unknown cell status")
    summaries = []
    for layout in config["layouts"]:
        cells, lower, upper, prefix = [], None, None, True
        for qps in config["qps"]:
            repeats = [r for r in results if r["layout"] == layout["name"] and r["qps"] == qps]
            passed = len(repeats) == config["protocol"]["repeats"] and all(r["status"] == "pass" for r in repeats)
            if prefix and passed:
                lower = qps
            else:
                prefix = False
                if upper is None and all(r["status"] == "rejected" for r in repeats):
                    upper = qps
            usable = len(repeats) == config["protocol"]["repeats"] and all(
                r.get("energy", {}).get("valid") and r.get("servicePass") for r in repeats)
            total_j = sum(r["energy"]["totalJ"] for r in repeats) if usable else None
            total_tokens = sum(r["stats"]["totalOutputTokens"] for r in repeats) if usable else None
            cells.append({"qps": qps, "status": "pass" if passed else "unconfirmed",
                          "repeatStatuses": [r["status"] for r in repeats], "energyProfileValid": usable,
                          "energyJ": total_j, "outputTokens": total_tokens,
                          "joulesPerOutputToken": total_j / total_tokens if usable and total_tokens else None,
                          "tokensPerJoule": total_tokens / total_j if usable and total_j else None})
        summaries.append({"layout": layout, "capacity": {
            "highestContiguousConfirmedQPS": lower, "firstConfirmedRejectedQPS": upper,
            "holesOrInconclusiveCells": any(c["status"] != "pass" and
                                          not all(s == "rejected" for s in c["repeatStatuses"]) for c in cells),
            "claim": "finite measured grid and repeated rolling SLO/queue evidence, not a universal load limit"},
            "cells": cells})
    profile = {"version": "energyops-benchmark-profile-v1", "planDigest": planned["digest"],
               "workloadDigest": planned["workloadDigest"], "model": config["model"],
               "task": config["workload"]["task"], "request": config["workload"],
               "protocol": config["protocol"], "slo": config["slo"], "layouts": summaries,
               "eligibleForAutomaticScaling": False, "deploymentWrites": False,
               "limitations": [
                   "Endpoint identities and GPU accounting are declared, not independently UID-bound.",
                   "Energy includes idle drain and all configured GPUs, not per-request energy attribution.",
                   "Output length is observed under a token cap; TPOT is a whole-response estimate.",
                   "Nonempty/substring checks do not assess semantic correctness.",
                   "This catalog is not a controller profile; export one from a capacity search."]}
    profile["digest"] = workload.digest(profile)
    return profile


def analyze(directory):
    directory = Path(directory)
    sums = json.loads((directory / "checksums.json").read_bytes())
    require(isinstance(sums, dict) and "plan.json" in sums and "sources.json" in sums, "missing evidence checksums")
    for name, expected in sums.items():
        require(Path(name).name == name, "invalid evidence path")
        require(hashlib.sha256((directory / name).read_bytes()).hexdigest() == expected,
                "evidence checksum mismatch: " + name)
    planned = json.loads((directory / "plan.json").read_bytes())
    seal = planned.pop("digest")
    require(workload.digest(planned) == seal, "plan digest mismatch")
    planned["digest"] = seal
    recorded_sources = json.loads((directory / "sources.json").read_bytes())
    require(recorded_sources == source_hashes(), "analysis implementation differs from recorded experiment sources")
    if planned["version"] == "energyops-capacity-plan-v1":
        from . import capacity
        return capacity.analyze(directory, planned, sums)
    results = []
    for cell in planned["cells"]:
        name = cell["id"] + ".json"
        require(name in sums, "unsealed cell")
        result = json.loads((directory / name).read_bytes())
        if result["status"] not in ("not-run", "invalid") or "requests" in result:
            trace_name = cell["id"] + "-trace.json"
            require(trace_name in sums, "unsealed trace")
            trace = json.loads((directory / trace_name).read_bytes())
            require(workload.digest(trace) == cell["traceSHA256"], "trace digest mismatch")
            if "requests" in result:
                layout = next(l for l in planned["config"]["layouts"] if l["name"] == cell["layout"])
                computed = assess(planned["config"], layout, trace, result["requests"],
                                  result["samples"], result["errors"])
                require(all(result.get(k) == value for k, value in computed.items()),
                        "saved cell summary contradicts raw request/telemetry evidence")
        results.append(result)
    return profile_for(planned, results)
