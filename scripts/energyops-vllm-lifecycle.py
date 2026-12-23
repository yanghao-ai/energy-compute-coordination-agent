#!/usr/bin/env python3
"""Pinned-vLLM admission fence and durable, acknowledged preStop counters."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import asyncio
import datetime as dt
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import time
import urllib.request
import uuid


VERSION = "energyops-vllm-exit-v1"


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def atomic_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    name = None
    try:
        with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as handle:
            name = handle.name
            json.dump(value, handle, sort_keys=True, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(name, path)
        name = None
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    finally:
        if name is not None:
            os.unlink(name)


def read_json(path):
    return json.loads(Path(path).read_bytes())


def counters(text):
    values = {}
    for key, name in (("running", "num_requests_running"), ("waiting", "num_requests_waiting"),
                      ("tokens", "generation_tokens_total")):
        prefix = "vllm:" + name
        readings = [float(line.split()[1]) for line in text.splitlines()
                    if line.startswith((prefix + "{", prefix + " "))]
        if not readings or any(not math.isfinite(v) or v < 0 for v in readings):
            raise RuntimeError("missing/invalid server counter: " + name)
        values[key] = sum(readings)
    return values


class Admission:
    def __init__(self, app, owner, pod_uid, script_sha256):
        self.app, self.owner = app, owner
        self.identity = {"version": VERSION, "podUID": pod_uid, "bootID": uuid.uuid4().hex,
                         "pid": os.getpid(), "scriptSHA256": script_sha256}
        self.active = 0
        self.draining = False
        self.frozen = False
        self.lock = asyncio.Lock()

    def state(self):
        return {**self.identity, "admissionClosed": self.draining,
                "enginePaused": self.frozen, "inflight": self.active}

    async def reply(self, send, status, value):
        body = json.dumps(value, allow_nan=False).encode()
        await send({"type": "http.response.start", "status": status,
                    "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": body})

    async def freeze(self):
        async with self.lock:
            self.draining = True
            engine = self.owner.state.engine_client
            if not self.frozen:
                await engine.pause_generation(mode="wait", clear_cache=False)
                while self.active:
                    await asyncio.sleep(0.01)
                await engine.do_log_stats()
                if not await engine.is_paused():
                    raise RuntimeError("engine did not acknowledge the generation fence")
                self.frozen = True
            if not await engine.is_paused() or self.active:
                raise RuntimeError("generation fence was lost")
            return self.state()

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        path, method = scope["path"], scope["method"]
        if path == "/_energyops/state" and method == "GET":
            return await self.reply(send, 200, self.state())
        if path == "/_energyops/freeze":
            if method != "POST" or not scope.get("client") or scope["client"][0] not in (
                    "127.0.0.1", "::1"):
                return await self.reply(send, 403, {"error": "local preStop only"})
            try:
                return await self.reply(send, 200, await self.freeze())
            except Exception as exc:
                return await self.reply(send, 503, {"error": str(exc)})
        if path == "/_energyops/ready":
            if self.draining:
                return await self.reply(send, 503, {"error": "draining"})
            scope = {**scope, "path": "/health", "raw_path": b"/health"}
            return await self.app(scope, receive, send)
        if method == "GET" and path in ("/metrics", "/metrics/", "/health"):
            return await self.app(scope, receive, send)
        if self.draining:
            return await self.reply(send, 503, {"error": "Pod admission is permanently closed"})
        self.active += 1
        try:
            return await self.app(scope, receive, send)
        finally:
            self.active -= 1


def serve(args):
    if importlib.metadata.version("vllm") not in ("0.19.0", "0.33.0"):
        raise RuntimeError("unverified vLLM lifecycle API; expected 0.19.0 or 0.33.0")
    from vllm.entrypoints.openai import api_server
    from vllm.entrypoints.cli.main import main
    build = api_server.build_app
    script_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()

    def build_app(*positional, **keywords):
        app = build(*positional, **keywords)
        app.middleware_stack = Admission(
            app.middleware_stack or app.build_middleware_stack(), owner=app,
            pod_uid=os.environ["ENERGYOPS_POD_UID"], script_sha256=script_sha256)
        return app

    api_server.build_app = build_app
    if hasattr(api_server, "build_and_serve"):
        entry_mod = sys.modules.get(api_server.build_and_serve.__module__)
        if entry_mod is not None and hasattr(entry_mod, "build_app"):
            entry_mod.build_app = build_app
    sys.argv = ["vllm", "serve", *args]
    main()


def prestop():
    root = Path(os.environ["ENERGYOPS_EXIT_DIRECTORY"])
    pod_uid = os.environ["ENERGYOPS_POD_UID"]
    target_uid = os.environ["ENERGYOPS_TARGET_UID"]
    timeout = float(os.environ["ENERGYOPS_EXIT_TIMEOUT_SECONDS"])
    if not math.isfinite(timeout) or timeout <= 0:
        raise RuntimeError("invalid exit timeout")
    end = time.monotonic() + timeout
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def http(path, post=False, raw=False):
        remaining = end - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("exit protocol timed out")
        request = urllib.request.Request("http://127.0.0.1:8000" + path,
                                         data=b"" if post else None)
        with opener.open(request, timeout=remaining) as response:
            body = response.read().decode()
        return body if raw else json.loads(body)

    def wait_file(path, matches):
        while time.monotonic() < end:
            try:
                value = read_json(path)
                if matches(value):
                    return value
            except FileNotFoundError:
                pass
            time.sleep(0.1)
        raise TimeoutError("exit acknowledgement missing: " + str(path))

    identity = http("/_energyops/state")
    script_sha256 = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
    if (identity["version"] != VERSION or identity["podUID"] != pod_uid or
            identity["scriptSHA256"] != script_sha256):
        raise RuntimeError("exit helper/server identity differs")
    active_path = root / "active.json"
    if active_path.exists():
        control = read_json(active_path)
        if control["targetUID"] != target_uid or control["scriptSHA256"] != script_sha256:
            raise RuntimeError("active run is bound to another target or lifecycle")
        binding = {k: control[k] for k in ("runID", "nonce")}
    else:
        # Maintenance without a load owner still persists a self-contained final counter.
        binding = {"runID": "", "nonce": ""}
    binding.update(podUID=pod_uid, bootID=identity["bootID"], targetUID=target_uid)
    folder = root / pod_uid / identity["bootID"]
    request = {**binding, "requestedAt": utc()}
    atomic_json(folder / "request.json", request)
    ack = None
    if binding["runID"]:
        ack = wait_file(folder / "routing-ack.json", lambda v: all(
            v.get(k) == value for k, value in binding.items()) and
            v.get("requestedAt") == request["requestedAt"] and
            v.get("routingFenced") is True and v.get("inflight") == 0)
    frozen = http("/_energyops/freeze", post=True)
    if (any(frozen.get(k) != identity[k] for k in ("podUID", "bootID", "scriptSHA256")) or
            not frozen.get("admissionClosed") or not frozen.get("enginePaused") or
            frozen.get("inflight") != 0):
        raise RuntimeError("server did not prove complete drain and generation fence")
    began = utc()
    first = counters(http("/metrics", raw=True))
    time.sleep(0.1)
    last = counters(http("/metrics", raw=True))
    if first != last or last["running"] or last["waiting"]:
        raise RuntimeError("final counters are not quiescent")
    snapshot = {**binding, "version": VERSION, "scriptSHA256": script_sha256,
                "pid": identity["pid"], "startedAt": began, "at": utc(), **last,
                "admissionClosed": True, "enginePaused": True, "inflight": 0,
                "routingAck": ack, "tokenSource": "vllm:generation_tokens_total"}
    atomic_json(folder / "final.json", snapshot)
    if binding["runID"]:
        wait_file(folder / "receipt.json", lambda v: all(
            v.get(k) == value for k, value in binding.items()) and
            v.get("snapshotSHA256") == digest(snapshot) and v.get("ledgerPersisted") is True)
    print(json.dumps({"phase": "exit-counter-persisted", "podUID": pod_uid,
                      "bootID": identity["bootID"], "tokens": last["tokens"],
                      "snapshotSHA256": digest(snapshot), "ledgerAcknowledged": bool(ack)}), flush=True)


if __name__ == "__main__":
    if sys.argv[1:2] == ["serve"]:
        serve(sys.argv[2:])
    elif sys.argv[1:] == ["prestop"]:
        prestop()
    else:
        raise SystemExit("expected serve MODEL [ARGS...] or prestop")
