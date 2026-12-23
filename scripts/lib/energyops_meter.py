"""Opt-in Meter evidence transport. No sensor access or inference retry."""

import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import re
import threading
import urllib.request
from urllib.parse import urlsplit


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise RuntimeError("Meter mode refuses HTTP redirects")


def pinned_url(value):
    parsed = urlsplit(value)
    if (parsed.scheme not in ("http", "https") or not parsed.hostname or
            parsed.username or parsed.password or parsed.query or parsed.fragment or
            parsed.path not in ("", "/")):
        raise ValueError("Meter and gateway URLs must be explicit HTTP(S) origins")
    return value.rstrip("/")


def digest(value):
    return isinstance(value, str) and re.fullmatch(r"(sha256:)?[0-9a-f]{64}", value) is not None


class MeterEmitter:
    def __init__(self, config, items, trace_id, origin_at, origin_monotonic,
                 read_token, request_token):
        required = {"meterURL", "gatewayURL", "meterID", "scopeID", "node",
                    "runID", "targetUID", "nonce", "timeoutSeconds"}
        if set(config) != required or any(not config[k] for k in required):
            raise ValueError("Meter config requires only explicit identities, origins and timeout")
        timeout = config["timeoutSeconds"]
        if (isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or
                not math.isfinite(timeout) or not 0 < timeout <= 60):
            raise ValueError("invalid Meter timeout")
        if not read_token or not request_token or read_token == request_token:
            raise ValueError("distinct CPCA_METER_TOKEN and CPCA_METER_REQUEST_TOKEN required")
        if (not digest(trace_id) or origin_at.tzinfo is None or
                not items or len({i["requestID"] for i in items}) != len(items)):
            raise ValueError("invalid frozen Meter plan")
        self.config = dict(config)
        self.url = pinned_url(config["meterURL"])
        self.gateway = pinned_url(config["gatewayURL"])
        self.read_token, self.request_token = read_token, request_token
        self.binding = {k: config[k] for k in ("scopeID", "runID", "targetUID", "nonce")}
        self.trace_id, self.origin = trace_id, origin_monotonic
        self.origin_at = origin_at
        self.lock = threading.Lock()
        self.started, self.finished, self.pending = {}, set(), {}
        self.scheduled = {i["requestID"]: float(i["atSeconds"]) for i in items}
        plan = {**self.binding, "source": "client", "traceID": trace_id,
                "originAt": origin_at.isoformat(),
                "requests": [{"id": i["requestID"], "atSeconds": i["atSeconds"]} for i in items]}
        receipt, _ = self._post("/api/v1/requests/plan", plan, request_token)
        self._receipt(receipt, "request-plan", trace_id)
        self.plan_digest = receipt["digest"]
        self.session = None

    @classmethod
    def from_file(cls, path, items, args, origin_at, origin):
        config = json.loads(Path(path).read_text(encoding="utf-8"))
        if pinned_url(args.vllm_url) != pinned_url(config["gatewayURL"]):
            raise ValueError("--vllm-url must match the pinned Meter gateway")
        if config["runID"] != args.run_id:
            raise ValueError("Meter run differs from replay run")
        return cls(config, items, args.trace_id, origin_at, origin,
                   os.environ.get("CPCA_METER_TOKEN", ""),
                   os.environ.get("CPCA_METER_REQUEST_TOKEN", ""))

    def _post(self, path, payload, token):
        raw = json.dumps(payload, allow_nan=False, separators=(",", ":")).encode()
        if len(raw) > 4 << 20:
            raise ValueError("Meter request exceeds API size limit")
        req = urllib.request.Request(self.url + path, data=raw, method="POST",
                                     headers={"Authorization": "Bearer " + token,
                                              "Content-Type": "application/json"})
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
        with opener.open(req, timeout=self.config["timeoutSeconds"]) as response:
            if response.status != 200:
                raise RuntimeError("Meter did not acknowledge evidence")
            raw = response.read((4 << 20) + 1)
        if len(raw) > 4 << 20:
            raise RuntimeError("Meter response exceeds limit")
        return json.loads(raw), raw

    @staticmethod
    def _receipt(receipt, kind, identity):
        if (not isinstance(receipt, dict) or receipt.get("kind") != kind or
                receipt.get("id") != identity or not digest(receipt.get("digest"))):
            raise RuntimeError("invalid durable Meter receipt")

    def _deliver(self, event):
        key = event["requestID"] + "/" + event["kind"]
        payload = {"scopeID": self.binding["scopeID"], "runID": self.binding["runID"],
                   "traceID": self.trace_id, "events": [event]}
        receipts, _ = self._post("/api/v1/requests/events", payload, self.request_token)
        if not isinstance(receipts, list) or len(receipts) != 1:
            raise RuntimeError("missing durable Meter event receipt")
        self._receipt(receipts[0], "request-event", self.trace_id + "/" + key)
        with self.lock:
            self.pending.pop(key, None)

    def begin(self, request_id, offered, at):
        with self.lock:
            if (request_id not in self.scheduled or request_id in self.started or
                    offered + 1e-6 < self.scheduled[request_id]):
                raise RuntimeError("unknown, duplicate or premature Meter request")
            event = {**self.binding, "source": "client", "traceID": self.trace_id,
                     "kind": "arrival", "requestID": request_id, "at": at,
                     "offeredAtSeconds": offered, "success": False,
                     "ttftMs": None, "tpotMs": None, "outputTokens": 0}
            self.started[request_id] = event
            self.pending[request_id + "/arrival"] = event
        self._deliver(event)

    def complete(self, record):
        request_id = record["requestID"]
        with self.lock:
            if request_id not in self.started or request_id in self.finished:
                raise RuntimeError("Meter result lacks a unique arrival")
            arrival = self.started[request_id]
            success = bool(record["success"] and record["qualityPass"])
            tokens = record["outputTokens"]
            if success and (not isinstance(tokens, int) or isinstance(tokens, bool) or tokens < 1):
                raise RuntimeError("Meter requires streaming output-token usage")
            # Include dispatch/Meter-ack delay in client TTFT, not in token spacing.
            lag = record.get("meterDispatchLagMs", 0)
            event = {**arrival, "kind": "result", "at": record["finishedAt"],
                     "success": success,
                     "ttftMs": record["ttftMs"] + lag if success else None,
                     "tpotMs": record["tpotMs"] if success else None,
                     "outputTokens": tokens if isinstance(tokens, int) and tokens >= 0 else 0}
            self.finished.add(request_id)
            self.pending[request_id + "/result"] = event
            arrival_pending = request_id + "/arrival" in self.pending
        if arrival_pending:
            self._deliver(arrival)
        self._deliver(event)

    def flush(self):
        with self.lock:
            events = sorted(self.pending.values(), key=lambda e: (e["kind"] != "arrival", e["requestID"]))
        for event in events:
            self._deliver(event)

    def quality(self, begin, end, args):
        slo = {"ttftP99MaxMs": args.max_ttft_ms, "tpotP99MaxMs": args.max_tpot_ms,
               "minCompletionRate": args.min_success_rate, "minGoodputRate": args.min_goodput_ratio,
               "maxSendLagMs": args.max_send_lag_ms, "minRequests": 1,
               "windowSeconds": min(1.0, end - begin), "stepSeconds": max(1.0, (end - begin) / 9999)}
        query = {"scopeID": self.binding["scopeID"], "runID": self.binding["runID"],
                 "traceID": self.trace_id, "beginSeconds": begin, "endSeconds": end,
                 "slo": slo, "nowSeconds": 0, "windowSeconds": 0, "mode": ""}
        value, raw = self._post("/api/v1/requests/quality", query, self.read_token)
        # Meter emits compact Go JSON with the envelope digest last. Hash the wire
        # representation to preserve Go float/time spelling without reserialization.
        match = re.search(rb',"digest":"sha256:([0-9a-f]{64})"}\n?$', raw)
        if match is None or hashlib.sha256(raw[:match.start()] + b',"digest":""}').hexdigest() != match[1].decode():
            raise RuntimeError("Meter measurement digest mismatch")
        now = dt.datetime.now(dt.timezone.utc)
        at_raw = re.sub(r"(\.\d{6})\d+", r"\1", value["at"].replace("Z", "+00:00"))
        at = dt.datetime.fromisoformat(at_raw)
        quality = value.get("quality")
        if (value.get("version") != "cpca-meter-request-measurement-v1" or
                value.get("meterID") != self.config["meterID"] or value.get("node") != self.config["node"] or
                not value.get("sessionID") or self.session not in (None, value["sessionID"]) or
                value.get("query") != query or value.get("kind") != "quality" or
                value.get("persisted") is not True or value.get("planDigest") != self.plan_digest or
                not digest(value.get("eventsDigest")) or at.tzinfo is None or
                not 0 <= (now - at).total_seconds() <= 10 or
                not isinstance(quality, dict) or quality.get("source") != "client" or
                quality.get("traceID") != self.trace_id or value.get("load") is not None):
            raise RuntimeError("Meter measurement provenance mismatch")
        self.session = value["sessionID"]
        return value

    @staticmethod
    def stats(measurement):
        q = measurement["quality"]
        return {"requests": q["completed"], "expectedRequests": q["expected"],
                "successRate": q["successRate"], "goodputRatio": q["goodputRate"],
                "p99TtftMs": q["ttftP99Ms"], "p99TpotMs": q["tpotP99Ms"],
                "maxSendLagMs": q["maxSendLagMs"], "pending": q["pending"],
                "clientOutputTokens": q["clientOutputTokens"],
                "requestSloPass": q["pass"] and q["rollingPass"],
                "measurementSource": "meter", "meterMeasurement": measurement}
