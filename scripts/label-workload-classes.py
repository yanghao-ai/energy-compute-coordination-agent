#!/usr/bin/env python3
"""Create or verify opt-in class sidecars without changing a frozen request trace."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import hashlib
import json
import math
from pathlib import Path
import re

from energyops_runtime import reason

VERSION = "frozen-workload-class-labels-v1"
ALGORITHM = "sha256-seed-request-id-exact-count-v1"


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def read_trace(path, expected):
    raw = Path(path).read_bytes()
    if not re.fullmatch(r"[a-f0-9]{64}", expected) or digest(raw) != expected:
        raise ValueError("frozen trace checksum mismatch")
    rows = [json.loads(line) for line in raw.split(b"\n") if line.strip()]
    seen = set()
    previous = -1
    for row in rows:
        request_id, at = row.get("requestID"), row.get("atSeconds")
        body = row.get("requestBodySHA256")
        if (not isinstance(request_id, str) or not request_id or request_id in seen or
                isinstance(at, bool) or not isinstance(at, (int, float)) or
                not math.isfinite(at) or at < 0 or at < previous or
                not isinstance(body, str) or not re.fullmatch(r"[a-f0-9]{64}", body)):
            raise ValueError("trace requires unique IDs, ordered finite arrivals and body hashes")
        seen.add(request_id)
        previous = at
    if not rows:
        raise ValueError("empty frozen trace")
    return rows


def build(rows, trace_sha256, seed, batch_percent):
    if (type(seed) is not int or type(batch_percent) is not int or
            not 0 <= batch_percent <= 100):
        raise ValueError("integer seed and batch percent in [0,100] required")
    # Rank separately from arrival generation; select an exact, globally frozen count.
    count = len(rows) * batch_percent // 100
    ranked = sorted(rows, key=lambda row: (
        digest(json.dumps([ALGORITHM, seed, row["requestID"]],
                          separators=(",", ":"), ensure_ascii=True).encode()),
        row["requestID"]))
    batch_ids = {row["requestID"] for row in ranked[:count]}
    labels = [{
        "requestID": row["requestID"], "atSeconds": row["atSeconds"],
        "requestBodySHA256": row["requestBodySHA256"],
        "workloadClass": "batch" if row["requestID"] in batch_ids else "live",
    } for row in rows]
    return {
        "version": VERSION, "algorithm": ALGORITHM, "seed": seed,
        "traceSHA256": trace_sha256, "batchPercent": batch_percent,
        "countRounding": "floor(total * batchPercent / 100)",
        "requests": len(rows), "liveRequests": len(rows) - count, "batchRequests": count,
        "usage": "Classification only; no scheduling, priority injection or SLO change.",
        "labels": labels,
    }


def verify(trace, trace_sha256, labels_path):
    rows = read_trace(trace, trace_sha256)
    value = json.loads(Path(labels_path).read_bytes())
    expected = build(rows, trace_sha256, value["seed"], value["batchPercent"])
    if value != expected:
        raise ValueError("label sidecar differs from the frozen assignment or trace")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trace", type=Path, required=True,
                        help="formal-trace-index.jsonl of the run whose arrivals are labelled")
    parser.add_argument("--trace-sha256", required=True, help="SHA-256 of --trace")
    parser.add_argument("--output", type=Path, help="write new labels to this file")
    parser.add_argument("--verify", type=Path, help="check existing labels against the trace instead")
    parser.add_argument("--seed", type=int, default=42, help="seed of the assignment (default: %(default)s)")
    parser.add_argument("--batch-percent", type=int, default=25,
                        help="share of requests labelled batch; the rest is live (default: %(default)s)")
    args = parser.parse_args()
    if bool(args.output) == bool(args.verify):
        parser.error("choose exactly one of --output or --verify")
    try:
        if args.verify:
            value = verify(args.trace, args.trace_sha256, args.verify)
            path = args.verify
        else:
            if args.output.resolve() == args.trace.resolve():
                raise ValueError("sidecar cannot replace the source trace")
            rows = read_trace(args.trace, args.trace_sha256)
            value = build(rows, args.trace_sha256, args.seed, args.batch_percent)
            args.output.parent.mkdir(parents=True, exist_ok=True)
            with args.output.open("x", encoding="utf-8") as stream:
                json.dump(value, stream, indent=2, allow_nan=False)
                stream.write("\n")
            path = args.output
            verify(args.trace, args.trace_sha256, path)
        print(json.dumps({
            "verified": True, "labels": str(path), "labelsSHA256": digest(path.read_bytes()),
            "traceSHA256": args.trace_sha256, "requests": value["requests"],
            "liveRequests": value["liveRequests"], "batchRequests": value["batchRequests"],
            "sourceTraceUnchanged": True, "executionBehaviorChanged": False,
        }))
    except (OSError, ValueError, KeyError, TypeError) as exc:
        parser.exit(1, reason(exc) + "\n")


if __name__ == "__main__":
    main()
