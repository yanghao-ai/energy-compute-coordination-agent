"""Replay sealed formal indexes, including request bodies, without regenerating arrivals."""

import hashlib
import json
import math
from pathlib import Path


def without_text(row):
    """A request as it is stored in the results. The replay takes the text from the frozen dataset."""
    return {k: v for k, v in row.items() if k not in ("prompt", "messages")}


def replay(reference, dataset, duration):
    raw = Path(reference["id"]).read_bytes()
    if hashlib.sha256(raw).hexdigest() != reference["sha256"]:
        raise ValueError("historical formal trace checksum changed")
    sources = {r["sourceID"]: r for r in dataset}
    if len(sources) != len(dataset):
        raise ValueError("duplicate dataset source identity")
    result, digest, previous, ids = [], hashlib.sha256(), -1, set()
    for line in raw.splitlines():
        if not line.strip():
            continue
        index = json.loads(line)
        row = {k: v for k, v in index.items() if k != "requestBodySHA256"}
        at = row["atSeconds"]
        if (type(at) not in (int, float) or not math.isfinite(at) or
                not 0 <= at < duration or at < previous or
                row["requestID"] != "formal-request-%06d" % len(result) or
                row["requestID"] in ids):
            raise ValueError("invalid historical formal arrival/index")
        previous = at
        ids.add(row["requestID"])
        source = sources[row["sourceID"]]
        for key in ("prompt", "messages", "expectedContains"):
            if key in source:
                if key in row and row[key] != source[key]:
                    raise ValueError("formal request content differs from frozen dataset")
                row[key] = source[key]
        if row["inputTokens"] != source["inputTokens"]:
            raise ValueError("formal input tokens differ from frozen dataset")
        body = json.dumps(row, sort_keys=True, ensure_ascii=False).encode()
        if hashlib.sha256(body).hexdigest() != index["requestBodySHA256"]:
            raise ValueError("formal request body identity differs")
        digest.update(body + b"\n")
        result.append(row)
    if not result:
        raise ValueError("empty historical formal trace")
    return result, digest.hexdigest()
