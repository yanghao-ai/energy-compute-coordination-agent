"""Append-only continuation of a sealed dynamic P run, without dashboard publication."""

import copy
import datetime as dt
import hashlib
import json
from pathlib import Path
import subprocess
import uuid

import energyops_runtime

VERSION = "energyops-dynamic-baselines-v1"


def load(path):
    return json.loads(Path(path).read_bytes())


def reference(path):
    path = Path(path).resolve()
    return {"id": str(path), "sha256": energyops_runtime.digest(path)}


def verify_reference(ref):
    path = Path(ref["id"])
    if not path.is_file() or energyops_runtime.digest(path) != ref["sha256"]:
        raise ValueError("sealed dynamic evidence changed: " + str(path))
    return path


def common_contract(config):
    value = copy.deepcopy(config)
    for key in ("group", "validUntil", "formalTrace", "nativeKV"):
        value.pop(key, None)
    for key in ("runID", "traceID", "observation"):
        value["request"].pop(key, None)
    return value


def measurement_compatibility(root, config, sources):
    root = Path(root).resolve()
    old_root = Path(config["driver"]).resolve().parents[1]
    revision = sources["sourceRevision"]
    compared = []
    for name, expected in sources["executionSHA256"].items():
        relative = Path(name).relative_to(old_root)
        if relative.parts[0] == "bin":
            continue
        if relative == Path("scripts/lib/energyops_fixed_load_comparison.py"):
            original = subprocess.check_output(
                ["git", "-C", str(root), "show", revision + ":" + str(relative)])
            if hashlib.sha256(original).hexdigest() != expected:
                raise ValueError("P comparison source witness differs")
            continue
        if energyops_runtime.digest(root / relative) != expected:
            raise ValueError("P traffic/measurement sources changed: " + str(relative))
        compared.append(str(relative))
    if "scripts/energyops-fixed-load.py" not in compared:
        raise ValueError("P execution sources lack the measurement driver")
    changed = subprocess.check_output(
        ["git", "-C", str(root), "diff", "--name-only", revision, "--", "*.go"],
        text=True).splitlines()
    for name in changed:
        if name.endswith("_test.go"):
            continue
        if name != "internal/energyops/fixedload_groups.go":
            raise ValueError("Go measurement/control sources changed: " + name)
        original = subprocess.check_output(
            ["git", "-C", str(root), "show", revision + ":" + name], text=True)
        current = (root / name).read_text()

        def without_validation(text):
            before, body = text.split("func (c FixedLoadLiveConfig) validateGroup() error {", 1)
            _, after = body.split("func (r *fixedLoadLiveRun) nativeControl(", 1)
            return before, after

        if without_validation(original) != without_validation(current):
            raise ValueError("Go change is not limited to replay admission")
    return {"pass": True, "referenceRevision": revision, "unchangedPythonFiles": compared,
            "goChange": "replay admission only; measurement and control unchanged",
            "binaryIdentityRequired": False}


def seal(root, binary, reference_run, kv_config):
    root, run = Path(root).resolve(), Path(reference_run).resolve()
    cfg, summary = load(run / "input.json"), load(run / "summary.json")
    sources_path = run.with_name(run.name + ".sources.json")
    if (cfg.get("group") != "P" or summary.get("group") != "P" or not cfg.get("dynamic") or
            not all(summary.get(k) is True for k in
                    ("chainPass", "sloPass", "energyValid", "cleanupComplete"))):
        raise ValueError("reference must be a completed, measured dynamic P run")
    policy = load(kv_config)["nativeKV"]
    if (not 0 < policy["threshold"] <= 1 or policy["sourceContract"] != "prometheus-kv-cache-v1" or
            policy["serverAddress"] != cfg["nativeKeda"]["serverAddress"] or
            policy["metricName"] != "vllm:kv_cache_usage_perc" or
            policy["windowSeconds"] != 30 or policy["scrapeSeconds"] != 5):
        raise ValueError("V requires a KV-cache fraction threshold, P's Prometheus and 30s/5s windows")
    evidence = sorted(p for p in run.rglob("*") if p.is_file())
    if any(p.is_symlink() for p in run.rglob("*")):
        raise ValueError("reference evidence must not contain symlinks")
    value = {
        "version": VERSION, "comparisonID": cfg["comparisonID"], "root": str(root),
        "binary": str(Path(binary).resolve()), "groups": ["P", "F", "K", "V"],
        "referenceSummary": reference(run / "summary.json"),
        "referenceInput": reference(run / "input.json"),
        "referenceSources": reference(sources_path),
        "formalTrace": reference(run / "formal-trace-index.jsonl"),
        "referenceEvidence": [reference(p) for p in evidence],
        "nativeKVConfig": reference(kv_config), "nativeKV": policy,
        "measurementCompatibility": measurement_compatibility(root, cfg, load(sources_path)),
        "sourceRevision": subprocess.check_output(
            ["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip(),
        "executionSHA256": energyops_runtime.source_hashes(root, Path(binary)),
        "dashboardPublication": "disabled"}
    validate_extension(value)
    return value


def validate_extension(value, paths=None):
    if value.get("version") != VERSION or value.get("groups") != ["P", "F", "K", "V"]:
        raise ValueError("unsupported dynamic baseline contract")
    for key in ("referenceSummary", "referenceInput", "referenceSources", "formalTrace",
                "nativeKVConfig"):
        verify_reference(value[key])
    for ref in value["referenceEvidence"]:
        verify_reference(ref)
    root, binary = Path(value["root"]), Path(value["binary"])
    if value["executionSHA256"] != energyops_runtime.source_hashes(root, binary):
        raise ValueError("dynamic continuation execution sources changed")
    revision = subprocess.check_output(
        ["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()
    if revision != value["sourceRevision"]:
        raise ValueError("dynamic continuation source revision changed")
    base = load(value["referenceInput"]["id"])
    if (measurement_compatibility(root, base, load(value["referenceSources"]["id"])) !=
            value["measurementCompatibility"] or value["measurementCompatibility"]["pass"] is not True):
        raise ValueError("dynamic measurement compatibility changed")
    policy = load(value["nativeKVConfig"]["id"])["nativeKV"]
    if value["nativeKV"] != policy:
        raise ValueError("sealed V policy changed")
    if base["comparisonID"] != value["comparisonID"]:
        raise ValueError("dynamic comparison identity changed")
    seen = set()
    for path in paths or []:
        path = Path(path).resolve()
        summary, cfg = load(path), load(path.parent / "input.json")
        group = summary["group"]
        if group not in value["groups"] or group in seen or cfg["group"] != group:
            raise ValueError("dynamic continuation groups differ")
        seen.add(group)
        if group == "P":
            if reference(path) != value["referenceSummary"]:
                raise ValueError("dynamic P baseline was replaced")
        else:
            if cfg.get("formalTrace") != value["formalTrace"]:
                raise ValueError("baseline does not replay P's exact sealed trace")
            expected_policy = value["nativeKV"] if group == "V" else base.get("nativeKV")
            if cfg.get("nativeKV") != expected_policy:
                raise ValueError("baseline native KV-cache policy differs")
        if common_contract(cfg) != common_contract(base):
            raise ValueError("dynamic common load, target or measurement contract differs")
    if paths is not None and ("P" not in seen or len(seen) < 2):
        raise ValueError("dynamic comparison requires P and a distinct baseline")


def baseline_config(value, group, grant_seconds=1800):
    if group not in ("F", "K", "V") or grant_seconds < 900 or grant_seconds > 3600:
        raise ValueError("invalid dynamic baseline group or grant duration")
    validate_extension(value)
    cfg = load(value["referenceInput"]["id"])
    cfg.update(group=group, formalTrace=copy.deepcopy(value["formalTrace"]), validUntil=(
        dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=grant_seconds)).isoformat())
    cfg["request"].update(runID="dynamic-baseline-" + group + "-" + uuid.uuid4().hex,
                          traceID="", observation={})
    if group == "V":
        cfg["nativeKV"] = copy.deepcopy(value["nativeKV"])
    return cfg
