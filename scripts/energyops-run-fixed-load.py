#!/usr/bin/env python3
"""Parameter-only launcher for the project's deterministic fixed-load-live CLI."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import datetime as dt
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import sys
import subprocess
import signal
import uuid

import energyops_runtime


GRANT_SECONDS = 1800
ROOT = Path(__file__).resolve().parents[1]


def exclusive_json(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as handle:
        handle.write(json.dumps(value, indent=2, allow_nan=False) + "\n")
        handle.flush()
        os.fsync(handle.fileno())


def run_live(command, result_path, progress_path):
    with result_path.open("x") as result, progress_path.open("x") as progress:
        previous = signal.signal(
            signal.SIGTERM, lambda *_: (_ for _ in ()).throw(KeyboardInterrupt()))
        try:
            with subprocess.Popen(command, cwd=ROOT, stdout=result, stderr=subprocess.PIPE,
                                  text=True) as child:
                try:
                    for line in child.stderr:
                        progress.write(line)
                        progress.flush()
                        try:
                            event = json.loads(line)
                        except ValueError:
                            print(line, file=sys.stderr, end="", flush=True)
                            continue
                        if isinstance(event, dict) and event.get("phase"):
                            detail = event.get("detail") or {}
                            fields = {k: detail[k] for k in (
                                "replicas", "observedReplicas", "qps", "outcome",
                                "targetReplicas", "cleanupComplete", "readyReplicas",
                                "availableReplicas", "stage", "reason", "discarded", "deadline",
                                "sampleSpanSeconds", "maxReadSkewSeconds") if k in detail}
                            print(json.dumps({"at": event.get("at"), "phase": event["phase"],
                                              "detail": fields}), file=sys.stderr, flush=True)
                    return child.wait()
                except KeyboardInterrupt:
                    child.send_signal(signal.SIGTERM)
                    child.wait()
                    raise
        finally:
            signal.signal(signal.SIGTERM, previous)


def comparison_report():
    spec = importlib.util.spec_from_file_location(
        "fixed_load_comparison", ROOT / "scripts/lib/energyops_fixed_load_comparison.py")
    report = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(report)
    return report


def replace_json(path, value):
    staging = path.with_name(path.name + ".staging-" + uuid.uuid4().hex)
    try:
        exclusive_json(staging, value)
        os.replace(staging, path)
    finally:
        staging.unlink(missing_ok=True)


def round_summaries(directory):
    index = json.loads((directory / "attempts.json").read_bytes()) if (directory / "attempts.json").exists() else {}
    paths = []
    for group in ("P", "F", "K", "G", "V", "W"):
        entries = index.get(group, [])
        path = directory / (entries[-1]["path"] if entries else group) / "summary.json"
        if path.is_file():
            paths.append(path)
    return paths


def update_comparison(report, directory):
    value, error, status = None, None, "pending"
    paths = round_summaries(directory)
    groups = {json.loads(p.read_bytes()).get("group") for p in paths}
    if "P" in groups and groups & {"F", "K", "G"}:
        try:
            value, error = report.fixed_load_comparison_result(paths)
            status = ("unavailable" if value is None else
                      "qualified" if value["measurementGatesPass"] and value["requestGatesPass"]
                      else "unqualified")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            status, error = "unavailable", str(exc)
    replace_json(directory / "comparison.json", value)
    replace_json(directory / "comparison-status.json", {
        "status": status, "error": error,
        "comparisonSHA256": energyops_runtime.digest(directory / "comparison.json"),
        "summarySHA256": {str(p.relative_to(directory)): energyops_runtime.digest(p) for p in paths}})
    if error:
        print("Comparison unavailable; group execution is unchanged: " + error, file=sys.stderr)
    return value


def refresh_presentation(directory, single=False):
    try:
        exported = subprocess.run(
            [sys.executable, str(ROOT / "scripts/energyops-export-fixed-load.py"),
             "--summary" if single else "--round",
             str(directory / "summary.json") if single else str(directory)],
            cwd=ROOT, check=True, timeout=60, capture_output=True, text=True)
        if exported.stdout:
            print(exported.stdout, end="", flush=True)
        status = {"status": "exported", "error": None}
    except Exception as exc:
        error = str(exc)
        if isinstance(exc, subprocess.CalledProcessError) and exc.stderr:
            error += ": " + exc.stderr[-4000:]
        status = {"status": "failed", "error": error}
        print("Optional presentation export failed; experiment execution continues: " + error,
              file=sys.stderr)
    try:
        replace_json(directory / "presentation-status.json", status)
    except OSError as exc:
        print("Could not save presentation status: " + str(exc), file=sys.stderr)
    return status


def fixed_load_groups(args, parser, binary, config):
    round_id = "pfk-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    directory = (args.round or args.output or Path.home() /
                 ".local/state/energyops/fixed-load-rounds" / round_id).expanduser().absolute()
    directory.parent.mkdir(parents=True, exist_ok=True)
    lock = os.open(str(directory) + ".lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    with os.fdopen(lock, "w") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("another command owns this round")
        if not args.round:
            args.output = directory
        return _fixed_load_groups(args, parser, binary, config)


def _fixed_load_groups(args, parser, binary, config):
    report = comparison_report()
    round_id = "pfk-" + dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    directory = (args.round or args.output or Path.home() /
                 ".local/state/energyops/fixed-load-rounds" / round_id).expanduser().absolute()
    existing = json.loads((directory / "round.json").read_bytes()) if directory.exists() else None
    if existing and existing.get("sourcePolicy") not in (None, "fixed-load-execution-sources-v1"):
        parser.error("unsupported sealed execution source policy")
    sources = energyops_runtime.source_hashes(
        ROOT, binary, legacy=bool(existing and not existing.get("sourcePolicy")))
    runtime = ROOT / "runtime.json"
    runtime_ref = ({"id": str(runtime), "sha256": energyops_runtime.digest(runtime)}
                   if runtime.is_file() else None)
    if runtime.is_file():
        energyops_runtime.verify(ROOT)
    if existing and existing.get("runtime") != runtime_ref:
        parser.error("sealed execution runtime changed")
    config["request"].update(initialReplicas=args.replicas, qps=args.qps,
                             runID="", traceID="", observation={})
    config.pop("group", None)
    config.pop("comparisonID", None)
    config.pop("validUntil", None)
    if directory.exists():
        if args.group in ("all", "all-gpu") or not args.round:
            parser.error("round already exists; use --round with one unexecuted group")
        sealed = json.loads((directory / "round.json").read_bytes())
        if (sealed["version"] not in ("fixed-load-pfk-round-v1", "fixed-load-round-v2") or sealed["config"] != config or
                sealed["sourceSHA256"] != sources):
            parser.error("round inputs or source revision changed; refusing a mixed comparison")
        if args.group not in sealed.get("expectedGroups", ["P", "F", "K"]):
            parser.error("group is outside the sealed group set of this round; start a new round")
        round_id = sealed["comparisonID"]
    else:
        directory.mkdir(parents=True, mode=0o700)
        exclusive_json(directory / "round.json", {
            "version": ("fixed-load-round-v2" if args.group in ("G", "V", "W", "all-gpu") else
                        "fixed-load-pfk-round-v1"), "comparisonID": round_id,
            **({"expectedGroups": [args.group] if args.group in ("G", "V", "W") else ["P", "F", "K", "G"]}
               if args.group in ("G", "V", "W", "all-gpu") else {}),
            "config": config, "sourceSHA256": sources,
            "sourcePolicy": "fixed-load-execution-sources-v1",
            **({"runtime": runtime_ref} if runtime_ref else {})})
    groups = (("P", "F", "K") if args.group == "all" else
              ("P", "F", "K", "G") if args.group == "all-gpu" else (args.group,))
    attempts_path = directory / "attempts.json"
    attempts = json.loads(attempts_path.read_bytes()) if attempts_path.exists() else {}
    retry = getattr(args, "retry_failed", False)
    if retry and (not args.round or not args.execute or args.group in ("all", "all-gpu")):
        parser.error("--retry-failed requires --round, one group and --execute")
    outputs = {}
    for group in groups:
        previous = attempts.get(group, [])
        old_output = directory / (previous[-1]["path"] if previous else group)
        old_input = old_output.with_name(old_output.name + ".input.json")
        if old_output.exists() or old_input.exists():
            old_summary = old_output / "summary.json"
            failed = (previous and previous[-1]["status"] in ("failed", "interrupted")) or (
                old_summary.exists() and json.loads(old_summary.read_bytes()).get("error"))
            if not retry or not failed:
                parser.error("group already attempted; only an explicit --retry-failed may retry a failed attempt")
            if not previous:
                attempts[group] = [{"path": group, "status": "failed"}]
            outputs[group] = directory / "attempts" / group / ("attempt-" + uuid.uuid4().hex)
        elif retry:
            parser.error("--retry-failed requires an existing failed attempt")
        else:
            outputs[group] = directory / group

    def input_for(group, path):
        value = json.loads(json.dumps(config))
        if group == "W":
            value.pop("nativeGPU", None)
            value.pop("nativeKV", None)
        else:
            value.pop("nativePower", None)
        value.update(group=group, comparisonID=round_id, validUntil=(
            dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=args.grant_seconds)).isoformat())
        value["request"]["runID"] = round_id + "-" + group + "-" + uuid.uuid4().hex[:8]
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        exclusive_json(path, value)
        return path

    plan_directory = directory / "plans" / uuid.uuid4().hex
    for group in groups:
        path = input_for(group, plan_directory / (group + ".input.json"))
        command = [str(binary), "fixed-load-live", "-input", str(path)]
        result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True)
        exclusive_json(plan_directory / (group + ".validation.json"), {
            "returncode": result.returncode, "stdout": result.stdout, "stderr": result.stderr})
        if result.returncode:
            parser.exit(result.returncode, result.stderr)
    if not args.execute:
        print(json.dumps({"mode": "validation-only", "realAccess": False,
                          "round": str(directory), "groups": groups}))
        return 0
    if "G" in groups or "V" in groups or "W" in groups:
        if "W" in groups:
            from energyops_power_metrics import precheck
        elif "V" in groups:
            from energyops_kv_metrics import precheck
        else:
            from energyops_gpu_metrics import precheck
        signal_group = "W" if "W" in groups else "V" if "V" in groups else "G"
        gpu_output = plan_directory / (signal_group + ".metrics")
        gpu_output.mkdir(mode=0o700)
        try:
            evidence = precheck(json.loads((plan_directory / (signal_group + ".input.json")).read_bytes()), gpu_output)
            replace_json(gpu_output / "result.json", {"status": "passed", **evidence})
        except Exception as exc:
            replace_json(gpu_output / "result.json", {"status": "failed", "error": str(exc)})
            parser.exit(2, signal_group + " metric precheck failed before any group ran: " + str(exc) + "\n")
    for group in groups:
        if sources != energyops_runtime.source_hashes(
                ROOT, binary, legacy=bool(existing and not existing.get("sourcePolicy"))):
            parser.exit(1, "source changed during the round; remaining arms were not executed\n")
        if runtime_ref:
            if energyops_runtime.digest(runtime) != runtime_ref["sha256"]:
                parser.exit(1, "execution runtime manifest changed; remaining arms were not executed\n")
            energyops_runtime.verify(ROOT)
        output = outputs[group]
        path = input_for(group, output.with_name(output.name + ".input.json"))
        entry = {"path": str(output.relative_to(directory)), "status": "running"}
        attempts.setdefault(group, []).append(entry)

        def persist_attempts():
            staging = directory / ("attempts.staging-" + uuid.uuid4().hex)
            exclusive_json(staging, attempts)
            os.replace(staging, attempts_path)

        persist_attempts()
        print("Starting group {}: initial={} QPS={} round={}".format(
            group, args.replicas, args.qps, directory), file=sys.stderr, flush=True)
        try:
            returncode = run_live(
                [str(binary), "fixed-load-live", "-input", str(path),
                 "-output", str(output), "-execute"],
                output.with_name(output.name + ".cli-result.json"),
                output.with_name(output.name + ".progress.jsonl"))
        except KeyboardInterrupt:
            entry["status"] = "interrupted"
            persist_attempts()
            parser.exit(130, "cancelled; waited for the project coordinator's cleanup\n")
        entry["status"] = "failed" if returncode else "succeeded"
        persist_attempts()
        summary_path = output / "summary.json"
        if summary_path.exists():
            summary = json.loads(summary_path.read_bytes())
            print(report.format_fixed_load_row(summary), flush=True)
            update_comparison(report, directory)
            refresh_presentation(directory)
        if returncode:
            parser.exit(returncode, "group {} failed; all evidence retained at {}\n".format(
                group, directory))
    value = update_comparison(report, directory)
    if value is not None:
        print(report.format_fixed_load_comparison(value), flush=True)
        if not value["measurementGatesPass"] or not value["requestGatesPass"]:
            print("Group execution succeeded; comparison is unqualified. "
                  "See comparison.json; this is not a group execution failure.", file=sys.stderr)
        return 0
    print("Evidence saved: " + str(directory), flush=True)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True,
                        help="Bound live configuration written by energyops-project.py bind")
    parser.add_argument("--replicas", type=int, help="Startup replicas; defaults to the configuration")
    parser.add_argument("--qps", type=float, help="Total offered QPS; defaults to the configuration")
    parser.add_argument("--binary", type=Path, default=ROOT / "bin/energyops")
    parser.add_argument("--output", type=Path, help="New evidence directory; existing paths are rejected")
    parser.add_argument("--grant-seconds", type=int, default=GRANT_SECONDS,
                        help="How long this invocation may act on the cluster")
    parser.add_argument("--execute", action="store_true", help="Authorize this invocation's real load and Scale")
    parser.add_argument("--group", choices=("P", "F", "K", "G", "V", "W", "all", "all-gpu"),
                        help="Sealed fixed-load groups; omitted preserves the original P command")
    parser.add_argument("--round", type=Path, help="Reuse an unchanged round for a previously unexecuted group")
    parser.add_argument("--retry-failed", action="store_true", help="Explicit new attempt; never overwrites failed evidence or bypasses a retained Lease")
    args = parser.parse_args()
    binary = args.binary.expanduser().absolute()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        parser.error("build the project with Go 1.26 first: go build -o bin/energyops ./cmd/energyops")
    try:
        config = json.loads(args.config.expanduser().read_bytes())
        if config.get("dynamic") is not None:
            parser.error("use energyops-dynamic-load.py for dynamic runs")
        if args.replicas is None:
            args.replicas = config["request"]["initialReplicas"]
        if args.qps is None:
            args.qps = config["request"]["qps"]
        if args.round and args.output:
            parser.error("use either --round or --output")
        if args.round and not args.group:
            parser.error("--round requires an explicit --group")
        if args.retry_failed and not args.group:
            parser.error("--retry-failed requires --group and --round")
        if args.group:
            return fixed_load_groups(args, parser, binary, config)
        now = dt.datetime.now(dt.timezone.utc)
        run_id = "fixed-load-n{}-{}-{}".format(
            args.replicas, now.strftime("%Y%m%dT%H%M%SZ"), uuid.uuid4().hex[:8])
        config["request"].update(initialReplicas=args.replicas, qps=args.qps,
                                 runID=run_id, traceID="", observation={})
        config["validUntil"] = (now + dt.timedelta(seconds=args.grant_seconds)).isoformat()
        raw = json.dumps(config, indent=2, allow_nan=False) + "\n"
        output = (args.output or Path.home() / ".local/state/energyops/fixed-load-runs" / run_id)
        output = output.expanduser().absolute()
        if os.path.lexists(output):
            parser.error("output already exists; choose a new directory")
        input_path = output.with_name(output.name + ".input.json")
        output.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        fd = os.open(input_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        command = [str(binary), "fixed-load-live", "-input", str(input_path)]
        if args.execute:
            command.extend(["-output", str(output), "-execute"])
        print("mode={} input={} output={}".format(
            "execute" if args.execute else "validation-only", input_path, output),
            file=sys.stderr, flush=True)
        os.chdir(ROOT)
        if args.execute:
            try:
                returncode = run_live(command, output.with_name(output.name + ".cli-result.json"),
                                      output.with_name(output.name + ".progress.jsonl"))
            except KeyboardInterrupt:
                parser.exit(130, "cancelled; waited for the project coordinator's cleanup\n")
            summary_path = output / "summary.json"
            if summary_path.is_file():
                report = comparison_report()
                print(report.format_fixed_load_row(json.loads(summary_path.read_bytes())))
                refresh_presentation(output, single=True)
            if returncode:
                print("Run failed; evidence retained at " + str(output), file=sys.stderr)
            return returncode
        os.execv(binary, command)
    except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
        parser.exit(1, energyops_runtime.reason(exc) + "\n")


if __name__ == "__main__":
    sys.exit(main())
