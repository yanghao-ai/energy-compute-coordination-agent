#!/usr/bin/env python3
"""User-owned project entry point. Plans are offline; execution always needs --execute."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import uuid

from energyops_bench import experiment
import energyops_controller_profile
import energyops_runtime

ROOT = Path(__file__).resolve().parents[1]
# All of them are optional, so a misspelled name would silently leave the default in place.
EXPERIMENT_FIELDS = {"grantSeconds", "bindingSeconds", "seed", "drainSeconds",
                     "preparationTimeoutSeconds", "readyTimeoutSeconds", "warmupTimeoutSeconds"}
# These moved to the command line; an old file may still have them.
IGNORED_FIELDS = {"qps", "initialReplicas", "allowedReplicas"}


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with path.open("x") as stream:
        os.chmod(path, 0o600)
        json.dump(value, stream, indent=2, allow_nan=False)
        stream.write("\n")


def ref(path):
    return {"id": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


class Project:
    def __init__(self, path, binary=None):
        self.path = Path(path).expanduser().resolve()
        self.base = self.path.parent
        self.config = json.loads(self.path.read_bytes())
        c = self.config
        experiment.require(c.get("version") == "energyops-project-v1" and not set(c) -
                           {"version", "benchmark", "workload", "environment", "experiment", "paths"},
                           "expected energyops-project-v1; unknown project fields are refused")
        unknown = set(c.get("experiment", {})) - EXPERIMENT_FIELDS - IGNORED_FIELDS
        experiment.require(not unknown, "unknown experiment fields: " + ", ".join(sorted(unknown)))
        self.benchmark = self.resolve(c["benchmark"])
        self.binary = Path(binary).expanduser().resolve() if binary else ROOT / "bin/energyops"
        self.paths = {key: self.resolve(value) for key, value in {
            "state": "state", "calibration": "runs/calibration", "profile": "profiles/controller.json",
            "live": "live.json", "rounds": "runs/experiments", **c.get("paths", {})}.items()}

    def resolve(self, value):
        return (self.base / Path(value).expanduser()).resolve()

    def command(self, *args):
        subprocess.run([str(x) for x in args], check=True)

    def bench_command(self, *args):
        self.command(sys.executable, ROOT / "scripts/energyops-benchmark.py", *args)

    def normalized_benchmark(self):
        config = json.loads(self.benchmark.read_bytes())
        w = config["workload"]
        manifest = (self.benchmark.parent / w["manifest"]).resolve()
        if self.config.get("workload", {}).get("output"):
            manifest = self.resolve(self.config["workload"]["output"]) / "manifest.json"
        w.update(manifest=str(manifest), manifestSHA256=ref(manifest)["sha256"])
        if "reuseFrom" in config.get("capacitySearch", {}):
            config["capacitySearch"]["reuseFrom"] = str(self.resolve(config["capacitySearch"]["reuseFrom"]))
        env_meter = (self.config.get("environment") or {}).get("meter")
        if env_meter and config.get("energy", {}).get("source") != "cpca-meter":
            config["energy"] = {"source": "cpca-meter", **copy.deepcopy(env_meter)}
        path = self.paths["state"] / ("benchmark-" + uuid.uuid4().hex + ".json")
        save(path, config)
        return path

    def prepare(self):
        w = self.config["workload"]
        policy = json.loads(self.benchmark.read_bytes())["workload"]
        args = []
        for key in ("task", "api", "minInputTokens", "maxInputTokens", "maxTokens", "contextLength"):
            flag = {"minInputTokens": "min-input-tokens", "maxInputTokens": "max-input-tokens",
                    "maxTokens": "max-tokens", "contextLength": "context-length"}.get(key, key)
            args.extend(["--" + flag, policy[key]])
        self.bench_command("prepare", "--source", self.resolve(w["source"]), "--tokenizer",
                           self.resolve(w["tokenizer"]), "--output", self.resolve(w["output"]), *args)

    def plan(self, execute=False):
        path = self.normalized_benchmark()
        command = "run" if execute else "plan"
        args = ["--output", self.paths["calibration"], "--execute"] if execute else []
        self.bench_command(command, "--config", path, *args)

    def profile(self):
        if not self.binary.is_file() or not os.access(self.binary, os.X_OK):
            raise ValueError("build/install bin/energyops first")
        export = self.paths["profile"].with_suffix(".export.json")
        export.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        energyops_controller_profile.export_profile(self.paths["calibration"], export)
        self.command(self.binary, "fixed-load-profile-import", "-input", export,
                     "-sha256", ref(export)["sha256"], "-output", self.paths["profile"])

    def runtime_request(self, args, previous=None):
        ignored = IGNORED_FIELDS & set(self.config.get("experiment", {}))
        if ignored:
            print("warning: project.json experiment fields " + ", ".join(sorted(ignored)) +
                  " are ignored; pass them as run/bind arguments", file=sys.stderr)
        qps = args.qps if args.qps is not None else previous["qps"] if previous else None
        initial = args.replicas if args.replicas is not None else previous["initialReplicas"] if previous else None
        allowed = args.allowed_replicas if args.allowed_replicas is not None else (
            previous["allowedReplicas"] if previous else [initial])
        experiment.require(experiment.finite(qps) and qps > 0 and type(initial) is int and initial > 0,
                           "new experiments require explicit --qps > 0 and --replicas > 0; "
                           "project.json runtime values are not used")
        experiment.require(previous is None or
                           (qps == previous["qps"] and initial == previous["initialReplicas"]),
                           "round runtime inputs are sealed; use a new round to change QPS or replicas")
        experiment.require(allowed and all(type(n) is int and 0 < n <= initial for n in allowed)
                           and len(set(allowed)) == len(allowed) and initial in allowed,
                           "--allowed-replicas must be unique positive counts no greater than "
                           "--replicas and must include the initial count")
        value = {"qps": qps, "initialReplicas": initial, "allowedReplicas": sorted(allowed)}
        experiment.require(previous is None or sorted(allowed) == sorted(previous["allowedReplicas"]),
                           "round runtime inputs are sealed; use a new round to change QPS or replicas")
        if previous:
            value["allowedReplicas"] = list(previous["allowedReplicas"])
        return value

    def live_config(self, runtime):
        p = json.loads(self.paths["profile"].read_bytes())
        identity = p["benchmark"]["identity"]
        e, x = self.config["environment"], self.config.get("experiment", {})
        protocol, slo = identity["protocol"], identity["slo"]
        drain = x.get("drainSeconds", protocol["drainSeconds"])
        experiment.require(type(drain) is int and drain > 0,
                           "experiment.drainSeconds must be a positive integer")
        seconds = lambda n: int(n * 1_000_000_000)
        target = copy.deepcopy(e["target"])
        target["uid"] = target.get("uid") or p["benchmark"]["layouts"][0]["deploymentIdentity"]
        cfg = {
            "version": "energyops-fixed-load-live-v3", "context": e["context"],
            "kubeconfig": str(self.resolve(e["kubeconfig"])), "profile": ref(self.paths["profile"]),
            "manifest": ref(Path(identity["request"]["manifest"])),
            "request": {
                "experimentID": json.loads(self.benchmark.read_bytes())["experimentID"],
                "runID": "binding-validation", "traceID": "", "target": target,
                "profileDigest": p["digest"], "workloadDigest": p["workloadDigest"],
                **runtime,
                "taskSeconds": protocol["measurementSeconds"], "windowSeconds": protocol["measurementSeconds"],
                "drainSeconds": drain, "selectionPolicy": "capacity-min-replicas",
                "maxObservationAge": seconds(10), "actionTimeout": seconds(10), "observation": {}},
            "protocol": {
                "preparationTimeout": seconds(x.get("preparationTimeoutSeconds", 660)),
                "readyTimeout": seconds(x.get("readyTimeoutSeconds", 240)),
                "warmupTimeout": seconds(x.get("warmupTimeoutSeconds", 180)),
                "warmupRequests": max(1, protocol["warmupRequests"]), "warmupConcurrency": 8,
                "steadyWindow": seconds(protocol["measurementSeconds"]), "queueBlocks": 6,
                "maxQueueGrowth": 0, "resultTimeout": seconds(60),
                "measurement": seconds(protocol["measurementSeconds"]), "drain": seconds(drain),
                "sampleInterval": seconds(protocol["sampleSeconds"]), "maxSourceAge": seconds(10),
                "maxReadSkew": seconds(protocol["maxReadSkewSeconds"]),
                "requestTimeout": seconds(protocol["requestTimeoutSeconds"]), "maxInflight": protocol["maxInflight"],
                "maxSendLag": seconds(protocol["maxSendLagMs"] / 1000),
                "maxTemperatureC": protocol["maxTemperatureC"], "repeats": 1},
            "slo": {key: slo[key] for key in ("ttftP99MaxMs", "tpotP99MaxMs", "minCompletionRate",
                                             "minGoodputRate", "minRequests")},
            "executionEnabled": True, "referenceExperiment": True, "maxReplicas": p["residentReplicas"],
            "leaseName": energyops_runtime.lease_name(target["uid"]),
            "leaseSeconds": 15, "service": e["service"], "node": e["node"], "container": e["container"],
            "servedModel": identity["model"]["name"], "runtimeImage": identity["model"]["runtimeImage"],
            "checkpoint": str(self.resolve(e["checkpoint"])), "dcgmURL": e["dcgmURL"],
            "driver": str(ROOT / "scripts/energyops-fixed-load.py"),
            "lifecycleScript": ref(ROOT / "scripts/energyops-vllm-lifecycle.py"),
            "drainDirectory": str(self.resolve(e["drainDirectory"])),
            "exitTimeout": seconds(e["exitTimeoutSeconds"]), "seed": x.get("seed", 42),
            "allowQuestionReuse": identity["request"]["allowReuse"], "conflictRetries": 3,
        }
        cfg["slo"].update(window=seconds(slo["windowSeconds"]), step=seconds(slo["stepSeconds"]))
        experiment.require(isinstance(e.get("meter"), dict) and e["meter"].get("url")
                           and e["meter"].get("meterID") and e["meter"].get("scopeID"),
                           "environment.meter (url, meterID, scopeID) is required (Meter-only mode)")
        cfg["meter"] = copy.deepcopy(e["meter"])
        if e.get("nativeKeda"):
            cfg["nativeKeda"] = e["nativeKeda"]
        if e.get("nativeGPU"):
            cfg["nativeGPU"] = copy.deepcopy(e["nativeGPU"])
        if e.get("nativeKV"):
            cfg["nativeKV"] = copy.deepcopy(e["nativeKV"])
        if e.get("rebindingBaseline"):
            cfg["rebindingBaseline"] = ref(self.resolve(e["rebindingBaseline"]))
        if e.get("profileReusePolicy"):
            cfg["rebindingPolicy"] = e["profileReusePolicy"]
        if "gpuCandidateCount" in e:
            cfg["gpuCandidateCount"] = e["gpuCandidateCount"]
        if e.get("gpuCandidateAuthorization"):
            cfg["gpuCandidateAuthorization"] = e["gpuCandidateAuthorization"]
        if e.get("gpuCandidateConfirmation"):
            cfg["gpuCandidateConfirmation"] = ref(self.resolve(e["gpuCandidateConfirmation"]))
        return cfg

    def preview_gpu_candidates(self, runtime, count):
        experiment.require(count > 0, "candidate GPU count must be positive")
        original = copy.deepcopy(self.config["environment"])
        try:
            self.config["environment"].update(
                profileReusePolicy="same-node-equivalent-gpu-class-v1", gpuCandidateCount=count,
                gpuCandidateAuthorization="equivalent-class-count-v1")
            self.config["environment"].pop("gpuCandidateConfirmation", None)
            cfg = self.live_config(runtime)
            cfg["gpuCandidateAuthorization"] = "equivalent-class-count-v1"
            cfg["request"]["allowedReplicas"] = [n for n in cfg["request"]["allowedReplicas"] if n <= count]
        finally:
            self.config["environment"] = original
        cfg["validUntil"] = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(
            seconds=self.config.get("experiment", {}).get("bindingSeconds", 86400))).isoformat()
        directory = self.paths["state"] / ("gpu-candidates-" + uuid.uuid4().hex)
        candidate, proposal = directory / "input.json", directory / "proposal.json"
        save(candidate, cfg)
        self.command(self.binary, "fixed-load-bind", "-input", candidate, "-output", proposal, "-preview-gpus")
        data = json.loads(proposal.read_bytes())
        print(json.dumps({"candidateCount": data["candidateCount"], "gpuUUIDs": data["gpuUUIDs"],
                          "authorization": cfg["gpuCandidateAuthorization"],
                          "uuidListIsSnapshotNotAllowlist": True,
                          "proposal": str(proposal), "confirmed": False, "realLoad": False,
                          "nextCommand": [sys.executable, str(ROOT / "scripts/energyops-project.py"),
                                          "--project", str(self.path), "--binary", str(self.binary), "gpu-confirm",
                                          "--proposal", str(proposal), "--accept"]}))
        return proposal

    def confirm_gpu_candidates(self, proposal, accept):
        experiment.require(accept, "GPU selection requires explicit --accept after reviewing the proposal")
        proposal = self.resolve(proposal)
        data = json.loads(proposal.read_bytes())
        cfg = json.loads((proposal.parent / "input.json").read_bytes())
        count = data["candidateCount"]
        count_only = cfg.get("gpuCandidateAuthorization") == "equivalent-class-count-v1"
        version = "energyops-gpu-candidate-proposal-v2" if count_only else "energyops-gpu-candidate-proposal-v1"
        experiment.require(data["version"] == version and
                           isinstance(count, int) and not isinstance(count, bool) and count > 0 and
                           len(data["gpuUUIDs"]) == len(set(data["gpuUUIDs"])) and
                           (len(data["gpuUUIDs"]) >= count if count_only else len(data["gpuUUIDs"]) == count) and
                           cfg["gpuCandidateCount"] == count and
                           data["binding"]["profileDigest"] == json.loads(
                               self.paths["profile"].read_bytes())["digest"],
                           "GPU proposal count, source profile or device list differs")
        experiment.require(cfg["context"] == self.config["environment"]["context"] and
                           all(cfg["request"]["target"].get(key) == value for key, value
                               in self.config["environment"]["target"].items() if key != "uid" or value),
                           "GPU proposal belongs to another project target")
        directory = self.paths["state"] / ("gpu-confirmation-" + uuid.uuid4().hex)
        confirmation = directory / "confirmation.json"
        confirmed = {"version": "energyops-gpu-candidate-confirmation-v1",
                     "proposal": ref(proposal), "candidateCount": count, "gpuUUIDs": data["gpuUUIDs"],
                     "confirmed": True, "confirmedAt": dt.datetime.now(dt.timezone.utc).isoformat()}
        if count_only:
            import importlib.util
            spec = importlib.util.spec_from_file_location("fixed_load_gpu_class", ROOT / "scripts/energyops-fixed-load.py")
            driver = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(driver)
            confirmed.update(version="energyops-gpu-candidate-confirmation-v2",
                             authorization=cfg["gpuCandidateAuthorization"],
                             gpuClass=driver.gpu_class_confirmation(data["binding"]["rebinding"]["inspection"]["hardware"]))
        save(confirmation, confirmed)
        cfg["gpuCandidateConfirmation"] = ref(confirmation)
        cfg["validUntil"] = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(
            seconds=self.config.get("experiment", {}).get("bindingSeconds", 86400))).isoformat()
        candidate = directory / "input.json"
        save(candidate, cfg)
        self.command(self.binary, "fixed-load-bind", "-input", candidate,
                     "-output", directory / "binding.json")
        shutil.copyfile(self.path, directory / "project-before.json")
        updated = copy.deepcopy(self.config)
        updated["environment"].update(
            profileReusePolicy="same-node-equivalent-gpu-class-v1", gpuCandidateCount=count,
            gpuCandidateConfirmation=os.path.relpath(confirmation, self.base))
        if count_only:
            updated["environment"]["gpuCandidateAuthorization"] = cfg["gpuCandidateAuthorization"]
        else:
            updated["environment"].pop("gpuCandidateAuthorization", None)
        temporary = self.path.with_name("." + self.path.name + "." + uuid.uuid4().hex + ".tmp")
        try:
            save(temporary, updated)
            os.replace(temporary, self.path)
        finally:
            if temporary.exists():
                temporary.unlink()
        self.config = updated
        print(json.dumps({"confirmed": True, "candidateCount": count, "gpuUUIDs": data["gpuUUIDs"],
                          "confirmation": str(confirmation), "project": str(self.path),
                          "realLoad": False, "scaleWrites": False}))

    def capture_binding_baseline(self, runtime, output):
        experiment.require(not self.config["environment"].get("rebindingBaseline"),
                           "baseline capture requires original strict endpoint binding, not a rebound deployment")
        cfg = self.live_config(runtime)
        cfg["validUntil"] = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(
            seconds=self.config.get("experiment", {}).get("bindingSeconds", 86400))).isoformat()
        candidate = self.paths["state"] / ("baseline-input-" + uuid.uuid4().hex + ".json")
        save(candidate, cfg)
        self.command(self.binary, "fixed-load-bind", "-input", candidate,
                     "-output", self.resolve(output), "-capture-baseline")

    def admit_runtime(self, runtime):
        result = subprocess.run(
            [str(self.binary), "fixed-load-admit", "-profile", str(self.paths["profile"]),
             "-sha256", ref(self.paths["profile"])["sha256"],
             "-qps", str(runtime["qps"]), "-replicas", str(runtime["initialReplicas"])],
            text=True, stdout=subprocess.PIPE)
        if not result.stdout:
            result.check_returncode()
            raise ValueError("startup admission returned no decision")
        admission = json.loads(result.stdout)
        save(self.paths["state"] / ("admission-" + uuid.uuid4().hex + ".json"), admission)
        print(json.dumps({"startupAdmission": admission}, ensure_ascii=False))
        result.check_returncode()
        target = admission["targetReplicas"]
        experiment.require(admission["outcome"] == "admit" and type(target) is int
                           and target >= runtime["initialReplicas"],
                           "startup admission did not authorize a replica count")
        runtime = copy.deepcopy(runtime)
        runtime["initialReplicas"] = target
        allowed = set(runtime["allowedReplicas"]) | {target}
        environment = self.config.get("environment", {})
        if environment.get("gpuCandidateAuthorization") == "equivalent-class-count-v1":
            allowed = {n for n in allowed if n <= environment["gpuCandidateCount"]}
        experiment.require(target in allowed, "startup target lacks qualified load-reference evidence")
        runtime["allowedReplicas"] = sorted(allowed)
        return runtime

    def bind(self, runtime, output=None, group="P"):
        self.command(self.binary, "fixed-load-profile", "-profile", self.paths["profile"],
                     "-sha256", ref(self.paths["profile"])["sha256"])
        cfg = self.live_config(runtime)
        if group != "P":
            cfg.update(group=group, comparisonID="binding-identity-validation")
        if cfg.get("rebindingPolicy") == "same-node-equivalent-gpu-class-v1":
            experiment.require(cfg.get("gpuCandidateCount", 0) > 0 and cfg.get("gpuCandidateConfirmation"),
                               "preview gpu-candidates and gpu-confirm --accept before binding or running")
        x = self.config.get("experiment", {})
        cfg["validUntil"] = (dt.datetime.now(dt.timezone.utc) +
                             dt.timedelta(seconds=x.get("bindingSeconds", 86400))).isoformat()
        directory = self.paths["state"] / ("binding-" + uuid.uuid4().hex)
        candidate, binding = directory / "input.json", directory / "binding.json"
        save(candidate, cfg)
        self.command(self.binary, "fixed-load-bind", "-input", candidate, "-output", binding)
        cfg["binding"] = ref(binding)
        cfg["validUntil"] = (dt.datetime.now(dt.timezone.utc) +
                             dt.timedelta(seconds=x.get("grantSeconds", 1800))).isoformat()
        validated = directory / "validated-input.json"
        save(validated, cfg)
        self.command(self.binary, "fixed-load-live", "-input", validated)
        cfg.pop("group", None)
        cfg.pop("comparisonID", None)
        output = output or self.paths["live"]
        save(output, cfg)
        print(json.dumps({"liveConfig": str(output), "runtime": runtime,
                          "realLoad": False, "scaleWrites": False}))
        return output

    def run(self, args):
        experiment.require(not args.retry_failed or args.round,
                           "--retry-failed requires --round")
        sealed = (json.loads((self.resolve(args.round) / "round.json").read_bytes())
                  if args.round else None)
        self.runtime_request(args, sealed["config"]["request"] if sealed else None)
        runtime = sealed.get("runtime") if sealed else None
        if runtime:
            manifest = Path(runtime["id"])
            experiment.require(energyops_runtime.digest(manifest) == runtime["sha256"],
                               "sealed execution runtime manifest changed")
            root = manifest.parent.resolve()
            energyops_runtime.verify(root)
        elif not args.round and not (ROOT / "runtime.json").is_file():
            root = energyops_runtime.create(ROOT, self.binary, self.paths["state"] /
                                            "runtimes" / ("runtime-" + uuid.uuid4().hex))
        else:
            root = ROOT
            if (root / "runtime.json").is_file():
                energyops_runtime.verify(root)
        if root != ROOT:
            command = [sys.executable, root / "scripts/energyops-project.py",
                       "--project", self.path, "--binary", root / "bin/energyops", "run",
                       "--group", args.group]
            for name in ("qps", "replicas", "allowed_replicas"):
                value = getattr(args, name)
                if value is not None:
                    command.extend(["--" + name.replace("_", "-"),
                                    *(value if isinstance(value, list) else [value])])
            if args.round:
                command.extend(["--round", self.resolve(args.round)])
            for name in ("execute", "retry_failed"):
                if getattr(args, name):
                    command.append("--" + name.replace("_", "-"))
            self.command(*command)
            return
        x = self.config.get("experiment", {})
        live = self.paths["state"] / ("live-" + uuid.uuid4().hex + ".json")
        if args.round:
            sealed = json.loads((self.resolve(args.round) / "round.json").read_bytes())
            experiment.require(sealed.get("version") in ("fixed-load-pfk-round-v1", "fixed-load-round-v2"),
                               "unsupported sealed round")
            runtime = self.runtime_request(args, sealed["config"]["request"])
            cfg = self.live_config(runtime)
            cfg["binding"] = sealed["config"]["binding"]
            save(live, cfg)
        else:
            runtime = self.runtime_request(args)
            if args.group == "P":
                runtime = self.admit_runtime(runtime)
            self.bind(runtime, output=live, group="P" if args.group == "P" else "F")
        if args.group == "W":
            cfg = json.loads(live.read_bytes())
            cfg["nativePower"] = copy.deepcopy(self.config["environment"].get("nativePower"))
            live = live.with_name(live.stem + "-w.json")
            save(live, cfg)
        command = [sys.executable, ROOT / "scripts/energyops-run-fixed-load.py",
                   "--config", live, "--binary", self.binary, "--replicas",
                   runtime["initialReplicas"], "--qps", runtime["qps"], "--group", args.group,
                   "--grant-seconds", x.get("grantSeconds", 1800)]
        if args.round:
            command.extend(["--round", self.resolve(args.round)])
        else:
            command.extend(["--output", self.paths["rounds"] / ("round-" + uuid.uuid4().hex)])
        if args.execute:
            command.append("--execute")
        if args.retry_failed:
            command.append("--retry-failed")
        self.command(*command)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--binary", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ("prepare", "plan", "analyze", "profile", "doctor"):
        commands.add_parser(name)
    calibrate = commands.add_parser("calibrate")
    calibrate.add_argument("--execute", action="store_true")
    run = commands.add_parser("run")
    run.add_argument("--group", choices=("P", "F", "K", "G", "V", "W", "all", "all-gpu"), default="P")
    run.add_argument("--round", type=Path)
    run.add_argument("--execute", action="store_true")
    run.add_argument("--retry-failed", action="store_true")
    bind = commands.add_parser("bind", help="optional standalone read-only binding for explicit runtime inputs")
    baseline = commands.add_parser("binding-baseline", help="seal strict hardware/endpoint baseline before rollout; no load")
    baseline.add_argument("--output", type=Path, required=True)
    candidates = commands.add_parser("gpu-candidates", help="preview an explicit GPU count; no confirmation or load")
    candidates.add_argument("--candidate-gpus", type=int, required=True)
    confirm = commands.add_parser("gpu-confirm", help="accept a reviewed GPU list and update external project input")
    confirm.add_argument("--proposal", type=Path, required=True)
    confirm.add_argument("--accept", action="store_true")
    for command in (run, bind, baseline, candidates):
        command.add_argument("--qps", type=float, help="total offered QPS; required for a new experiment")
        command.add_argument("--replicas", type=int,
                             help="startup replicas; standalone P may raise before binding, F/K/all keep the requested count")
        command.add_argument("--allowed-replicas", type=int, nargs="+",
                             help="user-authorized replica counts; P filters candidates by profile, K uses the range directly")
    export = commands.add_parser("export")
    export.add_argument("--round", type=Path, required=True)
    export.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    project = Project(args.project, args.binary)
    if args.command == "calibrate":
        if not args.execute:
            parser.error("calibrate requires --execute; plan is the offline default")
        project.plan(execute=True)
    elif args.command == "run":
        project.run(args)
    elif args.command == "bind":
        project.bind(project.admit_runtime(project.runtime_request(args)))
    elif args.command == "binding-baseline":
        project.capture_binding_baseline(project.admit_runtime(project.runtime_request(args)), args.output)
    elif args.command == "gpu-candidates":
        project.preview_gpu_candidates(project.admit_runtime(project.runtime_request(args)), args.candidate_gpus)
    elif args.command == "gpu-confirm":
        project.confirm_gpu_candidates(args.proposal, args.accept)
    elif args.command == "analyze":
        project.bench_command("analyze", "--input", project.paths["calibration"])
    elif args.command == "doctor":
        tools = {name: shutil.which(name) for name in ("python3", "kubectl", "nvidia-smi")}
        tools["containerRuntime"] = shutil.which("docker") or shutil.which("crictl")
        tools["energyops"] = str(project.binary) if project.binary.is_file() else None
        print(json.dumps({"mode": "local-check-only", "tools": tools,
                          "supported": "Linux, same-node Docker or containerd, one exclusive GPU per "
                                       "replica, lifecycle proxy"}))
        return 0 if all(tools.values()) else 1
    elif args.command == "export":
        directory = project.resolve(args.round)
        project.command(sys.executable, ROOT / "scripts/energyops-export-fixed-load.py",
                        "--round", directory)
        source = directory / "result.json"
        save(project.resolve(args.output), json.loads(source.read_bytes()))
    else:
        getattr(project, args.command)()
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.returncode)
    except KeyError as exc:
        print("missing configuration field: " + str(exc), file=sys.stderr)
        sys.exit(1)
    except (OSError, ValueError, TypeError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
