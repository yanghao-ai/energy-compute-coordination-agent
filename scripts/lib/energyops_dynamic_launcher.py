"""Server presets and guarded one-command dynamic experiments."""

import copy
import datetime as dt
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

from energyops_priority import digest, priority_template
from energyops_priority_deployment import Controller, Kubernetes, atomic, load_plan, prepare, reference
from energyops_runtime import source_hashes, source_revision

ROOT = Path(__file__).resolve().parents[2]
GATES = ("chainPass", "sloPass", "energyValid", "cleanupComplete")
# Every group in one preset file replays the same window; "experiment" in the file overrides these.
EXPERIMENT = {"qpsStages": 24, "measurementSeconds": 720, "drainSeconds": 30, "grantSeconds": 1800}
BINDING_SECONDS = 86400


def read_reference(ref):
    path = Path(ref["id"])
    if reference(path) != ref:
        raise ValueError("preset reference changed: " + str(path))
    return json.loads(path.read_bytes())


def load_preset(path, group, replicas):
    presets = json.loads(Path(path).read_bytes())
    if presets.get("version") != "energyops-manual-dynamic-presets-v1":
        raise ValueError("unsupported dynamic presets")
    experiment = {**EXPERIMENT, **presets.get("experiment", {})}
    if set(experiment) != set(EXPERIMENT) or any(type(v) is not int or v < 1 for v in experiment.values()):
        raise ValueError("preset experiment accepts positive integers for " + ", ".join(EXPERIMENT))
    selected = presets["groups"][group]
    key = str(replicas)
    template = selected.get("initialReplicaTemplates", {}).get(key)
    if template is not None:
        if group != "P" or template not in selected["inputs"]:
            raise ValueError("only P may derive an initial count, and only from one of its own inputs")
        config = read_reference(selected["inputs"][template])
        if (str(config["request"]["initialReplicas"]) != template
                or replicas not in config["request"]["allowedReplicas"]):
            raise ValueError("derived initial count is outside the frozen replica authorization")
        config["request"]["initialReplicas"] = replicas
    else:
        if key not in selected["inputs"]:
            raise ValueError(f"group {group} has no qualified preset for {replicas} initial replicas")
        config = read_reference(selected["inputs"][key])
    binary, python = Path(presets["binary"]["id"]), Path(selected["python"])
    if reference(binary) != presets["binary"] or not os.access(binary, os.X_OK):
        raise ValueError("dynamic binary changed or is not executable")
    if not python.is_file() or not os.access(python, os.X_OK):
        raise ValueError("preset Python environment is missing: " + str(python))
    if selected.get("driver"):
        config["driver"] = selected["driver"]
    if (config["group"] != group or config["request"]["initialReplicas"] != replicas
            or config["dynamic"]["arrivalMode"] != "poisson"
            or len(config["dynamic"]["qpsStages"]) != experiment["qpsStages"]
            or config["formalTrace"] != presets["formalTrace"]
            or config["protocol"]["measurement"] != experiment["measurementSeconds"] * 1_000_000_000
            or config["protocol"]["drain"] != experiment["drainSeconds"] * 1_000_000_000):
        raise ValueError("preset differs from the frozen dynamic experiment shared by its groups")
    if group in ("Z", "R") and config["request"]["allowedReplicas"] != [replicas]:
        raise ValueError("Z/R must use measurements/configuration for their fixed replica count")
    if "powerThreshold" in selected and config["nativePower"]["threshold"] != selected["powerThreshold"]:
        raise ValueError("W input differs from the power threshold declared in the preset")
    for key in ("profile", "manifest", "lifecycleScript"):
        if reference(config[key]["id"]) != config[key]:
            raise ValueError("experiment reference changed: " + key)
    if reference(config["formalTrace"]["id"]) != presets["formalTrace"]:
        raise ValueError("frozen arrival trace changed")
    env = os.environ.copy()
    env["PATH"] = str(python.parent) + os.pathsep + env.get("PATH", "")
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return {**presets, "experiment": experiment}, config, binary, python, env


def fresh_input(config, name, grant_seconds):
    value = copy.deepcopy(config)
    value.update(comparisonID=name, executionEnabled=True, validUntil=(
        dt.datetime.now(dt.timezone.utc) + dt.timedelta(seconds=grant_seconds)).isoformat())
    value["request"].update(runID=name, traceID="", observation={})
    return value


def validate(config, binary, python, env, directory):
    path = directory / "validation.input.json"
    atomic(path, config, exclusive=True)
    checked = path
    if config["group"] == "R" and config.get("binding"):
        if not config.get("rebindingBaseline"):
            raise ValueError("R replaces the calibrated Pods; set environment.rebindingBaseline "
                             "in project.json, bind again and prepare R from that input")
        # The priority engine can only be bound once it runs. Until then the binding covers the
        # original template, so check it as the fixed replica count that R keeps.
        checked = directory / "validation.fixed.input.json"
        fixed = {**config, "group": "F"}
        del fixed["priority"]
        atomic(checked, fixed, exclusive=True)
    result = subprocess.run([str(binary), "fixed-load-live", "-input", str(checked)],
                            env=env, text=True, capture_output=True)
    atomic(directory / "validation.json", {
        "returncode": result.returncode, "stdout": result.stdout, "stderr": result.stderr,
        "realAccess": False}, exclusive=True)
    if result.returncode:
        raise ValueError("configuration validation failed: " + result.stderr.strip())
    if json.loads(result.stdout).get("realAccess") is not False:
        raise ValueError("binary did not confirm validation-only mode")
    code = {
        "A": "from energyops_aibrix import Controller; a=Controller(c); o,i=a.profile['indexes']; "
             "a.solve(c['request']['qps'], [{'inputTokens':i[0],'outputTokens':o[0]}])",
        "Z": "from energyops_zeus_power import load_profile; load_profile(c)",
        "R": "from energyops_priority import validate_config; validate_config(c)",
    }.get(config["group"])
    if code:
        program = ("import json,sys; sys.path.insert(0,sys.argv[2]); "
                   "c=json.load(open(sys.argv[1])); " + code)
        result = subprocess.run([str(python), "-c", program, str(path),
                                 str(Path(config["driver"]).parent / "lib")],
                                env=env, text=True, capture_output=True)
        atomic(directory / "dependencies.json", {
            "returncode": result.returncode, "stdout": result.stdout, "stderr": result.stderr,
            "realAccess": False}, exclusive=True)
        if result.returncode:
            raise ValueError("strategy dependency/profile check failed: " + result.stderr.strip())


class ReplicaTransition(Controller):
    """Change only the count between the saved pre-run spec and the R preparation spec."""

    def __init__(self, plan, journal, before, client, restoring=False, pause=time.sleep, resume=False):
        super().__init__(plan, journal, client, pause=pause)
        self.before, self.restoring, self.resume = copy.deepcopy(before), restoring, resume
        count = before["spec"]["replicas"]
        if type(count) is not int or not 1 <= count <= self.config["maxReplicas"]:
            raise ValueError("current replicas are outside the authorized preparation range")
        expected = copy.deepcopy(self.plan["originalSpec"])
        expected["replicas"] = count
        if before["spec"] != expected or any(
                before["metadata"].get(k) != self.plan["target"][k] for k in ("uid", "name", "namespace")):
            raise ValueError("replica preparation may not alter any other Deployment field")

    def live(self, allowed):
        current = self.client.get("deployment", self.plan["target"]["name"])
        if any(current["metadata"].get(k) != self.plan["target"][k] for k in ("uid", "name", "namespace")):
            raise ValueError("replica preparation target identity changed")
        if current["spec"] not in allowed:
            raise ValueError("foreign Deployment spec change during replica preparation")
        return current

    def guard(self, current, ready):
        saved = self.client.config
        self.client.config = copy.deepcopy(saved)
        self.client.config["request"]["initialReplicas"] = current["spec"]["replicas"]
        try:
            self.client.guard(current, ready)
            return self.client.ready(current)
        finally:
            self.client.config = saved

    def change_count(self, current, wanted):
        self.lease("renew")
        self.save("replica-write-intent", writeAttempted=True, destination=wanted["replicas"])
        self.client.patch("deployment", self.plan["target"]["name"], [
            {"op": "test", "path": "/metadata/uid", "value": self.plan["target"]["uid"]},
            {"op": "test", "path": "/metadata/resourceVersion", "value": current["metadata"]["resourceVersion"]},
            {"op": "test", "path": "/spec", "value": current["spec"]},
            {"op": "replace", "path": "/spec/replicas", "value": wanted["replicas"]}])

    def wait_count(self, wanted):
        deadline = time.monotonic() + self.timeout
        while time.monotonic() < deadline:
            self.lease("renew")
            current = self.live([wanted])
            if self.guard(current, False):
                self.guard(current, True)
                return
            self.pause(3)
        raise TimeoutError("replica preparation did not become fully Ready")

    def _run(self, operation):
        if operation != "transition":
            raise ValueError("unsupported replica operation")
        start, wanted = self.before["spec"], self.plan["originalSpec"]
        if self.restoring:
            start, wanted = wanted, start
        if not self.resume:
            atomic(self.journal, {"version": self.plan["version"], "plan": reference(self.plan_path),
                                 "phase": "prepared", "writeAttempted": False}, exclusive=True)
        self.state = json.loads(self.journal.read_bytes())
        if self.state["version"] != self.plan["version"] or self.state["plan"] != reference(self.plan_path):
            raise ValueError("replica recovery journal does not match its plan")
        self.recovering = self.resume
        safe = False
        try:
            self.lease("acquire")
            current = self.live([start, wanted])
            self.guard(current, not self.resume)
            if current["spec"] != wanted:
                self.change_count(current, wanted)
            self.wait_count(wanted)
            self.save("replica-ready")
            safe = True
        except BaseException as error:
            self.save("replica-failed", error=str(error))
            if self.held and self.state.get("writeAttempted"):
                self.recovering = True
                try:
                    current = self.live([start, wanted])
                    self.guard(current, False)
                    if current["spec"] != start:
                        self.change_count(current, start)
                    self.wait_count(start)
                    self.save("replica-restored-after-failure")
                    safe = True
                except BaseException as recovery:
                    self.save("recovery-failed", recoveryError=str(recovery))
            raise
        finally:
            if self.held and (safe or not self.state.get("writeAttempted")):
                self.lease("release")
                self.save(self.state["phase"], leaseReleased=True)


def prepare_priority(config, directory, client):
    before = client.get("deployment", config["request"]["target"]["name"])
    planned = copy.deepcopy(before)
    planned["spec"]["replicas"] = config["request"]["initialReplicas"]
    if digest(priority_template(before["spec"]["template"], config["container"])) != config["priority"]["engineTemplateSHA256"]:
        raise ValueError("current model template differs from the qualified R configuration")
    current = copy.deepcopy(config)
    current["request"]["initialReplicas"] = before["spec"]["replicas"]
    if not 1 <= before["spec"]["replicas"] <= config["maxReplicas"]:
        raise ValueError("current replica count exceeds the preparation authorization")
    checked = Kubernetes(current)
    checked.guard(before, True)
    if not checked.ready(before):
        raise ValueError("current model replicas are not fully Ready")
    atomic(directory / "deployment.before.json", before, exclusive=True)
    pending = copy.deepcopy(config)
    pending["executionEnabled"] = False
    atomic(directory / "input.pending.json", pending, exclusive=True)
    atomic(directory / "engine-original.template.json", before["spec"]["template"], exclusive=True)
    atomic(directory / "preparation.json", {
        "version": "energyops-native-priority-preparation-v1", "group": "R",
        "input": reference(directory / "input.pending.json")}, exclusive=True)
    plan = directory / "deployment-plan.json"
    prepare(directory / "preparation.json", planned, plan)
    return plan, before


def bind_priority(config, binary, env, directory):
    """Bind the running priority engine; the binding of the original template does not cover it."""
    value = fresh_input(config, directory.name, BINDING_SECONDS)
    del value["binding"]
    source, binding = directory / "binding.input.json", directory / "binding.json"
    atomic(source, value, exclusive=True)
    result = subprocess.run([str(binary), "fixed-load-bind", "-input", str(source), "-output", str(binding)],
                            env=env, text=True, capture_output=True)
    if result.returncode:
        raise ValueError("binding the priority engine failed: " + result.stderr.strip())
    return {**config, "binding": reference(binding)}


def restore_priority(directory, client_factory=Kubernetes):
    plan_path = directory / "deployment-plan.json"
    plan, config = load_plan(plan_path)
    client = client_factory(config)
    before = json.loads((directory / "deployment.before.json").read_bytes())
    holder = client.get("lease", config["leaseName"])["spec"].get("holderIdentity")
    if holder:
        journals = [directory / "prepare-count.json", *sorted(directory.glob("restore-count-*.json"))]
        for journal in journals:
            if not journal.is_file():
                continue
            state = json.loads(journal.read_bytes())
            if state.get("leaseOwner") == holder and state.get("plan") == reference(plan_path):
                ReplicaTransition(plan_path, journal, before, client, restoring=True, resume=True).run("transition")
                break
    priority_journal = directory / "priority-operation.json"
    current = client.get("deployment", plan["target"]["name"])
    if priority_journal.exists() and current["spec"] != before["spec"]:
        Controller(plan_path, priority_journal, client).run("restore")
    elif priority_journal.exists() and before["spec"] == plan["originalSpec"]:
        Controller(plan_path, priority_journal, client).run("restore")
    current = client.get("deployment", plan["target"]["name"])
    if current["spec"] != before["spec"]:
        ReplicaTransition(plan_path, directory / ("restore-count-" + uuid.uuid4().hex + ".json"),
                          before, client, restoring=True).run("transition")
    current = client.get("deployment", plan["target"]["name"])
    checked_config = copy.deepcopy(config)
    checked_config["request"]["initialReplicas"] = before["spec"]["replicas"]
    checked = client_factory(checked_config)
    if (any(current["metadata"].get(k) != plan["target"][k] for k in ("uid", "name", "namespace"))
            or current["spec"] != before["spec"] or not checked.ready(current)):
        raise ValueError("R did not restore the complete pre-run Deployment spec")
    checked.guard(current, True)
    if checked.get("lease", config["leaseName"])["spec"].get("holderIdentity"):
        raise ValueError("R restoration did not release the target lease")
    atomic(directory / "restoration.json", {"originalSpecRestored": True, "leaseEmpty": True,
                                           "replicas": before["spec"]["replicas"]})


def recover_priority(directory):
    invocation = json.loads((directory / "invocation.json").read_bytes())
    if invocation.get("group") != "R" or invocation.get("executeAuthorized") is not True:
        raise ValueError("recovery requires an authorized R launcher directory")
    output = Path(invocation["output"])
    project = output.parents[2].resolve()
    if (output.parent != project / "runs/dynamic" or output.name != directory.name
            or directory.resolve().parent != project / "runs/preparation"):
        raise ValueError("recovery directory is outside this preset project")
    _, config = load_plan(directory / "deployment-plan.json")
    lock_dir = project / "runs/preparation/.manual-locks"
    lock_dir.mkdir(exist_ok=True)
    with (lock_dir / (config["request"]["target"]["uid"] + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        restore_priority(directory)


def check_power_metrics(config, directory):
    from energyops_power_metrics import precheck
    output = directory / "metrics"
    output.mkdir(mode=0o700)
    try:
        evidence = precheck(config, output)
    except Exception as exc:
        raise ValueError("W metric precheck failed before the run: " + str(exc)) from exc
    atomic(output / "result.json", {"status": "passed", **evidence}, exclusive=True)


def run_experiment(config, binary, env, output, preparation, grant_seconds):
    live = fresh_input(config, output.name, grant_seconds)
    input_path = preparation / "run.input.json"
    atomic(input_path, live, exclusive=True)
    root = Path(config["driver"]).resolve().parents[1]
    sources = source_hashes(root, binary)
    launcher_sources = source_hashes(ROOT, binary)
    atomic(preparation / "sources.json", {
        "driverRoot": str(root), "executionSHA256": sources,
        "launcherExecutionSHA256": launcher_sources,
        "launcherSourceRevision": source_revision(ROOT)}, exclusive=True)
    spec = importlib.util.spec_from_file_location("manual_dynamic_runner", ROOT / "scripts/energyops-run-fixed-load.py")
    runner = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(runner)
    previous = os.environ.copy()
    try:
        os.environ.update(env)
        status = runner.run_live(
            [str(binary), "fixed-load-live", "-input", str(input_path), "-output", str(output), "-execute"],
            preparation / "cli-result.json", preparation / "progress.jsonl")
    finally:
        os.environ.clear()
        os.environ.update(previous)
    summary = json.loads((output / "summary.json").read_bytes()) if (output / "summary.json").is_file() else {}
    gates = {key: summary.get(key) is True for key in GATES}
    unchanged = sources == source_hashes(root, binary) and launcher_sources == source_hashes(ROOT, binary)
    result = {"output": str(output), "returncode": status, **gates, "executionSourcesUnchanged": unchanged}
    atomic(preparation / "result.json", result, exclusive=True)
    print(json.dumps(result), flush=True)
    return status or (0 if all(gates.values()) and unchanged else 2)


def launch(preset_path, group, replicas, check=False):
    presets, config, binary, python, env = load_preset(preset_path, group, replicas)
    grant_seconds = presets["experiment"]["grantSeconds"]
    name = "manual-" + group.lower() + "-n" + str(replicas) + "-" + dt.datetime.now(
        dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:8]
    project = Path(presets["project"])
    output = project / "runs/dynamic" / name
    directory = project / "runs/preparation" / name
    directory.mkdir(parents=True, mode=0o700, exist_ok=False)
    atomic(directory / "invocation.json", {
        "group": group, "initialReplicas": replicas, "executeAuthorized": not check,
        "preset": reference(preset_path), "binary": reference(binary), "python": str(python),
        "automaticRetry": False, "output": str(output)}, exclusive=True)
    print(json.dumps({"group": group, "initialReplicas": replicas, "output": str(output),
                      "preparation": str(directory), "checkOnly": check}), flush=True)
    validate(fresh_input(config, name, grant_seconds), binary, python, env, directory)
    if check:
        print(json.dumps({"validated": True, "realAccess": False, "group": group,
                          "initialReplicas": replicas}), flush=True)
        return 0
    lock_dir = project / "runs/preparation/.manual-locks"
    lock_dir.mkdir(exist_ok=True)
    with (lock_dir / (config["request"]["target"]["uid"] + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if group == "W":
            check_power_metrics(config, directory)
        if group != "R":
            return run_experiment(config, binary, env, output, directory, grant_seconds)
        client = Kubernetes(config)
        plan, before = prepare_priority(config, directory, client)
        try:
            if before["spec"] != load_plan(plan)[0]["originalSpec"]:
                ReplicaTransition(plan, directory / "prepare-count.json", before, client).run("transition")
            Controller(plan, directory / "priority-operation.json", client).run("apply")
            if config.get("binding"):
                config = bind_priority(config, binary, env, directory)
            return run_experiment(config, binary, env, output, directory, grant_seconds)
        finally:
            restore_priority(directory)
