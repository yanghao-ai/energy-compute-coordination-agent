#!/usr/bin/env python3
"""Quick capacity scan of a two-replica Deployment on this node at one and two replicas.

It reuses the container settings recorded by energyops-qa-capacity.py and restores two
replicas afterwards. Use energyops-benchmark.py for controller profiles.
"""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
from concurrent.futures import ThreadPoolExecutor
import datetime as dt
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import subprocess
import sys
import time
from types import SimpleNamespace
import urllib.request


spec = importlib.util.spec_from_file_location(
    "qa_capacity", Path(__file__).with_name("energyops-qa-capacity.py"))
capacity = importlib.util.module_from_spec(spec)
spec.loader.exec_module(capacity)


def flatten_ids(value):
    if isinstance(value, str):
        return [value]
    if isinstance(value, (dict, list)):
        values = value.values() if isinstance(value, dict) else value
        return [uuid for item in values for uuid in flatten_ids(item)]
    raise RuntimeError("unsupported kubelet checkpoint device IDs")


def quantity(value):
    """Kubernetes CPU or memory quantity in cores or bytes."""
    for suffix, factor in (("Ki", 2**10), ("Mi", 2**20), ("Gi", 2**30), ("Ti", 2**40), ("m", 0.001)):
        if value.endswith(suffix):
            return float(value.removesuffix(suffix)) * factor
    return float(value)


def same_container(model, frozen):
    """Image, arguments and limits are those of the measured container. Docker reports a missing limit as 0."""
    limits = model.get("resources", {}).get("limits", {})
    return (model["image"] == frozen["image"] and model.get("args") == frozen["command"]
            and round(quantity(limits.get("cpu", "0")) * 1e9) == frozen["cpuNano"]
            and quantity(limits.get("memory", "0")) == frozen["memoryBytes"])


def success_count(url):
    with urllib.request.urlopen(url + "/metrics", timeout=5) as response:
        lines = response.read().decode().splitlines()
    values = [float(line.split()[1]) for line in lines
              if line.startswith(("vllm:request_success_total{",
                                  "vllm:request_success_total "))]
    if not values or any(not math.isfinite(v) or v < 0 for v in values):
        raise RuntimeError("missing or invalid per-Pod request success counters")
    return sum(values)


class Experiment:
    def __init__(self, args):
        self.args = args
        self.output = args.output
        self.kube = ["kubectl", "--kubeconfig=" + str(args.kubeconfig),
                     "--context=" + args.context, "--request-timeout=10s",
                     "-n", args.namespace]
        self.kube_hash = hashlib.sha256(args.kubeconfig.read_bytes()).hexdigest()
        self.kube_stat = args.kubeconfig.stat()
        self.results = []
        self.scaled = False
        self.current = []
        self.protected = set()
        self.pool = []
        self.runtime = None  # docker or containerd, as the kubelet names it

    def kubectl(self, *args):
        return subprocess.check_output(self.kube + list(args), text=True, timeout=20)

    def event(self, kind, **fields):
        value = {"at": dt.datetime.now(dt.timezone.utc).isoformat(),
                 "event": kind, **fields}
        with (self.output / "events.jsonl").open("a") as handle:
            handle.write(json.dumps(value) + "\n")
        print(json.dumps(value), flush=True)

    def pods(self):
        return json.loads(self.kubectl(
            "get", "pods", "-l", self.selector, "-o", "json"))["items"]

    def processes(self):
        text = capacity.command([
            "nvidia-smi", "--query-compute-apps=gpu_uuid,pid",
            "--format=csv,noheader,nounits"])
        return {tuple(v.strip() for v in line.split(",")) for line in text.splitlines()}

    def assignments(self, pods):
        data = json.loads(self.args.checkpoint.read_text())["Data"]
        if isinstance(data, str):
            data = json.loads(data)
        rows = []
        for pod in pods:
            if pod["spec"]["nodeName"] != self.args.node:
                raise RuntimeError("capacity tool can only inspect its declared local node")
            uuids = [uuid for entry in data["PodDeviceEntries"]
                     if entry["PodUID"] == pod["metadata"]["uid"]
                     and entry["ResourceName"] == "nvidia.com/gpu"
                     for uuid in flatten_ids(entry["DeviceIDs"])]
            status = next(s for s in pod["status"]["containerStatuses"]
                          if s["name"] == getattr(self.args, "container", "vllm"))
            runtime, _, cid = status["containerID"].partition("://")
            if len(uuids) != 1 or runtime not in ("docker", "containerd") or status["restartCount"] != 0:
                raise RuntimeError("expected one allocated GPU and a stable Docker-CRI or containerd model")
            self.runtime = runtime
            rows.append({"pod": pod["metadata"]["name"], "uid": pod["metadata"]["uid"],
                         "url": "http://" + pod["status"]["podIP"] + ":8000",
                         "uuid": uuids[0], "container": cid})
        if len({r["uuid"] for r in rows}) != len(rows):
            raise RuntimeError("model Pods do not have distinct GPUs")
        return rows

    def verify_live(self):
        if not self.protected.issubset(self.processes()):
            raise RuntimeError("a protected pre-existing GPU process disappeared")
        pods = self.pods()
        if ({p["metadata"]["uid"] for p in pods} != {r["uid"] for r in self.current}
                or any("deletionTimestamp" in p["metadata"]
                       or not any(c["type"] == "Ready" and c["status"] == "True"
                                  for c in p["status"].get("conditions", []))
                       or any(s["restartCount"] for s in
                              p["status"].get("containerStatuses", []))
                       for p in pods)):
            raise RuntimeError("Pod membership, readiness or restart count changed during scan")

    def set_replicas(self, count):
        self.scaled = True
        self.event("scale-request", replicas=count)
        self.kubectl("scale", "deployment/" + self.args.deployment,
                     "--replicas=" + str(count))
        deadline = time.monotonic() + self.args.ready_timeout_seconds
        while time.monotonic() < deadline:
            pods = self.pods()
            if len(pods) == count and all(
                    "deletionTimestamp" not in p["metadata"]
                    and any(c["type"] == "Ready" and c["status"] == "True"
                            for c in p["status"].get("conditions", [])) for p in pods):
                rows = self.assignments(pods)
                if any(r["uuid"] not in self.pool for r in rows):
                    raise RuntimeError("allocated GPU is outside the approved initially idle pool")
                self.current = rows
                self.verify_live()
                capacity.gpu_snapshot(self.replica_args(), self.pool, self.args.max_temperature_c)
                endpoints = json.loads(self.kubectl(
                    "get", "endpoints", self.args.deployment, "-o", "json"))
                ips = {a["ip"] for s in endpoints.get("subsets", [])
                       for a in s.get("addresses", [])}
                expected = {p["status"]["podIP"] for p in pods}
                if ips == expected:
                    self.event("replicas-ready", replicas=count, assignments=rows)
                    return
            time.sleep(2)
        raise RuntimeError("replica/Service readiness deadline exceeded")

    def replica_args(self):
        return [(r["url"], r["uuid"], r["container"]) for r in self.current]

    def preflight(self):
        deployment = json.loads(self.kubectl(
            "get", "deployment", self.args.deployment, "-o", "json"))
        service = json.loads(self.kubectl(
            "get", "service", self.args.deployment, "-o", "json"))
        reference = json.loads(self.args.reference_config.read_text())
        frozen = reference["replicas"][0]
        model = next(c for c in deployment["spec"]["template"]["spec"]["containers"]
                     if c["name"] == self.args.container)
        if not same_container(model, frozen):
            raise RuntimeError("the Deployment needs the image, arguments, CPU limit and memory limit "
                               "of the container in --reference-config")
        limits = model.get("resources", {}).get("limits", {})
        if (deployment["spec"]["replicas"] != 2
                or limits.get("nvidia.com/gpu") != "1"
                or model["resources"].get("requests") != limits
                or service["spec"].get("sessionAffinity", "None") != "None"
                or not service["spec"].get("clusterIP")):
            raise RuntimeError("the scan needs two replicas with one GPU each, requests equal to the limits, "
                               "and a Service with a cluster IP and without session affinity")
        self.selector = ",".join(k + "=" + v for k, v in
                                 deployment["spec"]["selector"]["matchLabels"].items())
        self.service_url = "http://" + service["spec"]["clusterIP"] + ":8000"
        self.current = self.assignments(self.pods())
        ours = {r["uuid"] for r in self.current}
        self.protected = {p for p in self.processes() if p[0] not in ours}
        blocked = {p[0] for p in self.protected}
        gpu_rows = [line.split(",") for line in capacity.command([
            "nvidia-smi", "--query-gpu=uuid,memory.used,utilization.gpu",
            "--format=csv,noheader,nounits"]).splitlines()]
        for uuid, memory, utilization in gpu_rows:
            uuid = uuid.strip()
            if uuid not in blocked:
                if uuid not in ours and (float(memory) > 32 or float(utilization) != 0):
                    raise RuntimeError("unexpected occupied GPU in candidate set")
                self.pool.append(uuid)
        self.verify_live()
        capacity.gpu_snapshot(self.replica_args(), self.pool, self.args.max_temperature_c)
        capacity.replay.read_energy(self.args.dcgm_url, self.pool)
        manifest = json.loads((self.args.dataset_dir / "manifest.json").read_text())
        data = (self.args.dataset_dir / "dataset.jsonl").read_bytes()
        if hashlib.sha256(data).hexdigest() != manifest["dataset"]["sha256"]:
            raise RuntimeError("frozen QA dataset checksum differs")
        for name, expected in manifest["tokenizer"]["fileSHA256"].items():
            if hashlib.sha256((Path(manifest["tokenizer"]["path"]) / name).read_bytes()
                              ).hexdigest() != expected:
                raise RuntimeError("frozen tokenizer checksum differs: " + name)
        self.records = [json.loads(line) for line in data.splitlines()]
        self.manifest = manifest
        capacity.write_json(self.output / "preflight.json", {
            "deployment": deployment, "service": service, "assignments": self.current,
            "protectedProcesses": sorted(self.protected), "candidateGPUUUIDs": self.pool,
            "kubeconfigSHA256": self.kube_hash, "referenceConfiguration": reference,
            "datasetSHA256": manifest["dataset"]["sha256"],
            "routing": "all measured requests through Kubernetes ClusterIP Service",
            "energyScope": "all initially available candidate GPUs, including idle devices",
            "formalCapacitySupported": False})
        for name in ("energyops-k8s-capacity.py", "energyops-qa-capacity.py",
                     "energyops-loadgen.py"):
            (self.output / name).write_bytes(Path(__file__).with_name(name).read_bytes())

    def warmup(self):
        self.verify_live()
        for row in self.current:
            items = [{"prompt": r["prompt"], "inputTokens": r["inputTokens"],
                      "maxTokens": self.manifest["inference"]["maxTokens"],
                      "temperature": 0, "seed": self.args.seed,
                      "qualityMode": "nonempty"} for r in self.records[:200]]
            with ThreadPoolExecutor(max_workers=16) as executor:
                futures = [executor.submit(capacity.replay.completion, row["url"],
                                           self.args.model, item, "", 60) for item in items]
                for future in futures:
                    if not future.result()["text"].strip():
                        raise RuntimeError("warmup produced an empty answer")
            self.event("warmup-complete", pod=row["pod"], requests=len(items))
        self.verify_live()

    def counters(self):
        return {r["pod"]: success_count(r["url"]) for r in self.current}

    def run_rate(self, group, qps, seconds, label, max_in_flight=1024):
        self.verify_live()
        if any(any(capacity.queue(r["url"]).values()) for r in self.current):
            raise RuntimeError("replicas have active or queued work before a rate")
        time.sleep(2)
        before = self.counters()
        args = SimpleNamespace(
            replica=self.replica_args(), pool_gpu_uuid=self.pool,
            dcgm_url=self.args.dcgm_url, max_in_flight=max_in_flight,
            seed=self.args.seed, model=self.args.model, timeout=60,
            seconds=seconds, drain_seconds=30, current_qps=qps,
            max_ttft_ms=self.args.max_ttft_ms, max_tpot_ms=self.args.max_tpot_ms,
            max_temperature_c=self.args.max_temperature_c)
        rows = capacity.schedule(self.records, qps, seconds, args.seed,
                                 self.manifest["inference"]["maxTokens"], allow_reuse=True)
        destination = self.output / ("%s-%s-qps-%g" % (group, label, qps))
        self.event("rate-start", group=group, qps=qps, seconds=seconds,
                   scheduledRequests=len(rows))
        summary = capacity.measure(args, rows, destination, self.service_url, self.verify_live)
        time.sleep(2)
        after = self.counters()
        delta = {pod: after[pod] - before[pod] for pod in before}
        routing_valid = (all(v > 0 for v in delta.values())
                         and sum(delta.values()) == summary["stats"]["succeeded"])
        summary.update({"perPodSuccessCounterDeltas": delta,
                        "serviceRoutingValid": routing_valid,
                        "assignments": self.current, "group": group, "stage": label})
        if not routing_valid:
            summary["errors"].append("per-Pod counters do not account for Service successes")
            summary["measurementValid"] = summary["sloPass"] = False
        capacity.write_json(destination / "summary.json", summary)
        self.results.append(summary)
        capacity.write_json(self.output / "rates.json", self.results)
        self.event("rate-complete", group=group, qps=qps, stage=label,
                   valid=summary["measurementValid"], sloPass=summary["sloPass"],
                   successes=summary["stats"]["succeeded"], perPodSuccesses=delta)
        if not summary["measurementValid"]:
            raise RuntimeError("invalid/safety-aborted rate; no further loads will be issued")
        return summary

    def scan(self, group, count, rates):
        self.set_replicas(count)
        self.warmup()
        passing = []
        for qps in rates:
            result = self.run_rate(group, qps, 60, "scan")
            if not result["sloPass"]:
                break
            passing.append(qps)
        for qps in reversed(passing):
            if self.run_rate(group, qps, 180, "confirm")["sloPass"]:
                return qps
        raise RuntimeError("no scanned rate passed the 180-second confirmation")

    def close(self):
        if self.scaled:
            self.set_replicas(2)
        stat = self.args.kubeconfig.stat()
        unchanged = (hashlib.sha256(self.args.kubeconfig.read_bytes()).hexdigest()
                     == self.kube_hash and stat.st_mtime_ns == self.kube_stat.st_mtime_ns
                     and stat.st_mode == self.kube_stat.st_mode)
        if not unchanged:
            raise RuntimeError("kubeconfig metadata or content changed")
        self.verify_live()
        capacity.write_json(self.output / "postflight.json", {
            "retainedReplicas": len(self.current), "assignments": self.current,
            "kubeconfigUnchanged": unchanged, "protectedProcesses": sorted(self.protected)})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="New evidence directory")
    parser.add_argument("--dataset-dir", type=Path, required=True,
                        help="Directory written by energyops-benchmark.py prepare")
    parser.add_argument("--reference-config", type=Path, required=True,
                        help="configuration.json from an energyops-qa-capacity.py run")
    parser.add_argument("--kubeconfig", type=Path, required=True)
    parser.add_argument("--context", required=True)
    parser.add_argument("--dcgm-url", required=True, help="DCGM exporter /metrics URL")
    parser.add_argument("--namespace", default="energyops")
    parser.add_argument("--deployment", required=True, help="Deployment and Service name")
    parser.add_argument("--container", default="vllm")
    parser.add_argument("--node", required=True, help="Name of this node, which must run every replica")
    parser.add_argument("--model", required=True, help="Served model name")
    parser.add_argument("--single-qps", type=float, nargs="+", required=True,
                        help="Increasing rates to scan with one replica")
    parser.add_argument("--dual-qps", type=float, nargs="+", required=True,
                        help="Increasing rates to scan with two replicas")
    parser.add_argument("--ready-timeout-seconds", type=int, default=240,
                        help="Longest time until all replicas are ready (default: %(default)s)")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--checkpoint", type=Path,
                        default=Path("/var/lib/kubelet/device-plugins/kubelet_internal_checkpoint"))
    capacity.add_limit_options(parser)
    parser.add_argument("--execute", action="store_true", help="Authorize scaling and real load")
    args = parser.parse_args()
    if not args.execute:
        parser.error("requires --execute approval for model scaling and real load")
    os.umask(0o077)
    args.output.mkdir(mode=0o700)
    capacity.write_json(args.output / "invocation.json", {"argv": sys.argv})
    experiment = Experiment(args)
    experiment.preflight()
    result = {"engineeringOnly": True, "formalCapacitySupported": False,
              "semanticCorrectnessAssessed": False, "errors": []}
    try:
        result["singleCandidateQps"] = experiment.scan("single", 1, args.single_qps)
        result["dualCandidateQps"] = experiment.scan("dual", 2, args.dual_qps)
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        result["errors"].append(str(exc))
        raise
    finally:
        try:
            experiment.close()
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
            result["errors"].append("restore/postflight failure: " + str(exc))
            raise
        finally:
            result["completed"] = (not result["errors"] and
                                   "singleCandidateQps" in result and
                                   "dualCandidateQps" in result)
            capacity.write_json(args.output / "capacity-report.json", result)
            with (args.output / "SHA256SUMS").open("x") as handle:
                for path in sorted(args.output.rglob("*")):
                    if path.is_symlink():
                        raise RuntimeError("unexpected symlink in private experiment evidence")
                    if path.is_file() and path.name != "SHA256SUMS":
                        handle.write(hashlib.sha256(path.read_bytes()).hexdigest() +
                                     "  " + str(path.relative_to(args.output)) + "\n")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
