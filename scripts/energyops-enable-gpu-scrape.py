#!/usr/bin/env python3
"""Add GPU metrics to the target's own K Prometheus for groups G, V and W; never scales or sends load."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import json
from pathlib import Path
import re
from string import Template
import subprocess
import sys
import time
from urllib.parse import urlparse

import energyops_keda as native
from energyops_runtime import lease_name, reason


ROOT = Path(__file__).resolve().parents[1]
# Names go into scrape filters verbatim, so nothing with a regular-expression meaning is allowed.
PLAIN_NAME = re.compile(r"[a-z0-9]([-a-z0-9]*[a-z0-9])?")


def kubeconfig_path(project_path, value):
    """project.json paths are relative to the file itself, as in energyops-project.py."""
    return str((project_path.resolve().parent / Path(value).expanduser()).resolve())


def metrics_service(server_address, namespace):
    """Name of the Prometheus Service (and Deployment) that serves only this target's KEDA metrics."""
    source = urlparse(server_address)
    host = (source.hostname or "").split(".")
    if source.scheme != "http" or host[1:3] != [namespace, "svc"] or not PLAIN_NAME.fullmatch(host[0]):
        raise ValueError("nativeKeda.serverAddress must be http://SERVICE." + namespace + ".svc:PORT")
    return host[0]


def source_job(template, url):
    source = urlparse(url)
    if (source.scheme != "http" or not source.hostname or source.username is not None or
            source.path != "/metrics" or source.query or source.fragment):
        raise ValueError("use the project's existing plain HTTP DCGM /metrics endpoint")
    job = {**template, "static_configs": [{"targets": [source.netloc]}]}
    return job


def scoped_job(target, container, dcgm_url, identity=False):
    names = {"NAMESPACE": target["namespace"], "DEPLOYMENT": target["name"], "CONTAINER": container}
    if not all(PLAIN_NAME.fullmatch(name) for name in names.values()):
        raise ValueError("namespace, Deployment and container names must use only a-z, 0-9 and '-'")
    filename = "identity-scrape.json" if identity else "gpu-scrape.json"
    text = (ROOT / "deploy/energyops/observability" / filename).read_text()
    job = json.loads(Template(text).substitute(names))
    return job if identity else source_job(job, dcgm_url)


def append_job(raw, job):
    names = re.findall(r'(?m)^\s*-\s*job_name:\s*[\'"]?([a-zA-Z0-9_-]+)', raw)
    if job["job_name"] in names or job["job_name"] in raw:
        raise ValueError("GPU job already exists; inspect it rather than overwriting")
    lines = raw.splitlines(keepends=True)
    start = next(i for i, line in enumerate(lines) if line.rstrip() == "scrape_configs:")
    stop = next((i for i in range(start + 1, len(lines)) if re.match(r"^[A-Za-z_]", lines[i])), len(lines))
    lines.insert(stop, "  - " + json.dumps(job, separators=(",", ":")) + "\n")
    return "".join(lines)


def enable_power(raw, target, container, dcgm_url):
    base = scoped_job(target, container, dcgm_url)
    power = json.loads(json.dumps(base))
    rule = power["metric_relabel_configs"][0]
    rule["regex"] = rule["regex"].replace(
        "DCGM_FI_DEV_GPU_UTIL|", "DCGM_FI_DEV_POWER_USAGE|DCGM_FI_DEV_GPU_UTIL|", 1)
    matches = []
    lines = raw.splitlines(keepends=True)
    for i, line in enumerate(lines):
        text = line.lstrip()
        if not text.startswith("- {"):
            continue
        job = json.loads(text[2:])
        if job.get("job_name") == base["job_name"]:
            matches.append((i, job))
    if len(matches) != 1 or matches[0][1] not in (base, power):
        raise ValueError("power addon requires exactly the existing verified target-scoped GPU job")
    index, job = matches[0]
    if job == power:
        return raw, power
    indent = lines[index][:len(lines[index]) - len(lines[index].lstrip())]
    lines[index] = indent + "- " + json.dumps(power, separators=(",", ":")) + "\n"
    return "".join(lines), power


def live_prometheus_pod(items):
    active = [p for p in items if p.get("status", {}).get("phase") not in ("Failed", "Succeeded")]
    if len(active) != 1 or active[0].get("metadata", {}).get("deletionTimestamp"):
        raise ValueError("expected exactly one non-terminating dedicated Prometheus Pod")
    return active[0]


def reload_projected_config(control, execute, pod_name, pod_uid, expected, timeout=180):
    deadline = time.monotonic() + timeout
    while True:
        current = control.obj("get", "pod", pod_name)
        if current["metadata"]["uid"] != pod_uid:
            raise ValueError("Prometheus Pod changed; no signal sent")
        mounted = subprocess.check_output(execute + ["cat", "/etc/prometheus/prometheus.yml"],
                                          text=True, timeout=20)
        if mounted == expected:
            break
        if time.monotonic() >= deadline:
            raise TimeoutError("projected ConfigMap did not update")
        time.sleep(2)
    control.command("exec", pod_name, "-c", "prometheus", "--", "/bin/kill", "-HUP", "1")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, type=Path,
                        help="project.json with environment.nativeKeda and environment.dcgmURL")
    parser.add_argument("--output", required=True, type=Path, help="New directory for the plan and evidence")
    parser.add_argument("--apply", action="store_true", help="Change the ConfigMap; the default only checks")
    parser.add_argument("--identity", action="store_true",
                        help="Add the Pod identity job for deploy/energyops/observability/gpu-identity.yaml")
    parser.add_argument("--power", action="store_true", help="Add GPU watts (group W) to the existing GPU job")
    args = parser.parse_args()
    if args.power and args.identity:
        parser.error("--power and --identity are separate observation changes")
    project = json.loads(args.project.read_bytes())
    env = project["environment"]
    target = env["target"]
    namespace, container = target["namespace"], env["container"]
    job = scoped_job(target, container, env["dcgmURL"], args.identity)
    service_name = metrics_service(env["nativeKeda"]["serverAddress"], namespace)
    cfg = {"request": {"target": target, "runID": "gpu-observation-configuration"},
           "nativeKeda": env["nativeKeda"], "context": env["context"],
           "kubeconfig": kubeconfig_path(args.project, env["kubeconfig"])}
    args.output.mkdir(parents=True, mode=0o700, exist_ok=False)
    control = native.FixedLoadKeda(cfg, args.output, "observation-only-no-lease")
    deployment = control.obj("get", "deployment", service_name)
    model = control.obj("get", "deployment", target["name"])
    if model["metadata"]["uid"] != target["uid"]:
        raise ValueError("model Deployment identity changed")
    volume = next(v for v in deployment["spec"]["template"]["spec"]["volumes"] if v["name"] == "config")
    configmap = control.obj("get", "configmap", volume["configMap"]["name"])
    raw = configmap["data"]["prometheus.yml"]
    if args.power:
        control.writers()
        lease = control.obj("get", "lease", lease_name(target["uid"]), "--ignore-not-found")
        if lease and lease.get("spec", {}).get("holderIdentity"):
            raise ValueError("target has an experiment Lease owner; defer observation changes")
        updated, job = enable_power(raw, target, container, env["dcgmURL"])
    else:
        updated = append_job(raw, job)
    native.save(args.output / "configmap.before.json", configmap)
    native.save(args.output / "deployment.before.json", deployment)
    (args.output / "prometheus.proposed.yml").write_text(updated)
    pods = control.obj("get", "pods", "-l", "app=" + service_name)["items"]
    pod = live_prometheus_pod(pods)
    pod_name, pod_uid = pod["metadata"]["name"], pod["metadata"]["uid"]
    restarts = pod["status"]["containerStatuses"][0]["restartCount"]
    execute = control.kube + ["exec", "-i", pod_name, "-c", "prometheus", "--"]
    subprocess.run(execute + ["/bin/promtool", "check", "config", "/dev/stdin"],
                   input=updated, text=True, capture_output=True, check=True, timeout=30)
    queue_query = 'count(vllm:num_requests_waiting{job=' + json.dumps(env["nativeKeda"]["metricJob"]) + "})"
    before_queue = control.prometheus(queue_query)
    if not before_queue:
        raise ValueError("existing K queue metrics are not healthy; no configuration changes made")
    plan = {"mode": "apply" if args.apply else "precheck", "realLoad": False, "modelScaleWrites": False,
            "newNamespaces": [], "newWorkloads": [], "newServices": [], "prometheus": service_name,
            "configmap": configmap["metadata"]["name"], "newJob": None if args.power else job["job_name"],
            "powerObservation": args.power, "configurationChanged": updated != raw}
    native.save(args.output / "plan.json", plan)
    if not args.apply:
        print(json.dumps(plan))
        return
    patch = [{"op": "test", "path": "/metadata/uid", "value": configmap["metadata"]["uid"]},
             {"op": "test", "path": "/metadata/resourceVersion", "value": configmap["metadata"]["resourceVersion"]},
             {"op": "test", "path": "/data/prometheus.yml", "value": raw},
             {"op": "replace", "path": "/data/prometheus.yml", "value": updated}]
    control.command("patch", "configmap", configmap["metadata"]["name"], "--type=json", "-p", json.dumps(patch))
    try:
        reload_projected_config(control, execute, pod_name, pod_uid, updated)
        expected_gpu = {"DCGM_FI_DEV_GPU_UTIL", "DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION"}
        if args.power:
            expected_gpu.add("DCGM_FI_DEV_POWER_USAGE")
        query = ('count by(__name__)({job="gpu-utilization",namespace=' + json.dumps(namespace) +
                 ',__name__=~' + json.dumps("|".join(sorted(expected_gpu))) + "})")
        deadline = time.monotonic() + 90
        while True:
            rows, queue = control.prometheus(query), control.prometheus(queue_query)
            identities = control.prometheus(
                'count by(__name__)({job="kube-state-metrics",namespace=' + json.dumps(namespace) +
                '})') if args.identity else []
            expected_identity = {"kube_pod_info", "kube_pod_owner", "kube_pod_status_ready",
                                 "kube_pod_container_resource_limits", "kube_replicaset_owner",
                                 "kube_deployment_spec_replicas", "kube_deployment_status_replicas_available"}
            if ({r["metric"]["__name__"] for r in rows} == expected_gpu and queue and
                    (not args.identity or expected_identity <= {r["metric"]["__name__"] for r in identities})):
                break
            if time.monotonic() >= deadline:
                raise TimeoutError("GPU/queue metrics did not become available together")
            time.sleep(2)
        current = control.obj("get", "pod", pod_name)
        final_model = control.obj("get", "deployment", target["name"])
        if (current["metadata"]["uid"] != pod_uid or
                current["status"]["containerStatuses"][0]["restartCount"] != restarts or
                final_model["metadata"]["uid"] != model["metadata"]["uid"] or
                final_model["spec"] != model["spec"]):
            raise ValueError("unexpected Prometheus restart or model configuration change")
        result = {**plan, "gpuMetrics": rows, "queueMetrics": queue,
                  "prometheusRestarted": False, "modelUnchanged": True,
                  "identityMetrics": identities, "identityMetricsAvailable": bool(identities),
                  "gIdentityGateReady": False}
        native.save(args.output / "result.json", result)
        print(json.dumps(result))
    except Exception:
        rollback = [{"op": "test", "path": "/metadata/uid", "value": configmap["metadata"]["uid"]},
                    {"op": "test", "path": "/data/prometheus.yml", "value": updated},
                    {"op": "replace", "path": "/data/prometheus.yml", "value": raw}]
        control.command("patch", "configmap", configmap["metadata"]["name"], "--type=json", "-p", json.dumps(rollback))
        reload_projected_config(control, execute, pod_name, pod_uid, raw)
        native.save(args.output / "rollback-result.json",
                    {"configMapRestored": True, "oldConfigProjected": True, "reloadRequested": True})
        raise


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, ImportError, subprocess.SubprocessError) as exc:
        print(reason(exc), file=sys.stderr)
        sys.exit(1)
