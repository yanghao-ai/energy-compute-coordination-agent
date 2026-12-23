import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import datetime as dt
import fcntl
import importlib.util
import json
from pathlib import Path
import time
import unittest
import subprocess
import signal
from unittest.mock import patch

from energyops_priority_deployment import (Controller, Kubernetes, ROLLING, atomic, load_plan, prepare, process_identity,
                                           reference, restart_seconds)
import test_energyops_priority as priority_tests


class FakeKubernetes:
    def __init__(self, deployment):
        self.deployment = copy.deepcopy(deployment)
        self.lease = {"metadata": {"resourceVersion": "1"}, "spec": {"holderIdentity": ""}}
        self.writes = []
        self.busy = False
        self.fail_priority = False
        self.capable = True
        self.before_patch = None
        self.after_patch = None

    def ensure_lease(self):
        pass

    def get(self, kind, name):
        return copy.deepcopy(self.deployment if kind == "deployment" else self.lease)

    def patch(self, kind, name, operations):
        if kind == "deployment" and self.before_patch:
            self.before_patch(self)
        current = self.deployment if kind == "deployment" else self.lease
        for op in operations:
            parts = op["path"].strip("/").split("/")
            parent = current
            for key in parts[:-1]:
                parent = parent[key]
            if op["op"] == "test" and parent.get(parts[-1]) != op["value"]:
                raise ValueError("conditional patch conflict")
        for op in operations:
            if op["op"] == "test":
                continue
            parts = op["path"].strip("/").split("/")
            parent = current
            for key in parts[:-1]:
                parent = parent[key]
            parent[parts[-1]] = copy.deepcopy(op["value"])
        current["metadata"]["resourceVersion"] = str(int(current["metadata"]["resourceVersion"]) + 1)
        self.writes.append((kind, copy.deepcopy(current)))
        if kind == "deployment" and self.after_patch:
            self.after_patch(self)
        return copy.deepcopy(current)

    def guard(self, deployment, require_ready):
        if self.busy:
            raise ValueError("engines are busy")
        if self.fail_priority and deployment["spec"]["strategy"] == ROLLING and "--scheduling-policy" in (
                deployment["spec"]["template"]["spec"]["containers"][0]["args"]):
            self.fail_priority = False
            raise TimeoutError("priority engine rollout failed")

    def capability(self, deployment):
        if not self.capable:
            raise ValueError("image has no native priority")
        return {"prioritySchema": {"type": "integer"}}

    def ready(self, deployment):
        return True


class DeploymentTests(unittest.TestCase):
    def setUp(self):
        self.fixture = priority_tests.PriorityTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.root
        config = copy.deepcopy(self.fixture.config)
        config["request"]["target"] = {"uid": "uid", "name": "qwen", "namespace": "test"}
        config["leaseName"] = "exclusive-test"
        config["executionEnabled"] = False
        self.deployment = {"metadata": {**config["request"]["target"], "resourceVersion": "1"},
                           "spec": {"replicas": 4, "selector": {"matchLabels": {"app": "qwen"}},
                                    "strategy": {"type": "RollingUpdate",
                                                 "rollingUpdate": {"maxSurge": 1, "maxUnavailable": 0}},
                                    "template": copy.deepcopy(self.fixture.template)}}
        input_path = self.root / "input.pending.json"
        atomic(input_path, config, exclusive=True)
        atomic(self.root / "engine-original.template.json", self.fixture.template, exclusive=True)
        preparation = self.root / "preparation.json"
        atomic(preparation, {"version": "energyops-native-priority-preparation-v1", "group": "R",
                            "input": reference(input_path)}, exclusive=True)
        self.path = self.root / "deployment-plan.json"
        prepare(preparation, self.deployment, self.path)
        self.client = FakeKubernetes(self.deployment)
        self.journal = self.root / "operation.json"

    def controller(self):
        return Controller(self.path, self.journal, self.client, 1800, 900, pause=lambda _: None)

    def test_restart_has_time_for_every_replica(self):
        for ready, replicas, expected in ((240, 2, 900), (240, 8, 1920), (900, 4, 2700)):
            config = {"protocol": {"readyTimeout": ready * 1_000_000_000}, "request": {"initialReplicas": replicas}}
            self.assertEqual(restart_seconds(config), expected)
        control = Controller(self.path, self.journal, self.client, pause=lambda _: None)
        self.assertEqual(control.timeout, 960)
        self.assertAlmostEqual(control.until - time.time(), 1860, delta=5)

    def test_apply_and_restore_preserve_original_strategy_and_fixed_four_replicas(self):
        control = self.controller()
        control.run("apply")
        plan, _ = load_plan(self.path)
        self.assertEqual(self.client.deployment["spec"], plan["prioritySpec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        self.assertEqual(control.state["phase"], "priority-ready")
        self.controller().run("restore")
        self.assertEqual(self.client.deployment, {**self.deployment, "metadata": self.client.deployment["metadata"]})
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        changes = [row["spec"] for kind, row in self.client.writes if kind == "deployment"]
        self.assertEqual(len(changes), 4)
        self.assertTrue(all(row["replicas"] == 4 for row in changes))
        self.assertEqual(changes[0]["strategy"], ROLLING)
        self.assertEqual(changes[2]["strategy"], ROLLING)

    def test_three_replica_recreate_plan_preserves_fixed_count_and_restores(self):
        config = json.loads((self.root / "input.pending.json").read_bytes())
        config["request"].update(initialReplicas=3, allowedReplicas=[3])
        atomic(self.root / "three.input.json", config, exclusive=True)
        atomic(self.root / "three.preparation.json", {
            "version": "energyops-native-priority-preparation-v1", "group": "R",
            "input": reference(self.root / "three.input.json")}, exclusive=True)
        self.deployment["spec"]["replicas"] = 3
        self.path = self.root / "three.plan.json"
        prepare(self.root / "three.preparation.json", self.deployment, self.path, "Recreate")
        self.client = FakeKubernetes(self.deployment)
        self.controller().run("apply")
        self.controller().run("restore")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        self.assertTrue(all(row["spec"]["replicas"] == 3
                            for kind, row in self.client.writes if kind == "deployment"))

    def test_recreate_is_pinned_and_original_strategy_is_restored_both_directions(self):
        self.path = self.root / "recreate-plan.json"
        prepare(self.root / "preparation.json", self.deployment, self.path, "Recreate")
        control = self.controller()
        control.run("apply")
        self.controller().run("restore")
        changes = [row["spec"] for kind, row in self.client.writes if kind == "deployment"]
        self.assertEqual([row["strategy"]["type"] for row in changes],
                         ["Recreate", "RollingUpdate", "Recreate", "RollingUpdate"])
        self.assertTrue(all(row["replicas"] == 4 for row in changes))
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        tampered = json.loads(self.path.read_bytes())
        tampered["rolloutStrategy"] = "RollingUpdate"
        atomic(self.root / "tampered-recreate.json", tampered, exclusive=True)
        with self.assertRaisesRegex(ValueError, "surge"):
            load_plan(self.root / "tampered-recreate.json")

    def test_missing_capability_or_busy_engine_makes_no_deployment_write(self):
        for mode in ("capability", "busy"):
            with self.subTest(mode=mode):
                self.client = FakeKubernetes(self.deployment)
                self.journal = self.root / (mode + ".json")
                self.client.capable = mode != "capability"
                self.client.busy = mode == "busy"
                with self.assertRaises(ValueError):
                    self.controller().run("apply")
                self.assertFalse(any(kind == "deployment" for kind, _ in self.client.writes))
                self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_rollout_failure_restores_original_spec_and_releases_lease(self):
        self.client.fail_priority = True
        control = self.controller()
        with self.assertRaises(TimeoutError):
            control.run("apply")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        self.assertEqual(control.state["phase"], "restored")
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_expired_apply_grant_still_allows_scoped_original_spec_recovery(self):
        control = self.controller()
        def expire(client):
            control.until = time.time() - 1
        self.client.after_patch = expire
        with self.assertRaisesRegex(ValueError, "authorization expired"):
            control.run("apply")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        self.assertEqual(control.state["phase"], "restored")
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_foreign_change_is_never_overwritten_or_lease_claimed_as_cleaned_up(self):
        def foreign(client):
            client.deployment["spec"]["template"]["spec"]["containers"][0]["args"].append("--foreign")
            client.deployment["metadata"]["resourceVersion"] = "99"
            client.before_patch = None
        self.client.before_patch = foreign
        control = self.controller()
        with self.assertRaisesRegex(ValueError, "patch conflict"):
            control.run("apply")
        self.assertEqual(control.state["phase"], "recovery-failed")
        self.assertTrue(self.client.lease["spec"]["holderIdentity"])
        self.assertFalse(any(kind == "deployment" for kind, _ in self.client.writes))
        self.assertIn("--foreign", self.client.deployment["spec"]["template"]["spec"]["containers"][0]["args"])

    def test_applied_patch_with_lost_response_is_conditionally_rolled_back(self):
        def lose_response(client):
            client.after_patch = None
            raise OSError("patch response lost")
        self.client.after_patch = lose_response
        control = self.controller()
        with self.assertRaisesRegex(OSError, "response lost"):
            control.run("apply")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        self.assertEqual(control.state["phase"], "restored")
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_lease_acquisition_with_lost_response_does_not_leave_untracked_owner(self):
        original = self.client.patch
        def patch_lease(kind, name, operations):
            value = original(kind, name, operations)
            if kind == "lease":
                self.client.patch = original
                raise OSError("lease response lost")
            return value
        self.client.patch = patch_lease
        control = self.controller()
        with self.assertRaisesRegex(OSError, "lease response lost"):
            control.run("apply")
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        self.assertTrue(control.state["leaseReleased"])
        self.assertFalse(any(kind == "deployment" for kind, _ in self.client.writes))

    def test_real_wait_timeout_rolls_back_and_failed_rollback_retains_evidence(self):
        for rollback_fails in (False, True):
            with self.subTest(rollback_fails=rollback_fails):
                self.client = FakeKubernetes(self.deployment)
                self.journal = self.root / ("timeout-" + str(rollback_fails) + ".json")
                self.client.ready = lambda deployment: (not rollback_fails and "--scheduling-policy" not in
                                                         deployment["spec"]["template"]["spec"]["containers"][0]["args"])
                control = self.controller()
                clock = [0]
                control.pause = lambda _: clock.__setitem__(0, clock[0] + 1000)
                with patch("energyops_priority_deployment.time.monotonic", side_effect=lambda: clock[0]):
                    with self.assertRaises(TimeoutError):
                        control.run("apply")
                self.assertEqual(control.state["phase"], "recovery-failed" if rollback_fails else "restored")
                self.assertEqual(bool(self.client.lease["spec"]["holderIdentity"]), rollback_fails)

    def test_sigterm_runs_conditional_rollback_and_restores_signal_handler(self):
        original_handler = signal.getsignal(signal.SIGTERM)
        def interrupt(client):
            client.after_patch = None
            signal.raise_signal(signal.SIGTERM)
        self.client.after_patch = interrupt
        control = self.controller()
        with self.assertRaises(KeyboardInterrupt):
            control.run("apply")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        self.assertEqual(signal.getsignal(signal.SIGTERM), original_handler)

    def test_expired_lease_cannot_continue_deployment_but_can_restore(self):
        def expire(client):
            client.after_patch = None
            client.lease["spec"]["renewTime"] = (dt.datetime.now(dt.timezone.utc) -
                                                dt.timedelta(seconds=120)).isoformat()
        self.client.after_patch = expire
        control = self.controller()
        with self.assertRaisesRegex(ValueError, "Lease expired"):
            control.run("apply")
        self.assertEqual(control.state["phase"], "restored")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])

    def test_live_coordinator_cannot_be_stolen_through_copied_journal(self):
        plan, _ = load_plan(self.path)
        self.client.lease["spec"]["holderIdentity"] = "live-owner"
        state = {"version": plan["version"], "plan": reference(self.path), "phase": "write-intent",
                 "writeAttempted": True, "leaseOwner": "live-owner",
                 "coordinator": process_identity(), "coordinatorActive": True}
        atomic(self.journal, state, exclusive=True)
        with self.assertRaisesRegex(ValueError, "still alive"):
            self.controller().run("restore")
        self.assertEqual(self.client.writes, [])
        self.assertTrue(json.loads(self.journal.read_bytes())["coordinatorActive"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "live-owner")

    def test_recovery_after_process_death_uses_persisted_plan_and_owner(self):
        plan, _ = load_plan(self.path)
        self.client.deployment["spec"] = plan["rollingPrioritySpec"]
        self.client.lease["spec"]["holderIdentity"] = "dead-owner"
        atomic(self.journal, {"version": plan["version"], "plan": reference(self.path),
                              "phase": "write-intent", "writeAttempted": True, "leaseOwner": "dead-owner",
                              "coordinator": {**process_identity(), "pid": 999999999, "start": "dead"},
                              "coordinatorActive": True},
               exclusive=True)
        self.controller().run("restore")
        self.assertEqual(self.client.deployment["spec"], self.deployment["spec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_other_lease_owner_and_concurrent_journal_use_are_refused(self):
        self.client.lease["spec"]["holderIdentity"] = "other-run"
        with self.assertRaisesRegex(ValueError, "another operation"):
            self.controller().run("apply")
        self.assertEqual(self.client.writes, [])
        control = self.controller()
        with self.journal.with_suffix(".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with self.assertRaises(BlockingIOError):
                control.run("restore")
        self.assertEqual(self.client.writes, [])

    def test_tampered_plan_or_foreign_target_cannot_be_applied(self):
        raw = json.loads(self.path.read_bytes())
        raw["rollingPrioritySpec"]["strategy"]["rollingUpdate"]["maxSurge"] = 1
        bad = self.root / "bad.json"
        atomic(bad, raw, exclusive=True)
        with self.assertRaisesRegex(ValueError, "surge replica"):
            load_plan(bad)
        self.client.deployment["metadata"]["uid"] = "foreign-uid"
        with self.assertRaisesRegex(ValueError, "identity changed"):
            self.controller().run("apply")
        self.assertEqual(self.client.writes, [])

    def test_preparation_reference_and_original_template_are_pinned(self):
        (self.root / "preparation.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "checksum"):
            load_plan(self.path)

    def runtime_fixture(self):
        deployment = copy.deepcopy(self.deployment)
        deployment["metadata"]["generation"] = 1
        deployment["status"] = dict(observedGeneration=1, replicas=4, updatedReplicas=4,
                                    readyReplicas=4, availableReplicas=4)
        config = {"kubeconfig": "unused", "context": "unused", "node": "node", "container": "vllm",
                  "priority": {"fixedPowerWatts": 400},
                  "runtimeImage": "vllm@sha256:pinned", "request": {"target": deployment["metadata"],
                                                                 "initialReplicas": 4},
                  "drainDirectory": str(self.root / "drain"), "checkpoint": str(self.root / "checkpoint.json")}
        pods, claims = [], []
        for index in range(4):
            model = copy.deepcopy(self.fixture.template["spec"]["containers"][0])
            model["image"] = config["runtimeImage"]
            pods.append({"metadata": {"uid": str(index), "name": "pod-" + str(index),
                                      "ownerReferences": [{"controller": True, "uid": "rs"}]},
                         "spec": {"nodeName": "node", "containers": [model]},
                         "status": {"podIP": "127.0.0.1", "conditions": [{"type": "Ready", "status": "True"}],
                                    "containerStatuses": [{"name": "vllm", "ready": True, "restartCount": 0,
                                                          "state": {"running": {}},
                                                          "imageID": "docker-pullable://" + config["runtimeImage"]}]}})
            claims.append({"PodUID": str(index), "ContainerName": "vllm",
                           "ResourceName": "nvidia.com/gpu", "DeviceIDs": {"0": ["GPU-" + str(index)]}})
        atomic(config["checkpoint"], {"Data": {"PodDeviceEntries": claims}}, exclusive=True)
        client = Kubernetes(config)
        def get(kind, *args):
            if kind == "replicasets":
                return {"items": [{"metadata": {"uid": "rs", "ownerReferences": [
                    {"controller": True, "uid": "uid"}]}}]}
            return {"items": pods if kind == "pods" else []}
        client.get = get
        client.http = lambda pod, path: ("vllm:num_requests_running 0\nvllm:num_requests_waiting 0\n"
                                        "vllm:generation_tokens_total 10\n")
        return client, deployment, pods, claims

    def test_missing_lease_is_created_once(self):
        client = Kubernetes({"kubeconfig": "unused", "context": "unused", "leaseName": "exclusive-test",
                             "request": {"target": {"namespace": "test", "uid": "uid"}}})
        with patch("energyops_priority_deployment.subprocess.check_output", side_effect=["", "{}"]) as run:
            client.ensure_lease()
        self.assertEqual(run.call_args.args[0][-3:], ["create", "-f", "-"])
        lease = json.loads(run.call_args.kwargs["input"])
        self.assertEqual(lease["metadata"], {"name": "exclusive-test", "annotations": {"energyops/target-uid": "uid"}})
        self.assertEqual(lease["spec"], {"holderIdentity": ""})
        with patch("energyops_priority_deployment.subprocess.check_output",
                   return_value="lease.coordination.k8s.io/exclusive-test\n") as run:
            client.ensure_lease()
        run.assert_called_once()

    def test_actual_guard_checks_ready_gpu_uid_binding_idle_and_original_power(self):
        client, deployment, pods, claims = self.runtime_fixture()
        hardware = "\n".join(f"GPU-{i},400" for i in range(4))
        with patch("energyops_priority_deployment.subprocess.check_output", return_value=hardware):
            client.guard(deployment, True)
            self.assertTrue(client.ready(deployment))
            pods[0]["status"]["conditions"][0]["status"] = "False"
            self.assertFalse(client.ready(deployment))
            with self.assertRaisesRegex(ValueError, "all initial replicas Ready"):
                client.guard(deployment, True)
            pods[0]["status"]["conditions"][0]["status"] = "True"
            claims[0]["PodUID"] = "external"
            atomic(client.config["checkpoint"], {"Data": {"PodDeviceEntries": claims}})
            with self.assertRaisesRegex(ValueError, "GPU budget"):
                client.guard(deployment, True)
            claims[0]["PodUID"] = "0"
            atomic(client.config["checkpoint"], {"Data": {"PodDeviceEntries": claims}})
        with patch("energyops_priority_deployment.subprocess.check_output", return_value=hardware.replace("400", "220")):
            with self.assertRaisesRegex(ValueError, "400W"):
                client.guard(deployment, True)
            client.config.pop("priority")
            client.config["zeusCalibration"] = {"referenceWatts": 220}
            client.guard(deployment, True)

    def test_pending_unassigned_pod_waits_and_external_owner_or_busy_engine_is_rejected(self):
        client, deployment, pods, _ = self.runtime_fixture()
        pods[0]["spec"].pop("nodeName")
        pods[0]["status"] = {}
        with patch("energyops_priority_deployment.subprocess.check_output",
                   return_value="\n".join(f"GPU-{i},400" for i in range(4))):
            client.guard(deployment, False)
            self.assertFalse(client.ready(deployment))
            pods[0]["spec"]["nodeName"] = "foreign"
            with self.assertRaisesRegex(ValueError, "ownership or node"):
                client.guard(deployment, False)
            pods[0]["spec"].pop("nodeName")
            client.http = lambda pod, path: ("vllm:num_requests_running 1\nvllm:num_requests_waiting 0\n"
                                            "vllm:generation_tokens_total 1\n")
            with self.assertRaisesRegex(ValueError, "drained"):
                client.guard(deployment, False)

    def test_keda_discovery_only_accepts_exact_missing_resource_error(self):
        client, deployment, _, _ = self.runtime_fixture()
        original = client.get
        message = 'error: the server doesn\'t have a resource type "scaledobjects"\n'
        def get(kind, *args):
            if kind == "scaledobjects.keda.sh":
                raise subprocess.CalledProcessError(1, "unused", stderr=message)
            return original(kind, *args)
        client.get = get
        with patch("energyops_priority_deployment.subprocess.check_output",
                   return_value="\n".join(f"GPU-{i},400" for i in range(4))):
            client.guard(deployment, True)
            message = 'connection refused: ' + message
            with self.assertRaises(subprocess.CalledProcessError):
                client.guard(deployment, True)

    def test_capability_uses_pinned_manifest_api_and_skips_terminating_pod(self):
        client, deployment, pods, _ = self.runtime_fixture()
        manifest = self.root / "manifest.json"
        atomic(manifest, {"inference": {"api": "chat"}}, exclusive=True)
        client.config["manifest"] = reference(manifest)
        pods[0]["metadata"]["deletionTimestamp"] = "now"
        visited = []
        def http(pod, path):
            visited.append(pod["metadata"]["uid"])
            return json.dumps({"components": {"schemas": {
                "ChatCompletionRequest": {"properties": {"priority": {"type": "integer"}}}}}})
        client.http = http
        client.run = lambda args: "--scheduling-policy {fcfs,priority}"
        self.assertEqual(client.capability(deployment)["prioritySchema"]["type"], "integer")
        self.assertEqual(visited, ["1"])

    def test_cli_without_execute_does_not_construct_online_client(self):
        spec = importlib.util.spec_from_file_location(
            "priority_cli", (Path(__file__).resolve().parents[1] / ("energyops-priority-deployment.py")))
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        with patch("sys.argv", ["tool", "--apply", str(self.path)]), patch.object(
                cli, "Kubernetes", side_effect=AssertionError("online client forbidden")), self.assertRaises(SystemExit):
            cli.main()
        with patch("sys.argv", ["tool", "--check-plan", str(self.path)]), patch.object(
                cli, "Kubernetes", side_effect=AssertionError("online client forbidden")):
            self.assertEqual(cli.main(), 0)


if __name__ == "__main__":
    unittest.main()
