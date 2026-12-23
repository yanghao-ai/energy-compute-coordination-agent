import sys as _sys
from pathlib import Path as _Path
_SCRIPTS_DIR = str(_Path(__file__).resolve().parents[1])
if _SCRIPTS_DIR not in _sys.path:
    _sys.path.insert(0, _SCRIPTS_DIR)
_LIB_DIR = str(_Path(__file__).resolve().parents[1] / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import copy
import fcntl
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

import energyops_dynamic_launcher as launcher
from energyops_priority_deployment import Controller, atomic, prepare, process_identity, reference
import test_priority_deployment as fixtures


class PresetTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.binary = self.root / "binary"
        self.binary.write_text("#!/bin/sh\nexit 0\n")
        self.binary.chmod(0o700)
        self.config = {
            "group": "P", "driver": str(self.root / "scripts/driver.py"),
            "formalTrace": reference(self.binary),
            "request": {"initialReplicas": 3, "allowedReplicas": [1, 2, 3, 4],
                        "runID": "old", "traceID": "old", "observation": {"old": True}},
            "dynamic": {"arrivalMode": "poisson", "qpsStages": [{}] * 24},
            "protocol": {"measurement": 720_000_000_000, "drain": 30_000_000_000},
        }
        for key in ("profile", "manifest", "lifecycleScript"):
            self.config[key] = reference(self.binary)
        self.input = self.root / "input.json"
        self.input.write_text(json.dumps(self.config))
        self.presets = {
            "version": "energyops-manual-dynamic-presets-v1", "project": str(self.root),
            "binary": reference(self.binary), "formalTrace": self.config["formalTrace"],
            "groups": {"P": {"python": str(self.binary), "inputs": {"3": reference(self.input)}}},
        }
        self.path = self.root / "presets.json"
        self.path.write_text(json.dumps(self.presets))

    def test_matching_preset_preserves_arrivals_and_fresh_input_does_not_reuse_old_observation(self):
        _, config, _, python, env = launcher.load_preset(self.path, "P", 3)
        live = launcher.fresh_input(config, "new", 1800)
        self.assertEqual(live["dynamic"], self.config["dynamic"])
        self.assertEqual(live["formalTrace"], self.config["formalTrace"])
        self.assertEqual(live["request"]["observation"], {})
        self.assertEqual(live["request"]["traceID"], "")
        self.assertEqual(live["request"]["runID"], "new")
        self.assertTrue(live["executionEnabled"])
        self.assertNotIn("validUntil", config)
        self.assertTrue(env["PATH"].startswith(str(python.parent)))

    def test_changed_input_or_binary_is_refused(self):
        self.input.write_text("{}")
        with self.assertRaisesRegex(ValueError, "reference changed"):
            launcher.load_preset(self.path, "P", 3)
        self.input.write_text(json.dumps(self.config))
        self.binary.write_text("changed binary")
        with self.assertRaisesRegex(ValueError, "binary changed"):
            launcher.load_preset(self.path, "P", 3)

    def test_replica_mismatch_is_not_silently_overridden(self):
        self.config["request"]["initialReplicas"] = 4
        self.input.write_text(json.dumps(self.config))
        self.presets["groups"]["P"]["inputs"]["3"] = reference(self.input)
        self.path.write_text(json.dumps(self.presets))
        with self.assertRaisesRegex(ValueError, "frozen"):
            launcher.load_preset(self.path, "P", 3)

    def test_explicit_P1_P2_derivation_changes_only_initial_count(self):
        self.presets["groups"]["P"]["initialReplicaTemplates"] = {"1": "3", "2": "3"}
        self.path.write_text(json.dumps(self.presets))
        for replicas in (1, 2):
            _, config, _, _, _ = launcher.load_preset(self.path, "P", replicas)
            expected = copy.deepcopy(self.config)
            expected["request"]["initialReplicas"] = replicas
            self.assertEqual(config, expected)
        self.assertEqual(json.loads(self.input.read_text()), self.config)

    def test_preset_file_may_declare_another_experiment_window_shared_by_its_groups(self):
        self.presets["experiment"] = {"qpsStages": 2, "measurementSeconds": 300,
                                      "drainSeconds": 20, "grantSeconds": 900}
        self.path.write_text(json.dumps(self.presets))
        with self.assertRaisesRegex(ValueError, "shared by its groups"):
            launcher.load_preset(self.path, "P", 3)
        self.config["dynamic"]["qpsStages"] = [{}] * 2
        self.config["protocol"] = {"measurement": 300_000_000_000, "drain": 20_000_000_000}
        self.input.write_text(json.dumps(self.config))
        self.presets["groups"]["P"]["inputs"]["3"] = reference(self.input)
        self.path.write_text(json.dumps(self.presets))
        presets, _, _, _, _ = launcher.load_preset(self.path, "P", 3)
        self.assertEqual(presets["experiment"]["grantSeconds"], 900)
        for invalid in ({"measurementSeconds": 0}, {"seconds": 300}):
            self.presets["experiment"] = invalid
            self.path.write_text(json.dumps(self.presets))
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, "positive integers"):
                launcher.load_preset(self.path, "P", 3)

    def test_declared_power_threshold_must_match_the_frozen_input(self):
        self.config.update(group="W", nativePower={"threshold": 300})
        self.input.write_text(json.dumps(self.config))
        group = {"python": str(self.binary), "inputs": {"3": reference(self.input)}}
        self.presets["groups"] = {"W": group}
        for threshold in (None, 300):
            if threshold is not None:
                group["powerThreshold"] = threshold
            self.path.write_text(json.dumps(self.presets))
            launcher.load_preset(self.path, "W", 3)
        group["powerThreshold"] = 500
        self.path.write_text(json.dumps(self.presets))
        with self.assertRaisesRegex(ValueError, "power threshold"):
            launcher.load_preset(self.path, "W", 3)

    def test_missing_or_unauthorized_initial_count_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no qualified preset"):
            launcher.load_preset(self.path, "P", 1)
        self.presets["groups"]["P"]["initialReplicaTemplates"] = {"1": "3"}
        self.config["request"]["allowedReplicas"] = [2, 3, 4]
        self.input.write_text(json.dumps(self.config))
        self.presets["groups"]["P"]["inputs"]["3"] = reference(self.input)
        self.path.write_text(json.dumps(self.presets))
        with self.assertRaisesRegex(ValueError, "outside"):
            launcher.load_preset(self.path, "P", 1)

    def test_check_never_constructs_cluster_client_or_runs_an_experiment(self):
        with patch.object(launcher, "validate") as validate, \
                patch.object(launcher, "Kubernetes") as client, \
                patch.object(launcher, "run_experiment") as run:
            self.assertEqual(launcher.launch(self.path, "P", 3, check=True), 0)
        validate.assert_called_once()
        client.assert_not_called()
        run.assert_not_called()

    def test_W_does_not_start_without_its_power_metric(self):
        self.config.update(group="W", nativePower={"threshold": 300})
        self.config["request"]["target"] = {"uid": "target"}
        self.input.write_text(json.dumps(self.config))
        self.presets["groups"] = {"W": {"python": str(self.binary), "inputs": {"3": reference(self.input)}}}
        self.path.write_text(json.dumps(self.presets))
        with patch.object(launcher, "validate"), patch.object(launcher, "run_experiment", return_value=0) as run, \
                patch("energyops_power_metrics.precheck") as precheck:
            precheck.side_effect = RuntimeError("incomplete target power window")
            with self.assertRaisesRegex(ValueError, "before the run: incomplete target power window"):
                launcher.launch(self.path, "W", 3)
            run.assert_not_called()
            precheck.side_effect, precheck.return_value = None, {"sumWatts": 500}
            self.assertEqual(launcher.launch(self.path, "W", 3), 0)
            run.assert_called_once()

    def test_cli_requires_replica_choice_and_distinguishes_run_from_check(self):
        spec = importlib.util.spec_from_file_location(
            "dynamic_launcher_cli", launcher.ROOT / "scripts/energyops-run-dynamic.py")
        cli = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cli)
        for check in (False, True):
            args = ["tool", "--presets", str(self.path), "--group", "P", "--replicas", "3"] + (
                ["--check"] if check else [])
            with patch.object(sys, "argv", args), patch.object(cli, "launch", return_value=0) as run:
                self.assertEqual(cli.main(), 0)
                self.assertEqual(run.call_args.args[1:], ("P", 3, check))
        for args in (["--presets", str(self.path), "--group", "P"], ["--group", "P", "--replicas", "3"]):
            with patch.object(sys, "argv", ["tool", *args]), patch.object(cli, "launch") as run:
                with self.assertRaises(SystemExit):
                    cli.main()
                run.assert_not_called()

    def test_failed_configuration_or_strategy_dependency_stops_before_execution(self):
        directory = self.root / "checks"
        directory.mkdir()
        with patch.object(launcher.subprocess, "run", return_value=types.SimpleNamespace(
                returncode=1, stdout="", stderr="invalid input")):
            with self.assertRaisesRegex(ValueError, "configuration validation"):
                launcher.validate(self.config, self.binary, self.binary, {}, directory)
        directory = self.root / "dependencies"
        directory.mkdir()
        self.config["group"] = "A"
        responses = [types.SimpleNamespace(returncode=0, stdout='{"realAccess":false}', stderr=""),
                     types.SimpleNamespace(returncode=1, stdout="", stderr="missing pulp")]
        with patch.object(launcher.subprocess, "run", side_effect=responses):
            with self.assertRaisesRegex(ValueError, "missing pulp"):
                launcher.validate(self.config, self.binary, self.binary, {}, directory)

    def test_strategy_check_imports_the_modules_shipped_beside_the_driver(self):
        library = self.root / "scripts/lib"
        library.mkdir(parents=True)
        (library / "energyops_priority.py").write_text(
            "def validate_config(config):\n    assert config['group'] == 'R'\n")
        self.config["group"] = "R"
        self.binary.write_text("#!/bin/sh\necho '{\"realAccess\":false}'\n")
        launcher.validate(self.config, self.binary, Path(sys.executable), {}, self.root)
        self.assertEqual(json.loads((self.root / "dependencies.json").read_text())["returncode"], 0)

    def bound_r_config(self):
        self.config.update(group="R", priority={"router": "priority"}, binding=reference(self.binary),
                           rebindingBaseline=reference(self.input))
        return self.config

    def test_R_is_checked_with_the_binding_of_the_original_template_before_its_engine_exists(self):
        config = self.bound_r_config()
        with patch.object(launcher.subprocess, "run", return_value=types.SimpleNamespace(
                returncode=0, stdout='{"realAccess":false}', stderr="")) as run:
            launcher.validate(config, self.binary, self.binary, {}, self.root)
        go, strategy = (json.loads(Path(call.args[0][index]).read_text())
                        for call, index in zip(run.call_args_list, (3, 3)))
        self.assertEqual(go, {**{k: v for k, v in config.items() if k != "priority"}, "group": "F"})
        self.assertEqual(strategy, config)

    def test_R_without_a_rebinding_baseline_is_refused_before_any_check_or_rollout(self):
        config = self.bound_r_config()
        del config["rebindingBaseline"]
        with patch.object(launcher.subprocess, "run") as run, \
                self.assertRaisesRegex(ValueError, "rebindingBaseline"):
            launcher.validate(config, self.binary, self.binary, {}, self.root)
        run.assert_not_called()

    def test_failed_priority_binding_reports_the_reason(self):
        with patch.object(launcher.subprocess, "run", return_value=types.SimpleNamespace(
                returncode=1, stdout="", stderr="deployment is not equivalent")), \
                self.assertRaisesRegex(ValueError, "not equivalent"):
            launcher.bind_priority(self.bound_r_config(), self.binary, {}, self.root)

    def test_zero_coordinator_exit_does_not_hide_failed_slo(self):
        output, preparation = self.root / "run", self.root / "setup"
        preparation.mkdir()
        def run_live(*args):
            output.mkdir()
            (output / "summary.json").write_text(json.dumps({
                "chainPass": True, "energyValid": True, "cleanupComplete": True, "sloPass": False}))
            return 0
        runner = types.SimpleNamespace(run_live=run_live)
        spec = types.SimpleNamespace(loader=Mock())
        with patch.object(launcher.importlib.util, "spec_from_file_location", return_value=spec), \
                patch.object(launcher.importlib.util, "module_from_spec", return_value=runner), \
                patch.object(launcher, "source_hashes", return_value={"binary": "hash"}), \
                patch.object(launcher.subprocess, "check_output", return_value="revision\n"):
            self.assertEqual(launcher.run_experiment(
                self.config, self.binary, {}, output, preparation, 1800), 2)
        self.assertFalse(json.loads((preparation / "result.json").read_text())["sloPass"])


class ReplicaTests(unittest.TestCase):
    def setUp(self):
        self.fixture = fixtures.DeploymentTests()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.root = self.fixture.root
        config = json.loads((self.root / "input.pending.json").read_bytes())
        config["request"].update(initialReplicas=3, allowedReplicas=[3])
        atomic(self.root / "three.input.json", config, exclusive=True)
        atomic(self.root / "three.preparation.json", {
            "version": "energyops-native-priority-preparation-v1", "group": "R",
            "input": reference(self.root / "three.input.json")}, exclusive=True)
        before = copy.deepcopy(self.fixture.deployment)
        planned = copy.deepcopy(before)
        planned["spec"]["replicas"] = 3
        self.before = before
        self.plan = self.root / "three.plan.json"
        prepare(self.root / "three.preparation.json", planned, self.plan)
        self.client = fixtures.FakeKubernetes(before)
        self.client.config = config

    def transition(self, restoring=False):
        return launcher.ReplicaTransition(
            self.plan, self.root / ("restore.json" if restoring else "scale.json"),
            self.before, self.client, restoring, pause=lambda _: None)

    def test_replica_preparation_and_restoration_only_change_count_and_release_lease(self):
        self.transition().run("transition")
        self.assertEqual(self.client.deployment["spec"]["replicas"], 3)
        self.transition(True).run("transition")
        self.assertEqual(self.client.deployment["spec"], self.before["spec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        for kind, row in self.client.writes:
            if kind == "deployment":
                expected = copy.deepcopy(self.before["spec"])
                expected["replicas"] = row["spec"]["replicas"]
                self.assertEqual(row["spec"], expected)

    def test_foreign_spec_and_busy_engine_are_refused_without_scaling(self):
        self.client.busy = True
        with self.assertRaisesRegex(ValueError, "busy"):
            self.transition().run("transition")
        self.assertFalse(any(kind == "deployment" for kind, _ in self.client.writes))
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        self.client.busy = False
        self.client.deployment["spec"]["template"]["foreign"] = True
        with self.assertRaisesRegex(ValueError, "foreign"):
            launcher.ReplicaTransition(self.plan, self.root / "foreign.json", self.before,
                                       self.client).run("transition")
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_lost_scale_response_is_reconciled_and_original_count_is_restored(self):
        def lost(client):
            client.after_patch = None
            raise OSError("response lost")
        self.client.after_patch = lost
        with self.assertRaisesRegex(OSError, "response lost"):
            self.transition().run("transition")
        self.assertEqual(self.client.deployment["spec"], self.before["spec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_foreign_change_during_scale_never_gets_overwritten_as_recovery(self):
        def foreign(client):
            client.before_patch = None
            client.deployment["spec"]["template"]["foreign"] = True
            client.deployment["metadata"]["resourceVersion"] = "99"
        self.client.before_patch = foreign
        control = self.transition()
        with self.assertRaisesRegex(ValueError, "conflict"):
            control.run("transition")
        self.assertEqual(control.state["phase"], "recovery-failed")
        self.assertTrue(self.client.lease["spec"]["holderIdentity"])
        self.assertTrue(self.client.deployment["spec"]["template"]["foreign"])

    def test_failed_R_experiment_still_restores_template_and_pre_run_count(self):
        config = copy.deepcopy(self.client.config)
        events = []
        control = Mock()
        control.run.side_effect = lambda action: events.append(action)
        with patch.object(launcher, "load_preset", return_value=(
                {"project": str(self.root), "experiment": launcher.EXPERIMENT}, config,
                self.root / "three.input.json",
                self.root / "three.input.json", {})), \
                patch.object(launcher, "validate"), \
                patch.object(launcher, "prepare_priority", return_value=(self.plan, self.before)), \
                patch.object(launcher, "Kubernetes", return_value=self.client), \
                patch.object(launcher, "Controller", return_value=control), \
                patch.object(launcher, "ReplicaTransition", return_value=control), \
                patch.object(launcher, "run_experiment", side_effect=ValueError("formal failed")), \
                patch.object(launcher, "restore_priority", side_effect=lambda path: events.append("restore")):
            with self.assertRaisesRegex(ValueError, "formal failed"):
                launcher.launch(self.root / "three.input.json", "R", 3)
        self.assertEqual(events, ["transition", "apply", "restore"])

    def test_R_binds_the_priority_engine_after_the_rollout_and_runs_with_that_binding(self):
        original = reference(self.root / "three.input.json")
        config = {**copy.deepcopy(self.client.config), "binding": original, "rebindingBaseline": original}
        events, control = [], Mock()
        control.run.side_effect = events.append

        def bind(command, **kwargs):
            self.assertEqual(command[1], "fixed-load-bind")
            value = json.loads(Path(command[command.index("-input") + 1]).read_text())
            self.assertEqual((value["group"], value["priority"]), ("R", config["priority"]))
            self.assertNotIn("binding", value)
            Path(command[command.index("-output") + 1]).write_text("{}")
            events.append("bind")
            return types.SimpleNamespace(returncode=0, stdout="", stderr="")

        def run(value, binary, env, output, directory, grant_seconds):
            self.assertEqual(value["binding"], reference(directory / "binding.json"))
            self.assertEqual({**value, "binding": original}, config)
            events.append("run")
            return 0

        with patch.object(launcher, "load_preset", return_value=(
                {"project": str(self.root), "experiment": launcher.EXPERIMENT}, config,
                self.root / "three.input.json", self.root / "three.input.json", {})), \
                patch.object(launcher, "validate"), \
                patch.object(launcher, "prepare_priority", return_value=(self.plan, self.before)), \
                patch.object(launcher, "Kubernetes", return_value=self.client), \
                patch.object(launcher, "Controller", return_value=control), \
                patch.object(launcher, "ReplicaTransition", return_value=control), \
                patch.object(launcher.subprocess, "run", side_effect=bind), \
                patch.object(launcher, "run_experiment", side_effect=run), \
                patch.object(launcher, "restore_priority", side_effect=lambda path: events.append("restore")):
            self.assertEqual(launcher.launch(self.root / "three.input.json", "R", 3), 0)
        self.assertEqual(events, ["transition", "apply", "bind", "run", "restore"])

    def test_complete_R_flow_restores_original_template_strategy_and_four_replicas(self):
        directory = self.root / "complete"
        directory.mkdir()
        config = copy.deepcopy(self.client.config)
        with patch.object(launcher, "Kubernetes", return_value=self.client):
            plan, before = launcher.prepare_priority(config, directory, self.client)
        launcher.ReplicaTransition(plan, directory / "prepare-count.json", before,
                                   self.client, pause=lambda _: None).run("transition")
        Controller(plan, directory / "priority-operation.json", self.client,
                   1800, 900, pause=lambda _: None).run("apply")
        self.assertEqual(self.client.deployment["spec"]["replicas"], 3)
        self.assertIn("--scheduling-policy",
                      self.client.deployment["spec"]["template"]["spec"]["containers"][0]["args"])
        launcher.restore_priority(directory, client_factory=lambda config: self.client)
        self.assertEqual(self.client.deployment["spec"], self.before["spec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")
        self.assertTrue(json.loads((directory / "restoration.json").read_text())["originalSpecRestored"])

    def test_interrupted_replica_journal_can_be_recovered_but_live_coordinator_is_refused(self):
        self.client.deployment["spec"]["replicas"] = 3
        journal = self.root / "interrupted.json"
        state = {"version": "energyops-priority-deployment-v1", "plan": reference(self.plan),
                 "phase": "replica-write-intent", "writeAttempted": True,
                 "leaseOwner": "priority-rollout/interrupted", "coordinator": process_identity(),
                 "coordinatorActive": True}
        atomic(journal, state, exclusive=True)
        self.client.lease["spec"]["holderIdentity"] = state["leaseOwner"]
        with self.assertRaisesRegex(ValueError, "still alive"):
            launcher.ReplicaTransition(self.plan, journal, self.before, self.client,
                                       restoring=True, resume=True).run("transition")
        self.assertEqual(self.client.deployment["spec"]["replicas"], 3)
        state["coordinatorActive"] = False
        atomic(journal, state)
        launcher.ReplicaTransition(self.plan, journal, self.before, self.client,
                                   restoring=True, resume=True, pause=lambda _: None).run("transition")
        self.assertEqual(self.client.deployment["spec"], self.before["spec"])
        self.assertEqual(self.client.lease["spec"]["holderIdentity"], "")

    def test_recovery_does_not_interrupt_a_live_one_command_run(self):
        project = self.root / "project"
        directory = project / "runs/preparation/manual-r"
        directory.mkdir(parents=True)
        atomic(directory / "invocation.json", {
            "group": "R", "executeAuthorized": True,
            "output": str(project / "runs/dynamic/manual-r")}, exclusive=True)
        lock_dir = project / "runs/preparation/.manual-locks"
        lock_dir.mkdir()
        with (lock_dir / "uid.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with patch.object(launcher, "load_plan", return_value=(
                    {}, self.client.config)), patch.object(launcher, "restore_priority") as restore:
                with self.assertRaises(BlockingIOError):
                    launcher.recover_priority(directory)
                restore.assert_not_called()


if __name__ == "__main__":
    unittest.main()
