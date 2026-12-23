#!/usr/bin/env python3
"""Prepare, explicitly deploy, or conditionally restore the native priority engine configuration."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import json
from pathlib import Path
import sys

from energyops_priority_deployment import Controller, Kubernetes, load_plan, prepare
from energyops_runtime import reason


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    actions = parser.add_mutually_exclusive_group(required=True)
    actions.add_argument("--prepare", type=Path, help="preparation.json; local files only")
    actions.add_argument("--check-plan", type=Path, help="Validate a plan without cluster access")
    actions.add_argument("--apply", type=Path, help="Frozen deployment-plan.json; requires --execute")
    actions.add_argument("--restore", type=Path, help="Same frozen plan and its persisted operation journal")
    parser.add_argument("--deployment-snapshot", type=Path)
    parser.add_argument("--output", type=Path, help="New plan file for preparation")
    parser.add_argument("--rollout-strategy", choices=("RollingUpdate", "Recreate"),
                        help="Freeze temporary strategy during --prepare; Recreate entails full service downtime")
    parser.add_argument("--journal", type=Path, help="New apply journal, or existing journal for recovery")
    parser.add_argument("--grant-seconds", type=int, help="Time limit of the whole operation, 900 to 3600")
    parser.add_argument("--timeout-seconds", type=int,
                        help="Longest restart; defaults to the ready timeout of all replicas together, at least 900")
    parser.add_argument("--execute", action="store_true", help="Authorize actual target Deployment and Lease writes")
    args = parser.parse_args()
    try:
        if args.prepare:
            if args.execute or not args.deployment_snapshot or not args.output or args.journal:
                parser.error("--prepare requires local --deployment-snapshot and new --output, never --execute")
            value = prepare(args.prepare.resolve(), json.loads(args.deployment_snapshot.read_bytes()),
                            args.output.resolve(), args.rollout_strategy or "RollingUpdate")
            print(json.dumps({"prepared": True, "target": value["target"],
                              "executionEnabled": False, "onlineReads": False, "deploymentModified": False}))
            return 0
        if args.rollout_strategy:
            parser.error("--rollout-strategy is only allowed during offline --prepare; execution uses the pinned plan")
        if args.check_plan:
            if args.execute:
                parser.error("--check-plan is offline and does not accept --execute")
            value, _ = load_plan(args.check_plan.resolve())
            print(json.dumps({"validated": True, "target": value["target"], "onlineReads": False,
                              "deploymentModified": False}))
            return 0
        if not args.execute or not args.journal or args.grant_seconds is None:
            parser.error("--apply/--restore requires explicit --execute, --journal and --grant-seconds")
        path = (args.apply or args.restore).resolve()
        _, config = load_plan(path)
        controller = Controller(path, args.journal.resolve(), Kubernetes(config), args.grant_seconds,
                                args.timeout_seconds)
        controller.run("apply" if args.apply else "restore")
        print(json.dumps({"phase": controller.state["phase"], "journal": str(controller.journal),
                          "inferenceRequests": 0, "powerWrites": 0}))
        return 0
    except (OSError, ValueError, KeyError, TypeError, StopIteration, TimeoutError) as exc:
        parser.exit(1, reason(exc) + "\n")
    except KeyboardInterrupt:
        parser.exit(130, "interrupted; conditional recovery attempted, inspect the persisted journal\n")


if __name__ == "__main__":
    sys.exit(main())
