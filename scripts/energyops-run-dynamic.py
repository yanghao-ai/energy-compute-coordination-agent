#!/usr/bin/env python3
"""Run one group from a preset file with one command; --check never accesses the cluster."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
from pathlib import Path
import signal
import subprocess
import sys

from energyops_dynamic_launcher import launch, recover_priority
from energyops_runtime import reason


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--group", choices=("P", "A", "K", "W", "Z", "R"))
    parser.add_argument("--presets", type=Path,
                        help="Preset file; see examples/energyops/dynamic-presets.json")
    parser.add_argument("--replicas", type=int, help="Initial replicas; must be prepared in the preset file")
    parser.add_argument("--check", action="store_true", help="Only validate frozen inputs and dependencies, no cluster access")
    parser.add_argument("--recover", type=Path, help="Conditionally restore R using its printed preparation directory")
    args = parser.parse_args()
    if args.recover:
        if args.group or args.replicas or args.check or args.presets:
            parser.error("--recover cannot be combined with --presets, --group, --replicas or --check")
    elif not args.presets or not args.group or args.replicas is None:
        parser.error("--presets, --group and --replicas are required")
    def interrupted(signum, frame):
        raise KeyboardInterrupt("dynamic experiment interrupted")
    previous = signal.signal(signal.SIGTERM, interrupted)
    try:
        if args.recover:
            recover_priority(args.recover.resolve())
            print("R original template and pre-run replicas restored.")
            return 0
        return launch(args.presets.resolve(), args.group, args.replicas, args.check)
    except KeyboardInterrupt:
        print("Cancelled; inspect the printed preparation directory for cleanup/recovery status.", file=sys.stderr)
        return 130
    except BlockingIOError:
        print("Another experiment/recovery owns this target; wait for its cleanup before retrying.", file=sys.stderr)
        return 1
    except subprocess.CalledProcessError as error:
        print(error.stderr or str(error), file=sys.stderr)
        return 1
    except (OSError, ValueError, KeyError, TypeError, TimeoutError) as error:
        print(reason(error), file=sys.stderr)
        return 1
    finally:
        signal.signal(signal.SIGTERM, previous)


if __name__ == "__main__":
    sys.exit(main())
