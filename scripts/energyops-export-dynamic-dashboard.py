#!/usr/bin/env python3
"""Export finalized dynamic runs to a separate read-only dashboard snapshot."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import math
from pathlib import Path
import signal
import sqlite3
import time
from energyops_export_dynamic_dashboard import export_dynamic_sources, finalized_fingerprint, refresh_export, write_export, write_snapshot


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--additional-root", type=Path, action="append", default=[],
                        help="Also scan this independent archive root without changing existing run IDs; repeat for more projects.")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--watch", action="store_true", help="Refresh finalized archives when their evidence changes.")
    parser.add_argument("--all-formal", action="store_true",
                        help="Include fixed and dynamic completed formal runs; preserve legacy dynamic IDs and deduplicate evidence copies.")
    parser.add_argument("--include-power-priority", action="store_true",
                        help="Opt in to formal Z power optimization and R request-priority runs; excludes Zeus calibration. Use a separate dashboard snapshot.")
    parser.add_argument("--interval", type=float, default=30, help="Seconds between archive scans in watch mode.")
    args = parser.parse_args()
    if not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("--interval must be positive and finite")
    if args.watch:
        def stop(_signal, _frame):
            raise SystemExit(0)
        signal.signal(signal.SIGTERM, stop)
        previous = None
        attempt_cache = {}
        while True:
            try:
                fingerprint = tuple((str(root), finalized_fingerprint(root, all_formal=args.all_formal))
                                    for root in [args.root, *args.additional_root])
                if fingerprint != previous:
                    updated = refresh_export(args.root, args.output, attempt_cache=attempt_cache,
                                             all_formal=args.all_formal,
                                             include_power_priority=args.include_power_priority,
                                             additional_roots=args.additional_root)
                    print(f"Dynamic archive sync: {'updated' if updated else 'unchanged'}.", flush=True)
                    previous = fingerprint
            except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
                print(f"Dynamic archive sync deferred: {error}", flush=True)
            time.sleep(args.interval)
    if args.additional_root:
        data = write_snapshot(export_dynamic_sources(
            [args.root, *args.additional_root], all_formal=args.all_formal,
            include_power_priority=args.include_power_priority), args.output)
    elif args.all_formal or args.include_power_priority:
        from energyops_export_dynamic_dashboard import export_dynamic
        data = write_snapshot(export_dynamic(args.root, all_formal=args.all_formal,
                                            include_power_priority=args.include_power_priority), args.output)
    else:
        data = write_export(args.root, args.output)
    print(f"Exported {len(data['rounds'])} dynamic rounds; {len(data['skipped'])} entries skipped.")


if __name__ == "__main__":
    main()
