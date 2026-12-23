#!/usr/bin/env python3
"""Compare measurements or explicitly export read-only presentation."""

import sys as _sys
from pathlib import Path as _Path
_LIB_DIR = str(_Path(__file__).resolve().parent / 'lib')
if _LIB_DIR not in _sys.path:
    _sys.path.insert(0, _LIB_DIR)

import argparse
import json
from pathlib import Path
import sys

from energyops_fixed_load_comparison import (
    GROUPS, RESIDENT_SCOPE, compare, compare_fixed_load, fixed_load_acquisition_window,
    fixed_load_instant, format_fixed_load_comparison, format_fixed_load_row, paired_statistics,
)
from energyops_fixed_load_visualization import (
    fixed_load_analysis, fixed_load_group_visualization, fixed_load_result_bundle,
    fixed_load_visualization, format_fixed_load_scaling,
)
from energyops_runtime import reason


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--summaries", nargs="+", required=True, help="summary.json files of the runs")
    parser.add_argument("--output", required=True, help="New file")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--fixed-load", action="store_true", help="Compare runs of the experiment groups. Without it, the runs are from energyops-loadgen.py")
    parser.add_argument("--export-only", action="store_true",
                        help="Export a portable result bundle, including a standalone P group; no load or cluster access")
    parser.add_argument("--visualization-output", type=Path, help="Export read-only fixed-load timing/chart JSON")
    args = parser.parse_args()
    if args.export_only:
        if not args.fixed_load or args.visualization_output:
            parser.error("--export-only requires --fixed-load without --visualization-output")
        bundle = fixed_load_result_bundle(args.summaries)
        with Path(args.output).open("x", encoding="utf-8") as handle:
            handle.write(json.dumps(bundle, ensure_ascii=False, indent=2, allow_nan=False) + "\n")
        Path(args.output).chmod(0o600)
        print(json.dumps({"output": args.output, "groups": [
            group["group"] for group in bundle["visualization"]["groups"]]}))
        return 0
    if args.visualization_output and (not args.fixed_load or args.visualization_output == Path(args.output)):
        parser.error("--visualization-output requires --fixed-load and a distinct new output path")
    result = (compare_fixed_load(args.summaries) if args.fixed_load else
              compare([json.loads(Path(p).read_bytes()) for p in args.summaries], args.seed))
    output = Path(args.output)
    with output.open("x", encoding="utf-8") as handle:
        handle.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    output.chmod(0o600)
    print(json.dumps({"output": str(output), "measurementGatesPass": result["measurementGatesPass"],
                      "requestGatesPass": result["requestGatesPass"],
                      "formalConclusionSupported": False}))
    if args.fixed_load:
        print(format_fixed_load_comparison(result))
        if args.visualization_output:
            visualization = fixed_load_visualization(args.summaries)
            with args.visualization_output.open("x", encoding="utf-8") as handle:
                handle.write(json.dumps(visualization, ensure_ascii=False, indent=2) + "\n")
            args.visualization_output.chmod(0o600)
            for group in visualization["groups"]:
                print(format_fixed_load_scaling(group))
    return 0 if result["measurementGatesPass"] and result["requestGatesPass"] else 2



if __name__ == "__main__":
    try:
        sys.exit(main())
    except (OSError, ValueError, KeyError, TypeError) as exc:
        print(reason(exc), file=sys.stderr)
        sys.exit(1)
