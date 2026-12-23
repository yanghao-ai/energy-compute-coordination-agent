"""Bounded subprocess worker for the unmodified, pinned upstream solver."""

import json
import sys

from energyops_aibrix import verify_solver


def main():
    verify_solver()
    from energyops_aibrix_solver.solver import MelangeSolver
    print(json.dumps(MelangeSolver(*json.load(sys.stdin)).run(), allow_nan=False))


if __name__ == "__main__":
    main()
