"""Shared-QPS energy matrix after bounded capacity discovery."""
import csv
import io

from . import efficiency


def validate(config):
    from .experiment import finite, require
    matrix, search = config["energyMatrix"], config.get("capacitySearch")
    require(search is not None, "energyMatrix requires capacitySearch")
    require(isinstance(matrix, dict) and set(matrix) <= {"additionalQPS"},
            "energyMatrix only accepts additionalQPS")
    rates = matrix.get("additionalQPS", [])
    require(isinstance(rates, list) and all(finite(q) and search["minQPS"] <= q <= search["maxQPS"]
                                          for q in rates) and rates == sorted(set(rates)),
            "additionalQPS must be increasing unique rates within the authorized search bounds")
    layouts, protocol = config["layouts"], config["protocol"]
    require(len({layout["replicas"] for layout in layouts}) == len(layouts),
            "energyMatrix requires one layout per replica count")
    search_points = len(layouts) * search["maxTrialsPerLayout"]
    adjacent = 2 * max(0, len(layouts) - 1) if search.get("verifyAdjacent", False) else 0
    matrix_points = len(layouts) * (search_points + len(rates))
    require((search_points + adjacent + matrix_points) * protocol["repeats"] <= protocol["maxCells"],
            "capacity search plus worst-case energy matrix repeats exceeds maxCells")


def plan(config, summaries, pairs, indexed):
    from .capacity import classify
    by_name = {s["layout"]["name"]: s for s in summaries}
    sources = {name: list(summary["trials"]) for name, summary in by_name.items()}
    for pair in pairs:
        for side in ("source", "target"):
            refs = pair[side + "Cells"]
            if refs:
                first = indexed[refs[0]]
                sources[first["layout"]].append({
                    "index": first["trial"], "phase": first["phase"], "qps": first["qps"],
                    "cells": refs, "status": classify([indexed[r]["status"] for r in refs],
                                                     config["protocol"]["repeats"])})
    rates = sorted(set(config["energyMatrix"].get("additionalQPS", [])) |
                   {trial["qps"] for summary in summaries for trial in summary["trials"]})
    cells = []
    for index, qps in enumerate(rates):
        for summary in sorted(summaries, key=lambda s: s["layout"]["replicas"]):
            name, bounds = summary["layout"]["name"], summary["capacity"]
            lower, upper = bounds["lowerConfirmedQPS"], bounds["upperConfirmedRejectedQPS"]
            trials = sources[name]
            contradictory = any(
                (t["status"] == "pass" and upper is not None and t["qps"] >= upper)
                or (t["status"] == "rejected" and lower is not None and t["qps"] <= lower)
                for t in trials)
            reusable = next((t for t in trials if t["qps"] == qps and
                             efficiency.point_for(config, t, indexed)["calibrationValid"]), None)
            if contradictory:
                status, reason = "capacity-unconfirmed", "contradictory repeated capacity evidence"
            elif upper is not None and qps >= upper:
                status, reason = "out-of-capacity", "at or above confirmed rejection; local monotonicity assumed"
            elif reusable is not None:
                status, reason = "reuse", "qualified repeats from this sealed run"
            elif lower is not None and qps <= lower:
                status, reason = "measure", "within confirmed passing lower bound"
            else:
                status, reason = "capacity-unconfirmed", "no confirmed passing bound covers this QPS"
            cells.append({"layout": name, "replicas": summary["layout"]["replicas"], "qps": qps,
                          "index": index, "status": status, "reason": reason,
                          "cells": reusable["cells"] if status == "reuse" else []})
    return cells


def report(config, specs, entries, summaries, indexed):
    from .capacity import classify
    selected = {s["layout"]["name"]: {t["qps"]: t for t in s["trials"]} for s in summaries}
    rows = {}
    for spec, entry in zip(specs, entries):
        status, refs = spec["status"], entry["cells"]
        point = None
        if refs:
            first = indexed[refs[0]]
            trial = {"index": first["trial"], "phase": first["phase"], "qps": first["qps"],
                     "cells": refs, "status": classify([indexed[r]["status"] for r in refs],
                                                     config["protocol"]["repeats"])}
            selected[spec["layout"]][spec["qps"]] = trial
            point = efficiency.point_for(config, trial, indexed)
            status = ("not-run" if all(indexed[r]["status"] == "not-run" for r in refs) else
                      "measured" if point["calibrationValid"] else
                      "slo-or-queue-rejected" if trial["status"] == "rejected" else
                      "inconclusive" if trial["status"] == "inconclusive" else "invalid")
        elif status == "measure":
            status = "not-run"
        rows.setdefault(spec["qps"], []).append({
            "layout": spec["layout"], "replicas": spec["replicas"], "status": status,
            "reason": entry["stopReason"] or spec["reason"],
            "reused": spec["status"] == "reuse", "cells": refs,
            "invalidReasons": point["invalidReasons"] if point else [],
            "joulesPerOutputToken": point["joulesPerOutputToken"] if point else None,
            "tokensPerJoule": point["tokensPerJoule"] if point else None})
    for summary in summaries:
        summary["calibrationTrials"] = list(selected[summary["layout"]["name"]].values())
    return {
        "version": "energyops-energy-matrix-v1",
        "qps": list(rows),
        "layouts": [{"name": s["layout"]["name"], "replicas": s["layout"]["replicas"],
                     "capacity": s["capacity"]}
                    for s in sorted(summaries, key=lambda s: s["layout"]["replicas"])],
        "rows": [{"qps": qps, "cells": cells} for qps, cells in rows.items()],
        "complete": bool(rows) and all(c["status"] in ("measured", "out-of-capacity")
                                      for cells in rows.values() for c in cells),
        "interpolation": "none", "qpsScope": "total-across-layout-endpoints",
        "capacityPolicy": "confirmed passing lower / rejected upper; local monotonicity; no predicted admission"}


def csv_text(matrix):
    labels = {"out-of-capacity": "out of capacity", "capacity-unconfirmed": "capacity unconfirmed",
              "not-run": "not run", "invalid": "invalid", "inconclusive": "inconclusive",
              "slo-or-queue-rejected": "SLO or queue rejected"}
    stream = io.StringIO(newline="")
    writer = csv.writer(stream)
    writer.writerow(["total QPS"] + [f'replicas={layout["replicas"]}' for layout in matrix["layouts"]])
    for row in matrix["rows"]:
        writer.writerow([row["qps"]] + [
            f'{cell["joulesPerOutputToken"]:.9g} J/token' if cell["status"] == "measured"
            else labels[cell["status"]] for cell in row["cells"]])
    return stream.getvalue()
