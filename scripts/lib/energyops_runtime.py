"""Private execution snapshots, independent of the dashboard deployment directory."""

import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess


PRESENTATION = {
    "energyops-compare-groups.py", "energyops-export-fixed-load.py",
    "energyops_fixed_load_visualization.py", "energyops-release.py",
    "energyops_export_dynamic_dashboard.py",
}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def reason(exc):
    """The message for the user. A KeyError alone would print nothing but the name of the field."""
    return f"missing field: {exc}" if isinstance(exc, KeyError) else str(exc)


def lease_name(target_uid):
    """Every run on one Deployment competes for this one Lease."""
    return "energyops-" + hashlib.sha256(target_uid.encode()).hexdigest()[:24]


def source_revision(root):
    """Commit the sources came from; "unknown" for a source archive without git metadata."""
    release = Path(root) / "release.json"
    if release.is_file():
        return json.loads(release.read_bytes())["sourceRevision"]
    try:
        return subprocess.check_output(
            ["git", "-C", str(root), "rev-parse", "HEAD"], text=True, stderr=subprocess.DEVNULL).strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def execution_files(root):
    scripts = Path(root) / "scripts"
    lib = scripts / "lib"
    return (
        sorted(p for p in scripts.glob("energyops*.py") if p.name not in PRESENTATION)
        + sorted(p for p in lib.glob("energyops*.py") if p.name not in PRESENTATION)
        + sorted((lib / "energyops_bench").glob("*.py"))
        + sorted(p for p in (lib / "energyops_aibrix_solver").glob("*")
                 if p.suffix == ".py" or p.name == "NOTICE")
    )


def source_hashes(root, binary, legacy=False):
    paths = (sorted((root / "scripts").glob("energyops-*.py")) +
             sorted((root / "scripts/lib/energyops_bench").glob("*.py"))
             if legacy else execution_files(root))
    return {str(p): digest(p) for p in [*paths, Path(binary)]}


def verify(root):
    root = Path(root).resolve()
    value = json.loads((root / "runtime.json").read_bytes())
    if value.get("version") != "energyops-execution-runtime-v1":
        raise ValueError("unsupported execution runtime")
    for relative, expected in value["executionSHA256"].items():
        path = (root / relative).resolve()
        if root not in path.parents or digest(path) != expected:
            raise ValueError("execution runtime changed: " + relative)
    if set(value["executionSHA256"]) != {
            str(p.relative_to(root)) for p in execution_files(root)} | {"bin/energyops"}:
        raise ValueError("execution runtime file set changed")
    for relative, expected in value.get("sourceWitnessSHA256", {}).items():
        path = (root / relative).resolve()
        if root not in path.parents or digest(path) != expected:
            raise ValueError("runtime source witness changed: " + relative)
    return value


def create(root, binary, output):
    root, binary, output = Path(root).resolve(), Path(binary).resolve(), Path(output).resolve()
    if not binary.is_file() or not os.access(binary, os.X_OK):
        raise ValueError("build/install bin/energyops before preparing a runtime")
    paths = execution_files(root)
    expected = {str(p.relative_to(root)): digest(p) for p in paths}
    expected["bin/energyops"] = digest(binary)
    output.mkdir(parents=True, mode=0o700, exist_ok=False)
    sources = (
        sorted((root / "scripts").glob("energyops*.py"))
        + sorted((root / "scripts/lib").glob("energyops*.py"))
        + sorted((root / "scripts/lib/energyops_bench").glob("*.py"))
        + [p for p in execution_files(root) if p.parent.name == "energyops_aibrix_solver"]
    )
    for source, relative in [(p, p.relative_to(root)) for p in sources] + [(binary, Path("bin/energyops"))]:
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        shutil.copyfile(source, target)
        target.chmod(0o555 if relative == Path("bin/energyops") else 0o444)
    if (expected != {str(p.relative_to(root)): digest(p) for p in execution_files(root)} |
            {"bin/energyops": digest(binary)} or
            any(digest(output / p) != sha for p, sha in expected.items())):
        raise ValueError("execution sources changed while creating the runtime; no experiment was started")
    value = {"version": "energyops-execution-runtime-v1", "sourceRevision": source_revision(root),
             "executionSHA256": expected,
             "presentationSHA256": {str(p.relative_to(output)): digest(p)
                                    for p in list((output / "scripts").glob("*.py"))
                                    + list((output / "scripts/lib").glob("*.py"))
                                    if p.name in PRESENTATION}}
    witnesses = sorted((root / "internal/energyops").glob("*.go"))
    value["sourceWitnessSHA256"] = {}
    for source in witnesses:
        if source.name.endswith("_test.go"):
            continue
        relative = Path("provenance") / source.relative_to(root)
        target = output / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
        target.chmod(0o444)
        value["sourceWitnessSHA256"][str(relative)] = digest(source)
    manifest = output / "runtime.json"
    manifest.write_text(json.dumps(value, indent=2) + "\n")
    manifest.chmod(0o444)
    verify(output)
    return output
