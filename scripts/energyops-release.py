#!/usr/bin/env python3
"""Build a release directory from prebuilt binaries and the tracked runtime files.

Only files known to git are copied, so private configurations, results and
installed dependencies cannot end up in a release. The Go modules compiled into
the binaries ask for their license texts to be passed on; these are added.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
# What a user of the binaries needs. Go sources, tests and repository automation stay in git.
CONTENTS = ("scripts", "examples", "deploy", "docs", "showcase-dashboard",
            ":(glob)*.md", "LICENSE", "NOTICE")
TESTS = ("scripts/tests/", "showcase-dashboard/tests/")
# LICENSE, LICENSE.txt, SQLITE-LICENSE, NOTICE, PATENTS and the like
LICENSE_NAME = re.compile(r"(^|[-_.])(licen[cs]e|copying|notice|patents)([-_.]|$)", re.I)


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args], text=True)


def runtime_files():
    names = git("ls-files", "-z", "--", *CONTENTS).split("\0")
    return [name for name in names if name and not name.startswith(TESTS)]


def compiled_packages():
    """List what ends up in the binaries: (module, folder of the module, folder of the package)."""
    template = "{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Dir}}\t{{$.Dir}}{{end}}{{end}}"
    listing = subprocess.check_output(
        ["go", "list", "-deps", "-f", template, "./cmd/..."], cwd=ROOT, text=True,
        env={**os.environ, "GOOS": "linux", "CGO_ENABLED": "0"})
    root = subprocess.check_output(["go", "env", "GOROOT"], cwd=ROOT, text=True).strip()
    return [("go", root, root)] + [tuple(line.split("\t")) for line in listing.splitlines() if line]


def license_texts(packages):
    """Map the license files of the packages to their names in the release.

    A module can hold code from elsewhere with its own license beside it, so every
    folder from the package up to the top of the module counts.
    """
    texts, licensed = {}, set()
    for module, root, folder in packages:
        root, folder = Path(root), Path(folder)
        for parent in (folder, *folder.parents):
            for path in parent.iterdir():
                if path.is_file() and path.suffix != ".go" and LICENSE_NAME.search(path.name):
                    texts[f"{module}/{path.relative_to(root).as_posix()}"] = path
                    licensed.add(module)
            if parent == root:
                break
    missing = sorted({module for module, _, _ in packages} - licensed)
    if missing:
        raise ValueError("no license file found for " + ", ".join(missing))
    return texts


def build(output, binaries, version, licenses):
    output, binaries = Path(output).resolve(), [Path(p).resolve() for p in binaries]
    if (not version.strip() or not all(p.is_file() for p in binaries) or
            "energyops" not in {p.name for p in binaries}):
        raise ValueError("a version and prebuilt binaries including energyops are required")
    if output == ROOT or ROOT in output.parents and output.relative_to(ROOT).parts[0] != "dist":
        raise ValueError("use a new release directory outside the source tree or under dist/")
    output.mkdir(parents=True, exist_ok=False)

    def copy(source, relative):
        destination = output / relative
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        return destination

    for binary in binaries:
        copy(binary, Path("bin") / binary.name).chmod(0o755)
    for name in runtime_files():
        copy(ROOT / name, name)
    for name, source in licenses.items():
        copy(source, Path("third-party-licenses") / name).chmod(0o644)  # read-only in Go's cache
    dashboard = json.loads((ROOT / "showcase-dashboard/package.json").read_bytes())
    manifest = {
        "version": version,
        "sourceRevision": git("rev-parse", "HEAD").strip(),
        "dirtySource": bool(git("status", "--porcelain")),
        "python": ">=3.10",
        "node": dashboard["engines"]["node"],
        "go": re.search(r"^go (\S+)$", (ROOT / "go.mod").read_text(), re.M).group(1),
        "supported": "Linux same-node Docker-CRI/containerd; exclusive GPU per replica",
        "sha256": {p.relative_to(output).as_posix(): hashlib.sha256(p.read_bytes()).hexdigest()
                   for p in sorted(output.rglob("*")) if p.is_file()},
    }
    (output / "release.json").write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path, nargs="+",
                        help="prebuilt binaries for bin/; one of them must be named energyops")
    parser.add_argument("--output", required=True, type=Path,
                        help="new directory outside the source tree or under dist/")
    parser.add_argument("--version", required=True, help="recorded in release.json")
    args = parser.parse_args()
    build(args.output, args.binary, args.version, license_texts(compiled_packages()))
    print(args.output.resolve())


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, subprocess.CalledProcessError) as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)
