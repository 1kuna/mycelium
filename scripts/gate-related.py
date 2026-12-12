#!/usr/bin/env python3
"""Select changed Go packages, plus canaries for the quick gate."""

import pathlib
import re
import subprocess
import sys


def output(*args):
    return subprocess.check_output(args, text=True).splitlines()


def affected_packages(paths: set[str]) -> set[str]:
    packages = set(output("go", "list", "-f", "{{.ImportPath}}", "./..."))
    packages = {name.removeprefix("mycelium/") for name in packages}
    changed = set()
    for path in paths:
        for directory in pathlib.PurePosixPath(path).parents:
            if str(directory) in packages:
                changed.add(str(directory))
                break
    if paths & {"go.mod", "go.sum"}:
        changed = packages
    if any(path.startswith("skills/") for path in paths):
        changed.update(("skills", "v7/cli"))
    if any(path.startswith(("docs/schemas/", "v7/contract/pinned/")) for path in paths):
        changed.update(("v7/api", "v7/contract", "v7/scenario"))
    return changed & packages


def release_packages(version: str) -> list[str]:
    """Compare the two actual trees, including both sides of a move."""
    commit = version.rpartition("-g")[2]
    if not re.fullmatch("[0-9a-f]{7,40}", commit) or subprocess.run(
            ["git", "cat-file", "-e", commit + "^{commit}"], capture_output=True).returncode:
        return ["./..."]
    paths = output("git", "diff", "--name-only", "--no-renames", commit, "HEAD")
    return sorted("./" + package for package in affected_packages(set(paths)))


def select(base):
    ancestor, = output("git", "merge-base", "HEAD", base)
    paths = set(output("git", "diff", "--name-only", "--no-renames", ancestor))
    paths.update(output("git", "ls-files", "--others", "--exclude-standard"))

    selection = {
        "skills": ".",
        "v7/plan": ".",
        "v7/scenario": "^(TestPlacement|TestRestart|TestScenarioWorker|TestWait|TestJobRepliesSatisfyPinnedSchemas)$",
    }
    for package in affected_packages(paths):
        selection[package] = "."
    if any(path.startswith(("clients/python/", "skills/")) for path in paths):
        selection["@python-client"] = "."
    return sorted(selection.items())


if __name__ == "__main__":
    if sys.argv[1] == "--release":
        for package in release_packages(sys.argv[2]):
            print(package)
    else:
        for package, pattern in select(sys.argv[1]):
            print(f"{package}\t{pattern}")
