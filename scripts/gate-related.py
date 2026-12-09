#!/usr/bin/env python3
"""Select changed Go packages and the v7 consumer and worker canaries."""

import pathlib
import subprocess
import sys


def output(*args):
    return subprocess.check_output(args, text=True).splitlines()


def select(base):
    ancestor, = output("git", "merge-base", "HEAD", base)
    paths = set(output("git", "diff", "--name-only", ancestor))
    paths.update(output("git", "ls-files", "--others", "--exclude-standard"))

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

    selection = {
        "skills": ".",
        "v7/plan": ".",
        "v7/scenario": "^(TestPlacement|TestRestart|TestScenarioWorker|TestWait|TestJobRepliesSatisfyPinnedSchemas)$",
    }
    for package in changed & packages:
        selection[package] = "."
    if any(path.startswith(("clients/python/", "skills/")) for path in paths):
        selection["@python-client"] = "."
    return sorted(selection.items())


if __name__ == "__main__":
    for package, pattern in select(sys.argv[1]):
        print(f"{package}\t{pattern}")
