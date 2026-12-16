#!/usr/bin/env python3
"""Select changed Go packages, plus canaries for the quick gate."""

import json
import os
import pathlib
import re
import subprocess
import sys


def output(*args, env=None):
    return subprocess.check_output(args, text=True, env=env).splitlines()


def affected_packages(paths: set[str], packages: set[str]) -> set[str]:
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


def test_files(target):
    env = dict(os.environ, GOOS=target, GOARCH="amd64" if target == "windows" else "arm64",
               CGO_ENABLED="1" if target == "darwin" else "0")
    template = '{{.ImportPath}} {{join .TestGoFiles " "}} {{join .XTestGoFiles " "}}'
    packages = {}
    for line in output("go", "list", "-f", template, "./...", env=env):
        name, *files = line.split()
        packages[name.removeprefix("mycelium/")] = set(files)
    if not packages:
        raise ValueError(f"go list reported no packages for {target}")
    return packages


def release_packages(version: str):
    """Run common tests on the signer and Linux-specific tests on Linux."""
    darwin, linux = test_files("darwin"), test_files("linux")
    changed = set(darwin) | set(linux)
    commit = version.rpartition("-g")[2]
    if re.fullmatch("[0-9a-f]{7,40}", commit) and subprocess.run(
            ["git", "cat-file", "-e", commit + "^{commit}"], capture_output=True).returncode == 0:
        paths = output("git", "diff", "--name-only", "--no-renames", commit, "HEAD")
        changed = affected_packages(set(paths), changed)
    selected = {"darwin": [], "linux": {}, "windows": [], "no_tests": []}
    for name in sorted(changed):
        local, remote = darwin.get(name, set()), linux.get(name, set())
        if local:
            selected["darwin"].append("./" + name)
        if remote - local:
            selected["linux"]["./" + name] = sorted(remote - local)
        if not local and not remote:
            if not any(pathlib.Path(name).glob("*_test.go")):
                selected["no_tests"].append("./" + name)
            elif test_files("windows").get(name):
                selected["windows"].append("./" + name)
            else:
                raise ValueError(f"{name} has tests but none build on a release platform")
    return selected



def pr_packages(base):
    """Select whole common suites from the PR merge tree's Go changes."""
    paths = output("git", "diff", "--name-only", "--no-renames", base, "HEAD")
    if not paths or any(not path.endswith(".go") for path in paths):
        return None
    env = dict(os.environ, GOOS="linux", GOARCH="amd64")
    template = '{{.ImportPath}}|{{join .Imports " "}}|{{join .TestImports " "}}|{{join .XTestImports " "}}'
    imports = {}
    for line in output("go", "list", "-f", template, "./...", env=env):
        name, *deps = line.split("|")
        imports[name] = set(" ".join(deps).split())

    sources, tests = set(), set()
    for path in paths:
        package = "mycelium/" + str(pathlib.PurePosixPath(path).parent)
        if package not in imports:
            return None
        if path.endswith("_test.go"):
            tests.add(package)
        else:
            sources.add(package)
    if sources:
        # Scenario and dev also exercise behavior through subprocesses.
        tests.update(("mycelium/v7/scenario", "mycelium/v7/dev"))
        while True:
            dependent = {name for name, deps in imports.items() if deps & sources}
            if dependent <= sources:
                break
            sources.update(dependent)
    return sorted(name.removeprefix("mycelium/") for name in sources | tests)


def select(base):
    ancestor, = output("git", "merge-base", "HEAD", base)
    paths = set(output("git", "diff", "--name-only", "--no-renames", ancestor))
    paths.update(output("git", "ls-files", "--others", "--exclude-standard"))

    selection = {
        "skills": ".",
        "v7/plan": ".",
        "v7/scenario": "^(TestPlacement|TestRestart|TestScenarioWorker|TestWait|TestJobRepliesSatisfyJobReplySchema)$",
    }
    packages = output("go", "list", "-f", "{{.ImportPath}}", "./...")
    for package in affected_packages(paths, {name.removeprefix("mycelium/") for name in packages}):
        selection[package] = "."
    if any(path.startswith(("clients/python/", "skills/")) for path in paths):
        selection["@python-client"] = "."
    return sorted(selection.items())


if __name__ == "__main__":
    if sys.argv[1] == "--release":
        print(json.dumps(release_packages(sys.argv[2])))
    elif sys.argv[1] == "--pr":
        print(json.dumps(pr_packages(sys.argv[2])))
    elif sys.argv[1] == "--linux-only":
        # Every package's Linux-only tests: CI's release evidence for any base.
        for package, files in release_packages("")["linux"].items():
            print(f"{package}\t{','.join(files)}")
    else:
        for package, pattern in select(sys.argv[1]):
            print(f"{package}\t{pattern}")
