#!/usr/bin/env python3
"""Select suites for the quick gate, pull requests, and releases."""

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



def pr_paths(base):
    # Read NUL-delimited paths and reject deletions, type/mode changes, and
    # non-regular files. A rename appears as a deletion and an addition.
    raw = subprocess.check_output(
        ["git", "diff", "--raw", "-z", "--no-renames", base, "HEAD", "--"])
    if not raw:
        return None
    fields = os.fsdecode(raw).split("\0")
    if fields[-1] or len(fields) % 2 != 1:
        return None
    paths = []
    for header, path in zip(fields[:-1:2], fields[1::2]):
        old, new, _, _, status = header.removeprefix(":").split()
        if (new not in {"100644", "100755"} or
                not (status == "A" or status == "M" and old == new)):
            return None
        paths.append(path)
    return paths


def pr_imports():
    env = dict(os.environ, GOOS="linux", GOARCH="amd64")
    template = '{{.ImportPath}}|{{join .Imports " "}}|{{join .TestImports " "}}|{{join .XTestImports " "}}'
    imports = {}
    for line in output("go", "list", "-f", template, "./...", env=env):
        name, direct, internal, external = line.split("|")
        imports[name.removeprefix("mycelium/")] = set(
            dep.removeprefix("mycelium/") for dep in f"{direct} {internal} {external}".split())
    return imports


def pr_suites(paths):
    """Select common Go suites and non-Go checks from the PR merge tree."""
    sources, tests = set(), set()
    for path in paths:
        directory = str(pathlib.PurePosixPath(path).parent)
        if path.startswith("skills/mycelium/") and not any(
                part.startswith((".", "_")) for part in path.split("/")):
            sources.add("skills")
            if path in {"skills/mycelium/references/quickstart.md",
                        "skills/mycelium/references/submit.md"}:
                tests.add("@python-client")
        elif directory == "docs/schemas" and path.endswith(".schema.json"):
            sources.add("docs/schemas")
            tests.update(("v7/api", "v7/contract", "v7/scenario"))
        elif directory == "docs/schemas/examples" and path.endswith(".json"):
            tests.update(("v7/api", "v7/contract", "v7/scenario"))
            if path == "docs/schemas/examples/error-job-unknown.json":
                tests.add("v7/internal/paged")
        elif directory in {"v7/contract/pinned/schemas", "v7/contract/pinned/examples"} and path.endswith(".json"):
            sources.add("v7/contract/pinned")
        elif path == "v7/install/retired_host_bridge.ps1":
            sources.add("v7/install")
        elif path.startswith("v7/author/testdata/"):
            tests.update(("v7/author", "v7/env"))
        elif path.startswith("v7/env/testdata/"):
            tests.add("v7/env")
        elif path == "v7/scenario/testdata/imported-v7.db.gz":
            tests.add("v7/scenario")
        elif path.startswith("clients/python/"):
            tests.add("@python-client")
            if path.startswith("clients/python/src/"):
                tests.update(("v7/internal/command", "v7/scenario"))
            if path == "clients/python/src/mycelium/checkpoint.py":
                tests.add("v7/files")
        elif path in {"examples/quickstart.yaml", "examples/quickstart-input/hello.txt"}:
            tests.add("@python-client")
        elif path.endswith(".md") and (directory == "." or path.startswith("docs/")):
            # The quick gate already checks the Markdown links.
            if path == "docs/operations.md":
                tests.add("@python-client")
            if path == "docs/v7/pipelines.md":
                tests.add("v7/author")
        elif path in {"docs/assets/how-it-works.svg", "docs/assets/how-it-works-dark.svg"}:
            continue
        elif path.endswith(".go"):
            (tests if path.endswith("_test.go") else sources).add(directory)
        else:
            return None

    imports = pr_imports() if sources or any(not name.startswith("@") for name in tests) else {}
    if (sources | {name for name in tests if not name.startswith("@")}) - imports.keys():
        return None
    if sources:
        # Scenario and dev also exercise behavior through subprocesses. The
        # command producer check parses Go source directly.
        tests.update(("v7/scenario", "v7/dev"))
        if sources & {"v7/api", "v7/contract", "v7/files", "v7/install"}:
            tests.add("v7/internal/command")
        while True:
            dependent = {name for name, deps in imports.items() if deps & sources}
            if dependent <= sources:
                break
            sources.update(dependent)
    return sorted(sources | tests)


def pr_packages(base):
    try:
        paths = pr_paths(base)
        return pr_suites(paths) if paths else None
    except (OSError, ValueError, subprocess.CalledProcessError):
        # An unavailable base or import graph must never omit a suite.
        return None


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
    if (any(path.startswith(("clients/python/", "skills/")) for path in paths)
            or paths & {"docs/operations.md", "examples/quickstart.yaml", "examples/quickstart-input/hello.txt"}):
        selection["@python-client"] = "."
    if "docs/v7/pipelines.md" in paths:
        selection["v7/author"] = "."
    if paths & {"scripts/dev.py", "scripts/dev.sh", "scripts/test-dev.py"}:
        selection["@dev"] = "."
    if paths & {"skills/mycelium/scripts/go-cache-seed.py", "scripts/test-go-cache-seed.py"}:
        selection["@go-cache-seed"] = "."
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
