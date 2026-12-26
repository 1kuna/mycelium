#!/usr/bin/env python3
"""Select suites for the quick gate, pull requests, and releases."""

import json
import os
import pathlib
import subprocess
import sys


def output(*args, env=None):
    return subprocess.check_output(args, text=True, env=env).splitlines()


def git_paths(*args):
    raw = subprocess.check_output(["git", *args])
    return os.fsdecode(raw).split("\0")[:-1]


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


# Hosted macOS runners are virtual machines without Metal and with System
# Integrity Protection off, so these packages' tests need a real Mac.
REAL_MAC = ("./v7/probe", "./v7/runtime")


def release_packages():
    """List common tests for macOS and Linux-specific tests for Linux."""
    darwin, linux = test_files("darwin"), test_files("linux")
    selected = {"darwin": [], "real_mac": list(REAL_MAC), "linux": {}, "windows": [], "no_tests": []}
    for name in sorted(set(darwin) | set(linux)):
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
        elif directory in {"v7/contract/pinned/schemas", "v7/contract/pinned/examples"} and path.endswith(".json"):
            sources.add("v7/contract/pinned")
        elif path.startswith("v7/author/testdata/"):
            tests.update(("v7/author", "v7/env"))
        elif path.startswith("v7/env/testdata/"):
            tests.add("v7/env")
        elif path == "v7/scenario/testdata/imported-v7.db.gz":
            tests.add("v7/scenario")
        elif path.startswith("clients/python/"):
            tests.add("@python-client")
            if path.startswith("clients/python/src/"):
                tests.add("v7/scenario")
            if path == "clients/python/src/mycelium/checkpoint.py":
                tests.add("v7/files")
        elif path in {"examples/quickstart.yaml", "examples/quickstart-input/hello.txt"}:
            tests.add("@python-client")
        elif path.endswith(".md") and (directory == "." or path.startswith("docs/")):
            # The quick gate already checks the Markdown links.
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
        # Scenario and dev also exercise behavior through subprocesses.
        tests.update(("v7/scenario", "v7/dev"))
        while True:
            dependent = {name for name, deps in imports.items() if deps & sources}
            if dependent <= sources:
                break
            sources.update(dependent)
        if "v7/dev" in sources:
            tests.add("@python-client")  # it runs its jobs on the `myce dev` queue
    return sorted(sources | tests)


def pr_packages(base):
    try:
        paths = pr_paths(base)
        return pr_suites(paths) if paths else None
    except (OSError, ValueError, subprocess.CalledProcessError):
        # An unavailable base or import graph must never omit a suite.
        return None


CORE_SHARDS = 4
# Packages with slow or subprocess-heavy tests get their own runner.
INTEGRATION = {"v7/dev", "v7/scenario", "v7/store"}
# Changes here cannot reach a compiled package except through the suites
# pr_suites names, so the platform-wide Go jobs have nothing to check.
WITHOUT_GO = ("clients/python/", "examples/", "docs/")


def pr_jobs(base):
    """Choose a pull request's CI jobs. An unknown change selects all of them."""
    suites = pr_packages(base)
    paths = pr_paths(base) or []
    everything = suites is None or not paths
    go = everything or any(path.startswith("docs/schemas/") or not path.startswith(WITHOUT_GO) for path in paths)
    release = release_packages()
    tested = [path.removeprefix("./") for path in release["darwin"]]
    selected = [name for name in tested if everything or name in suites]
    shards = []
    if "v7/core" in selected:
        shards += [{"name": f"core-{i}", "packages": f"--shard {i}/{CORE_SHARDS} ./v7/core"}
                   for i in range(1, CORE_SHARDS + 1)]
    for name, group in (("integration", [n for n in selected if n in INTEGRATION]),
                        ("environment", [n for n in selected if n == "v7/env"]),
                        ("packages", [n for n in selected if n not in INTEGRATION and n not in {"v7/core", "v7/env"}])):
        if group:
            shards.append({"name": name, "packages": " ".join("./" + package for package in group)})
    covered = ["./" + package for package in selected]
    return {"go": go, "python": everything or "@python-client" in suites, "shards": shards,
            "linux_covered": covered, "linux_needed": bool(release["linux"].keys() - set(covered))}


def linux_only(covered):
    """Release tests that are not already run by a full Linux PR suite."""
    for package, files in release_packages()["linux"].items():
        if package not in covered:
            yield package, files


def select(base):
    ancestor, = output("git", "merge-base", "HEAD", base)
    paths = set(git_paths("diff", "--name-only", "-z", "--no-renames", ancestor))
    paths.update(git_paths("ls-files", "-z", "--others", "--exclude-standard"))

    selection = {
        "skills": ".",
        "v7/plan": ".",
        "v7/scenario": "^(TestPlacement|TestRestart|TestScenarioWorker|TestWait|TestJobRepliesSatisfyJobReplySchema)$",
    }
    packages = output("go", "list", "-f", "{{.ImportPath}}", "./...")
    for package in affected_packages(paths, {name.removeprefix("mycelium/") for name in packages}):
        selection[package] = "."
    if (any(path.startswith(("clients/python/", "skills/")) for path in paths)
            or paths & {"examples/quickstart.yaml", "examples/quickstart-input/hello.txt"}):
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
        print(json.dumps(release_packages()))
    elif sys.argv[1] == "--pr-jobs":
        for name, value in pr_jobs(sys.argv[2]).items():
            print(f"{name}={json.dumps(value)}")
    elif sys.argv[1] == "--linux-only":
        for package, files in linux_only(set(sys.argv[2:])):
            print(f"{package}\t{','.join(files)}")
    else:
        for package, pattern in select(sys.argv[1]):
            print(f"{package}\t{pattern}")
