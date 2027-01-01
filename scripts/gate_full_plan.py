"""Generate one Linux full-gate plan and check it on every worker."""

import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys


# Keys match the static fan-out in .mycelium/adapter.yaml.
PIECES = ("dev", "files", "core", "runtime", "worker", "scenario", "standby", "other")
TIMINGS = Path(__file__).with_name("gate-full-timings.json")


def inventory(**target):
    template = "{{.ImportPath}}{{if or .TestGoFiles .XTestGoFiles}} test{{end}}"
    env = dict(os.environ, CGO_ENABLED="1", GOFLAGS="", **target)
    listing = subprocess.check_output(["go", "list", "-race", "-f", template, "./..."], text=True, env=env)
    packages = {}
    for line in listing.splitlines():
        name, _, test = line.partition(" ")
        packages[name] = bool(test)
    if not packages:
        raise ValueError("go list returned no packages")
    return packages


def assign(packages, timings):
    def weight(package):
        if not packages[package]:
            return 1
        return max(1, timings.get(package, 30))

    pieces = {piece: [] for piece in (*PIECES, "checks")}
    loads = dict.fromkeys(PIECES, 0)
    for package in sorted(packages, key=lambda name: (-weight(name), name)):
        piece = min(loads, key=loads.get)
        pieces[piece].append(package)
        loads[piece] += weight(package)
    return {"pieces": pieces, "no_test_files": sorted(name for name, tests in packages.items() if not tests)}


def create(timings_path):
    packages = inventory(GOOS="linux", GOARCH="amd64")
    if packages != inventory(GOOS="linux", GOARCH="arm64"):
        raise ValueError("Linux amd64 and arm64 must have the same packages and test-file status")
    try:
        timings = json.loads(timings_path.read_text())
    except FileNotFoundError:
        timings = {}
    if not isinstance(timings, dict) or any(
        type(seconds) not in (float, int) or not math.isfinite(seconds) or seconds < 0
        for seconds in timings.values()
    ):
        raise ValueError("timings must map package paths to nonnegative seconds")
    return assign(packages, timings)


def check(plan, packages):
    pieces = plan["pieces"]
    if pieces.keys() != {*PIECES, "checks"} or pieces["checks"]:
        raise ValueError("piece keys must match the full gate, with no packages in checks")
    owners = {}
    for piece, names in pieces.items():
        for name in names:
            if name in owners:
                raise ValueError(f"{name} is assigned to both {owners[name]} and {piece}")
            owners[name] = piece
    missing = sorted(packages.keys() - owners.keys())
    extra = sorted(owners.keys() - packages.keys())
    if missing or extra:
        raise ValueError(f"packages differ from go list: missing {missing}, unexpected {extra}")
    no_tests = sorted(name for name, tests in packages.items() if not tests)
    if sorted(plan["no_test_files"]) != no_tests:
        raise ValueError("packages without test files differ from go list")


def main(args):
    if args == ["create"]:
        print(json.dumps(create(Path(os.environ.get("MYCE_GATE_TIMINGS") or TIMINGS)), indent=2))
    elif len(args) == 3 and args[0] == "packages":
        plan = json.loads(Path(args[1]).read_text())
        check(plan, inventory())
        for package in plan["pieces"][args[2]]:
            print(package)
    elif len(args) == 3 and args[0] == "attest":
        source = os.environ.get("MYCE_SOURCE_DIGEST")
        if not source:
            raise ValueError("the worker did not report a frozen source digest")
        digest = hashlib.sha256(Path(args[1]).read_bytes()).hexdigest()
        print(json.dumps({"source_sha256": source, "plan_sha256": digest, "arch": args[2]}))
    else:
        raise ValueError("usage: gate_full_plan.py create | packages PLAN PIECE | attest PLAN ARCH")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (OSError, subprocess.CalledProcessError, ValueError, KeyError, TypeError) as error:
        sys.exit(f"full gate plan: {error}")
