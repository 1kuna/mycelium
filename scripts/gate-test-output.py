#!/usr/bin/env python3
"""Stream Go output and retain compact, named failures for fleet results."""
import argparse
import json
import os
import subprocess
import sys

parser = argparse.ArgumentParser()
parser.add_argument("packages", nargs="*")
parser.add_argument("--linux-files")
args = parser.parse_args()
linux_tests = None
if args.linux_files is not None:
    package, = args.packages
    names = subprocess.check_output(["go", "run", "scripts/gate-test-names.go", package,
                                     *args.linux_files.split(",")], text=True)
    linux_tests = set(names.splitlines())

failures = {}
required = {"mycelium/" + path.removeprefix("./") for path in args.packages}
tested, passed = set(), set()
for line in sys.stdin:
    try:
        event = json.loads(line)
    except ValueError:
        print(line, end="", flush=True)
        continue
    if output := event.get("Output"):
        print(output, end="", flush=True)
    if event.get("Action") == "pass":
        if not event.get("Test"):
            passed.add(event["Package"])
        elif "/" not in event["Test"] and (linux_tests is None or event["Test"] in linux_tests):
            tested.add(event["Package"])
    if event.get("Action") in ("fail", "build-fail"):
        package = event.get("Package") or event["ImportPath"]
        tests = failures.setdefault(package, set())
        if test := event.get("Test"):
            tests.add(test)

missing = required - (tested & passed)
for package in sorted(missing):
    source = f" from Linux-only files {args.linux_files}" if linux_tests is not None else ""
    print(f"{package}: release requires a passing package and at least one passing test{source}", file=sys.stderr)

if report := os.environ.get("GATE_FAILURE_REPORT"):
    with open(report, "a") as receipt:
        for package, tests in sorted(failures.items()):
            names = f" ({', '.join(sorted(tests))})" if tests else ""
            receipt.write(f"{package}: failed{names}\n")

if missing or failures:
    sys.exit(1)
