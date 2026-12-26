#!/usr/bin/env python3
"""Stream Go output, retain compact, named failures for fleet results and
end with the slowest tests and each package's disk writes (gate-test-io.py)."""
import argparse
import json
import os
import re
import subprocess
import sys

parser = argparse.ArgumentParser()
parser.add_argument("packages", nargs="*")
parser.add_argument("--linux-files")
parser.add_argument("--expected-skips", help="fail on a skipped test this file does not list for this system")
args = parser.parse_args()
linux_tests = None
if args.linux_files is not None:
    package, = args.packages
    names = subprocess.check_output(["go", "run", "scripts/gate-test-names.go", package,
                                     *args.linux_files.split(",")], text=True)
    linux_tests = set(names.splitlines())

TOP = 10
failures = {}
test_seconds, package_seconds, writes = {}, {}, {}
required = {"mycelium/" + path.removeprefix("./") for path in args.packages}
tested, passed, skipped = set(), set(), set()
for line in sys.stdin:
    try:
        event = json.loads(line)
    except ValueError:
        print(line, end="", flush=True)
        continue
    if output := event.get("Output"):
        if not event.get("Test") and output.startswith("gate-test-io: "):
            match = re.fullmatch(r"gate-test-io: write_bytes=(\d+) cancelled_write_bytes=(\d+)\s*", output)
            if match and event.get("Package"):
                writes[event["Package"]] = int(match[1]), int(match[2])
                continue
        print(output, end="", flush=True)
    if event.get("Action") in ("pass", "fail") and "Elapsed" in event:
        if not event.get("Test"):
            package_seconds[event["Package"]] = event["Elapsed"]
        elif "/" not in event["Test"]:
            test_seconds[event["Package"], event["Test"]] = event["Elapsed"]
    if event.get("Action") == "skip" and event.get("Test"):
        skipped.add(event["Test"])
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


def size(count):
    return f"{count / (1 << 30):.1f} GiB" if count >= 1 << 30 else f"{count / (1 << 20):.1f} MiB"


summary = []
if test_seconds:
    summary.append(f"slowest {min(TOP, len(test_seconds))} of {len(test_seconds)} top-level tests"
                   " (wall seconds; parallel tests overlap):")
    for (package, test), seconds in sorted(test_seconds.items(), key=lambda item: -item[1])[:TOP]:
        summary.append(f"{seconds:9.2f}s  {package} {test}")
if writes:
    summary.append(f"largest disk writes for {min(TOP, len(writes))} of {len(writes)} packages"
                   " (Linux, per test binary and the subprocesses it waited for;"
                   " tests in one package share the count):")
    for package, (written, cancelled) in sorted(writes.items(), key=lambda item: -item[1][0])[:TOP]:
        summary.append(f"{size(written):>11} written, {size(cancelled)} deleted before reaching disk,"
                       f" {package_seconds.get(package, 0):.1f}s  {package}")
if summary:
    print("\n== test cost ==", *summary, sep="\n", flush=True)
    if step := os.environ.get("GITHUB_STEP_SUMMARY"):
        try:
            with open(step, "a") as receipt:
                receipt.write("```\n" + "\n".join(summary) + "\n```\n")
        except OSError as error:
            print(f"could not write the step summary: {error}", file=sys.stderr)

missing = required - (tested & passed)
for package in sorted(missing):
    source = f" from Linux-only files {args.linux_files}" if linux_tests is not None else ""
    print(f"{package}: release requires a passing package and at least one passing test{source}", file=sys.stderr)

if report := os.environ.get("GATE_FAILURE_REPORT"):
    with open(report, "a") as receipt:
        for package, tests in sorted(failures.items()):
            names = f" ({', '.join(sorted(tests))})" if tests else ""
            receipt.write(f"{package}: failed{names}\n")

unexpected = set()
if args.expected_skips:
    with open(args.expected_skips) as listed:
        rows = [line.split(maxsplit=2) for line in listed if line.strip() and not line.startswith("#")]
    unexpected = skipped - {test for system, test, _ in rows if system in (sys.platform, "any")}
    for test in sorted(unexpected):
        print(f"{test}: skipped in CI; install what it needs or list it in {args.expected_skips}", file=sys.stderr)

if missing or failures or unexpected:
    sys.exit(1)
