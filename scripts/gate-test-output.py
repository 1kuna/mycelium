#!/usr/bin/env python3
"""Stream Go output, retain compact, named failures for fleet results and
end with the slowest tests and each package's disk writes (gate-test-io.py)."""
import argparse
from collections import Counter, defaultdict
import json
import os
import re
import sys

from gate_full_receipts import EXPECTED_SKIPS, expected_skips, package_errors, passing_tests

parser = argparse.ArgumentParser()
parser.add_argument("packages", nargs="*")
parser.add_argument("--linux-tests", nargs=2, metavar=("FILES", "NAMES"),
                    help="Linux-only source files and the pipe-separated test names selected from them")
parser.add_argument("--expected-skips", help="fail on a skipped test this file does not list for this system")
parser.add_argument("--package-report", help="require exactly one Go result per named package and record the tests")
parser.add_argument("--plan", help="classify packages with no test files for the package report")
args = parser.parse_args()
if args.package_report and not args.plan:
    parser.error("--package-report requires --plan")
linux_files = linux_tests = None
if args.linux_tests is not None:
    linux_files, names = args.linux_tests
    linux_tests = set(names.split("|"))

TOP = 10
failures = {}
test_seconds, package_seconds, writes = {}, {}, {}
required = {path if path.startswith("mycelium/") else "mycelium/" + path.removeprefix("./")
            for path in args.packages}
passed, skipped = set(), set()
finished = defaultdict(list)
started = Counter()
test_results = defaultdict(dict)
for line in sys.stdin:
    try:
        event = json.loads(line)
    except ValueError:
        print(line, end="", flush=True)
        continue
    if package := event.get("Package"):
        action = event.get("Action")
        test = event.get("Test")
        if test and (args.package_report or package in required):
            if action in ("pass", "fail", "skip"):
                test_results[package][test] = action
        elif args.package_report and not test and action == "start":
            started[package] += 1
        elif args.package_report and not test and action in ("pass", "fail", "skip"):
            finished[package].append(action)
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
    if event.get("Action") == "pass" and not event.get("Test"):
        passed.add(event["Package"])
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

missing = set()
if not args.package_report:
    tested = {package for package, tests in test_results.items()
              if any(linux_tests is None or test.split("/")[0] in linux_tests for test in passing_tests(tests))}
    missing = required - (tested & passed)
report_errors = []
packages = {}
if args.package_report:
    for package in sorted(required | started.keys() | finished.keys()):
        endings = finished[package]
        if package not in required or started[package] != 1 or len(endings) != 1:
            report_errors.append(f"{package}: expected one package run; "
                                 f"expected={package in required}, starts={started[package]}, results={endings}")
        else:
            packages[package] = {"result": endings[0], "tests": test_results[package],
                                 "write_bytes": writes.get(package, (None, None))[0]}
    if not report_errors and not failures:
        with open(args.plan) as plan:
            no_test_files = json.load(plan)["no_test_files"]
        report_errors.extend(package_errors(packages, required, no_test_files,
                                             expected_skips(EXPECTED_SKIPS, "linux")))
for package in sorted(missing):
    source = f" from Linux-only files {linux_files}" if linux_tests is not None else ""
    print(f"{package}: release requires a passing package and at least one passing test{source}", file=sys.stderr)

if report := os.environ.get("GATE_FAILURE_REPORT"):
    with open(report, "a") as receipt:
        for error in report_errors:
            print(error, file=receipt)
        for package, tests in sorted(failures.items()):
            names = f" ({', '.join(sorted(tests))})" if tests else ""
            receipt.write(f"{package}: failed{names}\n")

unexpected = set()
if args.expected_skips:
    unexpected = skipped - expected_skips(args.expected_skips, sys.platform)
    for test in sorted(unexpected):
        print(f"{test}: skipped in CI; install what it needs or list it in {args.expected_skips}", file=sys.stderr)

for error in report_errors:
    print(error, file=sys.stderr)
if missing or failures or unexpected or report_errors:
    sys.exit(1)
if args.package_report:
    with open(args.package_report, "w") as receipt:
        json.dump(packages, receipt, sort_keys=True)
        receipt.write("\n")
