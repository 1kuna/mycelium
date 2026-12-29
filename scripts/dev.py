"""Run focused Go checks from this checkout and summarize their result."""

import argparse
from collections import Counter
from datetime import datetime
import itertools
import json
import os
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import tempfile
import time


ROOT = Path(__file__).resolve().parents[1]
LOCATION = re.compile(r"^\s*(.+?\.go):(\d+)(?::\d+)?(?::|\s+\+0x)")
LIMIT = 6
GO_INPUTS = {".go", ".c", ".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".m",
             ".s", ".S", ".sx", ".swig", ".swigcxx", ".syso"}


def git(*args):
    result = subprocess.run(["git", *args], capture_output=True, cwd=ROOT)
    if result.returncode:
        raise ValueError(os.fsdecode(result.stderr).strip() or f"git {args[0]} failed")
    return os.fsdecode(result.stdout)


def changed_paths(ancestor):
    diff = ("diff", "--name-only", "--no-renames", "--no-ext-diff", "-z")
    paths = set()
    for output in (git(*diff, ancestor, "HEAD"), git(*diff, "--cached", "HEAD"),
                   git(*diff), git("ls-files", "--others", "--exclude-standard", "-z")):
        paths.update(output.rstrip("\0").split("\0") if output else ())
    return paths


def package_for(path):
    # A fixture belongs to the package owning its testdata directory, and an
    # embedded shim to the package that installs it.
    parts = path.parts
    owned = next((name for name in ("testdata", "shim") if name in parts[:-1]), None)
    if owned:
        parent = Path(*parts[:parts.index(owned)])
    elif parts[:2] == ("skills", "mycelium"):
        parent = Path("skills")
    elif path.suffix in GO_INPUTS:
        parent = path.parent
    else:
        return None
    if (ROOT / parent).is_dir() and any((ROOT / parent).glob("*.go")):
        return "." if parent == Path(".") else "./" + parent.as_posix()
    return None


def affected_packages(paths):
    packages, unmapped = set(), []
    for path in sorted(paths):
        package = package_for(Path(path))
        if package:
            packages.add(package)
        else:
            unmapped.append(path)
    return sorted(packages), unmapped


def display_paths(paths):
    shown = ", ".join(repr(path) for path in paths[:LIMIT])
    return shown + (f" and {len(paths) - LIMIT} more" if len(paths) > LIMIT else "")


def named_package(name):
    # Include new tests before git add. Go still verifies that the test runs.
    result = subprocess.run(
        ["git", "grep", "--untracked", "-lzE", rf"^func[[:space:]]+{name}[[:space:]]*\(",
         "--", "*_test.go"], cwd=ROOT, capture_output=True)
    if result.returncode not in (0, 1):
        raise ValueError(os.fsdecode(result.stderr).strip())
    files = os.fsdecode(result.stdout).split("\0")
    packages = {Path(p).parent.as_posix() for p in files if p and "testdata" not in Path(p).parts}
    if len(packages) != 1:
        matches = display_paths(sorted(packages)) or "none"
        raise ValueError(f"{name} package matches: {matches}. Specify a package before the name.")
    return package_path(packages.pop())


def edited_tests(ancestor, paths):
    """Narrow a test-only edit when all hunks sit inside named Go tests."""
    tests = set()
    for path in paths:
        if not path.endswith("_test.go") or not (ROOT / path).is_file():
            return []
        source = (ROOT / path).read_text(errors="replace")
        diff = git("diff", "--no-ext-diff", "-U0", ancestor, "--", ":(literal)" + path)
        hunks = re.findall(r"^@@ -[\d,]+ \+(\d+)(?:,(\d+))? @@", diff, re.M)
        if not hunks:
            return []
        # Go's formatted top-level declarations start at column zero.
        owners = {}
        owner = None
        for index, line in enumerate(source.splitlines(), 1):
            if line and not line[0].isspace():
                match = re.match(r"func (Test[A-Z0-9_]\w*)\s*\(", line)
                owner = match[1] if match and match[1] != "TestMain" else None
            owners[index] = owner
        for start, count in hunks:
            for index in range(int(start), int(start) + max(1, int(count or 1))):
                if not owners.get(index):
                    return []
                tests.add(owners[index])
    return sorted(tests)


def package_path(value):
    if value == ".":
        return value
    path = Path(value.removeprefix("./"))
    if (path.is_absolute() or any(part in {"..", "..."} or part.startswith("-") for part in path.parts)
            or any(c in value for c in "*?[]") or "..." in value or path == Path(".")):
        raise ValueError(f"expected one local package directory, got {value!r}")
    directory = (ROOT / path).resolve()
    if not directory.is_relative_to(ROOT) or not directory.is_dir():
        raise ValueError(f"no local package directory {value!r}")
    return "./" + path.as_posix()


def events(log):
    with log.open(errors="replace") as stream:
        for line in stream:
            try:
                event = json.loads(line)
            except ValueError:
                yield {"Output": line}
            else:
                if isinstance(event, dict):
                    yield event


def location_context(line, package, packages):
    if not (match := LOCATION.match(line)):
        return []
    name, line_number = match.groups()
    line_number = int(line_number)
    package = package.split(" ", 1)[0]
    directory = next((p for p in packages if p != "." and package.endswith(p[1:])), ".")
    relative = Path(name)
    bases = (ROOT / directory, ROOT) if relative.parent == Path(".") else (ROOT, ROOT / directory)
    for base in bases:
        source = (base / relative).resolve()
        if not source.is_relative_to(ROOT) or not source.is_file():
            continue
        start = max(1, line_number - 1)
        try:
            with source.open(errors="replace") as stream:
                lines = list(itertools.islice(stream, start - 1, line_number + 1))
        except OSError:
            continue
        return [f"    {source.relative_to(ROOT)}:{n} {'>' if n == line_number else ' '}"
                f" {code.rstrip()[:240]}" for n, code in enumerate(lines, start)]
    return []


def failure_details(log, failures, packages):
    failed_packages = {package for package, test in failures if not test}
    unnamed = failed_packages - {package for package, test in failures if test}
    shown = 0
    context_shown = False
    for event in events(log):
        output = event.get("Output", "").rstrip()
        if not output:
            continue
        package = event.get("Package") or event.get("ImportPath", "")
        test = event.get("Test", "")
        relevant = (
            event.get("Action") == "build-output"
            or not package
            or package in unnamed
            or (package, test) in failures
        )
        if not relevant or output.startswith(("=== ", "--- ", "FAIL", "exit status ")):
            continue
        if shown == 0 and "/" in test:
            print(f"Subtest: {test}")
        printed = shown < LIMIT
        if printed:
            print(f"  {output[:400]}")
            shown += 1
        if not context_shown:
            context = location_context(output, package, packages)
            if context:
                if not printed:
                    print(f"  {output[:400]}")
                print(*context, sep="\n")
                context_shown = True
        if context_shown:
            break


def run(command, packages, names, selection_seconds):
    directory = Path(tempfile.mkdtemp(prefix="mycelium-dev-"))
    log = directory / "go-test.jsonl"
    started = time.monotonic()
    wall_start = time.time()
    try:
        with os.fdopen(os.open(log, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
            try:
                status = subprocess.run(command, cwd=ROOT, stdout=stream, stderr=subprocess.STDOUT).returncode
            except OSError as error:
                stream.write(f"{error}\n".encode())
                status = 127
    except KeyboardInterrupt:
        print(f"Interrupted. Full log: {shlex.quote(str(log))}")
        return 130
    elapsed = time.monotonic() - started

    passed = Counter()
    passed_names, failures, completed = set(), set(), set()
    test_seconds = 0.0
    first_start = first_run = None
    for event in events(log):
        action, test = event.get("Action"), event.get("Test")
        package = event.get("Package") or event.get("ImportPath")
        if action in ("start", "run") and event.get("Time") and first_run is None:
            stamp = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), event["Time"])
            timestamp = datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()
            if action == "start" and first_start is None:
                first_start = timestamp
            if action == "run":
                first_run = timestamp
        if action in ("fail", "build-fail"):
            failures.add((package, test or ""))
        if not test and action in ("pass", "skip", "fail"):
            completed.add(package)
        if test and "/" not in test:
            if action == "pass":
                passed[package] += 1
                passed_names.add(test)
            if action in ("pass", "skip", "fail"):
                test_seconds += event.get("Elapsed", 0)

    missing = set(names) - passed_names
    no_tests = sorted(completed - passed.keys() - {package for package, _ in failures})
    failed = status != 0 or failures or missing or no_tests or len(completed) != len(packages)
    # Go emits start after building each package, before invoking its test binary.
    phases = ""
    if first_start is not None:
        phases += f", build to first package {first_start - wall_start:.3f}s"
        if first_run is not None:
            phases += f", startup/wait to first test {first_run - first_start:.3f}s"
    print(f"Timing: selection {selection_seconds:.3f}s, go test wall {elapsed:.3f}s{phases}, "
          f"test sum {test_seconds:.3f}s")
    if not failed:
        print(f"Passed {sum(passed.values())} top-level Go tests in {len(completed)} package(s).")
        shutil.rmtree(directory)
        return 0

    print(f"Focused Go tests failed (go test exit {status}).")
    print(f"Reproduce: cd {shlex.quote(str(ROOT))} && {shlex.join(command)}")
    unreported = sorted(set(missing) - {test for _, test in failures})
    if unreported:
        print(f"Requested tests without a pass: {display_paths(unreported)}")
    if no_tests:
        print(f"No passing top-level Go tests: {display_paths(no_tests)}")
    if len(completed) != len(packages) and status == 0:
        print(f"Go reported {len(completed)} package result(s) for {len(packages)} selected.")
    failed_tests = sorted(f"{package} {test}" for package, test in failures if test and "/" not in test)
    if failed_tests:
        print(f"Failed tests: {display_paths(failed_tests)}")
    failure_details(log, failures, packages)
    print(f"Full log: {shlex.quote(str(log))}")
    return 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--explain", action="store_true", help="show the selection and fleet command without running tests")
    parser.add_argument("--base", default="origin/main", help="base ref for diff selection (default: origin/main)")
    parser.add_argument("package", nargs="?", help="one local Go package directory or a unique test name")
    parser.add_argument("tests", nargs="*", metavar="TestName", help="exact top-level Go test names")
    args = parser.parse_args()

    started = time.monotonic()
    unmapped = []
    try:
        if args.package:
            if args.package.startswith("Test") and args.package.isidentifier():
                args.tests.insert(0, args.package)
                packages = [named_package(args.package)]
            else:
                packages = [package_path(args.package)]
            if any(not name.startswith("Test") or not name.isidentifier() for name in args.tests):
                raise ValueError("use exact top-level Go test names, such as TestExample")
            reason = "explicit test or package"
        else:
            ancestor = git("merge-base", "--", "HEAD", args.base).strip()
            paths = changed_paths(ancestor)
            packages, unmapped = affected_packages(paths)
            reason = f"{len(paths)} changed path(s) since the merge base with {args.base!r}, including local edits"
            if len(packages) == 1:
                args.tests = edited_tests(ancestor, paths - set(unmapped))
                if args.tests:
                    reason += ", focused on edited tests"
    except ValueError as error:
        parser.error(str(error))

    if args.explain or not packages or unmapped:
        print(f"Selection: {reason}")
    if unmapped:
        print(f"Unmapped paths: {display_paths(unmapped)}")
    if not packages:
        print("No Go packages selected. Specify a local package and optional test names.")
        return 2
    if not args.explain and not args.package and not args.tests and "./v7/core" in packages:
        print("The full core suite writes large databases. Pick a test with ./scripts/dev.sh "
              "--explain TestName or use the fleet quick gate for package coverage.")
        return 2

    command = ["go", "test", "-count=1"]
    if args.tests:
        pattern = "|".join(dict.fromkeys(args.tests))
        command.extend(["-run", f"^({pattern})$" if "|" in pattern else f"^{pattern}$"])
    command.extend(packages)
    if args.explain:
        print(f"Reproduce: cd {shlex.quote(str(ROOT))} && myce run -- {shlex.join(command)}")
        return 2 if unmapped else 0
    command.insert(2, "-json")
    result = run(command, packages, args.tests, time.monotonic() - started)
    return result or (2 if unmapped else 0)


if __name__ == "__main__":
    raise SystemExit(main())
