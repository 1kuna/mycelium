"""Validate the packages and test outcomes in Linux full-gate receipts."""
import hashlib
import json
from pathlib import Path
import re
import sys


EXPECTED_SKIPS = Path(__file__).with_name("gate-expected-skips.txt")


def expected_skips(path, system):
    with open(path) as listed:
        rows = [line.split(maxsplit=2) for line in listed if line.strip() and not line.startswith("#")]
    return {test for platform, test, _ in rows if platform in (system, "any")}


def passing_tests(tests):
    # A subtest may contain a slash in its name. Go only emits events for
    # the full name and real ancestors, not for the intermediate prefixes.
    ancestors = {name[:i] for name in tests for i, char in enumerate(name) if char == "/"}
    return {name for name, action in tests.items() if action == "pass" and name not in ancestors}


def package_errors(packages, required, no_test_files, allowed_skips):
    missing = set(required) - packages.keys()
    extra = packages.keys() - set(required)
    errors = [f"{package}: missing from package receipt" for package in sorted(missing)]
    errors += [f"{package}: unexpected in package receipt" for package in sorted(extra)]
    for package in sorted(packages.keys() & set(required)):
        row = packages[package]
        tests = row["tests"]
        if package in no_test_files:
            if row["result"] != "skip" or tests:
                errors.append(f"{package}: expected a Go package without test files")
        elif row["result"] != "pass" or not tests:
            errors.append(f"{package}: expected tests with a passing package result")
        elif any(action not in ("pass", "skip") for action in tests.values()):
            errors.append(f"{package}: receipt contains an unsuccessful test")
        else:
            unlisted = sorted(name for name, action in tests.items()
                              if action == "skip" and name not in allowed_skips)
            if not passing_tests(tests) and unlisted:
                errors.append(f"{package}: every test skipped, including unlisted {', '.join(unlisted)}")
    return errors


def verify(root, plan, allowed_skips, plan_digest):
    pieces = plan["pieces"]
    results = {}
    seen = {path.name for path in root.iterdir() if path.is_dir()}
    if seen != pieces.keys():
        missing = sorted(pieces.keys() - seen)
        extra = sorted(seen - pieces.keys())
        return [f"gate pieces differ: missing {missing}, unexpected {extra}"], results
    errors = []
    source = None
    for piece, required in pieces.items():
        folder = root / piece
        try:
            arch = None
            if (folder / "gate-result.txt").read_text() != "gate full: exit=0\n":
                errors.append(f"{piece}: invalid gate result")
            if plan_digest is not None:
                receipt = json.loads((folder / "gate-piece.json").read_text(), object_pairs_hook=unique_keys)
                if receipt["plan_sha256"] != plan_digest:
                    errors.append(f"{piece}: receipt used a different package plan")
                digest = receipt["source_sha256"]
                if not re.fullmatch(r"[a-f0-9]{64}", digest):
                    errors.append(f"{piece}: invalid frozen source digest")
                elif source is None:
                    source = digest
                elif source != digest:
                    errors.append(f"{piece}: receipt belongs to a different source snapshot")
                arch = receipt["arch"]
                if arch not in ("amd64", "arm64"):
                    errors.append(f"{piece}: invalid Linux architecture {arch!r}")
            packages = json.loads((folder / "gate-packages.json").read_text(), object_pairs_hook=unique_keys)
            errors.extend(package_errors(packages, required, plan["no_test_files"], allowed_skips))
            results[piece] = arch, packages
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
            errors.append(f"{piece}: invalid or missing receipt ({error})")
    return errors, results


def unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate receipt key")
    return result


if __name__ == "__main__":
    data = Path(sys.argv[2]).read_bytes()
    plan = json.loads(data, object_pairs_hook=unique_keys)
    failures, results = verify(Path(sys.argv[1]), plan, expected_skips(EXPECTED_SKIPS, "linux"),
                               hashlib.sha256(data).hexdigest())
    for failure in failures:
        print(failure, file=sys.stderr)
    if failures:
        sys.exit(1)
    for piece, (arch, packages) in results.items():
        names = " ".join(plan["pieces"][piece])
        print(f"{piece} (linux/{arch}){': ' + names if names else ''}")
        for package, row in sorted(packages.items()):
            skipped = sorted(test for test, result in row["tests"].items() if result == "skip")
            if skipped:
                print(f"  {package} skipped: {', '.join(skipped)}")
