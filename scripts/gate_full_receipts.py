"""Validate the packages and test outcomes in Linux full-gate receipts."""
import json
from pathlib import Path
import sys


PLAN = Path(__file__).with_name("gate-full-plan.json")
EXPECTED_SKIPS = Path(__file__).with_name("gate-expected-skips.txt")


def load_plan():
    return json.loads(PLAN.read_text())


def expected_skips(path, system):
    with open(path) as listed:
        rows = [line.split(maxsplit=2) for line in listed if line.strip() and not line.startswith("#")]
    return {test for platform, test, _ in rows if platform in (system, "any")}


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
            # Go can report that a parent passed when every subtest skipped.
            parents = {name.rsplit("/", 1)[0] for name in tests if "/" in name}
            passed = any(action == "pass" and name not in parents for name, action in tests.items())
            unlisted = sorted(name for name, action in tests.items()
                              if action == "skip" and name not in allowed_skips)
            if not passed and unlisted:
                errors.append(f"{package}: every test skipped, including unlisted {', '.join(unlisted)}")
    return errors


def verify(root, plan, allowed_skips):
    pieces = plan["pieces"]
    seen = {path.name for path in root.iterdir() if path.is_dir()}
    if seen != pieces.keys():
        return [f"gate pieces differ: missing {sorted(pieces.keys() - seen)}, unexpected {sorted(seen - pieces.keys())}"]
    errors = []
    for piece, required in pieces.items():
        folder = root / piece
        try:
            if (folder / "gate-result.txt").read_text() != "gate full: exit=0\n":
                errors.append(f"{piece}: invalid gate result")
            packages = json.loads((folder / "gate-packages.json").read_text(), object_pairs_hook=unique_keys)
            errors.extend(package_errors(packages, required, plan["no_test_files"], allowed_skips))
        except (OSError, ValueError, TypeError, KeyError, AttributeError) as error:
            errors.append(f"{piece}: invalid or missing receipt ({error})")
    return errors


def unique_keys(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate receipt key")
    return result


if __name__ == "__main__":
    failures = verify(Path(sys.argv[1]), load_plan(), expected_skips(EXPECTED_SKIPS, "linux"))
    for failure in failures:
        print(failure, file=sys.stderr)
    sys.exit(bool(failures))
