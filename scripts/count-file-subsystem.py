#!/usr/bin/env python3
"""Count physical lines of tracked Go files at the supplied revisions."""

import argparse
import re
import subprocess
from pathlib import PurePosixPath


QUEUE_FILES = re.compile(
    r"blob|cache|checkpoint|disk_headroom|extension_files|failure_artifacts|"
    r"file|input_staging|jobfiles_|log_retention|model_files|model_snapshot|"
    r"nas_input|output|scratch_retention|shared_input|storage_accounting|"
    r"storage_pressure|upload|worker_cache|worker_data|worker_disk|worker_file"
)
CLI_FILES = re.compile(r"file|result|worker_cache")


def belongs_to_file_subsystem(path):
    directory = str(path.parent)
    if directory in ("internal/bytestore", "internal/jobfiles", "internal/filestore"):
        return True
    if directory == "internal/scenario":
        return path.name == "files.go"
    if directory == "internal/myce":
        return QUEUE_FILES.match(path.name) is not None
    if directory in ("cmd/myce", "internal/cli"):
        return CLI_FILES.match(path.name) is not None
    return False


def census(revision):
    tree = subprocess.check_output(
        ["git", "ls-tree", "-r", "-z", revision],
    )
    paths = {}
    for entry in tree.split(b"\0"):
        if not entry:
            continue
        metadata, raw_path = entry.split(b"\t", 1)
        _, kind, object_id = metadata.split()
        path = PurePosixPath(raw_path.decode())
        if kind == b"blob" and path.suffix == ".go":
            paths[path] = object_id

    blobs = subprocess.check_output(
        ["git", "cat-file", "--batch"],
        input=b"\n".join(paths.values()) + b"\n",
    )
    cursor = production = tests = file_production = file_tests = 0
    for path in paths:
        end = blobs.index(b"\n", cursor)
        _, _, size = blobs[cursor:end].split()
        cursor = end + 1
        end = cursor + int(size)
        lines = blobs.count(b"\n", cursor, end)
        if end > cursor and blobs[end - 1] != ord("\n"):
            lines += 1
        cursor = end + 1
        is_test = path.name.endswith("_test.go")
        if is_test:
            tests += lines
        else:
            production += lines
        if belongs_to_file_subsystem(path):
            if is_test or str(path.parent) == "internal/scenario":
                file_tests += lines
            else:
                file_production += lines
    print(f"{revision}\t{file_production:,}\t{file_tests:,}\t{production:,}\t{tests:,}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("revisions", nargs="+")
    args = parser.parse_args()
    print("revision\tfile production\tfile tests\trepo production\trepo tests")
    for revision in args.revisions:
        census(revision)
