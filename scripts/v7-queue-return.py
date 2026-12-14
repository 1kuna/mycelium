#!/usr/bin/env python3
"""Return an enrolled queue to the file owner at its last committed generation."""

import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def run(argv, data=b""):
    return subprocess.run(argv, input=data, stdout=subprocess.PIPE, check=True).stdout


def phase(member, action, data=b""):
    return run([*member["myce"], "queue", "return", action, member["dir"]], data)


def main(path):
    config = json.loads(Path(path).read_text())
    owner, first, second = config["members"]
    for member in (owner, first, second):
        for field in ("myce", "stop", "start"):
            if not isinstance(member[field], list) or not member[field]:
                raise ValueError(f"missing {field} argument vector")
        if not member["dir"]:
            raise ValueError("missing member directory")

    with ThreadPoolExecutor(max_workers=3) as pool:
        list(pool.map(run, [node["stop"] for node in (owner, first, second)]))
    try:
        generation = phase(owner, "stage")
    except subprocess.CalledProcessError:
        # Retirement has not started. Resume the original voters.
        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(run, [node["start"] for node in (owner, first, second)]))
        raise

    # A lost response may mean the vote is already durable. Retry the
    # same generation, never start a second writer on an ambiguous result.
    vote = phase(first, "vote", generation)
    phase(owner, "commit", vote)
    run(owner["start"])
    print("Returned queue at sequence", json.loads(generation)["sequence"])


if __name__ == "__main__":
    main(sys.argv[1])
