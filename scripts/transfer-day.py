#!/usr/bin/env python3
"""Summarize one UTC day from queue and worker transfer ledgers grouped by host."""

import argparse
from bisect import bisect_left
from collections import defaultdict
from datetime import date, datetime, time, timedelta, timezone
import json
from pathlib import Path


def records(root):
    for host in sorted(root.iterdir()):
        if not host.is_dir():
            continue
        for ledger in sorted(host.rglob("????-??-??.jsonl")):
            with ledger.open() as stream:
                for line in stream:
                    try:
                        yield host.name, json.loads(line)
                    except json.JSONDecodeError:
                        # A copy taken during an append may end mid-record.
                        continue


def utc_ns(day):
    return int(datetime.combine(day, time.min, timezone.utc).timestamp()) * 10**9


def summarize(day, root):
    start, end = utc_ns(day), utc_ns(day + timedelta(days=1))
    history = defaultdict(list)
    kinds = defaultdict(set)
    for host, row in records(root):
        event = row.get("event")
        if event in ("cache_hit", "cache_fill") and "cache" in row:
            history[host, row["cache"]].append(row["at"])
        if "digest" in row and row["kind"] not in ("blob", "attempt_file"):
            kinds[row["digest"]].add(row["kind"])
    for times in history.values():
        times.sort()

    totals = defaultdict(int)
    boundaries = defaultdict(list)
    fleet_bytes = 0
    for host, row in records(root):
        at = row["at"]
        since = row.get("since", 0)
        if row.get("target") and 0 < since < at and start < at and since < end:
            boundaries[row["target"]].extend(((max(since, start), 1), (min(at, end), -1)))
        if not start <= at < end:
            continue
        kind = row["kind"]
        event = row.get("event", "payload")
        if event in ("cache_fill", "class"):
            continue
        if kind in ("blob", "attempt_file"):
            candidates = kinds.get(row.get("digest"), ())
            if len(candidates) == 1:
                kind = next(iter(candidates))

        key = (host, kind, row["via"], row["dir"])
        size = row.get("bytes", 0)
        totals[key + (event + "_bytes",)] += size
        if event == "payload":
            fleet_bytes += size
        if event in ("payload", "worker_http") and row.get("cache") and since:
            totals[key + ("cache_miss_bytes",)] += size
            times = history[host, row["cache"]]
            earlier = bisect_left(times, since)
            if earlier and since - times[earlier - 1] <= 7 * 86400 * 10**9:
                totals[key + ("refetch_bytes",)] += size

    peaks = {}
    for target, changes in boundaries.items():
        active = peak = 0
        for _, delta in sorted(changes):
            active += delta
            peak = max(peak, active)
        peaks[target] = peak
    return {
        "utc_day": day.isoformat(),
        "fleet_payload_bytes": fleet_bytes,
        "bytes": [
            dict(zip(("machine", "kind", "endpoint", "direction", "measurement", "bytes"), (*key, n)))
            for key, n in sorted(totals.items())
        ],
        "peak_concurrent_large_writes": peaks,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("day", type=date.fromisoformat)
    parser.add_argument("collected", type=Path, help="directory with one subdirectory per machine")
    args = parser.parse_args()
    print(json.dumps(summarize(args.day, args.collected), indent=2, sort_keys=True))
