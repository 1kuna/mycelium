#!/usr/bin/env python3
"""Compare the standalone planner with real queue offers in the release replay."""

import argparse
from collections import Counter
import datetime
import importlib.util
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def load_release_replay():
    path = Path(__file__).with_name("gate-release-perf.py")
    spec = importlib.util.spec_from_file_location("release_replay", path)
    replay = importlib.util.module_from_spec(spec)
    sys.dont_write_bytecode = True
    spec.loader.exec_module(replay)
    return replay


def planner_probe(source):
    # Extend the test overlay, before the first check-in changes the queue.
    # The release gate owns DB opening, report reconciliation and legacy offers.
    report = "type releaseReplayReport struct {"
    before_checkin = '\tconst token = "offline-queue-replay"'
    if source.count(report) != 1 or source.count(before_checkin) != 1:
        raise ValueError("release replay hook changed")
    source = source.replace(report, report + '\n\tPlanner map[string]plannerShadowResult `json:"planner"`')
    source = source.replace(before_checkin, "\tproof.Planner = plannerShadow(q, reports)\n" + before_checkin)
    return source


def compare(proof):
    old, new = proof["jobs"], proof["planner"]
    paused = proof.get("paused", {})
    counts = Counter()
    for job in sorted(old.keys() | new.keys()):
        candidate = new.get(job, {})
        after, reason = candidate.get("destination"), candidate.get("reason", "")
        before = old.get(job)
        if job not in old or job not in new:
            counts["bug: missing job in one replay projection"] += 1
        elif paused.get(job):
            if before or after:
                counts["bug: paused job offered"] += 1
            elif reason != "paused by you":
                counts["bug: planner did not explain the pause"] += 1
            else:
                counts["same pause"] += 1
        elif before and not after:
            counts[f"bug: legacy offer missing ({reason})"] += 1
        elif after and not before:
            counts["improvement: additional offer"] += 1
        elif before and after != before:
            # An assignment changed. Replay gives no payload timings, so a
            # different destination earns no improvement credit here.
            counts["bug: destination change needs verification"] += 1
        elif before:
            counts["same offer"] += 1
        else:
            counts[f"both waiting ({reason})"] += 1
    print(f"Workers and waiting jobs compared: {proof['workers']}, {len(old.keys() | new.keys())}")
    for label, count in sorted(counts.items()):
        print(f"{count:5}  {label}")
    if not any(not paused.get(job) for job in old):
        print("No unpaused waiting jobs in the snapshot. Placement parity is unverified.")
    return not any(label.startswith("bug:") for label in counts)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", required=True, type=Path, help="completed private SQLite backup")
    parser.add_argument("--workers", required=True, type=Path, help="matching private worker observations")
    parser.add_argument("--files", type=Path, help="private directory containing copied blobs/")
    parser.add_argument("--at", required=True, help="UTC RFC3339 timestamp of the snapshot")
    args = parser.parse_args()
    try:
        replay = load_release_replay()
        state = replay.private_copy(args.state)
        workers = replay.private_copy(args.workers, sqlite=False)
        files = replay.private_copy(args.files, directory=True) if args.files else None
        try:
            at = datetime.datetime.fromisoformat(args.at.replace("Z", "+00:00"))
        except ValueError:
            raise ValueError("snapshot time must be RFC3339") from None
        if at.utcoffset() != datetime.timedelta(0):
            raise ValueError("snapshot time must be in UTC")
        os.umask(0o077)
        with tempfile.TemporaryDirectory(prefix="myce-planner-shadow-") as temp:
            scratch = Path(temp).resolve()
            probe = scratch / "planner-probe.go"
            probe.write_text(planner_probe(replay.PROBE.read_text()))
            replay.PROBE = probe
            binary = scratch / "replay.test"
            replay.build(replay.REPO, binary)
            work = scratch / "run"
            replay.prepare_run(state, files, work, workers=workers)
            proof = replay.run_leg(binary, work, at.isoformat().replace("+00:00", "Z"))
            return 0 if compare(proof) else 1
    except ValueError as exc:
        # The release replay only returns its fixed diagnostics here.
        print(f"Planner shadow failed: {exc}", file=sys.stderr)
        return 1
    except (OSError, subprocess.SubprocessError) as exc:
        # System errors may contain private paths.
        print(f"Planner shadow failed ({type(exc).__name__})", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
