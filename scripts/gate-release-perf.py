#!/usr/bin/env python3
"""Qualify two queue builds against a private SQLite backup on this host."""

import argparse
import base64
import datetime
import json
import math
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile


REPO = Path(__file__).resolve().parents[1]
PROBE = Path(__file__).with_name("release-replay.go.txt").resolve()
PUBLIC_REPO = "https://github.com/1kuna/mycelium.git"
SEED_ID = "46bca2c07a15447b8e576f38be11cacc"
SEED_WORKER = "00-queue-replay-worker"


def private_copy(path, directory=False, sqlite=True):
    path = path.resolve(strict=True)
    for parent in (path, *path.parents):
        if (parent / ".git").exists():
            raise ValueError("replay inputs must be outside Git checkouts")
    info = path.stat()
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise ValueError("replay inputs must be owned by you and private (0700 directory or 0600 file)")
    if not directory and sqlite:
        if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal", ".lock")):
            raise ValueError("use a completed SQLite backup without database sidecars or a queue lock")
        with path.open("rb") as source:
            if source.read(16) != b"SQLite format 3\0":
                raise ValueError("expected a SQLite backup")
    return path


def checkout(revision, target, scratch):
    if not re.fullmatch("[0-9a-f]{40}", revision):
        raise ValueError("supply the full commit SHA")
    archive = scratch / (target.name + ".tar")
    exists = subprocess.run(["git", "cat-file", "-e", revision + "^{commit}"], cwd=REPO,
                            stderr=subprocess.DEVNULL).returncode == 0
    args = ["git"]
    if exists:
        args.extend(["-C", str(REPO)])
    else:
        fetched = scratch / (target.name + "-fetch")
        fetched.mkdir()
        args.extend(["-C", str(fetched)])
        subprocess.run([*args, "init", "-q"], check=True)
        subprocess.run([*args, "fetch", "--depth=1", "--no-tags", PUBLIC_REPO, revision], check=True)
        actual = subprocess.check_output([*args, "rev-parse", "FETCH_HEAD"], text=True).strip()
        if actual != revision:
            raise ValueError("deployed commit identity mismatch")
    subprocess.run([*args, "archive", "--format=tar", "-o", str(archive), revision], check=True)
    target.mkdir()
    subprocess.run(["tar", "-xf", str(archive), "-C", str(target)], check=True)
    archive.unlink()
    return target


def build(source, binary):
    package = source / "internal/myce"
    overlay = binary.with_suffix(".json")
    overlay.write_text(json.dumps({"Replace": {
        str(package / "zz_release_replay_test.go"): str(PROBE),
    }}))
    env = {key: os.environ[key] for key in os.environ if not key.startswith("MYCE_")}
    env.update(CGO_ENABLED="0", GOWORK="off")
    lock = env.get("GATE_GOCACHE_LOCK_FD")
    # Build without opening or passing paths to either private input.
    subprocess.run(["go", "test", "-c", "-overlay", str(overlay), "-o", str(binary),
                    "./internal/myce"], cwd=source, env=env, check=True,
                   pass_fds=(int(lock),) if lock is not None else ())


def copy_backup(source, dest):
    if sys.platform == "darwin":
        if subprocess.run(["cp", "-c", str(source), str(dest)], stderr=subprocess.DEVNULL).returncode == 0:
            return
    shutil.copyfile(source, dest)


def seed_offer(backup, work, at):
    job = {
        "id": SEED_ID, "state": "queued", "queued": at, "waiting_since": at,
        "checkpoint": str(work / "checkpoints" / SEED_ID),
        "spec": {
            "name": "release replay offer", "project": "queue-replay-fixture",
            "priority": "experiment", "class": "experiment",
            "run": {"command": ["echo", "replay"]},
            "needs": {"cpu_cores": 1, "host_memory_gb": 1, "platform": {"required": ["cpu"]}},
            "allowed_machines": [SEED_WORKER],
        },
    }
    # A queue that keeps a live index lists the seeded job in it, as its own
    # submit would. The deployed release ignores the list.
    with sqlite3.connect(backup) as state:
        encoded_root = base64.urlsafe_b64encode(b"state").rstrip(b"=").decode()
        root = state.execute("SELECT key, data FROM queue_state WHERE key IN ('state', ?)",
                             (f"fields/{encoded_root}/",)).fetchone()
        fields = json.loads(root[1]) if root else {}
        # A large root keeps the list in its own split row.
        encoded_field = base64.urlsafe_b64encode(b"live_jobs").rstrip(b"=").decode()
        split = state.execute("SELECT data FROM queue_state WHERE key=?",
                              (f"fields/{encoded_root}/{encoded_field}",)).fetchone()
        if split:
            listed = sorted(json.loads(split[0]) + [SEED_ID])
            state.execute("UPDATE queue_state SET data=? WHERE key=?",
                          (json.dumps(listed, separators=(",", ":")).encode(), f"fields/{encoded_root}/{encoded_field}"))
        elif isinstance(fields.get("live_jobs"), list):
            fields["live_jobs"] = sorted(fields["live_jobs"] + [SEED_ID])
            state.execute("UPDATE queue_state SET data=? WHERE key=?",
                          (json.dumps(fields, separators=(",", ":")).encode(), root[0]))
        state.execute("INSERT INTO queue_state(key,data) VALUES(?,?)",
                      ("jobs/" + SEED_ID, json.dumps(job).encode()))
    (work / "seed-offer.json").write_text(json.dumps({"job": SEED_ID, "worker": SEED_WORKER}))


def prepare_run(state, files, work, workers=None, seed_at=None):
    work.mkdir(mode=0o700)
    if workers:
        shutil.copyfile(workers, work / "workers.json")
    backup = work / "queue.db"
    # The exported database is v3 state. Match the format marker written
    # by a v3 install before opening a directory that already has data.
    (work / ".myce-format").write_text("v3\n")
    copy_backup(state, backup)
    if seed_at is not None:
        seed_offer(backup, work, seed_at)
    # Evict only this leg's copy, when supported. The live DB and host cache
    # settings are untouched. APFS uses a clone instead of warming by copying.
    if hasattr(os, "posix_fadvise"):
        with backup.open("rb") as data:
            os.fsync(data.fileno())
            os.posix_fadvise(data.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    if files:
        blobs = work / "files" / "blobs"
        blobs.mkdir(parents=True)
        (blobs.parent / ".myce-format").write_text("v3\n")
        if (files / "blobs").is_symlink():
            raise ValueError("private file-store blobs directory must be local")
        for blob in (files / "blobs").iterdir():
            if not re.fullmatch("[0-9a-f]{64}", blob.name) or blob.is_symlink() or not blob.is_file():
                raise ValueError("private file-store blobs must be regular SHA-256 named files")
            copy_backup(blob, blobs / blob.name)


def sandbox_command(work, binary):
    run = [str(binary), "-test.run=^TestReleaseQueueReplay$", "-test.timeout=5m"]
    if sys.platform == "darwin":
        profile = ("(version 1)(allow default)(deny network*)(deny file-write*)"
                   f"(allow file-write* (subpath {json.dumps(str(work))}))"
                   '(deny file-read-data (subpath "/Users") (subpath "/Volumes")'
                   ' (subpath "/Network") (subpath "/mnt") (subpath "/private/tmp")'
                   ' (subpath "/private/var/folders"))'
                   f"(allow file-read-data (literal {json.dumps(str(binary))})"
                   f" (subpath {json.dumps(str(work))}))")
        return ["/usr/bin/sandbox-exec", "-p", profile, *run]
    if sys.platform == "linux" and shutil.which("bwrap"):
        # Keep cgroup membership visible to the queue's real RAM probe.
        return ["bwrap", "--unshare-user", "--unshare-net", "--unshare-pid",
                "--unshare-ipc", "--unshare-uts", "--die-with-parent",
                "--dev", "/dev", "--proc", "/proc",
                "--ro-bind", "/sys/fs/cgroup", "/sys/fs/cgroup",
                "--ro-bind", str(binary), "/replay",
                "--bind", str(work), str(work), "--chdir", str(work), "/replay", *run[1:]]
    raise ValueError("replay requires macOS sandbox-exec or Linux bubblewrap with namespaces enabled")


def run_leg(binary, work, at):
    env = {"PATH": os.defpath, "HOME": str(work), "TMPDIR": str(work),
           "GOMAXPROCS": os.environ.get("GOMAXPROCS", "4"),
           "MYCE_REPLAY_DIR": str(work), "MYCE_REPLAY_AT": at}
    result = subprocess.run(sandbox_command(work, binary), cwd=work, env=env,
                            text=True, capture_output=True, timeout=330)
    if result.returncode:
        # The queue's raw error stream stays out of the report. Allow only the
        # fixed probe diagnostics, never panic output or arbitrary log lines.
        diagnostics = re.findall(
            r"release_replay_test\.go:\d+: (startup elapsed [0-9.]+s|"
            r"startup could not verify frozen bundles in the private file store|"
            r"could not (?:open|close) the private queue(?: state)?|"
            r"could not read replay custody from status|"
            r"queue maintenance loop failed during mixed replay|"
            r"snapshot has no reporting workers|"
            r"seeded job was not offered to its worker|could not read the private offer fixture|"
            r"worker evidence could not be decoded|worker evidence does not match saved worker sessions|"
            r"check-in \d+ in sweep \d+ refused(?: \(HTTP \d+\))?)",
            result.stdout)
        raise ValueError("isolated replay failed" + (" (" + ", ".join(diagnostics) + ")" if diagnostics else
                         " (check sandbox availability and private state inputs)"))
    return json.loads((work / "report.json").read_text())


def percentile(values, fraction):
    if not values or any(v <= 0 for v in values):
        raise ValueError("replay produced no valid request latencies")
    return sorted(values)[math.ceil(fraction * len(values)) - 1]


def compare(deployed, candidate, report, *, queue_core=False):
    passed = True

    def metric(label, old, new, unit, threshold):
        nonlocal passed
        if old <= 0 or new <= 0:
            raise ValueError(f"invalid {label} measurement")
        regressed = new > threshold
        passed &= not regressed
        print(f"{label}: {old / unit:.3f} -> {new / unit:.3f} ({new / old:.2f}x)"
              + (" REGRESSION" if regressed else ""), file=report)

    load_limit = deployed["load_ns"] * (1 if queue_core else 1.5)
    metric("load (s)", deployed["load_ns"], candidate["load_ns"], 1e9, load_limit)
    old_offer, new_offer = (leg.get("first_offer_ns", 0) for leg in (deployed, candidate))
    if old_offer and new_offer:
        metric("restart to first offer (s)", old_offer, new_offer, 1e9, old_offer if queue_core else math.inf)
    else:
        print("restart to first offer: missing sample" + (" FAIL" if queue_core else ""), file=report)
        passed &= not queue_core
    for key, label in (("open_rss_bytes", "peak RSS through open"), ("open_heap_bytes", "live heap at open")):
        old, new = deployed.get(key, 0), candidate.get(key, 0)
        if old and new:
            print(f"{label} (MiB): {old / 2**20:.1f} -> {new / 2**20:.1f} ({new / old:.2f}x)", file=report)
    for phase in sorted(deployed["phases_ns"].keys() | candidate["phases_ns"].keys()):
        old = deployed["phases_ns"].get(phase)
        new = candidate["phases_ns"].get(phase)
        print(f"  {phase} (s): "
              + " -> ".join(f"{x / 1e9:.3f}" if x is not None else "-" for x in (old, new)), file=report)

    old_samples, new_samples = deployed["checkin_ns"], candidate["checkin_ns"]
    print(f"check-in samples: {len(old_samples)} -> {len(new_samples)}", file=report)
    print(f"replayed workers: {deployed['workers']} -> {candidate['workers']}", file=report)
    passed &= deployed["workers"] == candidate["workers"]
    for name, p in (("p50", 0.5), ("p99", 0.99)):
        old, new = percentile(old_samples, p), percentile(new_samples, p)
        # Millisecond-scale fsync jitter on the private host is not a
        # regression. Keep a 10 ms margin below the relative decision bound.
        metric(f"check-in {name} (ms)", old, new, 1e6, max(old * 1.5, old + 10_000_000))

    # Both legs must contain the entire workload. An absolute latency gate
    # also needs at least five worker streams (150 samples at 30 per worker).
    for route, count, minimum, limit in (
        ("checkin", lambda leg: leg["workers"] * 30, 150, 250),
        ("submit", lambda leg: 15, 15, 1000),
    ):
        legs = (deployed, candidate)
        key = f"mixed_{route}_ns"
        samples = [leg.get(key, []) for leg in legs]
        sizes = [len(series) for series in samples]
        complete = all(size == count(leg) and size > 0 for size, leg in zip(sizes, legs))
        if queue_core:
            complete &= min(sizes) >= minimum
        print(f"mixed {route} samples: {sizes[0]} -> {sizes[1]}" + (" FAIL" if not complete else ""), file=report)
        passed &= complete
        if all(samples):
            old_p99, new_p99 = (percentile(series, 0.99) for series in samples)
            # The acceptance target is strict. Timings are integer nanoseconds.
            threshold = limit * 1_000_000 - 1 if queue_core else math.inf
            metric(f"mixed {route} p99 (ms)", old_p99, new_p99, 1e6, threshold)
    refusals = [leg.get("mixed_refusals", -1) for leg in (deployed, candidate)]
    print(f"mixed refusals: {refusals[0]} -> {refusals[1]}", file=report)
    passed &= refusals == [0, 0]

    old, new = deployed["jobs"], candidate["jobs"]
    old_round = deployed["offer_round"]
    new_round = candidate["offer_round"]
    paused = deployed.get("paused", {}) | candidate.get("paused", {})
    print("waiting job                          deployed -> candidate (first offer sweep)", file=report)
    for job in sorted(old.keys() | new.keys()):
        before, after = old.get(job), new.get(job)
        before_round, after_round = old_round.get(job, 0), new_round.get(job, 0)
        label = ""
        if before is None or after is None:
            label = " SNAPSHOT DIFFERENCE"
        elif bool(before) != (before_round > 0) or bool(after) != (after_round > 0):
            label = " INVALID OFFER SWEEP"
        elif paused.get(job) and after:
            label = " REGRESSION (paused job offered)"
        elif before and not after:
            label = " REGRESSION"
        elif before and after_round > before_round:
            label = " REGRESSION (later offer)"
        elif before and after and before != after:
            label = " REVIEW PLACEMENT"
        elif after and not before:
            label = " NEW OFFER"
        passed &= label in ("", " NEW OFFER")
        start = f"{before} ({before_round})" if before else "waiting"
        finish = f"{after} ({after_round})" if after else "waiting"
        print(f"{job}  {start} -> {finish}{label}", file=report)
    print("PASS" if passed else "FAIL", file=report)
    return passed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state", type=Path, required=True, help="path to the completed private SQLite backup")
    parser.add_argument("--baseline", required=True, help="full commit SHA of the deployed release")
    parser.add_argument("--candidate", help="full candidate commit SHA (default: current checkout)")
    parser.add_argument("--files", type=Path, help="private directory containing copied blobs/ for frozen bundles")
    parser.add_argument("--workers", type=Path, required=True, help="private machine-detail JSON captured with the backup")
    parser.add_argument("--queue-core", action="store_true",
                        help="require queue-core swap latency and restart targets in both pairs")
    parser.add_argument("--seed-offer", action="store_true",
                        help="stage a fitting job and idle worker in each disposable leg")
    parser.add_argument("--at", required=True, help="UTC RFC3339 time when the SQLite snapshot was taken")
    args = parser.parse_args()
    try:
        state = private_copy(args.state)
        workers = private_copy(args.workers, sqlite=False)
        files = private_copy(args.files, directory=True) if args.files else None
        at = datetime.datetime.fromisoformat(args.at.replace("Z", "+00:00"))
        if at.utcoffset() != datetime.timedelta(0):
            raise ValueError("snapshot time must be in UTC")
        at = at.isoformat().replace("+00:00", "Z")
        os.umask(0o077)
        with tempfile.TemporaryDirectory(prefix="myce-release-replay-") as temp:
            scratch = Path(temp).resolve()
            baseline = checkout(args.baseline, scratch / "deployed-source", scratch)
            candidate = checkout(args.candidate, scratch / "candidate-source", scratch) if args.candidate else REPO
            print(f"deployed {args.baseline}\ncandidate {args.candidate or 'current checkout'}\nsnapshot {at}", flush=True)
            legs = []
            for label, source in (("deployed", baseline), ("candidate", candidate)):
                binary = scratch / (label + ".test")
                build(source, binary)
                legs.append((label, binary))
            results = []
            for index, (label, binary) in enumerate(legs + legs[::-1], start=1):
                print(f"replaying leg {index}: {label}", flush=True)
                work = scratch / f"leg-{index}"
                prepare_run(state, files, work, workers=workers, seed_at=at if args.seed_offer else None)
                results.append(run_leg(binary, work, at))
                shutil.rmtree(work)
            passed = []
            for index, (deployed, candidate) in enumerate(((results[0], results[1]), (results[3], results[2])), start=1):
                print(f"\npair {index}", flush=True)
                passed.append(compare(deployed, candidate, sys.stdout, queue_core=args.queue_core))
            return 0 if all(passed) else 1
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print(f"Replay FAIL: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
