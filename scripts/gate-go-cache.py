#!/usr/bin/env python3
"""Run a gate with exclusive use of the shared Mycelium Go build cache."""
import fcntl
import os
from pathlib import Path
import shutil
import signal
import stat
import subprocess
import sys


SHARDS = {f"{i:02x}" for i in range(256)}
LOCK_ENV = "GATE_GOCACHE_LOCK_FD"


def children(path):
    with os.scandir(path) as listing:
        for entry in listing:
            yield Path(entry.path), entry.stat(follow_symlinks=False)


def allocated(path, info):
    size = info.st_blocks * 512
    if stat.S_ISDIR(info.st_mode):
        size += sum(allocated(child, st) for child, st in children(path))
    return size


def inventory(root):
    total = root.stat().st_blocks * 512
    entries = []
    for path, info in children(root):
        if path.name in SHARDS and stat.S_ISDIR(info.st_mode):
            total += info.st_blocks * 512
            items = children(path)
        else:
            items = [(path, info)]
        for entry, st in items:
            size = allocated(entry, st)
            total += size
            entries.append((st.st_mtime, size, entry, stat.S_ISDIR(st.st_mode)))
    return total, entries


def trim(root, cap):
    before, entries = inventory(root)
    remaining = before
    for _, size, path, is_dir in sorted(entries):
        if remaining <= cap:
            break
        if is_dir:
            shutil.rmtree(path)
        else:
            path.unlink()
        remaining -= size
    after = inventory(root)[0] if remaining != before else before
    if after > cap:
        # Even emptied Go shards can retain allocated directory blocks.
        # The eviction pass exhausted the contents if metadata alone is too big.
        shutil.rmtree(root)
        root.mkdir(mode=0o700)
        after = inventory(root)[0]
    print(f"go cache: {before} bytes before, {after} bytes after (cap {cap} bytes)", flush=True)
    if after > cap:
        raise ValueError("Go cache directory allocation exceeds cap")


def run(command, root, lock, cap):
    interrupted = 0
    child = None

    def forward(signum, _frame):
        nonlocal interrupted
        interrupted = signum
        if child is not None:
            try:
                os.killpg(child.pid, signum)
            except ProcessLookupError:
                pass

    for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(signum, forward)
    trim(root, cap)
    if interrupted:
        return 128 + interrupted
    # Inherit the lock so terminating the supervisor cannot free the cache
    # while its command is still using it.
    env = dict(os.environ, GOCACHE=str(root), **{LOCK_ENV: str(lock)})
    child = subprocess.Popen(command, env=env, start_new_session=True, pass_fds=(lock,))
    if interrupted:
        forward(interrupted, None)
    status = child.wait()
    if interrupted:
        # Cancelled children may still be shutting down with a copy of the
        # lock. The next owner trims after those descriptors are closed.
        return 128 + interrupted
    if status < 0:
        return 128 - status
    try:
        trim(root, cap)
    except (OSError, ValueError) as exc:
        print(f"go cache: {exc}", file=sys.stderr)
        if report := os.environ.get("GATE_FAILURE_REPORT"):
            with open(report, "a") as out:
                print("go cache: exit 1", file=out)
        return status or 1
    return status


def main(command):
    if not command:
        raise ValueError("usage: gate-go-cache.py COMMAND [ARGS ...]")
    cap = int(float(os.environ.get("GATE_GOCACHE_CAP_GB", "15")) * (1 << 30))
    if cap < 0:
        raise ValueError("Go cache cap must be nonnegative")
    ordinary = subprocess.check_output(["go", "env", "GOCACHE"], text=True).strip()
    if not Path(ordinary).is_absolute():
        raise ValueError("Go must report an absolute build cache path")
    ordinary = Path(ordinary).resolve()
    root = ordinary.with_name(ordinary.name + ".mycelium-gate")
    root.parent.mkdir(parents=True, exist_ok=True)
    lock = os.open(root.with_suffix(root.suffix + ".lock"), os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX)
        root.mkdir(mode=0o700, exist_ok=True)
        if root.is_symlink():
            raise ValueError("Go gate cache must be a real directory")
        return run(command, root, lock, cap)
    finally:
        os.close(lock)


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"go cache: {error}", file=sys.stderr)
        raise SystemExit(1)
