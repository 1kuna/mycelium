#!/usr/bin/env python3
"""Use the worker cache as supplied, or trim the local shared Go cache."""
import fcntl
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys


SHARDS = {f"{i:02x}" for i in range(256)}
OBJECT = re.compile(r"[0-9a-f]{64}-[ad]")
LOCK_ENV = "GATE_GOCACHE_LOCK_FD"


def children(path):
    with os.scandir(path) as listing:
        for entry in listing:
            yield Path(entry.path), entry.stat(follow_symlinks=False)


def inventory(root):
    for shard, info in children(root):
        if shard.name in SHARDS and stat.S_ISDIR(info.st_mode):
            for path, obj in children(shard):
                if (stat.S_ISREG(obj.st_mode) and obj.st_nlink == 1
                        and path.name.startswith(shard.name) and OBJECT.fullmatch(path.name)):
                    yield obj.st_mtime, obj.st_blocks * 512, path


def trim(root, cap):
    entries = list(inventory(root))
    before = sum(size for _, size, _ in entries)
    remaining = before
    for _, size, path in sorted(entries):
        if remaining <= cap:
            break
        path.unlink(missing_ok=True)
        remaining -= size
    after = sum(size for _, size, _ in inventory(root)) if remaining != before else before
    print(f"go cache: {before} bytes before, {after} bytes after (cap {cap} bytes)", flush=True)
    if after > cap:
        raise ValueError("Go cache object allocation exceeds cap")


def trim_alone(root, lock, cap):
    # Go's build cache is safe for concurrent builds, so gates share it under a
    # shared lock. Trimming deletes entries, so it runs only when no other gate
    # holds the cache; otherwise the next gate to find it idle trims.
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return
    try:
        trim(root, cap)
    finally:
        fcntl.flock(lock, fcntl.LOCK_SH)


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
    trim_alone(root, lock, cap)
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
        trim_alone(root, lock, cap)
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
    if os.environ.get("MYCE_JOB_ID"):
        if not Path(os.environ.get("GOCACHE", "")).is_absolute():
            raise ValueError("Mycelium gate requires the worker-managed GOCACHE")
        os.execvp(command[0], command)

    cap = int(float(os.environ.get("GATE_GOCACHE_CAP_GB", "15")) * (1 << 30))
    if cap < 0:
        raise ValueError("Go cache cap must be nonnegative")
    root = Path(subprocess.check_output(["go", "env", "GOCACHE"], text=True).strip())
    if not root.is_absolute():
        raise ValueError("Go must report an absolute build cache path")
    root = root.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = os.open(root / "gate.lock", os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_SH)
        return run(command, root, lock, cap)
    finally:
        os.close(lock)


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"go cache: {error}", file=sys.stderr)
        raise SystemExit(1)
