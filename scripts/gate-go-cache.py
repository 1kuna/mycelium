#!/usr/bin/env python3
"""Prepare the native Go toolchain and its worker or local build cache."""
import fcntl
import os
from pathlib import Path
import pwd
import re
import signal
import stat
import subprocess
import time
import sys


SHARDS = {f"{i:02x}" for i in range(256)}
OBJECT = re.compile(r"[0-9a-f]{64}-[ad]")
LOCK_ENV = "GATE_GOCACHE_LOCK_FD"
TEST_SLOT_ENV = "GATE_DARWIN_TEST_SLOT"


def children(path):
    # Go trims its own cache, and builds outside the gate lock may too, so an
    # entry listed here can be gone by the time it is read: it has no size.
    try:
        with os.scandir(path) as listing:
            for entry in listing:
                try:
                    yield Path(entry.path), entry.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue
    except FileNotFoundError:
        return


def inventory(root):
    for shard, info in children(root):
        if shard.name in SHARDS and stat.S_ISDIR(info.st_mode):
            for path, obj in children(shard):
                if (stat.S_ISREG(obj.st_mode) and obj.st_nlink == 1
                        and path.name.startswith(shard.name) and OBJECT.fullmatch(path.name)):
                    yield obj.st_mtime, obj.st_blocks * 512, path


# Go refreshes an entry's mtime when it uses one older than an hour, so an
# entry untouched for two hours isn't in use by a running build.
BUSY_MIN_AGE = 2 * 3600


def trim(root, cap, min_age=0):
    entries = list(inventory(root))
    before = sum(size for _, size, _ in entries)
    remaining = before
    newest = time.time() - min_age
    for mtime, size, path in sorted(entries):
        if remaining <= cap or mtime > newest:
            break
        path.unlink(missing_ok=True)
        remaining -= size
    after = sum(size for _, size, _ in inventory(root)) if remaining != before else before
    print(f"go cache: {before} bytes before, {after} bytes after (cap {cap} bytes)", flush=True)
    if after > cap and not min_age:
        raise ValueError("Go cache object allocation exceeds cap")


def trim_alone(root, lock, cap):
    # Go's build cache is safe for concurrent builds, so gates share it under a
    # shared lock. Trimming deletes entries, so it runs only when no other gate
    # holds the cache; otherwise the next gate to find it idle trims.
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        # Other gates are building: trim only entries no build can be using.
        trim(root, cap, BUSY_MIN_AGE)
        return
    try:
        trim(root, cap)
    finally:
        fcntl.flock(lock, fcntl.LOCK_SH)


def run(command, root, lock, cap, slot=None):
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
    # Keep both locks with the gate if the supervisor exits first.
    env = dict(os.environ, GOCACHE=str(root), **{LOCK_ENV: str(lock)})
    descriptors = (lock,)
    if slot is not None:
        env[TEST_SLOT_ENV] = "held"
        descriptors += (slot,)
    child = subprocess.Popen(command, env=env, start_new_session=True, pass_fds=descriptors)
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


def run_release(command, root, lock, cap):
    # Match testhost.openSlot even when the gate isolates HOME.
    home = pwd.getpwuid(os.getuid()).pw_dir
    directory = Path(home) / "Library" / "Caches"
    if home == "/var/empty" and os.environ.get("GATE_DARWIN_SLOT_DIR"):
        directory = Path(os.environ["GATE_DARWIN_SLOT_DIR"])
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW
    slot = os.open(directory / "mycelium-test-slot", flags, 0o600)
    try:
        # Close admission while existing focused suites drain. Their children
        # can still finish using the locks they inherited.
        admission = os.open(directory / "mycelium-test-slot-admit", flags, 0o600)
        try:
            try:
                fcntl.flock(admission, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(slot, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print("Waiting for the Mycelium release gate test slot", flush=True)
                fcntl.flock(admission, fcntl.LOCK_EX)
                fcntl.flock(slot, fcntl.LOCK_EX)
        finally:
            os.close(admission)
        print("Acquired the Mycelium release gate test slot", flush=True)
        return run(command, root, lock, cap, slot)
    finally:
        os.close(slot)


def main(command):
    release_slot = bool(command and command[0] == "--test-slot")
    if release_slot:
        command = command[1:]
    if not command:
        raise ValueError("usage: gate-go-cache.py [--test-slot] COMMAND [ARGS ...]")
    os.environ.pop(TEST_SLOT_ENV, None)
    if sys.platform == "darwin":
        # Workers expose the Pixi bin directory without running activation
        # hooks. Use Apple's shims and the selected developer tools' SDK for
        # every cgo invocation, including the race detector and its linker.
        sdk = subprocess.check_output(
            ["/usr/bin/xcrun", "--sdk", "macosx", "--show-sdk-path"], text=True
        ).strip()
        os.environ.update(CC="/usr/bin/clang", CXX="/usr/bin/clang++", SDKROOT=sdk)
    if os.environ.get("MYCE_JOB_ID"):
        scratch = Path(os.environ.get("MYCE_SCRATCH_DIR", ""))
        if not scratch.is_absolute() or not scratch.is_dir():
            raise ValueError("Mycelium gate requires the worker's absolute scratch directory")
        # v7 gives each attempt a private scratch tree, removed on release.
        os.environ.update(GOCACHE=str(scratch / "go-build"), GOTMPDIR=str(scratch))
        # A dedicated sandbox account has no writable user cache. Keep
        # nested gate and test processes on the same attempt-owned slots.
        if sys.platform == "darwin" and pwd.getpwuid(os.getuid()).pw_dir == "/var/empty":
            os.environ["GATE_DARWIN_SLOT_DIR"] = str(scratch / "test-slots")
        if not release_slot:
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
        if release_slot:
            return run_release(command, root, lock, cap)
        return run(command, root, lock, cap)
    finally:
        os.close(lock)


if __name__ == "__main__":
    try:
        raise SystemExit(main(sys.argv[1:]))
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"go cache: {error}", file=sys.stderr)
        raise SystemExit(1)
