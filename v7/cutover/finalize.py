"""Retire the installed r6.77 layout after the cutover is permanent."""

import argparse
from contextlib import ExitStack
from itertools import chain
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import subprocess
import sys

ROLLED_BACK = re.compile(r"v7\.rolledback-\d{8}T\d{6}Z")
ARCHIVED_FILE = re.compile(r"(config\.json|myce|credentials\.json|joining\.json|run\.sh)\.v7-rolledback-\d{8}T\d{6}Z")
REF = re.compile(r"[0-9a-f]{64}")


def beneath(path, root):
    return path == root or root in path.parents


def regular(path):
    return stat.S_ISREG(path.lstat().st_mode)


def owned(path, folder):
    st = path.lstat()
    expected = stat.S_ISDIR if folder else stat.S_ISREG
    if not expected(st.st_mode) or st.st_uid != os.geteuid() or path.resolve() != path:
        raise ValueError(f"ambiguous cutover path: {path}")
    return st


def retired_paths(root, roles):
    saved = root / ".v7-cutover" / "r6.77"
    candidates = []
    for role in roles:
        live = root / role
        owned(live / "v7", folder=True)
        state = live / "state"
        custody = live / "state.custody"
        if os.path.lexists(state):
            kept = saved / role / "kept"
            if owned(kept, folder=False).st_size != 0:
                raise ValueError(f"invalid cutover marker for {role}")
            owned(state, folder=True)
            fmt = state / ".myce-format"
            if owned(fmt, folder=False).st_size != 3 or fmt.read_bytes() != b"v3\n":
                raise ValueError(f"unrecognized r6.77 state for {role}")
            candidates.append(state)
        if role == "worker" and os.path.lexists(custody):
            fmt = custody / ".myce-format"
            if owned(fmt, folder=False).st_size != 3 or fmt.read_bytes() != b"v3\n":
                raise ValueError("unrecognized r6.77 custody state")
            candidates.append(custody)
        for item in sorted(live.iterdir()):
            if ROLLED_BACK.fullmatch(item.name):
                owned(item, folder=True)
                candidates.append(item)
            elif ARCHIVED_FILE.fullmatch(item.name):
                owned(item, folder=False)
                candidates.append(item)
    if os.path.lexists(saved):
        owned(saved, folder=True)
        for role in ("queue", "worker"):
            if role not in roles and any(p.name.split(".")[0] == role for p in saved.iterdir()):
                raise ValueError(f"the cutover record still needs its {role} role checked")
        candidates.append(saved)
    return candidates


def retain_locks(root, roles, stack):
    locks = []
    if "queue" in roles:
        state = root / "queue" / "state"
        locks.extend(state.glob("*.db.lock"))
        if state.exists() and not locks:
            raise ValueError("missing r6.77 queue lock")
    if "worker" in roles:
        state = root / "worker" / "state"
        if state.exists():
            locks.append(state / "worker.lock")
    for p in locks:
        expected = owned(p, folder=False)
        fd = os.open(p, os.O_RDONLY | os.O_NOFOLLOW)
        stack.callback(os.close, fd)
        if not os.path.samestat(expected, os.fstat(fd)):
            raise ValueError(f"changed legacy lock: {p}")
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)


def check_mounts(targets):
    if sys.platform == "linux":
        sep = re.compile(r"\\([0-7]{3})")
        mounts = []
        for line in Path("/proc/self/mountinfo").read_text().splitlines():
            fields = line.split()
            if len(fields) < 6 or not fields[4].startswith("/"):
                raise ValueError("invalid mount table")
            mounts.append(Path(sep.sub(lambda m: chr(int(m[1], 8)), fields[4])))
        if not mounts:
            raise ValueError("empty mount table")
        if any(beneath(m, t) for m in mounts for t in targets):
            raise ValueError("mount in a cutover state tree")


def walk(root):
    yield root
    if root.is_symlink() or not root.is_dir():
        return
    for base, dirs, files in os.walk(root, followlinks=False, onerror=raise_error):
        for name in dirs + files:
            yield Path(base) / name


def raise_error(exc):
    raise exc


def check_tree(target):
    top = owned(target, folder=not ARCHIVED_FILE.fullmatch(target.name))
    if top.st_dev != target.parent.stat().st_dev:
        raise ValueError(f"retired tree is a mount: {target}")
    for p in walk(target):
        info = p.lstat()
        if info.st_dev != top.st_dev:
            raise ValueError(f"separate filesystem inside retired tree: {p}")
        if stat.S_ISDIR(info.st_mode) and info.st_uid != top.st_uid:
            raise ValueError(f"directory belongs to another user: {p}")
    return top


def check_links(root, roles, targets):
    for role in roles:
        live = root / role
        for p in chain(live.iterdir(), walk(live / "v7")):
            try:
                if not p.is_symlink():
                    continue
                target = Path(os.path.abspath(p.parent / p.readlink()))
                if any(beneath(target, t) or beneath(p.resolve(), t) for t in targets):
                    raise ValueError(f"live v7 symlink points into retired state: {p}")
            except FileNotFoundError:
                # Live v7 retention can unlink an unrelated entry during this walk.
                continue


def check_holders(targets):
    # The service user can inspect its own processes. Never report arguments,
    # environment, open paths, or metadata from unrelated jobs.
    cmd = ["lsof", "-nP", "-w", "-a", "-u", str(os.geteuid()), "-Fn"]
    out = subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=60)
    if not any(line.startswith("p") for line in out.stdout.splitlines()):
        raise ValueError("cannot verify local process custody")
    own = False
    for line in out.stdout.splitlines():
        if line.startswith("p"):
            own = line == f"p{os.getpid()}"
        if not own and line.startswith("n/"):
            path = Path(line[1:].removesuffix(" (deleted)"))
            if any(beneath(path, t) for t in targets):
                raise ValueError("a process still has a retired path open")


def strings_in(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, list):
        for item in value:
            yield from strings_in(item)
    elif isinstance(value, dict):
        for item in value.values():
            yield from strings_in(item)


def check_queue(root, targets):
    queue = root / "queue" / "v7"
    db = queue / "queue.db"
    owned(db, folder=False)
    legacy = root / "queue" / "state"
    stores = []
    for p in legacy.glob("*.db.files"):
        if os.path.lexists(p / "blobs"):
            owned(p / "blobs", folder=True)
            stores.append(p / "blobs")
    queue_targets = [p for p in targets if beneath(p, root / "queue")]
    paths = [os.fsencode(p) for p in queue_targets]
    worker_targets = [p for p in targets if beneath(p, root / "worker")]
    # Read the active snapshot only. Retired references in the historical
    # change and log text are not paths the queue or workers open.
    with sqlite3.connect(db.as_uri() + "?mode=ro", uri=True) as conn:
        conn.execute("BEGIN")
        for table in ("jobs", "attempts", "settings", "extensions", "machines", "policy"):
            for (body,) in conn.execute(f"SELECT data FROM {table}"):
                if any(path in body for path in paths):
                    raise ValueError(f"v7 {table} still name a retired queue path")
                record = json.loads(body)
                if table == "jobs":
                    # The imported extension check directory is a historical
                    # receipt and is not read by the execution path.
                    record.get("spec", {}).pop("extension_check", None)
                for value in strings_in(record):
                    if not value.startswith("/"):
                        continue
                    path = Path(value)
                    if any(beneath(path, t) for t in worker_targets) and os.path.lexists(path):
                        raise ValueError(f"v7 {table} still use retired worker files")
        if not stores:
            return 0
        linked = 0
        for sha, body in conn.execute("SELECT id, data FROM files"):
            if not REF.fullmatch(sha):
                raise ValueError("invalid v7 blob identity")
            live = queue / "blobs" / sha[:2] / sha
            for store in stores:
                old = store / sha
                if not os.path.lexists(old):
                    continue
                if not regular(old):
                    raise ValueError("ambiguous legacy blob")
                expired = live.with_suffix(".expired")
                if os.path.lexists(expired):
                    if not regular(expired):
                        raise ValueError("invalid v7 expiry marker")
                    continue
                if not regular(live) or live.stat().st_size != json.loads(body)["size_bytes"]:
                    raise ValueError("a v7 blob has no independent live directory entry")
                if os.path.samefile(old, live):
                    if live.stat().st_nlink < 2:
                        raise ValueError("a v7 blob aliases the old directory entry")
                    linked += 1
        return linked


def remove(target, expected):
    if not os.path.samestat(expected, target.lstat()):
        raise ValueError(f"retired path changed: {target}")
    if stat.S_ISDIR(expected.st_mode):
        if not shutil.rmtree.avoids_symlink_attacks:
            raise ValueError("descriptor-relative tree removal is unavailable")
        for path in walk(target):
            info = path.lstat()
            if stat.S_ISDIR(info.st_mode) and (info.st_mode & 0o700) != 0o700:
                os.chmod(path, stat.S_IMODE(info.st_mode) | 0o700, follow_symlinks=False)
        shutil.rmtree(target)
    else:
        target.unlink()


def finalize(root, roles, apply=False):
    with ExitStack() as stack:
        targets = retired_paths(root, roles)
        if not targets:
            return {"retired": 0, "free_bytes": free_bytes(root)}
        retain_locks(root, roles, stack)
        check_mounts(targets + [root / role / "v7" for role in roles])
        trees = [(t, check_tree(t)) for t in targets]
        check_links(root, roles, targets)
        check_holders(targets)
        linked = check_queue(root, targets) if "queue" in roles else 0
        before = free_bytes(root)
        if apply:
            # Move legacy state beside the kept installation record first.
            # An interrupted unlink can then resume without its state marker
            # or locks, since the original service path is already absent.
            retired = root / ".v7-cutover" / "r6.77"
            for target, expected in trees:
                if target.name in ("state", "state.custody"):
                    pending = retired / target.parent.name / ("retired-" + target.name)
                    if os.path.lexists(pending) or not os.path.samestat(expected, target.lstat()):
                        raise ValueError(f"ambiguous pending retirement: {target}")
                    target.rename(pending)
                else:
                    remove(target, expected)
        return {"retired" if apply else "eligible": len(targets), "linked_blobs": linked,
                "free_bytes_before": before, "free_bytes_after": free_bytes(root)}


def free_bytes(root):
    fs = os.statvfs(root)
    return fs.f_bavail * fs.f_frsize


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("roles", nargs="+", choices=("queue", "worker"))
    args = parser.parse_args()
    try:
        root = Path.home() / ".local/share/mycelium"
        for role in args.roles:
            reported = subprocess.check_output([root / role / "myce", "version"], timeout=10)
            if json.loads(reported).get("worker_protocol") != "v7":
                raise ValueError(f"{role} is not installed on v7")
        print(json.dumps(finalize(root, args.roles, args.apply)))
    except (OSError, ValueError, sqlite3.Error, subprocess.SubprocessError) as exc:
        sys.exit(f"cutover finalization refused: {exc}")


if __name__ == "__main__":
    main()
