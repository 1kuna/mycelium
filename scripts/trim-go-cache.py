#!/usr/bin/env python3
"""Trim allocated bytes in the shared Go build cache, oldest entries first."""
import os
import shutil
import stat
import sys
import time
from pathlib import Path


SHARDS = {f"{i:02x}" for i in range(256)}


def allocated(path, st):
    size = st.st_blocks * 512
    if stat.S_ISDIR(st.st_mode):
        size += sum(allocated(child, info) for child, info in children(path))
    return size


def children(path):
    try:
        with os.scandir(path) as listing:
            for child in listing:
                try:
                    yield Path(child.path), child.stat(follow_symlinks=False)
                except FileNotFoundError:
                    continue  # Another Go command may have trimmed this entry.
    except FileNotFoundError:
        return


def inventory(root):
    entries = []
    total = root.stat().st_blocks * 512
    for path, st in children(root):
        if path.name not in SHARDS or not stat.S_ISDIR(st.st_mode):
            total += allocated(path, st)
            continue
        total += st.st_blocks * 512
        for entry, info in children(path):
            # Go stores executable outputs as a directory in the shard.
            size = allocated(entry, info)
            total += size
            entries.append((info.st_mtime, size, entry, stat.S_ISDIR(info.st_mode)))
    return total, entries


def main():
    if len(sys.argv) != 2:
        print("usage: trim-go-cache.py GOCACHE", file=sys.stderr)
        return 2
    root = Path(sys.argv[1])
    cap = int(float(os.environ.get("GATE_GOCACHE_CAP_GB", "15")) * (1 << 30))
    grace = float(os.environ.get("GATE_GOCACHE_GRACE_SECONDS", "600"))
    before = after = 0
    if root.exists():
        before, entries = inventory(root)
        remaining = before
        # Give concurrent builds time to consume entries they just wrote.
        cutoff = time.time() - grace
        if all((root / shard).is_dir() for shard in ("00", "7f", "ff")):
            for mtime, size, path, is_dir in sorted(entries):
                if remaining <= cap or mtime > cutoff:
                    break
                try:
                    if is_dir:
                        shutil.rmtree(path)
                    else:
                        path.unlink()
                except FileNotFoundError:
                    pass
                remaining -= size
        after = inventory(root)[0] if remaining != before else before
    print(f"go cache: {before} bytes before, {after} bytes after (cap {cap} bytes)", flush=True)
    if after > cap:
        print("go cache exceeds cap after trimming unused build entries", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
