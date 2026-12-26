"""Slow uploads while `myce quiet` is on.

Every upload from this computer shares one rate through the two files that
v7/files/quiet.go writes, so a script and a `myce run` cannot add up to more.
"""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import time

MAX_QUIET = 3600
_MAX_INT64 = (1 << 63) - 1
_RECHECK, _BACKLOG, _LOCK = 0.1, 10, 0.2  # as in quiet.go
_seen: tuple[float, tuple[int, int] | None] = (float("-inf"), None)
_said = None


def _path(name: str) -> Path:
    return Path.home() / ".local/share/mycelium" / name


def _current() -> tuple[int, int] | None:
    """The end time and the bytes a second allowed, or None when it is off."""
    global _seen
    checked, found = _seen
    if time.monotonic() - checked >= _RECHECK:
        try:
            data = json.loads(_path("quiet.json").read_text())
            until, rate = int(data["until"]), int(data["bytes_per_second"])
            found = (until, rate) if 0 < until <= _MAX_INT64 and 0 < rate <= _MAX_INT64 else None
        except (OSError, RuntimeError, ValueError, KeyError, TypeError, OverflowError):
            found = None
        _seen = time.monotonic(), found
    if found and found[1] > 0 and 0 < found[0] - time.time() <= MAX_QUIET + 1:
        return found
    return None


def take_turn(size: int) -> tuple[int, float, tuple[int, int] | None]:
    """Wait to send up to size bytes. Returns how many, the wait and what asked for it."""
    found = _current()
    if not found or not size:
        return size, 0.0, None
    size = max(1, min(size, 64 << 10, found[1] // 100))
    wait = _book(size * 1_000_000_000 // found[1]) / 1e9
    time.sleep(wait)
    return size, wait, found


def _book(cost: int) -> int:
    try:
        import fcntl
    except ImportError:
        return cost  # Windows: this process keeps the rate by itself.
    try:
        with open(os.open(_path("quiet.next"), os.O_RDWR | os.O_CREAT, 0o600), "r+b", buffering=0) as file:
            deadline = time.monotonic() + _LOCK
            while True:
                try:
                    fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() > deadline:
                        return cost
                    time.sleep(0.001)
            now = time.time_ns()
            data = file.read(19)
            start = int(data) if data.isdigit() else 0
            if not now <= start <= now + _BACKLOG * 1_000_000_000:
                start = now
            file.seek(0)
            file.write(b"%019d" % (start + cost))
            return start - now
    except OSError:
        return cost


def say(found: tuple[int, int]) -> None:
    global _said
    if _said != found:
        _said = found
        until = time.strftime("%I:%M:%S %p", time.localtime(found[0])).lstrip("0")
        print(f"myce: sending slowly because something here needs a quiet network: until {until}, submissions "
              f"from this computer share {found[1] / 1e6:g} MB/s. myce quiet off ends it", file=sys.stderr)
