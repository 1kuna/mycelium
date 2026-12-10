"""Follow the local system journal from the start of one boot."""

import ctypes as c
import errno
import json
import os
import sys

# journalctl hides SD_JOURNAL_INVALIDATE and can seek past a vanished cursor.
# Use its underlying API to detect changes to the journal's retained history.
systemd = c.CDLL("libsystemd.so.0")


def checked(result):
    if result < 0:
        raise OSError(-result, os.strerror(-result))
    return result


def field(journal, name):
    data, size = c.c_void_p(), c.c_size_t()
    result = systemd.sd_journal_get_data(journal, name, c.byref(data), c.byref(size))
    if result == -errno.ENOENT:
        return b""
    checked(result)
    return c.string_at(data, size.value)[len(name) + 1 :]


def emit(journal, message, message_id):
    usec, tick = c.c_uint64(), c.c_uint64()
    checked(systemd.sd_journal_get_realtime_usec(journal, c.byref(usec)))
    checked(systemd.sd_journal_get_monotonic_usec(journal, c.byref(tick), None))
    print(json.dumps({
        "MESSAGE": message.decode(errors="replace"),
        "MESSAGE_ID": message_id.decode(),
        "__REALTIME_TIMESTAMP": str(usec.value),
        "__MONOTONIC_TIMESTAMP": str(tick.value),
    }))


def follow(journal, boot, missed):
    # (kernel entries OR the journald loss notice) AND this boot.
    add_match = systemd.sd_journal_add_match
    checked(add_match(journal, b"_TRANSPORT=kernel", c.c_size_t(0)))
    checked(systemd.sd_journal_add_disjunction(journal))
    checked(add_match(journal, b"MESSAGE_ID=" + missed, c.c_size_t(0)))
    checked(systemd.sd_journal_add_conjunction(journal))
    checked(add_match(journal, b"_BOOT_ID=" + boot, c.c_size_t(0)))
    checked(systemd.sd_journal_get_fd(journal))  # watch rotations during replay too
    checked(systemd.sd_journal_seek_head(journal))

    ready = saw_kernel = False
    timeout = 0
    while True:
        # Handle file invalidation before announcing catch-up, and between
        # records so replay of a large boot cannot conceal it.
        change = checked(systemd.sd_journal_wait(journal, c.c_uint64(timeout)))
        if change == 2:  # SD_JOURNAL_INVALIDATE
            print("invalidated")
            return
        timeout = 0
        if checked(systemd.sd_journal_next(journal)):
            message = field(journal, b"MESSAGE")
            if field(journal, b"_TRANSPORT") == b"kernel":
                saw_kernel = True
                if message.startswith(b"xe "):
                    emit(journal, message, b"")
            elif field(journal, b"MESSAGE_ID") == missed:
                ready = False
                emit(journal, message, missed)
            continue

        if not saw_kernel:
            raise RuntimeError("kernel journal unreadable or empty")
        if not ready:
            ready = True
            print("ready")
        timeout = 2**64 - 1  # wait for new entries or invalidation


if __name__ == "__main__":
    journal = c.c_void_p()
    # SD_JOURNAL_LOCAL_ONLY | SD_JOURNAL_SYSTEM
    checked(systemd.sd_journal_open(c.byref(journal), 1 | 4))
    try:
        follow(journal, sys.argv[1].replace("-", "").encode(), sys.argv[2].encode())
    finally:
        systemd.sd_journal_close(journal)
