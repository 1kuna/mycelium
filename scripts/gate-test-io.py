#!/usr/bin/env python3
"""go test -exec wrapper: run one test binary and report the disk writes it caused.

Linux adds a reaped child's I/O to its parent, so this process's /proc/self/io
delta covers the test binary and every subprocess it waited for. The line is
emitted after the binary exits, so go test -json attributes it to the package.
"""
import ctypes
import os
import signal
import subprocess
import sys

MARKER = "gate-test-io:"


def io():
    with open("/proc/self/io") as stats:
        fields = dict(line.split(": ") for line in stats)
    return int(fields["write_bytes"]), int(fields["cancelled_write_bytes"])


parent = os.getpid()


def die_with_parent():
    if ctypes.CDLL(None).prctl(1, signal.SIGKILL) != 0:  # PR_SET_PDEATHSIG
        os._exit(125)
    if os.getppid() != parent:
        os._exit(125)


work = os.environ.pop("GATE_TEST_WORK", None)
if work and os.path.basename(sys.argv[1]) in {"dev.test", "install.test", "runtime.test"}:
    os.environ["GOTMPDIR"] = work

before = io()
child = subprocess.Popen(sys.argv[1:], preexec_fn=die_with_parent)
for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGQUIT):
    signal.signal(sig, lambda sig, _: child.send_signal(sig))
status = child.wait()
written, cancelled = (after - start for after, start in zip(io(), before))
print(f"{MARKER} write_bytes={written} cancelled_write_bytes={cancelled}", flush=True)
if status < 0:
    if -status != signal.SIGKILL:
        signal.signal(-status, signal.SIG_DFL)
    signal.raise_signal(-status)
sys.exit(status)
