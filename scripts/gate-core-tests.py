#!/usr/bin/env python3
"""Run the full core race inventory in isolated, concurrent test processes."""

from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from threading import Lock
import time
from zlib import crc32


PACKAGE = "mycelium/internal/myce"
WORKERS = 4
CHUNKS = 4 * WORKERS
TIMEOUT_SECONDS = 3600
MEMORY_TESTS = {
    "TestMemoryCeilingLinuxIntegration",
    "TestMemoryCgroupChildrenLinuxIntegration",
}
MEMORY_PROOFS = MEMORY_TESTS | {"TestMemoryCeilingLinuxIntegration/joint_victim_order"}
# These assert a physical mutex hold bound and uninterrupted lease renewal.
# The two-core AMD64 gate showed that concurrent race shards can obscure both.
SERIAL_TESTS = {
    "TestFileSubmissionBatchMutexHold",
    "TestSharedQueueMemberHungStorePromotion",
}
# Start the longest measured roots first. A process that finishes can pick up
# another group while a slow root is still running.
LONG_TESTS = (
    "TestNativeManagedInputBindings",
    "TestLaunchGateDecisionEquivalence",
    "TestCheckinWaitingPlacementEquivalence",
    "TestSmallOutputPublicationThroughput",
    "TestQueueHistoryBurst",
    "TestQueueSQLiteIdleSessionSurvivesUncleanRestart",
    "TestQueueSQLiteCustodySurvivesUncleanRestart",
    "TestSharedQueuePostgresChangeLogStaysBounded",
)


def main(binary, memory_cgroup=None):
    started = time.monotonic()
    deadline = started + TIMEOUT_SECONDS
    package_dir = Path(__file__).resolve().parents[1] / "internal/myce"
    inventory = subprocess.check_output([binary, "-test.list=."], cwd=package_dir, text=True)
    roots = [name for name in inventory.splitlines() if re.fullmatch(r"(?:Test|Example|Fuzz)\w*", name)]
    if not roots or len(roots) != len(set(roots)):
        raise ValueError("invalid compiled core test inventory")
    serial = [name for name in roots if name in SERIAL_TESTS]
    memory_roots = sorted(MEMORY_TESTS) if memory_cgroup else []
    if not set(memory_roots) <= set(roots):
        raise ValueError("compiled core inventory is missing native memory tests")
    parallel_roots = set(roots) - SERIAL_TESTS - set(memory_roots)
    early = [[name] for name in LONG_TESTS if name in parallel_roots]
    chunks = [[] for _ in range(CHUNKS)]
    for name in roots:
        if name in parallel_roots and name not in LONG_TESTS:
            chunks[crc32(name.encode()) % CHUNKS].append(name)
    groups = early + [chunk for chunk in chunks if chunk]

    output_lock = Lock()

    def run(group, memory=False):
        remaining_ms = int((deadline - time.monotonic()) * 1000)
        if remaining_ms <= 0:
            with output_lock:
                print(f"{PACKAGE} timed out before starting {len(group)} roots", file=sys.stderr)
            return 1
        pattern = "^(" + "|".join(map(re.escape, group)) + ")$"
        cmd = ["go", "tool", "test2json", "-t", "-p", PACKAGE, binary,
               "-test.v=test2json", f"-test.timeout={remaining_ms}ms", "-test.count=1", "-test.parallel=1",
               "-test.run=" + pattern]
        env = os.environ.copy()
        passed = set()
        if memory:
            env["MYCE_TEST_MEMORY_CGROUP"] = memory_cgroup
            # Restore the test process's baseline before it launches the two
            # OOM tiers. The gate inherits Mycelium's demoted score of 1000.
            cmd = ["sh", "-ec", 'printf "0\\n" > /proc/self/oom_score_adj; exec "$@"',
                   "gate-memory-tests", *cmd]
        with subprocess.Popen(cmd, cwd=package_dir, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT) as child:
            for line in child.stdout:
                if memory:
                    try:
                        event = json.loads(line)
                    except ValueError:
                        event = {}
                    if event.get("Action") == "pass":
                        passed.add(event.get("Test"))
                with output_lock:
                    sys.stdout.buffer.write(line)
                    sys.stdout.buffer.flush()
            status = child.wait()
        if memory and not MEMORY_PROOFS <= passed:
            missing = ", ".join(sorted(MEMORY_PROOFS - passed))
            print(f"{PACKAGE} native memory tests did not pass: {missing}", file=sys.stderr)
            return 1
        return status

    statuses = []
    if memory_roots:
        statuses.append(run(memory_roots, memory=True))
    if serial:
        statuses.append(run(serial))
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        statuses.extend(pool.map(run, groups))
    status = int(any(statuses))
    print(f"{PACKAGE} full: {len(roots)} roots, exit={status}, wall={time.monotonic() - started:.3f}s")
    return status


if __name__ == "__main__":
    sys.exit(main(str(Path(sys.argv[1]).resolve()), *sys.argv[2:]))
