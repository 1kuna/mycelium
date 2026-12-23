"""One operator runs on the measured worker, outside all attempt sandboxes."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import secrets
import select
import socket
import sys
import time
from threading import Event

from .client import Client, StoredJob
from .performance import summarize
from .qualification import (GRID_SCHEMA, QualificationStore, _allocation, _artifact_pins, _canonical, _custody_launch,
                            _design_cells, _execution, _fields, _match, _memory_fields, _memory_needs, _parse, _positive,
                            _queue_peaks, _sha, _strings, _verify_launch, digest, parse_manifest, sidecar_command)
from .qualification_gguf import AnswerMismatch, Engine, check_counts, check_phases, check_suite, micros, verify_encodings


_COMPUTE_BYTES = 1 << 30

# Main holds the job open. Only the operator dials the attested engine.
_HOLD = """import hashlib, select, socket, sys
with socket.create_connection(('127.0.0.1', int(sys.argv[1]))) as conn:
    if sys.argv[2] == 'compute':
        block = bytes(8 << 20)
        hashlib.sha256(block).digest()
        conn.sendall(b'C')
        while not select.select([conn], [], [], 0)[0]:
            hashlib.sha256(block).digest()
    else:
        conn.sendall(b'R')
    sys.exit(0 if conn.recv(1) == b'1' else 1)
"""


def _stage(client, plan, manifest, candidate):
    pins = _artifact_pins(manifest, candidate)
    key = Path(plan["key"]).read_bytes()
    if not key.strip():
        raise ValueError("empty engine credential")
    pins["relay.key"] = hashlib.sha256(key).hexdigest()
    files = {}
    for name, sha in pins.items():
        path = plan["key"] if name == "relay.key" else plan["artifacts"][sha]
        ref = client.upload_file(path, project=plan["project"], class_="eval", expected_sha256=sha)
        _match(name, ref["sha256"], sha)
        files[name] = ref
    return files, key.decode().strip()


def _measured_device(store, plan):
    """Resolve the execution fingerprint to one card for the entire grid."""
    machines = store.client.status(sections="machines")["machines"]
    worker = next((m for m in machines if m["id"] == plan["machine"] and m["fresh"]), None)
    if not worker or worker.get("disabled") or worker.get("lending") is False:
        raise ValueError("measured worker is unavailable")
    devices = worker["inventory"].get("devices") or []
    for card in devices:
        device = card["id"]
        if (card.get("fault") or (worker.get("devices_off") or {}).get(device)
                or plan.get("device_id", device) != device or plan["devices"] != [card["fingerprint"]]):
            continue
        classes = {(plan["inventory"], tuple(plan["devices"])): plan["hardware"]}
        store._execution_class(dict(machine=plan["machine"], devices=[device]), classes, machines)
        return device
    raise ValueError("no enabled device matches the qualification plan")


def _spec(plan, manifest, candidate, files, port, key, compute):
    hardware = plan["hardware"]
    limits = plan["policy"]["limits"]
    command = ["python3", "-I", "-c", _HOLD, str(port), "compute" if compute else "wait"]
    run = dict(command=command)
    reasons = {"host": "architecture: measured execution class"}
    if compute:
        memory = min(_COMPUTE_BYTES, limits[_memory_fields(hardware)[0]]) / 2**30
        needs = dict(platform=["cpu"], cpu_cores=1, memory_gb=memory, min_host_memory_gb=memory, network=True)
    else:
        command.append(f"--myce-eval-barrier={port}")
        needs = dict(platform=[hardware["backend"]], cpu_cores=candidate["cores"],
                     network=True, gpu=dict(devices=[plan["device_id"]]), **_memory_needs(hardware, limits))
        reasons["device"] = "architecture: measure every launch on the same card"
        sidecar = sidecar_command(manifest, candidate, backend=hardware["backend"])
        run["sidecars"] = [dict(name="engine", port=0, command=sidecar,
                                readiness=dict(path="/health", timeout=f"{plan['timeout']}s"))]
    cap = needs.get("host_memory_gb", needs["memory_gb"])
    return {"name": "qualification", "class": "eval", "project": plan["project"],
            "isolation": "sandboxed", "submission_key": key, "preemptible": True,
            "wall_time": f"{plan['timeout']}s", "logs": "none", "memory_limit_gb": cap,
            "run": run, "needs": needs,
            "allowed_machines": [plan["machine"]], "requirement_reasons": reasons,
            **({} if compute else {"prepare_source": True, "files": files})}


def _connection(stack, listener, expected, timeout, *, changed):
    deadline = time.monotonic() + timeout

    def await_data(sock):
        remaining = max(0, deadline - time.monotonic())
        if changed(remaining, until=sock):
            raise ValueError("worker custody changed before engine readiness")

    await_data(listener)
    conn, _ = listener.accept()
    stack.enter_context(conn)
    conn.settimeout(timeout)
    await_data(conn)
    if conn.recv(1) != expected:
        raise ValueError("wrong eval rendezvous phase")
    return conn


@contextmanager
def _directory_changes(directory):
    """Arm a kernel watch before reading the directory, even for brief changes."""
    with ExitStack() as stack:
        if sys.platform == "darwin":
            fd = os.open(directory, os.O_RDONLY)
            stack.callback(os.close, fd)
            events = select.kqueue()
            stack.callback(events.close)
            flags = select.KQ_NOTE_WRITE | select.KQ_NOTE_DELETE | select.KQ_NOTE_RENAME | select.KQ_NOTE_REVOKE
            event = select.kevent(fd, filter=select.KQ_FILTER_VNODE, flags=select.KQ_EV_ADD | select.KQ_EV_CLEAR, fflags=flags)
            events.control([event], 0)

            def consume():
                events.control([], 1, 0)
        elif sys.platform == "linux":
            import ctypes
            libc = ctypes.CDLL(None, use_errno=True)
            events = libc.inotify_init1(os.O_NONBLOCK | os.O_CLOEXEC)
            if events < 0:
                raise OSError(ctypes.get_errno(), "cannot monitor custody")
            stack.callback(os.close, events)
            # Any mutation, including a move into or out of the directory.
            # Overflow, unmount and loss of the watch also make the fd readable.
            mask = 0x002 | 0x004 | 0x040 | 0x080 | 0x100 | 0x200 | 0x400 | 0x800
            if libc.inotify_add_watch(events, os.fsencode(directory), mask) < 0:
                raise OSError(ctypes.get_errno(), "cannot watch custody directory")

            def consume():
                os.read(events, 65536)
        else:
            raise ValueError("unsupported custody monitor")

        def changed(timeout, *, until=None):
            # A failed sidecar can release custody without ever starting
            # main. Wake for either event, giving invalidation priority.
            readers = [events] if until is None else [events, until]
            ready = select.select(readers, [], [], timeout)[0]
            if events in ready:
                consume()
                return True
            if until is not None and not ready:
                raise TimeoutError("missing engine readiness signal")
            return False

        yield changed


@contextmanager
def _preparing(client, directory, jobs):
    """Allow normal setup writes, but stop if any member exits before its gate."""
    paths = {Path(directory) / f"{job['id']}-1.json": job["id"] for job in jobs}
    seen = set()
    with _directory_changes(directory) as changed:
        def interrupted(timeout, *, until):
            end = time.monotonic() + timeout
            while True:
                for path, job_id in paths.items():
                    try:
                        record = _parse(path.read_bytes())
                    except FileNotFoundError:
                        # A short failure may have been cleaned up while
                        # we were still submitting the other jobs.
                        if path not in seen:
                            job = client._read_job(job_id, deadline=end)
                            if (job["state"], job["attempt"]) in (("queued", 0), ("running", 1)):
                                continue
                    else:
                        seen.add(path)
                        if not record.get("released") and not record.get("result"):
                            continue
                    raise ValueError(f"attempt {job_id} ended before eval launch")
                remaining = end - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("missing eval launch signal")
                if not changed(remaining, until=until):
                    return False

        yield interrupted


def _await_receipt(directory, timeout):
    # Main can connect before the supervisor processes the launcher's status.
    # The supervisor publishes the start marker after processing the proof.
    end = time.monotonic() + timeout
    with _directory_changes(directory) as changed:
        while not (directory / ".myce-started").exists():
            remaining = end - time.monotonic()
            if remaining <= 0 or not changed(remaining):
                raise TimeoutError("missing supervisor start marker")
    if not (directory / ".myce-eval.json").exists():
        raise ValueError("missing independent launcher receipt")


@contextmanager
def _unchanged_custody(plan, jobs):
    # Each admission durably creates a record before work starts. Latch
    # directory mutations from before the first snapshot through final witness.
    with _directory_changes(plan["custody"]) as changed:
        _isolated(plan, jobs)
        yield changed
        _isolated(plan, jobs)
        if changed(0):
            raise ValueError("worker custody changed during measurement")


def _cold_setup(group):
    # Include only the synchronized launch in shared load. Queueing, staging,
    # verification and waiting at the barrier precede the measured interval.
    windows = [e["launch"]["sidecar"] for e in group["engines"]]
    start = max(w["exec_us"] for w in windows)
    end = min(w["ready_us"] for w in windows)
    if (start >= end or min(w["exec_us"] for w in windows) < group["released_us"]
            or max(w["ready_us"] for w in windows) > group["observed_ready_us"]):
        raise ValueError("missing concurrent cold load")
    if group["competitor"] and group["competitor"]["load_cpu_us"] <= 0:
        raise ValueError("missing competing compute during load")
    _positive(group, "load_us preparation_us")
    return dict(load_us=group["load_us"], preparation_us=group["preparation_us"],
                staging_us=sum(e["staging_us"] for e in group["engines"]), build_us=0)


def _probe(custodies, processes):
    cpu, rss = [], []
    disk = scratch = 0
    for custody, children in zip(custodies, processes, strict=True):
        supervisor = custody["custody"]
        if not children or not all(p.is_running() for p in children):
            raise ValueError("lost attempt process")
        times = [p.cpu_times() for p in children]
        cpu.append(round(sum(t.user + t.system for t in times) * 1e6))
        rss.append(sum(p.memory_info().rss for p in children))
        dirs = supervisor["dirs"]
        for key in ("Work", "Scratch", "Tmp"):
            size = sum(p.lstat().st_size for p in Path(dirs[key]).rglob("*"))
            disk += size
            if key == "Scratch":
                scratch += size
    return dict(cpu=cpu, rss=rss, disk_bytes=disk, scratch_bytes=scratch)


def _isolated(plan, jobs):
    live = set()
    for path in Path(plan["custody"]).glob("*.json"):
        record = _parse(path.read_bytes())
        if not record.get("released"):
            live.add((record["ref"]["id"], record["ref"]["attempt"]))
    if live != {(j["id"], j["attempt"]) for j in jobs}:
        raise ValueError("unmeasured neighboring work or interrupted attempt")


@contextmanager
def _competitor(store, job, spec, plan):
    allocation = dict(job=job["id"], attempt=job["attempt"], machine=job["machine"],
                      session=job["session"], project=job["spec"]["project"], devices=[])
    path = Path(plan["custody"]) / f"{job['id']}-{job['attempt']}.json"
    custody = _parse(path.read_bytes())
    launch = _custody_launch(plan["custody"], custody, allocation)
    if (job["state"] != "running" or job["machine"] != plan["machine"]
            or launch["command"] != spec["run"]["command"] or custody.get("released") or custody.get("result")):
        raise ValueError("wrong competing job")
    yield dict(allocation=allocation, command=digest(launch["command"])), custody
    if store.client.get(job["id"])["state"] != "running" or _parse(path.read_bytes()) != custody:
        raise ValueError("competitor lost custody")


def _round(store, plan, manifest, candidate, files, token, repeat, replicas, compute):
    client = store.client
    classes = {(plan["inventory"], tuple(plan["devices"])): plan["hardware"]}
    jobs, listeners, engines, custody = [], [], [], []
    keys, specs = [], []
    # A new launch owns new control sockets. Only retries of this exact
    # submission may share its cancellation key.
    nonce = secrets.token_hex(16)
    try:
        with ExitStack() as stack:
            prepared = micros()
            for i in range(replicas + int(compute)):
                listener = stack.enter_context(socket.socket())
                listener.bind(("127.0.0.1", 0))
                listener.listen()
                listener.settimeout(plan["timeout"])
                listeners.append(listener)
                key = digest([nonce, plan["trial"], repeat, replicas, compute, i])
                spec = _spec(plan, manifest, candidate, files, listener.getsockname()[1], key, i == replicas)
                keys.append(key)
                specs.append(spec)
                jobs.append(client.submit(StoredJob(spec)))
            # Submit every job before waiting for any. A gate is reached only
            # after confinement and hashing, immediately before sidecar exec.
            connections = []
            with _preparing(client, plan["custody"], jobs) as preparing:
                gates = [_connection(stack, listener, b"G", plan["timeout"], changed=preparing)
                         for listener in listeners[:replicas]]
                if compute:
                    connections.append(_connection(stack, listeners[-1], b"C", plan["timeout"], changed=preparing))
            jobs = [client.get(j["id"]) for j in jobs]
            if any(j["attempt"] != 1 for j in jobs):
                raise ValueError("interrupted eval")
            if any(j["machine"] != plan["machine"] or j.get("allocated_devices") != [plan["device_id"]]
                   for j in jobs[:replicas]):
                raise ValueError("qualification device changed before launch")
            competitor = None
            with _unchanged_custody(plan, jobs) as changed, ExitStack() as witnesses:
                if compute:
                    import psutil
                    competitor, neighbor = witnesses.enter_context(_competitor(store, jobs[-1], specs[-1], plan))
                    peers = psutil.Process(neighbor["custody"]["leader"]).children(recursive=True)
                    cpu_before = sum(p.cpu_times().user for p in peers)
                released_us = time.time_ns() // 1000
                start = micros()
                unified = plan["hardware"]["layout"] == "unified"
                for gate in gates:
                    gate.sendall(b"M" if unified else b"1")
                if unified and any(gate.recv(1) != b"M" for gate in gates):
                    raise ValueError("unified trial requires a worker with the RSS measurement barrier")
                for listener in listeners[:replicas]:
                    connections.append(_connection(stack, listener, b"R", plan["timeout"], changed=changed))
                group = dict(repeat=repeat, engines=engines, competitor=competitor, preparation_us=start - prepared,
                             released_us=released_us, load_us=micros() - start, observed_ready_us=time.time_ns() // 1000)
                if compute:
                    cpu_after = sum(p.cpu_times().user for p in peers)
                    competitor["load_cpu_us"] = round((cpu_after - cpu_before) * 1e6)
                for job in jobs[:replicas]:
                    path = Path(plan["custody"]) / f"{job['id']}-{job['attempt']}.json"
                    directory = Path(_parse(path.read_bytes())["custody"]["dirs"]["Root"])
                    _await_receipt(directory, plan["timeout"])
                    _, launch, record = witnesses.enter_context(store.witness(
                        job["id"], plan["custody"], classes, manifest, candidate))
                    _match("machine", launch["allocation"]["machine"], plan["machine"])
                    _match("staged files", launch["sidecar"]["files"],
                           {k: v for k, v in files.items() if k != ".myce-source.tar"})
                    engines.append(dict(launch=launch, staging_us=record["staging"] // 1000))
                    custody.append(record)
                _cold_setup(group)
                if compute:
                    custody.append(neighbor)
                clients = [Engine(e["launch"]["sidecar"]["port"], token, manifest["target"]["model"],
                                  candidate, plan["timeout"]) for e in engines]
                # A scoring failure is final only after the same custody,
                # launcher exit and release checks as a passing answer.
                mismatch = None
                try:
                    group["batches"] = _measure(clients, custody, plan, candidate, manifest["workloads"], repeat)
                except AnswerMismatch as exc:
                    mismatch = exc
                    group["batches"] = []
            for conn in connections:
                conn.sendall(b"1")
            if unified:
                for gate, engine in zip(gates, engines, strict=True):
                    with gate.makefile("rb") as channel:
                        peak = channel.read(8)
                    if len(peak) != 8:
                        raise ValueError("missing launcher RSS peak for unified engine")
                    engine["launch_rss_bytes"] = int.from_bytes(peak, "big")
        finished = client.wait([j["id"] for j in jobs], timeout=plan["timeout"])
        for receipt, job in zip(engines + ([competitor] if compute else []), finished, strict=True):
            allocation = receipt.get("launch", receipt)["allocation"]
            if (job["id"] != allocation["job"] or job["attempt"] != allocation["attempt"]
                    or job["machine"] != allocation["machine"] or job["session"] != allocation["session"]
                    or job["spec"]["project"] != plan["project"] or job["spec"]["class"] != "eval"
                    or job["state"] != "succeeded" or job["exit_code"] != 0 or not job.get("release_confirmed")
                    or job.get("preemption_count") or job.get("execution_cause")):
                raise ValueError("eval interrupted, failed or unreleased")
            if receipt is not competitor:
                _match("allocation", _allocation(job), allocation)
            peaks = _queue_peaks(job, allocation, plan["hardware"], plan["policy"]["limits"])
            receipt.update(peak_bytes=peaks, finished_at=job["finished_at"])
        _peaks(group, plan["hardware"], plan["policy"])
    except BaseException:
        with ExitStack() as cleanup:
            for key in keys:
                cleanup.callback(client.cancel_submission, plan["project"], key)
        raise
    if mismatch:
        raise mismatch
    return group


def _schedule(grid, slots, replicas):
    fixed = {k: v for k, v in grid.items() if "min_output_tokens" not in v and "image_format" not in v}
    short = min((k for k in fixed if grid[k]["output_tokens"] <= 128), key=lambda k: grid[k]["prompt_tokens"])
    window = max(sum(v.values()) for v in fixed.values())
    full = max((k for k in fixed if 8 * grid[k]["prompt_tokens"] >= 7 * window),
               key=lambda k: (sum(grid[k].values()), grid[k]["output_tokens"]))
    yield "cold", 1, [short]
    for width in range(1, slots + 1):
        for name in sorted(grid, key=lambda k: (grid[k]["prompt_tokens"], grid[k]["output_tokens"])):
            yield "warm", width, [name] * width
    # A single slot must also queue mixed arrivals. With independent engines,
    # send a fresh prefill into an already decoding peer.
    yield "burst", slots, [short, full] * slots
    if replicas > 1:
        yield "stagger", slots, [full] * slots


def _measure(engines, custody, plan, candidate, grid, repeat):
    replicas = len(engines)
    competing = len(custody) > replicas
    batches = []
    import psutil
    processes = [psutil.Process(c["custody"]["leader"]).children(recursive=True) for c in custody]
    before = _probe(custody, processes)
    # Keep concurrent engines a full slot width apart. Advance through the
    # references across batches so a solo run and a pair cover three needles.
    used = Counter()

    def next_case(i, name):
        cases = plan["suite"][name]
        index = (repeat + i * candidate["slots"] + used[i, name]) % len(cases)
        used[i, name] += 1
        return cases[index]

    for mode, width, names in _schedule(grid, candidate["slots"], replicas):
        with ThreadPoolExecutor(len(names) * replicas) as pool:
            first = Event()
            pending = []
            for i, engine in enumerate(engines):
                if mode == "stagger" and i == 1 and not first.wait(plan["timeout"]):
                    raise ValueError("missing peer decode")
                for name in names:
                    pending.append((i, name, pool.submit(engine.generate, next_case(i, name), grid[name], first)))
            turns = []
            wrong = None
            for i, name, future in pending:
                try:
                    result = future.result()
                except ValueError as exc:
                    bucket = grid[name]
                    detail = (f"trial {repeat + 1}, {mode}, engine {i}, occupancy {width}, "
                              f"{bucket['prompt_tokens']} input / {bucket['output_tokens']} output tokens: {exc}")
                    if not isinstance(exc, AnswerMismatch):
                        raise ValueError(detail) from exc
                    # Another turn may have lost its stream or its engine.
                    wrong = AnswerMismatch(detail)
                    continue
                turns.append(dict(result, engine=i, workload=name))
            if wrong:
                raise wrong
        after = _probe(custody, processes)
        cpu = [b - a for a, b in zip(before["cpu"], after["cpu"])]
        if competing and cpu[-1] <= 0:
            raise ValueError("competing compute job made no progress")
        origin = min(t["start_us"] for t in turns)
        for turn in turns:
            turn["start_us"] -= origin
        elapsed = max(t["start_us"] + t["elapsed_us"] for t in turns)
        batch = dict(mode=mode, occupancy=width, turns=turns, elapsed_us=elapsed,
                     cpu_us=sum(cpu[:replicas]), process_cpu_us=cpu,
                     process_rss_bytes=list(map(max, before["rss"], after["rss"])),
                     simultaneous_rss_bytes=max(sum(before["rss"]), sum(after["rss"])),
                     disk_bytes=max(before["disk_bytes"], after["disk_bytes"]),
                     scratch_bytes=max(before["scratch_bytes"], after["scratch_bytes"]))
        # A serialized pair disqualifies the trial. Release its resources
        # before paying for further full-window requests and cold starts.
        try:
            _check_overlap(batch)
        except ValueError as exc:
            raise ValueError(f"trial {repeat + 1}, {mode}, occupancy {width}, {names[0]}: {exc}") from exc
        batches.append(batch)
        before = after
    # Check all remaining reference cases (including boundary needles) even
    # when a cell has more cases than the timed grid has independent slots.
    for i, engine in enumerate(engines):
        for name, cases in plan["suite"].items():
            for _ in range(used[i, name], len(cases)):
                engine.generate(next_case(i, name), grid[name], Event())
    return batches


def _check_overlap(batch):
    turns = batch["turns"]
    start = max(t["start_us"] for t in turns)
    finish = min(t["start_us"] + t["elapsed_us"] for t in turns)
    first = [t["start_us"] + t["first_us"] for t in turns]
    if start >= finish:
        raise ValueError("requests did not overlap")
    if batch["mode"] == "stagger":
        if not any(t["engine"] == 0 and t["start_us"] + t["first_us"] <= start for t in turns):
            raise ValueError("missing prefill/decode overlap")
    elif batch["mode"] == "warm" and len(turns) > 1:
        if start >= min(first) or max(first) >= finish:
            raise ValueError("lost parallelism or prefill/decode overlap")


def _unified_peak(receipt, sampled, limit):
    charged = receipt["peak_bytes"]["ram"]
    if "launch" not in receipt:
        # The competing CPU job has no witnessed launcher. Budget its
        # whole reservation even if it peaks between samples.
        return max(charged, sampled, min(_COMPUTE_BYTES, limit))
    _positive(receipt, "launch_rss_bytes")
    # Unified worker counters can include nonresident GPU allocations and
    # omit clean file pages. Cover every verified GGUF mapping
    # alongside the worker charge, even if no sample caught them together.
    files = receipt["launch"]["sidecar"]["files"]
    mapped = sum(ref["size_bytes"] for name, ref in files.items() if name.lower().endswith(".gguf"))
    return max(charged + mapped, sampled, receipt["launch_rss_bytes"])


def _peaks(group, hardware, policy):
    """Enforce the shared budget at release and when reopening sealed evidence."""
    memory = _memory_fields(hardware)
    total = dict.fromkeys(memory, 0)
    individual = dict.fromkeys(memory, 0)
    competitor = group["competitor"]
    receipts = group["engines"] + ([competitor] if competitor else [])
    resident = [0] * len(receipts)
    for batch in group["batches"]:
        rss = batch.get("process_rss_bytes")
        _positive(batch, "simultaneous_rss_bytes")
        if (not isinstance(rss, list) or len(rss) != len(receipts)
                or any(type(v) is not int or v <= 0 for v in rss)
                or not max(rss) <= batch["simultaneous_rss_bytes"] <= sum(rss)):
            raise ValueError("incomplete process RSS measurement")
        resident = list(map(max, resident, rss))
    for receipt, rss in zip(receipts, resident, strict=True):
        allocation = receipt.get("launch", receipt)["allocation"]
        pools = receipt["peak_bytes"]
        for pool in ["ram", *allocation["devices"]] if len(memory) > 1 else ["ram"]:
            field = memory[0] if pool == "ram" else "device_bytes"
            _positive(pools, pool)
            limit = policy["limits"][field]
            peak = _unified_peak(receipt, rss, limit) if field == "combined_bytes" else pools[pool]
            if peak > limit:
                raise ValueError("peak exceeds per-job envelope")
            total[field] += peak
            if receipt is not competitor:
                individual[field] = max(individual[field], peak)
    # Even non-coincident high waters must fit.
    if any(value > policy["budget"][field] for field, value in total.items()):
        raise ValueError("combined peak exceeds sharing budget")
    return total, individual


def _aggregate(manifest, candidate, hardware, policy, rounds):
    grid = manifest["workloads"]
    if manifest["target"]["processors"] or "screening" in policy:
        _sha(policy.get("screening"))
    _design_cells(grid, candidate["window"])
    memory = _memory_fields(hardware)
    ids = set()
    samples = []
    peaks = dict.fromkeys(memory, 0)
    expected = {(r, n, False) for r in range(3) for n in range(1, policy["replicas"] + 1)}
    if policy["compute"]:
        expected.update((r, 1, True) for r in range(3))
    identity = None
    for group in rounds:
        engines, competitor = group["engines"], group["competitor"]
        n = len(engines)
        key = group["repeat"], n, bool(competitor)
        if key not in expected:
            raise ValueError("duplicate or unmeasured sharing trial")
        expected.remove(key)
        for receipt in engines + ([competitor] if competitor else []):
            launch = receipt.get("launch")
            allocation = (launch or receipt)["allocation"]
            if allocation["job"] in ids or not receipt["finished_at"]:
                raise ValueError("duplicate or unfinished attempt")
            ids.add(allocation["job"])
            if launch:
                _verify_launch(launch, allocation, hardware, candidate, manifest, grid=True)
                actual = (allocation["machine"], allocation["devices"], launch["inventory"], launch["device_fingerprints"])
                if identity is None:
                    identity = actual
                if actual != identity:
                    raise ValueError("replicas did not share the same hardware")
                _positive(receipt, "staging_us")
            elif receipt is not competitor or allocation["machine"] != identity[0]:
                raise ValueError("missing competing workload")
        total, individual = _peaks(group, hardware, policy)
        for field in memory:
            peaks[field] = max(peaks[field], individual[field])
        cold = _cold_setup(group)
        schedule = _schedule(grid, candidate["slots"], n)
        for batch, (mode, width, names) in zip(group["batches"], schedule, strict=True):
            if (batch["mode"], batch["occupancy"]) != (mode, width):
                raise ValueError("incomplete workload schedule")
            turns = batch["turns"]
            for index, (turn, name) in enumerate(zip(turns, names * n, strict=True)):
                if turn["engine"] != index // len(names) or turn["workload"] != name:
                    raise ValueError("workload or occupancy mismatch")
                check_counts(grid[name], turn)
                check_phases(turn)
            _check_overlap(batch)
            _positive(batch, "elapsed_us disk_bytes")
            cpu = batch["process_cpu_us"]
            if (len(cpu) != n + int(bool(competitor)) or any(v < 0 for v in cpu)
                    or sum(cpu[:n]) != batch["cpu_us"] or (competitor and not cpu[-1])):
                raise ValueError("incomplete CPU measurement")
            if batch["elapsed_us"] != max(t["start_us"] + t["elapsed_us"] for t in turns):
                raise ValueError("elapsed time differs from final completion")
            setup = cold if mode == "cold" else dict.fromkeys(cold, 0)
            total_us = batch["elapsed_us"] + setup["preparation_us"] + setup["load_us"]
            samples.append(dict(batch, **setup, peak_bytes=total, total_us=total_us,
                                replicas=n, competitor=bool(competitor), workload=names[0] if mode != "burst" else "mixed"))
    if expected:
        raise ValueError("incomplete cold, warm or sharing repetitions")
    return summarize(samples), dict(peaks, cores=candidate["cores"], cards=candidate["cards"],
                                    disk_bytes=max(b["disk_bytes"] for b in samples),
                                    scratch_bytes=max(b["scratch_bytes"] for b in samples))


def validate_grid(record, *, reference=None):
    manifest = parse_manifest(_canonical(record["manifest"]))
    report, hardware, receipt = record["report"], record["execution"], record["receipt"]
    _match("manifest", report["manifest"], digest(manifest))
    _match("policy", digest(receipt["policy"]), manifest["policy"])
    _match("execution", report["execution"], digest(hardware))
    _match("report", receipt["sha256"], digest(report))
    candidate = next(c for c in manifest["candidates"] if digest(c) == report["candidate"])
    if "weight_sources" in manifest:
        _strings(receipt, "published_base")
    if candidate["weights"] != digest(manifest["target"]["reference"]):
        if reference is None:
            raise ValueError("missing paired reference record")
        _match("reference recipe", receipt.get("reference_recipe"), digest(reference))
        _match("publisher base", receipt["published_base"], reference["receipt"].get("published_base"))
        for key in ("manifest", "trial", "execution", "schema", "disposition"):
            _match("reference " + key, reference["report"][key], report[key])
        # A reference is a passing grid in its own right, never a chain of
        # weaker encodings. Both trials ran on the same worker and device.
        validate_grid(reference)
        a, b = (r["receipt"]["rounds"][0]["engines"][0]["launch"] for r in (record, reference))
        for key in ("machine", "devices"):
            _match("reference " + key, a["allocation"][key], b["allocation"][key])
        for key in ("inventory", "device_fingerprints"):
            _match("reference " + key, a[key], b[key])
    elif "reference_recipe" in receipt:
        raise ValueError("the reference must use the pinned weights directly")
    points, envelope = _aggregate(manifest, candidate, hardware, receipt["policy"], receipt["rounds"])
    _match("curves", points, report["curves"])
    _match("envelope", envelope, report["limits"])


def qualify(store, manifest, plan):
    """Run three independent cold launches per sharing level, alternating candidates."""
    manifest = parse_manifest(_canonical(manifest))
    plan = _parse(_canonical(plan))
    hardware, policy = plan["hardware"], plan["policy"]
    _execution(hardware)
    _positive(plan, "timeout")
    _fields(policy, "limits budget replicas compute" + (" screening" if "screening" in policy else ""))
    _positive(policy, "replicas")
    if type(policy["compute"]) is not bool or not isinstance(plan["trial"], str) or not plan["trial"].strip():
        raise ValueError("declare competing compute and a distinct trial")
    for field in _memory_fields(hardware):
        _positive(policy["limits"], field)
        _positive(policy["budget"], field)
        capacity = hardware["device_bytes" if field == "device_bytes" else "ram_bytes"]
        if not policy["limits"][field] <= policy["budget"][field] <= capacity:
            raise ValueError("invalid sharing budget")
    reference = digest(manifest["target"]["reference"])
    candidates = {digest(c): c for c in sorted(manifest["candidates"],
                                               key=lambda c: (c["weights"] != reference, c["slots"]))}
    if len(candidates) != len(manifest["candidates"]):
        raise ValueError("duplicate candidate")
    for candidate in candidates.values():
        _design_cells(manifest["workloads"], candidate["window"])
        check_suite(manifest, candidate, plan["suite"], policy, hardware, plan.get("screening"))
        sidecar_command(manifest, candidate, backend=hardware["backend"])
    anchor = next(iter(candidates))
    execution = digest(hardware)
    coverage = {key: digest([key, execution, plan["machine"], plan["devices"]]) for key in candidates}
    trial_ids = {key: digest([key, execution, manifest["suite"], plan["trial"]]) for key in candidates}
    completed = {}
    rejected = set()

    @contextmanager
    def recheck(key, *, scoring=False):
        try:
            yield
        except BaseException as exc:
            rejection = (trial_ids[key], digest(manifest)) if scoring and isinstance(exc, AnswerMismatch) else None
            store.failed_recheck(coverage[key], plan["device_id"], rejection=rejection)
            if not rejection or key == anchor:
                raise
            rejected.add(key)
            print(f"Rejected candidate {key}: {exc}", file=sys.stderr)

    # A lost reply after sealing must not submit another grid. Reuse only the
    # complete digest-bound record for this exact machine, policy and suite.
    index = store._load()
    for key, trial in trial_ids.items():
        if failure := index.get("rejected", {}).get(trial):
            if (failure["manifest"] != digest(manifest) or failure["coverage"] != coverage[key]
                    or plan.setdefault("device_id", failure["device"]) != failure["device"]):
                raise ValueError("conflicting qualification trial")
            if key == anchor:
                raise AnswerMismatch("rejected reference requires a fresh trial")
            rejected.add(key)
            print(f"Rejected candidate {key}: reference answer or tool arguments differ", file=sys.stderr)
            continue
        if recipe := index["trials"].get(trial):
            if recipe in index["revoked"]:
                raise ValueError("revoked qualification requires a fresh trial")
            record = store.read(recipe)
            if record["manifest"] != manifest or record["report"]["schema"] != GRID_SCHEMA:
                raise ValueError("conflicting qualification trial")
            launch = record["receipt"]["rounds"][0]["engines"][0]["launch"]
            if (launch["inventory"] != plan["inventory"] or launch["allocation"]["machine"] != plan["machine"]
                    or launch["device_fingerprints"] != plan["devices"]):
                raise ValueError("trial belongs to another machine")
            device, = launch["allocation"]["devices"]
            if plan.setdefault("device_id", device) != device:
                raise ValueError("trial belongs to another device")
            completed[key] = recipe
    pending = {key: c for key, c in candidates.items() if key not in completed and key not in rejected}
    if pending:
        plan["device_id"] = _measured_device(store, plan)
        if "weight_sources" in manifest:
            published_base = verify_encodings(manifest, plan["artifacts"])
    staged = {}
    trials = {key: [] for key in pending}
    for key, candidate in pending.items():
        with recheck(key):
            staged[key] = _stage(store.client, plan, manifest, candidate)
    levels = [(n, False) for n in range(1, policy["replicas"] + 1)]
    if policy["compute"]:
        levels.append((1, True))
    for count, compute in levels:
        for repeat in range(3):
            for key, candidate in pending.items():
                if key in rejected:
                    continue
                with recheck(key, scoring=True):
                    trials[key].append(_round(store, plan, manifest, candidate, *staged[key], repeat, count, compute))
    for key, candidate in pending.items():
        if key in rejected:
            continue
        with recheck(key):
            points, limits = _aggregate(manifest, candidate, hardware, policy, trials[key])
        report = dict(schema=GRID_SCHEMA, manifest=digest(manifest), candidate=key, execution=execution,
                      trial=plan["trial"], harness=f"gguf-grid-v{GRID_SCHEMA}", disposition="pass",
                      failures=[], curves=points, limits=limits)
        receipt = dict(policy=policy, rounds=trials[key], sha256=digest(report))
        if "weight_sources" in manifest:
            receipt["published_base"] = published_base
            if candidate["weights"] != reference:
                receipt["reference_recipe"] = completed[anchor]
        record = dict(manifest=manifest, execution=hardware, receipt=receipt, report=report)
        completed[key] = store._commit(record, coverage=coverage[key], started=index["generation"])
    return [completed[key] for key in candidates if key not in rejected]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--store", type=Path, required=True)
    common.add_argument("--scope", required=True)
    run = commands.add_parser("run", parents=[common])
    run.add_argument("manifest", type=Path)
    run.add_argument("--plan", type=Path, required=True)
    preview = commands.add_parser("plan", parents=[common])
    preview.add_argument("--plan", type=Path, action="append", required=True)
    preview.add_argument("--model", required=True)
    preview.add_argument("--window", type=int, required=True)
    preview.add_argument("--draft-method", required=True, help="exact speculative method or none")
    args = parser.parse_args()
    store = QualificationStore(args.store, Client(timeout=60))
    if args.command == "plan":
        classes = {}
        for path in args.plan:
            probe = _parse(path.read_bytes())
            key = probe["inventory"], tuple(probe["devices"])
            if classes.setdefault(key, probe["hardware"]) != probe["hardware"]:
                parser.error("conflicting execution classes")
        method = None if args.draft_method == "none" else args.draft_method
        generation, engines = store.slot_plan(args.scope, args.model, classes, args.window, method)
        for engine in engines.values():
            del engine["slots"]
        print(json.dumps(dict(generation=generation, engines=engines), sort_keys=True))
        return
    manifest = parse_manifest(args.manifest.read_bytes())
    plan = _parse(args.plan.read_bytes())
    recipes = qualify(store, manifest, plan)
    generation = store.generation
    classes = {(plan["inventory"], tuple(plan["devices"])): plan["hardware"]}
    for recipe in recipes:
        launch = store.read(recipe)["receipt"]["rounds"][0]["engines"][0]["launch"]
        store._execution_class(launch["allocation"], classes)
    store.approve_all(args.scope, recipes, generation)
    print(json.dumps(recipes))
