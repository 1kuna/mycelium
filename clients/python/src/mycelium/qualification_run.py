"""One operator runs on the measured worker, outside all attempt sandboxes."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from datetime import datetime
import hashlib
import json
from pathlib import Path
import secrets
import socket
from threading import Event

from .client import Client
from .performance import summarize
from .qualification import (QualificationStore, _allocation, _canonical, _design_cells, _execution,
                            _fields, _match, _memory_fields, _parse, _positive, _queue_peaks,
                            _sources, _verify_launch, digest, parse_manifest, sidecar_command)
from .qualification_gguf import Engine, check_suite


# Main holds the job open. Only the operator dials the attested engine.
_HOLD = """import hashlib, select, socket, sys
with socket.create_connection(('127.0.0.1', int(sys.argv[1]))) as conn:
    if sys.argv[2] == 'compute':
        block = bytes(8 << 20)
        while not select.select([conn], [], [], 0)[0]:
            hashlib.sha256(block).digest()
    sys.exit(0 if conn.recv(1) == b'1' else 1)
"""


def _stage(client, plan, manifest, candidate):
    pins = {".myce-source.tar": candidate["engine"]["environment"],
            "engine/archive": candidate["engine"]["archive"]}
    for role, source in _sources(manifest, candidate).items():
        for part in source["files"]:
            pins[role + "/" + part["name"]] = part["sha256"]
    key = Path(plan["key"]).read_bytes()
    if not key.strip():
        raise ValueError("empty engine credential")
    pins["relay.key"] = hashlib.sha256(key).hexdigest()
    files = {}
    for name, sha in pins.items():
        path = plan["key"] if name == "relay.key" else plan["artifacts"][sha]
        ref = client.upload_file(path, project=plan["project"], class_="eval")
        _match(name, ref["sha256"], sha)
        files[name] = ref
    return files, key.decode().strip()


def _spec(plan, manifest, candidate, files, port, key, compute):
    hardware = plan["hardware"]
    limits = plan["policy"]["limits"]
    command = ["python3", "-I", "-c", _HOLD, str(port), "compute" if compute else "wait"]
    run = dict(command=command)
    if compute:
        needs = dict(platform=["cpu"], cpu_cores=1, memory_gb=1, network=True)
    else:
        host = limits.get("host_bytes", 0)
        device = limits.get("combined_bytes", limits.get("device_bytes"))
        needs = dict(platform=[hardware["backend"]], cpu_cores=candidate["cores"],
                     memory_gb=device / 2**30, host_memory_gb=host / 2**30, network=True)
        run["sidecars"] = [dict(name="engine", port=0, command=sidecar_command(manifest, candidate),
                                readiness=dict(path="/health", timeout=f"{plan['timeout']}s"))]
    cap = needs["host_memory_gb"] if needs.get("host_memory_gb") else needs["memory_gb"]
    return {"name": "qualification", "class": "eval", "project": plan["project"],
            "isolation": "sandboxed", "submission_key": key, "preemptible": True,
            "wall_time": f"{plan['timeout']}s", "logs": "none", "memory_limit_gb": cap,
            "run": run, "needs": needs,
            "advanced": {"pin": {"host": plan["machine"], "reason": "architecture: measured execution class"}},
            **({} if compute else {"prepare_source": True, "files": files})}


def _stamp(value):
    # RFC3339Nano allows up to nine digits. Python 3.10 accepts six.
    import re
    value = re.sub(r"\.(\d+)", lambda m: "." + m[1][:6].ljust(6, "0"), value)
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _setup(custody):
    # Direct frozen bundles are staged, never built on the worker.
    root = Path(custody["custody"]["dirs"]["Root"])
    loaded = _stamp((root / ".myce-started").read_text())
    return dict(staging_us=custody["staging"] // 1000, build_us=0,
                load_us=round((loaded - _stamp(custody["started_at"])).total_seconds() * 1e6))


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
    launch = custody["launch"]
    if (job["state"] != "running" or job["machine"] != plan["machine"]
            or launch["command"] != spec["run"]["command"] or launch["class"] != "eval"
            or custody["session"] != job["session"] or custody.get("released") or custody.get("result")
            or custody["ref"] != dict(id=job["id"], attempt=job["attempt"])):
        raise ValueError("wrong competing job")
    yield dict(allocation=allocation, command=digest(launch["command"])), custody
    if store.client.get(job["id"])["state"] != "running" or _parse(path.read_bytes()) != custody:
        raise ValueError("competitor lost custody")


def _round(store, plan, manifest, candidate, files, token, repeat, replicas, compute):
    client = store.client
    classes = {(plan["inventory"], tuple(plan["devices"])): plan["hardware"]}
    jobs, specs, engines, custody, connections = [], [], [], [], []
    keys = []
    # A new launch owns new control sockets. Only retries of this exact
    # submission may share its cancellation key.
    nonce = secrets.token_hex(16)
    try:
        with ExitStack() as stack:
            for i in range(replicas + int(compute)):
                listener = stack.enter_context(socket.socket())
                listener.bind(("127.0.0.1", 0))
                listener.listen()
                listener.settimeout(plan["timeout"])
                key = digest([nonce, plan["trial"], repeat, replicas, compute, i])
                spec = _spec(plan, manifest, candidate, files, listener.getsockname()[1], key, i == replicas)
                specs.append(spec)
                keys.append(key)
                jobs.append(client.submit(spec))
                try:
                    conn, _ = listener.accept()
                except TimeoutError as exc:
                    job = client.get(jobs[-1]["id"])
                    raise ValueError(f"eval failed to start: {job['id']} {job['state']}") from exc
                connections.append(stack.enter_context(conn))
            jobs = [client.get(j["id"]) for j in jobs]
            if any(j["attempt"] != 1 for j in jobs):
                raise ValueError("interrupted eval")
            _isolated(plan, jobs)
            with ExitStack() as witnesses:
                for job in jobs[:replicas]:
                    _, launch, record = witnesses.enter_context(store.witness(
                        job["id"], plan["custody"], classes, manifest, candidate))
                    _match("machine", launch["allocation"]["machine"], plan["machine"])
                    _match("staged files", launch["sidecar"]["files"],
                           {k: v for k, v in files.items() if k != ".myce-source.tar"})
                    engines.append(dict(launch=launch, setup=_setup(record)))
                    custody.append(record)
                competitor = None
                if compute:
                    competitor, record = witnesses.enter_context(_competitor(store, jobs[-1], specs[-1], plan))
                    custody.append(record)
                clients = [Engine(e["launch"]["sidecar"]["port"], token, manifest["target"]["model"],
                                  candidate, plan["timeout"]) for e in engines]
                batches = _measure(clients, custody, plan, candidate, manifest["workloads"], repeat)
                _isolated(plan, jobs)
            for conn in connections:
                conn.sendall(b"1")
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
        return dict(repeat=repeat, engines=engines, competitor=competitor, batches=batches)
    except BaseException:
        with ExitStack() as cleanup:
            for key in keys:
                cleanup.callback(client.cancel_submission, plan["project"], key)
        raise


def _schedule(grid, slots, replicas):
    short = min((k for k in grid if grid[k]["output_tokens"] <= 128), key=lambda k: grid[k]["prompt_tokens"])
    window = max(sum(v.values()) for v in grid.values())
    full = max((k for k in grid if 8 * grid[k]["prompt_tokens"] >= 7 * window),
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
    checked = set()
    for mode, width, names in _schedule(grid, candidate["slots"], replicas):
        with ThreadPoolExecutor(len(names) * replicas) as pool:
            first = Event()
            pending = []
            for i, engine in enumerate(engines):
                if mode == "stagger" and i == 1 and not first.wait(plan["timeout"]):
                    raise ValueError("missing peer decode")
                for slot, name in enumerate(names):
                    cases = plan["suite"][name]
                    ordinal = slot // 2 if mode == "burst" else slot
                    index = (repeat + i * width + ordinal) % len(cases)
                    case = cases[index]
                    checked.add((i, name, index))
                    pending.append((i, name, pool.submit(engine.generate, case, grid[name], first)))
            turns = [dict(f.result(), engine=i, workload=name) for i, name, f in pending]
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
                     simultaneous_rss_bytes=max(sum(before["rss"]), sum(after["rss"])),
                     disk_bytes=max(before["disk_bytes"], after["disk_bytes"]),
                     scratch_bytes=max(before["scratch_bytes"], after["scratch_bytes"]))
        batches.append(batch)
        before = after
    # Check all remaining reference cases (including boundary needles) even
    # when a cell has more cases than the timed grid has independent slots.
    for i, engine in enumerate(engines):
        for name, cases in plan["suite"].items():
            for index, case in enumerate(cases):
                if (i, name, index) not in checked:
                    engine.generate(case, grid[name], Event())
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


def _aggregate(manifest, candidate, hardware, policy, rounds):
    grid = manifest["workloads"]
    limits = policy["limits"]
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
        total = dict.fromkeys(memory, 0)
        for receipt in engines + ([competitor] if competitor else []):
            launch = receipt.get("launch")
            allocation = (launch or receipt)["allocation"]
            if allocation["job"] in ids or not receipt["finished_at"]:
                raise ValueError("duplicate or unfinished attempt")
            ids.add(allocation["job"])
            if launch:
                _verify_launch(launch, allocation, hardware, candidate, manifest)
                actual = (allocation["machine"], allocation["devices"], launch["inventory"], launch["device_fingerprints"])
                if identity is None:
                    identity = actual
                if actual != identity:
                    raise ValueError("replicas did not share the same hardware")
                _positive(receipt["setup"], "load_us")
            elif receipt is not competitor or allocation["machine"] != identity[0]:
                raise ValueError("missing competing workload")
            pools = receipt["peak_bytes"]
            for pool in ["ram", *allocation["devices"]] if len(memory) > 1 else ["ram"]:
                field = memory[0] if pool == "ram" else "device_bytes"
                _positive(pools, pool)
                if pools[pool] > limits[field]:
                    raise ValueError("peak exceeds per-job envelope")
                total[field] += pools[pool]
                if launch:
                    peaks[field] = max(peaks[field], pools[pool])
        # Sum the individual high waters. Even non-coincident peaks must fit.
        for field, value in total.items():
            if value > policy["budget"][field]:
                raise ValueError("combined peak exceeds sharing budget")
        schedule = _schedule(grid, candidate["slots"], n)
        for batch, (mode, width, names) in zip(group["batches"], schedule, strict=True):
            if (batch["mode"], batch["occupancy"]) != (mode, width):
                raise ValueError("incomplete workload schedule")
            turns = batch["turns"]
            for index, (turn, name) in enumerate(zip(turns, names * n, strict=True)):
                if (turn["engine"] != index // len(names) or turn["workload"] != name
                        or any(turn[k] != v for k, v in grid[name].items())):
                    raise ValueError("workload or occupancy mismatch")
                _positive(turn, "elapsed_us first_us prefill_us decode_us")
            _check_overlap(batch)
            _positive(batch, "elapsed_us simultaneous_rss_bytes disk_bytes")
            cpu = batch["process_cpu_us"]
            if (len(cpu) != n + int(bool(competitor)) or any(v < 0 for v in cpu)
                    or sum(cpu[:n]) != batch["cpu_us"] or (competitor and not cpu[-1])):
                raise ValueError("incomplete CPU measurement")
            if batch["elapsed_us"] != max(t["start_us"] + t["elapsed_us"] for t in turns):
                raise ValueError("elapsed time differs from final completion")
            setup = {k: max(e["setup"][k] for e in engines) if mode == "cold" else 0
                     for k in ("staging_us", "build_us", "load_us")}
            samples.append(dict(batch, **setup, peak_bytes=total, total_us=batch["elapsed_us"] + sum(setup.values()),
                                replicas=n, competitor=bool(competitor), workload=names[0] if mode != "burst" else "mixed"))
    if expected:
        raise ValueError("incomplete cold, warm or sharing repetitions")
    return summarize(samples), dict(peaks, cores=candidate["cores"], cards=candidate["cards"],
                                    disk_bytes=max(b["disk_bytes"] for b in samples),
                                    scratch_bytes=max(b["scratch_bytes"] for b in samples))


def validate_grid(record):
    manifest = parse_manifest(_canonical(record["manifest"]))
    report, hardware, receipt = record["report"], record["execution"], record["receipt"]
    _match("manifest", report["manifest"], digest(manifest))
    _match("policy", digest(receipt["policy"]), manifest["policy"])
    _match("execution", report["execution"], digest(hardware))
    _match("report", receipt["sha256"], digest(report))
    candidate = next(c for c in manifest["candidates"] if digest(c) == report["candidate"])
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
    _fields(policy, "limits budget replicas compute")
    _positive(policy, "replicas")
    if type(policy["compute"]) is not bool or not isinstance(plan["trial"], str) or not plan["trial"].strip():
        raise ValueError("declare competing compute and a distinct trial")
    for field in _memory_fields(hardware):
        _positive(policy["limits"], field)
        _positive(policy["budget"], field)
        capacity = hardware["device_bytes" if field == "device_bytes" else "ram_bytes"]
        if not policy["limits"][field] <= policy["budget"][field] <= capacity:
            raise ValueError("invalid sharing budget")
    candidates = sorted(manifest["candidates"], key=lambda c: c["slots"])
    trials = {}
    for candidate in candidates:
        _design_cells(manifest["workloads"], candidate["window"])
        check_suite(manifest, candidate, plan["suite"], policy, hardware)
        sidecar_command(manifest, candidate)
        trials[digest(candidate)] = []
    if len(trials) != len(candidates):
        raise ValueError("duplicate candidate")
    # A lost reply after sealing must not submit another grid. Reuse only the
    # complete digest-bound record for this exact machine, policy and suite.
    index = store._load()
    completed = {}
    for key in trials:
        trial = digest([key, digest(hardware), manifest["suite"], plan["trial"]])
        if recipe := index["trials"].get(trial):
            record = store.read(recipe)
            if record["manifest"] != manifest or record["report"]["schema"] != 2:
                raise ValueError("conflicting qualification trial")
            launch = record["receipt"]["rounds"][0]["engines"][0]["launch"]
            if (launch["inventory"] != plan["inventory"] or launch["allocation"]["machine"] != plan["machine"]
                    or launch["device_fingerprints"] != plan["devices"]):
                raise ValueError("trial belongs to another machine")
            completed[key] = recipe
    pending = [c for c in candidates if digest(c) not in completed]
    staged = {digest(c): _stage(store.client, plan, manifest, c) for c in pending}
    levels = [(n, False) for n in range(1, policy["replicas"] + 1)]
    if policy["compute"]:
        levels.append((1, True))
    for count, compute in levels:
        for repeat in range(3):
            for candidate in pending:
                key = digest(candidate)
                trials[key].append(_round(store, plan, manifest, candidate, *staged[key], repeat, count, compute))
    for candidate in pending:
        key = digest(candidate)
        points, limits = _aggregate(manifest, candidate, hardware, policy, trials[key])
        report = dict(schema=2, manifest=digest(manifest), candidate=key, execution=digest(hardware),
                      trial=plan["trial"], harness="gguf-grid-v2", disposition="pass",
                      failures=[], curves=points, limits=limits)
        receipt = dict(policy=policy, rounds=trials[key], sha256=digest(report))
        record = dict(manifest=manifest, execution=hardware, receipt=receipt, report=report)
        completed[key] = store._commit(record)
    return [completed[digest(c)] for c in candidates]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", choices=["run"])
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--plan", type=Path, required=True)
    parser.add_argument("--store", type=Path, required=True)
    parser.add_argument("--scope", required=True)
    args = parser.parse_args()
    store = QualificationStore(args.store, Client(timeout=60))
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
