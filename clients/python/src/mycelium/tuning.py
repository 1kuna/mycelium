"""Find faster settings for regularly used models, using only time nobody else wants.

Each trial is an ordinary low-priority, preemptible job, so the queue decides
when it runs and stops it the moment other work needs the room. There is no
idle detector here. At most one trial waits per device, and results live in
the qualification store.

Settings are steps away from the engine command's own flags. Evidence and
settings belong to one identity: the exact weights, engine, environment,
machine inventory (with its driver) and device. A change to any of them
starts again from the command's flags.
"""
from collections import defaultdict
from contextlib import suppress
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
import secrets
import tempfile
import time

from .checkpoint import _atomic_local
from .client import APIError, REQUEST_ERRORS, TERMINAL, _normalize
from .engine_pool import KNOBS
from .gguf import Refusal, measured
from .qualification import QualificationStore, _canonical, digest

# "Something we're using regularly", never a model one job needed once.
REGULAR_DAYS = 3
RECENT_DAYS = 7
MIN_PROMPT_BYTES = 1024


def today(clock):
    return datetime.fromtimestamp(clock(), timezone.utc).date()


def regular_use(usages, clock):
    """Total prompt bytes and the typical size, or None if use is occasional."""
    oldest = (today(clock) - timedelta(days=RECENT_DAYS)).isoformat()
    days = defaultdict(lambda: [0, 0])
    for usage in usages:
        for day, (turns, total) in usage.items():
            if day > oldest:
                days[day][0] += turns
                days[day][1] += total
    if len(days) < REGULAR_DAYS:
        return None
    turns, total = (sum(row[i] for row in days.values()) for i in (0, 1))
    # A power of two, so ordinary drift in size doesn't restart the search.
    return total, 1 << (max(MIN_PROMPT_BYTES, total // turns).bit_length() - 1)


def engine_of(job):
    return next(s for s in job["run"]["sidecars"] if s["name"] == "engine")


def identity(job, inventory, device):
    files = {name: ref["sha256"] for name, ref in (job.get("files") or {}).items() if not name.startswith("relay.")}
    engine = engine_of(job)
    parts = [job.get("model_snapshots"), job.get("environment"), files, engine["command"], engine.get("env"),
             job["needs"].get("memory_gb"), inventory["fingerprint"], device["fingerprint"]]
    return hashlib.sha256(json.dumps(parts, sort_keys=True).encode()).hexdigest()


def placement(job):
    """The job's own machine and device limits, wherever its author wrote them."""
    advanced = job.get("advanced") or {}
    allowed = job.get("allowed_machines") or advanced.get("allowed_machines")
    excluded = job.get("excluded_machines") or advanced.get("excluded_machines") or ()
    return allowed, excluded, (job["needs"].get("gpu") or {}).get("devices")


def eligible(job, machines):
    """Every lent device that could hold this engine, one per identical set on a machine."""
    job = _normalize(job)
    allowed, excluded, pinned = placement(job)
    platforms = set((job["needs"].get("platform") or {}).get("required") or ())
    targets = job.get("targets") or ()
    needed = job["needs"].get("memory_gb", 0) * (1 << 30)
    for machine in machines:
        inventory = machine.get("inventory") or {}
        kind = inventory.get("kind") or {}
        if (not machine.get("fresh") or machine.get("disabled") or not machine.get("lending")
                or (allowed and machine["id"] not in allowed) or machine["id"] in excluded):
            continue
        alike = {}
        for device in inventory.get("devices") or []:
            capacity = inventory["ram_bytes"] if device.get("unified") else device["memory_bytes"]
            fits = not targets or any(t.get("platform") == device["platform"] and t.get("os") in (None, "", kind.get("os"))
                                      and t.get("arch") in (None, "", kind.get("arch")) for t in targets)
            if (device["platform"] in platforms and fits and capacity >= needed and not device.get("fault")
                    and not (machine.get("devices_off") or {}).get(device["id"])
                    and (not pinned or device["id"] in pinned)):
                alike.setdefault(device["fingerprint"], []).append(device)
        for devices in alike.values():
            yield machine, inventory, devices


def verdict(report):
    """A win is faster in every pairing, with no width clearly slower and every answer correct.

    Identical runs differ too. A width is clearly slower only when it lost by
    more than identical runs in this same trial ever differed.
    """
    if report["stopped"]:
        if report["stopped"].startswith("incumbent"):
            return "invalid", report["stopped"]
        return "lost", report["stopped"]
    runs = {arm: [r for r in report["runs"] if r["arm"] == arm] for arm in ("incumbent", "candidate")}
    if any(len(rows) != 2 for rows in runs.values()):
        return "invalid", "incomplete"
    before, after = ([r["total_ms"] for r in runs[arm]] for arm in ("incumbent", "candidate"))
    if max(after) >= min(before):
        return "lost", "not_clearly_faster"
    times = {arm: [[p["elapsed_ms"] for p in pair] for pair in zip(*(r["phases"] for r in rows))]
             for arm, rows in runs.items()}
    noise = max(max(pair) / min(pair) for pairs in times.values() for pair in pairs)
    for phase, old, new in zip(runs["incumbent"][0]["phases"], times["incumbent"], times["candidate"]):
        if min(new) > max(old) * noise:
            return "lost", f"slower_at_{phase['width']}"
    return "won", "faster"


def next_change(entry, workload, day):
    """The next untested single step from the current settings, or None when nothing is left.

    A win or loss on time can be noise, so whichever comes twice in fresh
    trials decides. Any other loss decides at once. A pair is never decided
    twice, so the search always ends.
    """
    current = entry["steps"]
    rows = [t for t in entry["trials"] if t["workload"] == workload]
    # A trial that could not measure says nothing. Try again another day.
    if any(t["outcome"] == "invalid" and t["day"] == day for t in rows):
        return None
    known = next((t["knobs"] for t in reversed(rows) if t.get("knobs")), KNOBS)
    for knob in KNOBS:
        if knob not in known:
            continue
        for step in (1, -1):
            changed = {**current, knob: current.get(knob, 0) + step}
            changed = {name: value for name, value in changed.items() if value}
            if changed in entry["undone"]:
                continue
            decided = [t for t in rows if t["outcome"] != "invalid"
                       and (t["from"], t["to"]) in ((current, changed), (changed, current))]
            wins = [t for t in decided if t["from"] == current and t["outcome"] == "won"]
            slow = [t for t in decided if t["from"] == current and t["reason"].startswith(("slower", "not_clearly_faster"))]
            if len(decided) == len(wins) + len(slow) and max(len(wins), len(slow)) < 2:
                return knob, changed
    return None


def seconds(duration):
    units = dict(h=3600, m=60, s=1)
    parts = re.findall(r"(\d+)([hms])", duration or "")
    return sum(int(n) * units[u] for n, u in parts) or 600


def blank():
    return dict(steps={}, history=[], undone=[], trials=[])


class Tuner:
    def __init__(self, client, pools, directory, *, clock=time.time):
        self.client, self.pools, self.clock = client, pools, clock
        self.store = QualificationStore(directory, client)

    def read(self):
        return self.store._load().get("tuning") or dict(engines={}, pending={})

    def change(self, update):
        with self.store._writer():
            index = self.store._load()
            state = index.setdefault("tuning", dict(engines={}, pending={}))
            result = update(state)
            index["generation"] += 1
            self.store._save(index)
        return result

    def machines(self):
        return self.client.status(sections="machines")["machines"]

    # Serving

    def observe(self, usage, size):
        """Keep daily counts and sizes only. Prompts are never stored."""
        day = today(self.clock)
        turns, total = usage.get(day.isoformat(), (0, 0))
        usage[day.isoformat()] = [turns + 1, total + size]
        oldest = (day - timedelta(days=RECENT_DAYS)).isoformat()
        for old in [name for name in usage if name <= oldest]:
            del usage[old]

    def configure(self, job, spec):
        """Give a new engine the settings measured for whichever device it gets."""
        engines = {key: e["steps"] for key, e in self.read()["engines"].items() if e["steps"]}
        if not engines:
            return spec
        table = {}
        for machine, inventory, devices in eligible(job, self.machines()):
            if steps := engines.get(identity(job, inventory, devices[0])):
                table.update({f"{machine['id']}/{d['selector']}": steps for d in devices})
        if table:
            spec = deepcopy(spec)
            engine_of(spec).setdefault("env", {})["ENGINE_SETTINGS"] = json.dumps(table, sort_keys=True)
        return spec

    # Trials

    def wanted(self, machines):
        """What each device could usefully test, the most used model first."""
        models = defaultdict(list)
        for pool in self.pools():
            models[pool.model].append(pool)
        devices = defaultdict(list)
        for pools in models.values():
            # The gateway counts turns on another thread. Read a copy.
            use = regular_use([dict(pool.state.usage) for pool in pools], self.clock)
            if not use:
                continue
            for pool in pools:
                for machine, inventory, alike in eligible(pool.job, machines):
                    slot = digest([machine["id"], alike[0]["fingerprint"]])
                    devices[slot].append(dict(weight=use[0], workload=use[1], pool=pool, machine=machine["id"],
                                              device=alike[0]["id"], every=len(alike) == len(inventory["devices"]),
                                              identity=identity(pool.job, inventory, alike[0])))
        for rows in devices.values():
            rows.sort(key=lambda row: -row["weight"])
        return devices

    def step(self):
        """Settle finished trials, then keep one queued on every device with something left to try."""
        machines = self.machines()
        wanted = self.wanted(machines)
        reporting = {m["id"] for m in machines if m.get("fresh")}
        # Report cancellation failures after processing the other devices.
        cancel_error = None
        unsettled_machines = set()
        for slot, trial in self.read()["pending"].items():
            if trial["machine"] in reporting:
                error = self.settle(slot, trial, wanted.get(slot, ()))
                cancel_error = cancel_error or error
                if error is not None and slot not in wanted:
                    # A new fingerprint may name the same device. The old
                    # trial could have been eligible on any device here.
                    unsettled_machines.add(trial["machine"])
        state = self.read()
        for slot, rows in wanted.items():
            if slot in state["pending"]:
                continue
            for row in rows:
                if row["machine"] in unsettled_machines:
                    continue
                entry = state["engines"].get(row["identity"]) or blank()
                if found := next_change(entry, row["workload"], today(self.clock).isoformat()):
                    self.submit(slot, row, entry["steps"], *found)
                    break
        if cancel_error is not None:
            raise cancel_error

    def settle(self, slot, trial, rows):
        entry = self.read()["engines"].get(trial["identity"]) or blank()
        current = any((r["identity"], r["workload"]) == (trial["identity"], trial["workload"]) for r in rows)
        job = None
        if trial["job"]:
            try:
                job = self.client.get(trial["job"])
            except APIError as exc:
                if exc.status != 404:
                    raise
        if job is None or not current or entry["steps"] != trial["from"]:
            # The driver, engine or settings changed, or the submit was lost.
            # Keep the slot and its key until the queue has fenced the job.
            try:
                self.client.cancel_submission(trial["project"], trial["key"])
            except REQUEST_ERRORS as error:
                return error
            self.change(lambda state: state["pending"].pop(slot, None))
        elif job["state"] in TERMINAL:
            self.record(slot, trial, job)

    def record(self, slot, trial, job):
        """Only a completed attempt has a report, so an interrupted one can't be counted."""
        row = {key: trial[key] for key in ("workload", "from", "to")}
        row.update(day=today(self.clock).isoformat(), job=job["id"])
        if job["state"] == "succeeded":
            with tempfile.TemporaryDirectory() as tmp:
                path = self.client.download_result(job["id"], "report.json", Path(tmp, "report.json"))
                report = json.loads(path.read_bytes())
            outcome, reason = verdict(report)
            evidence = dict(schema="tuning-1", trial=trial, report=report, attempt=job["attempt"],
                            finished_at=job.get("finished_at"))
            with suppress(Refusal):
                evidence["peak_mib"] = measured(job)
            row.update(outcome=outcome, reason=reason, record=digest(evidence))
            for arm in ("incumbent", "candidate"):
                if runs := [r for r in report["runs"] if r["arm"] == arm]:
                    row[arm] = dict(settings=runs[0]["settings"], total_ms=[r["total_ms"] for r in runs])
                    row["knobs"] = sorted(runs[0]["settings"])
            _atomic_local(self.store.root / (row["record"] + ".record"), _canonical(evidence))
        else:
            row.update(outcome="invalid", reason="trial_" + job["state"])

        def update(state):
            entry = state["engines"].setdefault(trial["identity"], blank())
            state["pending"].pop(slot, None)
            if entry["steps"] != trial["from"]:  # undone while we read the result
                return
            entry.update(model=trial["model"], machine=trial["machine"], device=trial["device"])
            entry["trials"].append(row)
            wins = [t for t in entry["trials"] if (t["workload"], t["from"], t["to"], t["outcome"])
                    == (trial["workload"], trial["from"], trial["to"], "won")]
            if row["outcome"] == "won" and len(wins) >= 2:
                entry["history"].append(entry["steps"])
                entry["steps"] = trial["to"]

        self.change(update)

    def submit(self, slot, row, current, knob, changed):
        pool = row["pool"]
        trial = dict(key="tune-" + secrets.token_hex(16), job=None, identity=row["identity"], model=pool.model,
                     project=pool.job["project"], machine=row["machine"], device=row["device"],
                     workload=row["workload"], **{"from": current, "to": changed})
        spec = trial_job(pool.job, row, dict(knob=knob, incumbent=current, candidate=changed))
        source = Path(__file__).with_name("bench.py")
        spec["files"]["bench.py"] = self.client.upload_file(source, project=spec["project"], class_=spec["class"])
        # Journal the key first. A lost reply is cancelled by key, not repeated.
        self.change(lambda state: state["pending"].update({slot: trial}))
        try:
            job = self.client.submit(dict(spec, submission_key=trial["key"]))
        except APIError as exc:
            if exc.status >= 500:
                raise
            self.record(slot, trial, dict(id=None, state=f"refused_{exc.code or exc.status}"))
            return
        self.change(lambda state: state["pending"][slot].update(job=job["id"]))

    # Operator

    def undo(self, model, machine=None):
        """Return to the previous settings and never pick the undone ones again."""
        def update(state):
            undone = []
            for entry in state["engines"].values():
                if entry.get("model") == model and entry["history"] and machine in (None, entry["machine"]):
                    entry["undone"].append(entry["steps"])
                    entry["steps"] = entry["history"].pop()
                    undone.append(dict(machine=entry["machine"], device=entry["device"], steps=entry["steps"]))
            return undone
        return self.change(update)

    def status(self):
        state = self.read()
        rows = []
        for key, entry in state["engines"].items():
            trying = next((dict(job=t["job"], to=t["to"]) for t in state["pending"].values() if t["identity"] == key), None)
            rows.append(dict(model=entry["model"], machine=entry["machine"], device=entry["device"], steps=entry["steps"],
                             previous=entry["history"][-1] if entry["history"] else None, trying=trying,
                             trials=entry["trials"]))
        rows += [dict(model=t["model"], machine=t["machine"], device=t["device"], steps={}, previous=None,
                      trying=dict(job=t["job"], to=t["to"]), trials=[])
                 for t in state["pending"].values() if t["identity"] not in state["engines"]]
        return rows


def trial_job(job, row, change):
    """The service's own engine job, with the benchmark in place of the relay."""
    job = _normalize(job)
    engine = engine_of(job)
    readiness = engine["readiness"]
    config = dict(change, command=engine["command"], env=engine.get("env") or {}, health=readiness["path"],
                  ready_seconds=seconds(readiness.get("timeout")), prompt_bytes=row["workload"])
    spec = {key: job[key] for key in ("project", "environment", "model_snapshots", "targets", "needs", "disk",
                                      "memory_limit_gb", "isolation", "advanced") if key in job}
    advanced = spec.get("advanced") or {}
    reasons = {**(advanced.pop("requirement_reasons", None) or {}), **(job.get("requirement_reasons") or {})}
    for name in ("allowed_machines", "excluded_machines"):
        advanced.pop(name, None)
    reason = "architecture: measure this exact machine and device"
    spec.update({"name": "tune-" + job["name"], "class": "experiment", "job_priority": "low", "preemptible": True, "replica_spare": True,
                 "allowed_machines": [row["machine"]], "requirement_reasons": {**reasons, "host": reason},
                 "files": {name: ref for name, ref in job["files"].items() if not name.startswith("relay.")},
                 "outputs": {"report.json": "results"},
                 "run": {"command": ["python3", "bench.py", json.dumps(config, sort_keys=True)]}})
    if env := job["run"].get("env"):
        spec["run"]["env"] = env
    if not row["every"]:
        spec["needs"]["gpu"] = dict(spec["needs"].get("gpu") or {}, devices=[row["device"]])
        spec["requirement_reasons"]["device"] = reason
    if not advanced.get("exclusive"):
        spec["exclusive_device"] = True
    return spec
