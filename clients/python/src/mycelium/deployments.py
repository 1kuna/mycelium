"""Authenticated model and capacity management on the project chat origin."""
import argparse
import asyncio
import hashlib
import hmac
import json
import math
from pathlib import Path
import secrets
import tempfile

from aiohttp import web

from .client import ReplicaCapacityError
from .gguf import MAX_SLOTS, Model, Refusal, TARGETS, capacity, measured, memory, plan, project
from .serving import (DEFAULT_IDLE_SECONDS, Gateway, PoolState, admit, authorize, environment_files,
                      drain_engines, error, handle_errors, maintain, reconcile_status, residency, restore, serve, stage, targets)


def demand(body, *, deploy=False):
    fields = body.keys() & {"replicas", "agents", "slots"}
    if len(fields) != 1:
        raise Refusal(400, "invalid_count", "supply replicas or slots")
    name = fields.pop()
    count = body.pop(name)
    minimum = 0 if name == "replicas" and not deploy else 1
    if type(count) is not int or not minimum <= count <= 256:
        raise Refusal(400, "invalid_count", f"supply an integer between {minimum} and 256")
    return ("replicas" if name == "replicas" else "slots"), count


class Deployment:
    """Each backend has its own admission recipe and slots per loaded copy."""

    def __init__(self, context, pools):
        self.context = context
        self.pools = pools

    def targets(self):
        return [replica for _, _, replica in targets(self.pools)]

    def status(self, resident_only=False):
        primary = self.pools[0]
        snapshot = primary.job["model_snapshots"]["chat"]
        status = residency(self.pools, resident_only)
        status.update(repo=snapshot["repo"], revision=snapshot["revision"], context=self.context)
        changes = [pool.replacement for pool in self.pools if pool.replacement]
        if changes:
            status["replacement"] = "failed" if "failed" in changes else "starting"
        return status

    def check_replacement(self):
        status = self.status()
        if "replacement" in status:
            raise Refusal(409, "replica_reloading", "engine replacement " + status["replacement"],
                          available=status["replicas"])

    async def release(self):
        results = await asyncio.gather(*(pool.release() for pool in self.pools), return_exceptions=True)
        if any(isinstance(result, BaseException) for result in results):
            raise Refusal(503, "release_pending", "release unconfirmed, retry replicas=0")

    async def reserve(self, count):
        # Existing backend-specific copies count toward the target. Queue
        # new demand on the configured primary recipe across all its targets.
        self.check_replacement()
        for pool in self.pools:
            await pool.remove_finished()
            if pool.releasing:
                raise Refusal(503, "release_pending", "release unconfirmed, retry replicas=0")
        targets = [0] * len(self.pools)
        # Keep serving copies before waiting copies, across backends too.
        for i, pool in enumerate(self.pools):
            targets[i] = min(count, len(pool.live()))
            count -= targets[i]
        for i, pool in enumerate(self.pools):
            keep = min(count, pool.requested - targets[i])
            targets[i] += keep
            count -= keep
        targets[0] += count
        for pool, target in zip(self.pools, targets):
            if not target and not pool.requested:
                continue
            job = pool.job
            if target > pool.requested and (pool.live() or pool.state.high_water):
                job, _ = await measured_copy(pool)
            await pool.reserve(target, job)

    async def resize(self, unit, count, deadline=None):
        if count == 0:
            await self.release()
            return
        self.check_replacement()
        for pool in self.pools:
            await pool.remove_finished()
        current = self.status()
        available = current[unit]
        if current["replicas"] != current["requested_replicas"]:
            raise Refusal(409, "replica_reloading", "a replica is draining or reloading", available=available)
        if unit == "replicas" and count < available:
            raise Refusal(409, "release_required", "use queue=true on /v1/replicas to shrink", available=available)
        if available >= count:
            return
        if current["reload_held"]:
            raise Refusal(503, "not_ready", "capacity is held for another job")
        if deadline is None:
            deadline = asyncio.get_running_loop().time() + self.pools[0].startup
        previous = [set(pool.sets) for pool in self.pools]
        try:
            reason = "no more replicas fit"
            for pool in self.pools:
                while available < count:
                    try:
                        job, fits = await next_copy(pool, deadline)
                        width = pool.slots if unit == "slots" else 1
                        if not fits or (pool is self.pools[-1] and available + fits * width < count):
                            reason = "measured memory plus the worker reserve exceeds available room"
                            available += fits * width
                            break
                        failure = await pool.grow(pool.requested + 1, publish=False, job=job, deadline=deadline)
                    except Refusal as exc:
                        if exc.status != 409:
                            raise
                        reason = str(exc)
                        break
                    if failure is not None:
                        details = json.loads(failure.body)["error"]
                        reason = details["message"]
                        code = details.get("code", "startup_failed")
                        if code != "replica_capacity":
                            raise Refusal(failure.status, code, reason, available=current[unit])
                        break
                    available += width
            if available < count:
                raise Refusal(409, "replica_capacity", reason, available=available, unit=unit)
            if any(len(pool.live()) != pool.requested for pool in self.pools):
                raise Refusal(409, "replica_reloading", "capacity changed during startup",
                              available=self.status()[unit])
            for pool, old in zip(self.pools, previous):
                for key in pool.sets.keys() - old:
                    pool.publish(key)
        except BaseException:
            for pool, old in zip(self.pools, previous):
                for key in pool.sets.keys() - old:
                    pool.state.keys[key] = None
                    pool.state.save()
                    await pool.stop(key)
            raise


async def machines_after(client, child, deadline):
    """Wait only while a just-finished probe is still charged to a memory pool."""
    while True:
        status = await asyncio.to_thread(client.status, sections="machines")
        machines = status["machines"]
        if not child or not any(reading["ref"]["id"] == child for machine in machines
                                for reading in machine["sample"].get("attempts") or []):
            return machines
        remaining = deadline - asyncio.get_running_loop().time()
        if remaining <= 0:
            raise Refusal(409, "replica_capacity", "awaiting a memory reading after release")
        await asyncio.sleep(min(remaining, 0.5))


def check_room(batch, machines, targets):
    if not capacity(batch, memory(machines, targets)):
        raise Refusal(409, "replica_capacity", "measured memory plus the worker reserve exceeds available room",
                      required_device_mib=batch[1], required_host_mib=batch[2])


async def measured_copy(pool):
    needs = pool.job["needs"]
    batch = (pool.slots, math.ceil(needs["memory_gb"] * 1024),
             max(1, math.ceil(needs.get("host_memory_gb", 0) * 1024)))
    state = pool.state
    for child, replica in pool.live().items():
        job = await asyncio.to_thread(pool.client.get, child)
        if job["state"] != "running" or job["attempt"] != replica.attempt:
            raise Refusal(409, "replica_reloading", "a replica changed during measurement")
        for name, value in measured(job).items():
            state.high_water[name] = max(value, state.high_water.get(name, 0))
    if state.high_water:
        state.save()
        batch = project(batch, batch, state.high_water)
    job = dict(pool.job, needs=dict(needs, memory_gb=batch[1] / 1024, host_memory_gb=batch[2] / 1024))
    return job, batch


async def next_copy(pool, deadline):
    job, batch = await measured_copy(pool)
    needs = job["needs"]
    state = pool.state
    last = (state.deployment or {}).get("last_probe")
    machines = await machines_after(pool.client, last, deadline)
    fits = 0
    for ram, cards in memory(machines, pool.job["targets"]):
        device = max(batch[1], math.ceil(needs.get("min_device_memory_gb", 0) * 1024))
        floor = math.ceil(needs.get("min_host_memory_gb", 0) * 1024)
        host = max(batch[2], floor - device if cards is None else floor)
        fits += capacity((pool.slots, device, host), [(ram, cards)])
    return job, fits


def worker_job(args, project, snapshot, targets):
    environment = json.loads(args.job.read_bytes())["environment"]
    environment_files(environment, args.job.parent)
    return {
        "project": project, "name": "gguf", "class": "interactive", "preemptible": True,
        "model_snapshots": {"chat": snapshot}, "targets": targets, "environment": environment,
        "needs": {"platform": [target["platform"] for target in targets],
                  "cpu_cores": 4, "network": True, "memory_gb": 1, "host_memory_gb": 2},
        "disk": {"min_scratch_bytes": 2 << 30},
    }


async def probe(client, state, job, deadline):
    key = "fit-" + secrets.token_hex(16)
    state.keys[key] = None
    state.save()
    try:
        parent = await admit(client, dict(job, submission_key=key), 1, deadline)
        child = parent["fan_out"]["children"][0]
        result = await asyncio.to_thread(client.wait, child, timeout=max(0, deadline - asyncio.get_running_loop().time()))
        if result["state"] != "succeeded":
            raise Refusal(422, "probe_failed", "worker could not stage or size this GGUF",
                          cause=result.get("diagnostic_code"))
        return result
    except ReplicaCapacityError as exc:
        raise Refusal(409, exc.code, exc.reason) from exc
    finally:
        await asyncio.to_thread(state.recover, client)


async def measure(client, args, state, targets, slots, deadline):
    spec = state.deployment
    if "profile" not in spec:
        job = worker_job(args, state.owner[1], spec["snapshot"], targets)
        source = Path(__file__).with_name("llama.py")
        ref = await asyncio.to_thread(client.upload_file, source, project=job["project"], class_="interactive")
        filename = spec["snapshot"]["files"][0]
        job.update(files={"llama.py": ref}, outputs={"fit.json": "results"},
                   run={"command": ["python3", "llama.py", "fit", filename, str(spec["context"]), str(slots)]})
        result = await probe(client, state, job, deadline)
        with tempfile.TemporaryDirectory() as tmp:
            path = await asyncio.to_thread(client.download_result, result["id"], "fit.json", Path(tmp, "fit.json"))
            spec.update(profile=json.loads(path.read_bytes()), last_probe=result["id"], peaks=[])
        state.save()
    profile = spec["profile"]
    machines = await machines_after(client, spec["last_probe"], deadline)
    width = plan(profile, machines, targets, slots)[0]
    for index in range(len(spec["peaks"]), width):
        batch = profile[index]
        if index:
            batch = project(batch, profile[index - 1], spec["peaks"][-1])
        check_room(batch, machines, targets)
        job = await engine_job(client, args, state, targets, batch, relay=False)
        result = await probe(client, state, job, deadline)
        peak = measured(result)
        spec["peaks"].append(peak)
        spec.update(batch=project(profile[index], profile[index], peak), last_probe=result["id"])
        state.save()
        machines = await machines_after(client, result["id"], deadline)
    return spec["batch"]


async def engine_job(client, args, state, targets, batch, *, relay=True):
    spec = state.deployment
    width, device, host = batch
    alias, context = spec["model"], str(spec["context"])
    job = worker_job(args, state.owner[1], spec["snapshot"], targets)
    job["needs"].update(memory_gb=device / 1024, host_memory_gb=host / 1024)
    job["inputs"] = {"llama.py": Path(__file__).with_name("llama.py")}
    job["run"] = {
        "command": ["python3", "llama.py", "verify", alias, context, str(width)],
        "sidecars": [{"name": "engine", "port": 0, "memory_gb": device / 1024,
                      "command": ["python3", "llama.py", "serve", spec["snapshot"]["files"][0],
                                  context, str(width), alias, str(device), str(host)],
                      "readiness": {"path": "/health", "timeout": "15m"}}],
    }
    if all(t["platform"] == "cuda" for t in targets):
        job["advanced"] = {"memory_limit_gb": (device + host) / 1024}
    return await asyncio.to_thread(stage, client, job, args.job.parent, args.origin, args.cert, state.relay_key,
                                   relay=relay)


async def engine(client, args, token, state, targets):
    spec = state.deployment
    alias, width = spec["model"], spec["batch"][0]
    job = await engine_job(client, args, state, targets, spec["batch"])
    pool = Gateway(client, job, alias, token, state, width, args.startup_timeout,
                   idle=getattr(args, "idle_seconds", DEFAULT_IDLE_SECONDS))
    await pool.restore_sets()
    return Deployment(spec["context"], [pool])


class Deployments:
    def __init__(self, client, args, token, pools):
        self.client, self.args, self.token = client, args, token
        self.project = pools[0].job["project"]
        self.directory = Path(str(args.state_file) + ".models")
        self.directory.mkdir(mode=0o700, exist_ok=True)
        self.lock = asyncio.Lock()
        self.aliases = {args.model: Deployment(args.deploy_context, pools)}
        platforms = {t["platform"] for pool in pools for t in pool.job["targets"]}
        self.targets = [t for t in TARGETS if t["platform"] in platforms]

    def app(self):
        app = web.Application(client_max_size=8 << 20, middlewares=[handle_errors])
        app.router.add_get("/v1/deployments", self.status)
        app.router.add_get("/status", self.status)
        app.router.add_post("/v1/drain", self.drain)
        app.router.add_post("/v1/resume", self.drain)
        app.router.add_put("/v1/deployments", self.deploy)
        app.router.add_get("/v1/models", self.models)
        app.router.add_put("/v1/replicas", self.scale)
        app.router.add_post("/v1/chat/completions", self.chat)
        app.router.add_get("/replica/{job}/{attempt:[0-9]+}", self.connect)
        for group in self.aliases.values():
            for pool in group.pools:
                app.on_startup.append(pool.start_replacement)
        app.cleanup_ctx.append(self.maintenance)
        app.on_shutdown.append(self.shutdown)
        return app

    async def drain(self, request):
        body = await self.read(request)
        if body.get("only_if_idle") and self.lock.locked():
            return error(409, "capacity change in progress", code="capacity_changing")
        async with self.lock:
            return await drain_engines(self.lookup(body["model"]).pools, body, resume=request.path == "/v1/resume")

    async def maintenance(self, app):
        def pools():
            return [pool for group in self.aliases.values() for pool in group.pools]

        async with maintain(self.lock, pools):
            yield

    async def shutdown(self, app):
        async with self.lock:
            await asyncio.gather(*(pool.shutdown(app) for group in self.aliases.values() for pool in group.pools))

    async def connect(self, request):
        header = request.headers.get("Authorization", "").encode()
        for group in self.aliases.values():
            for pool in group.pools:
                if hmac.compare_digest(header, b"Bearer " + pool.state.relay_key.encode()):
                    return await pool.connect(request)
        raise web.HTTPUnauthorized()

    async def models(self, request):
        authorize(request, self.token)
        return web.json_response({"object": "list", "data": [
            {"id": name, "object": "model", "owned_by": "mycelium"}
            for name in self.aliases]})

    async def status(self, request):
        authorize(request, self.token)
        await reconcile_status([pool for group in self.aliases.values() for pool in group.pools], self.lock)
        resident_only = request.query.get("resident_only") == "1"
        return web.json_response({"data": [group.status(resident_only) for group in self.aliases.values()]})

    async def read(self, request):
        authorize(request, self.token)
        try:
            body = await request.json()
        except (ValueError, RecursionError):
            raise Refusal(400, "invalid_json", "expected a JSON object") from None
        if not isinstance(body, dict) or not isinstance(body.get("model"), str):
            raise Refusal(400, "invalid_model", "supply a model alias")
        return body

    def lookup(self, name):
        if name not in self.aliases:
            raise Refusal(404, "unknown_model", "unknown model alias")
        return self.aliases[name]

    async def deploy(self, request):
        body = await self.read(request)
        unit, count = demand(body, deploy=True)
        model = Model.parse(body)
        snapshot = await model.resolve()
        async with self.lock:
            deadline = asyncio.get_running_loop().time() + self.args.startup_timeout
            group = self.aliases.get(model.model)
            if group:
                if group.context != model.context or group.pools[0].job["model_snapshots"]["chat"] != snapshot:
                    raise Refusal(409, "alias_in_use", "choose another alias for different weights or context")
            else:
                path = self.directory / (hashlib.sha256(model.model.encode()).hexdigest() + ".json")
                state = PoolState(path, self.client, self.project)
                await asyncio.to_thread(state.recover, self.client)
                slots = min(count, MAX_SLOTS) if unit == "slots" else 1
                identity = {"model": model.model, "context": model.context, "snapshot": snapshot,
                            "targets": self.targets, "slots": slots,
                            "launcher": hashlib.sha256(Path(__file__).with_name("llama.py").read_bytes()).hexdigest()}
                if not state.deployment or any(state.deployment.get(k) != v for k, v in identity.items()):
                    state.deployment = identity
                batch = await measure(self.client, self.args, state, self.targets, slots, deadline)
                state.deployment["batch"] = batch
                group = await engine(self.client, self.args, self.token, state, self.targets)
                self.aliases[model.model] = group
            try:
                await group.resize(unit, count, deadline)
                primary = group.pools[0]
                primary.state.ceiling = group.status()["requested_replicas"]
                if primary.state.deployment:
                    primary.state.deployment["registered"] = True
                primary.state.save()
                return web.json_response(group.status())
            finally:
                if (model.model != self.args.model and not group.pools[0].state.keys
                        and not group.pools[0].state.deployment.get("registered")):
                    # A retry after a refused admission should use the measured profile.
                    self.aliases.pop(model.model)

    def forget_empty(self, name, group):
        if name != self.args.model and not group.pools[0].state.keys and not group.pools[0].reload_held():
            self.aliases.pop(name)
            group.pools[0].state.path.unlink(missing_ok=True)

    async def scale(self, request):
        body = await self.read(request)
        unit, count = demand(body)
        queue = body.pop("queue", False)
        if type(queue) is not bool or body.keys() != {"model"}:
            raise Refusal(400, "invalid_count", "supply a model and count")
        async with self.lock:
            group = self.lookup(body["model"])
            primary = group.pools[0]
            if queue and count:
                limit = count if unit == "replicas" else math.ceil(count / primary.slots)
                if limit < sum(pool.requested for pool in group.pools):
                    await group.reserve(limit)
            else:
                await group.resize(unit, count)
                limit = sum(pool.requested for pool in group.pools)
            primary.state.ceiling = max(1, limit)
            primary.state.save()
            if not count:
                self.forget_empty(body["model"], group)
            status = group.status()
            return web.json_response(status)

    async def chat(self, request):
        body = await self.read(request)
        group = self.lookup(body["model"])
        return await serve(request, body, group.pools, self.lock, group.reserve)


async def restore_deployments(client, args, token):
    primary = await restore(client, args, token)
    pools = [primary]
    if args.extra_job:
        extra = argparse.Namespace(**vars(args))
        extra.job, extra.slots = args.extra_job, args.extra_slots
        extra.state_file = Path(str(args.state_file) + ".extra")
        other = await restore(client, extra, token)
        if (other.job["project"] != primary.job["project"]
                or other.job["model_snapshots"]["chat"] != primary.job["model_snapshots"]["chat"]):
            raise ValueError("additional backend must serve the same project and pinned weights")
        pools.append(other)
    server = Deployments(client, args, token, pools)
    for path in server.directory.glob("*.json"):
        state = PoolState(path, client, server.project)
        await asyncio.to_thread(state.recover, client)
        if state.keys or (state.deployment or {}).get("registered"):
            state.deployment["registered"] = True
            state.save()
            group = await engine(client, args, token, state, server.targets)
            name = state.deployment["model"]
            server.aliases[name] = group
        elif not state.deployment:
            path.unlink()
    return server
