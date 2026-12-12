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

from .client import APIError, ReplicaCapacityError
from .gguf import MAX_SLOTS, Model, Refusal, TARGETS, plan
from .serving import Gateway, PoolState, answer, authorize, environment_files, error, recipe, restore, stage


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
        weighted = [(replica, pool.slots) for pool in self.pools for job, replica in pool.live().items()
                    if job in pool.published]
        # Compare the load after assigning this turn. Extra requests may queue.
        weighted.sort(key=lambda pair: (len(pair[0].pending) + 1) / pair[1])
        return [replica for replica, _ in weighted]

    def status(self):
        primary = self.pools[0]
        snapshot = primary.job["model_snapshots"]["chat"]
        ready = [len(pool.published & pool.live().keys()) for pool in self.pools]
        return {"model": primary.model, "repo": snapshot["repo"], "revision": snapshot["revision"],
                "context": self.context, "replicas": sum(ready),
                "slots": sum(pool.slots * count for pool, count in zip(self.pools, ready)),
                "requested_replicas": sum(pool.requested for pool in self.pools)}

    async def release(self):
        results = await asyncio.gather(*(pool.release() for pool in self.pools), return_exceptions=True)
        if any(isinstance(result, BaseException) for result in results):
            raise Refusal(503, "release_pending", "release unconfirmed, retry replicas=0")

    async def resize(self, unit, count):
        if count == 0:
            await self.release()
            return
        for pool in self.pools:
            await pool.remove_finished()
        current = self.status()
        available = current[unit]
        if current["replicas"] != current["requested_replicas"]:
            raise Refusal(409, "replica_reloading", "a replica is draining or reloading", available=available)
        if unit == "replicas" and count < available:
            raise Refusal(409, "release_required", "release with replicas=0 before shrinking", available=available)
        previous = [set(pool.sets) for pool in self.pools]
        try:
            reason = "no more replicas fit"
            for pool in self.pools:
                if available >= count:
                    break
                width = pool.slots if unit == "slots" else 1
                copies = math.ceil((count - available) / width)
                have = pool.requested
                failure = await pool.grow(have + copies, publish=False)
                if failure is not None:
                    details = json.loads(failure.body)["error"]
                    reason = details["message"]
                    code = details.get("code", "startup_failed")
                    if code != "replica_capacity":
                        raise Refusal(failure.status, code, reason, available=current[unit])
                    copies = max(0, details["available"] - have)
                    if not copies:
                        continue
                    if pool is self.pools[-1]:
                        available += copies * width
                        break
                    # A smaller first profile may fit alongside a second one.
                    failure = await pool.grow(have + copies, publish=False)
                    if failure is not None:
                        raise Refusal(409, "replica_capacity", "capacity changed during admission",
                                      available=current[unit])
                available += copies * width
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


async def measure(client, args, state, snapshot, targets, context, slots):
    job = worker_job(args, state.owner[1], snapshot, targets)
    source = Path(__file__).with_name("llama.py")
    ref = await asyncio.to_thread(client.upload_file, source, project=job["project"], class_="interactive")
    key = "fit-" + secrets.token_hex(16)
    job.update(submission_key=key, files={"llama.py": ref}, outputs={"fit.json": "results"},
               run={"command": ["python3", "llama.py", "fit", snapshot["files"][0], str(context), str(slots)]})
    state.keys[key] = None
    state.save()
    try:
        parent = await asyncio.to_thread(client.submit, job, replicas=1)
        child = parent["fan_out"]["children"][0]
        result = await asyncio.to_thread(client.wait, child, timeout=args.startup_timeout)
        if result["state"] != "succeeded":
            raise Refusal(422, "probe_failed", "worker could not stage or size this GGUF",
                          cause=result.get("diagnostic_code"))
        with tempfile.TemporaryDirectory() as tmp:
            path = await asyncio.to_thread(client.download_result, child, "fit.json", Path(tmp, "fit.json"))
            profile = json.loads(path.read_bytes())
        status = await asyncio.to_thread(client.status, sections="machines")
        return plan(profile, status["machines"], targets, slots)
    except ReplicaCapacityError as exc:
        raise Refusal(409, exc.code, exc.reason) from exc
    finally:
        await asyncio.to_thread(state.recover, client, None)


async def engine(client, args, token, state, targets):
    spec = state.deployment
    width, device, host = spec["batch"]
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
    job = await asyncio.to_thread(stage, client, job, args.job.parent, args.origin, args.cert, state.relay_key)
    await asyncio.to_thread(state.recover, client, recipe(job, alias, width))
    pool = Gateway(client, job, alias, token, state, width, args.startup_timeout)
    await pool.remove_finished()
    return Deployment(spec["context"], [pool])


@web.middleware
async def handle_errors(request, handler):
    try:
        return await handler(request)
    except Refusal as exc:
        return error(exc.status, str(exc), **exc.details)
    except web.HTTPServiceUnavailable:
        return error(503, "release unconfirmed, retry replicas=0", code="release_pending", available=0)
    except (APIError, OSError, RuntimeError) as exc:
        return error(503, "queue operation failed", code=getattr(exc, "code", "queue_unavailable"), available=0)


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
        app.router.add_put("/v1/deployments", self.deploy)
        app.router.add_get("/v1/models", self.models)
        app.router.add_put("/v1/replicas", self.scale)
        app.router.add_post("/v1/chat/completions", self.chat)
        app.router.add_get("/replica/{job}/{attempt:[0-9]+}", self.connect)
        app.on_shutdown.append(self.shutdown)
        return app

    async def shutdown(self, app):
        async with self.lock:
            await asyncio.gather(*(group.release() for group in self.aliases.values()))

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
            for name, group in self.aliases.items() if name == self.args.model or group.status()["replicas"]]})

    async def status(self, request):
        authorize(request, self.token)
        return web.json_response({"data": [group.status() for group in self.aliases.values()]})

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
            group = self.aliases.get(model.model)
            if group:
                if group.context != model.context or group.pools[0].job["model_snapshots"]["chat"] != snapshot:
                    raise Refusal(409, "alias_in_use", "choose another alias for different weights or context")
            else:
                path = self.directory / (hashlib.sha256(model.model.encode()).hexdigest() + ".json")
                state = PoolState(path, self.client, self.project)
                await asyncio.to_thread(state.recover, self.client, None)
                slots = min(count, MAX_SLOTS) if unit == "slots" else 1
                batch = await measure(self.client, self.args, state, snapshot, self.targets, model.context, slots)
                state.deployment = {"model": model.model, "context": model.context, "snapshot": snapshot, "batch": batch}
                group = await engine(self.client, self.args, self.token, state, self.targets)
                self.aliases[model.model] = group
            try:
                await group.resize(unit, count)
                return web.json_response(group.status())
            finally:
                self.forget_empty(model.model, group)

    def forget_empty(self, name, group):
        if name != self.args.model and not group.pools[0].state.keys:
            self.aliases.pop(name)
            group.pools[0].state.path.unlink(missing_ok=True)

    async def scale(self, request):
        body = await self.read(request)
        unit, count = demand(body)
        if body.keys() != {"model"}:
            raise Refusal(400, "invalid_count", "supply a model and count")
        async with self.lock:
            group = self.lookup(body["model"])
            await group.resize(unit, count)
            self.forget_empty(body["model"], group)
            return web.json_response(group.status())

    async def chat(self, request):
        body = await self.read(request)
        group = self.lookup(body["model"])
        if body["model"] == self.args.model and not any(pool.published for pool in group.pools):
            async with self.lock:
                if not any(pool.published for pool in group.pools):
                    await group.resize("replicas", 1)
        return await answer(request, body, group.targets())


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
        await asyncio.to_thread(state.recover, client, state.recipe)
        if state.keys:
            group = await engine(client, args, token, state, server.targets)
            name = state.deployment["model"]
            server.aliases[name] = group
            server.forget_empty(name, group)
        else:
            path.unlink()
    return server
