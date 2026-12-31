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

from .client import ModelNotLoadedError, environment_files
from .relay import IMAGE_UNSUPPORTED, has_image
from .gguf import MAX_SLOTS, Model, Refusal, TARGETS, capacity, measured, memory, plan, project, projector_args
from .serving import (Capacity, DEFAULT_IDLE_SECONDS, Gateway, PoolState, admit, authorize, checking_offers,
                      drain_engines, growing, handle_errors, maintain, reconcile_status, residency, restore, serve, stage,
                      targets, workflow_control, workflow_routes)


class Deployment(Capacity):
    """One model, with a measured launch recipe for each qualified backend."""

    def __init__(self, context, pools, *, args=None):
        self.args = args
        self.context = context
        super().__init__(pools)
        for pool in pools[1:]:
            pool.workflows = pools[0].workflows

    def targets(self):
        return [replica for _, _, replica in targets(self.pools)]

    def status(self, resident_only=False):
        primary = self.pools[0]
        snapshot = primary.job["model_snapshots"]["chat"]
        status = residency(self.pools, resident_only)
        status.update(repo=snapshot["repo"], revision=snapshot["revision"], context=self.context)
        if primary.engine_model:
            draft = primary.job["model_snapshots"].get("flash")
            if draft:
                status.update(draft_repo=draft["repo"], draft_revision=draft["revision"])
            status.update(recipe=primary.state.recipe, job_ids=sorted(
                child for pool in self.pools for child in pool.published))
            status["class"] = primary.job["class"]
        if self.args is not None:
            status["input_modalities"] = primary.state.deployment.get("input_modalities", ["text"])
        elif all(any(sidecar.get("name") == "engine" and
                     any(flag in sidecar.get("command", ()) for flag in ("--mmproj", "-mm"))
                     for sidecar in pool.job.get("run", {}).get("sidecars", ())) for pool in self.pools):
            status["input_modalities"] = ["text", "image"]
        status.update(self.report())
        changes = [pool.replacement for pool in self.pools if pool.replacement]
        if changes:
            status["replacement"] = "failed" if "failed" in changes else "starting"
        return status

    async def size_engine(self):
        """Recheck measured widths at each cold load, including after a restart."""
        pool, = self.pools
        spec = pool.state.deployment
        if pool.requested or len(spec.get("peaks", [])) < 2:
            return
        machines = (await asyncio.to_thread(pool.client.status, sections="machines"))["machines"]
        batches = [project(row, row, peak) for row, peak in zip(spec["profile"], spec["peaks"])]
        batch = plan(batches, machines, pool.job["targets"])
        if tuple(spec["batch"]) == batch:
            return
        job = await engine_job(pool.client, self.args, pool.state, pool.job["targets"], batch)
        pool.job = job
        pool.slots = pool.configured_slots = batch[0]
        spec["batch"] = batch
        await pool.restore_sets()
        pool.state.save()

    async def candidates(self):
        if self.args is not None:
            await self.size_engine()
        return await super().candidates()

    async def measured_job(self, pool):
        if pool.live() or pool.state.high_water:
            return (await measured_copy(pool))[0]
        return pool.job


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
            raise Refusal(409, "model_not_loaded", "model not loaded, retry after the next memory reading")
        await asyncio.sleep(min(remaining, 0.5))


def check_room(batch, machines, targets):
    if not capacity(batch, memory(machines, targets)):
        raise Refusal(409, "model_not_loaded", "model not loaded, retry when memory is free",
                      required_device_mib=batch[1], required_host_mib=batch[2])


async def measured_copy(pool):
    needs = pool.job["needs"]
    batch = (pool.slots, math.ceil(needs["memory_gb"] * 1024),
             max(1, math.ceil(needs.get("host_memory_gb", 0) * 1024)))
    state = pool.state
    for child, replica in pool.live().items():
        job = await asyncio.to_thread(pool.client.get, child)
        if job["state"] != "running" or job["attempt"] != replica.attempt:
            raise Refusal(409, "model_loading", "model is loading, retry later")
        try:
            peaks = measured(job)
        except Refusal:
            continue  # this machine can't report one, so use the saved peak or the declared size
        for name, value in peaks.items():
            state.high_water[name] = max(value, state.high_water.get(name, 0))
    if state.high_water:
        state.save()
        batch = project(batch, batch, state.high_water)
    job = dict(pool.job, needs=dict(needs, memory_gb=batch[1] / 1024, host_memory_gb=batch[2] / 1024))
    return job, batch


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
    except ModelNotLoadedError as exc:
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
                   run={"command": ["python3", "llama.py", "fit", filename, str(spec["context"]), str(slots),
                                    *projector_args(spec["snapshot"])]})
        result = await probe(client, state, job, deadline)
        with tempfile.TemporaryDirectory() as tmp:
            path = await asyncio.to_thread(client.download_result, result["id"], "fit.json", Path(tmp, "fit.json"))
            spec.update(profile=json.loads(path.read_bytes()), last_probe=result["id"], peaks=[])
        state.save()
    profile = spec["profile"]
    machines = await machines_after(client, spec["last_probe"], deadline)
    width = plan(profile, machines, targets)[0]
    for index in range(len(spec["peaks"]), width):
        batch = profile[index]
        if index:
            batch = project(batch, profile[index - 1], spec["peaks"][-1])
        if index and not capacity(batch, memory(machines, targets)):
            break
        check_room(batch, machines, targets)
        job = await engine_job(client, args, state, targets, batch, relay=False)
        result = await probe(client, state, job, deadline)
        peak = measured(result)
        if "modalities.json" in job.get("outputs", {}):
            with tempfile.TemporaryDirectory() as tmp:
                path = await asyncio.to_thread(client.download_result, result["id"], "modalities.json",
                                               Path(tmp, "modalities.json"))
                spec["input_modalities"] = json.loads(path.read_bytes())
        spec["peaks"].append(peak)
        spec.update(batch=project(profile[index], profile[index], peak), last_probe=result["id"])
        state.save()
        machines = await machines_after(client, result["id"], deadline)
    return spec["batch"]


async def engine_job(client, args, state, targets, batch, *, relay=True):
    spec = state.deployment
    width, device, host = batch
    alias, context = spec["model"], str(spec["context"])
    projector = projector_args(spec["snapshot"])
    job = worker_job(args, state.owner[1], spec["snapshot"], targets)
    job["needs"].update(memory_gb=device / 1024, host_memory_gb=host / 1024)
    job["inputs"] = {"llama.py": Path(__file__).with_name("llama.py")}
    job["run"] = {
        "command": ["python3", "llama.py", "verify", alias, context, str(width)],
        "sidecars": [{"name": "engine", "port": 0, "memory_gb": device / 1024,
                      "command": ["python3", "llama.py", "serve", spec["snapshot"]["files"][0],
                                  context, str(width), alias, str(device), str(host), *projector],
                      "readiness": {"path": "/health", "timeout": "15m"}}],
    }
    if projector and not relay:
        job["run"]["env"] = {"ENGINE_VERIFY_PROJECTOR": "1"}
        job["outputs"] = {"modalities.json": "results"}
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
    return Deployment(spec["context"], [pool], args=args)


class Deployments:
    def __init__(self, client, args, token, pools):
        self.client, self.args, self.token = client, args, token
        self.project = pools[0].job["project"]
        self.directory = Path(str(args.state_file) + ".models")
        self.directory.mkdir(mode=0o700, exist_ok=True)
        self.lock = asyncio.Lock()
        self.tuner = None
        self.wake = asyncio.Event()
        self.crowded = asyncio.Event()
        self.engine_model = pools[0].engine_model
        self.aliases = {}
        self.register(args.model, Deployment(args.deploy_context, pools))
        platforms = {t["platform"] for pool in pools for t in pool.job["targets"]}
        self.targets = [t for t in TARGETS if t["platform"] in platforms]

    def register(self, name, group):
        group.crowded = self.crowded
        for pool in group.pools:
            pool.wake = self.wake
            pool.tuner = self.tuner
        self.aliases[name] = group

    def _pools(self) -> list[Gateway]:
        return [pool for group in self.aliases.values() for pool in group.pools]

    def app(self):
        app = web.Application(client_max_size=8 << 20, middlewares=[handle_errors])
        app.router.add_get("/v1/deployments", self.status)
        app.router.add_get("/status", self.status)
        app.router.add_post("/v1/drain", self.drain)
        app.router.add_put("/v1/deployments", self.deploy)
        app.router.add_get("/v1/models", self.models)
        app.router.add_post("/v1/chat/completions", self.chat)
        workflow_routes(app, self.workflow)
        app.router.add_get("/replica/{job}/{attempt:[0-9]+}", self.connect)
        for pool in self._pools():
            app.on_startup.append(pool.start_replacement)
        app.cleanup_ctx.append(self.maintenance)
        app.on_shutdown.append(self.shutdown)
        return app

    async def drain(self, request):
        body = await self.read(request)
        return await drain_engines(self.lock, lambda: self.lookup(body["model"]).pools, body)

    async def maintenance(self, app):
        async with (maintain(self.lock, self._pools, self.wake),
                    growing(self.lock, lambda: list(self.aliases.values()), self.crowded),
                    checking_offers(lambda: list(self.aliases.values()))):
            yield

    async def shutdown(self, app):
        async with self.lock:
            await asyncio.gather(*(pool.shutdown(app) for pool in self._pools()))

    async def connect(self, request):
        header = request.headers.get("Authorization", "").encode()
        for pool in self._pools():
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
        await reconcile_status(self._pools(), self.lock)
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

    async def workflow(self, request):
        body = await self.read(request)
        return workflow_control(request, self.lookup(body["model"]).pools[0])

    def lookup(self, name):
        if name == self.engine_model:
            name = self.args.model
        if name not in self.aliases:
            raise Refusal(404, "unknown_model", "unknown model alias")
        return self.aliases[name]

    async def deploy(self, request):
        body = await self.read(request)
        if body["model"] == self.engine_model:
            raise Refusal(409, "alias_in_use", "native name of the shared engine")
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
                slots = MAX_SLOTS
                identity = {"model": model.model, "context": model.context, "snapshot": snapshot,
                            "targets": self.targets, "slots": slots,
                            "launcher": hashlib.sha256(Path(__file__).with_name("llama.py").read_bytes()).hexdigest()}
                if not state.deployment or any(state.deployment.get(k) != v for k, v in identity.items()):
                    state.deployment = identity
                batch = await measure(self.client, self.args, state, self.targets, slots, deadline)
                state.deployment["batch"] = batch
                group = await engine(self.client, self.args, self.token, state, self.targets)
                self.register(model.model, group)
                state.deployment["registered"] = True
                state.save()
            return web.json_response(group.status())

    async def chat(self, request):
        body = await self.read(request)
        group = self.lookup(body["model"])
        context = body.pop("context", group.context)
        if type(context) is not int or context < 1:
            raise Refusal(400, "invalid_context", "expected a positive context length")
        if context > group.context:
            raise Refusal(422, "context_too_large", "requested context exceeds the verified window",
                          max_context=group.context)
        if group.args is not None and has_image(body):
            if "image" not in group.pools[0].state.deployment.get("input_modalities", []):
                raise Refusal(422, "image_unsupported", IMAGE_UNSUPPORTED)
        return await serve(request, body, group.pools, self.lock, group.reserve)


async def restore_deployments(client, args, token):
    primary = await restore(client, args, token)
    pools = [primary]
    for index, path in enumerate(args.extra_job or []):
        extra = argparse.Namespace(**vars(args))
        extra.job = path
        suffix = ".extra" if index == 0 else f".extra{index}"
        extra.state_file = Path(str(args.state_file) + suffix)
        other = await restore(client, extra, token)
        if (other.job["project"] != primary.job["project"]
                or other.job["model_snapshots"] != primary.job["model_snapshots"]):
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
            if name in server.aliases or name == server.engine_model:
                raise ValueError("saved deployment conflicts with the configured model")
            server.register(name, group)
        elif not state.deployment and not state.pending_releases:
            path.unlink()
    return server
