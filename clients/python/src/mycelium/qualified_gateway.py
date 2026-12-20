"""Serve exact models from an operator's approved qualification store."""
import asyncio
from dataclasses import dataclass
import hmac
from pathlib import Path
import secrets
import time

from aiohttp import web

from .client import APIError, ModelNotLoadedError
from .gguf import Refusal
from .qualification import QualificationStore, _execution, _parse, _sha, digest
from .serving import (
    WORKFLOW_HEADER, Gateway, PoolState, WorkflowDemand, allocation, answer_turn, authorize,
    control_workflow, drain_engines, error, expired_workflow, handle_errors, maintain, residency,
    stage, targets, unavailable, workflow_routes,
)


class QualifiedPool(Gateway):
    """One journal and relay credential for one qualified engine on one card."""

    def __init__(self, gateway, state):
        saved = state.deployment
        self.gateway, self.route = gateway, saved["route"]
        super().__init__(gateway.client, saved["job"], self.route["request"]["model"],
                         gateway.token, state, self.route["slots"], gateway.args.startup_timeout,
                         idle=gateway.args.idle_seconds)
        self.workflows = gateway.demand(self.model)
        self.wake = gateway.wake
        self.launchable = asyncio.Event()
        self.launchable.set()

    def verify_attempt(self, child, attempt, current=None):
        if current is None:
            current = self.client.get(child)
        route = self.route
        spec = current.get("spec") or {}
        if (current.get("id") != child or current.get("state") != "running"
                or current.get("attempt") != attempt or not current.get("session")
                or current.get("machine") != route["machine"]
                or current.get("allocated_devices") != [route["device"]]
                or current.get("device_exclusive") is not True
                or spec.get("project") != self.gateway.project or spec.get("class") != "interactive"
                or spec.get("name") != self.job["name"]):
            raise custody_changed()
        worker = self.gateway.verify_route(route)
        if not any(run.get("Ref") == {"id": child, "attempt": attempt}
                   and run.get("Devices") == [route["device"]] and run.get("Whole") is True
                   and not any(run.get(flag) for flag in ("Inactive", "Exited", "Stopping", "UnconfirmedCustody"))
                   for run in worker.get("running") or []):
            raise custody_changed()
        return [child, attempt, current["session"]]

    def admits(self, child):
        return not self.closing and child in self.published and child not in self.draining_children()

    def check_connection(self, child, custody):
        if (not self.admits(child) or self.state.deployment.get("launch") != custody
                or self.gateway.store.generation != self.route["generation"]):
            raise custody_changed()

    async def launch(self, request):
        await self.launchable.wait()
        child, attempt = request.match_info["job"], int(request.match_info["attempt"])
        if not self.admits(child):
            raise custody_changed()
        custody = await asyncio.to_thread(self.verify_attempt, child, attempt)
        previous = self.state.deployment.get("launch")
        if (not self.admits(child) or self.gateway.store.generation != self.route["generation"]
                or (previous is not None and custody != previous and attempt <= previous[1])):
            raise custody_changed()
        if previous != custody:
            self.state.deployment["launch"] = custody
            try:
                self.state.save()
            except OSError:
                self.state.deployment["launch"] = previous
                raise
        return web.Response(status=204)

    async def connect(self, request):
        async def verify(child, attempt, current):
            custody = await asyncio.to_thread(self.verify_attempt, child, attempt, current)
            self.check_connection(child, custody)
            return lambda: self.check_connection(child, custody)

        return await super().connect(request, verify=verify)

    async def check_route(self):
        if not self.published:
            return
        try:
            await asyncio.to_thread(self.gateway.verify_route, self.route)
        except Refusal:
            self.fence(self.published.copy())
            self.wake.set()

    async def expire(self, *, restoring=False):
        await self.check_route()
        for child in self.published - self.connected.keys():
            previous = self.state.deployment.get("launch")
            if not previous or previous[0] != child:
                continue
            try:
                current = await asyncio.to_thread(self.client.get, child)
                if current["state"] == "running" and current["attempt"] == previous[1]:
                    custody = await asyncio.to_thread(self.verify_attempt, child, previous[1], current)
                    self.check_connection(child, custody)
            except Refusal:
                self.fence([child])
            except APIError as exc:
                if exc.status != 404:
                    raise
                # The ordinary finished check below drops expired jobs.
        # Fencing closes admission at once. A previously accepted turn can
        # finish before the normal queue release.
        if any(r.active for child, r in self.connected.items() if child in self.state.retiring):
            return
        await super().expire(restoring=restoring)

    async def expire_idle(self):
        for child in list(self.state.retiring):
            replica = self.connected.get(child)
            if not replica or not replica.active:
                await self.retire(child)
        await super().expire_idle()


def custody_changed():
    return Refusal(409, "custody_changed", "current qualified engine custody could not be verified")


@dataclass
class Load:
    route: dict
    chat: bool


class QualifiedGateway:
    """An authenticated origin for one operator-authorized project and scope."""

    def __init__(self, client, args, token):
        self.client, self.args, self.token = client, args, token
        config = _parse(args.qualified_config.read_bytes())
        self.project, self.scope = config["project"], config["scope"]
        if not all(isinstance(value, str) and value.strip() for value in (self.project, self.scope)):
            raise ValueError("expected a project and qualification scope")
        directory = args.qualified_config.parent
        if not isinstance(config["probes"], list) or not config["probes"]:
            raise ValueError("supply execution probe files")
        self.probes = [directory / path for path in config["probes"]]
        self.artifact_map = directory / config["artifacts"]
        self.allowed = config.get("allowed_machines")
        if self.allowed is not None and (not isinstance(self.allowed, list)
                                         or not all(isinstance(m, str) and m for m in self.allowed)):
            raise ValueError("expected an allowed_machines array")
        self.store = QualificationStore(directory / config["store"], client)
        self.directory = Path(str(args.state_file) + ".qualified")
        self.directory.mkdir(mode=0o700, exist_ok=True)
        self.lock = asyncio.Lock()
        self.wake = asyncio.Event()
        self.cards = {}
        self.pending = {}
        self.workflows = {}
        self.closing = False

    def classes(self):
        classes = {}
        try:
            for path in self.probes:
                probe = _parse(path.read_bytes())
                key = probe["inventory"], tuple(probe["devices"])
                hardware = probe["hardware"]
                _execution(hardware)
                if classes.setdefault(key, hardware) != hardware:
                    raise ValueError("conflicting execution probes")
        except (OSError, TypeError, ValueError, KeyError):
            raise Refusal(503, "execution_proof_unavailable", "cannot verify current execution probes") from None
        return classes

    def routes(self, model, context, *, expected=None, machines=None):
        return self.store.serving_routes(self.scope, model, context, self.classes(),
                                         project=self.project, allowed_machines=self.allowed,
                                         expected=expected, machines=machines)

    def verify_route(self, route):
        machines = self.client.status(sections="machines")["machines"]
        request = route["request"]
        current, = self.routes(request["model"], request["context"], expected=route, machines=machines)
        if not current["availability"]["enabled"]:
            raise custody_changed()
        return next(worker for worker in machines if worker["id"] == route["machine"])

    def demand(self, model, *, existing=False):
        if model not in self.workflows:
            path = self.directory / ("model-" + digest([self.scope, model]) + ".json")
            if existing and not path.exists():
                return None
            state = PoolState(path, self.client, self.project)
            self.workflows[model] = WorkflowDemand(state, model, time.time)
            self.workflows[model].expire()
        return self.workflows[model]

    def pools(self, model=None):
        return [pool for pool in self.cards.values() if model is None or pool.model == model]

    def app(self):
        app = web.Application(client_max_size=8 << 20, middlewares=[handle_errors])
        app.router.add_get("/v1/models", self.models)
        app.router.add_get("/v1/deployments", self.status)
        app.router.add_get("/status", self.status)
        app.router.add_post("/v1/chat/completions", self.chat)
        app.router.add_post("/v1/drain", self.drain)
        app.router.add_post("/v1/resume", self.drain)
        workflow_routes(app, self.workflow)
        replica = "/replica/{job}/{attempt:[0-9]+}"
        app.router.add_get(replica, self.worker)
        app.router.add_post(replica + "/launch", self.worker)
        app.cleanup_ctx.append(self.maintenance)
        app.on_shutdown.append(self.shutdown)
        return app

    async def maintenance(self, app):
        for path in self.directory.glob("card-*.json"):
            state = PoolState(path, self.client, self.project)
            await asyncio.to_thread(state.recover, self.client)
            if not state.keys and not state.holds:
                path.unlink()
                continue
            route = state.deployment["route"]
            card = route["machine"], route["device"]
            pool = self.cards[card] = QualifiedPool(self, state)
            await pool.expire(restoring=True)
        async with maintain(self.lock, self.pools, self.wake, interval=min(30, self.args.idle_seconds)):
            yield

    async def shutdown(self, app):
        self.closing = True
        await asyncio.gather(*(task for _, task in self.pending.values()), return_exceptions=True)
        async with self.lock:
            await asyncio.gather(*(pool.shutdown(app) for pool in self.pools()))

    async def worker(self, request):
        header = request.headers.get("Authorization", "").encode()
        for pool in self.cards.values():
            if hmac.compare_digest(header, b"Bearer " + pool.state.relay_key.encode()):
                if request.method == "POST":
                    return await pool.launch(request)
                return await pool.connect(request)
        raise web.HTTPUnauthorized()

    async def read(self, request):
        authorize(request, self.token)
        try:
            body = await request.json()
        except (ValueError, RecursionError):
            body = None
        if not isinstance(body, dict) or not isinstance(body.get("model"), str) or not body["model"].strip():
            raise Refusal(400, "invalid_model", "supply the exact model name")
        return body

    async def models(self, request):
        authorize(request, self.token)
        models = await asyncio.to_thread(self.store.serving_models, self.scope)
        return web.json_response({"object": "list", "data": [
            {"id": model, "object": "model", "owned_by": "mycelium"} for model in sorted(models)]})

    async def status(self, request):
        authorize(request, self.token)
        resident_only = request.query.get("resident_only") == "1"
        async with self.lock:
            models = await asyncio.to_thread(self.store.serving_models, self.scope)
            rows = []
            for model, context in sorted(models.items()):
                pools = self.pools(model)
                ready = await self.ready(pools)
                if pools:
                    row = residency(pools, resident_only, ready=ready)
                    if ready:
                        context = max(pool.route["window"] for pool, _, _ in ready)
                else:
                    row = dict(model=model, state="not_loaded", engines=[], loading=0, draining=0,
                               requests_serving=0, requests_waiting=0, reload_held=False)
                    if resident_only:
                        row["resident_allocation"] = None
                rows.append(dict(row, context=context))
        return web.json_response({"data": rows})

    async def drain(self, request):
        body = await self.read(request)
        if body.get("only_if_idle") and self.lock.locked():
            return error(409, "capacity change in progress", code="capacity_changing")
        async with self.lock:
            return await drain_engines(self.pools(body["model"]), body, resume=request.path == "/v1/resume")

    async def workflow(self, request):
        body = await self.read(request)
        model = body["model"]
        if request.method == "POST":
            models = await asyncio.to_thread(self.store.serving_models, self.scope)
            if model not in models:
                raise Refusal(404, "model_not_found", "no approved recipe for this model in this scope")
        demand = self.demand(model, existing=request.method != "POST")
        if demand is None:
            return web.Response(status=204) if request.method == "DELETE" else expired_workflow()
        return control_workflow(request, demand, self.wake, self.closing)

    async def ready(self, pools):
        for pool in pools:
            await pool.remove_finished()
        verified = []
        for pool, child, replica in targets(pools):
            try:
                custody = await asyncio.to_thread(pool.verify_attempt, child, replica.attempt)
                pool.check_connection(child, custody)
            except Refusal:
                pool.fence([child])
                self.wake.set()
            else:
                verified.append((pool, child, replica))
        generation = self.store.generation if verified else None
        return [(pool, child, replica) for pool, child, replica in verified
                if pool.route["generation"] == generation and pool.admits(child)
                and pool.connected.get(child) is replica and replica.available]

    def staged_job(self, route, state):
        try:
            artifacts = _parse(self.artifact_map.read_bytes())
            if not isinstance(artifacts, dict):
                raise ValueError("expected an artifact map")
            for sha in artifacts:
                _sha(sha)
            paths = {sha: self.artifact_map.parent / path for sha, path in artifacts.items()}
            job = self.store.stage_serving_artifacts(route, paths)
        except (OSError, TypeError, ValueError, KeyError):
            raise Refusal(503, "artifact_unavailable", "cannot stage the pinned serving artifacts") from None
        return stage(self.client, job, self.artifact_map.parent, self.args.origin, self.args.cert,
                     state.relay_key, qualified=True)

    async def start(self, load, *, queue, wait_if_busy):
        route = load.route
        demand = self.demand(route["request"]["model"])
        card = route["machine"], route["device"]
        path = self.directory / ("card-" + digest(list(card)) + ".json")
        state = PoolState(path, self.client, self.project)
        state.relay_key = secrets.token_hex(32)
        state.persistent = True
        job = await asyncio.to_thread(self.staged_job, route, state)
        await asyncio.to_thread(self.verify_route, route)
        if self.closing or not (load.chat or demand.active()):
            return
        state.deployment = dict(route=route, job=job)
        state.save()
        pool = self.cards[card] = QualifiedPool(self, state)
        pool.launchable.clear()
        try:
            try:
                key = await pool.submit_set(job, 1, queue=queue)
            except ModelNotLoadedError:
                if not wait_if_busy:
                    raise
                await asyncio.to_thread(self.verify_route, route)
                if self.closing or not (load.chat or demand.active()):
                    return
                key = await pool.submit_set(job, 1, queue=True)
            published = False
            try:
                await asyncio.to_thread(self.verify_route, route)
                child, = pool.sets[key]
                current = await asyncio.to_thread(self.client.get, child)
                if current["state"] == "running":
                    await asyncio.to_thread(pool.verify_attempt, child, current["attempt"], current)
                elif current["state"] != "queued":
                    raise custody_changed()
                if self.store.generation != route["generation"]:
                    raise custody_changed()
                if self.closing or not (load.chat or demand.active()):
                    return
                pool.publish(key, chat=load.chat)
                published = True
            finally:
                if not published:
                    state.keys[key] = None
                    try:
                        state.save()
                    finally:
                        await pool.stop(key)
        finally:
            pool.launchable.set()

    def spawn(self, route, workflow, *, queue, wait_if_busy=False):
        card = route["machine"], route["device"]
        load = Load(route, chat=workflow is None)

        async def run():
            try:
                await self.start(load, queue=queue, wait_if_busy=wait_if_busy)
            except ModelNotLoadedError:
                # The queue owns the final admission decision. Retry the
                # turn against a new availability snapshot.
                pass
            finally:
                self.pending.pop(card)

        task = asyncio.create_task(run())
        self.pending[card] = load, task
        task.add_done_callback(lambda result: None if result.cancelled() else result.exception())
        return task

    async def capacity(self, model, context, demand, workflow, compatible):
        for load, _ in self.pending.values():
            if load.route["request"]["model"] == model and load.route["window"] >= context:
                load.chat |= workflow is None
                return
        # One pending compatible load suffices until it connects or the queue releases it.
        for pool in compatible:
            if pool.published - pool.live().keys():
                await pool.check_route()
                if pool.published - pool.live().keys():
                    if workflow is not None:
                        demand.bind(next(iter(pool.published)))
                    elif pool.state.workflow_only:
                        pool.state.workflow_only.difference_update(pool.published)
                        pool.state.activity.update(dict.fromkeys(pool.published, pool.clock()))
                        pool.state.save()
                    return
        if any(pool.reload_held() for pool in self.pools(model)):
            return

        try:
            routes = await asyncio.to_thread(self.routes, model, context)
        except Refusal as exc:
            limit = exc.details.get("max_context", 0)
            if exc.details["code"] == "no_qualified_recipe" and 0 < limit < context:
                raise Refusal(422, "context_too_large", "requested context exceeds the approved window",
                              max_context=limit) from None
            raise
        if not any(route["availability"]["enabled"] for route in routes):
            raise Refusal(503, "model_not_loaded", "no approved device is on and lending")
        resident = any(pool.live() for pool in compatible)
        for route in routes:
            if not route["availability"]["enabled"]:
                continue
            card = route["machine"], route["device"]
            if card in self.pending:
                continue
            pool = self.cards.get(card)
            if pool and (pool.requested or pool.releasing or pool.reload_held()):
                continue
            immediate = route["availability"]["ready"]
            if not immediate and resident:
                continue
            return self.spawn(route, workflow, queue=not immediate, wait_if_busy=not resident and immediate)
        # Upgrade an idle smaller engine if it is the only eligible card.
        for route in routes:
            card = route["machine"], route["device"]
            pool = self.cards.get(card)
            if (not route["availability"]["enabled"] or not pool or pool.model != model
                    or card in self.pending or pool.route["window"] >= context or pool.reload_held()):
                continue
            child = next(iter(pool.published), None)
            replica = pool.live().get(child)
            if replica and not replica.active and not pool.workflows.keeps(pool, child):
                await pool.retire(child)
                return self.spawn(route, workflow, queue=True)

    async def chat(self, request):
        body = await self.read(request)
        model = body["model"]
        explicit_context = "context" in body
        context = body.pop("context", None)
        if explicit_context and (type(context) is not int or context < 1):
            raise Refusal(400, "invalid_context", "supply a positive context length")
        pins = request.headers.getall("X-Mycelium-Resident-Only", [])
        workflows = request.headers.getall(WORKFLOW_HEADER, [])
        if len(workflows) > 1:
            return error(400, "supply one workflow ID", code="invalid_workflow")
        workflow = workflows[0] if workflows else None

        async with self.lock:
            if self.closing:
                return unavailable()
            demand = self.demand(model, existing=True) if workflow is not None else None
            if workflow is not None and (not demand or not (lease := demand.lease(workflow))):
                return expired_workflow()
            pools = self.pools(model)
            ready = await self.ready(pools)
            if pins and pins != [allocation(ready)]:
                return error(409, "repeat resident preflight", code="resident_unavailable")
            if not explicit_context:
                # Existing chat clients can keep using the advertised window.
                windows = [pool.route["window"] for pool, _, _ in ready]
                if not windows:
                    models = await asyncio.to_thread(self.store.serving_models, self.scope)
                    if model not in models:
                        raise Refusal(404, "model_not_found", "no approved recipe for this model in this scope")
                    windows = [models[model]]
                context = max(windows)
            compatible = [pool for pool in pools if pool.route["window"] >= context]
            available = [(pool, child, replica) for pool, child, replica in ready
                         if pool in compatible and replica.active < pool.slots]
            if demand and not demand.lease(workflow):
                return expired_workflow()
            if pins and not any(pool in compatible for pool, _, _ in ready):
                return error(409, "repeat resident preflight", code="resident_unavailable")
            if demand and not lease["used"]:
                demand.update(workflow, dict(demand.lease(workflow), used=True))
            if not available:
                loading = None if pins else await self.capacity(model, context, demand, workflow, compatible)
            else:
                if demand:
                    available.sort(key=lambda item: item[1] != demand.state.workflow_child)
                pool, child, replica = available[0]
                if self.store.generation != pool.route["generation"]:
                    raise custody_changed()
        if not available:
            if loading:
                await asyncio.shield(loading)
            return unavailable()
        try:
            return await answer_turn(request, body, pool, child, replica, workflow)
        except (ConnectionError, asyncio.TimeoutError):
            return unavailable()
