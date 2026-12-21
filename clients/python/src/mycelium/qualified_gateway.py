"""Serve exact models from an operator's approved qualification store."""
import asyncio
from contextlib import suppress
from copy import deepcopy
from dataclasses import dataclass, field
from hashlib import sha256
import hmac
import json
from pathlib import Path
import secrets
import time

from aiohttp import web

from .client import APIError, ModelNotLoadedError, TERMINAL, _WAIT_BATCH_SIZE, _submission_spec
from .gguf import Refusal
from .performance import EngineBacklog, TurnProfile, earliest_finish, prompt_bytes
from .qualification import QualificationStore, WorkerReportPending, _execution, _parse, _sha, digest
from .qualification_gguf import MEASURED_OPTIONS, VisionUnavailable, image_decoder, image_input
from .relay import TURN_REFUSALS, output_limit, timeout
from .serving import (
    ADMISSION_HEADER, COMPLETION_TOKENS, REQUEST_SECONDS, WORKFLOW_HEADER, Gateway, PoolState, WorkflowDemand,
    allocation, answer_turn, authorize, check_cutover, current_job,
    configure_relay, control_workflow, drain_engines, error, expired_workflow, handle_errors, maintain, residency,
    released, stage, targets, unavailable, workflow_routes,
)


def submission_digest(spec, queued, route):
    # Only the resident timing estimate changes as peers come and go.
    launch = {k: v for k, v in route.items() if k != "cost"}
    body = _submission_spec(spec, replicas=1, queue_replicas=queued)
    return sha256(json.dumps([body, queued, launch], sort_keys=True, allow_nan=False).encode()).hexdigest()


def accepted_child(parent, job, key):
    spec = parent.get("spec") or {}
    fan = parent.get("fan_out") or {}
    children = fan.get("children")
    if (not parent.get("id") or fan.get("replicas") is not True
            or not isinstance(children, list) or len(children) != 1 or not children[0]
            or spec.get("submission_key") != key
            or any(spec.get(k) != job[k] for k in ("name", "project", "class"))):
        raise ValueError("cannot match qualified engine journal to queue parent")
    return children[0]


class QualifiedPool(Gateway):
    """One journal and relay credential for one qualified engine on one card."""

    def __init__(self, gateway, state):
        saved = state.deployment
        self.gateway, self.route = gateway, saved["route"]
        self.host_costs = ()
        super().__init__(gateway.client, saved["job"], self.route["request"]["model"],
                         gateway.token, state, self.route["slots"], gateway.args.startup_timeout,
                         idle=gateway.args.idle_seconds)
        self.workflows = gateway.demand(self.model)
        self.wake = gateway.wake
        self.launchable = asyncio.Event()
        self.launchable.set()

    def submit_intent(self, spec, count, queue):
        if self.state.keys or count != 1:
            raise RuntimeError("qualified card already has an outstanding submission")
        intent = dict(queued=queue, sha256=submission_digest(spec, queue, self.route))
        self.state.save(keys={spec["submission_key"]: None}, deployment=dict(self.state.deployment, submission=intent))

    def accepted_children(self, key, parent):
        try:
            child = accepted_child(parent, self.job, key)
        except ValueError as exc:
            raise RuntimeError(str(exc)) from None  # fence the uncertain submit by key
        # publish() commits both identities together. Until then a crash
        # must cancel by key even if the parent was already accepted.
        self.state.deployment["submission"]["parent"] = parent["id"]
        return [child]

    def notify_change(self):
        super().notify_change()
        self.gateway.notify_waiters()

    def hold_for_queue(self, advice, until):
        self.state.deployment["handoff"] = dict(head=advice["head"], until=until,
                                                device_only=advice.get("device_only") is True)

    def handoff(self):
        value = self.state.deployment.get("handoff")
        return value if value and value["until"] > self.clock() else None

    def verify_attempt(self, child, attempt, current=None, *, machines=None):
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
        worker, verified = self.gateway.verify_route(route, machines=machines)
        run = next((r for r in worker.get("running") or []
                    if r.get("Ref") == {"id": child, "attempt": attempt}), None)
        if (not run or run.get("Devices") != [route["device"]] or run.get("Whole") is not True
                or any(run.get(flag) for flag in ("Inactive", "Exited", "Stopping", "UnconfirmedCustody"))):
            raise custody_changed()
        # Match the queue's compute holders. Result-only custody ends its
        # charge once the worker no longer sees a footprint.
        readings = (worker.get("sample") or {}).get("attempts") or []
        peers = [r for r in worker["running"] if r is not run and (
            not r.get("Exited") or r.get("HoldExitedCompute") or r.get("Inactive")
            or any(a["ref"] == r["Ref"] for a in readings))]
        costs = verified["host_costs"]
        if (current.get("replica_host_limit") != len(costs) or len(peers) >= len(costs)
                or any(route["device"] in (r.get("Devices") or []) for r in peers)):
            raise Refusal(409, "unqualified_sharing", "host sharing exceeds the measured placement")
        verified["cost"] = costs[len(peers)]
        return [child, attempt, current["session"], run.get("launch_proof_sha256")], verified

    @staticmethod
    def verify_presenter(request, custody):
        proof = request.headers.getall("X-Mycelium-Attempt-Proof", [])
        if len(proof) != 1 or not proof[0]:
            raise custody_changed()
        if not custody[3]:
            raise Refusal(503, "attempt_proof_pending", "waiting for the worker's launch report")
        if not hmac.compare_digest(sha256(proof[0].encode()).hexdigest(), custody[3]):
            raise custody_changed()

    def admits(self, child):
        return not self.closing and child in self.published and child not in self.draining_children()

    def can_yield(self, child, model, workflow):
        replica = self.live().get(child)
        if (not replica or not self.admits(child) or self.reload_held() or self.releasing
                or replica.active or replica.pending or replica.streams):
            return False
        return not self.leased_by_other(child, model, workflow)

    def leased_by_other(self, child, model, workflow):
        # A workflow can upgrade its own idle engine between dispatches.
        return self.workflows.keeps(self, child, excluding=workflow if model == self.model else None)

    def check_connection(self, child, custody):
        if (not custody[3] or not self.admits(child) or self.state.deployment.get("launch") != custody
                or self.gateway.store.generation != self.route["generation"]):
            raise custody_changed()

    async def launch(self, request):
        await self.launchable.wait()
        child, attempt = request.match_info["job"], int(request.match_info["attempt"])
        if not self.admits(child):
            raise custody_changed()
        custody, _ = await asyncio.to_thread(self.verify_attempt, child, attempt)
        self.verify_presenter(request, custody)
        previous = self.state.deployment.get("launch")
        if (not self.admits(child) or self.gateway.store.generation != self.route["generation"]
                or (previous is not None and custody != previous and attempt <= previous[1])):
            raise custody_changed()
        if previous != custody:
            self.state.save(deployment=dict(self.state.deployment, launch=custody))
        return web.Response(status=204)

    async def connect(self, request):
        async def verify(child, attempt, current):
            custody, _ = await asyncio.to_thread(self.verify_attempt, child, attempt, current)
            self.verify_presenter(request, custody)
            launch = self.state.deployment.get("launch")
            if launch and launch[:2] == [child, attempt] and launch != custody:
                # This authenticated engine can no longer prove the session
                # it started under. Only its own relay should exit.
                raise web.HTTPGone()
            self.check_connection(child, custody)
            return lambda: self.check_connection(child, custody)

        return await super().connect(request, verify=verify)

    async def check_route(self):
        if not self.published:
            return False
        try:
            await asyncio.to_thread(self.gateway.verify_route, self.route)
        except WorkerReportPending:
            return False
        except Refusal:
            self.fence(self.published.copy())
            self.wake.set()
            return False
        return True

    async def expire(self, *, restoring=False):
        await self.check_route()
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


def covers(route, original):
    """A queued load may already have callers relying on another feature set."""
    if route["window"] < original["window"]:
        return False
    required = {(frozenset(p["features"]), p.get("image_pixels", 0)) for p in original["cost"]["warm"]}
    return all(TurnProfile(features, 0, None, image_pixels=pixels).fits(route["cost"])
               for features, pixels in required)


def turn_profile(body):
    refusal, limit = output_limit(body)
    if refusal:
        code, message = TURN_REFUSALS[refusal]
        raise Refusal(422, code, message)
    features = {"chat"}
    try:
        image = image_input(body["messages"])
    except VisionUnavailable as exc:
        raise Refusal(422, "vision_unavailable", str(exc)) from None
    except ValueError as exc:
        raise Refusal(422, "unsupported_feature", str(exc)) from None
    if image:
        features.add("image-" + image[0])
    if body.get("stream"):
        features.add("stream")
    features.update(body.keys() & MEASURED_OPTIONS)
    if body.get("temperature"):
        features.add("sampling")
    if effort := body.get("reasoning_effort"):
        features.add("reasoning-" + effort)
    if (body.get("tools") or body.get("tool_choice") or body.get("parallel_tool_calls")
            or any(m.get("tool_calls") or m.get("role") == "tool" for m in body["messages"])):
        features.add("tools")
    if body.get("response_format"):
        features.add("schema")
    try:
        size = prompt_bytes(body)
    except (RecursionError, UnicodeError):
        raise Refusal(400, "invalid_prompt", "supply a UTF-8 chat request") from None
    return TurnProfile(frozenset(features), size, limit, image_pixels=image[1] if image else 0)


def resident_window(ready, turn):
    return max((p.route["window"] for p, _, _ in ready if turn.fits(p.route["cost"])), default=0)


def resident_choice(available, turn, bound):
    """Compare measured warm turns at the occupancy after this admission."""
    if len(available) == 1:
        return available[0]
    timings = {child: turn.timing(pool.route["cost"], replica.active + 1) for pool, child, replica in available}
    choice = earliest_finish(timings, bound)
    return next(item for item in available if item[1] == choice)


def beats_resident(route, warm):
    cold = route.get("forecast", {}).get("finish")
    return (cold is not None and cold["low_us"] <= warm["high_us"]
            and (cold["high_us"] < warm["low_us"] or cold["first_us"] < warm["first_us"]))


def faster_start(routes, pool, replica, turn, context):
    if not routes:
        return None
    warm = turn.timing(pool.route["cost"], replica.active + 1)
    for route in routes:
        if (not route["availability"]["enabled"] or route["window"] < context
                or route["generation"] != pool.route["generation"]):
            continue
        if beats_resident(route, warm):
            return route
    return None


@dataclass
class Load:
    route: dict
    queued: tuple[QualifiedPool, str] | None = None
    workflows: set[str] = field(default_factory=set)
    chat: bool = False
    awaiting_report: asyncio.Future[dict[str, str | None]] = field(default_factory=asyncio.Future)

    def join(self, workflow):
        if workflow is None:
            self.chat = True
        else:
            self.workflows.add(workflow)


@dataclass
class WaitingTurn:
    model: str
    minimum: int
    turn: TurnProfile
    size: int
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    replan: bool = False
    selected: int = 0

    def fits(self, pool, *, reconsider=False):
        # On a capacity change an automatic turn can choose again. Until
        # then it only occupies the backlog of engines it would actually use.
        window = self.minimum if reconsider else self.selected or self.minimum
        return (self.model == pool.model and window <= pool.route["window"]
                and self.turn.fits(pool.route["cost"]))


class QualifiedGateway:
    """An authenticated origin for one operator-authorized project and scope."""

    def __init__(self, client, args, token):
        self.client, self.args, self.token = client, args, token
        config = _parse(args.qualified_config.read_bytes())
        self.project, self.scope = config["project"], config["scope"]
        if not all(isinstance(value, str) and value.strip() for value in (self.project, self.scope)):
            raise ValueError("expected a project and qualification scope")
        check_cutover(args.state_file, client, self.project, qualified=True)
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
        self.waiting = {}
        self.in_flight = {}
        self.output_lengths = {}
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

    def routes(self, model, context, *, expected=None, machines=None, turn=None, occupied=(), finish_by=None):
        return self.store.serving_routes(self.scope, model, context, self.classes(),
                                         project=self.project, allowed_machines=self.allowed,
                                         expected=expected, machines=machines, turn=turn,
                                         preview=self.preview, occupied=occupied, finish_by=finish_by)

    def preview(self, routes):
        """Ask about all eligible recipes before selecting one to upload."""
        relay = {}
        for name, path in (("relay.py", Path(__file__).with_name("relay.py")), ("relay.crt", self.args.cert)):
            data = path.read_bytes()
            relay[name] = dict(sha256=sha256(data).hexdigest(), size_bytes=len(data))
        # Account for a fresh credential with no cache credit. Nothing
        # from the actual credential or request body enters the preview.
        relay["relay.key"] = dict(sha256=secrets.token_hex(32), size_bytes=64)
        jobs = []
        for route in routes:
            job = dict(deepcopy(route["job"]), replica_drain_seconds=REQUEST_SECONDS,
                       placement_cost=route["placement_cost"], files=route.pop("preview_files") | relay)
            configure_relay(job, self.args.origin, True)
            jobs.append(job)
        reply = self.client.preview_replicas(jobs)
        for route, (quote,) in zip(routes, reply["sets"], strict=True):
            code = quote["reason"]["code"]
            if quote["ready"] and (quote["machine"] != route["machine"] or quote["devices"] != [route["device"]]):
                raise custody_changed()
            route["forecast"] = dict(sequence=reply["sequence"], ready=quote["ready"], wait_us=quote["wait_us"],
                                     setup_us=quote["setup_us"], missing_bytes=quote.get("missing_bytes"),
                                     service=quote.get("service"))
            route["availability"].update(ready=quote["ready"], reason=None if quote["ready"] else code)
            if code in ("cant_run_anywhere", "machine_off", "owner_busy"):
                route["availability"]["enabled"] = False

    def verify_route(self, route, *, machines=None):
        if route.get("placement_cost", {}).get("version") != 2:
            raise Refusal(409, "stale_qualification", "reload with a qualified sharing limit")
        if machines is None:
            machines = self.client.status(sections="machines")["machines"]
        request = route["request"]
        current, = self.routes(request["model"], request["context"], expected=route, machines=machines)
        if not current["availability"]["enabled"]:
            raise custody_changed()
        return next(worker for worker in machines if worker["id"] == route["machine"]), current

    def workflow_path(self, model):
        return self.directory / ("model-" + digest([self.scope, model]) + ".json")

    def card_path(self, card):
        return self.directory / ("card-" + digest(list(card)) + ".json")

    def recover_card(self, state):
        """Validate local custody before acting on any pending cancellation."""
        saved = state.deployment or {}
        route = saved["route"]
        request = route["request"]
        card = route["machine"], route["device"]
        if (state.path != self.card_path(card) or request["scope"] != self.scope
                or request["project"] != self.project or len(state.keys) > 1):
            raise ValueError("qualified engine journal belongs to a different card or scope")
        if not state.keys:
            if state.retiring:
                raise ValueError("qualified engine journal has an unbound release")
            state.recover(self.client)
            return card
        (key, children), = state.keys.items()
        intent = saved.get("submission") or {}
        job = saved["job"]
        spec = dict(job, submission_key=key, replica_drain_seconds=REQUEST_SECONDS)
        if (type(intent.get("queued")) is not bool or job["project"] != self.project
                or job["files"]["relay.key"]["sha256"] != sha256(state.relay_key.encode()).hexdigest()
                or intent.get("sha256") != submission_digest(spec, intent["queued"], route)
                or not state.retiring.issubset(children or ())):
            raise ValueError("unverified qualified engine journal, drain with the original gateway before switching")
        if children is not None:
            parent = intent.get("parent")
            if not parent or not isinstance(children, list) or len(children) != 1:
                raise ValueError("qualified engine journal lacks a unique parent and child")
            reply = current_job(self.client, parent)
            if reply is None:
                current = current_job(self.client, children[0])
                if current is not None and (current["id"] != children[0] or current["state"] not in TERMINAL):
                    raise ValueError("qualified engine journal has no current queue parent")
                state.forget(key, pending=() if released(children[0], current) else children)
                return card
            if reply.get("id") != parent or children != [accepted_child(reply, job, key)]:
                raise ValueError("qualified engine journal disagrees with the queue parent")
        state.recover(self.client)
        return card

    def demand(self, model, *, existing=False):
        if model not in self.workflows:
            path = self.workflow_path(model)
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
        # An open scope can outlive its card or precede its first request.
        for path in self.directory.glob("model-*.json"):
            state = PoolState(path, self.client, self.project)
            live = {lease["model"] for lease in state.workflow_leases.values() if lease["until"] > time.time()}
            if live:
                if len(live) != 1 or path != self.workflow_path(model := next(iter(live))):
                    raise ValueError("qualified workflow journal belongs to a different model or scope")
                self.workflows[model] = WorkflowDemand(state, model, time.time)
        for path in self.directory.glob("card-*.json"):
            state = PoolState(path, self.client, self.project)
            card = await asyncio.to_thread(self.recover_card, state)
            handoff = (state.deployment or {}).get("handoff", {})
            if not (state.keys or state.pending_releases or state.holds) and handoff.get("until", 0) <= time.time():
                path.unlink()
                continue
            pool = self.cards[card] = QualifiedPool(self, state)
            await pool.expire(restoring=True)
        async with maintain(self.lock, self.pools, self.wake, interval=min(30, self.args.idle_seconds),
                            refresh=self.refresh):
            yield

    async def shutdown(self, app):
        self.closing = True
        self.notify_waiters()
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

    async def catalog(self):
        models = await asyncio.to_thread(self.store.serving_catalog, self.scope, allowed_machines=self.allowed)
        # Qualification and serving can have different image decoders. All
        # discovery paths must describe what this gateway can actually serve.
        if any("max_image_pixels" in p for m in models.values() for p in m["coverage"]):
            try:
                await asyncio.to_thread(image_decoder)
            except VisionUnavailable:
                for info in models.values():
                    info["coverage"] = [p for p in info["coverage"] if "max_image_pixels" not in p]
        return models

    async def model_info(self, model):
        info = (await self.catalog()).get(model)
        if info is None:
            raise Refusal(404, "model_not_found", "no approved recipe for this model on an allowed machine")
        return info

    async def models(self, request):
        authorize(request, self.token)
        models = await self.catalog()
        return web.json_response({"object": "list", "data": [
            dict(id=model, object="model", owned_by="mycelium", **info) for model, info in sorted(models.items())]})

    async def status(self, request):
        authorize(request, self.token)
        resident_only = request.query.get("resident_only") == "1"
        async with self.lock:
            models = await self.catalog()
            rows = []
            for model, info in sorted(models.items()):
                pools = self.pools(model)
                ready = await self.ready(pools)
                if pools:
                    row = residency(pools, resident_only, ready=ready)
                else:
                    row = dict(model=model, state="not_loaded", engines=[], loading=0, draining=0,
                               requests_serving=0, requests_waiting=0, reload_held=False)
                    if resident_only:
                        row["resident_allocation"] = None
                ready_context = max((pool.route["window"] for pool, _, _ in ready), default=0)
                row["requests_waiting"] += sum(w.model == model for w in self.waiting.values())
                rows.append(dict(row, context=info["context"], resident_context=ready_context, on_demand=True,
                                 coverage=info["coverage"], max_turn_seconds=info["max_turn_seconds"]))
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
            await self.model_info(model)
        demand = self.demand(model, existing=request.method != "POST")
        if demand is None:
            return web.Response(status=204) if request.method == "DELETE" else expired_workflow()
        response = control_workflow(request, demand, self.wake, self.closing)
        if request.method == "DELETE":
            self.notify_waiters()
        return response

    async def ready(self, pools):
        for pool in pools:
            await pool.remove_finished()
        live = targets(pools)
        if not live:
            return []
        # Check every session against the same fresh worker snapshot,
        # including its device grant and launch proof.
        jobs = await asyncio.gather(*(asyncio.to_thread(self.client.get, child) for _, child, _ in live))
        machines = (await asyncio.to_thread(self.client.status, sections="machines"))["machines"]
        verified = []
        for (pool, child, replica), job in zip(live, jobs, strict=True):
            try:
                custody, route = await asyncio.to_thread(pool.verify_attempt, child, replica.attempt, job,
                                                         machines=machines)
                pool.check_connection(child, custody)
            except WorkerReportPending:
                # Keep the socket but exclude it from every ready set.
                continue
            except Refusal:
                # An exiting attempt and a regrant can overlap in these
                # snapshots. Retire just the socket. Only route revocation
                # applies to the whole job, including future attempts.
                replica.drain_started.set()
                if not replica.active:
                    await replica.ws.close()
                await pool.check_route()
            else:
                verified.append((pool, child, replica))
                pool.host_costs = route["host_costs"]
                pool.route["cost"] = route["cost"]
        generation = self.store.generation if verified else None
        return [(pool, child, replica) for pool, child, replica in verified
                if pool.route["generation"] == generation and pool.admits(child)
                and pool.connected.get(child) is replica and replica.available]

    def staged_job(self, route, relay_key):
        try:
            artifacts = _parse(self.artifact_map.read_bytes())
            if not isinstance(artifacts, dict):
                raise ValueError("expected an artifact map")
            for sha in artifacts:
                _sha(sha)
            paths = {sha: self.artifact_map.parent / path for sha, path in artifacts.items()}
            job = self.store.stage_serving_artifacts(route, paths)
            job["placement_cost"] = route["placement_cost"]
        except (OSError, TypeError, ValueError, KeyError):
            raise Refusal(503, "artifact_unavailable", "cannot stage the pinned serving artifacts") from None
        return stage(self.client, job, self.artifact_map.parent, self.args.origin, self.args.cert,
                     relay_key, qualified=True)

    def handing_back(self, machine, device):
        return any(host == machine and (hold := pool.handoff()) and (card == device or not hold["device_only"])
                   for (host, card), pool in self.cards.items())

    async def load_routes(self, model, window, **kwargs):
        # Once the head receives its grant, the ordinary preview charges it.
        # Batch only while a handback is live. Ambiguous reads keep the hold.
        held = sorted({hold["head"] for pool in self.cards.values() if (hold := pool.handoff())})
        for i in range(0, len(held), _WAIT_BATCH_SIZE):
            with suppress(OSError, APIError):
                jobs = await asyncio.to_thread(self.client._wait_batch, held[i:i + _WAIT_BATCH_SIZE], {}, 0, 2)
                clear = {j["id"] for j in jobs
                         if j["state"] in TERMINAL or j["state"] in ("running", "stopping", "paused")}
                for pool in self.cards.values():
                    if (hold := pool.handoff()) and hold["head"] in clear:
                        pool.state.deployment.pop("handoff")
        routes = await asyncio.to_thread(self.routes, model, window, **kwargs)
        return [r for r in routes if not self.handing_back(r["machine"], r["device"])]

    def wanted(self, load, demand):
        if load.awaiting_report.done():
            # A verified peer can take ownership during recovery. A delayed
            # publication must never move those leases back to this child.
            for key, previous in load.awaiting_report.result().items():
                if demand.child(key) != previous:
                    load.workflows.discard(key)
        return (not self.closing and (load.chat or any(demand.lease(key) for key in load.workflows))
                and self.store.generation == load.route["generation"]
                and not self.handing_back(load.route["machine"], load.route["device"])
                and not any(pool.reload_held() for pool in self.pools(demand.model)))

    async def stage_pool(self, load, workflow, idle):
        route = load.route
        request = route["request"]
        demand = self.demand(request["model"])
        card = route["machine"], route["device"]
        path = self.card_path(card)
        relay_key = secrets.token_hex(32)
        job = await asyncio.to_thread(self.staged_job, route, relay_key)
        await asyncio.to_thread(self.verify_route, route)
        async with self.lock:
            if not self.wanted(load, demand):
                return
            if idle:
                previous, child = idle
                if self.cards.get(card) is not previous or not previous.can_yield(child, demand.model, workflow):
                    return
                await previous.retire(child)
                if not self.wanted(load, demand):
                    return
            state = PoolState(path, self.client, self.project)
            if state.keys or any(until > time.time() for until in state.holds.values()):
                return
            state.save(deployment=dict(route=route, job=job), relay_key=relay_key, persistent=True)
            pool = self.cards[card] = QualifiedPool(self, state)
            pool.launchable.clear()
            return pool

    async def publish_load(self, load, pool, key):
        child, = pool.sets[key]
        demand = pool.workflows
        deadline = time.monotonic() + self.args.startup_timeout
        while True:
            current = await asyncio.to_thread(self.client.get, child)
            try:
                if current["state"] == "running":
                    await asyncio.to_thread(pool.verify_attempt, child, current["attempt"], current)
                elif current["state"] == "queued":
                    await asyncio.to_thread(self.verify_route, load.route)
                else:
                    raise custody_changed()
                break
            except WorkerReportPending:
                # A keyed retry can recover the parent before the worker
                # checks in. Keep launch fenced and reread the same child.
                if not self.wanted(load, demand):
                    return
                if time.monotonic() >= deadline:
                    raise
                if not load.awaiting_report.done():
                    load.awaiting_report.set_result({key: demand.child(key) for key in load.workflows})
                    self.replan_waiters(pool.model)
                await asyncio.sleep(0.5)
        async with self.lock:
            if not self.wanted(load, demand):
                return
            if load.queued:
                previous, original = load.queued
                # The spare card won admission. Keep its relay fenced until
                # the queue confirms release of the still-unstarted original.
                if current["state"] != "running" or not previous.admits(original):
                    return
                load.chat |= original not in previous.state.workflow_only
                if not await previous.withdraw(original) or not self.wanted(load, demand):
                    return
            pool.publish(key, chat=load.chat)
            demand.move(load.queued[1] if load.queued else None, child, joining=load.workflows)

    async def start(self, load, workflow, *, queue, wait_if_busy, idle):
        pool = await self.stage_pool(load, workflow, idle)
        if not pool:
            return
        key = None
        try:
            try:
                key = await pool.submit_set(pool.job, 1, queue=queue)
            except ModelNotLoadedError:
                if not wait_if_busy:
                    raise
                await asyncio.to_thread(self.verify_route, load.route)
                if not self.wanted(load, pool.workflows):
                    return
                key = await pool.submit_set(pool.job, 1, queue=True)
            await self.publish_load(load, pool, key)
            return bool(pool.state.keys.get(key))
        finally:
            # A positive journal entry is the publication point. A retry of
            # the workflow binding must leave that child available.
            pool.launchable.set()
            if key and not pool.state.keys.get(key):
                try:
                    pool.state.save()
                finally:
                    await pool.stop(key)

    def spawn(self, route, workflow, *, queue, wait_if_busy=False, queued=None, idle=None):
        card = route["machine"], route["device"]
        load = Load(route, queued=queued)
        load.join(workflow)

        async def run():
            try:
                return await self.start(load, workflow, queue=queue, wait_if_busy=wait_if_busy, idle=idle)
            except ModelNotLoadedError:
                # The queue owns the final admission decision. Retry the
                # turn against a new availability snapshot.
                pass
            finally:
                self.pending.pop(card)

        task = asyncio.create_task(run())
        self.pending[card] = load, task
        task.add_done_callback(lambda result: None if result.cancelled() else result.exception())
        return self.pending[card]

    async def capacity(self, model, context, demand, workflow, compatible, turn, ready):
        for load, _ in self.pending.values():
            if (not load.awaiting_report.done() and load.route["request"]["model"] == model
                    and load.route["window"] >= context and turn.fits(load.route["cost"])):
                load.join(workflow)
                return
        queued = None
        movable = False
        for pool in compatible:
            if not pool.published - pool.live().keys() or not await pool.check_route():
                continue
            child = next(iter(pool.published - pool.live().keys()), None)
            if child is None:
                continue
            current = await asyncio.to_thread(self.client.get, child)
            if current["state"] == "stopping":
                # The queue still owns the drain and charges this card.
                # New demand can use a qualified peer during the last turn.
                continue
            if workflow is not None:
                demand.bind(workflow, child)
            elif child in pool.state.workflow_only:
                pool.keep_warm({child})
            if current["state"] != "queued":
                return
            if queued is None:
                queued = pool, child
                movable = not current.get("attempt") and not pool.connected
        if any(pool.reload_held() for pool in self.pools(model)):
            raise Refusal(503, "model_not_loaded", "model reload is paused by the operator")

        # A recovering connection still occupies its card. Only verified
        # engines can promise a warm finish or rule out a healthy spare.
        occupied = {card for card, pool in self.cards.items() if pool in compatible and pool.live()}
        residents = [pool for pool, child, replica in ready
                     if pool in compatible and pool.live().get(child) is replica]
        loaded = {pool.route["recipe"] for pool in residents}
        if loaded and not self.store.has_alternative(self.scope, model, loaded):
            return
        warm = self.busy_finish(residents, turn) if residents else None
        routes = await self.load_routes(model, context, turn=turn, occupied=occupied,
                                        finish_by=warm["high_us"] if warm else None)
        if warm:
            routes = [r for r in routes if beats_resident(r, warm)]
            if not routes:
                return
        if not routes:
            return
        if not any(route["availability"]["enabled"] for route in routes):
            raise Refusal(503, "model_not_loaded", "no approved device is on and lending")
        waiting = None
        replaceable = None
        all_leased = True
        for route in routes:
            if not route["availability"]["enabled"]:
                continue
            card = route["machine"], route["device"]
            if card in self.pending:
                all_leased = False
                continue
            pool = self.cards.get(card)
            if queued and pool is queued[0]:
                if route["availability"]["ready"] or route["forecast"]["wait_us"] is not None:
                    return
            if pool and (pool.requested or pool.releasing or pool.reload_held() or pool.state.keys):
                child = next(iter(pool.published), None)
                if not child or not pool.leased_by_other(child, model, workflow):
                    all_leased = False
                if not replaceable and pool not in compatible and pool.can_yield(child, model, workflow):
                    replaceable = route, (pool, child)
                continue
            if route["availability"]["ready"]:
                # A smaller turn can use a spare card without displacing a
                # queued engine that still owes a larger window.
                move = queued if movable and covers(route, queued[0].route) else None
                return self.spawn(route, workflow, queue=False, wait_if_busy=not (residents or queued), queued=move)
            if not residents and not queued and route["forecast"]["wait_us"] is not None:
                return self.spawn(route, workflow, queue=True)
            if waiting is None:
                waiting = route
        if replaceable:
            route, idle = replaceable
            return self.spawn(route, workflow, queue=True, idle=idle)
        if not residents and not queued and waiting:
            return self.spawn(waiting, workflow, queue=True)
        if not residents and not queued and all_leased and workflow is not None:
            raise Refusal(409, "workflow_conflict",
                          "retry after the other workflow releases the compatible devices")

    def notify_waiters(self):
        for waiter in self.waiting.values():
            waiter.changed.set()

    def refresh(self):
        for demand in self.workflows.values():
            # An unwritable journal can be retried without blocking other
            # models. Admission always checks the lease deadline itself.
            with suppress(OSError):
                demand.expire()
        self.replan_waiters()

    def replan_waiters(self, model=None):
        # A queued launch can lose its worker or gain a faster peer without
        # a relay event. Reconsider one caller per compatible request group
        # on recovery or maintenance, keeping everyone in FIFO order.
        seen = set()
        for waiter in self.waiting.values():
            if model is not None and waiter.model != model:
                continue
            group = waiter.model, waiter.selected or waiter.minimum, waiter.turn.features
            if group not in seen:
                seen.add(group)
                waiter.replan = True
                waiter.changed.set()

    def earlier_waiters(self):
        task = asyncio.current_task()
        for other, waiter in self.waiting.items():
            if other is task:
                break
            yield waiter

    def next_for(self, pool):
        return not any(waiter.fits(pool) for waiter in self.earlier_waiters())

    def busy_finish(self, pools, turn):
        """Forecast the queue in front of this turn without reserving a slot."""
        now = time.monotonic()
        engines = []
        for pool, _, replica in targets(pools):
            active = []
            for task in replica.clients:
                profile, start = self.in_flight[task]
                active.append((profile, (now - start) * 1e6))
            fast, slow = (EngineBacklog(pool.route["cost"], pool.slots, active, bound)
                          for bound in ("low_us", "high_us"))
            if slow.ready_us < float("inf"):
                engines.append((pool, fast, slow))

        for waiter in self.earlier_waiters():
            eligible = ((fast, slow) for pool, fast, slow in engines if waiter.fits(pool))
            first = min(eligible, key=lambda pair: pair[0].ready_us + pair[1].ready_us, default=None)
            if first:
                for projection in first:
                    projection.queue(waiter.turn)

        finishes = []
        for _, fast, slow in engines:
            low, first_low = fast.estimate(turn)
            high, first_high = slow.estimate(turn)
            finishes.append(dict(low_us=min(low, high), high_us=max(low, high),
                                 first_us=(first_low + first_high) / 2))
        if not finishes:
            return None
        earliest = min(f["high_us"] for f in finishes)
        return min((f for f in finishes if f["low_us"] <= earliest), key=lambda f: f["first_us"])

    async def alternatives(self, model, context, turn, pools):
        """Quote spare cards before the final resident custody check."""
        if (any(load.route["request"]["model"] == model for load, _ in self.pending.values())
                or any(pool.reload_held() or pool.published - pool.live().keys() for pool in pools)):
            return []
        live = targets(pools)
        window = context or resident_window(live, turn)
        if window <= (turn.output_limit or 0):
            return []
        free = [(p, r) for p, _, r in live if r.active < p.slots and p.route["window"] >= window
                and turn.fits(p.route["cost"]) and self.next_for(p)]
        if not free or not self.store.has_alternative(self.scope, model, {p.route["recipe"] for p, _ in free}):
            return []
        occupied = set(self.pending)
        occupied.update(card for card, pool in self.cards.items()
                        if pool.requested or pool.releasing or pool.reload_held() or pool.state.keys)
        # A host peer can arrive or leave before ready() reads current
        # custody. Only prune a spare that loses at every measured load.
        finish_by = min((max(turn.timing(cost, r.active + 1)["high_us"] for cost in p.host_costs)
                         for p, r in free if p.host_costs), default=float("inf"))
        try:
            return await self.load_routes(model, window, turn=turn, occupied=occupied, finish_by=finish_by)
        except (Refusal, APIError, OSError):
            # An unavailable preview is no reason to discard a proven slot.
            return []

    async def chat(self, request):
        body = await self.read(request)
        context = body.get("context")
        if "context" in body and (type(context) is not int or context < 1):
            raise Refusal(400, "invalid_context", "supply a positive context length")
        body.pop("context", None)
        # A multipart request can include up to the body limit in encoded
        # image bytes. Keep decoding and format checks off the gateway loop.
        messages = body.get("messages")
        if isinstance(messages, list) and any(isinstance(m, dict) and isinstance(m.get("content"), list)
                                              for m in messages):
            turn = await asyncio.to_thread(turn_profile, body)
        else:
            turn = turn_profile(body)
        # The model ID is permanently bound to its target in this scope.
        # Keep only aggregate counts for similar requests in this process.
        bucket, turn = turn.with_history(body["model"], self.output_lengths)
        pins = request.headers.getall("X-Mycelium-Resident-Only", [])
        workflows = request.headers.getall(WORKFLOW_HEADER, [])
        if len(workflows) > 1:
            return error(400, "supply one workflow ID", code="invalid_workflow")
        workflow = workflows[0] if workflows else None
        preference, _, value = request.headers.get("Prefer", "").partition("=")
        wait = 0
        if not pins and preference.lower() == "wait" and value.isdecimal() and len(value) <= 9:
            wait = min(self.args.startup_timeout, int(value))
        task = asyncio.current_task()
        waiter = None
        if wait:
            # Keep at most one request envelope across all waiting bodies.
            size = len(await request.read())
            if sum(w.size for w in self.waiting.values()) + size <= request.client_max_size:
                # Leave room for at least one prompt token. Only the selected
                # renderer can enforce the exact remaining budget.
                minimum = context or (turn.output_limit or 0) + 1
                waiter = self.waiting[task] = WaitingTurn(body["model"], minimum, turn, size)
        admission = None
        try:
            # The budget covers the lock, custody checks and pending load.
            # Once admitted the turn owns its slot through the final token.
            async with timeout(wait or None):
                admission = await self.admit(body, turn, context, workflow, pins)
                while admission is None and waiter:
                    await waiter.changed.wait()
                    waiter.changed.clear()
                    replan, waiter.replan = waiter.replan, False
                    admission = await self.admit(body, turn, context, workflow, pins, retry=not replan)
        except WorkerReportPending:
            # Still before dispatch. Let the caller retry with a new snapshot.
            pass
        except asyncio.TimeoutError:
            if not wait:
                raise
        finally:
            if self.waiting.pop(task, None):
                self.notify_waiters()
        if isinstance(admission, web.StreamResponse):
            return admission
        if admission:
            pool, child, replica, context = admission
            self.in_flight[task] = turn, time.monotonic()
            try:
                response = await answer_turn(request, body, pool, child, replica, workflow, context=context)
                tokens = response.get(COMPLETION_TOKENS)
                if tokens and (turn.output_limit is None or tokens <= turn.output_limit):
                    total, count = self.output_lengths.get(bucket, (0, 0))
                    self.output_lengths[bucket] = total + tokens, count + 1
                return response
            except (ConnectionError, asyncio.TimeoutError):
                return unavailable()
            finally:
                del self.in_flight[task]
                self.notify_waiters()
        response = unavailable()
        # Only this path guarantees that no replica received the turn.
        if not pins:
            response.headers[ADMISSION_HEADER] = "waiting"
        return response

    async def admit(self, body, turn, context, workflow, pins, *, retry=False):
        model = body["model"]

        async with self.lock:
            if self.closing:
                return unavailable()
            demand = self.demand(model, existing=True) if workflow is not None else None
            if workflow is not None and (not demand or not (lease := demand.lease(workflow))):
                return expired_workflow()
            pools = self.pools(model)
            waiter = self.waiting.get(asyncio.current_task())
            if retry and waiter:
                if not any(r.active < p.slots and waiter.fits(p, reconsider=True) and self.next_for(p)
                           for p, _, r in targets(pools)):
                    return
            alternatives = [] if retry or pins else await self.alternatives(model, context, turn, pools)
            ready = await self.ready(pools)
            if pins and pins != [allocation(ready)]:
                return error(409, "repeat resident preflight", code="resident_unavailable")
            if context is None:
                context = resident_window(ready, turn)
                if not context and pins:
                    return error(409, "repeat resident preflight", code="resident_unavailable")
                if not pins and context <= (turn.output_limit or 0):
                    info = await self.model_info(model)
                    context = max((p["context"] for p in info["coverage"] if turn.matches(p)), default=0)
                    if not context:
                        raise Refusal(422, "unsupported_feature", "qualify this combination of chat features")
            if turn.output_limit is not None and turn.output_limit >= context:
                code, message = TURN_REFUSALS["output"]
                raise Refusal(422, code, message, max_context=context)
            if waiter:
                waiter.selected = context
            compatible = [pool for pool in pools if pool.route["window"] >= context and turn.fits(pool.route["cost"])]
            available = [(pool, child, replica) for pool, child, replica in ready
                         if pool in compatible and replica.active < pool.slots and self.next_for(pool)]
            if demand and not demand.lease(workflow):
                return expired_workflow()
            if pins and not any(pool in compatible for pool, _, _ in ready):
                return error(409, "repeat resident preflight", code="resident_unavailable")
            upgrade = None
            loading = None
            if available:
                bound = demand.child(workflow) if demand else None
                pool, child, replica = resident_choice(available, turn, bound)
                if self.store.generation != pool.route["generation"]:
                    raise custody_changed()
                upgrade = faster_start(alternatives, pool, replica, turn, context)
                if upgrade:
                    loading = self.spawn(upgrade, workflow, queue=not upgrade["availability"]["ready"])
            elif not pins and not retry:
                loading = await self.capacity(model, context, demand, workflow, compatible, turn, ready)
            if demand and not lease["used"]:
                current = demand.lease(workflow)
                if not current:
                    return expired_workflow()
                demand.update(workflow, dict(current, used=True))
        if loading:
            load, task = loading
            # The shared submission outlives an individual caller. If the
            # worker loses freshness, let the front waiter try a verified peer.
            await asyncio.wait((task, load.awaiting_report), return_when=asyncio.FIRST_COMPLETED)
            try:
                published = task.done() and task.result()
            except Refusal as exc:
                if not upgrade or exc.details["code"] != "artifact_unavailable":
                    raise
                published = False
            if upgrade and not published:
                # The spare lost admission. Recheck the resident before
                # sending anything, without starting another load.
                return await self.admit(body, turn, context, workflow, pins, retry=True)
        elif available:
            return pool, child, replica, context
