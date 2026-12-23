"""Project-owned HTTPS endpoint for on-demand chat."""
import argparse
import asyncio
import contextlib
import datetime as dt
import hashlib
import hmac
import itertools
import json
import math
import os
from pathlib import Path
import re
import secrets
import ssl
import sys
import tempfile
import time
import traceback
from urllib.parse import urlsplit

from aiohttp import web, WSMsgType

from .checkpoint import _atomic_local
from .gguf import Refusal
from .client import APIError, Client, ModelNotLoadedError, REQUEST_ERRORS, TERMINAL, environment_files
from .relay import MODEL_MISMATCH_CLOSE, QUALIFIED_TURN_PROTOCOL, TURN_REFUSALS, TurnDeadline, timeout


DEFAULT_IDLE_SECONDS = 2 * 60 * 60
# An agent between turns is still using its engine: tool calls and review
# leave gaps of minutes. Queue handoff waits at least this long after a turn.
ACTIVE_SECONDS = 10 * 60
# Legacy request budget and worker stop grace. Qualified turns use measured timings.
REQUEST_SECONDS = 1800
WORKFLOW_LEASE_SECONDS = 120
GROWTH_SECONDS = 30  # how often waiting turns look for a card that opened
OPENING = ("releasing", "preparing")  # the planner has chosen a machine
NO_ROUTE = ("cant_run_anywhere", "machine_off", "owner_busy")
READY, SOON, WAITING, NOWHERE = range(4)  # how close a load is to starting
TUNING_SECONDS = 30  # how often to look for a finished trial
WORKFLOW_HEADER = "X-Mycelium-Workflow"
ADMISSION_HEADER = "X-Mycelium-Admission"
COMPLETION_TOKENS = web.ResponseKey("completion_tokens", int) if hasattr(web, "ResponseKey") else "completion_tokens"


def unavailable(code="not_ready"):
    return error(503, "model not ready, retry the complete turn after backoff", code=code)


def authorize(request, token):
    expected = b"Bearer " + token.encode()
    if not token or not hmac.compare_digest(request.headers.get("Authorization", "").encode(), expected):
        raise web.HTTPUnauthorized()


def error(status, message, **details):
    headers = {}
    if status == 503:
        details["code"] = details.get("code") or "not_ready"
        headers["Retry-After"] = "5"
    return web.json_response({"error": {"message": message, **details}}, status=status, headers=headers)


@web.middleware
async def handle_errors(request, handler):
    try:
        return await handler(request)
    except Refusal as exc:
        return error(exc.status, str(exc), **exc.details)
    except web.HTTPServiceUnavailable:
        return error(503, "engine release pending, retry later", code="release_pending")
    except (APIError, OSError, RuntimeError) as exc:
        return error(503, "model unavailable, retry later", code=getattr(exc, "code", "queue_unavailable"))


class PoolState:
    """Journal each submit before sending it and each release before cancelling."""

    def __init__(self, path, client, project):
        self.path = path
        self.owner = [client.url, project]
        self.deployment = None
        self.high_water = {}
        self.activity = {}
        self.activity_pending = False
        self.chatting = {}
        self.workflow_only = set()
        self.spare = set()  # added engines, which take only room that waiting jobs leave
        self.workflow_leases = {}
        self.reload_ms = {}
        self.usage = {}  # day -> [turns, request bytes], kept only while tuning needs it
        self.cold_ms = None  # the latest measured load, request to ready
        self.retiring = set()
        self.pending_releases = set()
        self.holds = {}
        self.persistent = False
        self.slots = None
        if path.exists():
            saved = json.loads(path.read_bytes())
            if saved["owner"] != self.owner:
                raise ValueError("gateway state belongs to another queue or project")
            self.keys = saved["keys"]
            self.activity = saved.get("activity", {})
            self.chatting = saved.get("chatting", {})
            self.workflow_only = set(saved.get("workflow_only", ()))
            self.spare = set(saved.get("spare", ()))
            self.workflow_leases = saved.get("workflow_leases", {})
            # Earlier journals recorded one binding for the entire model.
            for lease in self.workflow_leases.values():
                if lease["used"] and saved.get("workflow_child"):
                    lease.setdefault("child", saved["workflow_child"])
            self.reload_ms = saved.get("reload_ms", {})
            self.cold_ms = saved.get("cold_ms")
            self.usage = saved.get("usage", {})
            # Callers could once hold a model unloaded. Nothing can end such a hold now.
            self.holds = {key: until for key, until in saved.get("holds", {}).items() if key.startswith("queue-")}
            self.retiring = set(saved.get("retiring", []))
            self.pending_releases = set(saved.get("pending_releases", ()))
            self.recipe = saved["recipe"]
            self.relay_key = saved["relay_key"]
            self.deployment = saved.get("deployment")
            self.high_water = saved.get("high_water", {})
            self.persistent = saved.get("persistent", False)
            self.slots = saved.get("slots")
            if "ceiling" not in saved and not saved.get("on_demand") and self.keys:
                # Pre-cooldown jobs have neither bounded drain nor one-shot
                # reclaim. Fence their keys on upgrade before accepting chat.
                if self.deployment and any(self.keys.values()):
                    self.deployment["registered"] = True
                self.keys = dict.fromkeys(self.keys)
        else:
            self.keys = {}
            self.recipe = None
            self.relay_key = secrets.token_hex(32)

    def save(self, **changes):
        """Publish staged changes in memory only after the journal commits."""
        record = {
            "owner": self.owner, "recipe": self.recipe, "keys": self.keys, "relay_key": self.relay_key,
            "deployment": self.deployment,
            "high_water": self.high_water,
            "persistent": self.persistent, "on_demand": True,
            "reload_ms": self.reload_ms, "cold_ms": self.cold_ms, "activity": self.activity,
            "retiring": self.retiring, "pending_releases": self.pending_releases, "holds": self.holds,
            "workflow_only": self.workflow_only, "spare": self.spare, "workflow_leases": self.workflow_leases,
            "slots": self.slots, "chatting": self.chatting, "usage": self.usage,
        }
        record.update(changes)
        for name in ("workflow_only", "spare", "retiring", "pending_releases"):
            record[name] = sorted(record[name])
        _atomic_local(self.path, json.dumps(record).encode())
        vars(self).update(changes)
        self.activity_pending = False

    def record_idle(self, children, now):
        # A completed turn can't be repeated. Preserve its reply and retry
        # the timestamp on the next journal write or maintenance pass.
        self.activity.update(dict.fromkeys(children, now))
        self.activity_pending = True
        with contextlib.suppress(OSError):
            self.save()

    def forget(self, key=None, *, children=(), pending=()):
        # A cancellation can succeed just before a disk error. Keep its fence
        # and every sibling until the acknowledgement is durable.
        removed = set(children)
        keys = self.keys.copy()
        if key is not None:
            removed.update(keys.pop(key, None) or ())
        for name, members in self.keys.items():
            if name != key and members and removed.intersection(members):
                kept = [child for child in members if child not in removed]
                if kept:
                    keys[name] = kept
                else:
                    del keys[name]
        self.save(keys=keys, retiring=self.retiring - removed, workflow_only=self.workflow_only - removed,
                  spare=self.spare - removed,
                  pending_releases=self.pending_releases.union(pending),
                  activity={k: v for k, v in self.activity.items() if k not in removed},
                  chatting={k: v for k, v in self.chatting.items() if k not in removed},
                  reload_ms={k: v for k, v in self.reload_ms.items() if k not in removed})

    def recover(self, client):
        pending = outstanding(client, self.pending_releases)
        if pending != self.pending_releases:
            self.save(pending_releases=pending)
        for child in list(self.retiring):
            self.forget(children=[child], pending=cancel_child(client, child))
        # None means the submit may have committed, or a release was in
        # progress. Cancellation by key also fences a late submit.
        for key, children in list(self.keys.items()):
            if children:
                continue
            ack = client.cancel_submission(self.owner[1], key)
            self.forget(key, pending=pending_release(ack))


def pending_release(ack):
    """Cancel stops future execution. The same ACK can still owe physical release."""
    if isinstance(ack, dict) and ack.get("will_not_run") is True:
        if ack.get("release") in ("confirmed", "not_applicable"):
            return ()
        if ack.get("release") == "pending" and ack.get("job_id"):
            return (ack["job_id"],)
    raise ConnectionError("unconfirmed engine cancellation")


def cancel_child(client, child):
    try:
        return pending_release(client.cancel(child))
    except APIError as exc:
        if exc.status != 404:
            raise
        return ()


def released(job, current):
    if current is None:  # expired
        return True
    if current.get("id") != job:
        return False
    if ack := current.get("cancellation"):
        # The queue aggregates all attempts, including any replica children.
        return ack.get("job_id") == job and not pending_release(ack)
    # An engine can exit without receiving a cancellation. Terminal state
    # ends admission, but the last attempt and every copy must let go.
    return (current.get("state") in TERMINAL and not current.get("fan_out")
            and (current.get("attempt") == 0 or current.get("release_confirmed") is True)
            and all(c.get("release_confirmed") is True for c in current.get("copies") or ()))


def outstanding(client, jobs):
    pending = set()
    for job in jobs:
        current = current_job(client, job)
        if released(job, current):
            continue
        # Cancelling an already terminal parent can return pending without
        # adding a cancellation field to its subsequent public projection.
        children = (current.get("fan_out") or {}).get("children")
        if (current.get("id") == job and current.get("state") in TERMINAL
                and not current.get("cancellation") and children
                and all(released(child, current_job(client, child)) for child in children)):
            continue
        pending.add(job)
    return pending


def current_job(client, job):
    """A long outage can outlast retention. Only an explicit 404 proves absence."""
    try:
        return client.get(job)
    except APIError as exc:
        if exc.status != 404:
            raise
        return None


def check_cutover(base, client, project, *, qualified):
    """Under the origin lock, leave the other launcher's journals intact for rollback."""
    previous = "legacy" if qualified else "qualified"
    directory = Path(str(base) + (".models" if qualified else ".qualified"))
    try:
        paths = [p for p in directory.iterdir() if p.suffix == ".json"]
    except FileNotFoundError:
        paths = []
    if qualified:
        paths.extend(p for p in base.parent.iterdir()
                     if p == base or re.fullmatch(re.escape(base.name) + r"\.extra[0-9]*", p.name))
    now = time.time()
    for path in paths:
        state = PoolState(path, client, project)
        if (state.keys or state.retiring or outstanding(client, state.pending_releases)
                or any(t > now for t in state.holds.values())
                or any(lease["until"] > now for lease in state.workflow_leases.values())
                or (state.deployment or {}).get("handoff", {}).get("until", 0) > now):
            raise ValueError(f"drain the {previous} gateway and finish pending releases, leases and holds before switching")


class WorkflowDemand:
    """Renewable demand shared by the compatible backends of one alias."""

    def __init__(self, state, model, clock):
        self.state = state
        self.model = model
        self.clock = clock
        self.loading = None

    def lease(self, key):
        lease = self.state.workflow_leases.get(key)
        if lease and lease["model"] == self.model and lease["until"] > self.clock():
            return lease
        return None

    def users(self, *, excluding=None):
        now = self.clock()
        return (lease for key, lease in self.state.workflow_leases.items()
                if key != excluding and lease["model"] == self.model and lease["used"] and lease["until"] > now)

    def active(self):
        return any(self.users())

    def keeps(self, pool, child, *, excluding=None):
        return any(lease.get("child") == child or ("child" not in lease and child in pool.state.workflow_only)
                   for lease in self.users(excluding=excluding))

    def update(self, key, lease):
        leases = self.state.workflow_leases.copy()
        if lease is None:
            leases.pop(key, None)
        else:
            leases[key] = lease
        self.state.save(workflow_leases=leases)

    def expire(self):
        now = self.clock()
        leases = {key: lease for key, lease in self.state.workflow_leases.items() if lease["until"] > now}
        if len(leases) != len(self.state.workflow_leases):
            self.state.save(workflow_leases=leases)

    def child(self, key):
        return (self.lease(key) or {}).get("child")

    def bind(self, key, child):
        lease = self.lease(key)
        if lease and child and lease.get("child") != child:
            self.update(key, dict(lease, child=child))

    def move(self, old, new, *, joining=()):
        leases = self.state.workflow_leases
        moved = {key: dict(lease, child=new) for key, lease in leases.items()
                 if (key in joining or old is not None and lease.get("child") == old)
                 and lease["model"] == self.model and lease["used"] and lease["until"] > self.clock()}
        if moved:
            self.state.save(workflow_leases={**leases, **moved})


def expired_workflow():
    return error(409, "open a new workflow scope before retrying", code="workflow_expired")


def workflow_control(request, pool):
    return control_workflow(request, pool.workflows, pool.wake, pool.closing)


def control_workflow(request, demand, wake, closing):
    key = request.match_info.get("workflow")
    if request.method == "DELETE":
        lease = demand.state.workflow_leases.get(key)
        if lease and lease["model"] == demand.model:
            demand.update(key, None)
            wake.set()
        return web.Response(status=204)
    if closing:
        return unavailable()
    if request.method == "POST":
        key = secrets.token_hex(16)
        lease = dict(model=demand.model, used=False)
    else:
        lease = demand.lease(key)
        if not lease:
            return expired_workflow()
    demand.update(key, dict(lease, until=demand.clock() + WORKFLOW_LEASE_SECONDS))
    return web.json_response(dict(id=key, expires_in=WORKFLOW_LEASE_SECONDS))


def workflow_routes(app, handler):
    app.router.add_post("/v1/workflows", handler)
    path = "/v1/workflows/{workflow:[0-9a-f]{32}}"
    app.router.add_put(path, handler)
    app.router.add_delete(path, handler)


async def admit(client, job, replicas, deadline):
    """A released probe may still be in the worker's last memory sample."""
    delay = 0.25
    while True:
        if deadline and asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError("model admission timed out")
        try:
            return await asyncio.to_thread(client.submit, job, replicas=replicas)
        except ModelNotLoadedError as exc:
            if ("awaiting a memory reading after release" not in exc.reason
                    or asyncio.get_running_loop().time() + delay >= deadline):
                raise
            await asyncio.sleep(delay)
            delay = min(2, delay * 2)


def public_model(payload, engine, alias):
    """Change only the top-level engine identity, never generated content."""
    obj = json.loads(payload)
    if isinstance(obj, dict) and obj.get("model") == engine:
        obj["model"] = alias
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
    return payload


def public_events(buffer, engine, alias):
    """Relay chunks can split an SSE event anywhere, even inside a UTF-8 code point."""
    while (end := buffer.find(b"\n")) >= 0:
        line = bytes(buffer[:end + 1])
        del buffer[:end + 1]
        if line.startswith(b"data:"):
            data = line[5:].strip()
            if data and data != b"[DONE]":
                line = b"data: " + public_model(data, engine, alias) + b"\n"
        yield line


REASONING_BUDGETS = ("reasoning_budget_tokens", "thinking_budget_tokens")
EVENT_END = re.compile(rb"\r?\n\r?\n")


class InvalidEngineResponse(ValueError):
    pass


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise InvalidEngineResponse()
    return fields


class QualifiedEvents:
    def __init__(self, model):
        self.model = model
        self.buffer = bytearray()
        self.identified = False
        self.generated = False
        self.done = False
        self.stopped = False
        self.tokens = None

    def observe(self, payload):
        try:
            value = json.loads(payload.decode("utf-8"), object_pairs_hook=unique_fields)
        except (ValueError, RecursionError):
            raise InvalidEngineResponse() from None
        if (not isinstance(value, dict) or "error" in value
                or ((not self.identified or "model" in value) and value.get("model") != self.model)):
            raise InvalidEngineResponse()
        self.identified = True
        # Streaming engines can send usage separately after the final choice.
        choices = value.get("choices")
        if isinstance(choices, list) and len(choices) == 1 and isinstance(choices[0], dict):
            self.stopped = choices[0].get("finish_reason") in ("stop", "tool_calls")
            delta = choices[0].get("delta")
            if isinstance(delta, dict):
                self.generated |= any(delta.get(k) for k in ("content", "reasoning_content", "tool_calls"))
        usage = value.get("usage")
        if isinstance(usage, dict):
            self.tokens = usage.get("completion_tokens")

    def feed(self, chunk):
        self.buffer.extend(chunk)
        while end := EVENT_END.search(self.buffer):
            event = bytes(self.buffer[:end.start()])
            del self.buffer[:end.end()]
            lines = event.split(b"\n")
            data = []
            for line in lines:
                line = line.removesuffix(b"\r")
                if line.startswith(b"data:"):
                    data.append(line[5:].removeprefix(b" "))
                elif line and not line.startswith(b":"):
                    raise InvalidEngineResponse()
            if not data:
                continue
            if self.done:
                raise InvalidEngineResponse()
            payload = b"\n".join(data).strip()
            if payload == b"[DONE]":
                if not self.identified:
                    raise InvalidEngineResponse()
                self.done = True
                continue
            self.observe(payload)
            yield b"\n".join(b"data: " + line for line in data) + b"\n\n"

    def finish(self):
        if self.buffer or not self.done:
            raise InvalidEngineResponse()
        return b"data: [DONE]\n\n"


class Replica:
    """One outbound connection multiplexes all the engine's batched requests."""

    def __init__(self, ws, attempt, engine_model=None):
        self.engine_model = engine_model
        self.ws = ws
        self.attempt = attempt
        self.incarnation = secrets.token_hex(16)
        self.ids = itertools.count()
        self.clients = {}
        self.streams = 0
        self.idle = asyncio.Event()
        self.idle.set()
        self.pending = {}
        self.cancelling = {}
        self.drain_started = asyncio.Event()
        self.load = None  # the relay's admitted and queued turns, when it sizes them
        self.load_changed = lambda: None

    def waiting(self, slots):
        return self.load["waiting"] if self.load else max(0, self.active - slots)

    def deliver(self, key, frame):
        queue = self.pending.get(key)
        if queue is None:
            return
        if queue.full():
            # One stalled reader must not block the other streams.
            while not queue.empty():
                queue.get_nowait()
            frame = {"error": True}
            self.pending.pop(key)
        queue.put_nowait(frame)

    async def receive(self):
        try:
            async for message in self.ws:
                if message.type == WSMsgType.BINARY:
                    key = int.from_bytes(message.data[:8], "big")
                    data = message.data[8:]
                elif message.type == WSMsgType.TEXT:
                    data = message.json()
                    if data.get("drain"):
                        self.drain_started.set()
                        for key in list(self.pending):
                            self.deliver(key, data)
                        continue
                    if "load" in data:
                        self.load = data["load"]
                        self.load_changed()
                        continue
                    key = data["id"]
                    if data.get("cancelled"):
                        if confirmed := self.cancelling.pop(key, None):
                            confirmed.set()
                        continue
                else:
                    break
                self.deliver(key, data)
        finally:
            self.drain_started.set()
            for confirmed in self.cancelling.values():
                confirmed.set()
            for key in list(self.pending):
                self.deliver(key, {"error": True})

    async def cancel_turn(self, key, qualified):
        if not qualified:
            await self.ws.send_json({"id": key, "cancel": True})
            return
        confirmed = self.cancelling[key] = asyncio.Event()
        try:
            async with timeout(REQUEST_SECONDS):
                await self.ws.send_json({"id": key, "cancel": True})
                await confirmed.wait()
        finally:
            # A failed send or a lost acknowledgement leaves occupancy
            # uncertain. Let sibling turns finish before reconnecting.
            if self.cancelling.pop(key, None):
                self.drain_started.set()

    async def answer(self, request, body, *, context=None, budget=None, response_headers=None):
        alias = body.get("model")
        qualified = context is not None
        if qualified and not self.available:
            raise ConnectionError("engine lost")
        translate = not qualified and self.engine_model and alias and alias != self.engine_model
        self.idle.clear()
        task = asyncio.current_task()
        self.clients[task] = request.transport
        self.load_changed()
        is_stream = body.get("stream") is True
        self.streams += int(is_stream)
        key = next(self.ids)
        queue = self.pending[key] = asyncio.Queue(maxsize=256)
        stream = None
        status = None
        streaming = False
        finished = False
        limit = None
        try:
            relay_request = {"id": key, "body": body}
            if qualified:
                deadline = TurnDeadline(budget)
                relay_request.update(context=context, budget=budget)
            else:
                # Legacy engines ignore explicit reasoning budgets.
                relay_request["body"] = {name: value for name, value in body.items() if name not in REASONING_BUDGETS}
                if translate:
                    relay_request["body"]["model"] = self.engine_model
            async with timeout(deadline.remaining() if qualified else None):
                await self.ws.send_json(relay_request)
            chunks = bytearray()
            events = QualifiedEvents(alias) if qualified else None
            while True:
                async with timeout(deadline.remaining() if qualified else REQUEST_SECONDS):
                    frame = await queue.get()
                if isinstance(frame, bytes):
                    if qualified and streaming:
                        for event in events.feed(frame):
                            if limit is not None and events.generated:
                                deadline.allow_output(limit, streaming=True)
                                limit = None
                            async with timeout(deadline.remaining()):
                                if stream is None:
                                    stream = web.StreamResponse(status=status, headers={
                                        **(response_headers or {}), "Content-Type": "text/event-stream"})
                                    await stream.prepare(request)
                                await stream.write(event)
                        continue
                    if streaming and stream is None:
                        stream = web.StreamResponse(status=status, headers={"Content-Type": "text/event-stream"})
                        await stream.prepare(request)
                    if stream is None:
                        chunks.extend(frame)
                    elif translate:
                        chunks.extend(frame)
                        for line in public_events(chunks, self.engine_model, alias):
                            await stream.write(line)
                    else:
                        await stream.write(frame)
                elif frame.get("drain"):
                    # The relay keeps every admitted turn through completion.
                    continue
                elif frame.get("error"):
                    raise ConnectionError("engine lost")
                elif qualified and "limit" in frame:
                    if (status is not None or limit is not None or type(frame["limit"]) is not int
                            or not 0 < frame["limit"] < context):
                        raise InvalidEngineResponse()
                    limit = frame["limit"]
                    if not is_stream:
                        deadline.allow_output(limit)
                elif qualified and "refusal" in frame:
                    if stream is not None:
                        raise ConnectionError("engine rejected the request")
                    refusal = frame["refusal"]
                    if not isinstance(refusal, str) or refusal not in TURN_REFUSALS:
                        raise ConnectionError("unknown engine refusal")
                    code, message = TURN_REFUSALS[refusal]
                    finished = True
                    details = {"max_context": context} if code == "context_overflow" else {}
                    return error(422, message, code=code, **details)
                elif frame.get("done"):
                    if status is None:
                        raise ConnectionError("missing response headers")
                    finished = True
                    if stream is not None:
                        async with timeout(deadline.remaining() if qualified else None):
                            if qualified:
                                await stream.write(events.finish())
                            elif translate and chunks:
                                for line in public_events(chunks + b"\n", self.engine_model, alias):
                                    await stream.write(line)
                            await stream.write_eof()
                    elif qualified:
                        if streaming:
                            raise InvalidEngineResponse()
                        events.observe(chunks)
                    elif translate and status == 200:
                        chunks = public_model(chunks, self.engine_model, alias)
                    if stream is None:
                        stream = web.Response(body=bytes(chunks), status=status, content_type="application/json",
                                              headers=response_headers)
                    if qualified and events.stopped and type(events.tokens) is int and 0 < events.tokens < context:
                        stream[COMPLETION_TOKENS] = events.tokens
                    return stream
                else:
                    status = frame["status"]
                    streaming = frame["stream"]
                    if qualified and status != 200:
                        raise ConnectionError("engine rejected the request")
                    if qualified and (limit is None or streaming is not is_stream):
                        raise InvalidEngineResponse()
                    if streaming and not is_stream:
                        is_stream = True
                        self.streams += 1
        except InvalidEngineResponse:
            # Stop admitting turns before closing the multiplexed connection.
            self.drain_started.set()
            if stream is not None and request.transport:
                request.transport.abort()
            with contextlib.suppress(asyncio.TimeoutError):
                async with timeout(deadline.grace):
                    await self.ws.close(code=MODEL_MISMATCH_CLOSE)
            if stream is None:
                raise ConnectionError("qualified engine response contract failed") from None
            return stream
        except (ConnectionError, asyncio.TimeoutError) as exc:
            if qualified and not finished and isinstance(exc, asyncio.TimeoutError):
                # The caller's clock has expired. Fence the uncertain engine
                # immediately and let its relay finish any sibling requests.
                self.drain_started.set()
                finished = True
                if not self.ws.closed:
                    with contextlib.suppress(ConnectionError, asyncio.TimeoutError):
                        async with timeout(deadline.grace):
                            await self.ws.send_json({"id": key, "cancel": True, "expired": True})
            if stream is None:
                raise
            # A visible stream cannot switch generations. Signal truncation.
            if request.transport:
                request.transport.abort()
            return stream
        finally:
            try:
                self.pending.pop(key, None)
                if not finished and not self.ws.closed:
                    with contextlib.suppress(ConnectionError, asyncio.TimeoutError):
                        await self.cancel_turn(key, qualified)
            finally:
                del self.clients[task]
                self.streams -= int(is_stream)
                self.load_changed()
                if not self.active:
                    self.idle.set()
                    if qualified and self.draining and not self.ws.closed:
                        with contextlib.suppress(asyncio.TimeoutError):
                            async with timeout(deadline.grace):
                                await self.ws.close()

    @property
    def active(self):
        return len(self.clients)

    @property
    def draining(self):
        return self.drain_started.is_set()

    @property
    def available(self):
        return not self.draining and not self.ws.closed


class Gateway:
    def __init__(self, client, job, model, token, state, slots, startup=600, *, idle=DEFAULT_IDLE_SECONDS, clock=time.time):
        self.client = client
        self.job = job
        self.model = model
        self.engine_model = None
        self.tuner = None
        self.token = token
        self.state = state
        self.slots = slots
        self.configured_slots = slots
        self.replacement = None
        self.replacement_task = None
        self.startup = startup
        self.clock = clock
        self.idle = idle
        for children in state.keys.values():
            for child in children:
                state.activity.setdefault(child, clock())
        self.admission = asyncio.Lock()
        self.workflows = WorkflowDemand(state, model, clock)
        self.wake = asyncio.Event()
        self.loading = {}
        self.failures, self.failed_at = 0, None  # loads that ended before serving, since one last served
        self.submitted = asyncio.Event()
        self.submitted.set()
        self.sets = {key: list(children) for key, children in state.keys.items()}
        self.releasing = set()
        self.closing = False
        self.published = {job for children in self.sets.values() for job in children}
        if state.chatting:
            # A lost completion time should cost at most one idle window.
            # Consume the marker so another restart cannot extend it.
            recovered = state.chatting.keys() & self.published
            state.chatting.clear()
            state.record_idle(recovered, clock())
        self.connected = {}
        self.changed = asyncio.Event()
        self.capacity = Capacity([self])

    def app(self):
        app = web.Application(client_max_size=8 << 20, middlewares=[handle_errors])
        app.router.add_get("/v1/models", self.models)
        app.router.add_get("/v1/deployments", self.status)
        app.router.add_get("/status", self.status)
        app.router.add_post("/v1/drain", self.drain)
        app.cleanup_ctx.append(self.maintenance)
        app.router.add_post("/v1/chat/completions", self.chat)
        workflow_routes(app, self.workflow)
        app.router.add_get("/replica/{job}/{attempt:[0-9]+}", self.connect)
        app.on_startup.append(self.start_replacement)
        app.on_shutdown.append(self.shutdown)
        return app

    async def status(self, request):
        authorize(request, self.token)
        await reconcile_status([self], self.admission)
        row = residency([self], request.query.get("resident_only") == "1")
        return web.json_response({"data": [row]})

    async def drain(self, request):
        body = await self.read(request)
        return await drain_engines(self.admission, lambda: [self], body)

    async def maintenance(self, app):
        async with (maintain(self.admission, lambda: [self], self.wake),
                    growing(self.admission, lambda: [self.capacity], self.capacity.crowded)):
            yield

    async def workflow(self, request):
        await self.read(request)
        return workflow_control(request, self)

    async def models(self, request):
        authorize(request, self.token)
        return web.json_response({"object": "list", "data": [
            {"id": self.model, "object": "model", "owned_by": "mycelium"}]})

    async def read(self, request):
        authorize(request, self.token)
        try:
            body = await request.json()
        except ValueError:
            raise web.HTTPBadRequest(text="invalid JSON")
        if not isinstance(body, dict) or body.get("model") != self.model:
            raise web.HTTPBadRequest(text="unknown model")
        return body

    def notify_change(self):
        self.changed.set()
        self.capacity.note_load()

    async def connect(self, request, *, verify=None):
        authorize(request, self.state.relay_key)
        job = request.match_info["job"]
        attempt = int(request.match_info["attempt"])
        # The worker can be ready before a lost submit reply is replayed.
        if not any(job in children for children in self.sets.values()):
            await self.submitted.wait()
        if not any(job in children for children in self.sets.values()):
            raise web.HTTPForbidden()
        current = await asyncio.to_thread(self.client.get, job)
        if current["state"] != "running" or current["attempt"] != attempt:
            raise web.HTTPConflict()
        if self.engine_model:
            spec = current["spec"]
            if (current["id"] != job or spec["class"] != "interactive"
                    or spec["name"] != self.job["name"] or not current.get("machine")):
                raise web.HTTPConflict()
        confirm = await verify(job, attempt, current) if verify else None
        protocols = (QUALIFIED_TURN_PROTOCOL,) if verify else ()
        ws = web.WebSocketResponse(heartbeat=15, protocols=protocols)
        if verify and ws.can_prepare(request).protocol != QUALIFIED_TURN_PROTOCOL:
            # An already staged relay must prove it will enforce the budget
            # before this gateway can send it a qualified turn.
            raise web.HTTPGone()
        await ws.prepare(request)
        if not any(job in children for children in self.sets.values()):
            await ws.close()
            return ws
        if confirm:
            try:
                confirm()
            except Refusal:
                await ws.close()
                return ws
        previous = self.connected.get(job)
        if previous and (previous.attempt > attempt or previous.active):
            await ws.close()
            return ws
        if self.closing or job in self.draining_children():
            await ws.close()
            return ws
        started = self.loading.pop(job, None)
        if started is not None:
            seconds = time.monotonic() - started
            if granted := current.get("assigned_at"):
                # Time spent waiting for a card says nothing about the load.
                granted = dt.datetime.fromisoformat(re.sub(r"\.\d+", "", granted).replace("Z", "+00:00")).timestamp()
                seconds = min(seconds, max(0, self.clock() - granted))
            self.state.reload_ms[job] = self.state.cold_ms = max(1, round(1000 * seconds))
            self.state.activity[job] = self.clock()
            self.failures = 0
            self.state.save()
        replica = self.connected[job] = Replica(ws, attempt, self.engine_model)
        replica.load_changed = self.capacity.note_load
        self.notify_change()
        try:
            if previous:
                await previous.ws.close()
            await replica.receive()
        finally:
            if self.connected.get(job) is replica:
                del self.connected[job]
                self.notify_change()
        return ws

    async def ready(self):
        while self.replacement == "starting" or len(self.live()) < self.requested:
            self.changed.clear()
            await self.changed.wait()

    def live(self):
        return {job: replica for job, replica in self.connected.items()
                if replica.available and job not in self.state.retiring}

    @property
    def requested(self):
        if self.replacement == "starting":
            return len(self.published)
        return sum(len(children) for children in self.sets.values())

    def draining_children(self):
        return self.state.retiring.union(*(self.sets.get(key, ()) for key in self.releasing))

    async def stop(self, key):
        self.releasing.add(key)
        # Retain the child IDs for status and reconnect fencing until the
        # queue acknowledges cancellation, including across a lost reply.
        children = self.sets.get(key, ())
        self.published.difference_update(children)
        try:
            ack = await asyncio.to_thread(self.client.cancel_submission, self.job["project"], key)
            self.state.forget(key, children=children, pending=pending_release(ack))
            for child in children:
                self.loading.pop(child, None)
            self.sets.pop(key, None)
            self.releasing.remove(key)
        except (OSError, RuntimeError):
            raise web.HTTPServiceUnavailable(text="engine release pending, retry later") from None
        finally:
            for job in children:
                replica = self.connected.pop(job, None)
                if replica:
                    await replica.ws.close()
            self.notify_change()

    async def release(self):
        await self.cancel_replacement()
        if self.replacement:
            self.replacement = None
            self.slots = self.state.slots = self.configured_slots
            self.state.recipe = recipe(self.job, self.engine_model or self.model, self.slots)
            self.state.high_water = {}
        # Record the whole release before issuing its first queue operation.
        keys = self.sets.keys() | self.releasing
        if not keys and not self.state.persistent:
            return
        await self.drain_children(self.published | self.state.retiring)
        self.releasing.update(keys)
        self.state.activity.clear()
        self.state.workflow_only.clear()
        self.state.retiring.clear()
        self.state.persistent = False
        self.state.keys = dict.fromkeys(keys)
        self.state.save()
        await self.stop_sets(keys)

    async def stop_sets(self, keys):
        results = await asyncio.gather(*(self.stop(key) for key in keys), return_exceptions=True)
        for result in results:
            if isinstance(result, BaseException):
                raise result

    async def shutdown(self, app):
        self.closing = True
        async with self.admission:
            # Close admission without journaling a withdrawal. Persistent
            # children reconnect to the next gateway after the last turn.
            replicas = list(self.connected.values())
            for replica in replicas:
                replica.drain_started.set()
            try:
                async with timeout(REQUEST_SECONDS):
                    await wait_idle(replicas)
            except asyncio.TimeoutError:
                # A blocked HTTP write can outlive generation even after the
                # relay sent its final frame. Drop only the remaining turns.
                for replica in replicas:
                    for task, transport in replica.clients.items():
                        if transport is not None:
                            transport.abort()
                        task.cancel()
            await self.cancel_replacement()
            if self.state.persistent or self.replacement:
                await asyncio.gather(*(replica.ws.close() for replica in replicas))
            else:
                await self.release()

    async def remove_finished(self):
        # A disconnected running attempt can reconnect and a preempted piece
        # can restart. Replace only pieces the queue confirms have finished.
        missing = list(self.published - self.live().keys())
        if not missing:
            return
        jobs = await asyncio.gather(*(asyncio.to_thread(current_job, self.client, job) for job in missing))
        finished = {key for key, job in zip(missing, jobs)
                    if job is None or (job["id"] == key and job["state"] in TERMINAL)} - self.live().keys()
        if not finished:
            return
        pending = {key for key, job in zip(missing, jobs) if key in finished and not released(key, job)}
        self.state.forget(children=finished, pending=pending)
        self.published.difference_update(finished)
        states = {key: job and job["state"] for key, job in zip(missing, jobs)}
        for child in finished:
            if self.loading.pop(child, None) is not None and states[child] == "failed":
                self.note_failure()
        for key, children in list(self.sets.items()):
            if key in self.releasing or not finished.intersection(children):
                continue
            if key in self.state.keys:
                self.sets[key] = list(self.state.keys[key])
            else:
                del self.sets[key]

    def note_failure(self):
        self.failures, self.failed_at = self.failures + 1, self.capacity.clock()

    def submit_intent(self, spec, count, queue):
        self.state.save(keys={**self.state.keys, spec["submission_key"]: None})

    def accepted_children(self, key, parent):
        return parent["fan_out"]["children"]

    async def submit_set(self, job, count, *, queue=False, spare=False, deadline=None):
        key = "serve-" + secrets.token_hex(16)
        if self.tuner:
            job = await asyncio.to_thread(self.tuner.configure, self.job, job)
        spec = dict(job, submission_key=key, replica_drain_seconds=REQUEST_SECONDS)
        if spare:
            spec["replica_spare"] = True
        self.submit_intent(spec, count, queue)
        self.submitted.clear()
        started = time.monotonic()
        try:
            if queue:
                parent = await asyncio.to_thread(self.client.submit, spec, replicas=count, queue_replicas=True)
            else:
                parent = await admit(self.client, spec, count, deadline or 0)
            self.sets[key] = self.accepted_children(key, parent)
            self.loading.update(dict.fromkeys(self.sets[key], started))
            return key
        except APIError as exc:
            if exc.status >= 500:
                await self.stop(key)
            else:
                # A rejected submit can still leave its intent on disk. If
                # the write fails, maintenance retries it just like recovery.
                self.releasing.add(key)
                self.state.forget(key)
                self.releasing.remove(key)
            raise
        except (asyncio.CancelledError, OSError, RuntimeError):
            # Key cancellation fences the submit even if its thread is still running.
            await self.stop(key)
            raise
        finally:
            self.submitted.set()

    async def reserve(self, count, job, *, chat=True, queue=True, spare=False):
        # Fan-out children have independent custody. Keep ready children in
        # place and remove each surplus child only after its cancellation ACK.
        delta = count - self.requested
        if delta < 0:
            live = self.live()
            members = sorted((child for children in self.sets.values() for child in children),
                             key=lambda child: child in live)
            for child in members[:self.requested - count]:
                await self.retire(child)
        if delta <= 0:
            self.state.save(persistent=True)
            return
        key = await self.submit_set(job, delta, queue=queue, spare=spare)
        try:
            self.publish(key, chat=chat, spare=spare)
        except (OSError, RuntimeError):
            await self.stop(key)
            raise

    async def restore_sets(self):
        # Other backends share the primary journal's demand, attached by
        # Deployments after all pools are restored.
        await self.expire(restoring=True)
        current = recipe(self.job, self.engine_model or self.model, self.slots)
        if current != self.state.recipe and self.requested:
            self.slots = self.state.slots or self.slots
            self.replacement = "starting"
            return
        if current != self.state.recipe:
            self.state.high_water = {}
        self.state.recipe = current
        self.state.slots = self.slots

    async def start_replacement(self, app):
        # restore() runs before the HTTPS listener exists. Relays must be
        # able to reconnect to the old set while its successor starts.
        if self.replacement == "starting":
            if self.published <= self.state.workflow_only and not self.workflows.active():
                self.replacement = "failed"
                self.wake.set()
                return
            if self.reload_held():
                self.replacement = "failed"
                return
            self.replacement_task = asyncio.create_task(self.replace_engine())

    async def cancel_replacement(self):
        if self.replacement_task:
            self.replacement_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self.replacement_task
            self.replacement_task = None

    async def replace_engine(self):
        old = list(self.sets)
        key = None
        try:
            key = await self.submit_set(self.job, 1, queue=True)
            children = set(self.sets[key])
            async with timeout(self.startup):
                while not children <= self.live().keys():
                    self.changed.clear()
                    await self.changed.wait()
            # Until this atomic save, crash recovery cancels only the
            # candidate. Afterwards the ready children own the service.
            updated = dict.fromkeys(old)
            updated[key] = self.sets[key]
            workflow_only = children if self.published <= self.state.workflow_only else set()
            self.state.save(keys=updated, recipe=recipe(self.job, self.engine_model or self.model, self.configured_slots),
                            slots=self.configured_slots, high_water={}, activity=dict.fromkeys(children, self.clock()),
                            workflow_only=workflow_only)
            self.slots = self.configured_slots
            self.published = children
            try:
                await wait_idle([r for job, r in self.connected.items() if job not in children])
                await self.stop_sets(old)
            finally:
                self.replacement = None
        except (OSError, RuntimeError, web.HTTPServiceUnavailable, asyncio.TimeoutError):
            # Unconfirmed releases stay in the journal for recovery.
            pass
        finally:
            if self.replacement == "starting":
                self.replacement = "failed"
                if key is not None:
                    with contextlib.suppress(web.HTTPServiceUnavailable):
                        await self.stop(key)
            self.notify_change()
            self.wake.set()

    def publish(self, key, *, chat=True, spare=False):
        children = list(self.sets[key])
        self.state.save(keys={**self.state.keys, key: children}, persistent=True,
                        activity={**self.state.activity, **dict.fromkeys(children, self.clock())},
                        workflow_only=self.state.workflow_only.union(() if chat else children),
                        spare=self.state.spare.union(children if spare else ()))
        self.published.update(children)
        if not chat:
            self.wake.set()

    def keep_warm(self, children, **changes):
        # Only a durable transition can turn workflow demand into chat.
        self.state.save(workflow_only=self.state.workflow_only - children,
                        activity={**self.state.activity, **dict.fromkeys(children, self.clock())}, **changes)

    def begin_chat(self, child):
        if child in self.state.chatting:
            self.state.chatting[child] += 1
        else:
            self.keep_warm({child}, chatting={**self.state.chatting, child: 1})

    def end_chat(self, child):
        if child not in self.state.chatting:
            return
        self.state.chatting[child] -= 1
        if self.state.chatting[child]:
            return
        del self.state.chatting[child]
        if child in self.published:
            self.state.record_idle((child,), self.clock())
        elif child in self.state.retiring:
            self.wake.set()

    async def chat(self, request):
        body = await self.read(request)
        return await serve(request, body, [self], self.admission, self.capacity.reserve)

    def reload_held(self):
        """An idle engine just gave its room to a waiting job."""
        now = self.clock()
        return any(until > now for until in self.state.holds.values())

    def hold_for_queue(self, advice, until):
        self.state.holds["queue-" + advice["head"]] = until

    def fence(self, children):
        # Admission and counters are owned by one event loop. Fence the
        # entire selection synchronously before waiting for any one turn.
        self.state.retiring.update(children)
        self.published.difference_update(children)
        replicas = [self.connected[job] for job in children if job in self.connected]
        for replica in replicas:
            replica.drain_started.set()
        self.state.save()
        return replicas

    async def drain_children(self, children):
        await wait_idle(self.fence(children))

    async def retire(self, child):
        await self.drain_children([child])
        pending = await asyncio.to_thread(cancel_child, self.client, child)
        await self.forget_child(child, pending=pending)

    async def withdraw(self, child):
        # Do not journal a retirement before this conditional decision.
        # Recovery would otherwise cancel even if a concurrent grant won.
        if child not in self.published or child in self.connected:
            return False
        try:
            receipt = await asyncio.to_thread(self.client.withdraw_replica, child)
        except APIError as exc:
            if exc.code == "replica_not_queued" or exc.status in (404, 405):
                return False
            raise
        if (receipt.get("job_id") != child or receipt.get("state") != "cancelled"
                or receipt.get("will_not_run") is not True or receipt.get("release") != "not_applicable"):
            raise RuntimeError("unconfirmed replica withdrawal")
        await self.forget_child(child)
        return True

    async def forget_child(self, child, *, pending=()):
        self.state.forget(children=[child], pending=pending)
        self.published.discard(child)
        self.loading.pop(child, None)
        self.sets = {key: list(ids) for key, ids in self.state.keys.items() if ids}
        replica = self.connected.pop(child, None)
        if replica:
            await replica.ws.close()
        self.notify_change()

    async def expire(self, *, restoring=False):
        if self.replacement == "starting":
            if not restoring:
                await self.expire_idle()
            return
        now = self.clock()
        holds = {key: until for key, until in self.state.holds.items() if until > now}
        if len(holds) != len(self.state.holds):
            self.state.save(holds=holds)
        for key in list(self.releasing):
            await self.stop(key)
        for child in list(self.state.retiring):
            replica = self.connected.get(child)
            # Leave a draining turn for a later pass. This holds the lock.
            if not replica or not replica.active:
                await self.retire(child)
        checking = self.state.pending_releases
        if checking:
            settled = checking - await asyncio.to_thread(outstanding, self.client, checking)
            if settled:
                self.state.save(pending_releases=self.state.pending_releases - settled)
        await self.remove_finished()
        if not restoring:
            if self.state.workflow_leases:
                self.workflows.expire()
            await self.expire_idle()
            if self.state.activity_pending:
                self.state.save()

    async def expire_idle(self):
        if self.replacement == "starting":
            if self.published - self.state.workflow_only or self.workflows.active():
                return
            await self.cancel_replacement()
            if self.replacement == "starting":
                self.replacement = "failed"
        for child in list(self.published):
            replica = self.connected.get(child)
            if self.workflows.keeps(self, child) or (replica and (replica.active or replica.pending or replica.draining)):
                continue
            if child in self.state.workflow_only or self.clock() - self.state.activity[child] >= self.idle:
                await self.retire(child)
        if not self.requested and self.replacement == "failed":
            await self.release()


class Capacity:
    """Load one model's engines on whichever of its backends has room."""

    def __init__(self, pools, *, clock=time.monotonic):
        self.pools = pools
        self.clock = clock
        self.crowded = asyncio.Event()  # wakes growing()
        self.full_since = None
        self.full_until = -math.inf
        self.waited = 0
        for pool in pools:
            pool.capacity = self

    async def measured_job(self, pool):
        return pool.job

    async def candidates(self):
        """Backends with their jobs, the one that should serve soonest first."""
        rows = []
        for pool in self.pools:
            if pool.replacement or pool.closing:
                continue
            try:
                rows.append((pool, await self.measured_job(pool)))
            except Refusal as exc:
                if exc.status != 409:
                    raise
        return sorted(rows, key=lambda row: (self.failing(row[0]), self.load_seconds(row[0]), -row[0].slots))

    def failing(self, pool):
        """Seconds a recipe still waits after its load failed, doubling each time."""
        if not pool.failures:
            return 0
        return max(0, pool.failed_at + self.load_seconds(pool) * 2 ** (pool.failures - 1) - self.clock())

    async def reserve(self, *, waiting=(), chat=True):
        """Load an engine for a request that none can serve."""
        if waiting:
            await self.move_waiting(waiting)
            return
        rows = await self.candidates()
        if not rows:
            raise Refusal(503, "not_ready", "waiting for an engine measurement")
        # A backend that just gave its room to a waiting job may still load
        # where no waiting job needs the card.
        held = [row for row in rows if row[0].reload_held()]
        ranked = [row for row in rows if not row[0].reload_held()]
        state, choice = WAITING, ranked[0] if ranked else None
        if len(rows) > 1 and ranked:
            state, choice = await self.soonest(ranked)
        if held and state > SOON:
            state, extra = await self.soonest(held, spare=True)
            if state <= SOON:
                await self.load(extra, chat=chat, spare=True)
                return
        if choice:
            await self.load(choice, chat=chat)

    async def load(self, row, **options):
        pool, job = row
        before = set(pool.published)
        await pool.reserve(pool.requested + 1, job, **options)
        child, = pool.published - before
        return child

    async def soonest(self, rows, *, spare=False, replaces=None):
        """Only the planner knows what each card is running and promised to."""
        jobs = [dict(job, replica_spare=True) if spare else job for _, job in rows]
        reply = await asyncio.to_thread(rows[0][0].client.preview_replicas, jobs, queue_replicas=True, replaces=replaces)

        def order(item):
            (pool, _), (quote,) = item
            state, wait = progress(quote["reason"]["code"], quote["ready"]), quote["wait_us"]
            return (state == NOWHERE, self.failing(pool), state, *((wait is None, wait or 0) if state == WAITING else ()))

        row, (quote,) = min(zip(rows, reply["sets"], strict=True), key=order)
        return progress(quote["reason"]["code"], quote["ready"]), row

    async def loads(self):
        """Each engine that isn't connected, its job, and how close it is to serving."""
        waiting = [(pool, child) for pool in self.pools for child in pool.published - pool.connected.keys()]
        jobs = await asyncio.gather(*(asyncio.to_thread(pool.client.get, child) for pool, child in waiting))
        silent = set()
        if any(job["state"] != "queued" and job.get("machine") for job in jobs):
            status = await asyncio.to_thread(self.pools[0].client.status, sections="machines")
            silent = {machine["id"] for machine in status["machines"] if machine.get("silent")}
        rows = []
        for (pool, child), job in zip(waiting, jobs):
            if job["state"] == "queued":
                state = progress((job.get("hold") or {}).get("code"))
            else:
                # A machine that stopped answering may never come back.
                state = WAITING if job.get("machine") in silent else READY
            rows.append((pool, child, job, state))
        return rows

    async def drop(self, pool, child, job):
        """Give up a load. A grant wins over giving up one that never started."""
        if job["state"] == "queued" and not job.get("attempt"):
            return await pool.withdraw(child)
        if job["state"] == "queued" and (job.get("hold") or {}).get("code") == "launch_failure":
            pool.note_failure()
        await pool.retire(child)
        return True

    async def move_waiting(self, coming):
        """Another machine may have opened since these engines were requested."""
        if any(child in pool.connected for pool, child in coming):
            return
        rows = [row for row in await self.candidates() if not row[0].reload_held() and not self.failing(row[0])]
        loads = await self.loads()
        if not rows or not loads:
            return
        # An added engine waits behind all other work. The first one doesn't.
        loads = [(pool, child, job, NOWHERE + 1 if child in pool.state.spare and job["state"] == "queued" else state)
                 for pool, child, job, state in loads]
        current = min(state for *_, state in loads)
        if current <= SOON:
            return
        pool, child, job, _ = max(loads, key=lambda load: (load[3], load[2]["state"] == "queued"))
        queued = job["state"] == "queued"
        if queued and child not in pool.state.spare:
            rows = [row for row in rows if row[0] is not pool]  # its own job shows what this recipe waits for
        if not rows:
            return
        state, choice = await self.soonest(rows, replaces=child if queued else None)
        if state >= current:
            return
        chat = child not in pool.state.workflow_only
        if await self.drop(pool, child, job):
            pool.workflows.move(child, await self.load(choice, chat=chat))

    def note_load(self):
        """Add up the time turns wait while every ready engine is full."""
        ready = targets(self.pools)
        waiting = any(replica.waiting(pool.slots) for pool, _, replica in ready) and all(map(full, ready))
        now = self.clock()
        if waiting and self.full_since is None:
            if now - self.full_until >= min(map(self.load_seconds, self.pools)):
                self.waited = 0  # that burst is over
            self.full_since = now
            self.crowded.set()
        elif not waiting and self.full_since is not None:
            self.waited += now - self.full_since
            self.full_since, self.full_until = None, now
        if self.adding():
            self.crowded.set()

    def load_seconds(self, pool):
        known = [p.state.cold_ms for p in self.pools if p.state.cold_ms]
        return (pool.state.cold_ms or max(known, default=1000 * pool.startup)) / 1000

    def due(self):
        """Seconds until some backend's load costs no more than turns have waited."""
        if self.full_since is None:
            return math.inf
        return min(map(self.load_seconds, self.pools)) - self.waited - (self.clock() - self.full_since)

    def adding(self):
        """An added engine that hasn't connected may still lose its card."""
        return any(pool.state.spare & pool.published - pool.connected.keys() for pool in self.pools)

    async def grow(self):
        for pool in self.pools:
            await pool.remove_finished()
        loads = [load for load in await self.loads() if load[2]["state"] == "queued" or load[3] == READY]
        added = next((load for load in loads if load[2]["state"] == "queued" and load[1] in load[0].state.spare), None)
        if len(loads) > (added is not None):
            return  # an engine is on its way
        if added:
            await self.recheck(*added)
        elif self.due() <= 0:
            waited = self.waited + self.clock() - self.full_since
            rows = [row for row in await self.candidates()
                    if self.load_seconds(row[0]) <= waited and not self.failing(row[0])]
            if not rows:
                return
            state, choice = await self.soonest(rows, spare=True)
            if state <= SOON:
                await self.load(choice, spare=True)
                # The next engine, or a retry if this one fails, waits as long again.
                self.waited = 0
                if self.full_since is not None:
                    self.full_since = self.clock()

    async def recheck(self, pool, child, job, state):
        """Keep an added engine only while it is wanted and has the best opening."""
        if self.full_since is None and self.clock() - self.full_until >= self.load_seconds(pool):
            await self.drop(pool, child, job)
            return
        if state == READY:
            return
        best, choice = NOWHERE, None
        if rows := [row for row in await self.candidates() if row[0] is not pool and not self.failing(row[0])]:
            best, choice = await self.soonest(rows, spare=True, replaces=child)
        if best < state and best <= SOON:
            if await self.drop(pool, child, job):
                await self.load(choice, spare=True)
        elif state > SOON and await self.drop(pool, child, job):
            self.waited = self.load_seconds(pool)  # turns already waited for it


def progress(code, ready=False):
    if ready or code in (None, "starting"):
        return READY
    if code in OPENING:
        return SOON
    return NOWHERE if code in NO_ROUTE else WAITING


@contextlib.asynccontextmanager
async def growing(lock, groups, crowded):
    """Load another engine once turns have waited as long as loading one takes."""
    async def run():
        while True:
            await crowded.wait()
            crowded.clear()
            while waiting := [group for group in groups() if group.full_since is not None or group.adding()]:
                delay = GROWTH_SECONDS
                for group in waiting:
                    if 0 < (due := group.due()) and not group.adding():
                        delay = min(delay, due)
                        continue
                    try:
                        async with lock:
                            await group.grow()
                    except (Refusal, OSError, RuntimeError, web.HTTPServiceUnavailable):
                        pass  # the queue is busy or refused, so look again later
                    except Exception:
                        # One model's fault must not end growth for the others.
                        traceback.print_exc()
                await asyncio.sleep(delay)

    task = asyncio.create_task(run())
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def handoff(pools):
    # Snapshot each engine once, regardless of how many slots it serves.
    def idle():
        return {job: (pool, replica, pool.state.activity.get(job))
                for pool in pools if not (pool.replacement or pool.releasing or pool.closing)
                for job, replica in pool.live().items()
                if job in pool.published and job in pool.state.reload_ms
                and not pool.workflows.keeps(pool, job)
                and not (replica.active or replica.pending or replica.streams)
                and pool.clock() - pool.state.activity.get(job, 0)
                >= max(ACTIVE_SECONDS, pool.state.reload_ms[job] / 1000)}

    offered = idle()
    if not offered:
        return
    engines = [dict(id=job, attempt=r.attempt, reload_ms=p.state.reload_ms[job])
               for job, (p, r, _) in offered.items()]
    advice = await asyncio.to_thread(pools[0].client._call, "POST", "/api/idle-release", engines,
                                     timeout=5, retry=False)
    if not advice.get("engines"):
        return
    current = idle()
    selected = {}
    for ref in advice["engines"]:
        job = ref["id"]
        if job not in current or current[job] != offered.get(job):
            return
        pool, replica, _ = current[job]
        if replica.attempt != ref["attempt"] or pool.requested > len(pool.live()):
            return
        selected.setdefault(pool, []).append(job)
    # No await between the last identity/turn check and fencing the set.
    for pool, jobs in selected.items():
        pool.hold_for_queue(advice, pool.clock() + 120)
        pool.fence(jobs)
    for pool, jobs in selected.items():
        for job in jobs:
            await pool.retire(job)


def idle_delays(pools):
    for pool in pools:
        now = pool.clock()
        for child in pool.published - pool.state.workflow_only:
            yield pool.idle - (now - pool.state.activity[child])
    # Backends for one alias share demand, including across engine changes.
    for demand in {pool.workflows for pool in pools}:
        now = demand.clock()
        for lease in demand.users():
            yield lease["until"] - now


@contextlib.asynccontextmanager
async def maintain(lock, pools, wake, *, interval=None, refresh=None):
    async def run():
        loop = asyncio.get_running_loop()
        period = min(30, pools()[0].idle) if interval is None else interval
        next_check = next_idle = loop.time() + period
        while True:
            with contextlib.suppress(asyncio.TimeoutError):
                # On Python 3.10/3.11 wait_for can swallow shutdown when the
                # inner wait finishes concurrently. Keep the wait in this task.
                async with timeout(max(0, min(next_check, next_idle) - loop.time())):
                    await wake.wait()
            wake.clear()
            async with lock:
                periodic = loop.time() >= next_check
                current = pools()
                # A deadline can pass during a slow queue call. Take the next
                # timer before this pass and recheck custody at every wake.
                # Already due but busy engines must not spin the event loop.
                delays = (delay for delay in idle_delays(current) if delay > 0)
                next_idle = loop.time() + min(delays, default=period)
                for pool in current:
                    try:
                        if periodic:
                            await pool.expire()
                        else:
                            await pool.expire_idle()
                    except (OSError, RuntimeError, web.HTTPServiceUnavailable):
                        # Retiring children stay fenced until the next pass.
                        continue
                if periodic:
                    with contextlib.suppress(OSError, RuntimeError, web.HTTPServiceUnavailable):
                        await handoff(pools())
                    if refresh:
                        refresh()
                    next_check = loop.time() + period

    task = asyncio.create_task(run())
    wake.set()  # Recover orphaned workflow-only children immediately.
    try:
        yield
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def wait_idle(replicas):
    for replica in replicas:
        if replica.active:
            await replica.idle.wait()


async def drain_engines(lock, pools, body):
    if body.get("only_if_idle") and lock.locked():
        return error(409, "capacity change in progress", code="capacity_changing")
    async with lock:
        started = begin_drain(pools(), body)
    if isinstance(started, web.Response):
        return started
    pool, engine, replicas = started
    # Admission is closed and journaled. Turns can take minutes, so other
    # models, status and shutdown must be able to take the lock meanwhile.
    await wait_idle(replicas)
    async with lock:
        # Maintenance, shutdown or another drain can release it first.
        if engine in pool.state.retiring:
            try:
                await pool.retire(engine)
            except REQUEST_ERRORS:
                return unavailable("release_pending")
        elif engine in pool.draining_children():
            return unavailable("release_pending")
    return web.json_response(dict(model=pool.model, engine=engine, state="drained", in_flight=0, streams=0))


def begin_drain(pools, body):
    """Check and fence one engine without yielding, or answer the request."""
    engine = body.get("engine")
    conditional = body.get("only_if_idle", False)
    if unknown := sorted(body.keys() - {"model", "engine", "only_if_idle"}):
        return error(400, f"{', '.join(unknown)} is not supported; send only model, engine and only_if_idle",
                     code="invalid_engine")
    if not isinstance(engine, str) or not engine or type(conditional) is not bool:
        return error(400, "supply a model and engine ID", code="invalid_engine")
    pool = next((p for p in pools if engine in p.published or engine in p.state.retiring), None)
    if not pool:
        return error(404, "unknown engine", code="unknown_engine")
    if any(p.replacement == "starting" for p in pools):
        return unavailable()
    if conditional and engine in pool.state.retiring:
        return error(409, "another load or drain is in progress", code="capacity_changing")
    replica = pool.live().get(engine)
    if conditional and (not replica or replica.active or replica.pending or pool.workflows.keeps(pool, engine)):
        return error(409, "engine is busy or unavailable", code="engine_not_idle")
    return pool, engine, pool.fence([engine])


def targets(pools):
    ready = [(pool, child, replica) for pool in pools for child, replica in pool.live().items()
             if child in pool.published]
    return sorted(ready, key=lambda item: (len(item[2].pending) + 1) / item[0].slots)


def full(engine):
    pool, _, replica = engine
    return replica.waiting(pool.slots) > 0 or replica.active >= pool.slots


def allocation(ready):
    if not ready:
        return None
    connections = sorted(replica.incarnation for _, _, replica in ready)
    return hashlib.sha256("".join(connections).encode()).hexdigest()


async def reconcile_status(pools, lock):
    # A priority drain ends in the worker. Once its relay disconnects,
    # distinguish terminal handback from a pending start or reconnect.
    if not lock.locked():
        async with lock:
            for pool in pools:
                if not pool.replacement and pool.published - pool.connected.keys():
                    await pool.remove_finished()


def residency(pools, resident_only=False, *, ready=None):
    ready = targets(pools) if ready is None else ready
    ready_ids = {child for _, child, _ in ready}
    requested = sum(pool.requested for pool in pools)
    engines = []
    waiting = 0
    for pool in pools:
        retiring = pool.draining_children()
        for job in sorted(pool.published | retiring):
            replica = pool.connected.get(job)
            if job in retiring or (replica and replica.draining):
                phase = "draining"
            elif job in ready_ids:
                phase = "loaded"
            else:
                phase = "loading"
            if replica:
                waiting += replica.waiting(pool.slots)
            engines.append(dict(id=job, state=phase, in_flight=replica.active if replica else 0,
                                streams=replica.streams if replica else 0))
    draining = sum(engine["state"] == "draining" for engine in engines)
    loading = max(0, requested - len(ready) - draining)
    if ready:
        state = "loaded"
    elif loading:
        state = "loading"
    elif draining:
        state = "draining"
    else:
        state = "not_loaded"
    serving = sum(engine["in_flight"] for engine in engines) - waiting
    row = dict(model=pools[0].model, state=state, engines=engines, loading=loading, draining=draining,
               requests_serving=serving, requests_waiting=waiting,
               reload_held=all(pool.reload_held() for pool in pools))
    if resident_only:
        row["resident_allocation"] = allocation(ready)
    return row


async def request_capacity(pools, load, *, chat=True):
    # Another request may have started a load while we waited for admission.
    for pool in pools:
        await pool.remove_finished()
    if targets(pools):
        return
    if chat:
        for pool in pools:
            if pool.published:
                pool.keep_warm(pool.published)
    if all(pool.replacement for pool in pools):
        return
    # An engine that is draining for other work won't serve again.
    coming = [(pool, child) for pool in pools for child in pool.published
              if child not in pool.connected or not pool.connected[child].draining]
    if not coming:
        await load(chat=chat)
    else:
        await load(waiting=coming)


async def request_turn_capacity(pools, lock, load, workflow):
    async with lock:
        if any(pool.closing for pool in pools) or (workflow is not None and not pools[0].workflows.lease(workflow)):
            return
        await request_capacity(pools, load, chat=workflow is None)
        # Every backend in a fixed deployment offers the same context.
        # Include workflows that arrived while a chat request held the lock.
        demand = pools[0].workflows
        children = [child for pool in pools for child in sorted(pool.published)]
        if children:
            joining = {key for key, lease in demand.state.workflow_leases.items() if lease.get("child") not in children}
            demand.move(None, children[0], joining=joining)


async def serve(request, body, pools, lock, load):
    if any(pool.closing for pool in pools):
        return unavailable()
    pins = request.headers.getall("X-Mycelium-Resident-Only", [])
    workflows = request.headers.getall(WORKFLOW_HEADER, [])
    if len(workflows) > 1:
        return error(400, "supply one workflow ID", code="invalid_workflow")
    workflow = workflows[0] if workflows else None
    demand = pools[0].workflows
    lease = demand.lease(workflow)
    if workflow is not None and not lease:
        return expired_workflow()
    ready = targets(pools)
    if pins:
        if pins != [allocation(ready)]:
            return error(409, "repeat resident preflight", code="resident_unavailable")
    if workflow is not None:
        if not lease["used"]:
            demand.update(workflow, dict(lease, used=True))
        if not ready and demand.child(workflow) not in {child for pool in pools for child in pool.published}:
            # A pending chat load can also serve this workflow once ready.
            child = next((child for pool in pools for child in sorted(pool.published)), None)
            demand.bind(workflow, child)
    if not pins and not ready and not lock.locked():
        try:
            if workflow is None:
                await request_turn_capacity(pools, lock, load, workflow)
            elif demand.loading is None or demand.loading.done():
                # Once admitted, the load belongs to the workflow lease. A
                # lost turn connection must not cancel the shared submission.
                demand.loading = asyncio.create_task(request_turn_capacity(pools, lock, load, workflow))
                demand.loading.add_done_callback(lambda task: None if task.cancelled() else task.exception())
                await asyncio.shield(demand.loading)
        except (Refusal, OSError, RuntimeError, web.HTTPServiceUnavailable) as exc:
            if isinstance(exc, APIError) and 400 <= exc.status < 500:
                return error(exc.status, "queue rejected model load", code=exc.code)
            return unavailable("queue_unavailable")
        ready = targets(pools)
    if workflow is not None:
        if not demand.lease(workflow):
            return expired_workflow()
        home = demand.child(workflow)
        ready.sort(key=lambda item: item[1] != home)
        if not pins and ready and full(ready[0]) and (free := next((item for item in ready if not full(item)), None)):
            # Its other turns stay on their engine. This one is ordinary chat.
            ready, workflow = [free], None
    if pins or workflow is not None:
        ready = ready[:1]
    for pool, child, replica in ready:
        if not replica.available or child not in pool.published or pool.connected.get(child) is not replica:
            continue
        try:
            return await answer_turn(request, body, pool, child, replica, workflow)
        except (ConnectionError, asyncio.TimeoutError):
            continue
    return unavailable()


async def answer_turn(request, body, pool, child, replica, workflow, *, context=None):
    demand = pool.workflows
    if pool.tuner:
        # The next journal write saves it. Losing a few counts is harmless.
        pool.tuner.observe(pool.state.usage, request.content_length or 0)
    if workflow is not None:
        demand.bind(workflow, child)
    else:
        pool.begin_chat(child)
    try:
        if context is None:
            return await replica.answer(request, body)
        headers = {
            "X-Mycelium-Context": str(context),
            "X-Mycelium-Target": pool.route["target"],
            "X-Mycelium-Recipe": pool.route["recipe"],
        }
        return await replica.answer(request, body, context=context, budget=pool.route["cost"]["turn_budget"],
                                    response_headers=headers)
    finally:
        if workflow is not None:
            # Another workflow can still need the same model on a peer.
            if not demand.keeps(pool, child):
                pool.wake.set()
        else:
            pool.end_chat(child)


def tune(app, gateway, args, client, token):
    """Queue background trials for the pools this gateway serves, and report them."""
    from .tuning import Tuner

    def pools():
        return [p for group in gateway.aliases.values() for p in group.pools] if hasattr(gateway, "aliases") else [gateway]

    tuner = gateway.tuner = Tuner(client, pools, Path(str(args.state_file) + ".tuning"))
    for pool in pools():
        pool.tuner = tuner

    async def run():
        while True:
            try:
                await asyncio.to_thread(tuner.step)
            except Exception as exc:
                # Chat never depends on this. The next pass starts from the same journal.
                print(f"tuning: {type(exc).__name__}: {exc}", file=sys.stderr)
            await asyncio.sleep(TUNING_SECONDS)

    async def background(app):
        task = asyncio.create_task(run())
        yield
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task

    async def status(request):
        authorize(request, token)
        return web.json_response({"data": await asyncio.to_thread(tuner.status)})

    async def undo(request):
        authorize(request, token)
        try:
            body = await request.json()
        except ValueError:
            body = None
        if (not isinstance(body, dict) or not isinstance(body.get("model"), str) or body.keys() - {"model", "machine"}
                or not isinstance(body.get("machine", ""), str)):
            return error(400, "supply a model and optionally a machine", code="invalid_tuning")
        undone = await asyncio.to_thread(tuner.undo, body["model"], body.get("machine"))
        if not undone:
            return error(404, "no tuned settings to undo", code="not_tuned")
        return web.json_response({"undone": undone, "applies": "next_load"})

    app.cleanup_ctx.append(background)
    app.router.add_get("/v1/tuning", status)
    app.router.add_post("/v1/tuning/undo", undo)
    return tuner


def prepare(client, path, origin, cert, relay_key):
    job = json.loads(path.read_text())
    return stage(client, job, path.parent, origin, cert, relay_key)


def stage(client, job, directory, origin, cert, relay_key, *, relay=True, qualified=False):
    if b"PRIVATE KEY" in cert.read_bytes():
        raise ValueError("supply the public certificate chain separately from the key")
    run = job["run"]
    if not any(s["name"] == "engine" and s.get("readiness") for s in run.get("sidecars", [])):
        raise ValueError("configure an engine sidecar with a readiness check")
    environment_files(job.get("environment", {}), directory)
    files = job.setdefault("files", {})
    inputs = {name: directory / src for name, src in job.pop("inputs", {}).items()}
    with tempfile.TemporaryDirectory() as tmp:
        secret = Path(tmp, "relay.key")
        secret.write_text(relay_key)
        inputs["relay.key"] = secret
        if relay:
            inputs.update({"relay.py": Path(__file__).with_name("relay.py"), "relay.crt": cert})
            if not qualified:
                inputs["engine_pool.py"] = Path(__file__).with_name("engine_pool.py")
        for name, source in inputs.items():
            files[name] = client.upload_file(source, project=job["project"], class_="interactive")
    job["class"] = "interactive"
    job["preemptible"] = True
    job.setdefault("needs", {})["network"] = True
    if relay:
        configure_relay(job, origin, qualified)
    return job


def configure_relay(job, origin, qualified):
    run = job["run"]
    run["command"] = [*run.get("command", ["python3"]), "relay.py", origin]
    engine = next(sidecar for sidecar in run["sidecars"] if sidecar["name"] == "engine")
    if qualified:
        run.setdefault("env", {})["MYCE_ATTEMPT_PROOF"] = "required"
        engine["command"] = [*run["command"], "launch", *engine["command"]]
        run["command"].append("qualified")
    elif "memory_gb" in job["needs"]:
        # engine_pool.py sizes the shared KV pool to the engine's device grant.
        engine.setdefault("env", {})["ENGINE_MEMORY_GB"] = str(job["needs"]["memory_gb"])


def recipe(job, model, slots):
    return hashlib.sha256(json.dumps([job, model, slots], sort_keys=True).encode()).hexdigest()


def engine_width(job):
    """Use the parallelism of the tested launch command. Opaque wrappers serialize by default."""
    engine = next(sidecar for sidecar in job["run"]["sidecars"] if sidecar["name"] == "engine")
    command = engine.get("command", [])
    for index, arg in enumerate(command):
        if arg in {"--parallel", "-np"}:
            width = int(command[index + 1])
            if width < 1:
                raise ValueError("expected positive engine parallelism")
            return width
    return 1


async def restore(client, args, token):
    project = json.loads(args.job.read_bytes())["project"]
    state = PoolState(args.state_file, client, project)
    delay = 1
    while True:
        try:
            # Finish interrupted releases even if a changed input can't be staged.
            await asyncio.to_thread(state.recover, client)
            job = await asyncio.to_thread(prepare, client, args.job, args.origin, args.cert, state.relay_key)
            gateway = Gateway(client, job, args.model, token, state, engine_width(job), args.startup_timeout,
                              idle=getattr(args, "idle_seconds", DEFAULT_IDLE_SECONDS))
            gateway.engine_model = getattr(args, "engine_model", None)
            await gateway.restore_sets()
            return gateway
        except REQUEST_ERRORS as exc:
            if not Client._retryable(exc, "keyed"):
                raise
            await asyncio.sleep(delay)
            delay = min(10, delay * 2)


@contextlib.contextmanager
def gateway_state(url, job, requested):
    """Keep one recovery path per HTTPS origin, including switches between launchers."""
    import fcntl

    root = (Path.home() / ".local/state/mycelium/serving").resolve()
    origin = f"{url.hostname.rstrip('.')}:{url.port or 443}"
    binding = root / "origins" / hashlib.sha256(origin.encode()).hexdigest()

    @contextlib.contextmanager
    def locked(path):
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with path.with_name(path.name + ".lock").open("a+b") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise ValueError("another gateway owns this origin or state file") from None
            yield

    with locked(binding):
        if binding.exists():
            path = Path(os.fsdecode(binding.read_bytes()))
            if not path.is_absolute() or (requested and requested.resolve() != path):
                raise ValueError("use the same --state-file previously registered for this origin")
        elif requested:
            path = requested.resolve()
        elif job:
            # Preserve the exact legacy default. A qualified config alone
            # cannot identify a pre-upgrade job file or its outstanding keys.
            path = root / (hashlib.sha256(os.fsencode(job.resolve())).hexdigest() + ".json")
        else:
            raise ValueError("supply --state-file on first qualified startup, using the prior gateway's recovery path")
        with locked(path):
            if not binding.exists():
                _atomic_local(binding, os.fsencode(path))
            yield path


def main():
    from .agent_clients import check_clients

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agent-clients", type=Path, required=True, help="private agent interpreter inventory")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--job", type=Path)
    mode.add_argument("--qualified-config", type=Path, help="private approved-serving configuration")
    parser.add_argument("--model")
    parser.add_argument("--deploy-context", type=int, help="enable GGUF deployments alongside this alias and context")
    parser.add_argument("--extra-job", type=Path, action="append", help="additional qualified backend for the same alias")
    parser.add_argument("--idle-seconds", type=int, default=DEFAULT_IDLE_SECONDS,
                        help="release each idle engine after this many seconds (default 7200)")
    parser.add_argument("--startup-timeout", type=int, default=600, help="seconds to wait for all engines")
    parser.add_argument("--origin", required=True)
    parser.add_argument("--cert", type=Path, required=True)
    parser.add_argument("--key", type=Path, required=True)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--state-file", type=Path, help="private local engine recovery file")
    parser.add_argument("--tune", action="store_true",
                        help="benchmark and apply faster engine settings with low-priority jobs")
    parser.add_argument("--engine-model", help="native name for the configured model alias")
    args = parser.parse_args()
    if args.job and not args.model:
        parser.error("use --model with --job")
    if args.qualified_config and (args.model or args.deploy_context or args.extra_job or args.engine_model):
        parser.error("qualified serving uses its own configuration and requires no static model options")
    if args.tune and args.qualified_config:
        parser.error("--tune needs --job; qualified serving already chooses among measured recipes")
    if args.engine_model and not args.deploy_context:
        parser.error("use --engine-model with --deploy-context")
    if args.extra_job and not args.deploy_context:
        parser.error("use --extra-job with --deploy-context")
    if args.idle_seconds < 1:
        parser.error("use a positive --idle-seconds")
    if args.deploy_context is not None and args.deploy_context < 1:
        parser.error("use a positive --deploy-context")
    url = urlsplit(args.origin)
    if (url.scheme != "https" or not url.hostname or url.path or url.query or url.fragment
            or url.username is not None or args.startup_timeout < 1):
        parser.error("use an HTTPS origin without a path and a positive startup timeout")
    try:
        check_clients(args.agent_clients)
    except ValueError as exc:
        parser.error(str(exc))
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(args.cert, args.key)
    token = args.token_file.read_text().strip()
    if not token:
        parser.error("empty access token")
    client = Client(timeout=60) if os.environ.get("MYCE_QUEUE") else Client.from_installed(timeout=60)
    with contextlib.ExitStack() as locks:
        try:
            args.state_file = locks.enter_context(gateway_state(url, args.job, args.state_file))
        except ValueError as exc:
            parser.error(str(exc))
        if args.qualified_config:
            from .qualified_gateway import QualifiedGateway
            gateway = QualifiedGateway(client, args, token)
        else:
            check_cutover(args.state_file, client, json.loads(args.job.read_bytes())["project"], qualified=False)
            if args.deploy_context:
                from .deployments import restore_deployments
                gateway = asyncio.run(restore_deployments(client, args, token))
            else:
                gateway = asyncio.run(restore(client, args, token))
        app = gateway.app()
        if args.tune:
            tune(app, gateway, args, client, token)
        web.run_app(app, host=url.hostname, port=url.port or 443, ssl_context=tls,
                    access_log=None, handler_cancellation=True)


if __name__ == "__main__":
    main()
