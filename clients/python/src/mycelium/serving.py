"""Project-owned HTTPS endpoint for preemptible, batched chat replicas."""
import argparse
import asyncio
import base64
import contextlib
import hashlib
import hmac
import itertools
import json
import os
from pathlib import Path
import secrets
import ssl
import tempfile
from urllib.parse import urlsplit

from aiohttp import web, WSMsgType

from .checkpoint import _atomic_local
from .client import APIError, Client, ReplicaCapacityError, REQUEST_ERRORS, TERMINAL


def authorize(request, token):
    expected = b"Bearer " + token.encode()
    if not token or not hmac.compare_digest(request.headers.get("Authorization", "").encode(), expected):
        raise web.HTTPUnauthorized()


def error(status, message, **details):
    return web.json_response({"error": {"message": message, **details}}, status=status)


class PoolState:
    """Journal each submit before sending it and each release before cancelling."""

    def __init__(self, path, client, project):
        self.path = path
        self.owner = [client.url, project]
        self.deployment = None
        self.high_water = {}
        self.persistent = False
        self.slots = None
        if path.exists():
            saved = json.loads(path.read_bytes())
            if saved["owner"] != self.owner:
                raise ValueError("gateway state belongs to another queue or project")
            self.keys = saved["keys"]
            self.recipe = saved["recipe"]
            self.relay_key = saved["relay_key"]
            self.deployment = saved.get("deployment")
            self.high_water = saved.get("high_water", {})
            self.persistent = saved.get("persistent", False)
            self.slots = saved.get("slots")
        else:
            self.keys = {}
            self.recipe = None
            self.relay_key = secrets.token_hex(32)

    def save(self):
        _atomic_local(self.path, json.dumps({
            "owner": self.owner, "recipe": self.recipe, "keys": self.keys, "relay_key": self.relay_key,
            "deployment": self.deployment,
            "high_water": self.high_water,
            "persistent": self.persistent,
            "slots": self.slots,
        }).encode())

    def forget(self, key):
        del self.keys[key]
        self.save()

    def commit_replacement(self, keys, recipe, slots):
        previous = self.keys, self.recipe, self.slots, self.high_water
        self.keys, self.recipe, self.slots, self.high_water = keys, recipe, slots, {}
        try:
            self.save()
        except OSError:
            self.keys, self.recipe, self.slots, self.high_water = previous
            raise

    def recover(self, client):
        # None means the submit may have committed, or a release was in
        # progress. Cancellation by key also fences a late submit.
        for key, children in list(self.keys.items()):
            if children:
                continue
            client.cancel_submission(self.owner[1], key)
            self.forget(key)


async def admit(client, job, replicas, deadline):
    """A released probe may still be in the worker's last memory sample."""
    delay = 0.25
    while True:
        if deadline and asyncio.get_running_loop().time() >= deadline:
            raise TimeoutError("replica admission timed out")
        try:
            return await asyncio.to_thread(client.submit, job, replicas=replicas)
        except ReplicaCapacityError as exc:
            if ("awaiting a memory reading after release" not in exc.reason
                    or asyncio.get_running_loop().time() + delay >= deadline):
                raise
            await asyncio.sleep(delay)
            delay = min(2, delay * 2)


class Replica:
    """One outbound connection multiplexes all the engine's batched requests."""

    def __init__(self, ws, attempt):
        self.ws = ws
        self.attempt = attempt
        self.ids = itertools.count()
        self.pending = {}
        self.draining = False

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
                        self.draining = True
                        for key in list(self.pending):
                            self.deliver(key, data)
                        continue
                    key = data["id"]
                else:
                    break
                self.deliver(key, data)
        finally:
            for key in list(self.pending):
                self.deliver(key, {"error": True})

    async def answer(self, request, body, alternatives):
        key = next(self.ids)
        queue = self.pending[key] = asyncio.Queue(maxsize=256)
        stream = None
        status = None
        streaming = False
        finished = False
        try:
            await self.ws.send_json({"id": key, "body": body})
            chunks = bytearray()
            while True:
                frame = await asyncio.wait_for(queue.get(), timeout=600)
                if isinstance(frame, bytes):
                    if streaming and stream is None:
                        stream = web.StreamResponse(status=status, headers={"Content-Type": "text/event-stream"})
                        await stream.prepare(request)
                    if stream is None:
                        chunks.extend(frame)
                    else:
                        await stream.write(frame)
                elif frame.get("drain"):
                    if stream is None and any(r.available for r in alternatives):
                        raise ConnectionError("replica draining")
                elif frame.get("error"):
                    raise ConnectionError("replica lost")
                elif frame.get("done"):
                    if status is None:
                        raise ConnectionError("missing response headers")
                    finished = True
                    if stream is not None:
                        await stream.write_eof()
                        return stream
                    return web.Response(body=bytes(chunks), status=status, content_type="application/json")
                else:
                    status = frame["status"]
                    streaming = frame["stream"]
        except (ConnectionError, asyncio.TimeoutError):
            if stream is None:
                raise
            # A visible stream cannot switch generations. Signal truncation.
            if request.transport:
                request.transport.abort()
            return stream
        finally:
            self.pending.pop(key, None)
            if not finished and not self.ws.closed:
                with contextlib.suppress(ConnectionError):
                    await self.ws.send_json({"id": key, "cancel": True})

    @property
    def available(self):
        return not self.draining and not self.ws.closed


class Gateway:
    def __init__(self, client, job, model, token, state, slots, startup=600):
        self.client = client
        self.job = job
        self.model = model
        self.token = token
        self.state = state
        self.slots = slots
        self.configured_slots = slots
        self.replacement = None
        self.replacement_task = None
        self.startup = startup
        self.admission = asyncio.Lock()
        self.submitted = asyncio.Event()
        self.submitted.set()
        self.sets = dict(state.keys)
        self.releasing = set()
        self.published = {job for children in self.sets.values() for job in children}
        self.connected = {}
        self.changed = asyncio.Event()

    def app(self):
        app = web.Application(client_max_size=8 << 20)
        app.router.add_get("/v1/models", self.models)
        app.router.add_put("/v1/replicas", self.scale)
        app.router.add_post("/v1/chat/completions", self.chat)
        app.router.add_get("/replica/{job}/{attempt:[0-9]+}", self.connect)
        app.on_startup.append(self.start_replacement)
        app.on_shutdown.append(self.shutdown)
        return app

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

    async def connect(self, request):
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
        ws = web.WebSocketResponse(heartbeat=15)
        await ws.prepare(request)
        if not any(job in children for children in self.sets.values()):
            await ws.close()
            return ws
        previous = self.connected.get(job)
        if previous and previous.attempt > attempt:
            await ws.close()
            return ws
        replica = self.connected[job] = Replica(ws, attempt)
        self.changed.set()
        try:
            if previous:
                await previous.ws.close()
            await replica.receive()
        finally:
            if self.connected.get(job) is replica:
                del self.connected[job]
                self.changed.set()
        return ws

    async def ready(self):
        while self.replacement == "starting" or len(self.live()) < self.requested:
            self.changed.clear()
            await self.changed.wait()

    def live(self):
        return {job: replica for job, replica in self.connected.items() if replica.available}

    @property
    def requested(self):
        if self.replacement == "starting":
            return len(self.published)
        return sum(len(children) for children in self.sets.values())

    async def stop(self, key):
        self.releasing.add(key)
        children = self.sets.pop(key, ())
        self.published.difference_update(children)
        try:
            await asyncio.to_thread(self.client.cancel_submission, self.job["project"], key)
            self.state.forget(key)
            self.releasing.remove(key)
        except (OSError, RuntimeError):
            raise web.HTTPServiceUnavailable(text="release unconfirmed, retry replicas=0") from None
        finally:
            for job in children:
                replica = self.connected.pop(job, None)
                if replica:
                    await replica.ws.close()
            self.changed.set()

    async def release(self):
        await self.cancel_replacement()
        if self.replacement:
            self.replacement = None
            self.slots = self.state.slots = self.configured_slots
            self.state.recipe = recipe(self.job, self.model, self.slots)
            self.state.high_water = {}
        # Record the whole release before issuing its first queue operation.
        keys = self.sets.keys() | self.releasing
        if not keys and not self.state.persistent:
            return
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
        async with self.admission:
            await self.cancel_replacement()
            if self.state.persistent or self.replacement:
                await asyncio.gather(*(replica.ws.close() for replica in list(self.connected.values())))
            else:
                await self.release()

    async def scale(self, request):
        body = await self.read(request)
        queue = body.pop("queue", False)
        if type(queue) is not bool:
            return error(400, "queue must be a boolean")
        if set(body) == {"model", "agents"} and type(body["agents"]) is int and body["agents"] > 0:
            count = (body["agents"] + self.slots - 1) // self.slots
        elif set(body) == {"model", "replicas"}:
            count = body["replicas"]
        else:
            return error(400, "supply replicas or agents")
        if type(count) is not int or not 0 <= count <= 256:
            return error(400, "request between 0 and 256 replicas")
        async with self.admission:
            if count == 0:
                await self.release()
            else:
                failure = await self.grow(count, queue=queue)
                if failure is not None:
                    return failure
            if queue:
                ready = len(self.live())
                return web.json_response({"model": self.model, "requested_replicas": count,
                                          "replicas": ready, "slots": ready * self.slots},
                                         status=202 if ready < count else 200)
            return web.json_response({"model": self.model, "replicas": count, "slots": count * self.slots})

    async def remove_finished(self):
        # A disconnected running attempt can reconnect and a preempted piece
        # can restart. Replace only pieces the queue confirms have finished.
        missing = self.published - self.live().keys()
        if not missing:
            return
        jobs = await asyncio.gather(*(asyncio.to_thread(self.client.get, job) for job in missing))
        finished = {job["id"] for job in jobs if job["state"] in TERMINAL} - self.live().keys()
        if not finished:
            return
        self.published.difference_update(finished)
        for key, children in list(self.sets.items()):
            kept = [child for child in children if child not in finished]
            if kept:
                self.sets[key] = self.state.keys[key] = kept
            else:
                del self.sets[key]
                del self.state.keys[key]
        self.state.save()

    async def grow(self, count, *, publish=True, job=None, deadline=None, queue=False):
        if self.replacement:
            return error(409, "engine replacement " + self.replacement, code="replica_reloading",
                         available=len(self.published & self.live().keys()))
        if self.releasing:
            return error(503, "release unconfirmed, retry replicas=0", available=len(self.live()))
        try:
            await self.remove_finished()
        except REQUEST_ERRORS:
            return error(503, "queue unavailable while checking replicas", available=len(self.live()))
        have = self.requested if queue else len(self.live())
        if not queue and have != self.requested:
            return error(409, "a replica is draining or reloading", available=have)
        if count < have and not queue:
            return error(409, "use queue=true to shrink the current set", available=have)
        try:
            if queue:
                await self.reserve(count, job or self.job)
                return None
            if count == have:
                return None
            key = await self.submit_set(job or self.job, count - have, deadline=deadline)
        except ReplicaCapacityError as exc:
            message = f"{have} already serving. {exc.reason}" if have else exc.reason
            return error(409, message, code=exc.code, available=have + exc.available)
        except APIError as exc:
            return error(exc.status, "queue rejected the replica request", code=exc.code)
        except (OSError, RuntimeError):
            return error(503, "queue unavailable during startup", available=len(self.live()))
        try:
            timeout = self.startup if deadline is None else deadline - asyncio.get_running_loop().time()
            await asyncio.wait_for(self.ready(), timeout=timeout)
        except asyncio.CancelledError:
            await self.stop(key)
            raise
        except asyncio.TimeoutError:
            await self.stop(key)
            return error(503, "replica startup timed out", available=len(self.live()))
        if publish:
            self.publish(key)
        return None

    async def submit_set(self, job, count, *, queue=False, deadline=None):
        key = "serve-" + secrets.token_hex(16)
        self.state.keys[key] = None
        self.state.save()
        self.submitted.clear()
        try:
            spec = dict(job, submission_key=key)
            if queue:
                parent = await asyncio.to_thread(self.client.submit, spec, replicas=count, queue_replicas=True)
            else:
                parent = await admit(self.client, spec, count, deadline or 0)
            self.sets[key] = parent["fan_out"]["children"]
            return key
        except APIError as exc:
            if exc.status >= 500:
                await self.stop(key)
            else:
                self.state.forget(key)
            raise
        except (asyncio.CancelledError, OSError, RuntimeError):
            # Key cancellation fences the submit even if its thread is still running.
            await self.stop(key)
            raise
        finally:
            self.submitted.set()

    async def reserve(self, count, job):
        # Fan-out children have independent custody. Keep ready children in
        # place and remove each surplus child only after its cancellation ACK.
        delta = count - self.requested
        if delta < 0:
            live = self.live()
            members = [(key, child) for key, children in self.sets.items() for child in children]
            members.sort(key=lambda pair: pair[1] in live)
            for key, child in members[:self.requested - count]:
                await asyncio.to_thread(self.client.cancel, child)
                self.published.discard(child)
                kept = [other for other in self.sets[key] if other != child]
                if kept:
                    self.sets[key] = self.state.keys[key] = kept
                else:
                    del self.sets[key]
                    del self.state.keys[key]
                self.state.save()
                replica = self.connected.pop(child, None)
                if replica:
                    await replica.ws.close()
                self.changed.set()
        new = await self.submit_set(job, delta, queue=True) if delta > 0 else None
        self.state.persistent = True
        if new:
            self.publish(new)
        else:
            self.state.save()

    async def restore_sets(self):
        await self.remove_finished()
        current = recipe(self.job, self.model, self.slots)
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
            key = await self.submit_set(self.job, self.requested, queue=True)
            children = set(self.sets[key])
            deadline = asyncio.get_running_loop().time() + self.startup
            while not children <= self.live().keys():
                self.changed.clear()
                await asyncio.wait_for(self.changed.wait(), deadline - asyncio.get_running_loop().time())
            # Until this atomic save, crash recovery cancels only the
            # candidate. Afterwards the ready children own the service.
            updated = dict.fromkeys(old)
            updated[key] = self.sets[key]
            self.state.commit_replacement(updated, recipe(self.job, self.model, self.configured_slots),
                                          self.configured_slots)
            self.slots = self.configured_slots
            self.published = children
            try:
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
            self.changed.set()

    def publish(self, key):
        self.state.keys[key] = self.sets[key]
        self.state.save()
        self.published.update(self.sets[key])

    async def chat(self, request):
        body = await self.read(request)
        if not self.published:
            async with self.admission:
                if not self.requested:
                    failure = await self.grow(1)
                    if failure is not None:
                        return failure
        targets = sorted((replica for job, replica in self.live().items() if job in self.published),
                         key=lambda replica: len(replica.pending))
        return await answer(request, body, targets)


async def answer(request, body, targets):
    for index, replica in enumerate(targets):
        if not replica.available:
            continue
        try:
            return await replica.answer(request, body, targets[index + 1:])
        except (ConnectionError, asyncio.TimeoutError):
            continue
    return error(503, "no ready replica could complete the request")


def prepare(client, path, origin, cert, relay_key):
    job = json.loads(path.read_text())
    return stage(client, job, path.parent, origin, cert, relay_key)


def environment_files(environment, directory):
    if environment.get("lock_file") and "files" not in environment:
        lock = directory / environment["lock_file"]
        names = {
            "uv.lock": ("uv.lock", "pyproject.toml"),
            "pyproject.toml": ("uv.lock", "pyproject.toml"),
            "pixi.lock": ("pixi.lock", "pixi.toml"),
        }.get(lock.name, (lock.name,))
        environment["files"] = {
            name: base64.b64encode((lock.parent / name).read_bytes()).decode() for name in names
        }


def stage(client, job, directory, origin, cert, relay_key, *, relay=True):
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
        for name, source in inputs.items():
            files[name] = client.upload_file(source, project=job["project"], class_="interactive")
    job["class"] = "interactive"
    job["preemptible"] = True
    job.setdefault("needs", {})["network"] = True
    if relay:
        run["command"] = [*run.get("command", ["python3"]), "relay.py", origin]
    return job


def recipe(job, model, slots):
    return hashlib.sha256(json.dumps([job, model, slots], sort_keys=True).encode()).hexdigest()


async def restore(client, args, token):
    project = json.loads(args.job.read_bytes())["project"]
    state = PoolState(args.state_file, client, project)
    delay = 1
    while True:
        try:
            # Finish interrupted releases even if a changed input can't be staged.
            await asyncio.to_thread(state.recover, client)
            job = await asyncio.to_thread(prepare, client, args.job, args.origin, args.cert, state.relay_key)
            gateway = Gateway(client, job, args.model, token, state, args.slots, args.startup_timeout)
            await gateway.restore_sets()
            return gateway
        except REQUEST_ERRORS as exc:
            if not Client._retryable(exc, "keyed"):
                raise
            await asyncio.sleep(delay)
            delay = min(10, delay * 2)


def main():
    import fcntl

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", type=Path, required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument("--slots", type=int, required=True)
    parser.add_argument("--deploy-context", type=int, help="enable GGUF deployments alongside this alias and context")
    parser.add_argument("--extra-job", type=Path, help="another backend for the same alias")
    parser.add_argument("--extra-slots", type=int)
    parser.add_argument("--startup-timeout", type=int, default=600, help="seconds to wait for all engines")
    parser.add_argument("--origin", required=True)
    parser.add_argument("--cert", type=Path, required=True)
    parser.add_argument("--key", type=Path, required=True)
    parser.add_argument("--token-file", type=Path, required=True)
    parser.add_argument("--state-file", type=Path, help="private local replica recovery file")
    args = parser.parse_args()
    if (args.extra_job is None) != (args.extra_slots is None) or (
            args.extra_job and (not args.deploy_context or args.extra_slots < 1)):
        parser.error("use --extra-job and positive --extra-slots with --deploy-context")
    if args.deploy_context is not None and args.deploy_context < 1:
        parser.error("use a positive --deploy-context")
    url = urlsplit(args.origin)
    if (url.scheme != "https" or not url.hostname or url.path or url.query or url.fragment
            or url.username is not None or args.slots < 1 or args.startup_timeout < 1):
        parser.error("use an HTTPS origin without a path, positive slots and a positive startup timeout")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(args.cert, args.key)
    token = args.token_file.read_text().strip()
    if not token:
        parser.error("empty access token")
    client = Client(timeout=60) if os.environ.get("MYCE_QUEUE") else Client.from_installed(timeout=60)
    if args.state_file is None:
        name = hashlib.sha256(os.fsencode(args.job.resolve())).hexdigest()
        args.state_file = Path.home() / ".local/state/mycelium/serving" / (name + ".json")
    args.state_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with args.state_file.with_name(args.state_file.name + ".lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("another gateway owns this state file")
        if args.deploy_context:
            from .deployments import restore_deployments
            gateway = asyncio.run(restore_deployments(client, args, token))
        else:
            gateway = asyncio.run(restore(client, args, token))
        web.run_app(gateway.app(), host=url.hostname, port=url.port or 443, ssl_context=tls,
                    access_log=None, handler_cancellation=True)


if __name__ == "__main__":
    main()
