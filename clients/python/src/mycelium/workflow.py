"""Keep a shared chat model resident across an async workflow's dispatches."""
import asyncio
from contextlib import asynccontextmanager, suppress
import json
from math import ceil
from pathlib import Path
from ssl import SSLContext, create_default_context

import aiohttp
from aiohttp import ClientError, web
from yarl import URL

from .installed import _private
from .serving import ADMISSION_HEADER, REQUEST_SECONDS, WORKFLOW_HEADER
from .relay import BROKEN_IMAGE, IMAGE_UNSUPPORTED, INLINE_IMAGES


def _gateway_url(value, *, api=False):
    """Check the destination before attaching any caller or lease credentials."""
    try:
        url = URL(value)
        origin = url.origin()
        if url != (origin / "v1" if api else origin):
            raise ValueError
        if api and url.scheme == "http" and url.host in {"127.0.0.1", "::1", "localhost"}:
            return url  # Local development gateway.
        if url.scheme != "https" or not url.host:
            raise ValueError
        return url
    except (TypeError, ValueError):
        suffix = " plus /v1" if api else ""
        raise ValueError(f"Supply the gateway HTTPS origin{suffix} without credentials or query parameters.") from None


def caller_access(origin=None, cert=None, key=None):
    """Read one complete caller identity, separate from queue and operator access."""
    installed = origin is None and cert is None and key is None
    if installed:
        # Installed workers already hide this directory from native jobs.
        config = Path.home() / ".config/myce/caller.json"
        try:
            settings = json.loads(_private(config))
        except FileNotFoundError:
            raise ValueError("Configure ~/.config/myce/caller.json or supply the gateway explicitly.") from None
        if (not isinstance(settings, dict) or set(settings) != {"origin", "cert"}
                or not all(isinstance(v, str) and v.strip() for v in settings.values())):
            raise ValueError("Expected only origin and cert in caller.json. Keep the token in caller.token.")
        origin = settings["origin"]
        cert = config.parent / settings["cert"]
        key = config.with_name("caller.token")
    elif not (origin and cert and key):
        raise ValueError("Supply --origin, --cert and --key together.")
    url = _gateway_url(origin)
    tls = create_default_context(cafile=str(cert))
    bearer = (_private(key) if installed else key.read_text()).strip()
    if not bearer or any(c.isspace() for c in bearer):
        raise ValueError("Expected a single gateway caller token in the key file.")
    return url.origin(), tls, key, bearer


class Workflow:
    """Share a model across independent aiohttp turns and external clients."""

    @classmethod
    def from_installed(cls, model):
        """Open a workflow using the coordinator's private gateway caller files."""
        origin, tls, _, bearer = caller_access()
        return cls.open(str(origin) + "/v1", bearer, model, ssl=tls)

    @classmethod
    @asynccontextmanager
    async def open(cls, base_url, api_key, model, *, ssl=True):
        """Keep lease control independent even when all chat connections are busy."""
        if ssl is False or (isinstance(ssl, SSLContext) and not ssl.check_hostname):
            raise ValueError("Use verified HTTPS with a trusted gateway certificate.")
        async with (
            aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ssl)) as control,
            aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ssl)) as turns,
            cls(control, base_url, api_key, model, turns=turns) as scope,
        ):
            yield scope

    def __init__(self, session, base_url, api_key, model, *, turns=None):
        """Supply a dedicated lease session and optionally a separate chat session."""
        if turns is not None and turns.connector is session.connector:
            raise ValueError("Use separate connectors for workflow renewal and chat.")
        self.session = session
        self.turns = turns
        # The Codex bridge uses sessions already bound to the checked origin.
        self.base_url = "/v1" if base_url == "/v1" else str(_gateway_url(base_url.rstrip("/"), api=True))
        self.url = self.base_url + "/workflows"
        self.authorization = {"Authorization": "Bearer " + api_key}
        self.body = {"model": model}
        self.key = None
        self.deadline = 0
        self._lookup = None
        self._readers = 0

    async def _readiness(self, client):
        # One ongoing status request can cover a burst. Each turn checks
        # its own context and still goes through independent admission.
        if self._lookup is None or self._lookup.done():
            self._lookup = asyncio.create_task(_deployments(client, self.base_url, self.authorization))
        self._readers += 1
        try:
            return await asyncio.shield(self._lookup)
        finally:
            self._readers -= 1
            if not self._readers:
                self._lookup.cancel()
                self._lookup = None

    @property
    def headers(self):
        if self.key is None or asyncio.get_running_loop().time() >= self.deadline:
            raise RuntimeError("workflow scope closed or expired")
        return {WORKFLOW_HEADER: self.key}

    def chat(self, messages, *, context=None, **options):
        """Let the gateway choose a qualified window unless the turn needs a specific size."""
        if context is not None:
            if type(context) is not int or context <= 0:
                raise ValueError("Expected a positive context length.")
            options["context"] = context
        if self.turns is None:
            raise ValueError("Use Workflow.open or supply a separate turns session.")
        payload = dict(model=self.body["model"], messages=messages, **options)
        return complete(self.turns, payload, self, lease=self.headers[WORKFLOW_HEADER])

    async def __aenter__(self):
        if self.key is not None:
            raise RuntimeError("workflow scope is already open")
        loop = asyncio.get_running_loop()
        started = loop.time()
        async with self.session.post(self.url, headers=self.authorization, json=self.body,
                                     allow_redirects=False) as response:
            response.raise_for_status()
            if response.status != 200:
                raise RuntimeError("gateway refused workflow creation")
            lease = await response.json()
        self.key = lease["id"]
        self.deadline = started + lease["expires_in"]
        self.renewal = asyncio.create_task(self.renew(lease["expires_in"] / 3))
        return self

    async def renew(self, interval):
        loop = asyncio.get_running_loop()
        delay = interval
        while True:
            await asyncio.sleep(delay)
            started = loop.time()
            if started >= self.deadline:
                return
            try:
                async with self.session.put(f"{self.url}/{self.key}", headers=self.authorization, json=self.body,
                                            timeout=min(interval, self.deadline - started),
                                            allow_redirects=False) as response:
                    if response.status == 429 or response.status >= 500:
                        retry_after = response.headers.get("Retry-After", "")
                        delay = max(1, int(retry_after)) if retry_after.isdecimal() else min(5, interval)
                        continue
                    if response.status != 200:
                        self.deadline = 0
                        return
                    lease = await response.json()
                self.deadline = started + lease["expires_in"]
                delay = lease["expires_in"] / 3
            except (ClientError, asyncio.TimeoutError):
                delay = min(5, interval)

    async def __aexit__(self, *exc):
        key, self.key = self.key, None
        if self._lookup is not None:
            self._lookup.cancel()
        self.renewal.cancel()
        try:
            with suppress(asyncio.CancelledError):
                await self.renewal
        finally:
            # A lost close reply is safe to retry. Expiry is the final fallback
            # if the controller has lost connectivity or cannot finish cleanup.
            for _ in range(2):
                with suppress(ClientError, asyncio.TimeoutError):
                    async with self.session.delete(f"{self.url}/{key}", headers=self.authorization, json=self.body,
                                                   timeout=5, allow_redirects=False) as response:
                        if response.status < 500:
                            break


async def _deployments(client, base_url, headers):
    async with client.get(base_url + "/deployments?resident_only=1", headers=headers, allow_redirects=False) as reply:
        if reply.status == 503:
            raise web.HTTPServiceUnavailable(headers={"Retry-After": reply.headers.get("Retry-After", "5")})
        if reply.status != 200:
            raise ValueError(f"Gateway readiness HTTP {reply.status}. Check access and retry later.")
        return (await reply.json())["data"]


async def deployment(client, model, context, *, base_url="/v1", headers=None):
    return _select(await _deployments(client, base_url, headers), model, context)


def _select(rows, model, context):
    matches = [row for row in rows if row["model"] == model]
    if not matches:
        raise ValueError(f"Model alias {model!r} is absent from the gateway.")
    row = next((row for row in matches if context is None or row["context"] >= context), None)
    if row is None:
        largest = max(row["context"] for row in matches)
        raise ValueError(f"Model alias {model!r} has a maximum context of {largest} tokens. "
                         f"This session requests {context}.")
    # A stopping replica cannot serve a pinned turn. An on-demand gateway
    # can still admit a fresh turn on a different qualified device.
    if row.get("state") == "draining" and row.get("on_demand") is not True:
        raise web.HTTPServiceUnavailable()
    return row


@asynccontextmanager
async def complete(client, payload, workflow=None, *, lease=None):
    if workflow is not None and lease is None:
        lease = workflow.key
    context = payload.get("context")
    base_url = workflow.base_url if workflow else "/v1"
    auth = workflow.authorization if workflow else {}
    if workflow is not None:
        row = _select(await workflow._readiness(client), payload["model"], context)
    else:
        row = await deployment(client, payload["model"], context)
    on_demand = workflow is not None or row.get("on_demand") is True
    if on_demand or row.get("state") in {"not_loaded", "released", "loading"}:
        headers = {}
    elif row.get("resident_allocation"):
        headers = {"X-Mycelium-Resident-Only": row["resident_allocation"]}
    else:
        raise ValueError("No ready allocation. Back off before retrying.")
    # Only the serving engine can count the rendered prompt and tools against
    # the model context. Generation is open-ended unless the caller set a limit.
    limit = payload.get("max_tokens")
    if limit is not None:
        if type(limit) is not int or limit <= 0:
            raise ValueError("Expected a positive integer output token limit.")
        if context is not None:
            payload["max_tokens"] = min(context, limit)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + REQUEST_SECONDS
    options = {}
    while True:
        if workflow is not None:
            if not lease or workflow.key != lease or loop.time() >= workflow.deadline:
                raise ValueError("Batch workflow expired. Start a fresh batch.")
            headers = {**auth, WORKFLOW_HEADER: lease}
        if on_demand:
            # Keep our place behind long generations for the full admission
            # budget. The gateway caps this at its own startup deadline.
            remaining = ceil(deadline - loop.time())
            if remaining <= 0:
                raise web.HTTPServiceUnavailable()
            headers["Prefer"] = f"wait={remaining}"
            if "max_turn_seconds" in row:
                # Admission and generation have independent budgets. The
                # gateway tightens this ceiling after selecting the engine.
                options["timeout"] = aiohttp.ClientTimeout(total=remaining + row["max_turn_seconds"])
        async with client.post(base_url + "/chat/completions", headers=headers, json=payload,
                               allow_redirects=False, **options) as reply:
            if reply.status == 200:
                yield reply
                return
            if reply.status == 409:
                error = (await reply.json()).get("error", {}) if reply.content_type == "application/json" else {}
                if error.get("code") in {"context_capacity", "no_qualified_recipe"}:
                    maximum = error.get("max_context")
                    if type(maximum) is int and maximum > 0:
                        raise ValueError(f"Use an approved context of at most {maximum} tokens.")
                    raise ValueError("No approved recipe covers the requested context.")
                if workflow is not None:
                    if error.get("code") == "workflow_conflict":
                        raise ValueError("Another workflow holds the required capacity. Retry after it closes.")
                    raise ValueError("Workflow or qualification changed. Start a fresh batch.")
                raise ValueError("Allocation changed. Retry to refresh readiness.")
            if reply.status in (400, 422) and reply.content_type == "application/json":
                error = (await reply.json()).get("error", {})
                code = error.get("code")
                if code == "image_unsupported":
                    raise ValueError(IMAGE_UNSUPPORTED)
                if code == "invalid_image":
                    raise ValueError(BROKEN_IMAGE if error.get("message") == BROKEN_IMAGE else INLINE_IMAGES)
            if reply.status == 422:
                code = (await reply.json())["error"]["code"]
                if code == "vision_unavailable":
                    raise ValueError("Install the vision extra on the gateway to use image input.")
                if code in {"context_overflow", "context_too_large"}:
                    raise ValueError("Check the approved context, rendered prompt and output limit.")
                raise ValueError("The qualified engine does not support this turn's options.")
            if reply.status != 503:
                raise ValueError(f"Gateway chat HTTP {reply.status}.")
            delay = reply.headers.get("Retry-After", "5")
            # A timeout or failure after dispatch might have produced a result.
            # Only retry a turn the gateway explicitly held before admission.
            if (not on_demand or reply.headers.get(ADMISSION_HEADER) != "waiting"
                    or not delay.isdecimal() or not 0 < int(delay) < deadline - loop.time()):
                raise web.HTTPServiceUnavailable(headers={"Retry-After": delay})
        await asyncio.sleep(int(delay))
