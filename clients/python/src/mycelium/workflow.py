"""Keep a shared chat model resident across an async workflow's dispatches."""
import asyncio
from contextlib import asynccontextmanager, nullcontext, suppress
from math import ceil
from weakref import WeakKeyDictionary

import aiohttp
from aiohttp import ClientError, web

from .serving import ADMISSION_HEADER, REQUEST_SECONDS, WORKFLOW_HEADER


# Long responses and admission waits can occupy every connection past
# lease expiry. All workflows using a connector leave one for control.
_turn_limits = WeakKeyDictionary()


def _turn_capacity(connector):
    limits = [limit for limit in (connector.limit, connector.limit_per_host) if limit]
    if not limits:
        return nullcontext()
    if min(limits) == 1:
        raise ValueError("Workflow chat needs two HTTP connections for turns and lease renewal.")
    if connector not in _turn_limits:
        _turn_limits[connector] = asyncio.Semaphore(min(limits) - 1)
    return _turn_limits[connector]


class Workflow:
    """Share a model across independent aiohttp turns and external clients."""

    def __init__(self, session, base_url, api_key, model):
        self.session = session
        self.base_url = base_url.rstrip("/")
        self.url = self.base_url + "/workflows"
        self.authorization = {"Authorization": "Bearer " + api_key}
        self.body = {"model": model}
        self.key = None
        self.deadline = 0

    @property
    def headers(self):
        if self.key is None or asyncio.get_running_loop().time() >= self.deadline:
            raise RuntimeError("workflow scope closed or expired")
        return {WORKFLOW_HEADER: self.key}

    def chat(self, messages, *, context, **options):
        """Open a buffered or streaming Chat Completions response with async with."""
        if type(context) is not int or context <= 0:
            raise ValueError("Expected a positive context length.")
        payload = dict(model=self.body["model"], context=context, messages=messages, **options)
        return complete(self.session, payload, self, lease=self.headers[WORKFLOW_HEADER])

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
        self.renewal.cancel()
        with suppress(asyncio.CancelledError):
            await self.renewal
        # A lost close reply is safe to retry. Expiry is the final fallback
        # if the controller has lost connectivity or cannot finish cleanup.
        for _ in range(2):
            with suppress(ClientError, asyncio.TimeoutError):
                async with self.session.delete(f"{self.url}/{key}", headers=self.authorization, json=self.body,
                                               timeout=5, allow_redirects=False) as response:
                    if response.status < 500:
                        return


async def deployment(client, model, context, *, base_url="/v1", headers=None):
    async with client.get(base_url + "/deployments?resident_only=1", headers=headers, allow_redirects=False) as reply:
        if reply.status == 503:
            raise web.HTTPServiceUnavailable(headers={"Retry-After": reply.headers.get("Retry-After", "5")})
        if reply.status != 200:
            raise ValueError(f"Gateway readiness HTTP {reply.status}. Check access and retry later.")
        rows = (await reply.json())["data"]
    matches = [row for row in rows if row["model"] == model]
    if not matches:
        raise ValueError(f"Model alias {model!r} is absent from the gateway.")
    row = next((row for row in matches if row["context"] >= context), None)
    if row is None:
        largest = max(row["context"] for row in matches)
        raise ValueError(f"Model alias {model!r} has a maximum context of {largest} tokens. "
                         f"This session requests {context}.")
    if row.get("state") == "draining":
        raise web.HTTPServiceUnavailable()
    return row


@asynccontextmanager
async def complete(client, payload, workflow=None, *, lease=None):
    if workflow is not None and lease is None:
        lease = workflow.key
    capacity = _turn_capacity(client.connector) if workflow else nullcontext()
    async with capacity, _admit(client, payload, workflow, lease) as reply:
        yield reply


@asynccontextmanager
async def _admit(client, payload, workflow, lease):
    context = payload["context"]
    base_url = workflow.base_url if workflow else "/v1"
    auth = workflow.authorization if workflow else {}
    row = await deployment(client, payload["model"], context, base_url=base_url, headers=auth)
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
                if workflow is not None:
                    if (reply.content_type == "application/json"
                            and (await reply.json())["error"]["code"] == "workflow_conflict"):
                        raise ValueError("Another workflow holds the required capacity. Retry after it closes.")
                    raise ValueError("Workflow or qualification changed. Start a fresh batch.")
                raise ValueError("Allocation changed. Retry to refresh readiness.")
            if reply.status == 422:
                code = (await reply.json())["error"]["code"]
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
