"""Keep a shared chat model resident across an async workflow's dispatches."""
import asyncio
from contextlib import suppress

from aiohttp import ClientError


class Workflow:
    """Use an aiohttp session for lease control and pass headers to OpenAI calls."""

    def __init__(self, session, base_url, api_key, model):
        self.session = session
        self.url = base_url.rstrip("/") + "/workflows"
        self.authorization = {"Authorization": "Bearer " + api_key}
        self.body = {"model": model}
        self.key = None
        self.deadline = 0

    @property
    def headers(self):
        if self.key is None or asyncio.get_running_loop().time() >= self.deadline:
            raise RuntimeError("workflow scope closed or expired")
        return {"X-Mycelium-Workflow": self.key}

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
