"""Attempt main for a project gateway. Only the local engine receives prompts."""
import asyncio
from collections import deque
import json
import os
from pathlib import Path
import signal
import ssl
import sys

from aiohttp import ClientError, ClientSession, ClientTimeout, WSMsgType


def gateway_tls(chain):
    # The operator supplies the exact leaf in the server's chain. Trust only
    # that certificate and still check the hostname and validity period.
    leaf, end, _ = chain.partition("-----END CERTIFICATE-----")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_verify_locations(cadata=leaf + end + "\n")
    tls.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
    return tls


# Output a streamed turn may use before its own timings show its length.
OUTPUT_TOKENS = 16384
# Draft and batch tokens beyond the counted ones.
MARGIN = 4096


class Turn:
    def __init__(self, prompt, output, window):
        self.prompt = prompt
        self.allowed = min(window, prompt + output)
        self.used = prompt
        self.task = None

    @property
    def reserved(self):
        return max(self.allowed, self.used + MARGIN)


class Pool:
    """Admit turns in arrival order while their tokens fit the shared KV pool.

    A full pool aborts every turn in the engine, so a turn that outgrows its
    allowance when nothing is left is the one stopped.
    """

    def __init__(self, tokens, window, parallel, changed=lambda: None):
        self.tokens = tokens - MARGIN
        self.window = window
        self.parallel = parallel
        self.turns = set()
        self.waiting = deque()
        self.changed = changed

    @classmethod
    def load(cls, path, changed=lambda: None):
        if not Path(path).exists():
            return None
        sized = json.loads(Path(path).read_text())
        return cls(sized["pool"], sized["window"], sized["parallel"], changed)

    def reserved(self):
        return sum(turn.reserved for turn in self.turns)

    async def admit(self, turn):
        ready = asyncio.get_running_loop().create_future()
        entry = (turn, ready)
        self.waiting.append(entry)
        self.wake()
        try:
            await ready
        except asyncio.CancelledError:
            if entry in self.waiting:
                self.waiting.remove(entry)
                self.wake()
            elif ready.done() and not ready.cancelled():
                self.release(turn)
            raise

    def wake(self):
        while self.waiting:
            turn, ready = self.waiting[0]
            if self.turns and (len(self.turns) >= self.parallel or self.reserved() + turn.allowed > self.tokens):
                break
            self.waiting.popleft()
            self.turns.add(turn)
            ready.set_result(None)
        self.changed()

    def release(self, turn):
        if turn in self.turns:
            self.turns.remove(turn)
            self.wake()

    def grow(self, turn, generated):
        turn.used = turn.prompt + generated
        if sum(t.used for t in self.turns) + MARGIN > self.tokens:
            over = max(self.turns, key=lambda t: t.used - t.allowed)
            if over.used > over.allowed and over.task:
                over.task.cancel()

    def load_frame(self):
        return {"load": {"serving": len(self.turns), "waiting": len(self.waiting)}}


async def count(session, engine, headers, body):
    """Exact prompt tokens from the engine's own template and tokenizer."""
    async with session.post(engine + "/apply-template", headers=headers, json=body) as response:
        if response.status != 200:
            return response.status, await response.read()
        prompt = (await response.json())["prompt"]
    async with session.post(engine + "/tokenize", headers=headers,
                            json={"content": prompt, "add_special": True}) as response:
        response.raise_for_status()
        return 200, len((await response.json())["tokens"])


def generated(buffer):
    """Read the newest completion count from complete SSE lines."""
    latest = None
    *lines, rest = buffer.split(b"\n")
    for line in lines:
        if line.startswith(b"data: {") and b'"timings"' in line:
            latest = json.loads(line[6:]).get("timings", {}).get("predicted_n", latest)
    return latest, rest


async def complete(session, ws, engine, headers, request, pool=None):
    request_id = request["id"]
    body = request["body"]
    streamed = body.get("stream") is True
    turn = None
    try:
        if pool is not None:
            status, prompt = await count(session, engine, headers, body)
            if status != 200:
                # The completion would refuse the same body.
                await ws.send_json({"id": request_id, "status": status, "stream": False})
                await ws.send_bytes(request_id.to_bytes(8, "big") + prompt)
                await ws.send_json({"id": request_id, "done": True})
                return
            limit = body.get("max_completion_tokens") or body.get("max_tokens")
            output = limit if isinstance(limit, int) and limit > 0 else (OUTPUT_TOKENS if streamed else pool.window)
            turn = Turn(prompt, output, pool.window)
            turn.task = asyncio.current_task()
            await pool.admit(turn)
            if streamed:
                body = dict(body, timings_per_token=True)
        async with session.post(engine + "/v1/chat/completions", headers=headers,
                                json=body, allow_redirects=False) as response:
            if response.status >= 500 or 300 <= response.status < 400:
                await ws.send_json({"id": request_id, "error": True})
                return
            await ws.send_json({"id": request_id, "status": response.status,
                                "stream": response.content_type == "text/event-stream"})
            prefix = request_id.to_bytes(8, "big")
            pending = b""
            async for chunk in response.content.iter_chunked(65536):
                if turn is not None and streamed:
                    tokens, pending = generated(pending + chunk)
                    if tokens is not None:
                        pool.grow(turn, tokens)
                await ws.send_bytes(prefix + chunk)
            await ws.send_json({"id": request_id, "done": True})
    except (ClientError, OSError, asyncio.TimeoutError, ValueError, KeyError):
        if not ws.closed:
            await ws.send_json({"id": request_id, "error": True})
    except asyncio.CancelledError:
        if turn is not None and turn in pool.turns and not ws.closed:
            # Stopped to keep the shared pool from overflowing.
            await ws.send_json({"id": request_id, "error": True})
        raise
    finally:
        if turn is not None:
            pool.release(turn)


async def relay(session, ws, engine, headers, stopping):
    active = {}
    pool = Pool.load("engine.json", lambda: report())
    sent = None

    def report():
        nonlocal sent
        frame = pool.load_frame()
        if frame != sent and not ws.closed:
            sent = frame
            asyncio.ensure_future(ws.send_json(frame))

    async def drain():
        await stopping.wait()
        # Keep reading cancellations while committed streams use their grace.
        await ws.send_json({"drain": True})
        await asyncio.gather(*active.values(), return_exceptions=True)
        await ws.close()

    shutdown = asyncio.create_task(drain())
    try:
        async for message in ws:
            if message.type != WSMsgType.TEXT:
                break
            request = message.json()
            request_id = request["id"]
            if request.get("cancel"):
                if request_id in active:
                    active[request_id].cancel()
                continue
            if stopping.is_set():
                await ws.send_json({"id": request_id, "error": True})
                continue
            task = asyncio.create_task(complete(session, ws, engine, headers, request, pool))
            active[request_id] = task
            task.add_done_callback(lambda _, key=request_id: active.pop(key, None))
    finally:
        remaining = [shutdown, *active.values()]
        for task in remaining:
            task.cancel()
        await asyncio.gather(*remaining, return_exceptions=True)


async def main(origin):
    tls = gateway_tls(Path("relay.crt").read_text())
    headers = {"Authorization": "Bearer " + Path("relay.key").read_text().strip()}
    engine = os.environ["MYCE_SIDECAR_ENGINE_URL"]
    job, attempt = os.environ["MYCE_JOB_ID"], os.environ["MYCE_ATTEMPT"]
    url = f"{origin}/replica/{job}/{attempt}"
    stopping = asyncio.Event()
    loop = asyncio.get_running_loop()
    main_task = asyncio.current_task()
    connecting = False

    def stop():
        stopping.set()
        if connecting:
            main_task.cancel()

    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop))
    delay = 0.25
    async with ClientSession(timeout=ClientTimeout(total=1800), trust_env=False) as session:
        # A socket loss is not a command failure. Keep the same engine and
        # attempt until the worker requests a stop, even across gateway restarts.
        while not stopping.is_set():
            try:
                connecting = True
                async with session.ws_connect(url, ssl=tls, headers=headers, heartbeat=15,
                                              max_msg_size=16 << 20) as ws:
                    connecting = False
                    delay = 0.25
                    await relay(session, ws, engine, headers, stopping)
            except (ClientError, OSError, asyncio.TimeoutError):
                pass
            except asyncio.CancelledError:
                if not stopping.is_set():
                    raise
            finally:
                connecting = False
            try:
                await asyncio.wait_for(stopping.wait(), timeout=delay)
            except asyncio.TimeoutError:
                delay = min(10, delay * 2)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
