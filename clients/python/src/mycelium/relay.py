"""Attempt main for a project gateway. Only the local engine receives prompts."""
import asyncio
from collections import deque
import json
import os
from pathlib import Path
import signal
import ssl
import sys

from aiohttp import ClientError, ClientSession, ClientTimeout, WSServerHandshakeError, WSMsgType


def gateway_tls(chain):
    # The operator supplies the exact leaf in the server's chain. Trust only
    # that certificate and still check the hostname and validity period.
    leaf, end, _ = chain.partition("-----END CERTIFICATE-----")
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    tls.load_verify_locations(cadata=leaf + end + "\n")
    tls.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
    return tls


# Draft and batch tokens beyond the counted ones.
MARGIN = 4096


class Turn:
    """The most a turn can occupy: its prompt plus the caller's own output
    limit, or the whole window when the caller set none."""

    def __init__(self, prompt, output, window):
        self.allowed = window if output is None else min(window, prompt + output)


class Pool:
    """Admit turns in arrival order while their tokens fit the shared KV pool.

    Each turn holds the most it can use, so the pool never fills and no turn
    is stopped for its length.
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
        return sum(turn.allowed for turn in self.turns)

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
            if ready.cancelled():
                self.waiting.popleft()
                continue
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


async def complete(session, ws, engine, headers, request, pool=None):
    request_id = request["id"]
    body = request["body"]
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
            turn = Turn(prompt, limit if isinstance(limit, int) and limit > 0 else None, pool.window)
            await pool.admit(turn)
        async with session.post(engine + "/v1/chat/completions", headers=headers,
                                json=body, allow_redirects=False) as response:
            if response.status >= 500 or 300 <= response.status < 400:
                await ws.send_json({"id": request_id, "error": True})
                return
            await ws.send_json({"id": request_id, "status": response.status,
                                "stream": response.content_type == "text/event-stream"})
            prefix = request_id.to_bytes(8, "big")
            async for chunk in response.content.iter_chunked(65536):
                await ws.send_bytes(prefix + chunk)
            await ws.send_json({"id": request_id, "done": True})
    except (ClientError, OSError, asyncio.TimeoutError, ValueError, KeyError):
        if not ws.closed:
            await ws.send_json({"id": request_id, "error": True})
    finally:
        if turn is not None:
            pool.release(turn)


async def relay(session, ws, engine, headers, stopping, *, qualified=False):
    active = {}
    pool = None if qualified else Pool.load("engine.json", lambda: report())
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


def gateway_identity():
    tls = gateway_tls(Path("relay.crt").read_text())
    headers = {"Authorization": "Bearer " + Path("relay.key").read_text().strip()}
    return tls, headers


def attempt_headers(headers):
    # Only the worker can supply this value. Do not pass it to the engine.
    proof = os.environ.pop("MYCE_ATTEMPT_PROOF", "")
    if not proof or proof == "required":
        raise RuntimeError("qualified serving requires a worker with launch proofs")
    return {**headers, "X-Mycelium-Attempt-Proof": proof}


async def authorize_launch(origin):
    tls, headers = gateway_identity()
    headers = attempt_headers(headers)
    job, attempt = os.environ["MYCE_JOB_ID"], os.environ["MYCE_ATTEMPT"]
    async with ClientSession(trust_env=False) as session:
        # The first worker report may follow the sidecar process start.
        while True:
            async with session.post(f"{origin}/replica/{job}/{attempt}/launch", ssl=tls, headers=headers,
                                    allow_redirects=False) as response:
                if response.status == 204:
                    return
                if response.status != 503 or (await response.json())["error"]["code"] != "attempt_proof_pending":
                    raise RuntimeError("qualified engine launch refused")
            await asyncio.sleep(0.5)


async def main(origin, *, qualified=False):
    tls, headers = gateway_identity()
    gateway_headers = attempt_headers(headers) if qualified else headers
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
                async with session.ws_connect(url, ssl=tls, headers=gateway_headers, heartbeat=15,
                                              max_msg_size=16 << 20) as ws:
                    connecting = False
                    delay = 0.25
                    await relay(session, ws, engine, headers, stopping, qualified=qualified)
            except WSServerHandshakeError as exc:
                if qualified and exc.status == 410:
                    raise RuntimeError("the qualified engine's launch session ended") from None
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
    if sys.argv[2:3] == ["launch"]:
        asyncio.run(asyncio.wait_for(authorize_launch(sys.argv[1]), timeout=60))
        command = sys.argv[3:]
        os.execv(command[0], command)
    else:
        asyncio.run(main(sys.argv[1], qualified=sys.argv[2:] == ["qualified"]))
