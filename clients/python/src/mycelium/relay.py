"""Attempt main for a project gateway. Only the local engine receives prompts."""
import asyncio
from base64 import b64decode
from collections import deque
from contextlib import suppress
import json
import os
from pathlib import Path
import signal
import ssl
import sys

from aiohttp import ClientError, ClientSession, ClientTimeout, WSMsgType

try:
    from asyncio import timeout
except ImportError:  # aiohttp on Python 3.10
    from async_timeout import timeout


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
IMAGE_UNSUPPORTED = "This model does not support image input."
INLINE_IMAGES = "Send images as base64 image data URLs."
BROKEN_IMAGE = "The model could not read the image. Re-encode it and try again."


def media_parts(body):
    messages = body.get("messages")
    if not isinstance(messages, list):
        return
    for message in messages:
        content = message.get("content") if isinstance(message, dict) else None
        if isinstance(content, list):
            yield from (part for part in content if isinstance(part, dict))


def has_image(body):
    return any(part.get("type") == "image_url" for part in media_parts(body))


def invalid_media(body):
    for part in media_parts(body):
        kind = part.get("type")
        if kind in ("input_audio", "input_video", "video_url"):
            return "unsupported_media", "This gateway accepts text and inline images."
        if kind == "image_url":
            image = part.get("image_url")
            url = image.get("url") if isinstance(image, dict) else None
            if isinstance(url, str):
                header, _, data = url.partition(",")
                if (header.startswith("data:image/") and header.endswith(";base64")
                        and data and len(data) % 4 == 0 and not data.endswith("===")):
                    try:
                        b64decode(data, validate=True)
                    except ValueError:
                        pass
                    else:
                        continue
            return "invalid_image", INLINE_IMAGES


def image_error(code, message):
    return json.dumps({"error": {"code": code, "message": message}}).encode()


def image_decode_failed(payload):
    try:
        reply = json.loads(payload)
    except ValueError:
        return False
    error = reply.get("error") if isinstance(reply, dict) else None
    return isinstance(error, dict) and error.get("message") == "Failed to load image or audio file"


async def send_result(ws, request_id, status, payload):
    await ws.send_json({"id": request_id, "status": status, "stream": False})
    await ws.send_bytes(request_id.to_bytes(8, "big") + payload)
    await ws.send_json({"id": request_id, "done": True})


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


async def count_image(session, engine, headers, body, pool):
    async with session.get(engine + "/props", headers=headers, allow_redirects=False) as response:
        if response.status == 200 and response.content_type == "application/json":
            if (await response.json()).get("modalities", {}).get("vision") is not True:
                return 422, image_error("image_unsupported", IMAGE_UNSUPPORTED)
        else:
            return 422, image_error("image_unsupported", IMAGE_UNSUPPORTED)
    if pool is None:
        return 200, None
    # The regular renderer returns a media placeholder, not the image's
    # token count. Use the native counter with the same body.
    async with session.post(engine + "/v1/chat/completions/input_tokens", headers=headers, json=body,
                            allow_redirects=False) as response:
        if response.status != 200:
            payload = await response.read()
            if response.status == 500 and image_decode_failed(payload):
                return 400, image_error("invalid_image", BROKEN_IMAGE)
            return response.status, payload
        reply = await response.json()
        tokens = reply.get("input_tokens")
        if reply.get("object") == "response.input_tokens" and type(tokens) is int and tokens > 0:
            return 200, tokens
        return 422, image_error("invalid_image", "The engine could not count this image prompt.")


async def complete(session, ws, engine, headers, request, pool):
    request_id = request["id"]
    body = request["body"]
    turn = None
    vision = has_image(body)
    try:
        if problem := invalid_media(body):
            status, prompt = 400, image_error(*problem)
        elif vision:
            status, prompt = await count_image(session, engine, headers, body, pool)
        elif pool is not None:
            status, prompt = await count(session, engine, headers, body)
        else:
            status, prompt = 200, None
        if status != 200:
            # The completion would refuse the same body.
            await send_result(ws, request_id, status, prompt)
            return
        if pool is not None:
            limit = body.get("max_completion_tokens") or body.get("max_tokens")
            turn = Turn(prompt, limit if isinstance(limit, int) and limit > 0 else None, pool.window)
            await pool.admit(turn)
        async with session.post(engine + "/v1/chat/completions", headers=headers, json=body,
                                allow_redirects=False) as response:
            # The GGUF endpoint has no per-turn cancellation receipt. A
            # closed client socket alone cannot prove the engine is idle.
            if not request.get("cancel") and not ws.closed:
                if vision and response.status == 500 and image_decode_failed(await response.read()):
                    await send_result(ws, request_id, 400, image_error("invalid_image", BROKEN_IMAGE))
                    return
                if response.status >= 500 or 300 <= response.status < 400:
                    await ws.send_json({"id": request_id, "error": True})
                    return
                await ws.send_json({"id": request_id, "status": response.status,
                                    "stream": response.content_type == "text/event-stream"})
            prefix = request_id.to_bytes(8, "big")
            async for chunk in response.content.iter_chunked(65536):
                if not request.get("cancel") and not ws.closed:
                    await ws.send_bytes(prefix + chunk)
            if not request.get("cancel") and not ws.closed:
                await ws.send_json({"id": request_id, "done": True})
    except (ClientError, OSError, asyncio.TimeoutError, ValueError, KeyError):
        if not ws.closed:
            await ws.send_json({"id": request_id, "error": True})
    finally:
        if turn is not None:
            pool.release(turn)


async def relay(session, ws, engine, headers, stopping):
    active = {}
    reports = set()
    pool = Pool.load("engine.json", lambda: report())
    sent = None
    closing = False

    def report():
        nonlocal sent
        frame = pool.load_frame()
        if frame != sent and not closing and not ws.closed:
            sent = frame
            task = asyncio.create_task(ws.send_json(frame))
            reports.add(task)
            task.add_done_callback(reports.discard)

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
                if task := active.get(request_id):
                    task.cancel()
                continue
            if stopping.is_set():
                await ws.send_json({"id": request_id, "error": True})
                continue
            task = asyncio.create_task(complete(session, ws, engine, headers, request, pool))
            active[request_id] = task
            task.add_done_callback(lambda _, key=request_id: active.pop(key, None))
    finally:
        closing = True
        shutdown.cancel()
        pending_reports = tuple(reports)
        for task in pending_reports:
            task.cancel()
        remaining = tuple(active.values())
        for task in remaining:
            task.cancel()
        # A reconnect must not advertise capacity from the previous socket.
        await asyncio.gather(shutdown, *remaining, *pending_reports, return_exceptions=True)


def gateway_identity():
    tls = gateway_tls(Path("relay.crt").read_text())
    headers = {"Authorization": "Bearer " + Path("relay.key").read_text().strip()}
    return tls, headers


async def main(origin):
    tls, headers = gateway_identity()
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

    def notice(message):
        with suppress(OSError, ValueError):  # stderr is advisory
            print(message, file=sys.stderr)

    signal.signal(signal.SIGTERM, lambda *_: loop.call_soon_threadsafe(stop))
    delay = 0.25
    disconnected = False
    timeout = ClientTimeout(total=1800, connect=1800)
    async with ClientSession(timeout=timeout, trust_env=False) as session:
        # A socket loss is not a command failure. Keep the same engine and
        # attempt until the worker requests a stop, even across gateway restarts.
        while not stopping.is_set():
            try:
                connecting = True
                async with session.ws_connect(url, ssl=tls, headers=headers, heartbeat=15,
                                              max_msg_size=16 << 20) as ws:
                    connecting = False
                    if disconnected:
                        notice("serving relay: gateway connection restored")
                        disconnected = False
                    delay = 0.25
                    await relay(session, ws, engine, headers, stopping)
            except (ClientError, OSError, asyncio.TimeoutError):
                pass
            except asyncio.CancelledError:
                if not stopping.is_set():
                    raise
            finally:
                connecting = False
            if stopping.is_set():
                break
            if not disconnected:
                notice("serving relay: gateway unavailable, retrying")
                disconnected = True
            try:
                await asyncio.wait_for(stopping.wait(), timeout=delay)
            except asyncio.TimeoutError:
                delay = min(10, delay * 2)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
