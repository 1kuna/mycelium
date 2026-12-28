"""Attempt main for a project gateway. Only the local engine receives prompts."""
import asyncio
from collections import deque
from contextlib import suppress
import json
import os
from pathlib import Path
import signal
import ssl
import sys

from aiohttp import ClientError, ClientSession, ClientTimeout, WSServerHandshakeError, WSMsgType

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
QUALIFIED_TURN_PROTOCOL = "mycelium.qualified-turns.v4"
MODEL_MISMATCH_CLOSE = 4001

# The qualified GGUF engine owns its renderer, context and slot settings.
# Extra llama.cpp parameters can override these or the generation limit.
CHAT_FIELDS = frozenset("""
    model messages stream stream_options max_tokens max_completion_tokens
    tools tool_choice parallel_tool_calls response_format reasoning_effort
    temperature top_p seed stop frequency_penalty presence_penalty logit_bias
    n user
""".split())
TURN_REFUSALS = {
    "options": ("unsupported_feature", "use supported chat options and a single text completion"),
    "image": ("unsupported_feature", "send one inline PNG or JPEG data URL in a user message"),
    "limit": ("unsupported_feature", "supply one positive integer output limit"),
    "count": ("unsupported_feature", "the qualified engine could not count the rendered prompt"),
    "prompt": ("context_overflow", "the rendered prompt leaves no output room"),
    "output": ("context_overflow", "the output limit exceeds the remaining context"),
    "generation": ("unsupported_feature", "the qualified engine rejected the chat request"),
}


class TurnDeadline:
    """Use relative budgets across hosts and a monotonic clock on each."""

    def __init__(self, budget):
        self.clock = asyncio.get_running_loop().time
        self.grace = budget["grace_us"] / 1e6
        self.until = self.clock() + self.grace + budget["first_us"] / 1e6
        self.token_us = budget["token_us"]

    def allow_output(self, tokens, *, streaming=False):
        # A buffered response includes prefill. A stream has already delivered
        # its first event, so unused prefill time cannot extend generation.
        start = self.clock() if streaming else self.until
        self.until = start + self.grace + tokens * self.token_us / 1e6

    def remaining(self):
        remaining = self.until - self.clock()
        if remaining <= 0:
            raise asyncio.TimeoutError
        return remaining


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


async def qualified_count(session, engine, headers, body):
    if any(part.get("type") == "image_url" for m in body.get("messages", [])
           if isinstance(m.get("content"), list) for part in m["content"]):
        # Rendering placeholders as ordinary text undercounts the projected
        # image. Require the engine's multimodal counter, with the same body.
        async with session.post(engine + "/v1/chat/completions/input_tokens", headers=headers,
                                json=body, allow_redirects=False) as response:
            if response.status == 200:
                reply = await response.json()
                if isinstance(reply, dict) and reply.get("object") == "response.input_tokens":
                    n = reply.get("input_tokens")
                    if type(n) is int and n > 0:
                        return n
            return None
    async with session.post(engine + "/apply-template", headers=headers, json=body,
                            allow_redirects=False) as response:
        if response.status != 200:
            return None
        prompt = (await response.json())["prompt"]
        if not isinstance(prompt, str) or not prompt:
            return None
    async with session.post(engine + "/tokenize", headers=headers, allow_redirects=False,
                            json={"content": prompt, "add_special": True, "parse_special": True}) as response:
        if response.status != 200:
            return None
        tokens = (await response.json())["tokens"]
        if isinstance(tokens, list) and tokens and all(type(token) is int and token >= 0 for token in tokens):
            return len(tokens)


def output_limit(body):
    if (body.keys() - CHAT_FIELDS or ("n" in body and (type(body["n"]) is not int or body["n"] != 1))
            or ("stream" in body and type(body["stream"]) is not bool)
            or ("tools" in body and not isinstance(body["tools"], list))
            or ("reasoning_effort" in body and (not isinstance(body["reasoning_effort"], str)
                                                or not body["reasoning_effort"]))):
        return "options", None
    messages = body.get("messages")
    if not isinstance(messages, list) or not messages:
        return "options", None
    image = False
    for message in messages:
        if not isinstance(message, dict):
            return "options", None
        content = message.get("content")
        if isinstance(content, list):
            for part in content:
                if not isinstance(part, dict):
                    return "options", None
                if part.get("type") == "text" and isinstance(part.get("text"), str):
                    continue
                value = part.get("image_url")
                if (image or message.get("role") != "user" or part.get("type") != "image_url"
                        or part.keys() != {"type", "image_url"} or not isinstance(value, dict)
                        or value.keys() != {"url"} or not isinstance(value["url"], str)
                        or not value["url"].startswith(("data:image/png;base64,", "data:image/jpeg;base64,"))):
                    return "image", None
                image = True
        elif content is not None and not isinstance(content, str):
            return "options", None
    limits = [body[name] for name in ("max_tokens", "max_completion_tokens") if name in body]
    if not limits:
        return None, None
    if len(limits) != 1 or type(limits[0]) is not int or limits[0] <= 0:
        return "limit", None
    return None, limits[0]


async def qualified_body(session, engine, headers, body, context):
    refusal, limit = output_limit(body)
    if refusal:
        return refusal, None
    if limit is not None and limit >= context:
        return "output", None
    body = body.copy()
    body["cache_prompt"] = False
    body.pop("max_completion_tokens", None)
    if limit is not None:
        body["max_tokens"] = limit
    try:
        tokens = await qualified_count(session, engine, headers, body)
    except (ClientError, ValueError, KeyError, TypeError, RecursionError):
        return "count", None
    if tokens is None:
        return "count", None
    remaining = context - tokens
    if remaining <= 0:
        return "prompt", None
    if limit is not None and limit > remaining:
        return "output", None
    body["max_tokens"] = remaining if limit is None else limit
    return None, body


async def complete(session, ws, engine, headers, request, pool, *, qualified, stopping):
    request_id = request["id"]
    body = request["body"]
    turn = None
    try:
        deadline = None
        if qualified:
            context = request.get("context")
            if type(context) is not int or context < 1:
                await ws.send_json({"id": request_id, "error": True})
                return
            deadline = TurnDeadline(request["budget"])
            async with timeout(deadline.remaining()):
                refusal, body = await qualified_body(session, engine, headers, body, context)
                if request.get("cancel") or ws.closed:
                    return
                if refusal:
                    await ws.send_json({"id": request_id, "refusal": refusal})
                    return
                await ws.send_json({"id": request_id, "limit": body["max_tokens"]})
            if request.get("cancel") or ws.closed:
                return
            deadline.allow_output(body["max_tokens"])
        elif pool is not None:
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
        request["dispatched"] = True
        # The gateway checks the first event and decode separately. Bound
        # the entire exchange here, including blocked writes to the gateway.
        async with (
            timeout(deadline.remaining() if qualified else None),
            session.post(engine + "/v1/chat/completions", headers=headers, json=body,
                         allow_redirects=False) as response,
        ):
            # The GGUF endpoint has no per-turn cancellation receipt. A
            # closed client socket alone cannot prove the engine is idle.
            if not request.get("cancel") and not ws.closed:
                if response.status >= 500 or 300 <= response.status < 400:
                    await ws.send_json({"id": request_id, "error": True})
                    return
                if qualified and response.status != 200:
                    await ws.send_json({"id": request_id, "refusal": "generation"})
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
        if qualified and request.get("dispatched"):
            # A broken engine response leaves its occupancy unknowable.
            # Finish siblings, then let the worker retire this engine.
            stopping.set()
        if not ws.closed:
            async with timeout(deadline.grace if deadline else None):
                await ws.send_json({"id": request_id, "error": True})
    finally:
        if turn is not None:
            pool.release(turn)


async def relay(session, ws, engine, headers, stopping, *, qualified=False):
    active = {}
    reports = set()
    pool = None if qualified else Pool.load("engine.json", lambda: report())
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
        await asyncio.gather(*(task for _, task in active.values()), return_exceptions=True)
        await ws.close()

    async def forward(request):
        await complete(session, ws, engine, headers, request, pool, qualified=qualified, stopping=stopping)
        if request.get("cancel") and not ws.closed and not stopping.is_set():
            await ws.send_json({"id": request["id"], "cancelled": True})

    shutdown = asyncio.create_task(drain())
    try:
        async for message in ws:
            if message.type != WSMsgType.TEXT:
                break
            request = message.json()
            request_id = request["id"]
            if request.get("cancel"):
                if request_id in active and not active[request_id][1].done():
                    original, task = active[request_id]
                    if qualified:
                        original["cancel"] = True
                        if request.get("expired"):
                            if original.get("dispatched"):
                                stopping.set()
                            task.cancel()
                    else:
                        task.cancel()
                elif qualified and not stopping.is_set():
                    await ws.send_json({"id": request_id, "cancelled": True})
                continue
            if stopping.is_set():
                await ws.send_json({"id": request_id, "error": True})
                continue
            task = asyncio.create_task(forward(request))
            active[request_id] = request, task
            task.add_done_callback(lambda _, key=request_id: active.pop(key, None))
    finally:
        closing = True
        shutdown.cancel()
        pending_reports = tuple(reports)
        for task in pending_reports:
            task.cancel()
        remaining = []
        for request, task in active.values():
            remaining.append(task)
            if qualified:
                request["cancel"] = True
            else:
                task.cancel()
        # A reconnect must not advertise capacity from the previous socket.
        await asyncio.gather(shutdown, *remaining, *pending_reports, return_exceptions=True)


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
    protocols = (QUALIFIED_TURN_PROTOCOL,) if qualified else ()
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
    timeout = ClientTimeout(total=None if qualified else 1800, connect=1800)
    async with ClientSession(timeout=timeout, trust_env=False) as session:
        # A socket loss is not a command failure. Keep the same engine and
        # attempt until the worker requests a stop, even across gateway restarts.
        while not stopping.is_set():
            try:
                connecting = True
                async with session.ws_connect(url, ssl=tls, headers=gateway_headers, heartbeat=15,
                                              max_msg_size=16 << 20, protocols=protocols) as ws:
                    connecting = False
                    if qualified and ws.protocol != QUALIFIED_TURN_PROTOCOL:
                        raise RuntimeError("gateway does not support the qualified turn contract")
                    if disconnected:
                        notice("serving relay: gateway connection restored")
                        disconnected = False
                    delay = 0.25
                    await relay(session, ws, engine, headers, stopping, qualified=qualified)
                    if qualified and ws.close_code == MODEL_MISMATCH_CLOSE:
                        raise RuntimeError("qualified engine response contract failed")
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
    if sys.argv[2:3] == ["launch"]:
        asyncio.run(asyncio.wait_for(authorize_launch(sys.argv[1]), timeout=60))
        command = sys.argv[3:]
        os.execv(command[0], command)
    else:
        asyncio.run(main(sys.argv[1], qualified=sys.argv[2:] == ["qualified"]))
