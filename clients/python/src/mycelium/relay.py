"""Attempt main for a project gateway. Only the local engine receives prompts."""
import asyncio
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


async def complete(session, ws, engine, headers, request):
    request_id = request["id"]
    try:
        async with session.post(engine + "/v1/chat/completions", headers=headers,
                                json=request["body"], allow_redirects=False) as response:
            if response.status >= 500 or 300 <= response.status < 400:
                await ws.send_json({"id": request_id, "error": True})
                return
            await ws.send_json({"id": request_id, "status": response.status,
                                "stream": response.content_type == "text/event-stream"})
            prefix = request_id.to_bytes(8, "big")
            async for chunk in response.content.iter_chunked(65536):
                await ws.send_bytes(prefix + chunk)
            await ws.send_json({"id": request_id, "done": True})
    except (ClientError, OSError, asyncio.TimeoutError):
        if not ws.closed:
            await ws.send_json({"id": request_id, "error": True})


async def relay(session, ws, engine, headers, stopping):
    active = {}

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
            task = asyncio.create_task(complete(session, ws, engine, headers, request))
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
