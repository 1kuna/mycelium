"""Exercise HTTPS, real attempts and preemption with a disposable two-worker queue."""
import asyncio
import base64
from collections import Counter
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import socket
import ssl
import sys
import tempfile
import unittest
from unittest.mock import Mock
from urllib.parse import urlsplit


def engine(origin):
    """The fake worker stages this file as its loopback engine."""
    from aiohttp import ClientSession, web

    async def health(request):
        return web.Response(text="ready")

    async def chat(request):
        data = await request.json()
        job = os.environ["MYCE_JOB_ID"]
        text = data["messages"][0]["content"]
        if text == job:
            # Start an answer that can't finish before reclaim. The client
            # should only see the other worker's complete JSON response.
            response = web.StreamResponse(headers={"Content-Type": "application/json"})
            await response.prepare(request)
            await response.write(b'{"incomplete":')
            async with ClientSession() as client:
                async with client.post(origin + "/started", ssl=ssl.create_default_context(cafile="relay.crt")) as ack:
                    ack.raise_for_status()
            await asyncio.Future()
        if data.get("stream"):
            return web.Response(body=b'data: {"choices":[]}\n\ndata: [DONE]\n\n', content_type="text/event-stream")
        return web.json_response({"id": job, "choices": [{"message": {"role": "assistant", "content": text}}]})

    app = web.Application()
    app.router.add_get("/health", health)
    app.router.add_post("/v1/chat/completions", chat)
    web.run_app(app, host=socket.gethostbyname("localhost"), port=int(os.environ["MYCE_SIDECAR_PORT"]),
                access_log=None, shutdown_timeout=0.1)


@unittest.skipUnless(importlib.util.find_spec("aiohttp"), "install the serving extra")
class StartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_unready_set_is_released_even_if_the_queue_restarts(self):
        from aiohttp import web
        from mycelium.serving import Gateway

        client = Mock()
        client.submit.return_value = {"fan_out": {"children": ["one", "two"]}}
        client.cancel_submission.side_effect = [TimeoutError(), {}]
        gateway = Gateway(client, {"project": "fixture"}, "demo", "caller", "worker", 1, startup=0)
        with self.assertRaises(web.HTTPServiceUnavailable):
            await gateway.grow(2)
        self.assertFalse(gateway.published)
        self.assertEqual((await gateway.grow(2)).status, 503)
        client.submit.assert_called_once()
        await gateway.release()
        key = client.submit.call_args.args[0]["submission_key"]
        self.assertEqual([call.args for call in client.cancel_submission.call_args_list],
                         [("fixture", key), ("fixture", key)])

    def test_stage_lock_and_public_certificate_only(self):
        from mycelium.serving import prepare

        client = Mock()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "job.json")
            path.write_text(json.dumps({
                "project": "fixture", "environment": {"lock_file": "requirements.txt", "python": "3.12"},
                "run": {"sidecars": [{"name": "engine", "readiness": {"path": "/health"}}]},
            }))
            lock = Path(tmp, "requirements.txt")
            lock.write_text("aiohttp==3.14.5")
            fixtures = Path(__file__).parent / "fixtures"
            with self.assertRaises(ValueError):
                prepare(client, path, "https://localhost", fixtures / "transfer-key.pem", "worker")
            client.upload_file.assert_not_called()
            job = prepare(client, path, "https://localhost", fixtures / "transfer-cert.pem", "worker")
            self.assertEqual(base64.b64decode(job["environment"]["files"][lock.name]), lock.read_bytes())
            self.assertEqual(set(job["files"]), {"relay.py", "relay.crt", "relay.key"})


@unittest.skipUnless(os.environ.get("MYCE_TEST_SERVING") == "1", "requires myce dev --workers 2")
class ServingTests(unittest.IsolatedAsyncioTestCase):
    async def test_reclaim(self):
        from aiohttp import ClientSession, web
        from mycelium.serving import Client, Gateway, prepare

        client = Client(timeout=15)
        address = urlsplit(client.url)
        self.assertIn("MYCE_QUEUE", os.environ)
        self.assertEqual(address.scheme, "http")
        self.assertTrue(ipaddress.ip_address(address.hostname).is_loopback)
        sock = socket.socket()
        self.addCleanup(sock.close)
        sock.bind(("localhost", 0))
        origin = f"https://localhost:{sock.getsockname()[1]}"
        fixtures = Path(__file__).parent / "fixtures"
        cert = fixtures / "transfer-cert.pem"
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, fixtures / "transfer-key.pem")
        trust = ssl.create_default_context(cafile=str(cert))
        needs = {"platform": ["fake"], "memory_gb": 6, "host_memory_gb": 1}
        spec = {
            "project": "fixture", "name": "batched", "needs": needs,
            "inputs": {"engine.py": str(Path(__file__).resolve())},
            "run": {"command": [sys.executable], "sidecars": [{
                "name": "engine", "port": 0, "command": [sys.executable, "engine.py", origin],
                "readiness": {"path": "/health", "timeout": "30s"},
            }]},
        }
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "job.json")
            path.write_text(json.dumps(spec))
            job = await asyncio.to_thread(prepare, client, path, origin, cert, "worker")
        gateway = Gateway(client, job, "demo", "caller", "worker", slots=20, startup=30)
        started = asyncio.Event()

        async def mark_started(request):
            started.set()
            return web.Response()

        app = gateway.app()
        app.router.add_post("/started", mark_started)
        runner = web.AppRunner(app, handler_cancellation=True)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        await web.SockSite(runner, sock, ssl_context=tls).start()
        session = ClientSession()
        self.addAsyncCleanup(session.close)

        async def send(method, path, data=None, token="caller"):
            async with session.request(method, origin + path, json=data, ssl=trust,
                                       headers={"Authorization": "Bearer " + token}) as reply:
                if reply.content_type == "application/json":
                    return reply.status, await reply.json()
                return reply.status, await reply.text()

        def scale(**count):
            return send("PUT", "/v1/replicas", {"model": "demo", **count})

        def chat(text, stream=False):
            return send("POST", "/v1/chat/completions", {
                "model": "demo", "stream": stream, "messages": [{"role": "user", "content": text}],
            })

        self.assertEqual((await send("GET", "/v1/models", token="worker"))[0], 401)
        self.assertEqual((await send("GET", "/replica/test/1"))[0], 401)
        self.assertEqual((await send("GET", "/v1/models"))[1]["data"][0]["id"], "demo")
        self.assertEqual((await scale(replicas=True))[0], 400)
        status, refused = await scale(replicas=3)
        self.assertEqual(status, 409)
        self.assertEqual(refused["error"]["available"], 2)
        self.assertEqual(gateway.requested, 0)
        self.assertEqual((await chat("cold start"))[0], 200)
        self.assertEqual(gateway.requested, 1)
        self.assertEqual(await scale(agents=40), (200, {"model": "demo", "replicas": 2, "slots": 40}))
        self.assertEqual((await scale(replicas=2))[0], 200)
        self.assertEqual((await scale(replicas=3))[1]["error"]["available"], 2)
        replies = await asyncio.gather(*(chat(str(i)) for i in range(40)))
        for i, (status, reply) in enumerate(replies):
            self.assertEqual(status, 200)
            self.assertEqual(reply["choices"][0]["message"]["content"], str(i))
        counts = Counter(reply["id"] for _, reply in replies)
        self.assertEqual(set(counts), set(gateway.live()))
        self.assertEqual(len(counts), 2)
        self.assertTrue((await chat("stream", stream=True))[1].endswith("data: [DONE]\n\n"))

        selected = next(iter(gateway.live()))
        machine = (await asyncio.to_thread(client.get, selected))["machine"]
        pending = asyncio.create_task(chat(selected))
        self.addCleanup(pending.cancel)
        await asyncio.wait_for(started.wait(), timeout=10)
        production = await asyncio.to_thread(client.submit, {
            "project": "fixture", "name": "reclaim", "class": "production", "needs": needs,
            "advanced": {"pin": {"host": machine, "reason": "architecture: exercise one fake accelerator"}},
            "run": {"command": ["true"]},
        })
        status, retried = await asyncio.wait_for(pending, timeout=30)
        self.assertEqual(status, 200)
        self.assertNotEqual(retried["id"], selected)
        self.assertEqual(retried["choices"][0]["message"]["content"], selected)
        done = await asyncio.to_thread(client.wait, production["id"], timeout=40)
        self.assertEqual(done["state"], "succeeded")
        await asyncio.wait_for(gateway.ready(), timeout=30)
        self.assertEqual(gateway.live()[selected].attempt, 2)
        self.assertEqual(sorted(r.attempt for r in gateway.live().values()), [1, 2])
        self.assertEqual((await scale(replicas=0))[0], 200)
        self.assertEqual(gateway.live(), {})


if __name__ == "__main__":
    engine(sys.argv[1])
