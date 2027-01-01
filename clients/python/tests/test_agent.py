"""Exercise the local Codex provider against a disposable gateway."""
import asyncio
from contextlib import redirect_stderr
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import signal
import ssl
import subprocess
import sys
import tempfile
import unittest


@unittest.skipUnless(importlib.util.find_spec("tomli_w") and importlib.util.find_spec("aiohttp"),
                     "install the agent extra")
class AgentTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium import agent

        self.row = dict(model=agent.MODEL, context=272000, resident_allocation="first")
        self.rows = [self.row]
        self.calls = []
        self.status = 200
        self.conflict = None
        self.reply_model = None
        self.leases = []
        self.lease_seconds = 120
        self.renewal_reply = None
        self.renewed = asyncio.Event()
        self.lookups = 0
        self.checking = asyncio.Event()
        self.ready = asyncio.Event()
        self.ready.set()
        self.scope_ids = []
        self.waits = []
        self.function = dict(name="mcp__catalog__find", arguments='{"id": 3}')
        self.content = ""
        self.frames = asyncio.Queue()

        async def ready(request):
            self.assertEqual(request.query["resident_only"], "1")
            self.lookups += 1
            self.checking.set()
            await self.ready.wait()
            return web.json_response({"data": self.rows})

        async def lease(request):
            self.assertEqual(request.headers["Authorization"], "Bearer fixture-caller")
            self.assertEqual(await request.json(), {"model": self.row["model"]})
            self.leases.append(request.method)
            if request.method == "DELETE":
                return web.Response(status=204)
            if request.method == "PUT":
                self.renewed.set()
                if self.renewal_reply is not None:
                    return web.json_response(self.renewal_reply)
            key = "batch" if self.leases.count("POST") == 1 else "next"
            return web.json_response(dict(id=key, expires_in=self.lease_seconds))

        async def chat(request):
            payload = await request.json()
            self.waits.append(request.headers.get("Prefer"))
            if scope := request.headers.get("X-Mycelium-Workflow"):
                self.assertEqual(request.headers["Authorization"], "Bearer fixture-caller")
                self.scope_ids.append(scope)
                if len(self.scope_ids) == 1:
                    return web.Response(status=503, headers={"Retry-After": "1", "X-Mycelium-Admission": "waiting"})
            self.calls.append((request.headers.get("X-Mycelium-Resident-Only"), payload))
            if hasattr(self, "on_chat"):
                return await self.on_chat(request, payload)
            if self.status in (409, 422) and self.conflict:
                return web.json_response({"error": self.conflict}, status=self.status)
            if self.status != 200:
                return web.Response(status=self.status, headers={"Location": "/redirect"})
            if payload.get("stream"):
                reply = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
                await reply.prepare(request)
                while (frame := await self.frames.get()) is not None:
                    await reply.write(frame)
                return reply
            choice = dict(finish_reason="tool_calls", message=dict(content=self.content,
                                                                   tool_calls=[dict(function=self.function)]))
            return web.json_response(dict(model=self.reply_model or payload["model"], choices=[choice],
                                          usage=dict(prompt_tokens=60, completion_tokens=7, total_tokens=67)))

        gateway = web.Application()
        gateway.router.add_get("/v1/deployments", ready)
        gateway.router.add_post("/v1/workflows", lease)
        gateway.router.add_put("/v1/workflows/{key}", lease)
        gateway.router.add_delete("/v1/workflows/{key}", lease)
        gateway.router.add_post("/v1/chat/completions", chat)
        self.gateway = gateway
        client = TestClient(TestServer(gateway))
        await client.start_server()
        self.upstream = client
        self.base_url = str(client.make_url("/v1"))
        self.addAsyncCleanup(client.close)
        app = web.Application()
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        app.router.add_post("/v1/responses", agent.endpoint(client, "session"))
        app.router.add_post("/alternate", agent.endpoint(client, "session", "local/Other", 64000))
        self.provider = TestClient(TestServer(app))
        await self.provider.start_server()
        self.addAsyncCleanup(self.provider.close)
        self.headers = {"Authorization": "Bearer session"}
        tool = dict(type="function", name="find", description="Find by ID", parameters={"type": "object"})
        self.body = dict(model=agent.MODEL, reasoning=dict(effort="high"),
                         tools=[dict(type="namespace", name="mcp__catalog", tools=[tool])],
                         input=[dict(type="message", role="user", content=[dict(text="Find 3")])])

    async def send(self, path="/v1/responses"):
        return await self.provider.post(path, json=self.body, headers=self.headers)

    async def tool_call(self):
        reply = await self.send()
        self.assertEqual(reply.status, 200)
        return json.loads((await reply.text()).splitlines()[1].removeprefix("data: "))["item"]

    async def test_live_tool_schema_and_fresh_allocation(self):
        from mycelium import agent

        call = await self.tool_call()
        self.assertEqual((call["namespace"], call["name"]), ("mcp__catalog", "find"))
        self.row["resident_allocation"] = "second"
        self.body["input"].extend([call, dict(type="function_call_output", call_id=call["call_id"], output="found")])
        self.assertEqual((await self.send()).status, 200)
        self.assertEqual([pin for pin, _ in self.calls], ["first", "second"])
        payload = self.calls[1][1]
        self.assertEqual((payload["model"], payload["context"]), (agent.MODEL, agent.CONTEXT))
        self.assertEqual(payload["reasoning_effort"], "high")
        self.assertEqual(payload["tools"][0]["function"]["description"].strip(), "Find by ID")
        self.assertEqual(payload["messages"][-1]["tool_call_id"], call["call_id"])

    async def test_each_turn_selects_its_own_effort(self):
        for effort, expected in (("none", "none"), ("minimal", "low"), ("low", "low"),
                                 ("medium", "high"), ("high", "high"), ("xhigh", "xhigh"),
                                 ("max", "xhigh"), ("ultra", "xhigh")):
            with self.subTest(effort=effort):
                self.body["reasoning"]["effort"] = effort
                with redirect_stderr(io.StringIO()) as notices:
                    self.assertEqual((await self.send()).status, 200)
                self.assertEqual(self.calls[-1][1]["reasoning_effort"], expected)
                if effort != expected:
                    self.assertIn(f"{effort} to {expected}", notices.getvalue())
        del self.body["reasoning"]
        self.assertEqual((await self.send()).status, 200)
        self.assertNotIn("reasoning_effort", self.calls[-1][1])
        self.body["reasoning"] = dict(effort="unknown")
        self.calls.clear()
        self.assertEqual((await self.send()).status, 400)
        self.assertFalse(self.calls)

    def test_override_accepts_only_effort(self):
        from argparse import ArgumentTypeError
        from mycelium import agent

        for value in ('sandbox_mode="workspace-write"', 'model_reasoning_effort=unknown',
                      'model_reasoning_effort="high"\napproval_policy="never"'):
            with self.assertRaises(ArgumentTypeError):
                agent.effort_override(value)

    def test_session_window_needs_joint_tool_and_effort_coverage(self):
        from mycelium import agent

        row = dict(context=128000)
        self.assertEqual(agent.session_window(row, None), 128000)
        row["coverage"] = [dict(features=["chat", "stream", "tools"], context=64000),
                           dict(features=["chat", "stream", "reasoning-high"], context=128000)]
        effort = agent.effort_override("model_reasoning_effort=high")
        with self.assertRaisesRegex(ValueError, "reasoning-high.*tools"):
            agent.session_window(row, effort)
        row["coverage"].append(dict(features=["chat", "tools", "stream", "reasoning-high"], context=32000))
        self.assertEqual(agent.session_window(row, effort), 32000)
        # Codex can inherit high effort from a trusted project, even when no
        # launcher flag chose it. The same session can change effort later.
        self.assertEqual(agent.session_window(row, None), 32000)
        row["coverage"].append(dict(features=["chat", "tools", "stream", "reasoning-high"], context=96000))
        self.assertEqual(agent.session_window(row, None), 96000)

    async def test_only_codex_limits_output(self):
        from mycelium import agent

        self.row["max_output_tokens"] = 16000  # A deployment never caps reasoning or output.
        for requested, expected in ((None, None), (32000, 32000), (500000, agent.CONTEXT)):
            with self.subTest(requested=requested):
                self.body["max_output_tokens"] = requested
                self.assertEqual((await self.send()).status, 200)
                payload = self.calls[-1][1]
                if expected is None:
                    self.assertNotIn("max_tokens", payload)
                else:
                    self.assertEqual(payload["max_tokens"], expected)

    async def test_invalid_output_limit_never_becomes_unbounded(self):
        for limit in (0, -1, True, "100"):
            self.body["max_output_tokens"] = limit
            self.assertEqual((await self.send()).status, 400)
        self.assertFalse(self.calls)

    async def test_commentary_precedes_call(self):
        self.content = "Checking the catalog."
        reply = await self.send()
        events = [json.loads(line[6:]) for line in (await reply.text()).splitlines() if line.startswith("data: ")]
        message, call = events[-1]["response"]["output"]
        self.assertEqual(message["content"][0]["text"], self.content)
        self.assertEqual(call["type"], "function_call")

    async def test_stream_delivers_each_delta_before_next_input(self):
        from mycelium import agent

        self.body["stream"] = True
        reply = await self.send()
        self.assertTrue(self.calls[0][1]["stream"])
        self.assertTrue(self.calls[0][1]["stream_options"]["include_usage"])

        async def receive(kind):
            while line := await asyncio.wait_for(reply.content.readline(), 2):
                if line.startswith(b"data: "):
                    event = json.loads(line[6:])
                    if event["type"] == "response." + kind:
                        return event
            self.fail("stream ended before " + kind)

        def send(delta, finish=None):
            chunk = dict(model=agent.MODEL, choices=[dict(delta=delta, finish_reason=finish)])
            data = ("data: " + json.dumps(chunk, ensure_ascii=False) + "\r\n\r\n").encode()
            self.frames.put_nowait(data[:8])
            self.frames.put_nowait(data[8:])

        send(dict(reasoning_content="first"))
        self.assertEqual((await receive("reasoning_text.delta"))["delta"], "first")
        send(dict(content="Checking…"))
        self.assertEqual((await receive("output_text.delta"))["delta"], "Checking…")
        send(dict(tool_calls=[dict(index=0, function=dict(name=self.function["name"], arguments='{"id":'))]))
        self.assertEqual((await receive("function_call_arguments.delta"))["delta"], '{"id":')
        send(dict(tool_calls=[dict(index=0, function=dict(arguments=" 3}"))]))
        self.assertEqual((await receive("function_call_arguments.delta"))["delta"], " 3}")
        send({}, "tool_calls")
        self.frames.put_nowait(b'data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4}}\n\n')
        self.frames.put_nowait(b"data: [DONE]\n\n")
        self.frames.put_nowait(None)
        response = (await receive("completed"))["response"]
        self.assertEqual(response["usage"]["total_tokens"], 7)
        self.assertEqual([item["type"] for item in response["output"]], ["reasoning", "message", "function_call"])
        self.assertEqual(response["output"][-1]["arguments"], '{"id": 3}')

    async def test_stream_accepts_large_event_split_across_chunks(self):
        from mycelium import agent

        self.body["stream"] = True
        content = "é" * (300 * 1024)
        arguments = json.dumps(dict(text=content), ensure_ascii=False)
        function = dict(name=self.function["name"], arguments=arguments)
        choice = dict(delta=dict(tool_calls=[dict(index=0, function=function)]), finish_reason="tool_calls")
        chunk = json.dumps(dict(model=agent.MODEL, choices=[choice]), ensure_ascii=False)
        frame = f"data: {chunk}\r\n\r\ndata: [DONE]\r\n\r\n".encode()
        # Split both a UTF-8 code point and an event delimiter.
        split = frame.index("é".encode()) + 1
        for part in (frame[:split], frame[split:-3], frame[-3:], None):
            self.frames.put_nowait(part)

        reply = await self.send()
        events = [json.loads(line[6:]) for line in (await reply.text()).splitlines() if line.startswith("data: ")]
        self.assertEqual(events[-1]["type"], "response.completed")
        call, = events[-1]["response"]["output"]
        self.assertEqual(call["arguments"], arguments)

    async def test_stream_accepts_final_carriage_return(self):
        from mycelium import agent

        self.body["stream"] = True
        delta = dict(tool_calls=[dict(index=0, function=self.function)])
        chunk = dict(model=agent.MODEL, choices=[dict(delta=delta, finish_reason="tool_calls")])
        self.frames.put_nowait(("data: " + json.dumps(chunk) + "\r\n\r\n").encode())
        self.frames.put_nowait(b"data: [DONE]\r\n")
        self.frames.put_nowait(b"\r")
        self.frames.put_nowait(None)
        reply = await self.send()
        events = [json.loads(line[6:]) for line in (await reply.text()).splitlines() if line.startswith("data: ")]
        self.assertEqual(events[-1]["type"], "response.completed")
        call, = events[-1]["response"]["output"]
        self.assertEqual(call["arguments"], self.function["arguments"])

    async def test_stream_keeps_text_between_and_after_calls(self):
        from mycelium import agent

        self.body["stream"] = True
        for sequence in (["A", 1, "B"], ["A", 1, "B", 2, "C"], ["A", 1, 2, "B"]):
            with self.subTest(sequence=sequence):
                for part in sequence:
                    if isinstance(part, int):
                        function = dict(name=self.function["name"], arguments=json.dumps({"id": part}))
                        delta = dict(tool_calls=[dict(index=part - 1, function=function)])
                    else:
                        delta = dict(content=part)
                    chunk = dict(model=agent.MODEL, choices=[dict(delta=delta)])
                    self.frames.put_nowait(("data: " + json.dumps(chunk) + "\n\n").encode())
                finish = dict(model=agent.MODEL, choices=[dict(delta={}, finish_reason="tool_calls")])
                self.frames.put_nowait(("data: " + json.dumps(finish) + "\n\ndata: [DONE]\n\n").encode())
                self.frames.put_nowait(None)
                reply = await self.send()
                events = [json.loads(line[6:]) for line in (await reply.text()).splitlines() if line.startswith("data: ")]
                output = events[-1]["response"]["output"]
                self.assertEqual([item["content"][0]["text"] if item["type"] == "message"
                                  else json.loads(item["arguments"])["id"] for item in output], sequence)
                for kind in ("response.output_item.added", "response.output_item.done"):
                    items = [event for event in events if event["type"] == kind]
                    self.assertEqual([event["output_index"] for event in items], list(range(len(sequence))))
                    self.assertEqual([event["item"]["id"] for event in items], [item["id"] for item in output])

    async def test_length_limit_never_commits_a_truncated_call(self):
        from mycelium import agent

        self.body["stream"] = True
        function = dict(name=self.function["name"], arguments='{"id":')
        delta = dict(tool_calls=[dict(index=0, function=function)])
        chunk = dict(model=agent.MODEL, choices=[dict(delta=delta, finish_reason="length")])
        # The engine's rendered prompt leaves just enough room to start a call.
        self.body["input"][0]["content"][0]["text"] = " a" * (self.row["context"] - 128)
        usage = dict(prompt_tokens=self.row["context"] - 12, completion_tokens=12,
                     total_tokens=self.row["context"])
        for frame in (chunk, dict(choices=[], usage=usage)):
            self.frames.put_nowait(("data: " + json.dumps(frame) + "\n\n").encode())
        self.frames.put_nowait(b"data: [DONE]\n\n")
        self.frames.put_nowait(None)
        events = await (await self.send()).text()
        last = json.loads(events.rstrip().splitlines()[-1].removeprefix("data: "))
        self.assertEqual(last["type"], "response.incomplete")
        self.assertEqual(last["response"]["incomplete_details"]["reason"], "max_output_tokens")
        self.assertNotIn("max_tokens", self.calls[0][1])
        self.assertEqual(last["response"]["usage"]["output_tokens"], 12)
        self.assertEqual(last["response"]["output"], [])
        self.assertNotIn("response.output_item.done", events)
        self.assertNotIn("response.completed", events)
        self.assertEqual(len(self.calls), 1)

    async def test_partial_stream_never_dispatches_tools(self):
        from mycelium import agent

        self.body["stream"] = True
        delta = dict(tool_calls=[dict(index=0, function=self.function)])
        chunk = dict(model=agent.MODEL, choices=[dict(delta=delta, finish_reason="tool_calls")])
        for failure, code in ((b'data: {"error":{"message":"private detail"}}\n\n', "gateway_error"),
                              (b"data: invalid\n\n", "invalid_response"), (b"", "incomplete_stream")):
            self.frames.put_nowait(("data: " + json.dumps(chunk) + "\n\n").encode() + failure)
            self.frames.put_nowait(None)
            events = await (await self.send()).text()
            self.assertIn("response.failed", events)
            last = json.loads(events.rstrip().splitlines()[-1].removeprefix("data: "))
            self.assertEqual(last["response"]["error"]["code"], code)
            self.assertNotIn("private detail", events)
            self.assertNotIn("response.completed", events)
            self.assertNotIn("response.output_item.done", events)

    async def test_conflicting_stream_identity_never_dispatches_tools(self):
        from mycelium import agent

        def frame(call_id, name, arguments, finish=None):
            call = dict(index=0, id=call_id, function=dict(name=name, arguments=arguments))
            choice = dict(delta=dict(tool_calls=[call]), finish_reason=finish)
            return "data: " + json.dumps(dict(model=agent.MODEL, choices=[choice])) + "\n\n"

        self.body["stream"] = True
        first = frame("first", self.function["name"], '{"id":')
        for call_id, name in (("second", self.function["name"]), ("first", "other"), ("second", "other")):
            with self.subTest(call_id=call_id, name=name):
                last = frame(call_id, name, "3}", "tool_calls")
                self.frames.put_nowait((first + last + "data: [DONE]\n\n").encode())
                self.frames.put_nowait(None)
                events = await (await self.send()).text()
                self.assertIn("response.failed", events)
                self.assertNotIn("response.output_item.done", events)
                self.assertNotIn("response.completed", events)

    async def test_deferred_discovery(self):
        deferred = self.body["tools"]
        self.body["tools"] = [dict(type="tool_search", execution="client", parameters=dict(type="object"))]
        self.function = dict(name="tool_search", arguments='{"query": "catalog"}')
        search = await self.tool_call()
        self.assertEqual(search["type"], "tool_search_call")
        self.assertEqual(search["arguments"], dict(query="catalog"))
        self.body["input"].extend([search, dict(type="tool_search_output", call_id=search["call_id"],
                                                tools=deferred)])
        self.function = dict(name="mcp__catalog__find", arguments='{"id": 3}')
        self.assertEqual((await self.tool_call())["namespace"], "mcp__catalog")
        self.assertEqual(self.calls[1][1]["tools"][1]["function"]["name"], "mcp__catalog__find")

    def test_isolated_profile_preserves_approval_rules(self):
        from mycelium import agent

        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            home = source / "isolated"
            home.mkdir()
            original = source / "config.toml"
            settings = ('[mcp_servers.catalog]\ncommand="catalog"\ndefault_tools_approval_mode="prompt"\n'
                        '[mcp_servers.other]\ncommand="other"\n')
            original.write_text(settings)
            auth_file = home / "token"
            agent.configure(home, source, ["catalog"], "http://localhost", auth_file)
            model, = json.loads((home / "models.json").read_text())["models"]
            self.assertEqual((model["slug"], model["context_window"]), (agent.MODEL, agent.CONTEXT))
            self.assertEqual(model["base_instructions"], "You are Codex running on the shared local model.")
            self.assertNotIn("default_reasoning_level", model)
            self.assertEqual([level["effort"] for level in model["supported_reasoning_levels"]], list(agent.EFFORTS))
            config = agent.tomllib.loads((home / "config.toml").read_text())
            provider, = config["model_providers"].values()
            self.assertEqual(provider["auth"]["args"], [str(auth_file)])
            self.assertEqual(provider["stream_idle_timeout_ms"], agent.REQUEST_SECONDS * 1000)
            self.assertEqual(original.read_text(), settings)
            self.assertEqual(list(config["mcp_servers"]), ["catalog"])
            self.assertEqual(config["mcp_servers"]["catalog"]["default_tools_approval_mode"], "prompt")
            self.assertEqual(set(config), {"mcp_servers", "model_providers"})
            flags = agent.configure(home, source, ["catalog"], "http://localhost", auth_file, "local/Other", 64000,
                                    max_turn_seconds=4800)
            provider, = agent.tomllib.loads((home / "config.toml").read_text())["model_providers"].values()
            self.assertEqual(provider["stream_idle_timeout_ms"], (agent.REQUEST_SECONDS + 4800) * 1000)
            model, = json.loads((home / "models.json").read_text())["models"]
            self.assertEqual((model["slug"], model["context_window"]), ("local/Other", 64000))
            self.assertIn("model_context_window=64000", flags)
            self.assertEqual([level["description"] for level in model["supported_reasoning_levels"]],
                             [effort.title() for effort in agent.EFFORTS])

    def install_caller(self, home, port):
        path = home / ".config/myce/caller.json"
        path.parent.mkdir(parents=True)
        shutil.copyfile(self.root / "root.pem", path.parent / "gateway.pem")
        path.write_text(json.dumps(dict(origin=f"https://localhost:{port}/", cert="gateway.pem")))
        path.chmod(0o600)
        key = path.with_name("caller.token")
        key.write_text("fixture-caller\n")
        key.chmod(0o600)
        return path

    @unittest.skipUnless(shutil.which("openssl"), "requires OpenSSL")
    async def test_installed_workflow_uses_only_private_caller_access(self):
        from unittest.mock import patch
        from aiohttp.test_utils import TestServer
        from mycelium.workflow import Workflow, caller_access
        from test_serving import certificates

        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(await asyncio.to_thread(certificates, self.root), self.root / "localhost.key")
        server = TestServer(self.gateway)
        await server.start_server(ssl=tls)
        self.addAsyncCleanup(server.close)
        model = self.row["model"]
        with patch.object(Path, "home", return_value=self.root), patch.dict(os.environ, MYCE_TOKEN="queue-only"):
            with self.assertRaisesRegex(ValueError, "caller.json"):
                Workflow.from_installed(model)
            path = self.install_caller(self.root, server.port)
            key = path.with_name("caller.token")
            key.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "private"):
                Workflow.from_installed(model)
            key.chmod(0o600)
            with self.assertRaisesRegex(ValueError, "together"):
                caller_access("https://other.invalid")
            async with Workflow.from_installed(model) as scope:
                messages = [dict(role="user", content="public")]
                with self.assertRaisesRegex(ValueError, "positive context"):
                    scope.chat(messages, context=False)
                async with scope.chat(messages, max_tokens=81) as response:
                    self.assertEqual(response.status, 200)
            self.assertEqual(self.leases, ["POST", "DELETE"])
            self.assertEqual(self.calls, [(None, dict(model=model, messages=messages, max_tokens=81))])
            settings = json.loads(path.read_text())
            path.write_text(json.dumps(dict(settings, key="../external")))
            with self.assertRaisesRegex(ValueError, "caller.json"):
                Workflow.from_installed(model)
            for origin in ("http://example.org", "https://user:secret@example.org", "https://example.org/path",
                           "https://example.org:secret", "https://example.org/?secret"):
                path.write_text(json.dumps(dict(settings, origin=origin)))
                with self.assertRaisesRegex(ValueError, "HTTPS origin") as error:
                    Workflow.from_installed(model)
                self.assertNotIn("secret", str(error.exception))
            path.chmod(0o644)
            with self.assertRaisesRegex(ValueError, "private"):
                Workflow.from_installed(model)
            self.assertEqual(self.leases, ["POST", "DELETE"])

    @unittest.skipUnless(shutil.which("codex") and shutil.which("openssl"), "requires Codex CLI and OpenSSL")
    async def test_batch_matches_native_permissions(self):
        from aiohttp.test_utils import TestServer
        from mycelium import agent
        from test_serving import certificates

        def permissions(text):
            blocks = re.findall(r"<permissions instructions>.*?</permissions instructions>", text, re.S)
            self.assertEqual(len(blocks), 1)
            return blocks[0]

        def stream(delta, finish):
            chunk = dict(model=self.row["model"], choices=[dict(delta=delta, finish_reason=finish)])
            self.frames.put_nowait(("data: " + json.dumps(chunk) + "\n\ndata: [DONE]\n\n").encode())
            self.frames.put_nowait(None)

        root = self.root
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(await asyncio.to_thread(certificates, root), root / "localhost.key")
        server = TestServer(self.gateway)
        await server.start_server(ssl=tls)
        self.addAsyncCleanup(server.close)
        key = root / "caller.key"
        key.write_text("fixture-caller")
        key.chmod(0o600)
        launch = [sys.executable, "-m", "mycelium.agent", "--origin", f"https://localhost:{server.port}",
                  "--cert", root / "root.pem", "--key", key, "--batch", "test"]
        strict = 'sandbox_mode="read-only"\napproval_policy="never"\n'
        cases = [
            ("unset", None, "", ""),
            ("trusted", "trusted", 'model_reasoning_effort="high"\n', 'model="other"\nmodel_provider="other"\n'),
            ("untrusted", "untrusted", 'model_reasoning_effort="none"\n', ""),
            ("strict", "trusted", strict + 'model_reasoning_effort="medium"\n', ""),
            ("trusted override", "trusted", strict, 'sandbox_mode="workspace-write"\napproval_policy="on-request"\n'),
            ("untrusted override", "untrusted", "", strict),
            ("explicit", "trusted", strict + 'model_reasoning_effort="medium"\n',
             'model="other"\nmodel_context_window=12345\n'),
            ("discovered", "trusted", strict, 'model_reasoning_effort="high"\n'),
        ]
        for case, trust, caller, local in cases:
            with self.subTest(case=case):
                home = root / case
                project = home / "repo"
                project.mkdir(parents=True)
                source = home / ".codex"
                source.mkdir()
                if trust:
                    caller += f'[projects."{project}"]\ntrust_level="{trust}"\n'
                (source / "config.toml").write_text(caller)
                if local:
                    (project / ".codex").mkdir()
                    (project / ".codex/config.toml").write_text(local)
                env = {k: os.environ[k] for k in ("PATH", "USER", "TMPDIR", "SHELL") if k in os.environ}
                env.update(HOME=str(home), CODEX_HOME=str(source), CALLER_KEY_FILE=str(key),
                           PYTHONPATH=str(Path(agent.__file__).resolve().parents[1]))

                async def run(cmd):
                    result = await asyncio.to_thread(subprocess.run, cmd, cwd=project, env=env, text=True,
                                                     stdin=subprocess.DEVNULL, capture_output=True, timeout=20)
                    self.assertFalse(key.read_text() in result.stdout + result.stderr)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    return result.stdout

                await run(["git", "init", "-q"])
                items = json.loads(await run(["codex", "--no-daemon", "debug", "prompt-input", "test"]))
                native = permissions("\n".join(part["text"] for item in items if item.get("role") == "developer"
                                               for part in item.get("content", [])))
                model, context = agent.MODEL, agent.CONTEXT
                self.leases.clear()
                self.scope_ids.clear()
                use_tool = case in {"trusted", "explicit", "discovered"}
                flags = ["-c", "model_reasoning_effort=xhigh"] if case == "trusted" else []
                if case == "explicit":
                    model, context = "local/Other", 64000
                    self.row.update(model=model, context=context, on_demand=True, state="not_loaded")
                    flags = ["--model", model, "--context", str(context)]
                    # No credentials on the command line for a configured agent.
                    self.install_caller(home, server.port)
                if case == "discovered":
                    model, context = "local/Small", 32000
                    self.row.update(model=model, context=128000, on_demand=True, state="not_loaded",
                                    coverage=[dict(features=["chat", "stream"], context=128000),
                                              dict(features=["chat", "tools", "stream"], context=64000),
                                              dict(features=["chat", "tools", "stream", "reasoning-high"],
                                                   context=context)])
                    flags = ["--model", model]
                if use_tool:
                    probe = 'test -z "$MYCE_SESSION_KEY$CALLER_KEY_FILE" && test ! -e "$CODEX_HOME/session"'
                    function = dict(name="exec_command", arguments=json.dumps(dict(cmd=probe)))
                    stream(dict(tool_calls=[dict(index=0, id="probe", function=function)]), "tool_calls")
                stream(dict(content="ok"), "stop")
                self.calls.clear()
                cmd = [sys.executable, "-m", "mycelium.agent", "--batch", "test"] if case == "explicit" else launch
                events = await run(cmd + flags)
                self.assertIn("turn.completed", events)
                if use_tool:
                    commands = [event["item"] for event in map(json.loads, events.splitlines())
                                if event["type"] == "item.completed" and event["item"]["type"] == "command_execution"]
                    self.assertEqual([c["exit_code"] for c in commands], [0])
                self.assertEqual(len(self.calls), 2 if use_tool else 1)
                self.assertEqual(self.leases, ["POST", "DELETE"] if self.row.get("on_demand") else [])
                self.assertEqual(self.scope_ids, ["batch"] * 3 if self.row.get("on_demand") else [])
                for _, turn in self.calls:
                    self.assertEqual((turn["model"], turn["context"]), (model, context))
                self.assertFalse(key.read_text() in json.dumps(self.calls))
                _, payload = self.calls[0]
                expected = {"trusted": "xhigh", "untrusted": "none", "strict": "high", "explicit": "medium",
                            "discovered": "high"}
                self.assertEqual(payload.get("reasoning_effort"), expected.get(case))
                actual = permissions("\n".join(m["content"] for m in payload["messages"] if m["role"] == "system"))
                self.assertEqual(actual, native)
                self.assertEqual((source / "config.toml").read_text(), caller)
                self.assertEqual(list(home.glob(".cache/myce/codex/*")), [])

    @unittest.skipUnless(shutil.which("openssl"), "requires OpenSSL")
    async def test_killed_launcher_leaves_no_home(self):
        from aiohttp.test_utils import TestServer
        from mycelium import agent
        from test_serving import certificates

        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(await asyncio.to_thread(certificates, self.root), self.root / "localhost.key")
        server = TestServer(self.gateway)
        await server.start_server(ssl=tls)
        self.addAsyncCleanup(server.close)
        home = self.root / "home"
        self.install_caller(home, server.port)
        codex = self.root / "bin/codex"
        codex.parent.mkdir()
        codex.write_text('#!/bin/sh\necho "$$ $CODEX_HOME"\nexec sleep 60\n')
        codex.chmod(0o755)
        env = dict(os.environ, HOME=str(home), PATH=f"{codex.parent}:{os.environ['PATH']}",
                   PYTHONPATH=str(Path(agent.__file__).resolve().parents[1]))

        async def start():
            launcher = subprocess.Popen([sys.executable, "-m", "mycelium.agent", "--batch", "test"],
                                        env=env, stdout=subprocess.PIPE, text=True)
            self.addCleanup(launcher.stdout.close)
            self.addCleanup(launcher.wait)
            self.addCleanup(launcher.kill)
            pid, path = (await asyncio.to_thread(launcher.stdout.readline)).split()
            self.assertTrue(Path(path).is_dir())
            return launcher, int(pid), Path(path)

        def kill(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

        killed, orphan, stale = await start()
        self.addCleanup(kill, orphan)
        killed.kill()
        await asyncio.to_thread(killed.wait, 20)
        running, first, current = await start()
        self.addCleanup(kill, first)
        self.assertTrue(stale.is_dir())  # its Codex still runs
        os.kill(orphan, signal.SIGKILL)
        await asyncio.to_thread(killed.stdout.read)  # returns once it is gone
        stopped, second, last = await start()
        self.addCleanup(kill, second)
        self.assertFalse(stale.exists())
        self.assertTrue(current.is_dir())
        for launcher, signum in ((running, signal.SIGTERM), (stopped, signal.SIGHUP)):
            launcher.send_signal(signum)
            await asyncio.to_thread(launcher.wait, 20)
        for pid in (first, second):
            with self.assertRaises(ProcessLookupError):  # Codex stopped too
                os.kill(pid, 0)
        self.assertFalse(current.exists() or last.exists())
        self.assertEqual([p for p in home.iterdir() if not p.name.startswith(".")], [])

    async def test_cold_turn_requests_load_then_refreshes_allocation(self):
        self.row.update(state="not_loaded", resident_allocation=None)
        self.status = 503
        reply = await self.send()
        self.assertEqual((reply.status, reply.headers["Retry-After"]), (503, "5"))
        self.assertEqual((await reply.json())["error"]["code"], "not_ready")
        self.row["state"] = "draining"
        reply = await self.send()
        self.assertEqual((reply.status, reply.headers["Retry-After"]), (503, "5"))
        self.assertEqual((await reply.json())["error"]["code"], "not_ready")
        self.row.update(state="loaded", resident_allocation="fresh")
        self.status = 200
        self.assertEqual((await self.send()).status, 200)
        self.assertEqual([pin for pin, _ in self.calls], [None, "fresh"])
        # A priority drain on one card still lets an on-demand gateway find
        # a peer for the same model.
        self.row.update(state="draining", on_demand=True, resident_allocation=None)
        self.assertEqual((await self.send()).status, 200)
        self.assertEqual([pin for pin, _ in self.calls], [None, "fresh", None])
        self.assertTrue(self.waits[-1].startswith("wait="))

    async def test_fail_closed(self):
        self.assertEqual((await self.provider.post("/v1/responses", json=self.body)).status, 401)
        self.row["resident_allocation"] = None
        self.assertEqual((await self.send()).status, 400)
        self.row["resident_allocation"] = "fresh"
        self.body["model"] = "another"
        self.assertEqual((await self.send()).status, 400)
        self.assertFalse(self.calls)

    async def test_explicit_session_requires_exact_alias_and_enough_context(self):
        self.body.update(model="local/Other", reasoning=dict(effort="medium"))
        alias = dict(self.row, model="local/other")
        self.rows[:] = [self.row, alias]
        reply = await self.send("/alternate")
        self.assertEqual(reply.status, 400)
        self.assertIn("'local/Other' is absent", await reply.text())
        alias.update(model="local/Other", context=32000)
        reply = await self.send("/alternate")
        self.assertEqual(reply.status, 400)
        message = await reply.text()
        self.assertIn("maximum context of 32000", message)
        self.assertIn("requests 64000", message)
        self.body["model"] = "local/other"
        reply = await self.send("/alternate")
        self.assertEqual(reply.status, 400)
        self.assertIn("requires model alias 'local/Other'", await reply.text())
        self.assertFalse(self.calls)

        self.body["model"] = "local/Other"
        self.rows.append(dict(alias, context=64000, resident_allocation="selected"))
        reply = await self.send("/alternate")
        self.assertEqual(reply.status, 200)
        self.assertIn("response.completed", await reply.text())
        pin, payload = self.calls[0]
        self.assertEqual(pin, "selected")
        self.assertEqual((payload["model"], payload["context"], payload["reasoning_effort"]),
                         ("local/Other", 64000, "medium"))

    async def test_on_demand_session_can_outgrow_resident_or_use_another_card(self):
        from mycelium.serving import REQUEST_SECONDS
        from unittest.mock import patch
        import aiohttp

        self.row.update(model="local/Other", state="loaded", on_demand=True, resident_context=32000,
                        max_turn_seconds=4800)
        self.body.update(model="local/Other", max_output_tokens=80000)
        for resident_context in (32000, 128000):
            self.row["resident_context"] = resident_context
            with patch("mycelium.agent.aiohttp.ClientTimeout", wraps=aiohttp.ClientTimeout) as timeout:
                self.assertEqual((await self.send("/alternate")).status, 200)
                timeout.assert_called_with(total=REQUEST_SECONDS + 4800)
            pin, payload = self.calls[-1]
            self.assertIsNone(pin)
            self.assertEqual(self.waits[-1], f"wait={REQUEST_SECONDS}")
            self.assertEqual((payload["context"], payload["max_tokens"]), (64000, 64000))

    async def test_gateway_cannot_substitute_model(self):
        self.row["model"] = self.body["model"] = "local/Other"
        self.reply_model = "local/other"
        reply = await self.send("/alternate")
        self.assertEqual(reply.status, 400)
        self.assertIn("'local/Other'", await reply.text())

        self.body["stream"] = True
        choice = dict(delta=dict(content="wrong model"), finish_reason="stop")
        chunk = json.dumps(dict(model=self.reply_model, choices=[choice]))
        self.frames.put_nowait(f"data: {chunk}\n\ndata: [DONE]\n\n".encode())
        self.frames.put_nowait(None)
        reply = await self.send("/alternate")
        body = await reply.text()
        self.assertIn("model_mismatch", body)
        self.assertNotIn("wrong model", body)
        self.assertNotIn("response.completed", body)

    async def test_workflow_chat_waits_for_admission_without_replaying_an_uncertain_turn(self):
        from aiohttp import ClientSession, web
        from mycelium.workflow import Workflow

        self.row.update(on_demand=True, max_turn_seconds=4800)
        async with ClientSession() as control, ClientSession() as client:
            with self.assertRaisesRegex(ValueError, "separate connectors"):
                Workflow(client, self.base_url, "fixture-caller", self.row["model"], turns=client)
            async with Workflow(control, self.base_url, "fixture-caller", self.row["model"], turns=client) as scope:
                messages = [dict(role="user", content="one turn")]
                async with scope.chat(messages, context=262144, max_tokens=80) as reply:
                    self.assertEqual((await reply.json())["model"], self.row["model"])
                self.assertEqual(self.calls, [(None, dict(model=self.row["model"], messages=messages,
                                                         context=262144, max_tokens=80))])
                self.assertEqual(self.scope_ids, ["batch", "batch"])
                self.assertTrue(all(value.startswith("wait=") for value in self.waits))
                self.status = 503
                with self.assertRaises(web.HTTPServiceUnavailable):
                    async with scope.chat(messages, context=262144):
                        self.fail("uncertain delivery")
                self.assertEqual(len(self.calls), 2)
                # The gateway's approved set can change after discovery.
                self.status = 409
                for code in ("no_qualified_recipe", "context_capacity"):
                    self.conflict = dict(code=code, max_context=8192)
                    with self.assertRaisesRegex(ValueError, "8192 tokens"):
                        async with scope.chat(messages, context=262144):
                            self.fail("exceeded the approved window")
                self.status = 422
                self.conflict = dict(code="vision_unavailable", message="private engine diagnostics")
                with self.assertRaisesRegex(ValueError, "vision extra.*gateway") as refused:
                    async with scope.chat(messages, context=262144):
                        self.fail("gateway lacks the image decoder")
                self.assertNotIn("private", str(refused.exception))
                self.assertEqual(len(self.calls), 5)
                deferred = scope.chat(messages, context=262144)
            self.assertEqual(self.leases, ["POST", "DELETE"])
            with self.assertRaisesRegex(RuntimeError, "closed or expired"):
                async with scope.chat(messages, context=262144):
                    self.fail("closed workflow")
            async with scope:
                with self.assertRaisesRegex(ValueError, "expired"):
                    async with deferred:
                        self.fail("request crossed into a new workflow")
            self.assertEqual(len(self.calls), 5)

    async def test_workflow_checks_destination_before_sending_caller_access(self):
        from unittest.mock import patch
        from aiohttp import ClientSession
        from mycelium.workflow import Workflow

        unchecked = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        unchecked.check_hostname = False
        with patch.object(ClientSession, "post", side_effect=AssertionError("sent caller access")):
            for address, verify in [
                ("http://gateway.invalid/v1", True),
                ("https://user:secret@gateway.invalid/v1", True),
                ("https://gateway.invalid/v1?token=secret", True),
                ("https://gateway.invalid:secret/v1", True),
                ("https://gateway.invalid/v1", False),
                ("https://gateway.invalid/v1", unchecked),
            ]:
                with self.subTest(address=address):
                    with self.assertRaisesRegex(ValueError, "HTTPS") as error:
                        async with Workflow.open(address, "fixture-caller", "Chat", ssl=verify):
                            self.fail("unexpected lease")
                    self.assertNotIn("secret", str(error.exception))

    async def test_workflow_shares_only_inflight_discovery(self):
        from mycelium.workflow import Workflow

        self.row.update(on_demand=True, max_turn_seconds=120)
        async with Workflow.open(self.base_url, "fixture-caller", self.row["model"]) as scope:
            async def ask(context):
                async with scope.chat([dict(role="user", content=str(context))], context=context) as reply:
                    return reply.status

            self.ready.clear()
            first = asyncio.create_task(ask(64))
            await asyncio.wait_for(self.checking.wait(), 2)
            others = asyncio.gather(ask(128), ask(256), ask(300000), return_exceptions=True)
            first.cancel()
            try:
                with self.assertRaises(asyncio.CancelledError):
                    await first
            finally:
                self.ready.set()
            a, b, refused = await asyncio.wait_for(others, 5)
            self.assertEqual((a, b), (200, 200))
            self.assertIsInstance(refused, ValueError)
            self.assertEqual(self.lookups, 1)
            self.assertEqual(self.scope_ids, ["batch"] * 3)  # Includes one pre-dispatch retry.
            self.assertCountEqual([turn["context"] for _, turn in self.calls], [128, 256])
            self.row["context"] = 100
            with self.assertRaisesRegex(ValueError, "maximum context"):
                await ask(128)
            self.assertEqual((self.lookups, len(self.calls)), (2, 2))

    async def test_workflow_releases_lease_after_a_failed_renewal(self):
        from mycelium.workflow import Workflow

        self.lease_seconds = 0.15
        self.renewal_reply = {}
        with self.assertRaises(KeyError):
            async with Workflow.open(self.base_url, "fixture-caller", self.row["model"]) as scope:
                # Wait for the renewal task to fail without consuming its exception here.
                finished = asyncio.Event()
                scope.renewal.add_done_callback(lambda _: finished.set())
                await asyncio.wait_for(finished.wait(), 2)
        self.assertEqual(self.leases, ["POST", "PUT", "DELETE"])

    async def test_workflow_renews_under_connection_pressure(self):
        from aiohttp import ClientSession, TCPConnector
        from mycelium.workflow import Workflow

        self.lease_seconds = 6
        async with ClientSession() as control, ClientSession(connector=TCPConnector(limit_per_host=2)) as client:
            async with Workflow(control, self.base_url, "fixture-caller", self.row["model"], turns=client) as scope:
                messages = [dict(role="user", content="long turn")]
                async with scope.chat(messages, context=262144) as reply:
                    await reply.read()
                self.renewed.clear()

                async def stream():
                    async with scope.chat(messages, context=262144, stream=True) as reply:
                        await reply.read()

                async def raw():
                    headers = {"Authorization": "Bearer fixture-caller", **scope.headers}
                    payload = dict(model=self.row["model"], messages=messages, context=262144, stream=True)
                    async with client.post(self.base_url + "/chat/completions", json=payload, headers=headers) as reply:
                        await reply.read()

                # A caller using the same transport can occupy the last connection.
                turns = asyncio.gather(stream(), raw())
                try:
                    await asyncio.wait_for(self.renewed.wait(), 4)
                finally:
                    self.frames.put_nowait(None)
                    self.frames.put_nowait(None)
                    await asyncio.wait_for(turns, 2)
                self.assertEqual(len(self.calls), 3)

    async def test_no_implicit_retries(self):
        for on_demand in (False, True):
            self.row.update(on_demand=on_demand)
            self.calls.clear()
            for count, status in enumerate((409, 503, 404, 302), 1):
                self.status = status
                self.assertEqual((await self.send()).status, 503 if status == 503 else 400)
                self.assertEqual(len(self.calls), count)

    async def test_responses_forwards_image_parts_and_text_only_refusal(self):
        image = "data:image/png;base64,AA=="
        self.body["input"][0]["content"].append(dict(type="input_image", image_url=image, detail="auto"))
        self.body["input"][0]["content"].append(dict(type="input_text", text="Read the text."))
        reply = await self.send()
        self.assertEqual(reply.status, 200)
        self.assertEqual(self.calls[-1][1]["messages"][0]["content"], [
            dict(type="text", text="Find 3"), dict(type="image_url", image_url=dict(url=image)),
            dict(type="text", text="Read the text."),
        ])
        self.status, self.conflict = 422, {"code": "image_unsupported"}
        reply = await self.send()
        self.assertEqual(reply.status, 400)
        self.assertIn("does not support image input", await reply.text())

    async def picker(self):
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium import picker
        client = TestClient(TestServer(picker.application(self.upstream, "session"), handler_cancellation=True))
        await client.start_server()
        self.addAsyncCleanup(client.close)
        return client

    async def test_picker_filters_catalog_and_routes_each_model(self):
        from mycelium import picker
        self.rows.append(dict(model="second", context=64000, on_demand=True, state="not_loaded",
                              input_modalities=["text", "image"],
                              coverage=[dict(context=64000, features=["chat", "stream"]),
                                        dict(context=32000, features=["chat", "stream", "tools", "reasoning-medium"])]))
        self.rows.append(dict(model="chat-only", context=8192, coverage=[]))
        client = await self.picker()
        self.assertEqual((await client.get("/v1/models")).status, 401)
        res = await client.get("/v1/models", headers=self.headers)
        self.assertEqual([m["id"] for m in (await res.json())["data"]], [self.row["model"], "second"])
        models = await picker.catalog(self.upstream)
        self.assertEqual([m["context_window"] for m in models], [272000, 32000])
        self.assertEqual(models[0]["supported_reasoning_levels"], [])
        self.assertEqual(models[1]["default_reasoning_level"], "medium")
        self.assertEqual([m["input_modalities"] for m in models], [["text"], ["text", "image"]])
        home = self.root / "dedicated"
        picker.setup(home, 12345, models)
        self.assertEqual(json.loads((home / "models.json").read_text())["models"], models)
        with self.assertRaises(ValueError):
            picker.setup(self.root, 12345, models)
        self.assertFalse(self.calls)
        for model, reasoning in [(self.row["model"], None), ("second", dict(effort="medium"))]:
            chunk = dict(model=model, choices=[dict(delta=dict(content="ok"), finish_reason="stop")])
            await self.frames.put(f"data: {json.dumps(chunk)}\n\ndata: [DONE]\n\n".encode())
            await self.frames.put(None)
            body = dict(self.body, model=model, stream=True, reasoning=reasoning)
            reply = await client.post("/v1/responses", headers=self.headers, json=body)
            self.assertIn("response.completed", await reply.text())
        self.assertEqual([(p["model"], p["context"], p.get("reasoning_effort")) for _, p in self.calls],
                         [(self.row["model"], 272000, None), ("second", 32000, "medium")])
        for model in ("missing", "second"):
            body = dict(self.body, model=model, stream=True)
            self.assertEqual((await client.post("/v1/responses", headers=self.headers, json=body)).status, 400)
        self.assertEqual(len(self.calls), 2)

    async def test_picker_legacy_wait_cancellation_and_no_replay(self):
        from aiohttp import web
        from unittest.mock import patch

        self.row.update(state="not_loaded", resident_allocation=None)
        warming = asyncio.Event()

        async def chat(request, payload):
            if payload.get("tools"):
                return web.Response(status=503)  # Ambiguous after dispatch.
            self.assertEqual(payload["messages"], [dict(role="user", content="Hi")])
            self.row["state"] = "loading"
            warming.set()
            return web.Response(status=503, headers={"Retry-After": "1"})

        self.on_chat = chat
        client = await self.picker()
        body = dict(self.body, stream=True, reasoning=None)
        with patch("mycelium.picker.PROGRESS_SECONDS", 0.05):
            first = await client.post("/v1/responses", headers=self.headers, json=body)
            await warming.wait()
            self.assertIn(b"load the model", await first.content.readuntil(b"response.in_progress"))
            second = await client.post("/v1/responses", headers=self.headers, json=body)
            first.close()
            await second.content.readuntil(b"response.in_progress")
            self.row.update(state="loaded", resident_allocation="fresh")
            self.assertIn("response.failed", await second.text())
        self.assertEqual([pin for pin, _ in self.calls], [None, "fresh"])
