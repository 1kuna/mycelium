"""Exercise the local Codex provider against a disposable gateway."""
import asyncio
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


@unittest.skipUnless(importlib.util.find_spec("tomli_w") and importlib.util.find_spec("aiohttp"),
                     "install the agent extra")
class AgentTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        from aiohttp import web
        from aiohttp.test_utils import TestClient, TestServer
        from mycelium import agent

        self.row = dict(model=agent.MODEL, replicas=1, slots=1, context=272000, resident_allocation="first")
        self.calls = []
        self.status = 200
        self.function = dict(name="mcp__catalog__find", arguments='{"id": 3}')
        self.content = ""
        self.frames = asyncio.Queue()

        async def ready(request):
            self.assertEqual(request.query["resident_only"], "1")
            return web.json_response({"data": [self.row]})

        async def chat(request):
            payload = await request.json()
            self.calls.append((request.headers.get("X-Mycelium-Resident-Only"), payload))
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
            return web.json_response(dict(model=agent.MODEL, choices=[choice],
                                          usage=dict(prompt_tokens=60, completion_tokens=7, total_tokens=67)))

        gateway = web.Application()
        gateway.router.add_get("/v1/deployments", ready)
        gateway.router.add_post("/v1/chat/completions", chat)
        client = TestClient(TestServer(gateway))
        await client.start_server()
        self.addAsyncCleanup(client.close)
        app = web.Application()
        app.router.add_post("/v1/responses", agent.endpoint(client, "session"))
        self.provider = TestClient(TestServer(app))
        await self.provider.start_server()
        self.addAsyncCleanup(self.provider.close)
        self.headers = {"Authorization": "Bearer session"}
        tool = dict(type="function", name="find", description="Find by ID", parameters={"type": "object"})
        self.body = dict(model=agent.MODEL, reasoning=dict(effort="high"),
                         tools=[dict(type="namespace", name="mcp__catalog", tools=[tool])],
                         input=[dict(type="message", role="user", content=[dict(text="Find 3")])])

    async def send(self):
        return await self.provider.post("/v1/responses", json=self.body, headers=self.headers)

    async def tool_call(self):
        reply = await self.send()
        self.assertEqual(reply.status, 200)
        return json.loads((await reply.text()).splitlines()[1].removeprefix("data: "))["item"]

    async def test_live_tool_schema_and_fresh_allocation(self):
        call = await self.tool_call()
        self.assertEqual((call["namespace"], call["name"]), ("mcp__catalog", "find"))
        self.row["resident_allocation"] = "second"
        self.body["input"].extend([call, dict(type="function_call_output", call_id=call["call_id"], output="found")])
        self.assertEqual((await self.send()).status, 200)
        self.assertEqual([pin for pin, _ in self.calls], ["first", "second"])
        payload = self.calls[1][1]
        self.assertEqual(payload["reasoning_effort"], "high")
        self.assertEqual(payload["tools"][0]["function"]["description"].strip(), "Find by ID")
        self.assertEqual(payload["messages"][-1]["tool_call_id"], call["call_id"])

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
        self.frames.put_nowait(b'data: {"choices":[],"usage":{"prompt_tokens":3,"completion_tokens":4,"total_tokens":7}}\n\n')
        self.frames.put_nowait(b"data: [DONE]\n\n")
        self.frames.put_nowait(None)
        response = (await receive("completed"))["response"]
        self.assertEqual(response["usage"]["total_tokens"], 7)
        self.assertEqual([item["type"] for item in response["output"]], ["reasoning", "message", "function_call"])
        self.assertEqual(response["output"][-1]["arguments"], '{"id": 3}')

    async def test_partial_stream_never_dispatches_tools(self):
        from mycelium import agent

        self.body["stream"] = True
        delta = dict(tool_calls=[dict(index=0, function=self.function)])
        chunk = dict(model=agent.MODEL, choices=[dict(delta=delta, finish_reason="tool_calls")])
        for failure in (b'data: {"error":{"message":"engine failed"}}\n\n', b""):
            self.frames.put_nowait(("data: " + json.dumps(chunk) + "\n\n").encode() + failure)
            self.frames.put_nowait(None)
            events = await (await self.send()).text()
            self.assertIn("response.failed", events)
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
            key = source / "caller.key"
            agent.configure(home, source, key, ["catalog"], "http://localhost")
            config = agent.tomllib.loads((home / "config.toml").read_text())
            self.assertEqual(original.read_text(), settings)
            self.assertEqual(list(config["mcp_servers"]), ["catalog"])
            self.assertEqual(config["mcp_servers"]["catalog"]["default_tools_approval_mode"], "prompt")
            profile = config["permissions"][config["default_permissions"]]
            self.assertEqual(profile["filesystem"][str(key)], "deny")

    def test_stricter_caller_or_project_wins(self):
        from mycelium import agent

        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            project = source / "repo"
            (project / ".codex").mkdir(parents=True)
            strict = ('sandbox_mode="read-only"\napproval_policy="never"\n'
                      f'[projects."{project}"]\ntrust_level="untrusted"\n')
            loose = ('sandbox_mode="danger-full-access"\napproval_policy="on-request"\n'
                     '[sandbox_workspace_write]\nnetwork_access=true\n'
                     f'[projects."{project}"]\ntrust_level="trusted"\n')
            for caller, local in ((strict, loose), (loose, strict), (loose, loose), ("", "")):
                with self.subTest(caller=caller, local=local), tempfile.TemporaryDirectory() as temp:
                    home = Path(temp)
                    (source / "config.toml").write_text(caller)
                    (project / ".codex/config.toml").write_text(local)
                    flags = agent.configure(home, source, source / "key", [], "http://localhost", project)
                    config = agent.tomllib.loads((home / "config.toml").read_text())
                    restricted = strict in (caller, local)
                    profile = config["permissions"][config["default_permissions"]]
                    self.assertEqual(profile["extends"], ":read-only" if restricted else ":workspace")
                    self.assertFalse(profile["network"]["enabled"])
                    self.assertIn("default_permissions=" + config["default_permissions"], flags)
                    if restricted:
                        self.assertEqual(config["approval_policy"], "never")
                        self.assertIn("approval_policy=never", flags)
                    else:
                        self.assertNotIn("approval_policy", config)
                        self.assertFalse(any(flag.startswith("approval_policy") for flag in flags))
                    trust = config["projects"].get(str(project), {}).get("trust_level")
                    self.assertEqual(trust, "untrusted" if restricted else None)

    @unittest.skipUnless(shutil.which("codex"), "requires Codex CLI")
    def test_codex_effective_approval_follows_trust(self):
        from mycelium import agent

        for trust in ("untrusted", "trusted", None):
            with self.subTest(trust=trust), tempfile.TemporaryDirectory() as temp:
                source = Path(temp).resolve()
                project = source / "repo"
                (project / ".git").mkdir(parents=True)
                if trust:
                    (source / "config.toml").write_text(
                        f'[projects."{project}"]\ntrust_level="{trust}"\n')
                home = source / "isolated"
                home.mkdir()
                flags = agent.configure(home, source, source / "key", [], "http://localhost", project)
                env = {k: os.environ[k] for k in ("PATH", "USER", "TMPDIR", "SHELL") if k in os.environ}
                env.update(HOME=str(source), CODEX_HOME=str(home), MYCE_SESSION_KEY="fixture")
                prompt = subprocess.check_output(
                    ["codex", "--no-daemon", *flags, "debug", "prompt-input", "test"],
                    cwd=project, env=env, text=True, timeout=15)
                if trust == "untrusted":
                    self.assertIn("`approval_policy` is `unless-trusted`", prompt)
                else:
                    self.assertIn("# Escalation Requests", prompt)

    def test_independent_restrictions_and_profile(self):
        from mycelium import agent

        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            project = source / "repo"
            (project / ".codex").mkdir(parents=True)
            (source / "config.toml").write_text(
                'profile="review"\n[profiles.review]\nsandbox_mode="read-only"\n'
                '[approval_policy.granular]\nrules=false\nsandbox_approval=true\nmcp_elicitations=true\n')
            (project / ".codex/config.toml").write_text(
                '[approval_policy.granular]\nrules=true\nsandbox_approval=false\nmcp_elicitations=true\n')
            home = source / "isolated"
            home.mkdir()
            flags = agent.configure(home, source, source / "key", [], "http://localhost", project)
            config = agent.tomllib.loads((home / "config.toml").read_text())
            self.assertEqual(config["permissions"][config["default_permissions"]]["extends"], ":read-only")
            self.assertIn("approval_policy.granular.rules=false", flags)
            self.assertIn("approval_policy.granular.sandbox_approval=false", flags)
            self.assertIn("approval_policy.granular.mcp_elicitations=true", flags)

    async def test_fail_closed(self):
        self.assertEqual((await self.provider.post("/v1/responses", json=self.body)).status, 401)
        self.row["slots"] = 0
        self.assertEqual((await self.send()).status, 400)
        self.row["slots"] = 1
        self.body["model"] = "another"
        self.assertEqual((await self.send()).status, 400)
        self.assertFalse(self.calls)

    async def test_no_implicit_retries(self):
        for count, status in enumerate((409, 503, 404, 302), 1):
            self.status = status
            self.assertEqual((await self.send()).status, 400)
            self.assertEqual(len(self.calls), count)
