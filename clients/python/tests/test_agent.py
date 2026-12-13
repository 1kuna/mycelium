"""Exercise the local Codex provider against a disposable gateway."""
import importlib.util
import json
from pathlib import Path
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

        async def ready(request):
            self.assertEqual(request.query["resident_only"], "1")
            return web.json_response({"data": [self.row]})

        async def chat(request):
            self.calls.append((request.headers.get("X-Mycelium-Resident-Only"), await request.json()))
            if self.status != 200:
                return web.Response(status=self.status, headers={"Location": "/redirect"})
            choice = dict(finish_reason="tool_calls", message=dict(tool_calls=[dict(function=self.function)]))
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
            self.assertEqual(config["permissions"]["project"]["filesystem"][str(key)], "deny")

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
