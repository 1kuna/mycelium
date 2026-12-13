"""Run Codex with a session-local Responses endpoint for the shared chat pool."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import sys
import tempfile
from uuid import uuid4

import aiohttp
from aiohttp import web
import tomli_w
from yarl import URL

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

MODEL = "qwen4-35b-a3b"
CONTEXT = 262144


def function_name(item):
    if item.get("namespace"):
        return item["namespace"] + "__" + item["name"]
    return item["name"]


def chat_tools(body):
    """Fold Codex's deferred search results back into the active function schemas."""
    groups = list(body.get("tools", []))
    for item in body["input"]:
        if item["type"] == "tool_search_output":
            groups.extend(item["tools"])
    tools = {}
    names = {}
    for group in groups:
        if group["type"] == "tool_search" and group["execution"] == "client":
            group = dict(group, type="function", name="tool_search")
        namespace = group["name"] if group["type"] == "namespace" else None
        for tool in group["tools"] if namespace else [group]:
            if tool["type"] != "function":
                raise ValueError("Unsupported tool protocol: " + tool["type"])
            identity = {"name": tool["name"]}
            if namespace:
                identity["namespace"] = namespace
            name = function_name(identity)
            if name in names and names[name] != identity:
                raise ValueError("Ambiguous tool name.")
            names[name] = identity
            description = tool.get("description", "")
            if namespace:
                description = group.get("description", "") + "\n" + description
            function = dict(name=name, description=description, parameters=tool["parameters"])
            tools[name] = dict(type="function", function=function)
    return list(tools.values()), names


def chat_request(body):
    if body["model"] != MODEL or body.get("reasoning", {}).get("effort") != "high":
        raise ValueError("This session requires the shared model at high effort.")
    tools, names = chat_tools(body)
    messages = []
    if body.get("instructions"):
        messages.append(dict(role="system", content=body["instructions"]))
    for item in body["input"]:
        kind = item["type"]
        if kind == "message":
            role = "system" if item["role"] == "developer" else item["role"]
            text = "\n".join(part["text"] for part in item["content"])
            if role == "system" and messages and messages[-1]["role"] == role:
                messages[-1]["content"] += "\n" + text
            else:
                messages.append(dict(role=role, content=text))
        elif kind in ("function_call", "tool_search_call"):
            if kind == "tool_search_call":
                function = dict(name="tool_search", arguments=json.dumps(item["arguments"]))
            else:
                function = dict(name=function_name(item), arguments=item["arguments"])
            call = dict(type="function", id=item["call_id"], function=function)
            if messages and messages[-1].get("tool_calls"):
                messages[-1]["tool_calls"].append(call)
            else:
                messages.append(dict(role="assistant", content="", tool_calls=[call]))
        elif kind in ("function_call_output", "tool_search_output"):
            output = json.dumps(item["tools"]) if kind == "tool_search_output" else item["output"]
            if isinstance(output, list):
                output = "\n".join(part["text"] for part in output)
            messages.append(dict(role="tool", tool_call_id=item["call_id"], content=output))
        else:
            raise ValueError("Unsupported input: " + kind)
    return dict(model=MODEL, reasoning_effort="high", messages=messages, tools=tools,
                max_tokens=8192), names


def response_events(chat, names):
    """Emit completed items only. Never dispatch an incomplete tool call."""
    choice = chat["choices"][0]
    if chat["model"] != MODEL or choice["finish_reason"] not in ("stop", "tool_calls"):
        raise ValueError("Incomplete or mismatched gateway response.")
    message = choice["message"]
    items = []
    for call in message.get("tool_calls") or []:
        function = call["function"]
        arguments = function["arguments"]
        parsed = json.loads(arguments)
        if not isinstance(parsed, dict):
            raise ValueError("Invalid function arguments.")
        identity = names[function["name"]]
        call_id = "call_" + uuid4().hex
        if function["name"] == "tool_search":
            items.append(dict(type="tool_search_call", call_id=call_id,
                              execution="client", arguments=parsed))
        else:
            items.append(dict(type="function_call", call_id=call_id, arguments=arguments, **identity))
    if not items:
        if not message.get("content"):
            raise ValueError("Empty gateway response.")
        items.append(dict(type="message", role="assistant",
                          content=[dict(type="output_text", text=message["content"])]))
    usage = chat["usage"]
    response = dict(id="resp_" + uuid4().hex, status="completed", output=items,
                    usage=dict(input_tokens=usage["prompt_tokens"],
                               output_tokens=usage["completion_tokens"],
                               total_tokens=usage["total_tokens"]))
    events = [dict(type="response.output_item.done", item=item) for item in items]
    events.append(dict(type="response.completed", response=response))
    return "".join(f"event: {event['type']}\ndata: {json.dumps(event)}\n\n" for event in events)


async def complete(client, payload):
    async with client.get("/v1/deployments?resident_only=1", allow_redirects=False) as reply:
        if reply.status != 200:
            raise ValueError(f"Gateway readiness HTTP {reply.status}. Check access and retry later.")
        rows = (await reply.json())["data"]
    row = next((r for r in rows if r["model"] == MODEL), None)
    if not row:
        raise ValueError("Shared model absent from gateway.")
    if (row["context"] < CONTEXT or row["replicas"] < 1 or row["slots"] < 1
            or not row.get("resident_allocation")):
        raise ValueError("No ready allocation. Back off before retrying.")
    headers = {"X-Mycelium-Resident-Only": row["resident_allocation"]}
    async with client.post("/v1/chat/completions", headers=headers, json=payload,
                           allow_redirects=False) as reply:
        if reply.status == 409:
            raise ValueError("Allocation changed. Retry to refresh readiness.")
        if reply.status == 503:
            raise ValueError("Pool unavailable. Back off before retrying.")
        if reply.status != 200:
            raise ValueError(f"Gateway chat HTTP {reply.status}.")
        return await reply.json()


def endpoint(client, token):
    async def respond(request):
        if not secrets.compare_digest(request.headers.get("Authorization", ""), "Bearer " + token):
            raise web.HTTPUnauthorized()
        try:
            payload, names = chat_request(await request.json())
            events = response_events(await complete(client, payload), names)
        except (aiohttp.ClientError, asyncio.TimeoutError, KeyError, TypeError, IndexError,
                json.JSONDecodeError):
            raise web.HTTPBadRequest(text="Gateway or Codex protocol error.") from None
        except ValueError as error:
            # A terminal turn error prevents the SDK from retrying a stale pin or a busy pool.
            raise web.HTTPBadRequest(text=str(error)) from None
        return web.Response(text=events, content_type="text/event-stream")
    return respond


def configure(home, source, key, servers, address):
    """Reuse the caller's instructions and approved MCP definitions in a fresh Codex home."""
    config = source / "config.toml"
    settings = tomllib.loads(config.read_text()) if config.is_file() else {}
    selected = {}
    for name in servers:
        server = settings.get("mcp_servers", {}).get(name)
        if not server or not server.get("enabled", True):
            raise SystemExit(f"MCP server absent or disabled in Codex: {name}")
        selected[name] = server
    for name in ("AGENTS.md", "AGENTS.override.md"):
        if (source / name).is_file():
            shutil.copyfile(source / name, home / name)
    if (source / "rules").is_dir():
        shutil.copytree(source / "rules", home / "rules")
    if (source / "skills").is_dir():
        (home / "skills").mkdir()
        for skill in (source / "skills").iterdir():
            if skill.is_dir() and not skill.name.startswith("."):
                (home / "skills" / skill.name).symlink_to(skill, target_is_directory=True)

    catalog = home / "models.json"
    model = dict(slug=MODEL, display_name=MODEL, context_window=CONTEXT, input_modalities=["text"],
                 default_reasoning_level="high", supported_reasoning_levels=[
                     dict(effort="high", description="High")],
                 shell_type="unified_exec", visibility="list", supported_in_api=True, priority=0,
                 support_verbosity=False, truncation_policy=dict(mode="tokens", limit=10000),
                 experimental_supported_tools=[], supports_search_tool=True,
                 include_skills_usage_instructions=True,
                 base_instructions="You are Codex running on the shared local model. "
                 "Use the available tools and instructions to complete tasks and verify results. "
                 "Check deferred tools before declaring a capability unavailable.")
    catalog.write_text(json.dumps(dict(models=[model])))
    provider = dict(name="Mycelium", base_url=address, wire_api="responses",
                    env_key="MYCE_SESSION_KEY", request_max_retries=0,
                    stream_max_retries=0, stream_idle_timeout_ms=1800000)
    denied = {str(key): "deny", str(home / "config.toml"): "deny"}
    profile = dict(model_provider="mycelium", model=MODEL, model_catalog_json=str(catalog),
                   model_reasoning_effort="high", model_providers={"mycelium": provider},
                   approval_policy="on-request", default_permissions="project",
                   permissions={"project": dict(extends=":workspace", filesystem=denied)},
                   shell_environment_policy=dict(exclude=["MYCE_SESSION_KEY"]),
                   cli_auth_credentials_store="file", analytics=dict(enabled=False),
                   check_for_update_on_startup=False, web_search="disabled",
                   agents=dict(enabled=False), features=dict(view_image=False, image_generation=False),
                   skills=settings.get("skills", {}), mcp_servers=selected)
    (home / "config.toml").write_text(tomli_w.dumps(profile))


async def launch(args, home):
    origin = URL(args.origin)
    if origin.scheme != "https" or not origin.host or origin != origin.origin():
        raise SystemExit("Supply the gateway HTTPS origin without a path or credentials.")
    key = args.key.resolve(strict=True)
    tls = ssl.create_default_context(cafile=str(args.cert))
    headers = {"Authorization": "Bearer " + key.read_text().strip()}
    token = secrets.token_urlsafe()
    async with aiohttp.ClientSession(base_url=origin, headers=headers,
                                     connector=aiohttp.TCPConnector(ssl=tls),
                                     timeout=aiohttp.ClientTimeout(total=1800)) as client:
        app = web.Application(client_max_size=16 << 20)
        app.router.add_post("/v1/responses", endpoint(client, token))
        runner = web.AppRunner(app, access_log=None, handler_cancellation=True)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", 0).start()
            address = f"http://127.0.0.1:{runner.addresses[0][1]}/v1"
            source = Path(os.environ.get("CODEX_HOME", Path.home() / ".codex")).resolve()
            configure(home, source, key, args.mcp, address)
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith(("OPENAI_", "CODEX_", "ANTHROPIC_"))}
            env.update(CODEX_HOME=str(home), MYCE_SESSION_KEY=token)
            cmd = ["codex", "--no-daemon", "-c", 'model_provider="mycelium"']
            if args.batch:
                cmd.extend(["exec", "--ephemeral", "--json"])
            if args.prompt:
                cmd.extend(["--", args.prompt])
            process = await asyncio.create_subprocess_exec(*cmd, env=env)
            return await process.wait()
        finally:
            await runner.cleanup()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin", required=True)
    parser.add_argument("--cert", required=True, type=Path)
    parser.add_argument("--key", required=True, type=Path)
    parser.add_argument("--mcp", action="append", default=[], help="Enabled Codex MCP server name")
    parser.add_argument("--batch", action="store_true", help="Use Codex exec with JSON events")
    parser.add_argument("prompt", nargs="?")
    with tempfile.TemporaryDirectory(prefix="myce-codex-", dir=Path.home()) as directory:
        return asyncio.run(launch(parser.parse_args(), Path(directory)))


if __name__ == "__main__":
    sys.exit(main())
