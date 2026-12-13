"""Run Codex with a session-local Responses endpoint for the shared chat pool."""

import argparse
import asyncio
from contextlib import asynccontextmanager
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
        elif kind == "reasoning":
            continue  # Responses reasoning items are not Chat messages.
        elif kind in ("function_call", "tool_search_call"):
            if kind == "tool_search_call":
                function = dict(name="tool_search", arguments=json.dumps(item["arguments"]))
            else:
                function = dict(name=function_name(item), arguments=item["arguments"])
            call = dict(type="function", id=item["call_id"], function=function)
            if messages and messages[-1]["role"] == "assistant":
                messages[-1].setdefault("tool_calls", []).append(call)
            else:
                messages.append(dict(role="assistant", content="", tool_calls=[call]))
        elif kind in ("function_call_output", "tool_search_output"):
            output = json.dumps(item["tools"]) if kind == "tool_search_output" else item["output"]
            if isinstance(output, list):
                output = "\n".join(part["text"] for part in output)
            messages.append(dict(role="tool", tool_call_id=item["call_id"], content=output))
        else:
            raise ValueError("Unsupported input: " + kind)
    payload = dict(model=MODEL, reasoning_effort="high", messages=messages, tools=tools,
                   max_tokens=8192)
    if body.get("stream"):
        payload.update(stream=True, stream_options=dict(include_usage=True))
    return payload, names


def event(kind, **fields):
    name = "response." + kind
    data = json.dumps(dict(type=name, **fields))
    return f"event: {name}\ndata: {data}\n\n"


class Response:
    """Keep a stable Responses item ID for each Chat output across deltas."""

    def __init__(self, names):
        self.names = names
        self.id = "resp_" + uuid4().hex
        self.items = []
        self.indexes = {}
        self.call_ids = {}
        self.finish = None
        self.usage = None

    def add(self, chunk):
        if "error" in chunk or (chunk["choices"] and chunk["model"] != MODEL):
            raise ValueError("Gateway stream failed or returned another model.")
        if chunk.get("usage"):
            self.usage = chunk["usage"]
        if not chunk["choices"]:
            return []
        choice = chunk["choices"][0]
        self.finish = choice.get("finish_reason") or self.finish
        delta = choice.get("delta") or choice.get("message") or {}
        events = []
        for field, kind in (("reasoning_content", "reasoning_text"), ("content", "output_text")):
            text = delta.get(field)
            if not text:
                continue
            if field not in self.indexes:
                self.indexes[field] = len(self.items)
                item = dict(type="reasoning", summary=[]) if field == "reasoning_content" else dict(
                    type="message", role="assistant")
                item.update(id="item_" + uuid4().hex, content=[dict(type=kind, text="")])
                self.items.append(item)
                events.append(event("output_item.added", output_index=self.indexes[field], item=item))
            index = self.indexes[field]
            item = self.items[index]
            item["content"][0]["text"] += text
            events.append(event(kind + ".delta", output_index=index, item_id=item["id"],
                                content_index=0, delta=text))

        for position, call in enumerate(delta.get("tool_calls") or []):
            key = call.get("index", position)
            fn = call["function"]
            if key not in self.indexes:
                self.indexes[key] = len(self.items)
                item = dict(type="function_call", id="fc_" + uuid4().hex,
                            call_id="call_" + uuid4().hex, arguments="", **self.names[fn["name"]])
                self.items.append(item)
                if fn["name"] != "tool_search":
                    events.append(event("output_item.added", output_index=self.indexes[key], item=item))
            index = self.indexes[key]
            item = self.items[index]
            call_id = call.get("id")
            if call_id and self.call_ids.setdefault(key, call_id) != call_id:
                raise ValueError("Conflicting streamed tool call ID.")
            if fn.get("name") and fn["name"] != function_name(item):
                raise ValueError("Conflicting streamed tool name.")
            arguments = fn.get("arguments") or ""
            item["arguments"] += arguments
            if arguments and item["name"] != "tool_search":
                events.append(event("function_call_arguments.delta", output_index=index,
                                    item_id=item["id"], delta=arguments))
        return events

    def done(self):
        has_call = any(item["type"] == "function_call" for item in self.items)
        if self.finish not in ("stop", "tool_calls"):
            raise ValueError("Incomplete gateway response.")
        if not has_call and (self.finish == "tool_calls" or "content" not in self.indexes):
            raise ValueError("Incomplete gateway response.")
        # Validate every call before committing any of them to Codex.
        for item in self.items:
            if item["type"] == "function_call":
                parsed = json.loads(item["arguments"])
                if not isinstance(parsed, dict):
                    raise ValueError("Invalid function arguments.")
                if item["name"] == "tool_search":
                    del item["name"]
                    item.update(type="tool_search_call", execution="client", arguments=parsed)
        response = dict(id=self.id, status="completed", output=self.items)
        if self.usage:
            response["usage"] = dict(input_tokens=self.usage["prompt_tokens"],
                                     output_tokens=self.usage["completion_tokens"],
                                     total_tokens=self.usage["total_tokens"])
        events = [event("output_item.done", output_index=i, item=item)
                  for i, item in enumerate(self.items)]
        events.append(event("completed", response=response))
        return "".join(events)


def response_events(chat, names):
    response = Response(names)
    response.add(chat)
    return response.done()


PROTOCOL_ERRORS = (aiohttp.ClientError, asyncio.TimeoutError, AttributeError, KeyError, TypeError, IndexError,
                   json.JSONDecodeError)


async def stream_response(request, reply, names):
    response = Response(names)
    output = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
    await output.prepare(request)
    try:
        data = []
        async for line in reply.content:
            if line.startswith(b"data:"):
                data.append(line[5:].strip())
            elif not line.strip() and data:
                frame = b"\n".join(data)
                data.clear()
                if frame == b"[DONE]":
                    await output.write(response.done().encode())
                    return output
                for part in response.add(json.loads(frame)):
                    await output.write(part.encode())
    except PROTOCOL_ERRORS + (ValueError,):
        pass
    # Once headers are sent, signal failure in-band, including unexpected EOF.
    error = dict(code="incomplete_stream", message="Shared chat stream failed or ended early.")
    failed = dict(id=response.id, status="failed", error=error)
    await output.write(event("failed", response=failed).encode())
    return output


@asynccontextmanager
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
        yield reply


def endpoint(client, token):
    async def respond(request):
        if not secrets.compare_digest(request.headers.get("Authorization", ""), "Bearer " + token):
            raise web.HTTPUnauthorized()
        try:
            payload, names = chat_request(await request.json())
            async with complete(client, payload) as reply:
                if payload.get("stream"):
                    return await stream_response(request, reply, names)
                events = response_events(await reply.json(), names)
        except PROTOCOL_ERRORS:
            raise web.HTTPBadRequest(text="Gateway or Codex protocol error.") from None
        except ValueError as error:
            # A terminal turn error prevents the SDK from retrying a stale pin or a busy pool.
            raise web.HTTPBadRequest(text=str(error)) from None
        return web.Response(text=events, content_type="text/event-stream")
    return respond


def permission_layers(source, settings, cwd):
    yield settings
    if name := settings.get("profile"):
        path = source / (name + ".config.toml")
        if path.is_file():
            yield tomllib.loads(path.read_text())
        else:
            yield settings["profiles"][name]
    for folder in (cwd, *cwd.parents):
        path = folder / ".codex" / "config.toml"
        if path.is_file() and path.parent != source:
            yield tomllib.loads(path.read_text())
        if (folder / ".git").exists():
            break


def restrict(profile, layers, denied):
    """Intersect user and project restrictions with the launcher's workspace ceiling."""
    approval = None
    sandbox = ":workspace"
    untrusted = {}
    for layer in layers:
        for path, project in layer.get("projects", {}).items():
            if project.get("trust_level") == "untrusted":
                untrusted[path] = project
        policy = layer.get("approval_policy", "on-request")
        if policy == "never" or approval == "never":
            approval = "never"
        elif isinstance(policy, dict):
            current = dict(skill_approval=False, request_permissions=False)
            current.update(policy["granular"])
            if isinstance(approval, dict):
                current = {k: v and approval["granular"].get(k, False) for k, v in current.items()}
            approval = {"granular": current}
        elif policy != "on-request":
            raise SystemExit("Cannot safely combine this Codex approval policy.")

        base = layer.get("default_permissions", ":workspace")
        if base not in (":read-only", ":workspace", ":danger-full-access"):
            custom = layer.get("permissions", {}).get(base, {})
            base = custom.get("extends")
            if base not in (":read-only", ":workspace") or custom.get("filesystem"):
                raise SystemExit("Cannot safely combine custom Codex filesystem permissions.")
        if base == ":read-only" or layer.get("sandbox_mode") == "read-only":
            sandbox = ":read-only"
        workspace = layer.get("sandbox_workspace_write", {})
        if workspace.get("exclude_tmpdir_env_var"):
            denied[":tmpdir"] = "read"
        if workspace.get("exclude_slash_tmp"):
            denied[":slash_tmp"] = "read"

    # Pin explicit restrictions above project config. Leave approval unset
    # otherwise so Codex applies unless-trusted for untrusted projects.
    name = "local_" + uuid4().hex
    permissions = dict(extends=sandbox, filesystem=denied, network=dict(enabled=False))
    profile.update(default_permissions=name, permissions={name: permissions}, projects=untrusted)
    flags = ["-c", "default_permissions=" + name]
    if approval is None:
        return flags
    profile["approval_policy"] = approval
    if isinstance(approval, dict):
        for key, value in approval["granular"].items():
            flags.extend(["-c", f"approval_policy.granular.{key}={json.dumps(value)}"])
    else:
        flags.extend(["-c", "approval_policy=" + approval])
    return flags


def configure(home, source, key, servers, address, cwd=None):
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
                   shell_environment_policy=dict(exclude=["MYCE_SESSION_KEY"]),
                   cli_auth_credentials_store="file", analytics=dict(enabled=False),
                   check_for_update_on_startup=False, web_search="disabled",
                   agents=dict(enabled=False), features=dict(view_image=False, image_generation=False),
                   skills=settings.get("skills", {}), mcp_servers=selected)
    flags = restrict(profile, permission_layers(source, settings, cwd or Path.cwd()), denied)
    (home / "config.toml").write_text(tomli_w.dumps(profile))
    return flags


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
            flags = configure(home, source, key, args.mcp, address)
            env = {key: value for key, value in os.environ.items()
                   if not key.startswith(("OPENAI_", "CODEX_", "ANTHROPIC_"))}
            env.update(CODEX_HOME=str(home), MYCE_SESSION_KEY=token)
            cmd = ["codex", "--no-daemon", "-c", 'model_provider="mycelium"', *flags]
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
