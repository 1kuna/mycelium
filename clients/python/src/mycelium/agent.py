"""Run Codex with a session-local Responses endpoint for the shared chat pool."""

import argparse
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import json
from math import ceil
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

from .serving import ADMISSION_HEADER, REQUEST_SECONDS, unavailable
from .workflow import Workflow

if sys.version_info >= (3, 11):
    import tomllib
else:
    import tomli as tomllib

MODEL = "qwen4-35b-a3b"
CONTEXT = 262144
EFFORTS = {
    "none": "none",
    "minimal": "low",
    "low": "low",
    "medium": "high",
    "high": "high",
    "xhigh": "xhigh",
    "max": "xhigh",
    "ultra": "xhigh",
}


def effort_override(value):
    key, _, effort = value.partition("=")
    effort = effort.strip()
    if len(effort) >= 2 and effort[0] in ("'", '"') and effort[-1] == effort[0]:
        effort = effort[1:-1]
    if key.strip() != "model_reasoning_effort" or effort not in EFFORTS:
        raise argparse.ArgumentTypeError("Expected model_reasoning_effort=" + "|".join(EFFORTS))
    return f'model_reasoning_effort="{effort}"'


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


def chat_request(body, model, context):
    if body["model"] != model:
        raise ValueError(f"This session requires model alias {model!r}.")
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
    payload = dict(model=model, context=context, messages=messages, tools=tools)
    effort = (body.get("reasoning") or {}).get("effort")
    if effort is not None:
        if not isinstance(effort, str) or effort not in EFFORTS:
            raise ValueError("Unsupported reasoning effort. Choose " + ", ".join(EFFORTS) + ".")
        target = EFFORTS[effort] if model == MODEL else effort
        payload["reasoning_effort"] = target
        if effort != target:
            print(f"Mycelium: mapping Codex effort {effort} to {target}.", file=sys.stderr)
    if body.get("max_output_tokens") is not None:
        payload["max_tokens"] = body["max_output_tokens"]
    if body.get("stream"):
        payload.update(stream=True, stream_options=dict(include_usage=True))
    return payload, names


def event(kind, **fields):
    name = "response." + kind
    data = json.dumps(dict(type=name, **fields))
    return f"event: {name}\ndata: {data}\n\n"


class ModelMismatch(ValueError):
    pass


class Response:
    """Keep a stable Responses item ID for each Chat output across deltas."""

    def __init__(self, names, model):
        self.names = names
        self.model = model
        self.id = "resp_" + uuid4().hex
        self.items = []
        self.call_indexes = {}
        self.call_ids = {}
        self.finish = None
        self.usage = None

    def add(self, chunk):
        if "error" in chunk:
            raise ValueError("Gateway chat returned an error.")
        if ("model" in chunk or chunk["choices"]) and chunk.get("model") != self.model:
            raise ModelMismatch(f"Gateway response did not identify model alias {self.model!r}.")
        if chunk.get("usage"):
            self.usage = chunk["usage"]
        if not chunk["choices"]:
            return []
        choice = chunk["choices"][0]
        self.finish = choice.get("finish_reason") or self.finish
        delta = choice.get("delta") or choice.get("message") or {}
        events = []
        for field, kind, item_type in (("reasoning_content", "reasoning_text", "reasoning"),
                                       ("content", "output_text", "message")):
            text = delta.get(field)
            if not text:
                continue
            # Only adjacent text deltas belong to the same output item.
            if not self.items or self.items[-1]["type"] != item_type:
                item = dict(type=item_type, id="item_" + uuid4().hex, content=[dict(type=kind, text="")])
                if item_type == "reasoning":
                    item["summary"] = []
                else:
                    item["role"] = "assistant"
                events.append(event("output_item.added", output_index=len(self.items), item=item))
                self.items.append(item)
            index = len(self.items) - 1
            item = self.items[-1]
            item["content"][0]["text"] += text
            events.append(event(kind + ".delta", output_index=index, item_id=item["id"],
                                content_index=0, delta=text))

        for position, call in enumerate(delta.get("tool_calls") or []):
            key = call.get("index", position)
            fn = call["function"]
            if key not in self.call_indexes:
                self.call_indexes[key] = len(self.items)
                item = dict(type="function_call", id="fc_" + uuid4().hex,
                            call_id="call_" + uuid4().hex, arguments="", **self.names[fn["name"]])
                self.items.append(item)
                if fn["name"] != "tool_search":
                    events.append(event("output_item.added", output_index=self.call_indexes[key], item=item))
            index = self.call_indexes[key]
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
        response = dict(id=self.id)
        if self.usage:
            prompt = self.usage["prompt_tokens"]
            output = self.usage["completion_tokens"]
            response["usage"] = dict(input_tokens=prompt, output_tokens=output,
                                     total_tokens=self.usage.get("total_tokens", prompt + output))
        if self.finish == "length":
            # Codex treats response.incomplete as terminal. Never commit partial calls.
            response.update(status="incomplete", output=[], incomplete_details=dict(reason="max_output_tokens"))
            return event("incomplete", response=response)

        has_message = any(item["type"] == "message" for item in self.items)
        if self.finish not in ("stop", "tool_calls"):
            raise ValueError("Incomplete gateway response.")
        if not self.call_indexes and (self.finish == "tool_calls" or not has_message):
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
        response.update(status="completed", output=self.items)
        events = [event("output_item.done", output_index=i, item=item)
                  for i, item in enumerate(self.items)]
        events.append(event("completed", response=response))
        return "".join(events)


def response_events(chat, names, model):
    response = Response(names, model)
    response.add(chat)
    return response.done()


PROTOCOL_ERRORS = (aiohttp.ClientError, asyncio.TimeoutError, AttributeError, KeyError, TypeError, IndexError,
                   json.JSONDecodeError)


async def stream_response(request, reply, names, model):
    response = Response(names, model)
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
                chunk = json.loads(frame)
                if isinstance(chunk, dict) and "error" in chunk:
                    error = dict(code="gateway_error", message="Shared chat returned an error during generation.")
                    break
                for part in response.add(chunk):
                    await output.write(part.encode())
        else:
            error = dict(code="incomplete_stream", message="Shared chat stream ended before [DONE].")
    except asyncio.TimeoutError:
        error = dict(code="stream_timeout", message="Shared chat request timed out during streaming.")
    except aiohttp.ClientError:
        error = dict(code="stream_transport_error", message="Lost the shared chat connection during streaming.")
    except ModelMismatch as exc:
        error = dict(code="model_mismatch", message=str(exc))
    except PROTOCOL_ERRORS + (ValueError,):
        error = dict(code="invalid_response", message="Invalid shared chat stream or tool call.")
    # Headers are committed. Report the failure in-band without echoing upstream data.
    failed = dict(id=response.id, status="failed", error=error)
    await output.write(event("failed", response=failed).encode())
    return output


async def deployment(client, model, context):
    async with client.get("/v1/deployments?resident_only=1", allow_redirects=False) as reply:
        if reply.status == 503:
            raise web.HTTPServiceUnavailable(headers={"Retry-After": reply.headers.get("Retry-After", "5")})
        if reply.status != 200:
            raise ValueError(f"Gateway readiness HTTP {reply.status}. Check access and retry later.")
        rows = (await reply.json())["data"]
    matches = [row for row in rows if row["model"] == model]
    if not matches:
        raise ValueError(f"Model alias {model!r} is absent from the gateway.")
    row = next((row for row in matches if row["context"] >= context), None)
    if row is None:
        largest = max(row["context"] for row in matches)
        raise ValueError(f"Model alias {model!r} has a maximum context of {largest} tokens. "
                         f"This session requests {context}.")
    if row.get("state") == "draining":
        raise web.HTTPServiceUnavailable()
    return row


@asynccontextmanager
async def complete(client, payload, workflow=None):
    context = payload["context"]
    row = await deployment(client, payload["model"], context)
    on_demand = workflow is not None or row.get("on_demand") is True
    if on_demand or row.get("state") in {"not_loaded", "released", "loading"}:
        headers = {}
    elif row.get("resident_allocation"):
        headers = {"X-Mycelium-Resident-Only": row["resident_allocation"]}
    else:
        raise ValueError("No ready allocation. Back off before retrying.")
    # Only the serving engine can count the rendered prompt and tools against
    # the model context. Generation is open-ended unless Codex set a limit.
    limit = payload.get("max_tokens")
    if limit is not None:
        if type(limit) is not int or limit <= 0:
            raise ValueError("Expected a positive integer output token limit.")
        payload["max_tokens"] = min(context, limit)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + REQUEST_SECONDS
    options = {}
    while True:
        if workflow is not None:
            try:
                headers = workflow.headers
            except RuntimeError:
                raise ValueError("Batch workflow expired. Start a fresh batch.") from None
        if on_demand:
            # Keep our place behind long generations for the full admission
            # budget. The gateway caps this at its own startup deadline.
            remaining = ceil(deadline - loop.time())
            if remaining <= 0:
                raise web.HTTPServiceUnavailable()
            headers["Prefer"] = f"wait={remaining}"
            if "max_turn_seconds" in row:
                # Admission and generation have independent budgets. The
                # gateway tightens this ceiling after selecting the engine.
                options["timeout"] = aiohttp.ClientTimeout(total=remaining + row["max_turn_seconds"])
        async with client.post("/v1/chat/completions", headers=headers, json=payload,
                               allow_redirects=False, **options) as reply:
            if reply.status == 200:
                yield reply
                return
            if reply.status == 409:
                if workflow is not None:
                    if (reply.content_type == "application/json"
                            and (await reply.json())["error"]["code"] == "workflow_conflict"):
                        raise ValueError("Another workflow holds the required capacity. Retry after it closes.")
                    raise ValueError("Workflow or qualification changed. Start a fresh batch.")
                raise ValueError("Allocation changed. Retry to refresh readiness.")
            if reply.status == 422:
                code = (await reply.json())["error"]["code"]
                if code in {"context_overflow", "context_too_large"}:
                    raise ValueError("Check the approved context, rendered prompt and output limit.")
                raise ValueError("The qualified engine does not support this turn's options.")
            if reply.status != 503:
                raise ValueError(f"Gateway chat HTTP {reply.status}.")
            delay = reply.headers.get("Retry-After", "5")
            # A timeout or failure after dispatch might have produced a result.
            # Only retry a turn the gateway explicitly held before admission.
            if (not on_demand or reply.headers.get(ADMISSION_HEADER) != "waiting"
                    or not delay.isdecimal() or not 0 < int(delay) < deadline - loop.time()):
                raise web.HTTPServiceUnavailable(headers={"Retry-After": delay})
        await asyncio.sleep(int(delay))


def endpoint(client, token, model=MODEL, context=CONTEXT, workflow=None):
    async def respond(request):
        if not secrets.compare_digest(request.headers.get("Authorization", ""), "Bearer " + token):
            raise web.HTTPUnauthorized()
        try:
            payload, names = chat_request(await request.json(), model, context)
            async with complete(client, payload, workflow) as reply:
                if payload.get("stream"):
                    return await stream_response(request, reply, names, model)
                events = response_events(await reply.json(), names, model)
        except web.HTTPServiceUnavailable as exc:
            response = unavailable()
            response.headers["Retry-After"] = exc.headers.get("Retry-After", "5")
            return response
        except PROTOCOL_ERRORS:
            raise web.HTTPBadRequest(text="Gateway or Codex protocol error.") from None
        except ValueError as error:
            # A terminal turn error prevents the SDK from retrying a stale pin.
            raise web.HTTPBadRequest(text=str(error)) from None
        return web.Response(text=events, content_type="text/event-stream")
    return respond


def configure(home, source, servers, address, auth_file, model=MODEL, context=CONTEXT):
    """Snapshot user settings. Codex alone loads project config and resolves trust."""
    config = source / "config.toml"
    settings = tomllib.loads(config.read_text()) if config.is_file() else {}
    available = settings.pop("mcp_servers", {})
    selected = {}
    for name in servers:
        server = available.get(name)
        if not server or not server.get("enabled", True):
            raise SystemExit(f"MCP server absent or disabled in Codex: {name}")
        selected[name] = server
    settings["mcp_servers"] = selected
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
    levels = [
        dict(effort=level, description=f"Uses {target}" if model == MODEL and level != target else level.title())
        for level, target in EFFORTS.items()
    ]
    entry = dict(
        slug=model, display_name=model, context_window=context, input_modalities=["text"],
        supported_reasoning_levels=levels,
        shell_type="unified_exec", visibility="list", supported_in_api=True, priority=0,
        support_verbosity=False, truncation_policy=dict(mode="tokens", limit=10000),
        experimental_supported_tools=[], supports_search_tool=True,
        include_skills_usage_instructions=True,
        base_instructions="You are Codex running on the shared local model. "
        "Use the available tools and instructions to complete tasks and verify results. "
        "Check deferred tools before declaring a capability unavailable.",
    )
    catalog.write_text(json.dumps(dict(models=[entry])))
    auth = dict(command="/bin/cat", args=[str(auth_file)], refresh_interval_ms=0)
    provider = dict(name="Mycelium", base_url=address, wire_api="responses",
                    auth=auth, request_max_retries=0,
                    stream_max_retries=0, stream_idle_timeout_ms=1800000)
    # A fresh provider ID keeps project and profile definitions from redirecting requests.
    provider_id = "mycelium_" + uuid4().hex
    settings["model_providers"] = {provider_id: provider}
    for path in ("sqlite_home", "log_dir"):
        settings.pop(path, None)
    (home / "config.toml").write_text(tomli_w.dumps(settings))
    return [
        "-c", f'model_provider="{provider_id}"', "-m", model,
        "-c", f"model_context_window={context}",
        "-c", f"model_catalog_json={json.dumps(str(catalog))}",
        "-c", 'web_search="disabled"',
        "-c", "features.view_image=false", "-c", "features.image_generation=false",
    ]


async def launch(args, home):
    origin = URL(args.origin)
    if origin.scheme != "https" or not origin.host or origin != origin.origin():
        raise SystemExit("Supply the gateway HTTPS origin without a path or credentials.")
    key = args.key.resolve(strict=True)
    tls = ssl.create_default_context(cafile=str(args.cert))
    bearer = key.read_text().strip()
    headers = {"Authorization": "Bearer " + bearer}
    token = secrets.token_urlsafe()
    async with (
        aiohttp.ClientSession(base_url=origin, headers=headers, connector=aiohttp.TCPConnector(ssl=tls),
                              timeout=aiohttp.ClientTimeout(total=REQUEST_SECONDS)) as client,
        AsyncExitStack() as stack,
    ):
        workflow = None
        if args.batch:
            try:
                row = await deployment(client, args.model, args.context)
                if row.get("on_demand") is True:
                    workflow = await stack.enter_async_context(Workflow(client, "/v1", bearer, args.model))
            except web.HTTPServiceUnavailable:
                raise SystemExit("Gateway not ready. Retry the batch after backoff.") from None
            except PROTOCOL_ERRORS + (RuntimeError,):
                raise SystemExit("Could not establish a batch session with the gateway.") from None
            except ValueError as error:
                raise SystemExit(str(error)) from None
        app = web.Application(client_max_size=16 << 20)
        app.router.add_post("/v1/responses", endpoint(client, token, args.model, args.context, workflow))
        runner = web.AppRunner(app, access_log=None, handler_cancellation=True)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", 0).start()
            address = f"http://127.0.0.1:{runner.addresses[0][1]}/v1"
            source = Path(os.environ.get("CODEX_HOME", Path.home() / ".codex")).resolve()
            env = {name: value for name, value in os.environ.items()
                   if not name.startswith(("OPENAI_", "CODEX_API_KEY", "CODEX_AUTH_", "ANTHROPIC_"))
                   and value not in (str(args.key), str(key), bearer)}
            env["CODEX_HOME"] = str(home)
            # Codex may restart its auth command without inherited descriptors.
            # Only the loopback token goes in the private, session-lifetime file.
            with tempfile.NamedTemporaryFile(dir=home) as auth_file:
                auth_file.write(token.encode())
                auth_file.flush()
                flags = configure(home, source, args.mcp, address, auth_file.name, args.model, args.context)
                cmd = ["codex", "--no-daemon", *flags]
                if args.config:
                    cmd.extend(["-c", args.config])
                if args.batch:
                    cmd.extend(["exec", "--ephemeral", "--json"])
                if args.prompt:
                    cmd.extend(["--", args.prompt])
                process = await asyncio.create_subprocess_exec(*cmd, env=env)
                return await process.wait()
        finally:
            await runner.cleanup()


def main():
    if sys.argv[1:] == ["--check-model-status"]:
        print("model-status-v1")
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin", required=True)
    parser.add_argument("--cert", required=True, type=Path)
    parser.add_argument("--key", required=True, type=Path)
    parser.add_argument("-m", "--model", default=MODEL, help="Exact gateway model alias")
    parser.add_argument("--context", type=int, default=CONTEXT, help="Context length in tokens")
    parser.add_argument("-c", "--config", type=effort_override, metavar="model_reasoning_effort=LEVEL")
    parser.add_argument("--mcp", action="append", default=[], help="Enabled Codex MCP server name")
    parser.add_argument("--batch", action="store_true", help="Use Codex exec with JSON events")
    parser.add_argument("prompt", nargs="?")
    args = parser.parse_args()
    if not args.model.strip():
        parser.error("--model requires a nonempty gateway alias")
    if args.context < 1:
        parser.error("--context requires a positive integer")
    with tempfile.TemporaryDirectory(prefix="myce-codex-", dir=Path.home()) as directory:
        return asyncio.run(launch(args, Path(directory)))


if __name__ == "__main__":
    sys.exit(main())
