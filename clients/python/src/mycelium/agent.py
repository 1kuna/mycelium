"""Run Codex with a session-local Responses endpoint for the shared chat pool."""

import argparse
import asyncio
from contextlib import AsyncExitStack, contextmanager
import json
import os
from pathlib import Path
import secrets
import shutil
import signal
import sys
import tempfile
from uuid import uuid4

import aiohttp
from aiohttp import web
import tomli_w

from .serving import REQUEST_SECONDS, unavailable
from .workflow import Workflow, caller_access, complete, deployment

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


def chat_content(parts):
    if not any(part.get("type") == "input_image" for part in parts):
        return "\n".join(part["text"] for part in parts)
    content = []
    for part in parts:
        if part.get("type") == "input_image":
            url = part.get("image_url")
            if not isinstance(url, str):
                raise ValueError("Send images as base64 image data URLs.")
            content.append(dict(type="image_url", image_url=dict(url=url)))
        else:
            content.append(dict(type="text", text=part["text"]))
    return content


def chat_request(body, model, context, *, map_effort=True):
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
            content = chat_content(item["content"])
            if (role == "system" and isinstance(content, str) and messages and messages[-1]["role"] == role
                    and isinstance(messages[-1]["content"], str)):
                messages[-1]["content"] += "\n" + content
            else:
                messages.append(dict(role=role, content=content))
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
                output = chat_content(output)
            messages.append(dict(role="tool", tool_call_id=item["call_id"], content=output))
        else:
            raise ValueError("Unsupported input: " + kind)
    payload = dict(model=model, context=context, messages=messages, tools=tools)
    effort = (body.get("reasoning") or {}).get("effort")
    if effort is not None:
        if not isinstance(effort, str) or effort not in EFFORTS:
            raise ValueError("Unsupported reasoning effort. Choose " + ", ".join(EFFORTS) + ".")
        target = EFFORTS[effort] if map_effort and model == MODEL else effort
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


async def _stream_lines(content):
    # aiohttp's line reader rejects a single SSE line above its buffer limit.
    # An engine can emit the whole argument of a tool call in one event.
    pending = bytearray()
    previous_cr = False
    async for chunk in content.iter_chunked(65536):
        # SSE accepts CR, LF and CRLF. A CR already ended the line even
        # if its matching LF arrives in the next chunk.
        if previous_cr and chunk.startswith(b"\n"):
            chunk = chunk[1:]
        previous_cr = chunk.endswith(b"\r")
        *lines, tail = chunk.replace(b"\r\n", b"\n").replace(b"\r", b"\n").split(b"\n")
        for line in lines:
            pending.extend(line)
            yield bytes(pending)
            pending.clear()
        pending.extend(tail)


async def stream_response(request, reply, names, model):
    response = Response(names, model)
    output = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
    await output.prepare(request)
    return await forward_stream(output, reply, response)


async def forward_stream(output, reply, response):
    try:
        data = []
        async for line in _stream_lines(reply.content):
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


def session_window(row, config):
    """Choose one stable Codex window from jointly qualified streaming tool profiles."""
    if "coverage" not in row:
        return row["context"]  # Legacy deployments advertise a single window.
    # Codex resolves project trust and can inherit or change its effort.
    # Keep the largest window that works across the supported efforts unless
    # the caller picked one. Never combine disjoint tool and reasoning probes.
    windows = {}
    for profile in row["coverage"]:
        features = profile["features"]
        if {"chat", "stream", "tools"}.issubset(features):
            for effort in ("", *EFFORTS):
                if not effort or "reasoning-" + effort in features:
                    windows[effort] = max(windows.get(effort, 0), profile["context"])
    requested = tomllib.loads(config)["model_reasoning_effort"] if config else None
    window = windows.get(requested) if requested else min(windows.values(), default=0)
    if not window:
        effort = f" with reasoning-{requested}" if requested else ""
        raise ValueError(f"No qualified window for streaming{effort} and tools together.")
    return window


def catalog_entry(model, context, levels, *, vision=False):
    return dict(
        slug=model, display_name=model, context_window=context, input_modalities=["text", "image"] if vision else ["text"],
        supported_reasoning_levels=levels,
        shell_type="unified_exec", visibility="list", supported_in_api=True, priority=0,
        support_verbosity=False, truncation_policy=dict(mode="tokens", limit=10000),
        experimental_supported_tools=[], supports_search_tool=True,
        include_skills_usage_instructions=True,
        base_instructions="You are Codex running on the shared local model.",
    )


def configure(home, source, servers, address, auth_file, model=MODEL, context=CONTEXT, *, max_turn_seconds=0, vision=False):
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
    entry = catalog_entry(model, context, levels, vision=vision)
    catalog.write_text(json.dumps(dict(models=[entry])))
    auth = dict(command="/bin/cat", args=[str(auth_file)], refresh_interval_ms=0)
    provider = dict(name="Mycelium", base_url=address, wire_api="responses",
                    auth=auth, request_max_retries=0,
                    stream_max_retries=0, stream_idle_timeout_ms=(REQUEST_SECONDS + max_turn_seconds) * 1000)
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
        "-c", f"features.view_image={str(vision).lower()}", "-c", "features.image_generation=false",
    ]


@contextmanager
def codex_home():
    """Yield a private Codex home and the lock that marks it in use.

    Codex refuses a home under the system temporary directory. A killed launcher
    can't remove its own home, so each launch removes the unlocked ones first.
    """
    import fcntl  # Keep the module importable on other platforms.

    parent = Path.home() / ".cache/myce/codex"
    parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    gate = os.open(parent, os.O_RDONLY)
    try:
        # Held until the new home is locked, so another launch can't sweep it.
        fcntl.flock(gate, fcntl.LOCK_EX)
        for old in parent.iterdir():
            try:
                lock = os.open(old, os.O_RDONLY)
            except FileNotFoundError:
                continue  # its launcher just finished
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                shutil.rmtree(old, ignore_errors=True)
            except BlockingIOError:
                pass
            finally:
                os.close(lock)
        directory = tempfile.TemporaryDirectory(dir=parent)
        lock = os.open(directory.name, os.O_RDONLY)
        fcntl.flock(lock, fcntl.LOCK_EX)
    finally:
        os.close(gate)
    try:
        with directory:
            yield Path(directory.name), lock
    finally:
        os.close(lock)


async def launch(args, home, lock):
    try:
        origin, tls, key, bearer = caller_access(args.origin, args.cert, args.key)
    except (OSError, ValueError) as error:
        raise SystemExit(str(error)) from None
    headers = {"Authorization": "Bearer " + bearer}
    token = secrets.token_urlsafe()
    async with (
        aiohttp.ClientSession(base_url=origin, headers=headers, connector=aiohttp.TCPConnector(ssl=tls),
                              timeout=aiohttp.ClientTimeout(total=REQUEST_SECONDS)) as client,
        AsyncExitStack() as stack,
    ):
        workflow = None
        try:
            row = await deployment(client, args.model, args.context)
            context = args.context or session_window(row, args.config)
            turn_seconds = row.get("max_turn_seconds", 0)
            if (type(context) is not int or not 0 < context <= row["context"]
                    or type(turn_seconds) is not int or turn_seconds < 0):
                raise ValueError("Invalid gateway context or turn deadline.")
            if args.batch and row.get("on_demand") is True:
                control = await stack.enter_async_context(aiohttp.ClientSession(
                    base_url=origin, connector=aiohttp.TCPConnector(ssl=tls)))
                workflow = await stack.enter_async_context(Workflow(control, "/v1", bearer, args.model, turns=client))
        except web.HTTPServiceUnavailable:
            raise SystemExit("Gateway not ready. Retry after backoff.") from None
        except PROTOCOL_ERRORS + (RuntimeError,):
            raise SystemExit("Could not establish a session with the gateway.") from None
        except ValueError as error:
            raise SystemExit(str(error)) from None
        app = web.Application(client_max_size=16 << 20)
        app.router.add_post("/v1/responses", endpoint(client, token, args.model, context, workflow))
        runner = web.AppRunner(app, access_log=None, handler_cancellation=True)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", 0).start()
            address = f"http://127.0.0.1:{runner.addresses[0][1]}/v1"
            source = Path(os.environ.get("CODEX_HOME", Path.home() / ".codex")).resolve()
            private = {str(key), str(key.resolve()), bearer}
            env = {name: value for name, value in os.environ.items()
                   if name != "CALLER_KEY_FILE"
                   and not name.startswith(("OPENAI_", "CODEX_API_KEY", "CODEX_AUTH_", "ANTHROPIC_"))
                   and value not in private}
            env["CODEX_HOME"] = str(home)
            # Codex may restart its auth command without inherited descriptors.
            # Only the loopback token goes in the private, session-lifetime file.
            with tempfile.NamedTemporaryFile(dir=home) as auth_file:
                auth_file.write(token.encode())
                auth_file.flush()
                flags = configure(home, source, args.mcp, address, auth_file.name, args.model, context,
                                  max_turn_seconds=turn_seconds, vision="image" in row.get("input_modalities", ()))
                cmd = ["codex", "--no-daemon", *flags]
                if args.config:
                    cmd.extend(["-c", args.config])
                if args.batch:
                    cmd.extend(["exec", "--ephemeral", "--json"])
                if args.prompt:
                    cmd.extend(["--", args.prompt])
                # Codex shares the lock, so a home outlives a killed launcher only while in use.
                process = await asyncio.create_subprocess_exec(*cmd, env=env, pass_fds=(lock,))
                try:
                    return await process.wait()
                finally:
                    if process.returncode is None:
                        process.terminate()
                        await process.wait()
        finally:
            await runner.cleanup()


def main():
    if sys.argv[1:] == ["--check-model-status"]:
        print("model-status-v1")
        return 0
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origin", help="Gateway HTTPS origin. Omit all three access flags "
                                         "to use ~/.config/myce/caller.json")
    parser.add_argument("--cert", type=Path)
    parser.add_argument("--key", type=Path)
    parser.add_argument("-m", "--model", default=MODEL, help="Exact gateway model alias")
    parser.add_argument("--context", type=int, help="Override the session window in tokens")
    parser.add_argument("-c", "--config", type=effort_override, metavar="model_reasoning_effort=LEVEL")
    parser.add_argument("--mcp", action="append", default=[], help="Enabled Codex MCP server name")
    parser.add_argument("--batch", action="store_true", help="Use Codex exec with JSON events")
    parser.add_argument("prompt", nargs="?")
    args = parser.parse_args()
    if not args.model.strip():
        parser.error("--model requires a nonempty gateway alias")
    if args.context is None and args.model == MODEL:
        args.context = CONTEXT
    if args.context is not None and args.context < 1:
        parser.error("--context requires a positive integer")
    for signum in (signal.SIGTERM, signal.SIGHUP):
        if signal.getsignal(signum) is not signal.SIG_IGN:  # nohup
            signal.signal(signum, lambda number, _: sys.exit(128 + number))
    with codex_home() as (home, lock):
        return asyncio.run(launch(args, home, lock))


if __name__ == "__main__":
    sys.exit(main())
