"""Serve the fleet's streaming tool models to a dedicated Codex provider."""

import argparse
import asyncio
from contextlib import suppress
import json
import os
from pathlib import Path
import secrets
import shlex
import shutil

import aiohttp
from aiohttp import web
import tomli_w

from .agent import (EFFORTS, PROTOCOL_ERRORS, Response, catalog_entry, chat_request, event,
                    forward_stream, session_window, tomllib)
from .installed import _private
from .serving import REQUEST_SECONDS, authorize
from .workflow import _deployments, caller_access, complete, deployment

# Match the gateway's default Retry-After. Comments don't reach Codex's SSE reader.
PROGRESS_SECONDS = 5


def entry(row):
    levels = {feature.removeprefix("reasoning-")
              for profile in row.get("coverage", [])
              if {"chat", "tools", "stream"}.issubset(profile["features"])
              for feature in profile["features"] if feature.startswith("reasoning-")}
    supported = [dict(effort=e, description=e.title()) for e in EFFORTS if e in levels]
    model = catalog_entry(row["model"], session_window(row, None), supported,
                          vision="image" in row.get("input_modalities", ()))
    if supported:
        model["default_reasoning_level"] = supported[-1]["effort"]
    return model


async def catalog(client):
    models = []
    for row in await _deployments(client, "/v1", None):
        try:
            models.append(entry(row))
        except ValueError:
            continue  # No joint streaming and tools profile.
    return models


async def warm(client, row):
    # Legacy 503s are ambiguous even after dispatch. Only a disposable probe
    # may encounter one before we have a ready allocation for the real turn.
    model = row["model"]
    deadline = asyncio.get_running_loop().time() + REQUEST_SECONDS
    while not row.get("resident_allocation"):
        delay = PROGRESS_SECONDS
        if row["state"] in ("not_loaded", "released"):
            probe = dict(model=model, messages=[dict(role="user", content="Hi")], max_tokens=1)
            async with client.post("/v1/chat/completions", json=probe, allow_redirects=False) as reply:
                if reply.status == 503:
                    if reply.content_type == "application/json":
                        code = (await reply.json()).get("error", {}).get("code")
                        if code != "not_ready":
                            raise ValueError("The fleet could not schedule this model.")
                    delay = int(reply.headers.get("Retry-After", delay))
                elif reply.status != 200:
                    raise ValueError(f"Gateway refused model load (HTTP {reply.status}).")
        if not 0 < delay < deadline - asyncio.get_running_loop().time():
            raise ValueError("No engine became ready within the admission window.")
        await asyncio.sleep(delay)
        try:
            row = await deployment(client, model, None)
        except (web.HTTPServiceUnavailable, aiohttp.ClientConnectionError):
            row = dict(state="loading")  # Only repeat discovery after a restart.


async def progress(output, response):
    while True:
        await asyncio.sleep(PROGRESS_SECONDS)
        await output.write(event("in_progress", response=dict(id=response.id, status="in_progress")).encode())


def application(client, token):
    async def models(request):
        authorize(request, token)
        try:
            rows = await catalog(client)
        except PROTOCOL_ERRORS + (web.HTTPServiceUnavailable, ValueError):
            raise web.HTTPServiceUnavailable(text="Fleet catalog unavailable.") from None
        return web.json_response(dict(object="list", data=[
            dict(id=m["slug"], object="model", owned_by="mycelium") for m in rows]))

    async def respond(request):
        authorize(request, token)
        try:
            body = await request.json()
            model = body["model"]
            if body.get("stream") is not True:
                raise ValueError("This provider requires streaming.")
            row = await deployment(client, model, None)
            info = entry(row)
            payload, names = chat_request(body, model, info["context_window"], map_effort=False)
            effort = payload.get("reasoning_effort")
            if effort and effort not in [level["effort"] for level in info["supported_reasoning_levels"]]:
                raise ValueError("Reasoning effort unavailable for this model.")
        except PROTOCOL_ERRORS + (web.HTTPServiceUnavailable,):
            raise web.HTTPBadRequest(text="Cannot read fleet deployment or request.") from None
        except ValueError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from None

        response = Response(names, model)
        output = web.StreamResponse(headers={"Content-Type": "text/event-stream"})
        await output.prepare(request)
        await output.write(event("created", response=dict(id=response.id, status="in_progress")).encode())
        pulse = asyncio.create_task(progress(output, response))
        try:
            if row.get("state") in ("not_loaded", "released", "loading") or row.get("requests_waiting"):
                text = ("Waiting for room on the fleet." if row["state"] == "loaded"
                        else "Waiting for the fleet to load the model.")
                item = dict(type="message", role="assistant", phase="commentary", id=response.id + "_wait",
                            content=[dict(type="output_text", text=text)])
                await output.write(event("output_item.added", output_index=0, item=item).encode())
                await output.write(event("output_item.done", output_index=0, item=item).encode())
            if not row.get("on_demand"):
                await warm(client, row)
            async with complete(client, payload) as reply:
                return await forward_stream(output, reply, response)
        except PROTOCOL_ERRORS + (web.HTTPServiceUnavailable, ValueError) as exc:
            message = str(exc) if type(exc) is ValueError else "Fleet unavailable or connection lost. Turn stopped."
            error = dict(code="gateway_error", message=message)
            await output.write(event("failed", response=dict(id=response.id, status="failed", error=error)).encode())
            return output
        finally:
            pulse.cancel()
            with suppress(asyncio.CancelledError, ConnectionError):
                await pulse

    app = web.Application(client_max_size=16 << 20)
    app.router.add_get("/v1/models", models)
    app.router.add_post("/v1/responses", respond)
    return app


def setup(home, port, models):
    if not 0 < port <= 65535:
        raise ValueError("Choose a fixed TCP port.")
    if not models:
        raise ValueError("No fleet models support streaming and tools.")
    if home.exists() and not (home / "picker.token").exists() and any(home.iterdir()):
        raise ValueError("Choose a new, dedicated Codex home.")
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    auth = home / "picker.token"
    if not auth.exists():
        with os.fdopen(os.open(auth, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as file:
            file.write(secrets.token_urlsafe())
    _private(auth)
    path = home / "models.json"
    provider = dict(name="Mycelium", base_url=f"http://127.0.0.1:{port}/v1", wire_api="responses",
                    auth=dict(command="/bin/cat", args=[str(auth)], refresh_interval_ms=0),
                    request_max_retries=0, stream_max_retries=0, stream_idle_timeout_ms=REQUEST_SECONDS * 1000)
    config = dict(model_provider="mycelium", model_catalog_json=str(path), web_search="disabled",
                  features=dict(view_image=False, image_generation=False), model_providers=dict(mycelium=provider))
    pending = home / "models.tmp"
    pending.write_text(json.dumps(dict(models=models)))
    pending.replace(path)
    config_path = home / "config.toml"
    if not config_path.exists():
        config_path.write_text(tomli_w.dumps(config))
    elif provider["base_url"] != tomllib.loads(config_path.read_text())["model_providers"]["mycelium"]["base_url"]:
        raise ValueError("Use the original port or a new dedicated Codex home.")
    vision = any("image" in model.get("input_modalities", ()) for model in models)
    flags = shlex.join(["-c", 'model_provider="mycelium"', "-c", f"model_catalog_json={json.dumps(str(path))}",
                        "-c", f"features.view_image={str(vision).lower()}"])
    return dict(driver="codex", displayName="Mycelium", enabled=True,
                config=dict(binaryPath=shutil.which("codex"), homePath=str(home), launchArgs=flags))


async def run(args):
    origin, tls, _, bearer = caller_access(args.origin, args.cert, args.key)
    async with aiohttp.ClientSession(base_url=origin, headers={"Authorization": "Bearer " + bearer},
                                     connector=aiohttp.TCPConnector(ssl=tls),
                                     timeout=aiohttp.ClientTimeout(total=REQUEST_SECONDS)) as client:
        if args.setup:
            print(json.dumps({"mycelium": setup(args.home, args.port, await catalog(client))}, indent=2))
            return
        app = application(client, _private(args.home / "picker.token").strip())
        runner = web.AppRunner(app, access_log=None, handler_cancellation=True)
        await runner.setup()
        try:
            await web.TCPSite(runner, "127.0.0.1", args.port).start()
            await asyncio.Event().wait()
        finally:
            await runner.cleanup()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--origin")
    parser.add_argument("--cert", type=Path)
    parser.add_argument("--key", type=Path)
    parser.add_argument("--setup", action="store_true")
    options = parser.parse_args()
    options.home = options.home.resolve()
    asyncio.run(run(options))
