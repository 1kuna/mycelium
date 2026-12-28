# Ask a shared local model

Detail for [the guide](../SKILL.md). Requests from many agents share one loaded model.

With the [picker service](https://github.com/1kuna/mycelium/blob/main/docs/services.md#pick-a-fleet-model-in-t3-code)
configured, choose Mycelium and an alias in a new T3 Code thread, or pass
`--provider mycelium --model ALIAS` to `t3 thread start`. A cold model
loads on demand. Leave the turn open while it waits. An interrupted
stream fails without replay. Check tool effects before resubmitting.

With [caller access](https://github.com/1kuna/mycelium/blob/main/docs/services.md#configure-a-caller-once) configured, run `python -m mycelium.agent` for the default model and 262144 tokens. Use `--model NAME` for another alias and its qualified streaming tool window. Add `--context TOKENS` for a specific size. In Python use `async with Workflow.from_installed(model) as scope`. Keep `~/.config/myce/caller.json` and `caller.token` outside the project and job inputs.

On fleets with the [agent gateway](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-agent-chat), use the gateway HTTPS origin plus `/v1` as your OpenAI base URL and the caller bearer as your API key. Discover aliases with `GET /v1/models`. Send independent prompts as separate `POST /v1/chat/completions` requests. They can arrive together and share a model load. Retry HTTP 503 `not_ready` after `Retry-After` seconds.

`python -m mycelium.agent --batch 'TASK'` keeps Codex and its local subagents in one workflow until exit. The `--idle-seconds` window starts after the last interactive chat turn. Workflow turns leave that deadline unchanged.

In Python, import `Workflow` from `mycelium.workflow`. Use `async with Workflow.from_installed(model) as scope` across dispatches and `async with scope.chat(messages) as reply` per conversation. For explicit access use `Workflow.open(base_url, api_key, model)` with the verified HTTPS origin plus `/v1`. The client waits for admission and renews the lease. Close the scope after the last turn. [Workflow example](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-inference-for-a-workflow)

The gateway chooses the largest ready window qualified for the turn's features and considers cold matches when needed. For long prompts, set `context` to the total window including tools and replies. Check that one `coverage` entry in `GET /v1/models` covers the window and all features together. On 409 `context_capacity` (above native) or `no_qualified_recipe` (missing coverage), check `max_context`. A 422 `context_overflow` means the rendered turn needs more room.

For OCR, choose `image-png` or `image-jpeg` and send one base64 data URL as a user `image_url` within `max_image_pixels`. For `vision_unavailable`, check the gateway's Python `vision` extra. [Image example](https://github.com/1kuna/mycelium/blob/main/docs/services.md#qualified-image-input)

During a drain keep the scope and model name. An unpinned turn can move to another qualified device. On 409 `workflow_conflict`, retry after the competing workflow releases capacity. Direct clients can send `scope.headers` and `Prefer: wait=60` to hold their place. Allow the admission wait plus `max_turn_seconds` from `GET /v1/deployments` and network time. Retry a 503 only with `X-Mycelium-Admission: waiting`, which confirms the turn is still awaiting dispatch.

While a scope is open, use `await asyncio.to_thread(client.run_command, command, **options)` for blocking project work so lease renewal continues. Keep gateway and queue credentials on the coordinator.

If a job waits on a `qualified host sharing limit`, the model has reached the number of neighboring jobs tested on that host. Leave placement open to other eligible hosts. Independent requests to the same model can still share its slots.
