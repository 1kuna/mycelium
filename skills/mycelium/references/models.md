# Ask a shared local model

Detail for [the guide](../SKILL.md). Requests from many agents share one loaded model.

With the [picker service](https://github.com/1kuna/mycelium/blob/main/docs/services.md#pick-a-fleet-model-in-t3-code)
configured, choose Mycelium and an alias in a new T3 Code thread, or pass
`--provider mycelium --model ALIAS` to `t3 thread start`. A cold model
loads on demand. Leave the turn open while it waits. An interrupted
stream fails without replay. Check tool effects before resubmitting.

With [caller access](https://github.com/1kuna/mycelium/blob/main/docs/services.md#configure-a-caller-once) configured, run `python -m mycelium.agent` for the default model and 262144 tokens. Use `--model NAME` for another alias and its configured context window. Add `--context TOKENS` for a specific size. In Python use `async with Workflow.from_installed(model) as scope`. Keep `~/.config/myce/caller.json` and `caller.token` outside the project and job inputs.

On fleets with the [agent gateway](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-agent-chat), use the gateway HTTPS origin plus `/v1` as your OpenAI base URL and the caller bearer as your API key. Discover aliases with `GET /v1/models`. Send independent prompts as separate `POST /v1/chat/completions` requests. They can arrive together and share a model load. Retry HTTP 503 `not_ready` after `Retry-After` seconds.

`python -m mycelium.agent --batch 'TASK'` keeps Codex and its local subagents in one workflow until exit. The `--idle-seconds` window starts after the last interactive chat turn. Workflow turns leave that deadline unchanged.

In Python, import `Workflow` from `mycelium.workflow`. Use `async with Workflow.from_installed(model) as scope` across dispatches and `async with scope.chat(messages) as reply` per conversation. For explicit access use `Workflow.open(base_url, api_key, model)` with the verified HTTPS origin plus `/v1`. The client renews the lease. Close the scope after the last turn. [Workflow example](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-inference-for-a-workflow)

For long prompts, set `context` to the total window including tools and replies. A 422 `context_capacity` gives the verified maximum in `max_context`. During a drain, keep the scope and model name. Unpinned turns can use another ready engine for the alias.

If the alias lists `"image"` in `input_modalities` in `GET /v1/deployments`, attach pictures in Codex or send inline base64 `image_url` parts in Chat Completions. Rerun picker `--setup` and refresh the provider after adding a vision model. [Image input](https://github.com/1kuna/mycelium/blob/main/docs/services.md#image-input)

While a scope is open, use `await asyncio.to_thread(client.run_command, command, **options)` for blocking project work so lease renewal continues. Keep gateway and queue credentials on the coordinator.
