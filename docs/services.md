# Model servers and sidecars

For agent prompts, use [shared chat](#shared-agent-chat) or
[run Codex on the shared model](#run-codex-on-the-shared-model).
The gateway runs the inference engine for all authorized projects.
Use its HTTPS origin for chat. The job queue has a separate address.

For a job that needs its own server, use a [native sidecar](#native-job-sidecars).
It lives and dies with the attempt. Supply weights through
`model_snapshots` ([files](files.md#inputs)).

## Plan one qualified engine per machine

A gateway engine launched through `engine_pool.py` sizes its own
[concurrency](#concurrent-turns). To compare fixed-width engines instead,
[qualify](../clients/python/README.md#measure-a-serving-candidate)
each proposed batch width with the same pinned target, draft and context.
These engines reserve the full window for every concurrent turn. Each width
needs independent cases through full occupancy, including simultaneous
full windows. Qualify shorter windows separately.

Preview measured engine choices from the operator's private store with a fresh
execution class for each device. Repeat `--plan` for additional classes.
Each file needs only the qualification plan's `inventory`, `devices` and
`hardware` fields.

```sh
python -m mycelium.qualification plan --store records --scope team \
  --plan probe.json --model chat --window 272000 --draft-method draft-dflash2
```

The preview selects the widest approved engine that fits on each lender
for the exact window and draft method (`none` for no draft). It compares
whole-engine peaks across tested widths, charging shared weights once.
An empty `engines` map means no measured width currently fits the filters.
The result includes the store generation, recipe IDs, devices and
measured limits. It reserves no resources and leaves the gateway running
its configured jobs. Recheck generation, placement and queue admission
before using a result.

## Placement

The gateway submits an interactive job when a model is needed. With
several backends that fit, it tries the one measured to load fastest first.
The queue chooses a worker, accounting for its reserves, current grants and higher
priorities. A load can ask lower-ranked work to checkpoint or reclaim a
batch that permits a restart. Production comes first. A pending load is shared across callers. The gateway reports
readiness when the engine connects and accepts requests.

## Shared agent chat

On fleets offering the shared agent gateway, the operator provides an HTTPS
origin, its trusted certificate and a caller bearer. Set the OpenAI base URL
to the origin plus `/v1` and the API key to the caller bearer. Every
authorized client uses the same model name and pool; Mycelium chooses
placement and sizing.

Send one request per independent prompt. For example, eight agents can
submit eight conversations at once. The gateway shares a pending load
and limits simultaneous generation to the engine's capacity. A single
`messages` array describes one conversation.

Send an authenticated `POST /v1/chat/completions` with a body like this:

```json
{
  "model": "qwen4-35b-a3b",
  "messages": [{"role": "user", "content": "What is 23 times 17?"}],
  "reasoning_effort": "high",
  "max_tokens": 1024
}
```

The interactive pool serves Qwen4-35B-A3B with DFlash 2. To require a
minimum window, include `context` in tokens. With a job-file gateway, a
window above the verified limit returns HTTP 422 with `error.max_context`.

- **Context:** each request has 256K usable context (262,144 tokens). Keep
  the rendered prompt, reasoning and output within 272,000 tokens total.
- **Time:** the gateway allows 1,800 seconds per request.
- **Reasoning:** set `reasoning_effort` to `none` to disable reasoning, or
  to `low`, `high` or `xhigh`.

### Image input

For a deployment that lists `"image"` in `input_modalities`, send each
image as an inline base64 data URL in a user message. A Chat Completions
message can include both text and image parts.

```json
{
  "role": "user",
  "content": [
    {"type": "text", "text": "Read the text in this image."},
    {"type": "image_url", "image_url": {"url": "data:image/png;base64,BASE64_DATA"}}
  ]
}
```

Codex uses `input_image` with a string `image_url` on the agent or picker
Responses endpoint. Run picker `--setup` again after adding a vision alias,
then refresh the provider's model list. Images count toward the request
limit and the engine's context. A text-only engine returns
`image_unsupported`. Send the image bytes in the request.

Audio would need a compatible model and audio projector, bounds on
duration and decoded samples, and audio translation and token accounting
along the Responses path.

### Readiness

An ordinary chat for an unloaded model requests an engine through the
interactive queue. HTTP 503 `not_ready` includes `Retry-After` in seconds.
Retry the complete turn with the same model and conversation. The gateway
shares an outstanding load across callers. Discovery and resident-only
requests never start an engine.

Authenticate `GET /v1/deployments?resident_only=1` and select the row whose
`model` matches the requested alias. Check `context` where advertised.
When `on_demand` is true, `context` is the configured maximum and
`resident_context` is the largest window ready now, or zero. Send a normal
turn to allow a load or expansion.
The row’s `state` is `not_loaded`, `loading`, `loaded` or `draining`.
`requests_serving` and `requests_waiting` describe active turns and
overflow at the engine. Clients that received a retry response still
own their turns. `GET /v1/models` includes unloaded aliases.

Every engine has the same idle window, two hours by default. Set it with
`--idle-seconds`. The window starts when the last ordinary chat turn
finishes. At expiry the gateway rechecks demand and starts releasing an
unused engine. The worker still needs time to unload it. An open turn
keeps the whole engine resident through prefill and the end of streaming.
A waiting job can get an idle engine's room sooner, but only once its last
turn is at least ten minutes old, or its measured reload time if longer: an
agent between turns is still using it. The next ordinary chat can reload it.

### Configure a caller once

An authorized coordinator can use one gateway for Codex and Python workflows.
Save the operator's HTTPS origin and trust certificate path in
`~/.config/myce/caller.json` outside your project.

```json
{"origin":"https://gateway.example","cert":"gateway-ca.pem"}
```

Relative certificate paths start in the directory containing `caller.json`.
Save the caller token in `~/.config/myce/caller.token`. Set both the JSON
and token files to mode `600`.
Use a caller token for the intended project and model scope. Keep the
queue credential and gateway signing key separate. These clients never
search the project for credentials.

```sh
python -m mycelium.agent --model qwen4-35b-a3b --context 262144
```

### Shared inference for a workflow

Open one scope per workflow and model alias. Keep it open across dispatches.
Each call carries its own conversation. The gateway can batch independent
turns on one compatible engine, including one already serving chat.
With the Python client's `serving` extra and [saved caller access](#configure-a-caller-once),
pass only the model and prompts.

```python
import asyncio
from mycelium.workflow import Workflow

async def run_workflow(model, prompts):
    async with Workflow.from_installed(model) as scope:
        async def ask(text):
            messages = [{"role": "user", "content": text}]
            async with scope.chat(messages) as reply:
                return await reply.json()

        return await asyncio.gather(*(ask(text) for text in prompts), return_exceptions=True)
```

The example returns one reply or exception per prompt, in input order.
Use `scope.chat(messages, context=262144)` to require a specific total
window for a turn. For streaming, pass `stream=True` and read `reply.content` through
`[DONE]` inside the request scope. Finish all turns before leaving the
workflow. The client uses a separate connection pool for lease renewal.
To supply access explicitly, use `Workflow.open(base_url, api_key, model)`
with the gateway's HTTPS origin plus `/v1` and caller key. For a private
certificate authority, add `ssl=ssl.create_default_context(cafile=path)`
after importing `ssl`. Keep certificate and hostname verification on.
Only a local development gateway can use HTTP on loopback.

Keep the coordinator's event loop free to renew the lease while a project
command runs between turns. With an installed Python `Client` and an
[already qualified command](../clients/python/README.md#run-a-portable-command), run
`result = await asyncio.to_thread(client.run_command, command, mode="verified", out="../accepted", **fixture)`
inside the scope. Pass only the result fields needed by the next turn.
Keep queue and model credentials on the coordinator.

Other clients can use the same base URL and key with `scope.headers`.
For example, pass `extra_headers=scope.headers` to an OpenAI chat request
and set `max_retries=0` on the client to prevent replay after an uncertain
delivery. If you manage your own aiohttp sessions, dedicate the first
session in `Workflow(control, base_url, api_key, model, turns=client)`
and its connector to lease control. Use `client` for raw chat requests.
Configure each client to trust the gateway's certificate.

With any HTTP client, authenticate each scope operation and send
`{"model":"chat"}` with the alias in its JSON body.

| Operation | Request |
| --- | --- |
| Open | `POST /v1/workflows` returns `id` and `expires_in` in seconds. |
| Join a dispatch | Send `X-Mycelium-Workflow: ID` on `POST /v1/chat/completions`. |
| Renew | `PUT /v1/workflows/ID` extends the lease. Renew around one third of `expires_in`. |
| Finish or cancel | `DELETE /v1/workflows/ID` returns 204 and is safe to repeat. |

The first scoped turn creates demand. Keep the same scope across
admission retries. If a stream breaks after output,
restart the turn with its full conversation. Closing a scope stops future
admission under its ID and lets accepted turns finish. Cancel a turn by
closing its request. After the last workflow demand and accepted turn finish,
the gateway drains a workflow-only engine, including an abandoned queued
load. Ordinary chat keeps its own idle deadline based on ordinary turns.
Workflow turns leave that deadline unchanged. Queue priorities still apply.
If the gateway restarts without a recorded end time for an admitted chat,
it starts one idle window at recovery. Recording that recovery prevents
later restarts from extending the window again.

A lost coordinator stops renewing and its lease expires automatically
120 seconds after its last renewal. Leases survive gateway restart through their
expiry. HTTP 409 `workflow_expired` means the ID is expired, closed, or for
a different alias. Open a fresh scope before retrying. Renewing a closed or
expired ID cannot resurrect it.

HTTP 409 `workflow_conflict` means another workflow holds capacity on
every eligible device for this turn. Close any finished scopes you own
and retry once a device is available. For two workflows sharing an engine,
request the largest required window and feature set up front.

### Find idle machines and blocked loads

Each model's row in `GET /v1/deployments` also reports:

- `unoffered_machines`: lent machines that served these exact weights
  before, but that no configured recipe can run on now. Each entry has the
  `last_recipe` that worked, when it `last_served` and whether the machine
  is `idle`. The gateway checks every ten minutes and logs each new one. Its
  own state file holds the record, so it outlasts the queue's history. Add
  the recipe back with `--extra-job`, or leave the machine out on purpose.
- `blocked`: while turns wait, why the queue has no room for another engine.

### Drain one engine

Read the authenticated `GET /status` or `GET /v1/deployments`. Each model’s
`engines` array lists its child `id`, `state`, `in_flight` request count
and `streams` (the streaming subset). Send `POST /v1/drain` with
`{"model":"chat","engine":"CHILD_ID"}`. Admission closes on that engine
before the gateway waits for every turn to finish. With no other ready
engine, new turns get HTTP 503 and `Retry-After`. The gateway requests
release and returns `state: drained` with both counters zero after queue
acknowledgement. The planner waits for physical handback before reusing
memory. A subsequent ordinary turn can request another load.

For voluntary reclaim, send `only_if_idle: true` on the drain. HTTP 409
`engine_not_idle` leaves an active engine serving. HTTP 409
`capacity_changing` means another load or drain needs to settle first.

You don't need to drain an engine to make room for a job. Submit the job
and let the queue decide. The gateway releases an idle engine when a waiting
job would start without it and would otherwise wait longer than the engine
takes to load again. Other engines keep serving. The job's reason names the
card it expects first, and an engine that would make room sooner.

### Resident-only turns

For a turn that must stay on the current allocation, read a fresh, nonempty
`resident_allocation` from that row and send it unchanged in the
`X-Mycelium-Resident-Only` header. The gateway pins the turn to one ready
relay. A change in pool membership or relay connections invalidates the pin.

### Errors

- HTTP 400: the template rejects `reasoning_effort` `medium`.
- HTTP 404 `unknown_model` means the requested chat model is unavailable.
- HTTP 409 `resident_unavailable`: the allocation changed or has no ready
  relay. Repeat the readiness check before trying again, and keep the header
  on resident-only retries.
- HTTP 503: no ready engine could complete the turn. Back off and check
  readiness again. Production can temporarily reduce ready capacity.

### Pick a fleet model in T3 Code

Install the Python client with the `agent` extra and configure
[caller access](#configure-a-caller-once). Choose an unused loopback
port and a new dedicated Codex home outside projects. Set `PICKER_HOME`
and `PORT` accordingly. Run the first command once and supervise the
second with your service manager.

```sh
python -m mycelium.picker --home "$PICKER_HOME" --port "$PORT" --setup
python -m mycelium.picker --home "$PICKER_HOME" --port "$PORT"
```

Alternatively supply `--origin`, `--cert` and `--key` together to both
commands, as for [one session](#run-codex-on-the-shared-model).
Only the service needs the gateway credentials. Codex uses a separate
private loopback token. Protect the dedicated home like your Codex home.

Merge the printed `mycelium` entry into T3 Code's `providerInstances`.
Keep the other entries and defaults. Choose Mycelium in a new thread
and select an alias. Agents can use `--provider mycelium --model ALIAS`
with `t3 thread start`, or run
`CODEX_HOME="$PICKER_HOME" codex --no-daemon -m ALIAS`.
To undo, remove only that entry and stop the picker.

`--setup` snapshots the gateway's streaming tool profiles for Codex's
`model/list`. Repeat it after a catalog change and refresh the provider.
Authenticated `GET /v1/models` reads the current list without loading.
Deployments supply one context and use engine defaults for
reasoning. The picker checks the selected alias on every turn.

During loading Codex shows a waiting message. Every five seconds, the
gateway's default retry interval, `response.in_progress` keeps the
stream active. SSE comments alone do not reset Codex's five-minute
idle timer. The provider also sets that timer to the existing 30-minute
admission budget. Progress never extends the gateway's deadlines.

The picker requests a load with a separate one-token probe and checks
readiness before sending user input. Discovery can
recover from a gateway restart. Losing a dispatched stream ends the
turn with an error. Both Codex retry counts are zero. Check any tool
effects before starting another turn.

### Run Codex on the shared model

On macOS or Linux, install Codex CLI (tested with 0.179.0) and the Python client with
`python -m pip install './clients/python[agent]'` from this checkout.
From an authorized project's root, start `python -m mycelium.agent` with
[saved caller access](#configure-a-caller-once), or supply all three
connection flags together for this session.

```sh
python -m mycelium.agent --origin "$HTTPS_ORIGIN" \
  --cert "$GATEWAY_CERT_FILE" --key "$CALLER_KEY_FILE"
```

Use the operator's certificate and private caller key file outside the
project. The launcher keeps the bearer in the HTTPS client. A temporary
loopback provider translates Codex Responses requests to Chat Completions.
The default is `qwen4-35b-a3b` at 262144 tokens. Use `--model NAME` for
another approved alias. On startup the launcher reads the gateway's
published limits without loading a model. Each deployment supplies a single window.
Set `--context TOKENS` to request a specific size. Codex keeps that
session window across turns. The gateway can load the engine on demand.
The adapter waits through cold starts and busy periods when the gateway
returns 503 with `X-Mycelium-Admission: waiting`, confirming the turn has
yet to reach a replica. Other 503 responses go back to the caller.
On other gateways it pins a ready allocation. On 409 refresh the
allocation or open a new batch if the workflow expired.

Set `model_reasoning_effort = "xhigh"` in Codex's `config.toml`, append
`-c model_reasoning_effort=xhigh` to the launcher for one session, or
change effort in Codex during the session. The launcher accepts only that
setting through `-c`. For paired runs use the same batch command with
`-c model_reasoning_effort=high` and `-c model_reasoning_effort=xhigh`.

The adapter passes the requested effort through for other aliases.
For the default model it forwards `none`, `low`, `high`
and `xhigh` directly. If Codex omits effort, the template defaults to
`high`. The adapter reports substitutions on stderr. It maps `medium`
to `high` because the template rejects medium and defaults to high,
breaking the tie between low and high. It maps `minimal` to `low` to keep
thinking enabled, and `max` and `ultra` to the ceiling, `xhigh`.
Other values fail before the gateway call.

Qwen4's template puts the selected effort in a system instruction.
With llama.cpp b13171, switching from high to xhigh changes that
instruction. Reasoning has no token budget at any effort: the gateway
drops `reasoning_budget_tokens` and `thinking_budget_tokens`, and a turn
ends at the model's stop, the caller's own `max_tokens` or the context
window. Actual reasoning length and quality can vary.

- Codex resolves project trust, sandboxing, networking and approvals from
  your settings and the project, just as in a native session. Check that
  native Codex can edit the checkout before assigning a batch edit.
  The launcher copies your settings, instructions and command rules into
  a temporary Codex home and links your local skills. It discards that
  home on exit.
- Use `--mcp NAME` for each authorized, enabled server from your Codex
  configuration. Review that server's access before attaching it.
  Codex supplies live tool descriptions, searches deferred tools and
  enforces the server's tool approval settings. Ask for the result you
  want and check which tools Codex actually called.
- To capture Codex events in a disposable checkout, append
  `--batch 'Fix the failing test and inspect the diff.'`. Codex exec
  declines requests that need a person. On an on-demand gateway one
  workflow covers the batch, including native Codex subagents using this
  provider. Each agent sends its own conversation. The launcher renews
  the workflow until Codex exits, then closes it. Interactive sessions
  use the chat idle window. Keep transcripts private.
- The engine counts the rendered prompt and tools against the context window.
  Reasoning and visible output share the remaining space. The adapter sends
  `max_tokens` only when Codex sets `max_output_tokens`; a deployment
  never caps output.
  A chat `length` finish surfaces as `max_output_tokens`. Ask for a smaller step.
  For a timeout, lost connection or stream ending before `[DONE]`, check
  the worktree and any completed actions before continuing. In an open
  session, send one follow-up. Batch runs are ephemeral. Start one fresh
  batch in the same checkout with the remaining task and checks. The
  launcher checks readiness again and discards unfinished tool calls.
- The pool takes text. This standalone session can use attached MCP
  services for retrieval. Hosted web search, image input, app-injected
  tools, plugin skills and delegation need separate host or model support.

## Chat gateway

Run one project process per served model on a machine reachable by clients
and workers. Install `'./clients/python[serving]'` and configure the
[Python client's queue access](../clients/python/README.md#installed-queue-authority).
Give the gateway a TLS certificate for its HTTPS origin, a separate private
key and a file containing a random bearer token for callers. Anyone with
that token can chat, register models where enabled and drain engines.
[Upgrade registered agents first](operations.md#upgrade-shared-chat) and
provide their private interpreter inventory at startup.

```sh
python -m mycelium.serving --job service.json --model chat \
  --origin "$HTTPS_ORIGIN" --cert public-chain.pem --key private.pem \
  --token-file caller.key --agent-clients agent-clients.json --startup-timeout 1200
```

Use a JSON job with an `engine` sidecar. Set the alias to match `--model`.
Use the tested launch command for the requested context.
For example, replace the project, snapshot, platforms and memory numbers
below with the ones you measured.

```json
{
  "project": "PROJECT", "name": "chat",
  "needs": {"platform": ["cuda", "xpu"], "memory_gb": 16, "host_memory_gb": 4},
  "environment": {"lock_file": "requirements.txt", "python": "3.12"},
  "model_snapshots": {"llm": {"repo": "OWNER/NAME", "revision": "FULL_COMMIT"}},
  "inputs": {"engine.py": "engine.py"},
  "run": {
    "sidecars": [{
      "name": "engine", "port": 0, "command": ["python", "engine.py"],
      "readiness": {"path": "/health", "timeout": "15m"}
    }]
  }
}
```

Supply your own engine launcher. Bind only to loopback on
`MYCE_SIDECAR_PORT`, load `MYCE_MODEL_LLM` and serve
`POST /v1/chat/completions` with continuous batching. Use `relay.key` for
engine bearer authentication and disable prompt logging. Keep the health
check accessible to the worker. Include `aiohttp>=3.11,<4` in the worker's
frozen Python environment alongside the inference dependencies. Input paths
and the lock are relative to the JSON file. The gateway appends its relay
script and origin to `run.command` (default `["python3"]`). It supplies
`relay.py`, the public certificate chain and a separate random relay key as
job inputs. Each ready attempt opens an outbound TLS connection to the
gateway. It trusts the first certificate in the chain, verifies its hostname
and dates, and reconnects on the same attempt after a lost connection.
Supply the leaf first, followed by any intermediates. The caller token, TLS
private key and queue credential stay on the gateway.

### Concurrent turns

Let Mycelium size a llama.cpp engine's concurrency. The gateway also
supplies `engine_pool.py` and gives the engine sidecar the job's
`needs.memory_gb` as `ENGINE_MEMORY_GB`. Launch the server through it,
naming the per-request window, and leave `--parallel`, `--ctx-size`,
`--fit` and the unified-KV flags out of the server's own arguments:

```json
"command": ["python3", "engine_pool.py", "--window", "272000", "--",
            "engine/llama-server", "-m", "MODEL.gguf", "--flash-attn", "on"]
```

All turns share one unified KV pool, sized from llama.cpp's own memory
projection (plus any draft model) to fill the grant. The pool always holds
one full window, so a single request can use the whole context. The
remaining room holds typical agent turns of about 32K tokens, which sets
the number of turns that decode together. The relay counts each turn's
prompt with the engine's template and tokenizer. A turn holds its prompt
plus its own `max_tokens`, or the whole window when it sets none, so the
pool never fills and no turn is stopped for its length. Turns are admitted
in arrival order while they fit and the rest queue; a waiting turn is never
passed by later ones. Open-ended turns therefore decode together only when
the pool holds a window for each. Raise `needs.memory_gb` to hold more.

Memory alone can choose too many: on some backends, decoding turns together
is slower than taking them in order. Put a measured starting value before the
`--`, as in `engine_pool.py --window 272000 --parallel 1 -- ...`, or let
[tuning](#self-tuning) find it.

### Self-tuning

Start the gateway with `--tune` to let it look for faster engine settings
whenever a device has nothing better to do. It tunes models used on at least
three of the last seven days, separately for every lent machine and device
type that can hold them. It changes `parallel`, `ubatch`, `batch` and draft depth,
never the weights, their precision or the window. The engine must start
through `engine_pool.py`. A wrapper script may do that in its last line.

Each trial is a `tune-` job with `--priority low`, preemptible and pinned to
one device. The queue starts it only when no other job wants the room, and
stops it at once when one does, `low` jobs included. A stopped trial starts
over later and leaves no result. One trial waits per device type at a time.
Cancel a trial to give up on it until the next day.

A trial runs the current settings, the candidate twice, then the current
settings again, on the same generated turns, sized like recent requests.
Concurrency trials time 1, 2, 4 and 8 turns at once. Other trials use the
widths the engine serves. Every turn must copy records spread through its
prompt exactly. The candidate wins if both its runs beat both of the others,
no width got slower by more than the trial's own noise, and every answer was
correct. A winner must win a second trial before it is applied, and takes
effect the next time an engine loads. A candidate that lost on time must also do so
twice before it is dropped. The search ends when no single step
from the current settings is left to try.

Results belong to the exact weights, engine files and command, environment,
machine inventory and device driver. When any of these change, the engine
returns to its command's own settings and the search starts again. A change
in typical request size keeps the settings and starts a new search from them.
Reports are kept in the qualification store beside the gateway's state file,
in `STATE_FILE.tuning`. Only daily request counts and sizes are recorded.

`GET /v1/tuning` lists each device's settings, previous settings and trials.
Undo the latest change with one request. It won't be chosen again:

```sh
curl --cacert public-chain.pem -H "Authorization: Bearer $TOKEN" \
  -d '{"model": "chat"}' "$HTTPS_ORIGIN/v1/tuning/undo"
```

Add `"machine"` to undo it on one machine. Restart without `--tune` to stop
tuning and serve the command's own settings.

Keep the gateway's recovery file private. It contains the relay key and
submission records. On the first launch with a job file the default is
`~/.local/state/mycelium/serving/<SHA-256 of the absolute job file path>.json`.
The origin retains that path on later launches. To select a different
location for a new origin, use `--state-file PATH`. Run one gateway per
file on Linux or macOS.
On the first upgrade from a permanent pool, finish existing turns before
restarting. The gateway withdraws those older jobs and keeps their count
as a ceiling. The next request loads an engine with drain support.
After a crash, restart with the same file. The gateway retries interrupted
cancellations before serving and adopts matching sets, including queued
copies. To change a recipe, restart with the revised job and the same
state file. Keep the alias, weights and origin consistent.
The gateway waits for workflows bound to the old engines to close or
expire before starting replacements. Overlapping workflows can keep
the replacement waiting as long as the old engines keep serving them.
See `replacement: "waiting"` in `GET /v1/deployments`. Both sets need room
once replacements start. When every new relay connects, the gateway records the new set,
switches traffic and releases the old engines.
If submission fails or the new set misses `--startup-timeout`, the old
set keeps serving. Restart with the same state file to retry or restore
the previous configuration.

Use the origin plus `/v1` as the OpenAI base URL and the caller token as
the API key. `GET /v1/models` lists the alias. The first chat request starts
one copy. The gateway adds a second when turns have waited, with every ready
engine full, for as long as loading one takes. A burst that clears sooner
loads nothing. Each further engine needs another wait that long. An added
engine ranks below all other work and stops none of it. It must fit beside
current work and every waiting job that could start on that machine without a
person acting first, with room left on each card such a job could use. Jobs
waiting for another job, a fan-out limit or a launch retry count too. The queue builds the engine's Python
environment first if the machine lacks it. The gateway withdraws the engine if the burst ends before it
starts. It counts as idle like any other engine. Set `--idle-seconds` once on the gateway to change the idle window
for every alias. Clients share the loaded engine automatically.

The planner applies normal priority rules. For a ranked reclaim, the relay
stops accepting new turns and finishes admitted requests before handing
back the engine. The queue retires that child. Only new demand reloads it.
If a connection fails after visible output, retry the whole turn.

## Deploy from a Hugging Face link

Enable `--deploy-context 272000` on the gateway to accept additional aliases
at the same origin. Set this to the configured engine's verified native
context per request. Its job supplies the project, supported `targets`, Python
3.12 environment with aiohttp, and pinned `model_snapshots.chat` selection.
Repeat `--extra-job FILE` for additional qualified backends
for the same project, alias, weights and context. List every backend you have
tested and leave it listed. The gateway gives the queue the whole list and
submits the one the queue names: the soonest to serve, counting the wait for
room and the measured load. While a load is waiting, refused at launch or on a
machine that stopped answering, later requests ask again. A machine that refused
to launch a recipe is offered it again after a minute, then twice as long after
each refusal in a row, up to 32 minutes. If the queue names a
sooner place, the gateway submits that and then drops the stuck load. It leaves
out a backend whose load failed for as long as a load takes, doubling with
each failure in a row, unless no other is left. Give the gateway exclusive
use of the state file, its `.extra` journal and the adjacent `.models` directory.
Keep the same primary job, origin, certificate and state file when
enabling deployment on an existing service.

Use the same HTTPS origin and caller bearer as chat. Send
`PUT /v1/deployments` with a JSON body like this, substituting a real
repository and full 40-character commit.

```json
{
  "model": "chat-large",
  "repo": "https://huggingface.co/ggml-org/MODEL-GGUF",
  "revision": "FULL_COMMIT",
  "quantization": "Q4_K_M",
  "context": 272000
}
```

Registration verifies the model with a short decode and measures memory
use at increasing batch widths. It stops at the last verified width when
the next projection exceeds available memory. Retries reuse completed
measurements. Send the returned alias to `POST /v1/chat/completions` to
load it. Check `GET /v1/deployments` for readiness.

Use public GGUF repositories from Qwen, ggml-org or HuggingFaceTB. Omit
`quantization` when the revision offers one eligible selection. The gateway
accepts top-level single files and complete numbered shards with LFS digests.
When the revision ships a top-level GGUF projector (`mmproj*.gguf`), the
gateway stages it alongside the weights, budgets its memory and calibrates
image prefill when the engine reports vision support. Use a new alias to
enable vision for a revision previously deployed as text-only.

The assigned worker stages the selected files in its verified snapshot
cache and checks the digest of its fixed llama.cpp build for Metal on
Apple silicon, Linux CUDA on arm64 or Linux SYCL on amd64. Include a target
only where the worker has the required driver, libraries and disk budget.
HTTP errors include `error.code`, `error.message` and `error.available`.
Inspect `error.quantizations` for ambiguous selections or `error.max_context`
when the request exceeds native context.

## Native job sidecars

A job can start helper processes that live and die with its attempt:

```yaml
run:
  command: [python, job.py]
  env:
    HELPER_URL: '{sidecars.helper.url}'
  sidecars:
    - name: helper
      command: [python, -m, http.server, '{port}', --bind, 127.0.0.1]
      port: 0
      readiness: {path: /, timeout: 10s}
      memory_gb: 1
```

`port: 0` picks a free loopback port. Helpers start in order and must be ready
before main starts; a helper that exits early fails the attempt. Every member
gets `MYCE_SIDECAR_NAME_PORT` and `MYCE_SIDECAR_NAME_URL` (the name uppercased,
dots and hyphens as underscores), and `{sidecars.NAME.url}` expands in argv
and env. Helpers run in the job's environment; in an entry variant, a helper
may name another of the variant's `environments`. On stop, main gets TERM
first, then the helpers, each with a bounded grace before KILL. Variants use
the same schema as `execution.main` and `execution.sidecars`.

Helpers share main's working directory and
[attempt folders](jobs.md#what-a-job-sees). Put server caches in
`MYCE_SCRATCH_DIR`. To keep a helper's log from a failed attempt, write it to a
file in `work/` and list it in
[`advanced.keep_on_failure`](files.md#keep-files-from-a-failed-attempt).

## A model server in a native job instead of a container image

Mycelium doesn't run container images. Run the
same stack natively:

- **Software:** a pinned `requirements.txt` or `uv.lock` for the target
  platform (for example `uv pip compile --python-platform
  aarch64-manylinux_2_28 --python-version 3.12`).
- **Weights:** `model_snapshots` at an exact commit, read through
  `MYCE_MODEL_<NAME>`; never pre-download ([files](files.md#inputs)).
- **Server:** the server as a sidecar the main command calls.
- **Isolation:** use the default for plain commands. vLLM uses Unix sockets,
  which stricter sandbox policies can deny.

```yaml
entries:
  serve:
    source: {directory: src}
    run:
      command: [python, client.py]          # calls $MYCE_SIDECAR_VLLM_URL/v1/...
      sidecars:
        - name: vllm
          command: [sh, -c, 'exec vllm serve "$MYCE_MODEL_LLM" --host 127.0.0.1 --port "$MYCE_SIDECAR_PORT" --served-model-name llm --max-model-len 8192 --gpu-memory-utilization 0.3 --no-enable-log-requests']
          port: 0
          readiness: {path: /health, timeout: 20m}
          env: {HF_HUB_OFFLINE: '1', VLLM_NO_USAGE_STATS: '1', MAX_JOBS: '4'}  # MAX_JOBS = cpu_cores
          memory_gb: 10
    environment: {lock_file: env/requirements.txt, python: '3.12'}
    model_snapshots:
      llm: {repo: OWNER/NAME, revision: FULL_COMMIT}
    needs: {platform: cuda, cpu_cores: 4, memory_gb: MEASURED_GPU_GIB, host_memory_gb: MEASURED_HOST_GIB}
```

- `--gpu-memory-utilization` is a fraction of total device memory, which on a
  unified-memory host is the shared RAM pool; keep it within the declared
  memory.
- The first run on a host JIT-compiles kernels (about 1,000 s for FlashInfer
  once); allow for it in the readiness timeout. Kernels cache under the worker
  user's home afterwards.
- Set `MAX_JOBS` to `cpu_cores` so that compile stays within the job's memory.
- An FP8 KV cache needs a CUDA compiler for JIT (`CUDA_HOME`), or pass
  `--kv-cache-dtype bfloat16`.
