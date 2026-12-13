# Model servers and sidecars

A job runs its helper processes, model servers included, as **native
sidecars** that live and die with its attempt. Model weights come in through
`model_snapshots` ([files](files.md#inputs)).

The queue-hosted model catalog, its `/v1` and `/models/NAME` endpoints, the
`myce model` commands and `needs.model` were removed (MY-69). Input that still
names one receives the generic unknown-route, field or command error. Run the
server as a sidecar instead, as below.

## Plan one qualified engine per machine

To share weights across simultaneous requests, [qualify](../clients/python/README.md#measure-a-serving-candidate)
each proposed `slots` count with the same pinned target, draft and per-slot
`window`. Set `kv-unified` and `cont-batching` to true and
`kv-unified-per-slot` to the window in the candidate's `flags`. The runner
sets total context to `slots × window`. Use a single-engine policy
(`replicas: 1`, `compute: false`) on an otherwise idle worker. Each width
needs independent cases through full occupancy, including simultaneous
full windows. Qualify shorter windows separately.

Preview available slots from the operator's private store with a fresh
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
The result includes the store generation, recipe IDs, devices, slots and
measured limits. It reserves no resources and leaves the gateway running
its configured jobs. Recheck generation, placement and queue admission
before using a result.

## Immediate replica admission

A service controller with queue access submits a regular job spec to
`POST /api/jobs/replicas`. Use a unique submission key, `class: interactive`,
`preemptible: true` and one `fan_out.pieces` key per identical copy. All
copies start from the same command and inputs, without an upstream dependency.

The queue either admits every piece together or returns HTTP 409 with
`code: replica_capacity`, an integer `available` and the placement reason
in `error`. A refusal creates no work, orders no stops and leaves the key
free. Availability includes room the planner can reclaim from lower-tier
resumable attempts. Admission orders those attempts to save. A piece using
that room waits for release and fresh measurements before it starts.

After a lost reply, repeat the identical request with its key. The controller
must check readiness and cancel the parent if startup fails. After admission
each piece can yield and restart independently.

## Queued replica admission

Use `POST /api/jobs/replicas/queue` with the same spec to keep the request
in the queue until capacity opens. In Python use
`client.submit(job, replicas=N, queue_replicas=True)`. The reply includes
the parent and all N children. Copies start independently as they fit.
Production comes first, followed by interactive requests in normal rank
order, then lower tiers. A replica may displace resumable work and waits
for non-saving attempts to finish. Each mode needs its own submission key.
Cancel the parent to withdraw the whole request.

When a replica needs room from work already running, the queue protects
the remaining capacity only if a started attempt is forecast to free enough
room within 15 minutes. A missing, more distant or expired forecast lets
lower-ranked jobs use the spare capacity. The queue checks rank again at
each opening. A checkpoint or stop already ordered protects the opening
through its release deadline. While preparing a required image, each copy
can hold a distinct opening on its selected worker.

## Shared agent chat

On fleets offering the shared agent gateway, the operator provides an HTTPS
origin, its trusted certificate and a caller bearer. Set the OpenAI base URL
to the origin plus `/v1` and the API key to the caller bearer. Every
authorized client uses the same model name and pool; the operator handles
deployment and sizing.

Send an authenticated `POST /v1/chat/completions` with a body like this:

```json
{
  "model": "qwen4-35b-a3b",
  "messages": [{"role": "user", "content": "What is 23 times 17?"}],
  "reasoning_effort": "high",
  "max_tokens": 1024
}
```

The interactive pool serves Qwen4-35B-A3B with DFlash 2.

- **Context:** each request has 256K usable context (262,144 tokens). Keep
  the rendered prompt, reasoning and output within 272,000 tokens total.
- **Time:** allow 1,800 seconds for a long request.
- **Reasoning:** set `reasoning_effort` to `none` to disable reasoning, or
  to `low`, `high` or `xhigh`.

### Readiness

An ordinary chat for a released model requests one engine through the
interactive queue. HTTP 503 `not_ready` includes `Retry-After` in seconds.
Retry the complete turn with the same model and conversation. The gateway
shares an outstanding load across callers. Discovery and resident-only
requests never start an engine.

Authenticate `GET /v1/deployments?resident_only=1` and select the row whose
`model` matches the requested alias. Check `context` where advertised.
The row’s `state` is `released`, `loading`, `resident` or `draining`.
`replicas` and `slots` count ready capacity including busy slots.
`loading` and `draining` count other engines. `requested_replicas` includes
waiting copies. `replica_limit` is the ceiling. `GET /v1/models` includes
released aliases.

Every engine has the same idle window, two hours by default. A request
on any slot resets it. An open turn keeps the whole engine resident through
prefill and the end of streaming. Higher-ranked work can reclaim an idle
engine sooner. The next ordinary chat can reload it.

### Drain one engine

Read the authenticated `GET /status` or `GET /v1/deployments`. Each model’s
`engines` array lists its child `id`, `state`, `in_flight` request count
and `streams` (the streaming subset). Send `POST /v1/drain` with
`{"model":"chat","engine":"CHILD_ID"}`. Admission closes on that engine
before the gateway waits for every slot to finish. With no other ready
engine, new turns get HTTP 503 and `Retry-After`. The gateway requests
release and returns `state: drained` with both counters zero after queue
acknowledgement. The planner waits for physical handback before reusing
memory. A subsequent ordinary turn can request another load.

For voluntary reclaim, send `only_if_idle: true` on the drain. HTTP 409
`engine_not_idle` leaves an active engine serving. To protect a scheduler
turn, include its unique `hold_id` and `hold_until` (Unix time in seconds).
The gateway journals the hold with the drain. HTTP 409 `capacity_changing`
means another load or drain needs to settle first. While `reload_held` is
true, other resident engines can serve, and growth gets HTTP 503. After
handoff, send `POST /v1/resume` with `model` and that `hold_id`. The hold
also expires at the supplied deadline. Neither event starts an engine.

### Resident-only turns

For a turn that must stay on the current allocation, read a fresh, nonempty
`resident_allocation` from that row and send it unchanged in the
`X-Mycelium-Resident-Only` header. The gateway pins the turn to one ready
relay. A change in pool membership or relay connections invalidates the pin.

### Errors

- HTTP 400: the template rejects `reasoning_effort` `medium`.
- HTTP 404 `unknown_model`: the requested chat model is unknown.
- HTTP 409 `resident_unavailable`: the allocation changed or has no ready
  relay. Repeat the readiness check before trying again, and keep the header
  on resident-only retries.
- HTTP 503: no ready replica could complete the turn. Back off and check
  readiness again. Production can temporarily reduce ready capacity.

### Run Codex on the shared model

On macOS or Linux, install Codex CLI (tested with 0.177.1) and the Python client with
`python -m pip install './clients/python[agent]'` from this checkout.
From an authorized project's root, start an interactive session:

```sh
python -m mycelium.agent --origin "$HTTPS_ORIGIN" \
  --cert "$GATEWAY_CERT_FILE" --key "$CALLER_KEY_FILE"
```

Use the operator's certificate and private caller key file outside the
project. The launcher keeps the bearer in the HTTPS client. A temporary
loopback provider translates Codex Responses requests to Chat Completions,
checks readiness and pins ready allocations. A cold turn requests a load.
The adapter accepts only `qwen4-35b-a3b`. On 409 retry the turn for a fresh allocation. On 503 back
off before retrying.

Set `model_reasoning_effort = "xhigh"` in Codex's `config.toml`, append
`-c model_reasoning_effort=xhigh` to the launcher for one session, or
change effort in Codex during the session. The launcher accepts only that
setting through `-c`. For paired runs use the same batch command with
`-c model_reasoning_effort=high` and `-c model_reasoning_effort=xhigh`.

The adapter reads each turn's effort. It forwards `none`, `low`, `high`
and `xhigh` directly. If Codex omits effort, the template defaults to
`high`. The adapter reports substitutions on stderr. It maps `medium`
to `high` because the template rejects medium and defaults to high,
breaking the tie between low and high. It maps `minimal` to `low` to keep
thinking enabled, and `max` and `ultra` to the ceiling, `xhigh`.
Other values fail before the gateway call.

Qwen4's template puts the selected effort in a system instruction.
With llama.cpp b13171, switching from high to xhigh changes that
instruction while keeping the same reasoning token budget. Actual
reasoning length and quality can vary.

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
  declines requests that need a person. Keep transcripts private.
- The engine counts the rendered prompt and tools against the context window.
  Reasoning and visible output share the remaining space. The adapter sends
  the smaller of Codex's and the deployment's `max_output_tokens` limits
  when both are present, the sole limit when one is present, and omits
  `max_tokens` when neither is present.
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
that token can chat, allocate capacity and release it.

```sh
python -m mycelium.serving --job service.json --model chat --slots 10 \
  --origin "$HTTPS_ORIGIN" --cert public-chain.pem --key private.pem \
  --token-file caller.key --startup-timeout 1200
```

Use a JSON job with an `engine` sidecar. Set the alias to match `--model`
and `--slots` to the engine's tested parallel capacity at your target context.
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

Keep the gateway's recovery file private. It contains the relay key and
submission records. By default it lives under `~/.local/state/mycelium/serving`
and is keyed by the absolute job file path. Use `--state-file PATH` for a
stable location across releases. Run one gateway per file on Linux or macOS.
On the first upgrade from a permanent pool, finish existing turns before
restarting. The gateway withdraws those older jobs and keeps their count
as a ceiling. The next request loads an engine with drain support.
After a crash, restart with the same file. The gateway retries interrupted
cancellations before serving and adopts matching sets, including queued
copies. For a change of engine size, first send a queued request for the
desired replica count. Restart with the revised job and slot count using
the same state file. Keep the alias, weights and origin consistent.
The old engines reconnect and serve while the replacements start. Both
sets need room at once. The gateway switches traffic only after every
new relay connects, records the new set, then releases the old engines.
If submission fails or the new set misses `--startup-timeout`, the old
set keeps serving. A positive resize request then reports HTTP 409 with
the ready count. Restart with the same state file to retry or restore
the previous configuration.

Use the origin plus `/v1` as the OpenAI base URL and the caller token as
the API key. `GET /v1/models` lists the alias. The first chat request starts
one copy. Set `--idle-seconds` once on the gateway to change the idle window
for every alias. Use authenticated `PUT /v1/replicas` to manage capacity.

- `{"model":"chat","replicas":4,"queue":true}` sets a ceiling of four.
  HTTP 200 reports current capacity. Requests share one pending start and
  can grow the pool when all ready slots are busy. A smaller ceiling
  withdraws surplus copies, starting with waiting ones.
- Without `queue: true`, a positive count requests immediate allocation
  once and sets the ceiling on success. `agents` specifies concurrent
  slots rounded up to whole engines. HTTP 409 reports `error.available`
  and `error.message`. Startup timeout cancels growth and returns HTTP 503.
- `{"model":"chat","replicas":0}` withdraws all demand. The configured
  alias can start one engine on its next ordinary chat.

The planner applies normal priority rules. For a ranked reclaim, the relay
stops accepting new turns and finishes admitted requests before handing
back the engine. The queue retires that child. Only new demand reloads it.
If a connection fails after visible output, retry the whole turn.

## Deploy from a Hugging Face link

Enable `--deploy-context 272000` on the gateway to accept additional aliases
at the same origin. Set this to the configured engine's verified native
context per slot. Its job supplies the project, supported `targets`, Python
3.12 environment with aiohttp, and pinned `model_snapshots.chat` selection.
An optional `--extra-job FILE --extra-slots N` adds a second measured backend
for the same project, alias, weights and context. Give the gateway exclusive
use of the state file, its `.extra` journal and the adjacent `.models` directory.
Keep the same primary job, slots, origin, certificate and state file when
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
  "context": 272000,
  "slots": 10
}
```

Choose `replicas` for an exact copy count or `slots` for a minimum concurrent
capacity. A new replica-count deployment starts with one slot per copy.
For slot requests the worker uses llama.cpp to size a first batch. It loads
one slot, verifies a decode and records the peak. Each additional slot
requires room for the projection from that measured peak plus the worker
reserve. Retries reuse completed measurements. The gateway admits additional
copies one at a time, checks live memory before each grant and publishes
them together. A matching configured alias reuses
its measured profiles. The response reports `model`, `revision`, `context`,
ready `replicas`, `slots` and `requested_replicas`. Use the alias in
`POST /v1/chat/completions`. Read `GET /v1/deployments` for live capacity,
and `PUT /v1/replicas` with the alias and new count to grow. Zero replicas
unloads a model and removes an on-demand alias. The configured alias
retains its cold-start behavior. After initial measurement, use
`queue: true` on `PUT /v1/replicas` to set a ceiling or shrink a pool.
On a two-backend service, existing copies on both backends count toward
the request. Queued growth uses the primary job's targets.

Use public GGUF repositories from Qwen, ggml-org or HuggingFaceTB. Omit
`quantization` when the revision offers one eligible selection. The gateway
accepts top-level single files and complete numbered shards with LFS digests.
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

## A model server in a native job instead of a container image

Mycelium doesn't run container images ([MY-49](DECISIONS.md#my-49)). Run the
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
