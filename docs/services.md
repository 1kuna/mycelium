# Model calls, servers and sidecars

- **Catalog models:** the queue loads a configured model on demand when you
  call it, shares it between callers and unloads it when idle. Use
  [OpenAI-compatible calls](#calling-openai-models) or any
  [HTTP server](#calling-general-model-servers).
- **Native sidecars:** helper processes that belong to one job attempt, such
  as a server only that job calls. See [sidecars](#native-job-sidecars).

`advanced.resident` and `myce resident` were retired (`job_resident_retired`):
call `/v1` or declare a sidecar.

## Calling OpenAI models

Try it without a GPU:

```sh
go build -o myce ./cmd/myce
./myce dev --workers 1 --model-idle 5s
curl http://127.0.0.1:7331/v1/chat/completions \
  -H "Authorization: Bearer dev-token" -H "Content-Type: application/json" \
  -H "X-Myce-Project: demo" -H "X-Myce-Priority: production" \
  -d '{"model":"dev-model","messages":[{"role":"user","content":"Hello"}]}'
```

`dev-model` is a fake engine. After five idle seconds status shows it unload;
the next call loads it again.

The queue serves `POST /v1/chat/completions` (with `"stream": true`),
`/v1/completions` and `/v1/embeddings`, forwarding the JSON unchanged to a
loaded engine. Every call needs:

| Header | Value |
|---|---|
| `Authorization` | `Bearer <MYCE_TOKEN>` |
| `X-Myce-Project` | Project name |
| `X-Myce-Priority` | `production`, `deadline` or `experiment` |
| `X-Myce-Deadline` | RFC3339, for `deadline` |

Bodies are limited to 64 MiB. A worker lost before output starts is retried
once; nothing is replayed after streaming begins.

```python
from openai import OpenAI

client = OpenAI(
    base_url="http://127.0.0.1:7331/v1",
    api_key="dev-token",                 # your fleet token outside dev
    default_headers={"X-Myce-Project": "atlas", "X-Myce-Priority": "production"},
    timeout=600,                         # include the model load wait
    max_retries=0,
)
print(client.chat.completions.create(
    model="dev-model", messages=[{"role": "user", "content": "Hello"}],
).choices[0].message.content)
```

The Python client's `openai` extra builds this for you:
`Client.from_installed().openai(project=PROJECT, priority="experiment")`.
Clients that can't send headers can use `/models/NAME/...` passthrough below.

## Model catalog and worker setup

Queue and workers read the same catalog through `--model-config`:

```yaml
idle_timeout: 10m
max_wait: 5m
models:
  - name: chat
    engine: llama.cpp
    path: chat.gguf
    size_bytes: EXACT_BYTES
    sha256: APPROVED_SHA256
    memory_gb: 24
    platforms: [cuda, metal, xpu]
    args: [--ctx-size, "32768"]
```

- `path` is relative to the worker's `--model-root` (the NAS master folder).
  Download weights with the upstream client and stage them there; loading
  verifies size and SHA-256 and copies to the worker's local cache
  (`--model-cache`, `--model-cache-bytes`, default 100 GiB). Loading never
  downloads weights. For a multi-file model, `path` names a folder and `files`
  lists every file with its size and SHA-256.
- `memory_gb` is the measured device budget for weights, cache and concurrent
  slots; `platforms` limits placement; `max_in_flight` caps concurrent requests
  per loaded copy (`0` is unlimited).
- llama.cpp needs a GPU-enabled `llama-server` on PATH or in a declared
  environment. Check the model card's settings and template yourself; Mycelium
  doesn't rewrite prompts or sampling.
- A worker serves the queue's model calls through its saved model proxy
  address (`model_listen`, `model_advertise` in its installed config). Install
  keeps an existing one and doesn't set a new one; whether resident models stay
  is an open decision ([single-path item 5](single-path.md#the-items)). Engines
  always bind loopback.
- Queue and worker catalogs must hash the same, so a mismatch fails visibly.
  `idle_timeout` (default 10 minutes) controls how long an idle engine stays
  loaded; `ready_timeout` bounds startup.

Calls are ordered like jobs (priority, readiness, deadline, age, fair share),
and an already loaded model is preferred. Drain a worker's engines before
replacing it; a replacement that finds legacy detached models reports
`model_keeper_retired`.

### Retired model commands

`myce model fetch`, `approve-local`, `sync`, `pin` and `unpin` return
`model_fetch_retired`, `model_local_source_retired`, `model_sync_retired` and
`model_pin_retired`. Stage verified weights under the model root, call the
model to load it, and set `idle_timeout` for retention. Saved pins and
pre-copy requests are ignored on startup.

## Calling general model servers

`engine: server` runs any trusted local HTTP server in the foreground on
loopback:

```yaml
models:
  - name: speech
    engine: server
    max_in_flight: 1
    environment: speech-xpu
    path: speech-weights.bin
    size_bytes: EXACT_BYTES
    sha256: APPROVED_HASH
    memory_gb: MEASURED_DEVICE_GIB
    host_memory_gb: MEASURED_HOST_GIB
    platforms: [xpu]
    start_command: [python, server.py, --port, '{port}', --weights, '{model_path}']
    health_url: 'http://127.0.0.1:{port}/health'
    ready_timeout: 5m
    stop_timeout: 20s
```

`engine: vllm` is a preset of the same contract. `env` holds non-secret
values; `secret_env` maps variable names to worker-local secret files (one
mode-0600 file per name in the mode-0700 folder `~/.config/myce/secrets`,
which install finds on its own). Only names travel through the queue.

### HTTP passthrough

```sh
curl "$MYCE_QUEUE/models/speech/transcribe?language=en" \
  -H "Authorization: Bearer $MYCE_TOKEN" \
  -H 'X-Myce-Project: transcribe' -H 'X-Myce-Priority: production' \
  -H 'Content-Type: audio/wav' --data-binary @clip.wav
```

`/models/NAME/PATH` forwards any method, query, body and headers and streams
the response back unchanged. Request bodies spool to the queue's local disk
(up to 8 GiB) for retry; set `queue --upload-spool-dir` to a private local
folder, never a NAS.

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
and env. A helper may name its own `environment`. On stop, main gets TERM
first, then the helpers, each with a bounded grace before KILL. Entry variants use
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
- **Isolation:** leave it a plain unsandboxed job; vLLM uses Unix sockets,
  which the sandboxes deny.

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
