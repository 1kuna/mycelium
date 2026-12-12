# Model servers and sidecars

A job runs its helper processes, model servers included, as **native
sidecars** that live and die with its attempt. Model weights come in through
`model_snapshots` ([files](files.md#inputs)).

The queue-hosted model catalog, its `/v1` and `/models/NAME` endpoints, the
`myce model` commands and `needs.model` were removed (MY-69). Input that still
names one receives the generic unknown-route, field or command error. Run the
server as a sidecar instead, as below.

## Immediate replica admission

A service controller with queue access submits a regular job spec to
`POST /api/jobs/replicas`. Use a unique submission key, `class: interactive`,
`preemptible: true` and one `fan_out.pieces` key per identical copy. All
copies start from the same command and inputs, without an upstream dependency.

The queue either grants every piece together or returns HTTP 409 with
`code: replica_capacity`, an integer `available` and the placement reason
in `error`. A refusal creates no work and leaves the key free. After a lost
reply, repeat the identical request with its key. A grant reserves room for
startup. The controller must check readiness and cancel the parent if startup
fails. After admission each piece can yield and restart independently.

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
