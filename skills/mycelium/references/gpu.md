# GPU work

## How a job gets cards

- **First run:** `needs.memory_gb` is the charge and decides how many cards the job needs; without it, the job is charged one card's reachable capacity. A job that fits one card gets one card, even a busy one.
- **Later runs:** the measured peak is the charge. When a job fits several cards on a machine, Mycelium uses an idle one first. It shares a busy card when the others are in use, or when that leaves an idle card for ready work that needs it. If repeated single-card runs on that machine show a slowdown beyond the measured variation, it prefers fewer neighbors when that preserves ranked starts. The placement reason shows solo and shared run times and the peer count when the planner placed the job. Two jobs can still share the only eligible GPU, including a unified-memory GPU.
- **Learning:** each frozen recipe (command, arguments, environment and inputs) learns its own peak. Until a piece has its own, it uses peaks measured by sibling pieces with the same command, environment, models and sidecars.
- **Cards are never stopped.** An allocation past a card fails inside your program. A failed run that went over its reservation retries with double the reservation.
- **On XPU, handle SIGTERM even when you save nothing.** Without a handler, SIGTERM ends a Python process at once, and the driver can reset the card's engine if copies or kernels are still queued. Use `StopSignal` from `mycelium-client` or your own handler: finish the current step, synchronize the device, then exit normally. Do the same before exiting on an error. Mycelium waits for XPU work to exit and never force-kills it.
- **The unified-memory CUDA host** has no separate card pool: `memory_gb` and `host_memory_gb` land together on its RAM, and CPU jobs share what is left. On Linux, overlapping jobs on the same unified CUDA device must also fit in immediately free RAM after reserves and outstanding commitments. The worker samples `MemFree` because CUDA may fail to reclaim file cache counted in `MemAvailable`. If the job's next step names `myce allow-cache`, an administrator runs that once on the machine.
- **There, each job runs on its own NVIDIA MPS server**, which the worker starts and ends. Most programs notice nothing, and processes of one job can share CUDA tensors as usual. Three things differ:
  - A GPU fault in one process of a job reaches all its processes. Other jobs are not affected.
  - Killing a child process while its GPU work runs can leave the job's other processes hanging or with wrong results. Let the child finish and synchronize first.
  - `cuda-gdb` and dynamic parallelism (kernels that launch kernels) don't work.

  To run without MPS, set an empty variable inside the command: `env CUDA_MPS_PIPE_DIRECTORY= python profile.py`. In `run.env` it has no effect, because the worker sets it there. `interactive` jobs and jobs that hold the whole GPU never use MPS. If the server dies, the job runs again, and after two such losses it runs without one.

Mycelium sets `MYCE_DEVICE`, `MYCE_DEVICES`, `MYCE_GPU_COUNT`, `CUDA_VISIBLE_DEVICES` (with `CUDA_DEVICE_ORDER=PCI_BUS_ID`) and `ZE_AFFINITY_MASK` for the cards the attempt holds. Use `MYCE_DEVICE` for the first job-local accelerator. `MYCE_DEVICES` lists the granted physical selectors in order. For example, physical selector `1` can appear as `xpu:0` to the program. A sandbox can renumber the affinity mask. Never infer a PCI address from that mask or override the worker's visibility variables.

## One card: batch through a resident model

For finite inputs that share expensive setup, use a [resident stage](https://github.com/1kuna/mycelium/blob/main/docs/v7/pipelines.md)
when the program can reset between items. Compare it with serial jobs on the
same device using the same inputs, memory settings and `isolation: sandboxed`
in both arms. Verify results and measure submission through download.

On macOS, time first Metal device creation separately from model loading
and inference. Plain jobs on dedicated workers can use a separate account,
and first device creation can dominate a short run. Test sandboxed execution
when the job can use declared files and needs no nested sandbox.
[macOS isolation requirements](https://github.com/1kuna/mycelium/blob/main/docs/native-isolation.md)

For a [shared model](https://github.com/1kuna/mycelium/blob/main/docs/services.md#shared-agent-chat),
send a chat request. Mycelium loads the model and shares it across turns.
If the gateway returns HTTP 503 `not_ready`, retry the complete turn after
the delay in `Retry-After`. Check `GET /v1/deployments` for readiness.

A llama.cpp server as a sidecar of a job that fits one XPU card:

```yaml
run:
  command: [python, client.py]          # sends every request to $MYCE_SIDECAR_LLAMA_URL
  sidecars:
    - name: llama
      command: [sh, -c, 'exec llama-server -m "$MYCE_MODEL_LLM/model.gguf" --host 127.0.0.1 --port "$MYCE_SIDECAR_PORT" -ngl 99']
      port: 0
      readiness: {path: /health, timeout: 15m}
model_snapshots:
  llm: {repo: ORG/MODEL-GGUF, revision: FULL_40_CHARACTER_COMMIT, files: [model.gguf]}
needs: {platform: [xpu, cuda, metal], memory_gb: 18, cpu_cores: 8, tools: [llama-server]}
```

The model loads once per job, and the job's memory is the model plus its batch. Put many requests in one job. Separate jobs each load their own copy and are charged for it.

## Shard a model across cards

```yaml
needs: {platform: xpu, memory_gb: 48, gpu: {shardable: true}}
```

`memory_gb` is the total device footprint. Mycelium picks the fewest same-host cards that hold an even split, and the job starts when all of them have room. Read `MYCE_GPU_COUNT` and configure your framework's split from it, for example llama.cpp's `--split-mode layer` with `-ngl 99`. Declare it whenever the framework can split the model. A card that holds it all gets it alone, and a larger model can still use hosts whose cards are smaller.

## A card to yourself

`advanced: {exclusive: device}` starts the job on a card no other attempt holds, and nothing joins it. It is the only way to hold a card whole; use it for isolated validation, not for speed. The job reply's `device_exclusive: true` and `allocated_devices` prove which cards it held alone.

## Sizes to declare

Size inference from the nearest measured job with comparable model, precision, context and batch size. Read `memory_attempts[].memory_peak` in `myce status OLD_JOB_ID --json` and use the real peak without padding. On a discrete GPU without a comparable measurement, omit `memory_gb` for the first run so it can use one card's reachable capacity.

`needs.memory_gb` is device memory or CPU RAM. `needs.host_memory_gb` adds host RAM beside a GPU. They use the same pool on unified memory. If the workload can split across cards, declare the whole footprint with `needs.gpu.shardable: true` and split across `MYCE_GPU_COUNT`.

Mycelium chooses the GPU. A submission with an old `needs.gpu.devices` list and no device reason prints that the list was ignored. If the job requires one exact device, use `advanced.pin.device` with `advanced.pin.reason`.
