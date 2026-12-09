# GPU work

Detail for "Declare GPU and memory needs" in [the guide](../SKILL.md#3-declare-gpu-and-memory-needs).

## How a job gets cards

- **First run:** `needs.memory_gb` decides how many cards the job needs. A job that fits one card gets one card, even a busy one. Each assigned discrete card is held whole until the job has a measured peak.
- **Later runs:** the measured peak is the charge. Measured jobs pack onto occupied cards first when their peaks fit, then onto the tightest free card.
- **Learning:** runs of the same entry share one learned peak. When items differ in size, set `memory_class: per_item` on the entry so each item's arguments and inputs learn their own.
- **Cards are never stopped.** An allocation past a card fails inside your program. A failed run that went over its reservation retries with double the reservation.
- **The unified-memory CUDA host** has no separate card pool: `memory_gb` and `host_memory_gb` land together on its RAM, and CPU jobs share what is left.

Mycelium sets `MYCE_DEVICE`, `MYCE_DEVICES`, `MYCE_GPU_COUNT`, `CUDA_VISIBLE_DEVICES` (with `CUDA_DEVICE_ORDER=PCI_BUS_ID`) and `ZE_AFFINITY_MASK` for the cards the attempt holds. The ordinals are the job's own view, so one CUDA card is `0`. Never set these yourself.

## One card: batch through a resident model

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

## Shard a model too big for one card

```yaml
needs: {platform: xpu, memory_gb: 48, gpu: {shardable: true}}
```

`memory_gb` is the total device footprint. Mycelium picks the fewest same-host cards that hold an even split, and the job starts when all of them have room. Read `MYCE_GPU_COUNT` and configure your framework's split from it, for example llama.cpp's `--split-mode layer` with `-ngl 99`. Shard only when no single card holds the model: sharded work pays for PCIe transfers between cards, and one card plus batching is faster.

## A card to yourself

`advanced: {exclusive: device}` starts the job on a card no other attempt holds, and nothing joins it. Use it for isolated validation, not for speed. The job reply's `device_exclusive: true` and `allocated_devices` prove which cards it held alone.
