# GPU work

Add `--gpu` before `--` to request a GPU for a project command. Mycelium checks the job's locked packages, native builds and declared platforms. If it needs more information, use `--gpu cuda`, `--gpu xpu` or `--gpu metal`. If you know the code supports several backends, you can declare them with `--needs '{platform: [cuda, xpu, metal]}'`.

- **Read the device from `MYCE_DEVICE`,** and leave `CUDA_VISIBLE_DEVICES` and `ZE_AFFINITY_MASK` as they are.
- **Memory:** leave it out on the first run and Mycelium measures it.
- **A model too big for one card:** `--needs '{platform: xpu, memory_gb: 48, gpu: {shardable: true}}'` with the total size. Your code splits it across `MYCE_GPU_COUNT` cards.
- **On XPU, always end cleanly,** on SIGTERM and on your own errors: finish the step, synchronize, then exit. Ending mid-kernel can reset a card other jobs are using.
- **When one job runs several CUDA processes,** let each finish and synchronize. Killing one mid-kernel can hang the others.
- **Many items through one model:** load it once and send them all in one job.

[How cards are shared](https://github.com/1kuna/mycelium/blob/main/docs/scheduling.md#sharing-gpus-and-fairness)
