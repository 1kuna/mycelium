# Benchmark telemetry receipts

`myce telemetry capture` samples one host's memory, CPU and device readings
for a bounded window and writes `mycelium-host-telemetry-v1` JSONL; validate
each line against [the schema](schemas/host-telemetry-v1.schema.json). It runs
locally, contacts no queue and reads no credentials or worker state.

Run it on the observed host for a window spanning the benchmark:

```sh
myce telemetry capture --run-id baseline-r1 --host-ref host-a \
  --queue-pid "$QUEUE_PID" --worker-pid "$WORKER_PID" \
  --duration 30m --interval 5s \
  --card "card-a=$CARD_A_PCI" --card "card-b=$CARD_B_PCI" \
  --native-worker-only > host-telemetry.jsonl
```

Omit `--queue-pid` on worker-only hosts; queue memory is then reported
`not_configured`. `--duration` bounds the capture, not the benchmark.

Keep `host-telemetry.jsonl`, the sampler's exit status and version, and the
benchmark's job exports beside the run's timing and parity receipt, with each
file's SHA-256 and size. Keep them private and use opaque host and card
aliases; never publish host names, addresses, PCI mappings or paths.
