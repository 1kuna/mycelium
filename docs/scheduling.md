# Scheduling and placement

Jobs state requirements; the queue picks the machine. The design is in
[the spec](design-proposal.md); this page covers what owners configure and
what users can rely on.

## Declare requirements, let Mycelium place

State the work, the platforms it supports, its environment and any hard
minimum, never a host. Among eligible machines the queue follows owner tiers,
then fair sharing, then readiness (environment and model already present),
deadline and age, and picks the least valuable fit (MY-18). A job runs on any
machine type its platform, lock and tools allow; `myce portability` and
`myce spec check --resolve` show where ([portability](../skills/mycelium/references/portability.md)).

Placement remembers each comparable job's last accepted duration and peak per
target and can prefer a faster ready machine. A job no single card holds gets
several cards on one host from its learned card memory or
`min_device_memory_gb`. A hard requirement that only
one host meets can move portable work off that host
([scarce-host yield](design-proposal.md#scarce-host-yield)).

## Unified host RAM admission and pressure

One rule sizes every job ([MY-60](DECISIONS.md#my-60),
[MY-63](DECISIONS.md#my-63)). A job's expected peak (E) is the largest clean
peak of its last 20 runs, raised after a memory stop. With none, it starts at
its minimum. A retry never starts below the peak its earlier attempt reached,
and on unified CUDA a production job never starts below comparable completed
work. A job starts when E fits the memory the worker measures free, less the
host's one reserve and what running jobs may still grow into. A macOS host
starts one unmeasured job at a time: the next waits until the previous one has
reported a memory sample. On unified CUDA, which has no qualified fast stop
yet, an unmeasured first run holds the pool alone; work with a comparable
measurement or a measured floor shares it, and the highest-ranked waiter keeps
its backfill reservation. Broader sharing there waits for a qualified stop
([#2468](https://github.com/1kuna/mycelium/issues/2468)). When a pool runs short, the worker or queue stops a
job, saving it if it can, records the size it reached and requeues it to any
machine that fits. Declared `host_memory_gb`, `memory_gb`
and `size_hint` are ignored, and `myce job resize` is a no-op that prints the
finding `job_resize_ignored`; `memory_limit_gb` stays an opt-in kill limit.
CPU is admitted the same way: comparable runs are charged their measured
average cores. Status shows each job's E, limit and basis ([status](status.md)).

## Owner priority policy

The queue keeps one live policy. Tiers run highest first; a job matches the
first selector (`project/class`, globs allowed) in the first matching tier, and
the last tier must include `*/*`:

```yaml
version: 1
tiers:
  - name: urgent
    selectors: ["transcribe/production"]
  - name: shared
    selectors: ["sim/*", "transcribe/experiment"]
  - name: other
    selectors: ["*/*"]
projects:
  transcribe: {weight: 1}
  sim: {weight: 1, max_concurrent: 2}
hosts:
  example-host: {production_hold: true, production_hold_scope: device}
```

Change it with `myce policy get` / `myce policy set --if-revision N`
([runbook](operations.md#project-policy)). Supplying `projects` or `hosts`
replaces that map; omitting it keeps it. `--project-config` and `--host-config`
only seed a queue that has no stored policy.

A **production hold** on a host (device scope only; no machine is reserved,
MY-50) lets production take back just the cards, memory and cores it needs
from lower-tier work there, waiting for those attempts' exact release.
Lower tiers keep using the rest of the host.

### Production approval by kind of machine

A project approves, per work identity, the kinds of machine whose outputs
matched its reference (MY-19, MY-51). Production then runs only on those kinds,
including hosts that join later:

```sh
myce parity add --project transcribe --work kind:asr --evidence JOB_ID              # the kind it ran as
myce parity add --project transcribe --work kind:asr --kind cuda --evidence JOB_ID  # a broader kind
myce parity list --project transcribe
myce parity remove --project transcribe --work kind:asr --kind cuda
```

Kinds are words (`cuda`, `mac`, `linux,x86`, `arm,metal`) or `os/arch/platform`
with `*` for any part. The evidence job is a check or experiment that compared
outputs with your reference and succeeded only when they matched.

## Sharing GPUs and fairness

Projects in one tier share by weight: each worker serves the eligible project
furthest below its weighted share of recent use. A project alone can use the
whole compatible pool. On a unified-memory GPU, a work family runs one attempt
at a time once measured overlap lowers its throughput; measured single-card
work on discrete cards can share a card ([execution](../skills/mycelium/references/execution.md)).
New production offers on unified CUDA reserve at least the observed peak of
comparable completed work. A partial measurement can raise the reservation
without qualifying the work for concurrent use of the card.

## Usage and efficiency

```sh
myce usage --since 7d --by project
myce usage --since 24h --by machine
myce efficiency
```

Usage is observed allocation time (device-hours, machine busy percent, idle
hours, preemptions), not hardware utilization. `myce efficiency` reports the
three [MY-52](DECISIONS.md#my-52) numbers, and `myce status --sections idle
--json` explains why compatible work waited during idle time.

## Live portability advice

`myce portability` and `myce spec check --resolve` report per target the
authored eligibility, lock coverage and parity, and what each blocked target
needs. They are read-only: nothing is prepared, reserved or rewritten. A lock
covers dependencies, not your program's correctness on a new target; the first
real run there is the proof.
