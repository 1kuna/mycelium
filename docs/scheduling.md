# Scheduling and placement

Jobs state requirements; the queue picks the machine. The design is in
[the spec](design-proposal.md); this page covers what owners configure and
what users can rely on.

## Declare requirements, let Mycelium place

State the work, the platforms it supports, its environment and any hard
minimum, never a host. Among eligible machines the queue follows owner tiers,
then project weight, then fair sharing, then readiness (environment and model
already present), deadline and age, and picks the least valuable fit (MY-18).
A job runs on any machine type its platform, lock and tools allow; `myce portability` and
`myce spec check --resolve` show where ([portability](../skills/mycelium/references/portability.md)).

Placement remembers each comparable job's last accepted duration and peak per
target and can prefer a faster ready machine. A job no single card holds gets
several cards on one host from its `memory_gb`. A hard requirement that only
one host meets can move portable work off that host
([scarce-host yield](design-proposal.md#scarce-host-yield)).

## Unified host RAM admission and pressure

Memory is admitted on measured use. A first run starts from its hint or the
host's measured room; later comparable runs are charged what they used plus
measured spread and growth (MY-31). A typed `host_memory_gb` (or CPU
`memory_gb`) is an enforced limit (a cgroup ceiling on Linux, an RSS guard on
macOS), not a reservation. The worker rechecks physical free memory at launch.
When a host runs short, the lowest-tier job lending memory yields through the
normal save path (`memory_overcommit_yield`) before the host runs out. CPU is
admitted the same way: comparable runs are charged their measured average
cores. Status shows each job's charge, limit and basis
([status](status.md)); [memory v2](design-memory-v2.md) is the design being
built.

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

Within a tier, a project with a higher weight starts first; lower-weight work
starts only in room no waiting higher-weight job can use (MY-70). When a
higher-weight job can start nowhere now and waits for a card whose holders have
recorded run times, lower-weight work uses that card only if it should finish
before the waiting job can start there or fits beside it; otherwise it takes
another card or waits with `waiting for card N capacity reserved for job ID`.
Waiting jobs claim cards in rank order, one card each. A holder that outruns
its recorded time no longer gives a release time, so nothing is reserved
behind it. Projects of
equal weight share: each worker serves the eligible project furthest below its
share of recent use. A project alone can use the whole compatible pool. When a
higher-weight project's job has waited at least one production start window
(150 s), and at least the victim's measured save and setup time, lower-weight
resumable work of the same tier on the host it needs saves and moves, spending
no retry; the higher-weight job takes the room and the moved job runs again on
any eligible host. Only same-tier resumable work moves (never XPU work, whose
stops can't be bounded), and only as much as the room needs. Lower-weight work
that can't save finishes first. A moved job isn't moved this way again for as
long as the attempt it lost had run, at least 30 minutes and at most 2 hours,
counted from its next offer (MY-68, MY-70). On a unified-memory GPU, a work
family runs one attempt at a time once measured overlap lowers its throughput;
measured single-card work on discrete cards can share a card ([execution](../skills/mycelium/references/execution.md)).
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
