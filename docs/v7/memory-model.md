# v7 memory model

Mycelium charges a job's expected peak to the memory pools it uses. The
worker measures the same pools throughout the attempt. The planner uses
those readings to place and pack work, and the worker keeps the host safe at
the RAM reserve. [Scheduling model](scheduling-model.md) · [Memory v2](../design-memory-v2.md)

## Pools and charging

| Execution | Host RAM charge | Accelerator charge |
| --- | --- | --- |
| CPU | Host footprint | — |
| Discrete GPU | Host footprint | One pool per assigned card |
| Unified GPU | Host and device demand in one RAM pool | — |
| Guest execution lane | Host footprint and its guest RAM reservation | Separate card pools where present |

Card width follows physical compatibility and the measured or declared
device demand. The first choice is one card. An oversized, shardable
command uses the smallest same-host set that can hold an even split.
Without a recipe measurement or declared size, the planner sizes a cold
discrete GPU job separately on each candidate card. It charges the selected
card's usable reach after managed attempts release, leaving out bytes the
driver reports as unavailable. Explicit exclusive-device jobs and execution
lanes that require exclusive access hold their assigned cards whole.
[GPU placement ruling](../DECISIONS.md#gpu-placement-2026-12-09)

For each pool, an attempt starts with expected peak `E`, commits
`c = max(E, footprint, high_water)` and holds `h = c − footprint`. A missing
footprint leaves the full commitment held. Available slack is
`min(free − R − Σh, capacity − R − P − Σc)`. `R` is the RAM reserve and
`P` is the largest observed owner footprint in the last 24 hours,
measured only when the worker has no attempts. A pool admits an attempt
when its expected peak fits that slack, subject to device exclusivity.
For an exclusive card, the grant reserves every byte of its nominal
capacity to represent sole use. The planner still checks the job's memory
estimate against measured slack. Driver overhead stays outside that slack.

On macOS, `free` is free pages plus the file cache. Inactive pages are not a
measure of room: they include idle applications' memory and miss active file
cache. The macOS pressure level compares compressed memory with the rest of
RAM, so unlike a Linux stall event it does describe a shortage.

Before sending a start, the queue rechecks the pools named in the grant
against the worker's current sample and the commitments ahead of it.
When the reading is stale, the queue waits for a fresh sample before
deciding. If the grant no longer fits, the queue withdraws it and requeues the job
without spending a retry. An offered attempt keeps its charge until exact
release and a fresh reading establish the available room. While the result
is pending, the bound worker can report that the process tree has exited.
A current sample without that attempt's footprint makes its compute room
available. The attempt still owns its result and concurrency slots until
settlement. [Memory v2 R1–R3](../design-memory-v2.md)

Standalone and returned queues use this exit evidence. Replicated queues
retain the earlier compute charge through settlement so replay of their
committed plans, check-ins and admissions produces the original roots.

## Learning

The first available evidence establishes the peak for each pool on a
platform family.

| Evidence | Expected peak |
| --- | --- |
| Proven memory failure | Twice the larger of the peak and grant, capped when the machine can provide an increase |
| Clean exact-recipe history | Maximum of the last 20 accepted peaks for the frozen command, environment and inputs |
| Clean sibling history | Maximum of the last 20 accepted peaks for the base recipe, shared by its pieces |
| Declared first-run size | Host and device values charged to their respective pools, with hard minimums applied |
| RAM family median | Median first accepted peak per recipe, capped by the route's live reach |
| Unmeasured and undeclared | Live RAM reach and, on a discrete GPU route, the selected card's own live reach |

On standalone and returned queues, an opted-in `memory_limit_gb` can also
bound the cold RAM fallback for native, bubblewrap-sandboxed Linux CPU
commands on a worker that enforces the cap with cgroup v2. The queue
rechecks containment before granting the start. Live RAM, the owner
reserve, and the job's hard minimum still apply.

Clean acceptance clears an exact-recipe raise for that pool. A kernel
OOM kill, a verified RAM shortage stop over the grant, or a failed card
attempt measured over its reservation can raise the next estimate.
Ordinary command exits leave RAM learning alone. The device estimator uses
the maximum measured assigned-card peak multiplied by the number of
assigned cards. Individual card readings remain available in attempt history.

## Pressure and custody

A stale memory sample, RAM at the reserve, or OS memory pressure holds new
starts. The worker can stop an attempt that grows beyond its RAM peak at
the reserve. The queue can order a memory stop when RAM cannot cover its
commitments. A verified overshoot can raise the reservation for the next
attempt. A peak beyond every compatible machine's RAM capacity ends the
job with an actionable diagnostic. A memory shortage stop waits for a
reading taken after release before more work starts.

A memory-limited background build on a dedicated Linux worker keeps running
through pressure events while RAM remains above the reserve after every
attempt's full commitment. The kernel raises those events for any process
that waits on memory, including one at its own limit, and the build is capped
at the room it was admitted with. It stops when that room is gone. During a
launch, only the physical reserve can show that. New grants stay held until a
paired reading clears the event.

An attempt that already holds its grant doesn't wait for the event to clear.
On Linux the worker takes one fresh paired reading before launch and starts
the attempt if its reservation still fits above the reserve. Reclaiming file
cache can stall tasks for minutes while most memory stays available, and a
refusal there repeats staging and setup.

Cards have no RAM-style pressure stop. XPU attempts use the SIGTERM-only
stop path. Linux's OOM preference remains lower-tier Mycelium attempts,
then production attempts, before host programs. [MY-59 and MY-60](../DECISIONS.md#my-59)
