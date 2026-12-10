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
discrete GPU job separately on each candidate card. It charges current
slack when the kernel can enforce the attempt's budget. Other cards use
usable reach after managed attempts release, leaving out bytes the driver
reports as unavailable. Explicit exclusive-device jobs and execution lanes
that require exclusive access hold their assigned cards whole.
[GPU placement ruling](../DECISIONS.md#gpu-placement-2026-12-09)

For each pool, an attempt starts with expected peak `E`, commits
`c = max(E, footprint, high_water)` and holds `h = c − footprint`. A missing
footprint leaves the full commitment held. Available slack is
`min(free − R − Σh, capacity − R − P − Σc)`. `R` is the RAM reserve and
`P` is the largest observed owner footprint in the last 24 hours,
measured only when the worker has no attempts. A pool admits an attempt
when its expected peak fits that slack, subject to device exclusivity.
For a capped Xe card, reserve the full budgets of its holders against the
card's capacity less its unmanaged peak. The worker learns that peak on
samples with no managed attempt assigned to the card. Current free memory
also bounds the candidate's grant. Attempt footprints measure peaks for
learning and do not credit an existing reservation.
For an exclusive card, the grant reserves every byte of its nominal
capacity to represent sole use. The planner still checks the job's memory
estimate against measured slack. Driver overhead stays outside that slack.

Before sending a start, the queue rechecks the pools named in the grant
against the worker's current sample and the commitments ahead of it.
A temporary shortage keeps the undelivered grant pending. The queue can
replace a never-sent grant when a new reading invalidates its size. Exact
release and a subsequent fresh reading establish the room available for
the next grant. [Memory v2 R1–R3](../design-memory-v2.md)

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
| Unmeasured and undeclared | Live RAM reach and, for a discrete card, enforced slack or live reach |

On a delegated Xe worker, the worker sets the attempt's `dmem.max` before
starting a device command and measures its charge in `dmem.current`.
The budget covers the command, its sidecars and any qualification check.
A shard can mix cards with and without native limits. Each enforceable
card still receives its own cap.
The existing RAM policy still applies. Unified CUDA device allocations
remain outside RAM cgroup accounting. Metal and WSL CUDA advertise no
equivalent device budget.

Clean acceptance clears an exact-recipe raise for that pool. A kernel
OOM kill, a verified RAM shortage stop over the grant, or a failed card
attempt measured over its reservation can raise the next estimate.
When a capped command exits with an explicit device allocation error,
the job retries at twice the failed budget, capped by the usable reach
of compatible routes. The same reach determines whether the retry can
use one card or needs a shard. A smaller replica's failure cannot lower
the recipe's outstanding raise. Once no eligible route can grant more
than the failed attempt, the job ends with `memory_exceeds_fleet` and one
actionable completion. A device fault remains a host outcome.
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

Cards have no RAM-style pressure stop. XPU attempts use the SIGTERM-only
stop path. Linux's OOM preference remains lower-tier Mycelium attempts,
then production attempts, before host programs. [MY-59 and MY-60](../DECISIONS.md#my-59)
