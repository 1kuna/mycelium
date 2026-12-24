# v7 memory model

Mycelium charges a job's expected peak to the memory pools it uses. The
worker measures the same pools throughout the attempt. The planner uses
those readings to place and pack work, and the worker keeps the host safe at
the RAM reserve. [Scheduling model](scheduling-model.md)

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
`min(free − R − Σh, capacity − R − Σc)`. `R` is the RAM reserve. Memory other
programs use counts while they use it, through `free`. A pool admits an attempt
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
settlement.

Standalone and returned queues use this exit evidence. Replicated queues
retain the earlier compute charge through settlement so replay of their
committed plans, check-ins and admissions produces the original roots.

## Learning

The first available evidence establishes the peak for each pool on a
platform family.

| Evidence | Expected peak |
| --- | --- |
| Proven memory failure | Twice the larger of the peak and grant, capped when the machine can provide an increase |
| Clean exact-recipe history | Maximum of the last 20 learned peaks for the frozen command, environment and inputs |
| Clean sibling history | Maximum of the last 20 accepted peaks for the base recipe, shared by its pieces |
| Declared first-run size | Host and device values charged to their respective pools, with hard minimums applied |
| RAM family median | Median first accepted peak per recipe, capped by the route's live reach |
| Unmeasured and undeclared | Live RAM reach and, on a discrete GPU route, the selected card's own live reach |

On standalone and returned queues, an opted-in `memory_limit_gb` can also
bound the cold RAM fallback for native, bubblewrap-sandboxed Linux CPU
commands on a worker that enforces the cap with cgroup v2. The queue
rechecks containment before granting the start. Live RAM, the owner
reserve, and the job's hard minimum still apply.

An accepted run teaches its clean peak. An attempt that was stopped might
still have grown, so its peak counts only when it passed the job's charge. It
can raise the next charge, never lower it. A model engine is no exception: one
released before it did much work peaks below what the next one will need.

Clean acceptance clears an exact-recipe raise for that pool. A kernel
OOM kill, a verified RAM shortage stop over the grant, or a failed card
attempt measured over its reservation can raise the next estimate.
Ordinary command exits leave RAM learning alone. The device estimator uses
the maximum measured assigned-card peak multiplied by the number of
assigned cards. Individual card readings remain available in attempt history.

## Pressure and custody

New work starts when its expected peak fits the room defined above. The
planner, the worker's launch check and background builds use the same sum.
A stale memory sample or RAM at the reserve holds new starts. The worker can stop an attempt that grows beyond its RAM peak at
the reserve ([in this order](#who-goes-first)). The queue can order a memory stop when RAM cannot cover its
commitments. A verified overshoot can raise the reservation for the next
attempt. A peak beyond every compatible machine's RAM capacity ends the
job with an actionable diagnostic. A memory shortage stop waits for a
reading taken after release before more work starts.

An OS memory warning can also mean no room for new starts. The probe decides
that once, when it reads the pool:

- **macOS:** the kernel's warning or critical level holds new starts.
- **Linux:** a memory stall is reported and holds nothing. Reclaiming file
  cache can stall tasks for minutes while most memory stays available.
- **Linux with a CUDA device that shares host RAM:** a current full stall
  holds new starts, CPU work included, because both draw on one pool. This
  exception exists because the cause is unknown: the driver has failed to
  allocate during stalls while the host showed tens of GiB free. Remove it
  when [#3812](https://github.com/1kuna/mycelium/issues/3812) explains why.

The warning applies only to new starts. A grant the worker already holds
launches if its reservation still fits above the reserve, and a running build
stops only when the room it was admitted with is gone. While a launch is in
progress, only the physical reserve can show that.

Every launch refusal and build stop in the worker log, and each new wait for
room in the queue log, records the memory reading and the room calculated
from it.

Cards have no RAM-style pressure stop. XPU attempts use the SIGTERM-only
stop path. [MY-59 and MY-60](../DECISIONS.md#my-59)

### Who goes first

Nothing is stopped while there is memory. At the reserve the worker stops one
job that is over its size, whole. It takes the next only if what is free, plus
what the stopped ones still hold, won't cover the reserve and what the rest
took since the last reading.

1. **The lowest class first.** Among the jobs over their size, ordinary ones go
   before a live model (class `interactive`), and production goes last. A job
   that keeps to its size is never stopped here, so one that doesn't can't hide
   behind it. If nobody is over, only the queue can make room.
2. **Then the job furthest over its size.** The size is the grant's `E`, so for
   a command that ran before it is what was measured, not what was declared.
   A job whose size nobody stated or measured counts with all it holds once it
   outgrows the guess. So a job of known size that is a little over never goes
   before one of unknown size.
3. **A stop can hang.** From the next reading on, 200 ms later, the memory of a
   stopped job counts as on its way only while the others can't use up what is
   free before the reading after that, and for five seconds at most.
4. **An Intel GPU job** gets SIGTERM once and is never killed by the worker. It
   can take its time, so rule 3 holds for it from the start.

What a stop gives back is the job's footprint: its own and shared memory, and
what the kernel holds for it.

| Memory | In the footprint | After the job is stopped |
| --- | --- | --- |
| File cache | No, it already counts as free | The kernel drops it when it needs to |
| Its processes' memory, shared or not | Yes | Free, within a fraction of a second |
| Memory it shares with another job | In that of whichever touched it first | Stays while the other job uses it |
| Files in `/dev/shm` or another tmpfs | Yes | Stays until someone deletes them |

The last two count as on their way until the stop is over. The next reading
shows what really came back, and the next job goes only if memory is still
short.

On Linux the kernel can run out before the worker reads again. It takes the
process with the highest score, and its whole job. The score is the share of
the machine's RAM that the process holds, in thousandths, plus a number that
the worker sets (`oom_score_adj`):

| Job | Number |
| --- | --- |
| Production | 500 |
| Live model | 501 plus the share of the largest production job here, at most 1000 |
| Known size | 999 less its own share, at least the live model's number |
| Unknown size | 1000 |

The kernel compares processes, not jobs, and a job can consist of many small
ones. That is why no job has less than 500 plus production's share: its
smallest process still comes before production. Beside equal numbers for all but
production, neither production nor a live model is ever worse off. The worker
updates the numbers of running jobs when production starts, grows or ends.
Intel GPU jobs have the same numbers as others, and the kernel kills with
SIGKILL, which nothing in the worker can prevent.

`systemd-oomd` ignores this order, so it must
[leave the worker's user alone](../operations.md#keep-systemd-oomd-off-the-workers-jobs).
