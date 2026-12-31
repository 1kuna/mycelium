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
[GPU placement ruling](../DECISIONS.md#jobs-and-placement)

For each pool, an attempt starts with expected peak `E`, commits
`c = max(E, footprint, high_water)` and holds `h = c − footprint`. A missing
footprint leaves the full commitment held. Available slack is
`min(free − R − Σh, capacity − R − Σc)`. `R` is the RAM reserve. Memory other
programs use counts while they use it, through `free`. A pool admits an attempt
when its expected peak fits that slack, subject to device exclusivity.

A job of unknown size is given a guess, and once it runs it counts for less than
that: what it uses plus the growth its rate predicts, or the size that finished
work like it had. That lets more work start. Beside production, every job counts
for its whole commitment, production included, so no guess can cost production
its memory. The same goes on a worker that can't
[make room by itself](#who-makes-room). Every check-in tells the worker what its
jobs count for, so its launch check and builds use the same sums.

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

## Learning

The first available evidence establishes the peak for each pool on a
platform family.

| Evidence | Expected peak |
| --- | --- |
| Proven memory failure | Twice the larger of the peak and grant, capped when the machine can provide an increase |
| Clean exact-recipe history | Maximum of the last 20 learned peaks for the frozen command, environment and inputs |
| Clean sibling history | Maximum of the last 20 accepted peaks for the base recipe, shared by its pieces |
| Declared first-run size | Host and device values charged to their respective pools, with hard minimums applied |
| Same CPU command from a different checkout snapshot | Largest of the last five clean RAM peaks and any unresolved memory-stop raise, capped at live reach |
| RAM family median | Median first accepted peak per recipe, capped by the route's live reach |
| Unmeasured and undeclared | Live RAM reach and, on a discrete GPU route, the selected card's own live reach |

Checkout history gives ordinary CPU work a starting guess and follows the
same admission safeguards as the RAM family median. It matches the project,
invocation, inputs and execution family. A proven memory stop raises that
guess until the next clean success. After a long wait beside an active
production or interactive job, the planner may try a smaller opening when
only checkout history would keep the job waiting.
Production, interactive work, private attempts and jobs in the fallback
project do not supply this history.
Checkout contents still identify exact runs and their timing and result
proofs.

An opted-in `memory_limit_gb` can also
bound the cold RAM fallback for native, bubblewrap-sandboxed Linux CPU
commands on a worker that enforces the cap with cgroup v2. The queue
rechecks containment before granting the start. Live RAM, the owner
reserve, and the job's hard minimum still apply.

When the growth guard is the only thing blocking an unsized CPU command,
a Linux worker with no Intel GPU can try the payload under a kernel limit.
It reserves the largest measured peak among recent unsized CPU runs there,
at least the ordinary estimate. That whole charge must fit and stays
reserved until the attempt ends. A capped start leaves the unused part of
each live service's grant available to that service. The worker confirms
`memory.max` on the parent cgroup before the payload starts. The payload sees
its own cgroup namespace, so runtimes can size their heaps as they do on
ordinary attempts.
Environment setup has the same admission and accounting as for a stated-size
job. A job gets one capped attempt at most. A cap kill establishes a lower
bound for the retry, which stays subject to the growth guard and spends no
command retry.

An accepted run teaches its clean peak. An attempt that was stopped might
still have grown, so its peak counts only when it passed the job's charge. It
can raise the next charge, never lower it. A model engine is no exception: one
released before it did much work peaks below what the next one will need.

Clean acceptance clears an exact-recipe raise for that pool. A kernel
OOM kill or a verified RAM shortage stop over the grant, or a failed card
attempt measured over its reservation, can raise the next estimate. The raise
is twice what the attempt ran out at, which is only a guess: a machine that
has less, but more than that, may still try. A kernel kill inside the grant
says the machine ran out, not that the job needs more, so its size stays.
At a kernel kill the peak is the kernel's count, with file cache in it. Only a
reading of the job's own memory shows what it needs. One read past its grant
needs more than that reading. Otherwise other programs may have filled the
machine, so the job may run again with the same grant and isn't ended for its
size.
Ordinary command exits leave RAM learning alone. The device estimator uses
the maximum measured assigned-card peak multiplied by the number of
assigned cards. Individual card readings remain available in attempt history.

## Pressure and custody

New work starts when its expected peak fits the room defined above. The
planner, the worker's launch check and background builds use the same sum.
A stale memory sample or RAM at the reserve holds new starts. A verified
overshoot can raise the reservation for the next attempt. A peak beyond every compatible machine's RAM capacity ends the
job with an actionable diagnostic. A memory shortage stop waits for a
reading taken after release before more work starts. After a kernel kill the
job waits on that machine for more room than it had, or for all the machine
has with no other Mycelium work there. Each kill in a row doubles the shortest
wait, from 15 seconds to 64 minutes at most: every try takes the machine from
other work, and a job that fills it between two readings would do that for
good. A run that ends in any way but for memory, or to make way for more
important work, starts the count again. From the second kill on, the job
says how often it was killed, with how much memory, when it tries again, and
what to change.

### Environment builds

A background build takes a RAM reservation from the same ledger as job
grants. It remains charged until the worker confirms the installer has
exited. A higher-ranked job can ask a build to give way. A ready production
job takes precedence over a build when they need the same room. The worker
also stops builds first when physical memory runs low.

The target comes from the recipe's observed peak on this kind of machine,
then from other measured builds on that kind of machine. With no build
history the target is half the RAM left after job grants and the host reserve.
The target can shrink to fit. Only a confirmed limit hit requires the next
try to have more room. Linux learning counts the installer working set and
excludes reclaimable file cache.

Linux with a managed memory cgroup uses a kernel limit that also charges file
cache. Windows uses a Job Object limit on private committed memory. On
macOS and Linux without a managed memory cgroup, the worker checks the
installer's process tree and stops it when a sample exceeds its cap. A build
can pass the cap between samples on those hosts. If either the queue or the
worker predates build reservations, that pair uses the earlier admission
and retry behavior during the upgrade.

### Who makes room

The worker does, on its own reading and without asking the queue. It acts once
RAM is at the reserve and one of these is true: a job uses more than it counts
for, the OS reports trouble, or what is left would be gone before a stop could
help. Then, in this order:

1. Environment builds give back what they hold.
2. The least important jobs go, only as many as make up for the shortage. Among
   equals, those furthest past what they count for go first, then those that can
   resume, then the youngest.
3. Production and interactive jobs go only when nothing else is left, not even
   a killed job that has yet to end, and only if they use more than they were
   granted. They don't wait for that job once RAM is about to run out. Inside its grant, neither is ever
   stopped for memory.

What was stopped counts as room on its way back, so nobody else goes for the
same shortage. That holds while the job is really leaving: for one second after
it was asked, and for as long as it keeps getting smaller. One that stays, such
as an Intel job that ignores its stop, holds up nothing, and others go in its
place. A job that was saving when RAM ran out gets that second too, then it is
ended. It loses what it did since its last save, and any other job would lose
its whole run.

A reading taken before a job ended doesn't show what that job gave back, so it
is counted as back. Where the jobs that may go hold less than half of what is
missing, other programs took the room. Stopping them wouldn't bring it back, so
they stay until RAM is about to run out.

A job past its grant learns from the stop: its next reservation is larger. One
stopped inside its grant did nothing wrong. It spends no retry and starts again
where there is room for all of it. After three such stops in a row on one
machine, other programs there come and go too much for it. It then waits longer
before each next try, from 1 minute up to 64, and other work is stopped for it
only once 32 minutes have passed since its last stop there, later 64. Its status
says so, and what its owner can do. Clearly more room than it has tried there
ends the wait and starts the count again. So does a run there that ends in any
other way, unless it was stopped for more important work. Production and
interactive work are not counted. Work with a deadline is, like any other.

The planner steps in earlier for one case only. When jobs of unknown size are
together on their way to more RAM than there is, it puts back the ones that have
run least. It never does that to production or interactive work.

An OS memory warning can also mean no room for new starts. The probe decides
that once, when it reads the pool:

- **macOS:** the kernel's warning or critical level holds new starts.
- **Linux:** a memory stall is reported and holds nothing. Reclaiming file
  cache can stall tasks for minutes while most memory stays available. That
  includes machines whose GPU shares host RAM. There the driver can fail to
  open a GPU context with plenty of RAM available, so each small GPU job gets
  a private GPU server started ahead instead
  ([#3812](https://github.com/1kuna/mycelium/issues/3812)).

The warning applies only to new starts. A grant the worker already holds
launches if its reservation still fits above the reserve, and a running build
stops only when the room it was admitted with is gone. While a launch is in
progress, only the physical reserve can show that.

Every launch refusal and build stop in the worker log, and each new wait for
room in the queue log, records the memory reading and the room calculated
from it.

The worker reads memory every 200 ms while jobs run. When RAM goes faster than
that allows, the next reading comes once half of what is free would be gone. The
kernel can still be first, for one, when many threads take memory at once.

A job's footprint counts what it wrote to `/dev/shm`, which is
[its own](../native-isolation.md#shared-memory) and ends with it. Files in
another tmpfs count too, but stay until someone deletes them.

Cards have no RAM-style pressure stop. XPU attempts use the SIGTERM-only
stop path. Linux's OOM preference remains lower-tier Mycelium attempts,
then production attempts, before host programs.
`systemd-oomd` ignores that preference, so it must
[leave the worker's user alone](../operations.md#keep-systemd-oomd-off-the-workers-jobs).
