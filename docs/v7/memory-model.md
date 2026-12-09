# v7 memory model

**Design note, 2026-12-08, updated 2026-12-09.** v7 changes keep (§2)
and the stop (R4, §5.1) in [memory v2](../design-memory-v2.md).
Device placement and scheduling follow [v7 scheduling model](scheduling-model.md)
and [MY-74 and the December 9 ruling](../DECISIONS.md#gpu-placement-2026-12-09).
Memory v2 still governs pools, counting, holds, slack, R1–R3 and R5's window.

Rulings it follows:
- [MY-59](../DECISIONS.md#my-59): an attempt over its expected peak may be
  stopped at once while the host is inside its reserve, and Mycelium jobs are
  the kernel's preferred victims.
- [MY-60](../DECISIONS.md#my-60): memory v2.
- [MY-63](../DECISIONS.md#my-63): use the memory a machine actually has free,
  as any app would; the CUDA node's 4 GB reserve stays.
- MY-69, item 2 of [the approved cut list](https://github.com/1kuna/mycelium/blob/3d6c3424e3a5e80d8e73accd32b5917a1f1838f9/docs/single-path.md): "measured free memory
  less the host's one reserve, against the job's learned peak".
- MY-74 and the December 9 ruling: pack models that fit one card and shard oversized models when the command supports it.

## Summary

1. A pool is memory with its own free reading: a machine's RAM, and each
   discrete card. On a unified machine the GPU's memory is the RAM.
2. On a discrete machine, the host need lands on RAM and each device
   reservation lands on its assigned card. A shard spans the fewest cards
   that can accommodate it. On a unified machine both needs land on RAM.
3. Each attempt carries an expected peak E per pool, fixed when it is
   granted. For a card the job holds whole, E is the whole card, never a
   snapshot of what was free.
4. RAM has one reserve: the ruled reserve, or none. Nothing about it is
   learned.
5. Admission leaves the machine's own programs room for their measured peak,
   read only while the machine runs no attempt.
6. The RAM reserve or an OS pressure signal holds new starts. A stop
   requires measured free RAM at or below the reserve.
7. At the RAM reserve, the worker stops started attempts over E at once.
   The queue moves one started attempt when commitments lack room or an
   attempt went over E. Cards are never stopped. XPU work is never SIGKILLed.
8. A run that goes over E and fails doubles E. A successful run teaches its
   peak. A memory stop is a move, not a failure.
9. The kernel catches what one reading can't see. MY-59's kill order makes
   Mycelium jobs its first victims.
10. The change deletes keep's burst and stop-term statistics, the `Contained`
    flag, and the snapshot E for whole cards.

## 1. One class of bug

Four of today's five incidents are one error. Keep (`v7/probe/keep.go`) was
learned from three inputs:
- differences between counters read at different instants;
- division by the time between readings;
- a maximum over the last 24 hours.

v7 then used keep twice: as the admission ceiling (`capacity − keep`) and as
the stop trigger (`free ≤ keep`). So any one measurement artifact withheld
tens of GiB for a day, and it also stopped and killed jobs.

| Incident | Artifact | What keep became |
|---|---|---|
| #2927 | an attempt's own load, read first after loading or behind a failed device read, counted as other owners' burst | 82 GiB of a 121 GiB pool |
| #2930 | the stop term multiplied the fastest growth by the 5 s idle gap | 65 GiB |
| #2934, unified host | a 12.7 s blocked device read, dated at its start, read as 380 GiB/s | about 90 GiB; an attempt 0.39 GiB over its 84 GiB E was killed with about 17 GiB of real room above the reserve |
| #2934, XPU host | a llama.cpp load's 17–24 GiB step on a card read as growth plus burst | 26–29 GiB of each 32 GiB card; a whole-card E fell to 0–14 GiB, and jobs were killed while loading |

Two modelling errors made it worse:
- **A whole card was a number**: the card's reach at grant
  (`v7/plan/room.go:109`). So keep and other programs' momentary use became
  the job's promise, which the worker then enforced.
- **The stop ran on the wrong pools.** It ran on cards, where it protects
  nothing. It was skipped on Linux RAM that reports `Contained`, though
  nothing contains it. The runtime sets `memory.max` only for an opt-in
  limit, and the worker unit delegates memory without a `MemoryMax`. On
  those hosts the worker never stops an attempt over its E.

The fifth incident, #2929, made the machine's liveness wait on a blocking
driver read. The sampler now runs beside the check-in loop. A worker that
starts while the driver is blocked still waits for its first sample; this
note doesn't address that.

**Still live after #2934.** I checked this with a throwaway test on
`21c05d62d` (not committed). The reading that ends a 12.7 s block still
reports keep 74.0 GiB for the load it covers. With no growth at all, it
reports 180.6 GiB if a 14 GiB/s load ran earlier that day. The cause is that
the stop time still includes the reading's own duration
(`v7/probe/probe.go:195`). On that one reading the pool reads short: the
worker kills any attempt over its E, and the queue moves one attempt if a
check-in carries the sample.

Three rounds of fixing keep's inputs (both ends read, the right timestamp,
gap against period) still leave that case open. The fix is to stop learning
keep at all.

## 2. The model

### 2.1 Pools

A pool is one memory with its own free reading:
- **RAM**: one per machine. On a unified machine (Apple silicon, unified
  CUDA) the GPU allocates from RAM and has no pool of its own (MY-29). On the
  shared workstation, capacity is the slice it lends (MY-45, MY-62).
- **Card**: each discrete card. Only GPU programs allocate there.

The two pools differ in one physical fact. When RAM runs out, other
programs and the host suffer. When a card runs out, one allocation fails
inside the program that asked for it, and the host is unaffected. So RAM has
a reserve and a stop, and a card has neither.

| Pool | Free reading | Reserve | Owners' peak | Stop |
|---|---|---|---|---|
| RAM | the OS's available memory | ruled, else 0 | yes | yes |
| Card | the driver's free memory | none | none | none |

### 2.2 How needs land on pools

A variant needs host bytes and, if it has a card, device bytes. The counting
rule measures the same split:

| Machine | RAM gets | Card gets |
|---|---|---|
| any, CPU work | host | — |
| discrete GPU | host (cgroup `anon+shmem+kernel`; macOS `phys_footprint`) | device (NVML, or DRM fdinfo, for this attempt's processes) |
| unified GPU | host + device, as one footprint | — |

**Device placement (2026-12-09).** Use the measured device need (exact recipe,
then sibling work of the same command and environment) when available, or the
declared total `needs.memory_gb` for a first run, or a single card's live reach
when nothing is declared or measured. `min_device_memory_gb` is a hard total
device-memory floor. Compare that need with compatible cards' capacities on each
host. Use one card whenever one can hold it, even if that card is busy.
Otherwise, an opted-in command can use the smallest same-host card set that fits
an even split, rounded up per card. Unified RAM backs a single GPU. Jobs share a
card whenever their pool reservations fit and neither requested
`advanced.exclusive: device`; first runs never take implicit whole-card
exclusivity. Among fits, fill occupied cards and machines first, then pick the
tightest free fit. Reservations, fences and release cover every selected card on
one attempt. Rank, R3 and movable backfill decide what starts beside a fence.

**Shared resident models.** Memory is charged to the process tree that holds
it. That one rule already gives "the model once, plus each job's increment":
- **A job that batches** many inputs through one loaded model is one
  attempt. Its E is the model plus the batch's working set, learned from its
  peak like any job's.
- **A model kept resident** for several jobs lives in one attempt, the
  server. The server's E is the model plus the working set at its largest
  measured concurrency, because per-request memory is allocated inside the
  server's tree. Each job the server serves is charged only its own tree.
  Nothing is counted N times, and no special case is needed.

Several jobs that each load the model really do hold several copies, so they
are charged several copies. v7 offers no way for separate jobs to reach one
server: sidecars live and die with their attempt, and MY-69 removed the
catalog. Section 6 covers whether to add one.

### 2.3 Expected peak E

E is set per attempt and per pool when the attempt is granted, and the
attempt carries it (`Launch.Expected`). E is a reservation for admission,
not a limit: an attempt may use more while the pool has room.

| Source, in order | RAM | Card |
|---|---|---|
| exact-recipe raise (after a proven memory failure: kernel kill, RAM shortage stop, or failed card overshoot) | 2 × max(peak, E), capped at this machine's ceiling when ceiling > peak; past ceiling, the machine is too small | the same, capped at the largest balanced footprint the compatible cards can hold |
| exact-recipe learned | the largest clean peak among the last 20 accepted runs of this frozen recipe on this platform family | the largest balanced device need, measured as the largest assigned card's peak times the number of assigned cards |
| sibling learned | the largest clean peak among the last 20 accepted sibling runs (same command, environment, `run.env`, models, sidecars) on this platform family | the same |
| declared | the typed size (on a unified machine, host + device) | the declared device size (`max(memory_gb, min_device_memory_gb)`) |
| family median | the family's median first-run peak, capped at this machine's live reach | — |
| cold unknown | the pool's live reach | the largest single compatible card's live reach (never sharded, never exclusive) |

An explicit exclusive lease (`advanced.exclusive: device`) excludes other GPU
work on its assigned device(s). On a discrete card its E equals the card's
capacity; on a unified GPU the job still reserves its own RAM E and shares
remaining RAM with CPU work. First runs without `advanced.exclusive: device`
never set `device_exclusive: true`.

### 2.4 Reserve and owners' peak

Keep goes away. RAM gets two numbers in its place; a card gets neither.

- **Reserve R**: the ruled reserve where one exists (the CUDA node's 4 GB,
  MY-48), else 0. R is never measured. It is the line that defines "short"
  (§2.6), and it is the stop's buffer.
- **Owners' peak P**: the most RAM the machine's own programs used in the
  last 24 hours. It is read only while the worker holds no attempt in any
  phase. Its one input is used RAM (capacity − free), so there is nothing to
  attribute and no time to divide by.
  - Each idle moment counts the smaller of two consecutive idle readings.
    So memory that a just-ended attempt is still releasing never counts as
    the owners'.
  - P lives in the worker, on its injected clock, in 24 hourly buckets.
    That is memory v2's owners' window.
  - A machine that is never idle measures no P. Admission then uses the
    owners' live use, which free already includes. P resets when the worker
    restarts, which only lets admission take a little more until the next
    idle pair.

Keep may never again see attempt footprints, growth rates, the time between
readings, a reading's duration, or any device counter.

**Why the reserve is enough for the stop.** While an attempt runs, the
worker reads memory every 200 ms and acts at once. So an attempt past its E
can grow for one stop time before the stop lands: 200 ms plus the reading,
about 0.29 s as measured on the unified host (#2928). At the fastest
measured load, about 14 GiB/s, that is about 4 GiB, and the CUDA node's
4 GB reserve absorbs it.

Where no reserve is ruled, that one stop time lands in the kernel's own
watermark reserve, which the OS's available figure already excludes. Past
that, the kernel's kill order applies (§2.9). OS pressure can hold more
launches before available memory runs out.

### 2.5 Admission (R1, same form)

Each running attempt has:
- a commitment `c = max(E, high-water, footprint)`;
- a hold `h = c − footprint`, never below 0.

An attempt the sample doesn't list yet holds and commits its whole E. Slack
S is then:
- RAM: `S = min(free − R − Σh, capacity − R − P − Σc)`. Free already
  includes the owners' live use, so this equals
  `capacity − R − max(owners now, P) − Σc`. The owners' use never has to be
  computed.
- Card: `S = min(free − Σh, capacity − Σc)`.

A job starts where RAM is not short and E ≤ S on every pool it needs. Before
sending a pending grant's start, the queue checks that the new sample covers
every commitment across every pool (RAM and discrete cards), including that
grant. A release removes its commitment, and the pool reading determines how
much memory is free.
If the current reading still lists the released attempt, placement waits
for the next reading.
After a memory stop, placement waits for a RAM reading newer than the stop's
release evidence. A reading carried beside the release report cannot clear
the hold, which survives a queue restart.
A machine is too small when E > capacity − R − P on RAM, or E > capacity
on a card.
Memory waits report allocatable RAM after attempt commitments. If the
current reading still falls short after crediting all those commitments,
the wait reports that projected capacity and is reevaluated on a fresh
reading. Lending being off is a separate owner hold.

With owners' use steady, S doesn't change while an attempt grows within its
E: its footprint rises as its hold falls. Growth past E and changes in
owners' use can consume room between readings. The queue withholds new
placement and pending starts when the worker's last reading is older than
its check-in period.

The planner already computes `slack = min(free − holds, ceil − commits)`
(`v7/plan/room.go:157`). Only its inputs change: `ceil = capacity − R − P`,
and free less R alone.

### 2.6 The stop (R4)

A new start waits when free ≤ R or the OS reports memory pressure. macOS
reports `warn` or `critical`. Linux reports 50 ms of full memory stall
in its shortest unprivileged PSI window, 2 s. A pressure event can arrive
while tens of GiB are available. Such events can hold starts while measured
RAM and the attempt's reservation govern stops.

When free ≤ R:
- **The worker**, on each 200 ms reading, stops at once every started attempt whose
  last complete reading puts it over its E on RAM. There is no save grace,
  in any tier (MY-59). The stop's reason names the pool, footprint, E, free
  memory and reserve. An attempt whose reading failed isn't judged on that
  reading.
- **The queue**, on each pass, moves one started attempt in stop order when
  RAM commitments lack room or an attempt went over E, unless an attempt on
  that machine is already stopping. At exactly the reserve, a load that has
  grown into its existing reservation can keep running. A grant awaiting
  launch stays pending. Stop order is lowest tier
  first, then most over E, then resumable before non-resumable, then the
  newest. The move uses the move path with its save grace. This path
  protects the owners, and P keeps it rare.

That is the whole stop.
- An attempt within its E is never stopped by the worker.
- An attempt past its E is never stopped while the pool has room. E is a
  reservation, and using free memory harms nobody (MY-63).
- There is no tolerance over E, because a stop already needs a real
  shortage. The unified job from #2934 (0.39 GiB over E, 17 GiB free above
  the reserve) keeps running.

**Cards are never stopped.** An allocation past a card fails inside the
program that made it, and the host is unaffected (memory v2 §5.1). §2.7
covers what a card overshoot teaches.

**"At once" never means SIGKILL for XPU work.** An attempt that holds an
XPU card gets SIGTERM at once, with no save grace, and the worker waits for
it to exit. This is spec §2.5's rule for cooperative XPU work, which the
memory stop bypasses today: `stopTreeLocked` runs an explicit kill before
its XPU check. On the XPU host, a TLB invalidation timeout followed about
21 s after one such SIGKILL. An engine reset followed in the same second as
a SIGTERM exit mid-load (#2936). The cause of either is unknown.

Two parts of the model keep XPU stops rare in the first place:
- No memory stop ever acts on a card.
- A RAM stop needs the job to be over its RAM E while RAM is short.

While a stopped XPU tree is still exiting, Mycelium does nothing more to it.
If RAM truly runs out, the kernel decides.

### 2.7 Learning (R5)

- Exact-recipe learning keys on the frozen execution recipe (project, command,
  arguments, working directory, command environment, sidecars, locked
  environment or registered extension, model snapshots, memory limit,
  isolation, and staged input identities), effective variant, memory layout,
  and pool. Sibling learning keys on the same execution recipe without
  per-piece arguments or input files, so fan-out pieces and repeated runs over
  distinct inputs pack as soon as one sibling is measured, while changing the
  command, environment, `run.env`, or models starts fresh. Size hints,
  submission keys and job IDs leave both keys unchanged.
- **Over E is a fact of the run**: high-water > E. The worker sets it at
  exit for each pool the attempt has an E on, whether or not the attempt
  was stopped.
- An accepted run with every counter read adds its peak to both the exact and
  sibling windows, whether or not it went over E. It clears an older raise for
  that exact recipe, and E returns to the maximum of its clean peaks.
- A proven memory failure (kernel kill, a proven RAM shortage stop at the
  reserve, or a failed run that went over E on a discrete card) raises that
  exact recipe's pool E to 2 × max(peak, E), capped at the machine's pool
  ceiling when that gives the retry strictly more room than what failed. Ordinary
  non-memory command failures on RAM leave RAM E untouched.
- A memory stop is a move (spec §2.5). The job keeps its ID, spends no
  retry, and retries at the raised E if a compatible machine can offer more
  room than the peak that ended it; if its proven peak already exceeds every
  compatible machine's hardware RAM ceiling, the job fails with what to fix
  (MY-75). Other moves leave the memory estimate alone.

RAM ceiling is `capacity − reserve − owners' peak`; live reach is `min(free +
reported attempt footprints − reserve, ceiling)`. The cap is recomputed as
ceilings change. A clean run of another recipe leaves this recipe's raise in
place.

### 2.8 Readings: who, when, missing, slow

- **Who:** the worker's prober reports facts: capacity, free, the OS
  pressure flag, and each attempt's footprint and high-water. The worker
  keeps P and applies the stop.
- **When:** a full sample every check-in period (1 s busy, 5 s idle). While
  any attempt runs, a memory reading every 200 ms (`contract.MemoryPeriod`),
  on every platform. The 200 ms reading also gives card high-water at that
  resolution, which packing now relies on.
- **Missing:**
  - An attempt whose reading fails is not clean, so it teaches no peak. It
    keeps its last high-water and holds the full commitment until a paired
    footprint can be read. It isn't judged over E on that reading.
  - A pool whose free can't be read admits nothing (`no memory reading`).
  - A card whose driver fails offers nothing until the inventory names the
    fault.
- **Slow:** a blocked device read delays the next complete sample and its
  stop decisions. CUDA attempts share one device query. On the unified host,
  the query blocked for 12.7 s during an 84 GiB load. Check-ins carry the last
  finished sample (#2929), flagged when it is too old for admission.
  Nothing divides by time, and a slow reading
  changes neither the reserve nor the owners' peak.
- **Blind spot:** growth past E while a read blocks. No counter sees it on
  unified CUDA, because the per-process device counter is the one that
  blocks. The kernel is the backstop.

### 2.9 The kernel's kill order (MY-59)

Linux kills by `oom_score_adj` when RAM runs out. MY-59 sets lower tiers at
+1000 and production at +500, so Mycelium attempts die before host programs.
The supervisor sets its score before starting the launcher. Every process in
the attempt inherits the score.

## 3. Tests that encode the model

Five scenario tests on the fake clock, through the worker harness and the
planner, replace the per-bug tests. Each test reads as the rule it encodes.

| Test | Asserts | Replaces |
|---|---|---|
| **Loads within E are never stopped** | A unified 121 GiB RAM pool with R 4 GiB. An attempt with E 84 GiB loads at 14 GiB/s, read every 200 ms. One reading blocks for 12.7 s, one comes only after the load, one misses the device part, and an exit frees its memory one reading late. No kill and no queue stop. The reserve and ceiling stay fixed. S stays constant on complete paired readings and may temporarily over-reserve on the incomplete reading. | `TestKeep`, `TestKeepIsOnlyOthersUse`, `TestKeepThroughStartLoadAndExit`, `TestKeepDatesReadingWhenFootprintsRead` |
| **Over E stops only when short** | The same host. An attempt at 84.39 GiB, over its E of 84, runs on with 17 GiB free above R. A second attempt and an owners' rise take free to R. The worker then stops the over-E attempt at once, with a reason naming the pool, footprint, E, free memory and reserve. The attempt within its E is untouched. The job requeues at double, capped at reach. OS pressure alone holds new starts. An XPU attempt gets SIGTERM and is never killed. | `TestMemoryStopOverExpected`, `TestMemoryReadEveryDetectionPeriod`, scenario "a stop over the expected peak retries the job at double" |
| **Cards: whole until measured, then packed, never stopped** | Two 32 GiB cards. A first run holds a card whole (E 32 GiB) and peaks at 17.35 GiB. A learned run with E 17.35 GiB shares a card with a second learned run whose E is at most 14.65 GiB, while other work takes the other card. A footprint at the card's capacity stops nothing. A failed run over its card E doubles it. | `TestCardPoolKeepsNothing`; extends `TestFirstRunTakesAnIdleDiscreteCard` |
| **Owners' peak comes from idle readings only** | An idle machine's owners rise 6 GiB, then fall. An attempt starts, loads and exits, and frees its memory one reading late. P is 6 GiB and never includes the attempt. S = capacity − R − max(owners now, P) − Σc. | the burst halves of the keep tests |
| **GPU placement** | A 40 GiB model uses one card on a unified host with room, or two 32 GiB cards with sharding enabled. An oversized command without sharding waits with the capacity reason. Ranked work fences both cards together. | `TestGPUPlacement` |

These stay:
- learn's window-and-doubling test, extended for §2.7;
- `TestMemoryStopTakesLowestTier`, the queue's path, with the new trigger;
- `TestMemoryKillRecordsTheKernelPeak`;
- `TestBlockedSampleKeepsCheckingIn`;
- the planner's property test, which checks that no start overcommits a
  pool under R1.

Item 3 below adds one Linux runtime test.

## 4. Ranked change list

Ranked by how much of the bug class each item removes. All of them land in
one pass.

1. **Replace keep with R and P.**
   - `contract.Pool` becomes `{Name, CapacityBytes, FreeBytes, ReserveBytes,
     OwnersPeakBytes, Pressure}`. `FreeBytes` is the raw reading.
   - The probe reports raw free and the OS pressure flag.
   - The worker keeps P (about 25 lines, injected clock) and sets it on the
     RAM pool it reports.
   - `newMachine` (`v7/plan/room.go:69`) takes `ceil = capacity − R − P` and
     slack from free − R. `poolCeiling` (`v7/learn/learn.go:347`) changes the
     same way.
   - **Deletes:** `v7/probe/keep.go` (`poolHistory`, 133 lines); in
     `probe.Memory`, the `clock`, the stop time and the per-pool history
     (`v7/probe/probe.go:195`); `Pool.KeepBytes`; and the four keep tests
     plus `TestCardPoolKeepsNothing`.
2. **One stop on every RAM pool, none on cards; delete `Contained`.**
   - Use `Pool.AtReserve()` for stops and `Pool.BlocksStart()` for admission.
   - The worker's `memoryRule` and the queue's `stopForMemory` both check
     the RAM reserve. The worker checks for a started command and a measured
     footprint over E. The queue checks for missing room for commitments or
     a measured overshoot.
   - `watchingMemory` (`v7/worker/worker.go:248`) becomes "any attempt is
     live".
   - **Deletes:** `Pool.Contained`; the `contained` computation
     (`v7/probe/probe.go:199`); and the "keep is 0" stand-ins for "card" in
     all three functions above.
3. **Set MY-59's kill order.**
   - Each Linux attempt tree starts with `oom_score_adj` set: +1000 for
     lower tiers, +500 for production.
   - The queue puts the value on `Launch`, because it knows the tier. The
     supervisor writes it before exec, and children inherit it.
   - Test: read `/proc/PID/oom_score_adj` of a started tree.
4. **XPU work ends only by SIGTERM.**
   - In `stopTreeLocked` and `haltLocked`, a kill request on an attempt
     holding an XPU card becomes SIGTERM now, with no grace, and is never
     escalated.
   - This covers both memory stops and cancellations after their grace,
     which take the same path.
5. **A whole card is the card.**
   - `cardNeed` (`v7/plan/route.go:39`) returns the card's capacity for a
     whole route.
   - `cardFree` checks sharing and the route's minimum free bytes.
   - **Deletes:** `device.reach` and its computation (`v7/plan/room.go`,
     lines 40 and 109–122).
6. **Pick the minimum device width.**
   - `needs.gpu.shardable` opts in a command that can partition work across
     its assigned cards. Card capacity determines width and live slack
     determines which card set fits now.
   - Admission, rank fences, accounting, launch and release use the same
     device set. Preserve all per-card reservations for the life of the
     attempt. Learn the balanced need from the largest measured shard.
   - The single-card admission, alternative and release loops use card sets.
     Legacy positive counts are accepted for compatibility. A device pin
     still names one device.
7. **Over E is a fact of the run.**
   - `peaks` (`v7/worker/attempt.go:849`) sets `OverE` to high-water > E for
     each pool in `Launch.Expected`.
   - `learn.fold` (`v7/learn/learn.go:194`) handles an accepted clean run
     before over E or kernel-killed.
   - **Deletes:** the `attempt.overE` map and its writes.
8. **Readings.**
   - Read memory every 200 ms whenever an attempt runs (covered by item 2).
   - Run one `nvidia-smi --query-compute-apps` per reading for all attempts,
     not one per attempt. #2928 measured about 15% of a core per attempt at
     200 ms.
9. **Docs.**
   - Spec §2.4 item 11 and P5 point to this note.
   - `Cause.Reason` says "reserve" and gives free memory instead of keep.
   - `docs/jobs.md` describes declaring GPU needs and sharding support.
     The embedded consumer skill has a separate editorial update.

Net change: about 200 lines of decision code removed, about 60 added
(an estimate from the functions named above).

## 5. On #2934 and #2935

Five parts fit the model and stay:
- **Cards have no keep, and the stop never acts on a card.**
- **A memory stop requeues** at double instead of failing. It belongs in the
  model: spec §2.5 makes a memory stop a move. A stop over E is a prediction
  error, not a fault in the program, and the doubling and the reach cap
  bound the retries.
- **The stop reason names the pool and the bytes.** It should say
  "reserve" and give free memory.
- **Measured peaks govern packing.** A device declaration determines the
  first grant's width and requested free memory. A measured run teaches
  the charge for later grants.

What they get wrong or leave open:
1. **The RAM stop term stays,** and its stop time includes the reading's
   own duration (`v7/probe/probe.go:195`).
   - On the reading that ends a block, keep is 74.0 GiB, or 180.6 GiB after
     any 14 GiB/s load that day (§1).
   - That reading kills any attempt over its E and can make the queue move
     one attempt. So the unified kill can recur: the reading that first
     shows an attempt at its peak is the one that ends the block.
   - The new test checks the reading after the block, not the blocked
     reading itself. Item 1 removes this case.
2. **"No keep" stands in for "card"** in the worker's stop, its 200 ms loop
   and the queue's stop.
   - A RAM pool with no reserve and no measured burst also has keep 0, so
     it is never stopped.
   - On a host whose RAM reports `Contained` and shows no burst, the 200 ms
     loop is off. Card high-water is then read only every 1–5 s, which
     under-measures card E just as packing starts to rely on it.
   - Items 2 and 8 test the pool kind instead, and run the loop whenever an
     attempt runs.
3. **The memory stop still SIGKILLs XPU work.** Item 4 fixes that.
4. **The reading timestamp moved to after the footprints are read.** That
   is right for computing a rate, but item 1 removes the rate, so the change
   goes away along with `keep.go`.

## 6. Open, and not verified

- **Separate jobs sharing one resident model.** MY-74 asks to "batch the
  model on a single card for multiple jobs". Within one job, batching works
  today and is charged once (§2.2).
  - Letting separate jobs reach one server needs a way to address an
    attempt's server across jobs. That is architecture MY-69 removed, and
    AGENTS forbids restoring v1's.
  - The memory model needs no change for it, and the decision belongs to
    the maintainer.
  - Recommendation: don't build it until in-job batching measurably leaves
    cards idle or pays a load time that matters.
- **Unified counter overlap** (memory v2 probe 0b-1). Whether the 84.39 GiB
  figure counts some pages twice is unknown. Needed: a known-size allocation
  on the unified host, with its footprint compared against the host's drop
  in free memory.
- **Stop time on Macs and the XPU host** is unmeasured. The 0.29 s and
  14 GiB/s figures come from the unified host.
- **xe faults** (#2936, #2379). A two-card start followed a SIGKILL of
  other work, and one card reported a TLB invalidation fence timeout at
  19:58 ET on December 8. Causality remains open. The P2P-DMA lines appear
  at every XPU job start, including single-card jobs. A sharded XPU attempt
  uses the same SIGTERM-only stop path as a single-card attempt.
- **Machines that are never idle** measure no P. If owners' bursts there
  cause stops, the measured remedy is memory v2's owners' hold (R5), which
  v7 lacks. Add it on that evidence, not before.
- **Live checks after the build:**
  - kernel OOM kills of non-Mycelium processes per week should be zero;
  - memory stops per week, split by cause (over E, owners);
  - no `memory_over_expected` while a pool shows room above its reserve.
