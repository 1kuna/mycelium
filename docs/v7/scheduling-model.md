# v7 scheduling and placement model

**Design note, 2026-12-09.** Replaces the accumulated placement and memory
special cases in v7 with one coherent model across `v7/contract`, `v7/learn`,
`v7/plan`, and `v7/core`. Follows [DECISIONS](../DECISIONS.md) (MY-18, MY-26,
MY-30, MY-56, MY-60, MY-63, MY-68, MY-70, MY-74, MY-75, and the
[2026-12-09 GPU placement ruling](../DECISIONS.md#gpu-placement-2026-12-09))
and [v7 memory model](memory-model.md).

## 1. The model

Five rules govern every placement decision:

1. **One pool ledger and explicit exclusivity.** Every memory pool (`ram`, and
   each discrete card; on unified machines device allocations land on `ram`)
   obeys the same admission law (R1): each live attempt carries a fixed expected
   peak `E`, commits `c = max(E, footprint, high_water)`, holds
   `h = c - footprint`, and leaves slack
   `S = min(free - R - Σh, capacity - R - P - Σc)` (reserve `R` and 24-hour
   idle-only owners' peak `P` apply on RAM only). Before delivering any pending
   grant, the queue rechecks `E <= S` across **every pool** of the grant against
   the worker's fresh sample. `device_exclusive` (`Whole`) is true **only** when
   a job explicitly asks for `advanced.exclusive: device` (or a host execution
   lane mandates it), never implicitly for unmeasured first runs.
2. **One memory evidence ladder for every pool.** On each `(platform family,
   pool)`, `E` is taken from the first available level:
   1. *Exact-recipe raise* after a proven memory failure (kernel OOM kill,
      proven RAM shortage stop at the reserve, or a failed run over card `E`),
      doubled to `2 × max(peak, E)` and capped at the machine's pool ceiling
      (`capacity - R - P` on RAM; largest fitting balanced device reach on
      discrete cards) whenever that ceiling gives strictly more room than the
      failed peak. Temporary owner RAM use never turns a capable machine into
      `cant_run_anywhere`, and ordinary non-memory command exits on RAM never
      trigger doubling. A clean accepted run clears the raise.
   2. *Exact-recipe learned window*: max of the last 20 clean accepted peaks of
      the frozen execution + input recipe (`MemoryWork`).
   3. *Sibling learned window*: max of the last 20 clean accepted peaks of
      siblings (`Work`: same project, base command or extension, `run.env`,
      locked environment, sidecars, model snapshots, memory limit, and
      isolation — without per-piece arguments or input files). Fan-out pieces
      and repeated runs on new inputs pack as soon as one sibling is measured,
      while changing the command, environment, `run.env`, or model snapshot
      creates a fresh key so stale evidence never governs a changed recipe.
   4. *Declared size*: `needs.host_memory_gb` / `needs.memory_gb` /
      `needs.min_device_memory_gb` (summed on unified RAM). Declared discrete
      GPU work packs from its very first run without reserving whole cards.
   5. *Platform family median* (RAM only, where the over-peak stop and requeue
      is the safety net): median of first clean peaks on that platform family,
      capped at the machine's live reach so a large node's median never rules
      out a smaller machine of the same family.
   6. *Single-pool live reach*: live free plus reported attempt footprints minus
      reserve, bounded by ceiling. On discrete cards this is the largest single
      compatible card's live reach — respecting driver overhead (e.g. ~40 MiB)
      and never summing across cards so an unmeasured `memory_gb: 0` job never
      shards spuriously and never needs a whole-card special case.
3. **Pack before spreading; single card before sharding.** Physical card
   capacity alone chooses device width (`DeviceWidth`): use one card whenever
   one compatible card can hold the job's device need, even if that card is
   currently busy. Shard across the smallest same-host card set only when the
   need exceeds every single compatible card and the job sets
   `needs.gpu.shardable: true`. Within rank order, the objective minimizes
   `T = wait + setup + duration / success` with the spread evidence rule; ties
   prefer starting now, fewer single-opening conflicts, least scarce machine,
   CPU off card machines, fewer cards (single card before sharded), warm input
   cache, prepared environment, smaller machine, **occupied before empty and
   tightest fit** (both across machines and across cards on one host), then ID.
4. **Fences with provable-finish or movable backfill, and zero starvation.**
   When a higher-ranked head fits a machine's reach but not its current free
   room, its fence holds that room until `t*` (known if awaited holders have
   known ends, else unknown). Lower-ranked work that fits current free room
   backfills past the fence whenever ANY of the following holds:
   - *Room-disjoint*: the head still fits at its start alongside the backfill.
   - *Provably finishes before `t*`*: `t*` is known and the backfill's upper
     bound (`start + setup + min(duration + spread, wall_time [+ save grace])`)
     ends by `t*`.
   - *Movable while a real blocker runs*: the fence still awaits at least one
     non-stopping, non-backfill holder; the backfill is not `production`, has
     fewer than two planned stops (not protected by the two-stop guard), and is
     reclaimable (`resumable`, `preemptible`, or lower tier under a `production`
     head); and if `t*` is known, enough time remains before `t*` that starting
     the backfill is not guaranteed wasted work. The grant records `Backfill:
     true`.

   Once the fence's real blockers finish, the head's next pass immediately
   reclaims any remaining lower-ranked backfill attempts through the one move
   path (`makeRoom`) without waiting for `worthMoving`, enters `releasing`, and
   admits no new movable backfill while releasing — guaranteeing zero
   starvation of the head.
5. **Never stuck (MY-75).** When machines are registered in the fleet, a
   submission that no registered machine can ever statically satisfy (wrong
   target, impossible pin/policy, memory or cores or scratch exceeding every
   compatible machine, unshardable oversized GPU need, or an exact-recipe raise
   already past every machine's capacity) fails at submit (`no_qualified_target`)
   with every independent finding and concrete fix (such as adding a variant,
   enabling `needs.gpu.shardable: true`, or lowering declared memory). Transient
   states (off, silent, lending off, busy, disk below floor, unprobed tools)
   still queue and wait. If an attempt suffers a proven RAM shortage stop whose
   peak already exceeds every compatible machine's hardware RAM ceiling, the
   job fails (`memory_exceeds_fleet`) instead of looping forever.

## 2. How each incident falls out of the model

| Incident | How the model resolves it |
|---|---|
| 1. Whole cards for first runs; fan-out pieces can't learn from siblings | `WholeCard` is deleted. Declared work packs from run 1; unmeasured `memory_gb: 0` pieces take single-card live reach without `device_exclusive`, and once one sibling finishes cleanly, sibling learning (`Work`) packs all remaining pieces several per card. |
| 2. `device_exclusive: true` on non-exclusive jobs | `Whole` is set strictly from explicit `advanced.exclusive: device` (or a lane requiring exclusive GPUs), never from missing measurements. |
| 3. Head-of-line fences stalling small jobs for hours | Movable backfill (`resumable`, `preemptible`, or lower-tier under production) and `wall_time`-bounded jobs run in idle room beside a fenced big job while real blockers hold it; once blockers end, immediate reclamation and no-backfill-while-releasing prevent starvation. |
| 4. Doubled estimates sticking jobs; wrongful stops; stale recipes | Non-memory RAM command failures never double; raises cap at machine ceiling (`capacity - R - P`), not volatile live free; unrecoverable peaks past every machine fail cleanly under MY-75; sibling and exact keys both include `run.env`, locked environment, models, sidecars, and command so changed recipes start fresh. |
| 5. Multi-card bolting / unwanted sharding | `DeviceWidth` uses physical card capacity alone, `tieKey` prefers fewer cards, and packing fills occupied cards/machines before opening empty ones. |
| 6. Idle accounting and advice hiding capacity | `slotFits` uses the same pool+core+card fit as placement, and `advice` evaluates hypothetical discrete GPU routes with real declared or single-card reach instead of `WholeCard`. `IdleSlot` and `VariantAdvice` shapes stay stable for `myce health` (#2987). |
| 7. Pending grant launched after resident grew into its room | `Sample.PoolsRoom` generalizes `RAMRoom` to every pool (RAM and discrete cards) and checks pending `ActStart` directives against the fresh sample before delivery. |
| 8. Unified-pool charging | Host + device needs add on `ram` consistently across `learn`, `plan`, `advice`, and submit-time feasibility, while RAM reserve, idle-only owners' peak, and R4 stops remain unchanged from [memory-model.md](memory-model.md). |

## 3. What this replaces and deletes

- Deletes `contract.WholeCard` (`math.MaxUint64`) and the implicit whole-card
  first-run branch in `v7/learn/learn.go`, `v7/plan/route.go`, and
  `v7/plan/advice.go`.
- Replaces `Sample.RAMRoom` in `v7/contract/model.go` and `v7/core/worker.go`
  with general all-pool `Sample.PoolsRoom`.
- Deletes the duplicated `slotFits` device-only check in `v7/plan/idle.go`,
  reusing `evaluate` and `fit`.
- Replaces `poolCeiling`'s volatile live-free cap on R5 raises in
  `v7/learn/learn.go` with separate static `poolMax` (ceiling) and live
  `poolReach` helpers.
- Replaces overlapping per-bug GPU/memory scenario checks with fake-clock
  scenarios encoding the model end to end.
