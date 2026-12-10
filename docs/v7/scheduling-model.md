# v7 scheduling and placement

The queue evaluates a consistent snapshot with an injected clock. It decides
rank, memory, placement, release and idle accounting in one pass. Workers
recheck custody and current memory before launching a grant. [v7 spec](spec.md#24-placement-never-stuck-one-estimate-one-objective)

## Admission

1. Take production first, then interactive, then the remaining policy tiers.
   Within each class band, keep the configured tier order, project weight,
   recent use, pipeline stage, front, deadline and queue age. Production
   can take room from interactive work. [MY-56 and MY-70](../DECISIONS.md#my-56)
2. Charge each attempt's expected peak to every pool it uses. Host and device
   demand add on unified RAM. Discrete cards have individual ledgers, and a
   guest lane can add a RAM pool backed by host RAM. An exclusive request or
   a lane that requires exclusive device access holds its devices whole.
   Stamp the chosen device set and charge into the grant. [Memory model](memory-model.md)
3. Estimate each pool from an exact-recipe raise after demonstrated memory
   failure, then clean exact history, clean sibling history, declared
   first-run size, the RAM family median or live reach. For an unknown
   discrete GPU peak, compute reach separately for each candidate from its
   measured free memory and the footprints of attempts that would release.
   This fits a cold job to a card's usable bytes without an exclusive grant.
   Siblings share
   the base execution recipe, including the command, environment, model
   snapshots, sidecars and isolation. Piece arguments and frozen inputs
   belong in the exact key. The queue reconstructs sibling keys from
   retained submissions when it opens. [Learning](memory-model.md#learning)
4. On each host, use one compatible card when its capacity can hold the
   device demand. A busy card keeps that width. A command that opts in can
   split an oversized model evenly across the smallest fitting card set.
   The device width, per-card charge and host charge are known before the
   grant. [GPU placement ruling](../DECISIONS.md#gpu-placement-2026-12-09)
5. Among routes in rank order, minimize expected completion time using wait,
   setup and duration divided by success rate. A tie prefers an immediate
   start, fewer conflicts with jobs that have one opening, a less scarce
   machine, CPU work off GPU hosts, fewer cards, cached inputs, a prepared
   environment and a smaller host. Pack occupied hosts and cards by tightest
   fit before opening equivalent empty ones. [Placement objective](spec.md#24-placement-never-stuck-one-estimate-one-objective)

## Waiting and release

For a GPU job that shares its environment cache, the worker builds missing
main and sidecar recipes by environment key before the job can get a grant.
The ranked plan picks a compatible worker. The worker builds one recipe at
a time at background priority using uncommitted host RAM and the normal
disk floor and cache protections. While the recipe builds, the job has no
attempt, device charge or fence and cannot ask a running job to yield. A
grant only opens cached recipes. If one has disappeared, the worker returns
the grant so placement can try again.

Job status names the worker and whether its environment is pending, building,
ready or failed. `myce health` counts those waiting jobs by worker. Input
staging, device qualification and attempt-private environments still run in
the attempt because they depend on that attempt's inputs, device or custody.
Eligible ephemeral Python locks go through the same preparation path.
The worker verifies uv's public wheel resolution before publishing the cache.
If admission fails, the worker prepares the environment inside the attempt.
When a view needs a full copy, the worker reserves space above the disk floor
and reports the measured demand so later grants can account for it.

A head fences the room it needs at its earliest estimated start only if the
current readings show a fit after the required releases. A route that
needs more usable memory waits for a capacity change. Backfill
leaves that room available, fits within the forecast using a declared
execution limit and known setup, or can release room through the move path.
A movable borrower is resumable or explicitly preemptible and must still be
eligible for planned stops. Once ordinary blockers clear, the head reclaims
the borrowers and waits for their exact release. Releasing capacity can
still admit disjoint work. Learned duration forecasts inform routing and the
head's estimated start. A backfill job's enforced wall limit supplies its
own execution bound.

Interactive work uses production's release path against lower tiers.
Disjoint batch work keeps running beside an open-ended server. When a batch
job can run only after an interactive resident yields, the server gets at
least one control window and its estimated move cost when that is known.
The queue then records a turn for the batch job and asks the server to save
or exit. The turn survives a queue restart and protects that batch attempt
from another interactive displacement. Production may still make room.
The server returns to normal interactive priority when the batch attempt
releases. [MY-76](../DECISIONS.md#my-76)

Every wait names who can clear it. A registered fleet with no statically
compatible route returns an actionable submission error. Temporary
occupancy, lending, health and room produce a wait. If a confirmed RAM stop
already measured a peak at or above every compatible machine's hardware
ceiling, the job fails with `memory_exceeds_fleet`. The idle ledger uses the
same pool, core and device fit as placement, and retains the slots,
opportunities and misses consumed by `myce health`.

## Verification

The fake-clock scenarios exercise a 15-piece XPU job that learns after one
piece and then runs three pieces per card, safe backfill and exact release,
single-card packing and minimum-width sharding, and an interactive server
that makes room and gives a batch job its turn. The planner checks rank and
resource invariants, and the scenarios cover fresh grant admission and
memory failure attribution. [Scenario tests](../../v7/scenario/scheduling_model_test.go)
