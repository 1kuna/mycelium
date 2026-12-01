# Plan: make Mycelium magical, and much smaller

**Audit and plan, 2026-11-30, revised the same day for a smaller target.
Not a ruling and not code.** Direction from the maintainer: 2026-11-29, "i
want mycelium to feel like a natural and very magical experience"
([MY-11](DECISIONS.md#my-11)); 2026-11-30, on the current state, "deterministic rule city
and clunky"; 2026-11-30, "heavily cut down the size of the codebase. getting
rid of tech debt, tests, fallbacks, etc. in favor of just good code that
works properly", with the cuts made "while we make the code smarter"; and
2026-11-30, on this plan's first size budget, "i think we can get everything
to 25% of what it currently is and i think tests can be 70% of the code
volume at most. basically 50,000 lines of code and 37,500 lines of tests.
that's a target not a requirement." Scope: the whole repository, its issues
and how agents work on it.

The diagnosis was measured read-only on 2026-11-30 at main `da17b2347`: the
code, `git log`, the GitHub issue list, one `myce status`, one
`myce efficiency` and one status history read. The size target was measured
at main `944c2f67a`. Line counts cover `internal/myce` and `cmd/myce`.
Figures marked *estimate* or *starting figure* are this plan's, to be
replaced by measurements. Machines are named by role.

## Diagnosis

**Mycelium doesn't decide where work goes. It collects reasons not to run
it.** A job starts on a machine only if about 60 independent yes/no checks
all pass (`AdmissionPredicate` in `admission_decision.go`; the chain is
`placementAllowed` in `production_hold.go`). Each check was added for one
incident and keeps its own saved state. Any one can veto. Nothing in the
scheduler holds the goal the maintainer set, "idle hours while runnable work
waited: about zero" ([MY-52](DECISIONS.md#my-52)), so nothing can overrule a veto that leaves a
machine empty. That goal is measured, in a per-slot idle ledger, and then
only printed.

Five root causes follow from that shape. The incidents are their symptoms.

1. **Vetoes instead of an objective.** About 11,700 lines decide placement.
   About 20,100 explain, trace and report why work waits. When a job stuck,
   the response was a better explanation: open issues are titled
   "Explain…", "Identify…", "Trace…", "Show…". The explanation is also a
   second implementation: `job_hold.go` (682 lines) works the reason out
   again, apart from the scheduler that made the decision.
2. **Waits are states, not timers.** There are 63 kinds of hold (`hold.go`).
   Two places in the code give a hold an expiry. 36 kinds name someone other
   than the queue as the one who clears them, and the queue doesn't tell
   that someone: the hold sits in status until an agent reads it. A job on
   its 13th attempt after 11 hours shows the same line as one that has
   waited a minute.
3. **Settings and predictions are trusted over live readings.** A worker is
   refused all new work when its configured memory budget is zero
   (`workerMemoryHold`, `memory_pools.go`), although zero is what "no fixed
   ceiling" ([MY-63](DECISIONS.md#my-63)) produces. A shared-host backoff clears only on an
   unbroken run of fresh quiet readings (`shared_host_backoff.go`), so a
   gap in the readings holds the job.
4. **New mechanisms land beside old ones, and the old ones stay.**
   Production code was 38,700 lines on 2026-10-20 and is 164,400 today,
   with 199,000 lines of tests. The memory redesign
   ([design-memory-v2.md](design-memory-v2.md)) was approved on 2026-11-27 with 17 files to
   remove or shrink. Three days later 15 are still there, the largest grew
   from 879 to 1,184 lines, and a 920-line "shadow" copy of the new model
   runs beside the old one. A repository trim was asked for on 2026-11-23
   ([#1971](https://github.com/1kuna/mycelium/issues/1971)); production code has grown by 19,000 lines since. Deletion
   waits for "live proof", and live proof waits for a natural event.
5. **The way we work produces the bloat.** In the last 7 days: 312 merged
   pull requests and 502 commits, changing +45,400 / −31,200 production
   lines, all in one Go package of 545 files around one `Queue` object and
   one lock. 226 issues are open, 85 of them opened this week. 56 carry
   `status:needs-live-proof`, at a median age of 20 days. 166 of the 226
   already mention a merged pull request. Their comments total 3.7 MB. The
   docs and skill are 228,000 words.

**The bulk is live, not dead.** A dead-code scan finds 25 unreachable
functions. Functions named for legacy, migration or fallback come to 40 and
816 lines. So no sweep will shrink this code.

### Today's incidents, traced

| Seen on 2026-11-30 | Root cause |
| --- | --- |
| Nine jobs of one kind queued on the shared Mac for up to 11 h 50 m and 13 attempts each, every attempt stopped within seconds for owner latency or memory pressure. Status said "wait; another eligible host can still take it". | 1 and 2. A per-job backoff with no clock, and no step that sends a twice-refused job elsewhere or tells its submitter. Which check kept the 16 GiB and 24 GiB Macs from taking them: **unknown**; status printed only "no ordinary host can admit this work now". |
| The XPU queue host's two cards idle while work waited, booked as "environment". | 1. The ledger records it; nothing acts on it. Progressing or stuck: **unknown**. |
| A job held by `memory_containment_unavailable` on a healthy Linux worker. | 3. The zero-budget check. |
| Jobs "waiting for capacity on an eligible host; next: wait" for 5 h. | 1 and 4. On the unified-memory CUDA node 93.4 GiB was reserved against 30.3 GiB measured, and `myce efficiency` counted 13 waits that "would have fit at measured size". |
| 117 of the 288 attempts stopped in the last 7 days never started their command. | 1 and the control plane: the queue offers, withdraws the launch authorization and places again. |
| The release candidate passed every gate, then took 134 s against 14 s to load at production scale and was rolled back. | 5. The release performance gate runs four synthetic benchmarks once each; none loads production-sized state. Cause of the slow load: **unknown** here. |
| Two full-gate failure waves from parallel merges. | 5. Tests bound to sizes and wording (figures under item 3). |
| Lending can't be turned on; unified-memory Macs carried two reserves. | 4. Steps of the approved memory design that hasn't yet replaced the old model. |
| 24 of 55 current jobs paused by hand. | 2. Agents pause and resume because the queue's own waits don't resolve. |

### The questions asked

- **Rule tables where a measurement should decide.** The 60 admission
  checks; the 63-row hold table and its two side tables; six fixed stop
  graces; 53 duration constants; the memory charge model.
- **Holds that can't clear themselves.** Every operator, storage and
  consumer hold (33 kinds), because nobody is notified. Of the queue's own:
  shared-host backoff, `unknown_observation`, `host_backfill`,
  `launch_capacity`, the checkpoint-target hold, and `waiting_for_builder`
  when no builder starts.
- **Where a person acts and the system could.** Enabling a device after a
  fault quarantine; pausing and resuming to retry staging; `myce resume`
  after a restored checkpoint; choosing among seven ways to take a machine
  out; reading status to learn a job needs something.
- **Duplicates.** Decision and explanation. Two memory models. Three
  checkpoint contracts (`nas`, `local_first`, `local_files`). Six stop
  paths. Six layers that render status (4,400 lines). About 5,600 lines of
  waiting commands and observers in the CLI.
- **What makes changes fragile.** One package, one lock, 82 call sites that
  mutate under it, and tests that read internals.
- **What makes the control plane slow.** Every mutation, including each
  check-in, runs usage accounting, maintenance, the efficiency refresh and
  health detection inside the lock (`updateTransactionMode`, `queue.go`);
  holds of up to 53 s were measured ([#2257](https://github.com/1kuna/mycelium/issues/2257)). A check-in hands a
  machine at most one new job. All 13,250 retained jobs sit in memory for
  55 current ones; one status history read is 1.1 GB. The live cost of
  each: **unmeasured**.
- **What consumers must know.** 19,800 words of skill and references; 63
  top-level spec fields; status that prints per-attempt launch timings and
  a "scarcity [0 1 1 1 0]" vector.

## Size target

**About 50,000 lines of production code and at most 37,500 lines of
tests**, from 164,400 and 199,000. This is the plan's target, in the
maintainer's words "a target not a requirement". The first version of this
plan aimed at 95,000 and 70,000 by replacing and deleting path by path.
That method can't reach the new target.

### Why patches can't get there

- **Cuts are slow against this structure.** The three ground-clearing
  changes of 2026-11-30 ([#2478](https://github.com/1kuna/mycelium/pull/2478), [#2479](https://github.com/1kuna/mycelium/pull/2479), [#2480](https://github.com/1kuna/mycelium/pull/2480)) touch 214 files to
  remove a net 3,161 production lines, 1.9% of the tree. Removing three
  features that no retained job used touched 80 files. The target needs
  114,000 lines gone.
- **Everything hangs off one object.** `*Queue` has 1,263 methods in 225
  files. A stored job has 154 fields, a machine report 109 and a spec 63.
  There are 1,151 struct types and 4,573 serialized fields. One feature is
  a spec field, a record field, a check-in field, a veto, a hold kind, a
  line in three renderers, a flag and their tests, so no feature can be
  rebuilt or removed locally.
- **Derived values are stored.** A job record carries its own waiting
  history and copies of its placement decision; `job_record_codec.go` (415
  lines) exists to de-duplicate those copies on disk. Most of the `Queue`
  struct's 190 lines are caches, revision counters, observers and the
  locks that guard them. Stored derived state needs a codec, a cache, a
  budget and a compatibility rule; computed state needs none.
- **The same product was a quarter of this size five weeks ago.** By the
  file-name rules behind the table below, these subsystems were 45,200
  lines on 2026-10-23, including a Docker runner and a simulator that have
  since been retired ([MY-49](DECISIONS.md#my-49)). What has been ruled since is real scope:
  the shared queue ([MY-40](DECISIONS.md#my-40)), measured memory ([MY-60](DECISIONS.md#my-60)), a kernel
  boundary for jobs ([MY-23](DECISIONS.md#my-23)), lending and freeze ([MY-65](DECISIONS.md#my-65)), live
  upgrades ([MY-55](DECISIONS.md#my-55)) and file transport without a NAS. The target is
  the October size plus those.

### What gets there

Four moves were weighed against the code.

1. **Rebuild each core subsystem small and swap it in whole. This is the
   method.** A rewrite is written in a new package against a stated line
   budget and the scenarios, then replaces the old files in one change.
   The rewrite keeps only facts in stored records (spec, state, attempts,
   accepted files, saves, measurements) and computes the rest when asked.
2. **Split the one package; merge the files.** The structure is already
   collapsed: 628 files in two packages, 549 of them in one, 195 under 100
   lines, with 7,000 lines of file headers and imports. The fix is the
   opposite of collapsing: about twelve small packages with one-way
   imports and about 150 files. It saves about 5,000 lines by itself. Its
   real value is that a subsystem behind a package boundary can be
   swapped.
3. **Delete feature families real use doesn't justify, before rewriting
   them.** The families listed below are 20,000 to 24,000 lines of today's
   code, so this is necessary and not sufficient. The census under item 1
   decides each one.
4. **Scenario-only tests.** This follows from move 1 without separate
   work. The 3,152 test functions compile against the old package's
   internals and are deleted with it. What remains is what was written
   against the product's surface.

### Targets by subsystem

Current figures are by file-name prefix at main `944c2f67a`, rounded to the
hundred. Targets are *estimates* from each subsystem's responsibilities and
its 2026-10-23 size. Test targets are ceilings, not quotas.

| Subsystem | Production now | Tests now | On 2026-10-23 | Production target | Tests target | Method | Item |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Placement, explanation, status, efficiency, alerts | 37,200 | 37,600 | 5,300 | 6,000 | 5,000 | Rewrite and swap | 4 |
| Memory: admission, sampling, containment | 11,800 | 11,300 | 1,100 | 3,500 | 2,500 | Rewrite: the rule into the planner, one sampler per platform | 4, 5 |
| Queue core, API, shared queue | 14,800 | 12,300 | 3,300 | 8,000 | 6,000 | Rewrite and swap | 6 |
| Files, checkpoints, caches, retention | 27,700 | 33,900 | 3,500 | 7,000 | 5,500 | Rewrite and swap | 7 |
| Worker, move path, inventory | 21,000 | 24,300 | 9,200 | 7,500 | 5,500 | Rewrite and swap | 7 |
| Native isolation and custody | 7,900 | 10,500 | 1,200 | 4,500 | 4,000 | Move behind one interface, then delete by the compiler; not rewritten | 7 |
| Environments, extensions, portability | 10,300 | 10,800 | 4,200 | 4,500 | 3,000 | Delete by census, rewrite the rest | 9 |
| Models and services | 3,800 | 4,500 | 2,200 | 2,000 | 1,500 | Delete by census, rewrite the rest | 9 |
| Install, upgrade, membership | 13,300 | 17,400 | 6,800 | 4,000 | 2,500 | Rewrite and swap | 9 |
| CLI | 15,100 | 27,100 | 4,000 | 3,000 | 2,000 | Rewrite as a thin client of the API | 9 |
| Unclassified | 1,400 | 9,200 | 4,500 | 0 | 0 | Delete with the queue core | 6, 8 |
| **Total** | **164,400** | **199,000** | **45,200** | **50,000** | **37,500** | | |

Expected production total after each swap, in the order below: 164,400 now;
129,000 after the planner; 108,000 after files; 96,000 after the CLI; 88,000
after the queue core; 67,000 after the worker; 50,000 after install,
environments and models. The orchestrator checks the total after each swap,
not at the end.

Scripts (4,200 lines of Python and shell, 3,700 of Go), the Python client
and the menu-bar app are outside these counts. Gate scripts shrink with the
tests they run.

**Where the estimate is weakest.** Nothing here has been prototyped. The
planner is the first rewrite and calibrates the rest: if it and its status
view pass 1.25 times their budget, re-estimate every row before starting
the next one. Isolation and files are the least certain rows. Isolation is
platform code with hard-won kernel detail, so it is consolidated, not
rewritten, and cut least.

### Feature families the census decides

Lines are today's production code. Known use is from the read-only queue
backup behind [#2479](https://github.com/1kuna/mycelium/pull/2479): 2,136 complete job records and 12,376 summaries.

| Family | Lines | Known use | Proposed |
| --- | ---: | --- | --- |
| Warm pieces, retry pins, quality tolerance | 2,200 | None in the complete records | Deleted in #2479 |
| Observers, wake harness, profile waits | 2,600 | Duplicates of `myce wait` | One wait ([MY-64](DECISIONS.md#my-64)) |
| Profiles as a second kind of instruction file | 2,100 | [MY-22](DECISIONS.md#my-22) already says one kind | Fold into adapter entries |
| Efficiency report, idle history | 3,700 | Printed, never acted on | One ledger and MY-52's three numbers |
| Request, evidence and observation budgets | 2,800 | Bound the cost of stored derived state | Go when that state is computed |
| Host hygiene collection | 2,200 | Serves the disk floor ([MY-58](DECISIONS.md#my-58)) | One sweep that holds the floor |
| Model snapshots | 900 | 4 of 13,256 jobs in a first read | Census, then the maintainer |
| Output delivery to NAS paths | 1,300 | 6 of 13,256 | Census, then the maintainer |
| Reservations, production leases | 1,000 | Unmeasured; [MY-50](DECISIONS.md#my-50) says nothing is hard-reserved | Census, then the maintainer |
| Catalog models and the model endpoint | Part of 6,400 shared with services | Unmeasured; always-on services are used ([MY-45](DECISIONS.md#my-45)) | Census, then the maintainer |
| Scoped credentials | 800 | Unmeasured | Census, then the maintainer |

The first six are duplicates or internals and go under MY-64. The last five
remove something the [spec](design-proposal.md) promises, so they are the maintainer's
call: one message, after the census, with the counts. The targets assume
model snapshots, NAS output delivery, reservations and leases go. If all
five families stay, the total lands near 53,000 (*estimate*).

## How a rewrite is swapped safely

A rewrite lives in its own package and is not imported by the binary until
its swap. The swap is one change: wire the new package in, delete the old
files, their tests and their doc pages. No flag and no shadow mode. A swap
is one release, and rollback is the previous release ([MY-28](DECISIONS.md#my-28)).

**Seams that don't change in a swap.** The consumer HTTP routes, the worker
protocol, the queue's database tables and the worker's on-disk attempt
records. A rewrite replaces the code between seams. Narrowing a seam (a
dropped field, route or table) is a separate small change before or after,
inside the one-release window [MY-42](DECISIONS.md#my-42) already allows. This is what lets
the new queue serve the previous release's workers, a new worker adopt
attempts the old one started ([MY-55](DECISIONS.md#my-55)), and the old binary reopen state
the new one wrote.

**What must be true to swap.**

1. **Scenarios pass on the old code first, then on the new.** Each
   subsystem's promises are written as scenarios against the old
   implementation before its rewrite is swapped, so they test the product
   and not the rewrite. A difference the rewrite intends is a scenario
   edited in the swap, named in its description.
2. **Replay shows no regression.** The private copy of production state
   loads into the candidate. No job that would start now starts later or
   nowhere, and load time and check-in latency are no worse than the
   deployed build's. Every difference is an improvement or a bug.
3. **The previous-release check passes**: old workers against the new
   queue, new workers adopting old attempts, and the old binary reopening
   the candidate's state (`scripts/upgrade-compat.py`).
4. **For worker-side swaps, one deliberate native probe per machine kind**
   for what a laptop can't show: freeze and thaw, kernel memory
   containment, kill order, device inventory.

**While a subsystem is being rewritten**, its old code takes only fixes for
live failures, and each such fix adds a scenario so the rewrite inherits
it. Rewrites sit in new directories, so they don't collide with each other
or with those fixes. Only swaps serialize.

**The line budget is part of each brief.** A rewrite that passes its budget
by a quarter stops and reports what forced it.

**Delete by the compiler** stays the method for narrowing a seam: remove
the field, flag or type, then fix each compile error by deleting the branch
that used it, never by adapting it.

## The plan

Ten items, keeping their numbers and tracking issues. Items 1, 2, 3 and 10
are in flight and continue; what changes for each is stated. Items 4 to 9
change method from replace-and-delete to rewrite-and-swap. Sizes: S is days
for one worker, M about a week, L longer or several workers. Every item
reports the three numbers from [MY-52](DECISIONS.md#my-52), read from `myce efficiency`, and
its line count, before and after.

### 1. Clear the ground: cuts that need no redesign

[Tracking issue #2464](https://github.com/1kuna/mycelium/issues/2464)

**In flight.** Unreachable functions ([#2477](https://github.com/1kuna/mycelium/pull/2477)) and warm pieces, retry pins
and tolerance overrides ([#2479](https://github.com/1kuna/mycelium/pull/2479)) are gone. The retired queue and worker
paths below the version floor ([#2480](https://github.com/1kuna/mycelium/pull/2480)) are open. Per-command flag sets
merged earlier.

**What changes.**

- Merge #2480 as it is. These cuts shrink what the rewrites must
  reproduce.
- Stop flag and help work on the old CLI. Item 9 replaces it.
- **Widen the census.** From the same read-only backup and the installed
  services' arguments, count real use of every spec field, every HTTP route
  and every command, and fill in the "known use" column of the family
  table above. Post the table on the tracking issue. Unused and
  unprotected families are deleted before their subsystem is rewritten, so
  nobody rewrites them.

**Success.** No branch in the tree asks "is this worker older than the
previous release". Every row of the family table has a count.

**Size** M. **Depends on** nothing.

### 2. Every wait has a clock, and its owner is told

[Tracking issue #2465](https://github.com/1kuna/mycelium/issues/2465)

**In flight.** One "this job avoids this host until T" record replaces
shared-host backoff, staging retry and device-fault retry ([#2478](https://github.com/1kuna/mycelium/pull/2478)).
Pins without a reason are relaxed and blocked jobs' owners are told
([#2474](https://github.com/1kuna/mycelium/pull/2474)). Both are merged.

**What changes.** After #2478, no further hold surgery
in the old code: each behaviour this item set (a wait expires on the clock
alone; after two stops on one host for one cause the job goes elsewhere;
an owner is told once; a fence with a probe clears itself) becomes a
scenario under item 3, and the planner in item 4 carries it as one concept.

**Success.** No queued job older than 10 minutes (*starting figure*) sits in
a queue-owned hold while the idle ledger shows a compatible slot idle. No
job makes a third attempt on a host that stopped it twice for the same
cause. Jobs paused by agents to work around the queue fall from 24 toward 0.

**Size** S–M. **Depends on** nothing.

### 3. The two checks: scenario fixture and production replay

[Tracking issue #2466](https://github.com/1kuna/mycelium/issues/2466)

**In flight.** [#2481](https://github.com/1kuna/mycelium/pull/2481) adds 32 fake-clock scenarios over the real queue
API and replaces the synthetic release benchmarks with a replay of a
private backup that compares startup, check-in latency and first offers.

**What changes.** Merge #2481 as it is, then three additions. Everything
after this item is gated on them.

- **Scenarios name no implementation type.** `scenario_test.go` sits in the
  core package and builds `Machine`, `Checkin` and `Spec` values from its
  types, so it can only test that package. Move the scenarios to their own
  package. They reach the product through three things: an HTTP handler, a
  clock and a tick. They send and read JSON. The same files then run
  against the old core and each replacement.
- **A worker fixture.** One real worker and real commands on a laptop
  through `myce dev`, asserting on what a consumer sees: the command ran,
  its files came back, a save moved, a stop released the machine. The
  queue fixture uses a worker double, so nothing yet covers the worker,
  the move path or the worker's side of files.
- **Promise lists.** For each subsystem, list what a user, agent or
  program relies on and write a scenario for each on the old code, in swap
  order: placement, waits and memory first.

Replay and the release gate stay as built. The live-proof backlog is closed
as already planned: each issue gets one replay pass or one deliberate
probe, then closes or becomes the fix.

**Test rule of thumb** ([MY-04](DECISIONS.md#my-04), [MY-53](DECISIONS.md#my-53)). Kept: scenarios, table tests of
pure functions, security invariants ([MY-23](DECISIONS.md#my-23)) and the previous-release
check. Everything else goes with the code it was written against.

**Success.** A candidate that loads production state more than 1.5× slower
than the deployed build (*starting figure*) fails before deploy. The
scenario package imports nothing from the core package. No open issue in a
"merged, waiting for an event" state.

**Size** M. **Depends on** nothing. Items 4–9 are checked with it.

### 4. The planner: one function places, sizes and explains

[Tracking issue #2467](https://github.com/1kuna/mycelium/issues/2467)

**Problem.** Root causes 1 and 3. This is the main move and the first swap.

**Change and method.** Rewrite and swap. Old code replaced: placement
(14,900 lines), explanation and status (22,300) and the deciding half of
memory (about 5,000).

1. Write `place(snapshot) → plan` in a new package as a pure function: no
   lock, no I/O, injected clock. A snapshot is machines with their live
   measurements, jobs with their learned sizes, policy and avoid-until
   records. A plan is the starts, the moves, and one reason for each job
   it can't place.
2. Hard facts veto: the software has no variant for that OS, architecture
   or backend; the device is physically too small for the job's measured
   peak; the host can't meet the job's isolation; a declared hard
   requirement with its reason; an off-limits or departed host; the disk
   floor ([MY-58](DECISIONS.md#my-58)); a ruled slice ([MY-45](DECISIONS.md#my-45), [MY-48](DECISIONS.md#my-48), [MY-62](DECISIONS.md#my-62)).
   Everything else orders: tier, fairness, scarce-host value, interruption
   risk, measured speed, warm caches, owner presence, avoid-until records.
3. Memory admission is the approved design's rule ([MY-60](DECISIONS.md#my-60)) and nothing
   else: measured free memory less its margin against the job's learned
   size. There is no second model to cut over from, so item 5's probes run
   before this swap.
4. The plan fills every free slot in one pass.
5. The old queue builds the snapshot and applies the plan through a small
   adapter that item 6 deletes. In the swap, delete the admission chain,
   `job_hold.go`, the `admission_*` files, the hold tables, the charge
   model and its shadow, the six status layers and the efficiency report.
   Status prints the plan's reason through one renderer. Hold kinds go
   from 63 to about 8: starting soon, waiting for memory, preparing,
   waiting on upstream, paused by you, needs you, needs the machine's
   owner, can't run anywhere. The skill's waiting page changes in the same
   change.

**Budget** (*estimate*; the placement row plus 1,000 of the memory row):
planner with the memory rule 3,500; status view, page and wait reasons
1,500; fairness and usage 800; idle ledger and the three numbers 600;
health alerts 600.

**Success.** MY-52's first number: card-hours idle while compatible work
waited stay under 1% of slot-hours over a non-production week, and no slot
idles beside compatible queued work longer than one check-in plus one
launch (*starting figure* 60 s). At most 12 checks can veto. Reserved ÷
measured memory at most 1.2 on every host (3.1 on the unified-memory CUDA
node today). Status and the scheduler can't disagree, because there is one
source.

**Size** L. **Depends on** 3. The package can be written now; the swap
waits for item 3's additions and item 5's probes.

### 5. Memory: probes, one sampler, one containment path

[Tracking issue #2468](https://github.com/1kuna/mycelium/issues/2468)

**Problem.** Root causes 3 and 4. The first version of this plan cut over
platform by platform beside the old model. With the planner carrying the
only rule, what remains is the worker's half.

**Change and method.**

- **Now:** run the approved design's probes on purpose, once per machine
  kind (macOS, Linux CPU, discrete XPU, unified CUDA), with live physical
  RAM ([#2382](https://github.com/1kuna/mycelium/issues/2382)) and one reserve per unified host ([#2452](https://github.com/1kuna/mycelium/issues/2452)). A
  failed probe is fixed in the worker's containment, never by a second
  admission model.
- **With the worker rewrite (item 7):** one sampler per platform reports
  free memory and each attempt's footprint; one containment path stops an
  attempt that outgrows its expected peak inside the reserve
  ([MY-59](DECISIONS.md#my-59)). The sampling and containment files become about 2,500
  lines.
- Sizes leave the documented surface ([#2361](https://github.com/1kuna/mycelium/issues/2361), [#2385](https://github.com/1kuna/mycelium/issues/2385)): a first run
  starts at its floor and grows.

Lending turns on per platform once its stop time is measured.

**Success.** Zero "would have fit at measured size" waits. Lending on for
the Macs.

**Size** M. **Depends on** nothing for the probes; 7 for the sampler.

### 6. Queue core: facts in, everything else computed

[Tracking issue #2469](https://github.com/1kuna/mycelium/issues/2469) ·
[design](design-queue-core.md)

**Problem.** Check-ins and submits queue behind one lock that also does
bookkeeping; one job per check-in; all history in memory; 41% of stopped
attempts never started; 1,263 methods on one object.

**Change and method.** Rewrite and swap, after the planner and files
swaps have removed most of what hangs off `Queue`. Old code replaced:
`queue.go`, persistence, HTTP, check-in, records and codec, timing, the
writer-class lock and the shared-queue files (14,800 lines).

- A store with short transactions over the existing tables, on SQLite and
  on the shipped stages of the shared-queue design ([MY-40](DECISIONS.md#my-40)). It adds no
  storage and advances no stage.
- A job row holds facts. Waiting history, findings, ledgers and timing
  are computed from facts and the plan when status asks.
- The plan is computed off the lock when state changes. A check-in records
  the report and hands the machine all of its planned jobs.
- Only current jobs and machines load at startup; history pages from the
  database.
- Bookkeeping reads committed state in the background.

**Budget** (*estimate*): store 2,500; job lifecycle, attempts, loss and
retry, pieces and dependencies 2,500; API, auth and wait 2,000; policy,
maintenance and upgrade orchestration 1,000.

**Success.** Check-in p99 under 250 ms and submit p99 under 1 s (*starting
figures*), in replay and live. Restart to first offer no slower than the
deployed build at production scale. An idle machine with N fitting queued
jobs starts all N within two check-ins. Never-started attempts under 5% of
stopped attempts.

**Size** L. **Depends on** 4, 7 (files) and 3.

### 7. Files, then the worker: one store, one move

[Tracking issue #2470](https://github.com/1kuna/mycelium/issues/2470)

**Problem.** Six stop paths with their own graces, seven ways to take a
machine out, three checkpoint contracts, and files that travel by NAS
path, file store or spool depending on the job. 28 attempt-hours were
burned by stops in the last 7 days.

**Change and method.** Two rewrites that swap separately. The work
already merged toward [design-seamless-membership.md](design-seamless-membership.md) defines the
behaviour; the rewrites keep it and drop the paths it replaced.

**7a. Files** (27,700 lines to 7,000). One content-addressed store with
verified, resumable transfer. Inputs are copied to local disk
([MY-36](DECISIONS.md#my-36)). A save is one monotonic generation accepted by the queue;
there is one checkpoint contract. The NAS is a mirror written from the
store. One sweep holds retention ([MY-47](DECISIONS.md#my-47)) and the disk floor
([MY-58](DECISIONS.md#my-58)). *Budget:* store and transfer 2,000; inputs and caches
1,500; checkpoints 1,200; results 800; the sweep 1,000; mirror 500.

**7b. Worker, move path, isolation** (28,900 lines to 12,000). One loop
that reports and runs exact attempts; one launch path; one move: freeze,
ask a saving job to save at background priority, wait its measured save
time, upload after exit, requeue with an avoid-until record. Owner return,
sleep, leave, preemption, scarce-host yield, critical upgrade and memory
stop all call it. Isolation is not rewritten: it moves behind one
interface (launch, stop, adopt), then loses by the compiler what nothing
calls. Its invariant tests stay ([MY-23](DECISIONS.md#my-23)). *Budget:* loop and reports
1,200; launch, logs and completion 2,000; the move 1,200; recovery and
adoption 1,200; inventory and device health 1,900; isolation 4,500.

**Success.** The maintainer's scenario, run natively: a long job on a
laptop, the owner returns, the job finishes elsewhere having lost at most
one save interval, and the owner has the CPU and GPU back within a second.
Attempt-hours burned by stops of saving jobs fall toward zero. One
checkpoint contract and one stop path in the tree.

**Size** L each. **Depends on** 3's worker fixture and 1's census; 7a
before 6, 7b after it.

### 8. Finish the test cut

[Tracking issue #2471](https://github.com/1kuna/mycelium/issues/2471)

**Change.** Each swap deletes its subsystem's old tests, so little is left
here: delete the unclassified test files (9,200 lines), confirm every
remaining test is a scenario, a table test of a pure function, a security
invariant or the previous-release check, and measure the gate.

**Success.** Tests at or under 37,500 lines. Full gate under 15 minutes on
the gate host (*starting figure*). A change to sizing policy edits the
fixture, not a list of test files.

**Size** S. **Depends on** 4, 6, 7 and 9.

### 9. The edges: CLI, install, environments, models

[Tracking issue #2472](https://github.com/1kuna/mycelium/issues/2472)

**Problem.** 19,800 words of skill, 63 spec fields, 43 top-level commands,
a 2,276-line operations runbook, and status that prints internals.

**Change and method.** Four rewrites, each swapped on its own.

- **CLI** (15,100 to 3,000). A thin client: a command parses its own
  flags, calls one route and prints. One `myce wait`. Profiles fold into
  adapter entries. It talks to the existing routes, so it can start once
  the census is posted and swap at any release.
- **Install, upgrade, membership** (13,300 to 4,000). One install that
  detects the machine and asks nothing it can measure; `myce join` is one
  pasted line; live binary replacement ([MY-55](DECISIONS.md#my-55)) and one fleet upgrade
  command ([MY-21](DECISIONS.md#my-21)).
- **Environments and extensions** (10,300 to 4,500). uv, Pixi and npm
  locks; one instruction file kind; qualification; portability advice.
- **Models and services** (3,800 to 2,000). Scope set by the census.

Default status is state, one sentence and one action; the rest sits behind
`--history` ([#2350](https://github.com/1kuna/mycelium/issues/2350)). The documented spec is command, outputs, inputs,
lock file, class or deadline, and accepted backends; the rest are defaults
under `advanced`. Skill pages change in the same change as the surface
they describe, as AGENTS.md requires.

**Success.** MY-52's second number: zero jobs naming a machine without a
software reason, by `scripts/audit-host-pins.py`. An agent given only
`SKILL.md` submits a job that runs on three or more machine kinds without
opening a reference. Skill and references under 6,000 words.

**Size** L in four M parts. **Depends on** 1's census; 3 for each swap.

### 10. Repository, docs and backlog diet

[Tracking issue #2473](https://github.com/1kuna/mycelium/issues/2473)

**Problem.** Root cause 5.

**In flight and unchanged.** Internals pages and shipped designs are
deleted and main CI is reduced ([#2476](https://github.com/1kuna/mycelium/pull/2476), [#2482](https://github.com/1kuna/mycelium/pull/2482)). Continue: one
tracking issue per item; close what an item supersedes; six labels; issue
bodies kept current. Each swap deletes the doc pages of the code it
removes, and each design doc goes when its item ships.

**Cut:** open issues to at most 50; docs and skill from 228,000 words to
under 80,000 (*starting figure*).

**Size** M. **Depends on** nothing; repeat at the end.

## Order of work

Nothing changes for the release now rolling out: this revision is a
document, and the first swap ships no earlier than the release after item
3's additions merge. One swap per release, and at most one release a day
([MY-66](DECISIONS.md#my-66)).

| Step | Work | Starts when |
| --- | --- | --- |
| 0 | Items 1, 2, 3 and 10 as in flight | Running |
| 1 | Item 3's additions: scenarios behind the seam, the worker fixture, promise lists for placement, waits and memory | Now |
| 1 | Item 4: write the planner package | Now |
| 1 | Item 1: the wider census | Now |
| 1 | Item 5: the memory probes | When each machine kind is idle |
| 2 | **Swap the planner** (item 4) | Steps 0 and 1 merged |
| 2 | Write files (7a) and the CLI (9) | Census posted |
| 3 | **Swap files**, then **swap the CLI** | Their scenarios pass on old and new |
| 4 | Write and **swap the queue core** (item 6) | Planner and files swapped |
| 5 | Write and **swap the worker**; consolidate isolation (7b, 5) | Queue core swapped |
| 6 | Install, environments, models (9); final test and docs sweep (8, 10) | Worker swapped |

## Not settled by this plan

- Which check excluded the other Macs for the nine stuck jobs.
- The cause of the 134 s load.
- The live cost of one offer per check-in and of in-lock bookkeeping.
- Whether the XPU cards' "environment" idle time was progress or a stall.
- Real use of each feature family beyond the three already removed. The
  census answers it, and five families then need the maintainer's answer.
- Whether the previous-release check accepts job rows that no longer
  carry derived fields. If the old binary needs one, that field stays one
  more release.
- Stop time on platforms the kernel doesn't contain (design probe 0b-2),
  which sets when lending can turn on.
- Every target line count. The planner swap is the first measurement.
