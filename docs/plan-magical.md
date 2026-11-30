# Plan: make Mycelium magical, and much smaller

**Audit and plan, 2026-11-30. Not a ruling and not code.** Direction from
the maintainer: 2026-11-29, "i want mycelium to feel like a natural and very
magical experience" ([MY-11](DECISIONS.md#my-11)); 2026-11-30, on the current state,
"deterministic rule city and clunky"; and 2026-11-30, "heavily cut down the
size of the codebase. getting rid of tech debt, tests, fallbacks, etc. in
favor of just good code that works properly", with the cuts made "while we
make the code smarter". Scope: the whole repository, its issues and how
agents work on it.

Everything below was measured read-only on 2026-11-30 at main `da17b2347`:
the code, `git log`, the GitHub issue list, one `myce status`, one
`myce efficiency` and one status history read. Line counts cover
`internal/myce` and `cmd/myce`. Figures marked *estimate* or *starting
figure* are this audit's, to be replaced by measurements. Machines are named
by role.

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
   Production code was 38,700 lines on 2026-10-20 and is 163,700 today,
   with 198,400 lines of tests. The memory redesign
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
816 lines. So no sweep will shrink this code. It shrinks only when two paths
that do the same job become one, and that is also what makes it smarter.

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
  waiting commands and observers in the CLI. One flag set shared by every
  command: `myce submit --help` lists 110 flags, `myce join` 109.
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

## Size budget

Target: production code from 163,700 lines to about 95,000, and tests from
198,400 to about 70,000. Targets are *estimates* from the sizes of the
paths each item removes; memory uses the approved design's own figure.

| Subsystem | Production now | Tests now | Target | The one correct path | Item |
| --- | ---: | ---: | ---: | --- | --- |
| Files, checkpoints, caches, retention | 26,700 | 31,300 | 14,000 | One verified file store on local disk; the NAS is an asynchronous mirror; one checkpoint helper; one retention sweep | 7 |
| Queue core, API, CLI plumbing | 24,400 | 28,800 | 16,000 | Short transactions; bookkeeping reads committed state in the background; one waiting command | 6 |
| Worker, attempts, native isolation, custody | 23,600 | 28,100 | 15,000 | One launch path and one stop path per attempt | 7 |
| Explaining and observing | 20,100 | 14,900 | 7,000 | Status prints the planner's own answer; one renderer; one idle ledger | 4 |
| Install, upgrade, membership | 15,300 | 20,200 | 8,000 | One install that detects the machine; `fleet upgrade` only; previous release only | 1, 9 |
| Environments, extensions, portability | 15,200 | 16,600 | 11,000 | Set after the usage census | 1, 8 |
| Placement | 11,700 | 13,100 | 6,000 | One pure function: hard facts veto, the rest orders | 4 |
| Memory | 11,400 | 10,600 | 6,700 | Admit on measured free memory | 5 |
| Models and services | 6,500 | 7,500 | 5,000 | Set after the usage census | 1 |
| Everything else | 8,700 | 27,300 | 6,000 | | 8 |

### How a cut is made safe

Two checks, built once in item 3, replace per-change proof:

- **Scenarios.** A behaviour a user, agent or program relies on has one
  scenario test: a named fleet, a submitted job, the clock advanced, and an
  assertion on where it ran, what its submitter was told and which files
  came back. Before deleting a path's old tests, break the behaviour on
  purpose once and see a scenario fail. If none fails, write the scenario
  first.
- **Replay.** A private copy of the live queue state is loaded into the
  candidate. It reports load time, check-in latency and where each waiting
  job would start, beside the deployed build's answer. A cut is safe when
  every difference is an improvement.

Three methods do the cutting:

- **Replace and delete in one release.** Pick the surviving path, move
  every caller to it, delete the others, their tests and their docs in the
  same change. No shadow mode outlives one release.
- **Delete by the compiler.** Remove the field, flag or type first, then
  fix each compile error by deleting the branch that used it, never by
  adapting it.
- **Delete by absence.** A field, flag or command that no retained job and
  no installed service uses, and no ruling protects, goes with its code.

## The plan

Ten items, in order. Sizes: S is days for one worker, M about a week, L
longer or several workers. While an item is in flight, fixes to the code it
deletes are folded into it, not merged beside it. Every item reports the
same three numbers from [MY-52](DECISIONS.md#my-52), read from `myce efficiency`, and its
line count, before and after.

### 1. Clear the ground: cuts that need no redesign

[Tracking issue #2464](https://github.com/1kuna/mycelium/issues/2464)

**Problem.** Old-version support, unused features and one shared flag set
sit in every path the later items must rewrite.

**Change and method.**

- **Version floor** ([MY-03](DECISIONS.md#my-03), [MY-42](DECISIONS.md#my-42)). Confirm from `myce status` that
  every machine runs the current or previous release. Then delete, by the
  compiler: `legacy_state.go` (110), `legacy_model_custody.go` (89),
  `storage_compat.go` (120), `memory_pressure_compat.go` (201), the 40
  legacy-, migration- and fallback-named functions (816 lines), the
  startup migrations in `openQueue`, and the worker capability gates that
  only tell old workers from new. Cut `scripts/upgrade-compat.py` (699) to
  the previous release.
- **Usage census.** Count, in the queue database, which spec fields any
  retained job set; count which flags any installed service passes. A first
  read of the status history shows `warm_pieces`, `retry_pin`,
  `resume_compatibility`, `quality_tolerance`, `storage_protocol` and
  `memory_limit_gb` in none of 13,256 retained jobs, and `model_snapshots`
  (4), `output_delivery` (6) and `portable` (2) in a handful. That read can
  omit fields, so the database count decides. Unused and unprotected goes:
  warm pieces alone is 1,173 lines, 850 of tests and a 587-line design doc;
  retry pins 415. The web status page and npm environments stay (ruled).
- **Flags** ([#2436](https://github.com/1kuna/mycelium/issues/2436)). Give each command its own flag set. Delete sizing
  flags a machine can measure. Hide internal commands.
- **Dead code.** Delete the 25 unreachable functions.

**Cut** (*estimate*): 6,000–9,000 production lines, about 6,000 test lines,
and `myce join` from 109 flags to under 10.

**Success.** No branch in the tree asks "is this worker older than the
previous release". `myce submit --help` under 25 flags. The gate passes
unchanged.

**Size** M. **Depends on** nothing.

### 2. Every wait has a clock, and its owner is told

[Tracking issue #2465](https://github.com/1kuna/mycelium/issues/2465)

**Problem.** Root cause 2: nine jobs at up to 13 attempts on one host; a
healthy worker refused by a zero budget; 24 jobs paused by hand.

**Change and method.**

- Delete the budget test in `workerMemoryHold`. A worker reporting live
  free memory takes work.
- Add one record, "this job avoids this host until T". T comes from the
  measurement that caused it, doubles on a repeat and passes on the clock
  alone. Move shared-host backoff, staging-host retry and device-fault
  retry onto it one at a time, deleting each one's own state and file
  (`shared_host_backoff.go` 136, `staging_host_retry.go` 124,
  `device_fault_retry.go` 212).
- After two stops on one host for the same cause, the job goes to another
  compatible host. With none, its submitter is told once what would make
  it portable ([#2292](https://github.com/1kuna/mycelium/issues/2292)).
- A hold the queue doesn't own is sent to its owner once, through the
  channel that already delivers results and wakes, with its one action.
- A fence that has a probe (a quarantined device, a lost mount) re-probes
  and clears itself.

**Cut** (*estimate*): about 400 production lines and the hold kinds that
go with them. The gain here is behaviour.

**Success.** No queued job older than 10 minutes (*starting figure*) sits in
a queue-owned hold while the idle ledger shows a compatible slot idle. No
job makes a third attempt on a host that stopped it twice for the same
cause. Jobs paused by agents to work around the queue fall from 24 toward 0.

**Size** S–M. **Depends on** nothing.

### 3. The two checks: scenario fixture and production replay

[Tracking issue #2466](https://github.com/1kuna/mycelium/issues/2466)

**Problem.** Root causes 4 and 5. Nothing lets a worker delete a path and
know within minutes that the product still works. So tests accumulate (more
test code than product code), and deletions wait on live proof.

- 769 test files in the core package, and 3,142 test functions overall.
- 294 of those files read the queue's internal state directly (1,528
  references); 355 assertions match the wording of a reason; 310 literal
  memory sizes, 334 hand-built check-ins and 181 hand-built machines stand
  behind one shared constructor; 367 real sleeps or timeouts; the core
  package nears Go's one-hour limit ([#2271](https://github.com/1kuna/mycelium/issues/2271)).
- 56 issues wait a median of 20 days for a natural event.

**Change and method.**

- **Fixture.** One builder for a fleet by role with relative sizes, on the
  fake clock and the real API, exposing only what a consumer or operator
  can see. Write the first 30 or so scenarios from the skill's own
  promises: submit without sizes, run anywhere, save and move, wait,
  result, cancel, a machine leaving, a production job arriving.
- **Replay.** One command, as described under "How a cut is made safe".
  The state copy stays on private hosts and never enters this repository.
  The release runs it in place of the four synthetic benchmarks.
- **Close the backlog.** Each of the 56 live-proof issues gets one replay
  pass, or one deliberate probe where real hardware is the point (kernel
  kill order, mounts, driver faults). It then closes with that evidence or
  becomes the fix. Delete the `status:needs-live-proof` label and the
  standing checklist ([#1979](https://github.com/1kuna/mycelium/issues/1979)). From then on an issue closes on merge plus
  replay, and a live regression is a new bug.
- **Test rule of thumb** ([MY-04](DECISIONS.md#my-04), [MY-53](DECISIONS.md#my-53)). Kept: scenarios, security
  invariants ([MY-23](DECISIONS.md#my-23)), the previous-release wire check, and an incident
  test only where no scenario shows that behaviour. Deleted with their
  subsystem: tests that read internal state, match wording, or replay an
  incident through a mechanism that no longer exists.

**Cut.** None yet; this item adds about 3,000 lines so that items 4–8 can
remove about 130,000 lines of tests. It removes 56 issues and one label.

**Success.** A candidate that loads production state more than 1.5× slower
than the deployed build (*starting figure*) fails before deploy. No open
issue in a "merged, waiting for an event" state. Median time from merge to
closed issue under one day.

**Size** M. **Depends on** nothing. Items 4–8 are checked with it.

### 4. One placement function: hard facts veto, everything else orders

[Tracking issue #2467](https://github.com/1kuna/mycelium/issues/2467)

**Problem.** Root cause 1. This is the main move.

**Change and method.**

1. Write `place(snapshot) → plan` as a pure function beside the old chain:
   no lock, no I/O, injected clock.
2. In one sitting, sort each of the 60 checks into one of three: a hard
   fact, an ordering, or gone. Hard facts: the software has no variant for
   that OS, architecture or backend; the device is physically too small
   for the job's measured peak; the host can't meet the job's isolation; a
   declared hard requirement with its reason; an off-limits or departed
   host; the disk floor ([MY-58](DECISIONS.md#my-58)); a ruled slice ([MY-45](DECISIONS.md#my-45), [MY-48](DECISIONS.md#my-48),
   [MY-62](DECISIONS.md#my-62)). Orderings: tier, fairness, scarce-host value, interruption
   risk, measured speed, warm caches, owner presence, item 2's avoid-until
   records.
3. The plan fills every free slot in one pass. A job it can't place gets
   one reason from that pass.
4. Replay both on the production copy. Each job where they differ is an
   improvement or a bug; fix the bugs.
5. Switch check-in to the plan and, in the same release, delete: the
   chain; `job_hold.go` (682); `admission_wait.go`,
   `admission_wait_inputs.go`, `admission_decision.go` and
   `admission_diagnostic.go` (1,731); the two hold side tables;
   `job_findings.go` (417). Status prints the plan's reason through one
   renderer in place of six layers (4,400 to about 1,500). The idle ledger
   and efficiency report (3,650) shrink to one ledger and the three numbers
   (about 1,000). Hold kinds go from 63 to about 8: starting soon, waiting
   for memory, preparing, waiting on upstream, paused by you, needs you,
   needs the machine's owner, can't run anywhere.

**Cut** (*estimate*): explaining 20,100 to 7,000; placement 11,700 to
6,000; their 28,000 test lines to about 5,000 of scenarios.

**Success.** MY-52's first number: card-hours idle while compatible work
waited stay under 1% of slot-hours over a non-production week, and no slot
idles beside compatible queued work longer than one check-in plus one
launch (*starting figure* 60 s). At most 12 checks can veto. Status and the
scheduler can't disagree, because there is one source.

**Size** L. **Depends on** 3.

### 5. Memory: cut over to measured free and delete the charge model

[Tracking issue #2468](https://github.com/1kuna/mycelium/issues/2468)

**Problem.** Root causes 3 and 4. The approved design exists; the old model
still decides.

**Change and method.** Carry out [design-memory-v2.md](design-memory-v2.md) stages 1–4 as one
cutover per platform, checked by replay, not five shadow releases. Order:
macOS, Linux CPU, discrete XPU, unified CUDA. For each platform, in one
release:

- run that platform's probes on purpose, once;
- admit on the worker's live slack, with live physical RAM
  ([#2382](https://github.com/1kuna/mycelium/issues/2382)) and one reserve per unified host ([#2452](https://github.com/1kuna/mycelium/issues/2452));
- delete the queue ledger, launch-capacity waits, pending-growth holds and
  the shadow for that platform: `memory_admission` (253), `memory_room`
  (196), `launch_capacity` (259), `host_backfill` (317),
  `memory_estimator` (312), `memory_shadow*` (920), `host_ram_gate_wire`,
  `host_memory_budget`, `memory_planning` (204 together), and the ledger
  half of `memory_pools` (1,184);
- take sizes off the documented surface ([#2361](https://github.com/1kuna/mycelium/issues/2361), [#2385](https://github.com/1kuna/mycelium/issues/2385)): a first
  run starts at its floor and grows.

Lending turns on per platform once its stop time is measured; item 7's
freeze is the bounded release.

**Cut:** 11,400 to the design's 6,700; memory tests from about 10,600 to
about 3,000 of scenarios and counting-rule tests.

**Success.** Reserved ÷ measured memory at most 1.2 on every host in
`myce efficiency` (3.1 on the unified-memory CUDA node today). Zero "would
have fit at measured size" waits. Lending on for the Macs.

**Size** L. **Depends on** 3; 7 for lending.

### 6. Control plane: plan off the lock, fill in one pass, load only live work

[Tracking issue #2469](https://github.com/1kuna/mycelium/issues/2469)

**Problem.** Check-ins and submits queue behind one lock that also does
bookkeeping; one job per check-in; all history in memory; 41% of stopped
attempts never started.

**Change and method.**

1. Move the efficiency refresh, health detection and submission
   maintenance out of `updateTransactionMode` into a background reader of
   committed state. Measure the lock hold before and after.
2. Compute item 4's plan off the lock when state changes. A check-in
   records the report and hands that machine all of its planned jobs.
3. Load only current jobs and machines at startup. Read history from the
   database on demand; status history pages.
4. With holds short, delete the writer-class lock (`queue_mutex.go`, 430)
   and the lock-timing code (`queue_timing.go`, `request_timing.go`, 860).
5. Keep one way to wait: `myce wait` and the wake line. Delete the other
   waiting commands and observers (about 5,600 lines to about 1,500).

This stays inside the approved shared-queue design ([MY-40](DECISIONS.md#my-40)); it adds no
storage.

**Cut** (*estimate*): 24,400 to 16,000.

**Success.** Check-in p99 under 250 ms and submit p99 under 1 s (*starting
figures*), in replay and live. Restart to first offer no slower than the
deployed build at production scale. An idle machine with N fitting queued
jobs starts all N within two check-ins. Never-started attempts under 5% of
stopped attempts.

**Size** L. **Depends on** 4 and 3.

### 7. One way to move work, one way to move files

[Tracking issue #2470](https://github.com/1kuna/mycelium/issues/2470)

**Problem.** Six stop paths with their own graces, seven ways to take a
machine out, three checkpoint contracts, and files that travel by NAS
path, file store or spool depending on the job. 28 attempt-hours were
burned by stops in the last 7 days.

**Change and method.** Finish [design-seamless-membership.md](design-seamless-membership.md) phases 1–4
([#2390](https://github.com/1kuna/mycelium/issues/2390), [#2391](https://github.com/1kuna/mycelium/issues/2391), [#2395](https://github.com/1kuna/mycelium/issues/2395), [#2405](https://github.com/1kuna/mycelium/issues/2405), [#2412](https://github.com/1kuna/mycelium/issues/2412)–[#2414](https://github.com/1kuna/mycelium/issues/2414),
[#2440](https://github.com/1kuna/mycelium/issues/2440)).

1. Build one move: freeze; if the job saves, thaw it at background
   priority and ask it to save; wait its measured save time; upload after
   exit; requeue with an avoid-until record.
2. Convert the callers one at a time: owner return, sleep, leave,
   preemption, scarce-host yield, critical upgrade, memory stop. Each
   conversion deletes that caller's own grace and stop logic. When the last
   converts, delete the fixed graces, their flags and
   `scarce_host_yield.go` (583).
3. Make the local file store the one path for outputs, then inputs, then
   checkpoints, with the NAS written from it as a mirror. Delete
   `local_first`, then NAS payload reads and writes one release later
   ([MY-42](DECISIONS.md#my-42)). One retention sweep replaces the separate file, log,
   checkpoint and scratch ones.

**Cut** (*estimate*): files and checkpoints 26,700 to 14,000; worker and
custody 23,600 to 15,000.

**Success.** The maintainer's scenario, run natively: a long job on a
laptop, the owner returns, the job finishes elsewhere having lost at most
one save interval, and the owner has the CPU and GPU back within a second.
Attempt-hours burned by stops of saving jobs fall toward zero.

**Size** L, already phased. **Depends on** nothing for phases 1–2; 4 for
interruption-aware ordering.

### 8. Finish the test cut

[Tracking issue #2471](https://github.com/1kuna/mycelium/issues/2471)

**Problem.** Items 4–7 delete tests with their mechanisms. Subsystems they
don't rewrite keep the old ones.

**Change and method.** For each remaining subsystem (environments and
extensions, install and upgrade, models, the "everything else" row), list
its promises, write a scenario for each, break each on purpose once, then
delete that subsystem's test files that read internals or match wording.
Largest first.

**Cut:** tests to about 70,000 lines in total.

**Success.** Full gate under 15 minutes on the gate host (*starting
figure*). A change to sizing policy edits the fixture, not a list of test
files. No full-gate failure traced to a fixture in a release.

**Size** M–L. **Depends on** 3.

### 9. Nothing to know: consumer and operator surface

[Tracking issue #2472](https://github.com/1kuna/mycelium/issues/2472)

**Problem.** 19,800 words of skill, 63 spec fields, 43 top-level commands,
a 2,276-line operations runbook, and status that prints internals.

**Change and method.** Default status is state, one sentence and one
action; the rest sits behind `--history` ([#2350](https://github.com/1kuna/mycelium/issues/2350)). The documented spec
is command, outputs, inputs, lock file, class or deadline, and accepted
backends; the rest are defaults under `advanced`. Install detects the
machine and asks nothing it can measure. As items 2, 4, 5 and 7 delete hold
kinds, sizes and stop types, their skill pages go in the same change, as
AGENTS.md already requires.

**Cut** (*estimate*): install, upgrade and membership 15,300 to 8,000;
skill and references to under 6,000 words.

**Success.** MY-52's second number: zero jobs naming a machine without a
software reason, by `scripts/audit-host-pins.py`. An agent given only
`SKILL.md` submits a job that runs on three or more machine kinds without
opening a reference. `myce join` is one pasted line.

**Size** M. **Depends on** 1, and 2, 4, 5 and 7 for the deletions.

### 10. Repository, docs and backlog diet

[Tracking issue #2473](https://github.com/1kuna/mycelium/issues/2473)

**Problem.** Root cause 5.

**Change and method.**

- **Issues.** One tracking issue per item here. Close each issue an item
  supersedes with a pointer: the 49 under `memory-redesign` to item 5, the
  hold and explanation issues to items 2 and 4. Close parked issues with
  no revisit trigger. Keep six labels: `bug`, `P0`–`P2`, `needs-zach`,
  `parked`. An issue's body is kept current; progress journals stop.
- **Docs.** Delete the pages that narrate internals (`docs/reference` is
  55,700 words). Cut `operations.md` to install, add a machine, upgrade
  and recover. Delete `design-memory-admission.md`, which v2 replaced, and
  each design doc when its item ships.
- **Gates.** The full gate runs on every push to main as a fleet job; it
  held the XPU queue host's CPU for over 44 minutes when sampled.
  [MY-41](DECISIONS.md#my-41) says once per release batch. Align the trigger with that
  ruling, after the orchestrator checks it against the cross-project
  convention.

**Cut:** open issues from 226 to at most 50; docs and skill from 228,000
words to under 80,000 (*starting figure*).

**Size** M. **Depends on** nothing; start now, repeat at the end.

## Not settled by this audit

- Which check excluded the other Macs for the nine stuck jobs.
- The cause of the 134 s load.
- The live cost of one offer per check-in and of in-lock bookkeeping.
- Whether the XPU cards' "environment" idle time was progress or a stall.
- Which features real work uses; the census in item 1 answers it.
- Stop time on platforms the kernel doesn't contain (design probe 0b-2),
  which sets when lending can turn on.
