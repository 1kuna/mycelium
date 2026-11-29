# Seamless membership: lend a machine, take it back, lose nothing

**Approved by the maintainer on 2026-11-29 (MY-65), with the answers recorded under "Decisions" below. This is a design, not code.**
Direction: MY-11, reaffirmed 2026-11-29: "use my laptop for compute when i'm not
on it ... if i got on my laptop and a job had been running for 15 hours and i
just made the macbook unavailable, i want it to be able to seamlessly stop,
save, move it to another machine, then continue there", and "mycelium seems to
just be getting more and more bloated rather than more and more seamless."

## Summary

1. Today, touching a lent laptop kills any job that doesn't save its own progress, instantly. Jobs that do save get 10 seconds (`internal/myce/events.go:194`).
2. Instead, Mycelium freezes the job in place the moment you touch the machine. You get your CPU and GPU back within a second, and no work is lost yet.
3. If you step away again soon, the job simply continues. If you stay, a job that can save does so, quietly, on the efficiency cores, and continues on another machine. A long job that can't save stays frozen until you leave, and nothing is thrown away.
4. Saving progress becomes the default way to write a job: one helper that saves any files, on a schedule Mycelium works out from how long a save takes and how often that machine gets interrupted.
5. Adding the laptop is one pasted line with no flags. Mycelium sees the battery and treats it as a personal machine. No NAS is needed.
6. While you're away it lends everything that is actually free (MY-63). The only protection is you: your input, your power cable, the heat.
7. The bloat cut removes duplicate ways of doing the same thing, plus the knobs a machine can work out for itself. No capability is lost. The biggest cuts: 110 flags on `myce join`, three checkpoint contracts, seven ways to take a machine out, and six separate stop paths.
8. Five phases. The first one is small: "touching your laptop never wastes work".

## 1. The journey on a MacBook Pro

**Adding it: one command.** On any fleet machine, `myce invite` prints one line. Paste it into the MacBook's terminal. It downloads and verifies `myce`, installs the service and waits until the fleet sees the laptop. This part already exists (#108 option A). What changes is that the line needs nothing appended. Today the owner has to add `--daily-use --laptop`, and only "if `myce install worker --help` on that machine lists them" (`docs/operations.md`), and enrollment refuses without a NAS path. Instead, the worker detects the battery and becomes a *personal machine*. It joins without a NAS, using the verified queue file transport that NAS-less fleets already use. A "one click" menu-bar item is optional, in phase 5.

**"When I'm not on it" is measured, not configured.** The macOS worker already reads four things without any special permissions: how long since the last keyboard or trackpad input, whether it's on external power, its thermal state, and whether it's awake (`docs/reference/shared-and-polite-hosts.md`). It learns how long your pauses usually last from your own input history (`internal/myce/availability.go:148`), so walking away for coffee is not mistaken for leaving. The laptop lends when there has been no input for longer than your usual pause, it's plugged in and it's cool. It never lends on battery.

**The instant you start using it.** See section 2. In short: freeze at once, then decide.

**Closing the lid.** The Mac sleeps, and Mycelium doesn't fight that. What's new is that the worker tells the queue "going to sleep" (macOS tells apps before it sleeps). The queue can then resume the job elsewhere from its last save straight away, rather than waiting out the lost-machine allowance first. One choice is yours (decision 3): while it's plugged in and lending, should the Mac stay awake the way it does during a download? Today the worker never prevents sleep. A laptop that idle-sleeps after a few minutes lends almost nothing.

**Taking it out for a while:** use it, unplug it or close the lid. All three are automatic. `myce leave` does the same on purpose, and `myce join` brings it back. **Taking it out for good:** `myce uninstall` will move its work off, remove the service and its caches, and the fleet forgets it. A machine that has gone for good no longer shows up as "lost", and nothing waits on it.

## 2. Moving a 15-hour job without losing it

| When | Today | Proposed |
| --- | --- | --- |
| You touch the trackpad | A job that can't save is killed at once. A job that can save gets SIGTERM and 10 s (`events.go:194–207`, `availability.go:342–358`). | The job's whole process group is frozen (SIGSTOP). The CPU and GPU are free within a second. Nothing is lost. |
| You stop again within your usual pause | — | The job resumes (SIGCONT) exactly where it was. Nothing moved and nothing was lost. |
| You keep working, and the job saves progress | — | It is thawed at background priority (Apple's background QoS keeps it on the efficiency cores) and asked to save. Then it exits and its memory is freed. The worker uploads the save at low priority after the process has gone, and another machine downloads the latest accepted save and continues. |
| You keep working, and the job doesn't save | — | **It stays frozen and parked.** It holds its memory, which macOS can compress or swap, but takes no CPU or GPU time. Status says "parked on your laptop: 15 h of work that can't save, continues when you step away". A job that has run for less time than your usual working session is restarted on another machine straight away, because that loses less than waiting for you. If macOS reports real memory pressure, a parked job that can save moves. One that can't is restarted elsewhere, and status says so. |
| Lid closed or power lost suddenly | The job resumes elsewhere from its last *published* save once the loss allowance runs out. Work that can't save starts over. | The same, minus the wait when the sleep notice got through. How often the job saves decides what is lost. |

**Where the progress lives.** The job writes into `MYCE_CHECKPOINT_DIR` on the laptop's own disk. Mycelium checks the save's size and SHA-256 and stores it in the queue's file store, then mirrors it to the NAS when there is one. The next machine downloads the newest accepted save before the job starts. This is the local-first contract from #1600. It works today, but only for one JSON value of at most 1 MiB. A PyTorch model and optimizer don't fit in that.

**What can move today, honestly.** Only jobs that use the checkpoint contract can move. Of the 11 jobs running in the 2026-11-29 morning snapshot, 7 could save and 4 couldn't. Across all 63 active jobs, 27 could save. That is one snapshot, not a trend. The flagship portability example, `docs/examples/run-anywhere/train.py`, doesn't save at all. A save also resumes only on the same OS, architecture and accelerator type that wrote it (#1437). So with the small Macs away, a job saved on the laptop has nowhere to go, unless its author has declared and tested `resume_compatibility`.

**Closing the gap: four paths.**

| Path | What it covers | Cost |
| --- | --- | --- |
| A. Saving is the default in the skill, the helper and `myce init` | Every newly written job | Small. Teaching plus the helper. |
| B. Framework hooks | PyTorch, Lightning, Hugging Face Trainer and Accelerate already save and resume their own state. Pointing their checkpoint folder at `MYCE_CHECKPOINT_DIR` and resuming from it is the whole integration. | Small per framework. Recipes, not code in Mycelium. |
| C. A save schedule Mycelium works out | Jobs that save, but too rarely or too often | Medium. Young's rule: save every √(2 × save time × time between interruptions). A laptop interrupted every 2 h whose save takes 30 s saves about every 11 min and loses about 5 min on average. A dedicated node interrupted weekly saves every hour or two. Both inputs are measured per host and per job (MY-34). |
| D. Freezing the process to disk without its help (CRIU) | Any process at all | Large, and narrow. Linux only, restored on the same architecture and a compatible kernel, with identical files at identical paths. CUDA processes also need NVIDIA's cuda-checkpoint, the same GPU model and the same driver. Nothing equivalent exists for macOS or Intel XPU, so it can't move work off the MacBook at all. |

**Recommendation: A, B and C as one path: one helper, saving on a schedule Mycelium works out, with recipes for the common frameworks.** On a laptop, freeze-and-park covers whatever doesn't save yet. Placement does the rest: long jobs that can't save prefer dedicated machines, and personal machines take work that saves or finishes quickly. Expected loss is an interruption rate times a run length, and both are measured. That matches MY-18's "least valuable machine that fits". CRIU is not worth building now. The helper's tensor format is loaded onto `MYCE_DEVICE`, so a save written with it may resume on another platform by default. #1437's same-platform rule stays for formats Mycelium can't vouch for.

## 3. "Whatever is available"

- **While you're away, a personal machine lends everything that's actually free:** live available memory less a small measured margin (MY-63), the cores jobs really use (MY-61), and the GPU. There are no authored budgets, no GiB reserve to measure and no drained setup step.
- **While you're there it lends nothing:** the jobs are frozen. Your presence is the protection, so the shared-host machinery of measured reserves, CPU allowances and latency probes isn't needed on a personal machine.
- **Physical limits stay:** no lending on battery, a hold at serious heat, the disk floor (MY-58) and job isolation (MY-23).
- **The agents' workstation keeps its ruled small slice (MY-45, MY-62).** It becomes the same "personal machine" idea with one difference: a small always-on share, configured automatically. A laptop's share is zero while you're on it.
- **What you'd notice:** nothing while you're away. When you return, a busy fan spinning down, and status showing a frozen or moving job.

## 4. Gap list

| # | Piece | Today | Missing | Size | Issues |
| --- | --- | --- | --- | --- | --- |
| 1 | Freeze on owner return | Kills work that can't save; 10 s for work that can | SIGSTOP/SIGCONT the process group, the park-or-restart rule, status line | S–M | new |
| 2 | Personal machine by default | `--daily-use`, `--laptop`, `--desktop` flags | Detect the battery, drop the flags | S | #108 (B4, B8) |
| 3 | Joining without a NAS | Enrollment requires a NAS | Personal machines use the file transport (it already runs during NAS outages) | S | #108 (B3) |
| 4 | Sleep notice | Treated as a sudden loss after the allowance | Tell the queue before sleep; move at once | S–M | #108 (B8) |
| 5 | Lend while plugged in | The worker never prevents sleep | A power assertion while lending on AC, if approved | S | decision 3 |
| 6 | Upload after exit | The final save has to fit inside the stop grace | Process exits first, worker uploads afterwards | M | #1600, #2094, #2243 |
| 7 | One checkpoint path | NAS root, no-NAS store, and `local_first` (1 MiB JSON) | Local-first for any files; NAS as a mirror only | L | #1600, #2094, #2100, #894, #2063, #2074, #2348 |
| 8 | Save schedule | The author picks the interval | Measured save time and interruption rate; `ckpt.due()` | M | new |
| 9 | Saving by default | The skill says "make long work resumable" | Helper-first skill, `myce init` template, framework recipes, a saving run-anywhere example | S–M | MY-56 follow-up |
| 10 | Resume on another platform | Same OS, architecture and accelerator unless tested metadata says otherwise | The helper's tensor format is portable by default | S–M | #1437, #328 |
| 11 | Interruption-aware placement | Lost-work comparison only for yield | Measured interruption rate per host in placement | M | MY-18, #1669 |
| 12 | Leave for good | `uninstall` takes 79 install flags; a gone machine lingers as "lost" | Move work, remove, forget | S | #108 |
| 13 | One way to move work | Owner return, leave, preemption, scarce-host yield, upgrade drain and shared-host pressure each stop work their own way | One freeze, save, move path | M–L | #328, #1708, #1586, #1741, #1607, #900 |
| 14 | Laptops in the shared queue | Not addressed | A laptop never takes the coordinator turn | S | #1176 (MY-40) |

Not on this path: fenced consumer pause and resume (#2042). Moves already use the exact-attempt fences. Also out of scope: Windows laptops (#53, MY-57) and one job across machines (#69).

## 5. The bloat cut

MY-64 (2026-11-29) clarifies the 2026-11-24 "doesn't mean i don't want it" answer. It protects features that exist in one form, mainly the web status page. Duplicate ways of doing the same thing, plus bloat and tech debt that don't serve the product, get removed. Ranked by simplicity gained for users and agents:

| Rank | Cut | Evidence | Becomes |
| --- | --- | --- | --- |
| 1 | Machine-mode and sizing flags: `--daily-use --laptop --desktop --cpu-budget-cores --reserve-cpu-cores --reserve-host-memory-gb --reserve-memory-gb --host-memory-budget-gb --memory-gb --memory-ceiling-slack-gb --memory-mode --require-memory-ceilings` | MY-61 and MY-63 already say these should be measured. `--daily-use` help still says "5 idle minutes", but idle is learned. | Detected and measured. Gone from help. |
| 2 | One flag set shared by every worker and queue command | `myce join --help` and `myce leave --help` each list 110 flags, including queue database, file-store and model flags. `uninstall` accepts 79 of the 80 install flags. | Each command shows only its own flags. Retired flags such as `--curve-max-concurrency` ("retired; ignored") are deleted. |
| 3 | Three checkpoint contracts and their knobs: `checkpoint: local_first`, `disk.checkpoint_bytes`, `--checkpoint-root`, `--checkpoints`, `--checkpoint-expiry-grace`, payload writes to the NAS | Seven open NAS-checkpoint issues (row 7 above). The checkpoint section of `docs/files.md` alone runs to about 400 lines. | One helper. Using it is what makes a job resumable. The NAS is only a mirror. The old path is deleted after the MY-42 floor check. |
| 4 | Seven ways to take a machine out: `leave`, `leave --now`, `host drain`, `host disable [--stop]`, `exclude`, `reserve`, `--max-jobs` | Agents and owners have to pick the right one, and an internal review on 2026-11-29 found 44 of 63 active jobs paused, several of them as manual yields | The user sees *lending / not now / remove*. The operator tools stay under `myce host` and drop out of the skill. |
| 5 | Six separate stop paths and graces: owner return (10 s or 0), leave (2 min), GPU (10 s), `--production-stop-grace`, `--preemption-stop-grace`, and scarce-yield's final-save contract | `queue.go:34`, `priority_preemption.go:112,124`, `availability.go:353` | One move path. The grace comes from the job's measured save time. |
| 6 | Setting up the shared-host profile: drain first, measure a GiB reserve, set budgets | A 328-line guide | The same personal-machine idea, configured automatically. One page. |
| 7 | 45 top-level commands, internal ones included (`resolve-native`, `resolve-custodian-startup`, `gpu-telemetry-client`, `worker`, `detect`) | `myce help` | Internal commands hidden. The everyday set is `join`, `leave`, `run`, `status`, `wait`, `result`, `cancel`. |
| 8 | Default status weight | 94.6% of a 23 MB status response is efficiency and work-curve history | Shown only on request (#2350) |
| 9 | Main-skill concepts: eight classes, production leases, retry pins, observer-arm retirement, scoped credentials | The skill and its references come to about 18,300 words | The main skill covers submit, save progress, wait, result. The rest moves to references. |
| 10 | The spec as a record of mechanisms | `design-proposal.md` is 1,701 lines; `internal/myce` has 141,730 production lines and 165,408 test lines | The spec says what the system does. The mechanisms live in code and tests. Each phase deletes the paths it replaces. |

## 6. Phased plan

1. **Touching your laptop never wastes work (small).** Freeze on return, with the park-or-restart rule. Battery means personal machine. Enrollment without a NAS. Per-command flags for `join`, `install`, `leave` and `uninstall`. *You see:* the MacBook joins with one pasted line, and touching it freezes a job instead of killing it.
2. **Close the lid and the work moves (small to medium).** Sleep notice. Upload after exit. Stay awake on AC while lending, if you say yes. Clean `uninstall`. Placement that knows how often each machine gets interrupted. *You see:* a job resumes on another machine seconds after the lid closes, and long work that can't save stops landing on the laptop.
3. **Saving is the default (medium).** One helper for any files, the measured save schedule, framework recipes, the skill rewrite, resume on another platform for the helper's format, and the NAS as a mirror only. *You see:* a 15-hour PyTorch job moves off the laptop having lost at most one save interval.
4. **One way to move work (medium to large).** Leave, preemption, scarce-host yield, upgrade drain and shared-host pressure all use the freeze, save, move path. Delete the old stop paths and graces. Hide the operator commands. Trim status. *You see:* fewer flags, fewer holds and one story in the docs.
5. **One click.** A menu-bar item (approved, MY-65) showing *Lending · 1 job / Yours / Not now*. It's built on phases 1–4.

Each phase is tested on a laptop with `myce dev`, a fake clock and simulated owner input, as AGENTS.md requires. The acceptance check is the maintainer's own scenario, run natively on the MacBook: a long job is running, the owner takes the laptop back, the job finishes on another machine, and the lost work is no more than one save interval.

## Decisions (answered 2026-11-29, MY-65)

The maintainer: "yes for all but 4. i think menu bar icon should be something we add for mycelium definitely."

1. Direction and order: **yes.**
2. Freeze and park long work that can't save on the laptop, instead of killing it: **yes.**
3. Keep the MacBook awake while it's plugged in and lending: **yes.** Closing the lid and unplugging still win.
4. Menu-bar item: **build it.** It's part of the plan, not optional.

Unchanged: MY-19 output parity for production, MY-23 token isolation, the MY-40 shared queue, the ruled slices in MY-45, MY-48 and MY-62, MY-57's off-limits desktop, the MY-58 disk floor, the web status page and npm environments.
