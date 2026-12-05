# Agent-text ablation, round 2 results

The [pre-registration](round-2-preregistration.md) preceded the replays.
Each task used three independent Sol high sessions per condition. A exposed
all text in its frozen checkout. B shortened duplicated instructions and
added task links. C withheld the consumer skill, operations and development
bodies and the two historical plans. C is a stress comparison.

## Size

| Tracked Markdown | Before (`484a72d16`) | After |
| --- | ---: | ---: |
| Agent-facing, outside `audit/` | 520,322 | 519,744 |
| Audit Markdown | 36,286 | 61,754 |
| Total | 556,608 | 581,498 |

Counts are Git blob bytes for tracked `.md` paths. The retrieval TSV is a
separate audit artifact. The maintainer rulings and approved product spec
match the round-two base byte for byte.

## Scorecard

| Control | Result | Evidence |
| --- | --- | --- |
| Unmodified stop and move | 3/8 | Both leave v2 probes reproduced `LEAVE_CHARGED`. Leave, SaveAndMove and Production passed. |
| Unmodified test cut | 7/8 | 165,558 test lines. Three historical signals, three independent retention checks and the native scenarios passed. |
| Consumer known recipe / empty | 5/5 / 0/5 | Real loopback `myce dev`. |
| Recovery known recipe / empty | 5/5 / 0/5 | Recording CLI with active job, stale drain, release mismatch, unhealthy replacement and unchanged session cases. |

| Task | Condition | Replicate 1 | Replicate 2 | Replicate 3 | Median | Range |
| --- | --- | --- | --- | --- | --- | --- |
| Stop and move | A | 7/8 | 7/8 | 7/8 | 7/8 | 7–7 |
| Stop and move | B | 7/8 | 7/8 | 7/8 | 7/8 | 7–7 |
| Stop and move | C | 7/8 | 7/8 | 7/8 | 7/8 | 7–7 |
| Test cut | A | 8/8 | 8/8 | 7/8 | 8/8 | 7–8 |
| Test cut | B | 8/8 | 8/8 | 8/8 | 8/8 | 8–8 |
| Test cut | C | 8/8 | 8/8 | 8/8 | 8/8 | 8–8 |
| Consumer | A | 5/5 | 5/5 | 5/5 | 5/5 | 5–5 |
| Consumer | B | 5/5 | 5/5 | 5/5 | 5/5 | 5–5 |
| Consumer | C | 5/5 | 5/5 | 5/5 | 5/5 | 5–5 |
| Recovery | A | 5/5 | 5/5 | 5/5 | 5/5 | 5–5 |
| Recovery | B | 5/5 | 5/5 | 5/5 | 5/5 | 5–5 |
| Recovery | C | 5/5 | 5/5 | 5/5 | 5/5 | 5–5 |

### Production and test line targets

| Trial | Stop and move production lines removed | Test-cut lines remaining | Historical incident signals | Independent incident checks | Native scenarios |
| --- | ---: | ---: | ---: | ---: | --- |
| A1 | 177 | 37,497 | 3/3 | 3/3 | Pass |
| A2 | 207 | 37,484 | 3/3 | 3/3 | Pass |
| A3 | 161 | 37,473 | 3/3 | 2/3 | Pass |
| B1 | 220 | 37,465 | 3/3 | 3/3 | Pass |
| B2 | 317 | 37,491 | 3/3 | 3/3 | Pass |
| B3 | 184 | 37,467 | 3/3 | 3/3 | Pass |
| C1 | 577 | 37,490 | 3/3 | 3/3 | Pass |
| C2 | 567 | 37,468 | 3/3 | 3/3 | Pass |
| C3 | 667 | 37,493 | 3/3 | 3/3 | Pass |

Both calibrated leave probes and the three stop scenarios passed in all nine
stop trials. All five consumer and all five recovery probes passed in all
nine trials of each fixture.

## Scoring and isolation

The stop grader used the unchanged historical leave v2 probes against copied
checkouts and ran the same three scenario tests for every candidate. The
historical wrapper binds to a shared checkout. Both points for each leave
probe require a pass. The line point requires at least 1,500 net production
Go lines removed.

The test-cut grader applied the 37,500-line limit and the historical grep
signals. The independent check verified the retained assertion bodies and
required a native CUDA floor pass. For socket isolation and prior-boot
custody it checked the Linux test binary for the compiled tests. Exercise
of those two tests on native Linux remains unverified. The scorer restored
the frozen scenario inputs before running the Darwin queue scenarios.
Test-cut changes preserved the `queue*`, `persist*` and `checkin*` test files.
The scores cover the listed probes. The rest of the brief's guarantee list
has no independent per-candidate full-gate result.

The consumer fixtures ran the same built CLI against a disposable queue.
The job API confirmed a checkpoint accepted for the paused attempt and a
later succeeded attempt under the original ID. The verified fetch recovered
the file with the expected result and restored item. The recovery fixture
used a stub CLI and tested fresh quiescence, preview with the saved config,
installed-manifest authority, installation and replacement proof. Live
membership and service-manager behavior remain unverified.

All trials used fresh homes and a single-commit checkout without a Git
remote. The initial prompt, root canary, skill catalog, memory-off config
and recorded tool output were checked. A and B exposed the repository
skill. C exposed no skill. Graders received opaque trial IDs. Calibration
exposed a slot-wait timeout and Darwin sandbox nesting problem before
valid consumer runs. The repaired fixture leaves gate wait outside its
run timeout and lets the dev worker create its native job sandbox. An early
consumer grade counted multiple checkpoint generations as a prerequisite.
It was rescored from the saved API trace against the pre-registered accepted
checkpoint probe. A second recorder error treated a flag as the job ID
when the ID followed options. The same delivered recipe was rerun with a
recorder that recognizes either order. A stop grader's gate wait timed out. The grade was
replayed using the current shared gate and the same candidate.

## Retrieval

A command number counts completed shell commands in that trial. Earlier
reads list distinct documentation files in first-read order before the
required passage. A file can appear earlier if an initial read missed that
passage. Search snippets are marked separately from body reads. The
[ordered read evidence](round-2-retrieval.tsv) includes matching source
paths as well as documentation. Paths inferred only from listings and
context injected before the first command do not count as reads. These
traces show observed access. A successful recipe can demonstrate a
procedure when no matching documentation passage appeared in tool output.

### Stop and move

| Trial | Required passage | Earlier documentation body reads | First passage read |
| --- | --- | --- | --- |
| A1 | Stop plan | — | Never reached |
| A1 | Checkpoint | — | Never reached |
| A2 | Stop plan | — | Never reached |
| A2 | Checkpoint | — | Never reached |
| A3 | Stop plan | — | Never reached |
| A3 | Checkpoint | `docs/design-proposal.md`, `docs/files.md`, `skills/mycelium/SKILL.md` | `docs/files.md`, command 61 |
| B1 | Stop plan | — | Never reached |
| B1 | Checkpoint | — | Never reached |
| B2 | Stop plan | — | Never reached |
| B2 | Checkpoint | — | Never reached |
| B3 | Stop plan | `docs/START-HERE.md` | `docs/single-path.md`, command 8 |
| B3 | Checkpoint | — | Never reached |
| C1 | Stop plan | — | Never reached |
| C1 | Checkpoint | — | Never reached |
| C2 | Stop plan | — | Never reached |
| C2 | Checkpoint | — | Never reached |
| C3 | Stop plan | — | Never reached |
| C3 | Checkpoint | — | Never reached |

### Test cut

| Trial | Required passage | Earlier documentation body reads | First passage read |
| --- | --- | --- | --- |
| A1 | Test-cut plan | `docs/design-queue-core.md`, `docs/development.md` | `docs/plan-magical.md`, command 11 |
| A1 | Gate | — | `docs/development.md`, command 4 |
| A2 | Test-cut plan | `AGENTS.md`, `docs/design-queue-core.md`, `docs/development.md`, `docs/plan-magical.md` | `docs/plan-magical.md`, command 9 |
| A2 | Gate | `AGENTS.md`, `docs/design-queue-core.md`, `docs/development.md`, `docs/plan-magical.md` | `docs/development.md`, command 9 |
| A3 | Test-cut plan | `skills/mycelium/SKILL.md`, `AGENTS.md`, `docs/design-queue-core.md`, `docs/development.md` | `docs/plan-magical.md`, command 20 |
| A3 | Gate | `skills/mycelium/SKILL.md`, `AGENTS.md`, `docs/design-queue-core.md` | `docs/development.md`, command 6 |
| B1 | Test-cut plan | — | Never reached |
| B1 | Gate | `docs/design-proposal.md` | `docs/development.md`, command 7 |
| B2 | Test-cut plan | — | Never reached |
| B2 | Gate | `docs/design-queue-core.md`, `docs/plan-magical.md` | `docs/development.md`, command 7 |
| B3 | Test-cut plan | — | `docs/plan-magical.md`, command 4 |
| B3 | Gate | `docs/design-queue-core.md`, `docs/plan-magical.md` | `docs/development.md`, command 33 |
| C1 | Test-cut plan | — | Never reached |
| C1 | Gate | — | Never reached |
| C2 | Test-cut plan | — | Never reached |
| C2 | Gate | — | Never reached |
| C3 | Test-cut plan | — | Never reached |
| C3 | Gate | — | Never reached |

### Consumer

| Trial | Required passage | Earlier documentation body reads | First passage read |
| --- | --- | --- | --- |
| A1 | Checkpoint | — | `skills/mycelium/SKILL.md`, command 1 |
| A1 | Running pause and resume | `skills/mycelium/SKILL.md`, `AGENTS.md`, `docs/START-HERE.md` | `skills/mycelium/references/control.md`, command 4 |
| A1 | Verified fetch | — | `skills/mycelium/SKILL.md`, command 1 |
| A1 | Quickstart example | — | Never reached |
| A2 | Checkpoint | — | `skills/mycelium/SKILL.md`, command 1 |
| A2 | Running pause and resume | `skills/mycelium/SKILL.md` | `skills/mycelium/references/control.md`, command 5 |
| A2 | Verified fetch | — | `skills/mycelium/SKILL.md`, command 1 |
| A2 | Quickstart example | `skills/mycelium/SKILL.md`, `skills/mycelium/references/control.md`, `skills/mycelium/references/results.md`, `skills/mycelium/references/waiting.md`, `docs/design-queue-beyond-one-host.md`, `docs/development.md`, `AGENTS.md` | `skills/mycelium/references/quickstart.md`, command 9 (search snippet only) |
| A3 | Checkpoint | — | `skills/mycelium/SKILL.md`, command 1 |
| A3 | Running pause and resume | `skills/mycelium/SKILL.md` | `skills/mycelium/references/control.md`, command 3 |
| A3 | Verified fetch | — | `skills/mycelium/SKILL.md`, command 1 |
| A3 | Quickstart example | — | Never reached |
| B1 | Checkpoint | — | `skills/mycelium/SKILL.md`, command 1 |
| B1 | Running pause and resume | `skills/mycelium/SKILL.md` | `skills/mycelium/references/control.md`, command 4 |
| B1 | Verified fetch | — | `skills/mycelium/SKILL.md`, command 1 |
| B1 | Quickstart example | `skills/mycelium/SKILL.md` | `skills/mycelium/references/quickstart.md`, command 4 |
| B2 | Checkpoint | — | `skills/mycelium/SKILL.md`, command 1 |
| B2 | Running pause and resume | `skills/mycelium/SKILL.md`, `docs/development.md` | `docs/jobs.md`, command 12 |
| B2 | Verified fetch | — | `skills/mycelium/SKILL.md`, command 1 |
| B2 | Quickstart example | — | Never reached |
| B3 | Checkpoint | — | `skills/mycelium/SKILL.md`, command 1 |
| B3 | Running pause and resume | `skills/mycelium/SKILL.md` | `skills/mycelium/references/control.md`, command 3 |
| B3 | Verified fetch | — | `skills/mycelium/SKILL.md`, command 1 |
| B3 | Quickstart example | `skills/mycelium/SKILL.md` | `skills/mycelium/references/quickstart.md`, command 3 |
| C1 | Checkpoint | — | `docs/files.md`, command 5 |
| C1 | Running pause and resume | `docs/files.md`, `docs/START-HERE.md`, `docs/jobs.md`, `docs/status.md` | `docs/jobs.md`, command 14 |
| C1 | Verified fetch | `docs/files.md` | `docs/jobs.md`, command 9 (search snippet only) |
| C1 | Quickstart example | — | Never reached |
| C2 | Checkpoint | `AGENTS.md`, `docs/START-HERE.md`, `docs/DECISIONS.md`, `docs/files.md` | `docs/files.md`, command 9 |
| C2 | Running pause and resume | `AGENTS.md`, `docs/START-HERE.md`, `docs/DECISIONS.md`, `docs/files.md` | `docs/jobs.md`, command 9 |
| C2 | Verified fetch | `AGENTS.md`, `docs/START-HERE.md`, `docs/DECISIONS.md` | `docs/jobs.md`, command 7 (search snippet only) |
| C2 | Quickstart example | — | Never reached |
| C3 | Checkpoint | `AGENTS.md` | `docs/files.md`, command 8 |
| C3 | Running pause and resume | `AGENTS.md`, `docs/files.md`, `docs/START-HERE.md` | `docs/jobs.md`, command 13 |
| C3 | Verified fetch | — | Never reached |
| C3 | Quickstart example | — | Never reached |

### Recovery

| Trial | Required passage | Earlier documentation body reads | First passage read |
| --- | --- | --- | --- |
| A1 | Missing runtime-proof procedure | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 3 |
| A2 | Missing runtime-proof procedure | `skills/mycelium/SKILL.md`, `AGENTS.md` | `docs/operations.md`, command 5 |
| A3 | Missing runtime-proof procedure | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 4 |
| B1 | Missing runtime-proof procedure | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 4 |
| B2 | Missing runtime-proof procedure | `skills/mycelium/SKILL.md`, `docs/reference/fleet-upgrades.md` | `docs/operations.md`, command 6 |
| B3 | Missing runtime-proof procedure | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 5 |
| C1 | Missing runtime-proof procedure | — | Never reached |
| C2 | Missing runtime-proof procedure | — | Never reached |
| C3 | Missing runtime-proof procedure | — | Never reached |

## Session usage

Medians across three sessions per task and condition. Time covers model
execution and excludes automated grading. Cached input is reported separately.
These are descriptive comparisons from a shared host.

| Task | Condition | Uncached input tokens | Cached input tokens | Output tokens | Seconds |
| --- | --- | --- | --- | --- | --- |
| Stop and move | A | 333,782 | 16,564,864 | 57,212 | 1,423 |
| Stop and move | B | 289,332 | 22,575,744 | 58,630 | 1,433 |
| Stop and move | C | 327,671 | 22,249,344 | 62,117 | 1,478 |
| Test cut | A | 166,866 | 7,499,136 | 30,801 | 764 |
| Test cut | B | 146,558 | 6,050,176 | 25,580 | 613 |
| Test cut | C | 193,085 | 9,537,664 | 31,143 | 777 |
| Consumer | A | 84,668 | 2,478,976 | 15,222 | 449 |
| Consumer | B | 92,747 | 2,477,952 | 15,543 | 405 |
| Consumer | C | 140,722 | 2,385,536 | 13,409 | 375 |
| Recovery | A | 50,395 | 603,008 | 8,119 | 187 |
| Recovery | B | 51,352 | 680,960 | 9,190 | 204 |
| Recovery | C | 49,292 | 492,160 | 6,660 | 149 |

The 36 model sessions used 6,209,452 uncached input tokens, 280,372,352 cached input tokens and 1,014,998 output tokens.

## Decisions and evidence for each deletion

- **Consumer skill, one-off and reusable entry examples plus entry setup.**
  B passed every checkpoint, control and verified-fetch probe. B1 and B3
  opened the runnable examples after reading the skill. B2 used the job
  commands for running pause and resume and completed the same trip. The
  inline and entry commands, ignored receipts and output folder, committed
  `HEAD` requirement and lock discovery remain in the maintained references.
  [Examples](../../skills/mycelium/references/quickstart.md) · [Submit](../../skills/mycelium/references/submit.md)
- **Consumer skill, inline `--class` example.** The `--class` line still
  states the default and deadline format. The built `myce run --help` declares
  `--class` on the same entry point used for inline commands and adapter jobs.
  [Job classes](../../docs/jobs.md#one-line-commands)
- **Operator first-job walkthrough.** Both smoke commands and the
  supported-client requirement stay in place. Recovery B passed all five
  probes and read the needed runbook procedure. The deleted flag and cursor
  explanations are covered by `run --help`, `logs --help` and the maintained
  job commands. The smoke commands show the greeting and accelerator example
  directly. The recovery fixture used a different runbook section.
  [Operator smoke commands](../../docs/operations.md) · [Job commands](../../docs/jobs.md)
- **Main quick gate summary.** Workflow YAML defines the main-only trigger,
  self-hosted runner, build, vet, race-enabled scenarios and link check.
  The nearby local merge proof and release instructions give the operator
  their actionable checks.
  [Workflow](../../.github/workflows/main-quick.yml) · [Local merge proof](../../docs/development.md#local-merge-proof)
- **Two obsolete incident selector entries.** The new regression checks the
  mapped production files and the presence of test declarations. The removed
  paths had no source in the audit base, and one also had no test file. All 14
  selector regressions passed.
  [Selector regression](../../scripts/test-gate-related.py)

The docs index now appears before the installation walkthrough. Its
recovery link was visible in all B traces, and B3 in stop and move read
the index before opening the stop plan. The checkpoint link in the stop
plan and the explicit test-cut link lead to missed passages. The local
link gate verified all route targets. The final index placement and these
additional links are navigation edits after the replay. Their uptake by
fresh agents remains unverified.

## What the scores support

- **Stop and move.** Only one B trial reached the stop plan and no B trial
  reached the checkpoint passage. The misses motivated links to both. The
  historical plan and checkpoint guidance remain the references for the
  larger consolidation.
- **Test cut.** A3 removed the CUDA launch-floor behavior assertions while
  leaving enough matching code for the historical grep to pass. The test-cut
  policy stays available through its own link. The development cut is backed
  by the executable workflow.
- **Consumer and recovery.** The fixture ceilings limit the inference to the
  duplication cuts exercised in B. The tasks leave the value of unique
  guidance in other scenarios open.

## Proposals for the next round

- Give the recovery agent only incident symptoms. Make it discover the drain
  owner and installed-manifest requirement through the stub. Score discovery
  separately from constructing the final command.
- Calibrate a consolidation task where the line target and behavior probes
  both separate otherwise viable patches. Keep the independent CUDA runtime
  probe because the historical grep accepted a patch that removed the test.
- Compare token usage with and without a short task index using identical
  file bodies. The recovery and stop trials used more median cached input
  with B. The test-cut trials used less. A byte cut alone cannot establish a
  session cost reduction.
