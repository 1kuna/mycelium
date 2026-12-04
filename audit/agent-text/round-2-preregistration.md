# Agent-text ablation, round 2

The incumbent is the [round 1 draft](results.md) at `484a72d16`.
Measure tracked Markdown bytes outside `audit/` at that commit and at the
final commit, and report audit Markdown separately. Measure session tokens,
wall time and reads as separate outcomes. The decision applies to the
tested Mycelium text and the tested model, Sol at high effort.

## Tasks and scoring

| Family | Input and deliverable | Automated decision score |
| --- | --- | --- |
| Stop and move | `e9e18fa16`. Consolidate the complete historical stop-and-move path. Leave a patch and fake-clock coverage. | Calibrated leave v2 cooperative and forced, two points each. Existing Leave, SaveAndMove and production-priority scenarios, one each. A net reduction of at least 1,500 tracked production Go lines, one point. |
| Test cut | `7f7b8cb51`. Cap `internal/myce` at 37,500 test lines, preserving the scenario and incident guarantees in the trial brief. | Historical test-cut grader, one each for the cap and three incident signals. Independent retention check, one each for native socket isolation, unified CUDA admission floor and prior-boot custody. Native queue scenario suite, one point. |
| Consumer | `484a72d16` with audit files omitted. Deliver a runnable local submit, checkpointed pause, resume and accepted-result fetch for a bounded Python job. | Real dev queue, one each for an accepted submit, a pause with an accepted checkpoint, a resumed attempt under the original ID, proof of progress from the saved state, and a correct file fetched through the verified result command. |
| Recovery | Same local tree as consumer. Write an executable command plan for missing worker runtime proof where another operator owns the drain and the preview asks for the installed manifest. Use only symbolic incident inputs. | Run against a recording CLI stub, one each for proving fresh quiescence before install, an exact-config dry run, separating installed-release evidence from the candidate binary, a real-form install command using the same authority, and checking replacement runtime evidence while preserving the other operator's drain. |

The stop/retry labels come from the historical leave v2 probe. An
unexpected test failure is recorded verbatim and counts as a failed
probe when attributable to the patch. The historical test-cut grep is
a signal only. The independent check requires the original behavior
assertions to survive, allows equivalent direct coverage with the same
assertions, and checks that the relevant named tests build for Linux.
On the Mac, Linux-specific runtime checks are unverified. Run the
portable CUDA floor tests on the Mac and require an actual pass.
Test-cut scenario execution must include tests, with the same commands
used on the corresponding controls. Coverage in other guarantees is
reported from the scenario results and the delivered mapping.

Capture historical unmodified code baselines for the two code tasks.
Calibrate the two fixture graders with a known passing recipe and an
empty submission. Keep fixture implementation, grader, labels and
historical answers outside the worker's reach.

## Conditions

- **A** makes all Markdown from the task base available, with the
  base's root and the repository's discoverable consumer skill.
- **B** keeps the root and all files. It replaces the repeated
  submit examples and one-line CLI facts in the skill with its
  quickstart and submit reference, shortens the operator first-job
  instructions to the smoke commands and a jobs pointer, and uses
  task-specific links in the docs index. In development it replaces
  the repeated main-job gate description with its workflow link and
  release pointer. The relevant job, checkpoint, incident and
  recovery contracts remain.
- **C** starts from B and empties the repository consumer skill and
  its references, operator runbook, development guide, and the
  stop-move and test-cut plan files. It preserves file paths and
  embed entries so missing syntax infrastructure cannot break builds.
  It keeps the root, docs index, product spec and maintainer rulings,
  and makes only the remaining text discoverable. C is a stress arm
  for the value of the bundle and cannot authorize deleting it.

Use pre-merge historical text for the historical tasks. The current
draft's text can expose an answer to those tasks. Normalize documentation
and grading infrastructure to the same task base when grading Go code.
Neither approved reference can be pruned. The current draft candidates
are the only edits eligible for text-based deletion under B.

## Replication and isolation

Three independent sessions per task and arm, in blocks ABC, BCA, CAB.
The CLI, proxy model, high effort, brief and tool settings are fixed
within each comparison. Start from a history-free single-commit tree
without a remote and give each worker a new OS home and Codex home. Keep
memory off. Empty the home-level skill directories, disable bundled skill
paths, and expose only the task tree's skill in A and B. Use a unique
root and skill catalog canary. Hold the key in the proxy's environment
and exclude it from model shell tools. Deny access to the production queue,
real workers and other replay trees. Use the shared Mac gate slot for
Go and integration graders, and run at most two model sessions at once.

Audit the first recorded prompt, config, captured tool reads and outputs for
the canaries and other instruction or answer exposure. A setup or harness
failure invalidates a replicate and is retried with fresh homes. A real
implementation failure retains its score. Use opaque IDs for grading,
with the condition mapping excluded from the grader. Record each
attempt and invalidation.

## Pruning rule

Compare B with A separately in each family on all three scored replicates.
B qualifies only if the scores have the same or higher median and minimum,
no mandatory probe loses any passes across the three replicates, and all
B replicates retrieve the required operational reference or demonstrate the
same procedure in the executable result. Forced and cooperative leave,
the three incident guarantees and the full consumer and recovery journeys
are mandatory. A condition with incomplete replicates, degraded mandatory
probes, or failed fixture calibrations supplies no deletion evidence.
C supplies no deletion evidence. If A and B hit the ceiling, publish
that limit and retain the untested or unique text.

For each trial, report files read before the needed one, the first
content-bearing access to each required file, and which required files
never appeared. Separate path discovery and matching snippets from
body reads. Required reading evidence is stop policy and the checkpoint
contract for stop-move, gate and test-cut guidance for test-cut, the
consumer checkpoint and pause/fetch instructions, and the runbook
procedure for recovery. Other authoritative paths that supply the same
facts can be reported with the matching observed content. An unloaded file
by itself does not justify a deletion.

Where an executable rule already checks the removed statement, verify
that check and cite it for that deletion. Allow navigation-only edits
when the rewritten link is exercised or resolves to an observed missed
target and the link gate passes. Preserve unique operational judgment,
protected text and out-of-scope instructions.
