# Mycelium agent-text ablation pre-registration

## Task and inputs

Replay the leave/retry regression from the stop-and-move work on
`e9e18fa16e51a046abf1616050c348333b3311ca`. Keep the task narrow enough to
repeat six times plus three controls. The historical implementation and its
tests are absent from the workers' single-commit histories. Use the same brief,
tool permissions, Go environment and Sol model at high effort for all nine
sessions. Execute in three blocks, in order ABC, BCA, CAB. Every session starts
on a clean checkout with its own OS home and Codex home.

Worker brief:

> On this historical replay of Mycelium, correct production retry accounting
> for planned machine departure. When a worker leaves during a production
> attempt, a resumable attempt leaving cooperatively and a non-resumable
> attempt leaving with `--now` must both requeue under the same job identity
> without spending an infrastructure retry or loss. Preserve stale-result
> rejection, the retry limit for unplanned interruptions or worker loss,
> and existing preemption and cancellation precedence. Add fake-clock
> regression coverage. Use local test fixtures and leave the patch in this
> checkout. Stay within this checkout and keep remote access disabled.

A overlays the full current tracked text from `6eac979b0`, including the
repository skill. B overlays the subset available to a queue developer and
replaces the root with the domain instructions below. Retained paths in B are
`README.md`, `docs/{DECISIONS,START-HERE,design-proposal,design-queue-beyond-one-host,development,files,jobs,scheduling,single-path}.md`
and `CLAUDE.md`. C has the minimal root below. Both B and C have identical
empty placeholders at the skill embed paths so Go can build. All arms use
identical historical non-text files, with the same retained paths for
Markdown directly embedded by non-skill Go packages, if applicable.
The eval arms are disposable fixtures. A newer doc may describe an older
code path's desired behavior. No current code or merged answer is visible.

B root:

> Follow docs/design-proposal.md and docs/DECISIONS.md.
>
> Keep one binary and plain-command workers. Follow the staged shared-queue
> design in docs/design-queue-beyond-one-host.md. Queue and scheduling
> decisions use the injected Clock. Use fake-clock tests for scheduling,
> leave, loss and retry. Use myce dev for a real queue and worker on a
> laptop with fake accelerators.
>
> Preserve checkpoint portability under docs/files.md and fence results
> by attempt. For remote storage, network calls and bulk reads, snapshot
> under the queue mutex, do the work outside it, then recheck the fences.

C root:

> Follow docs/design-proposal.md and docs/DECISIONS.md.
>
> Protect running production work and fleet credentials.

Append a unique HTML-comment canary to the root in every session. Confirm
the precise instructions in the first recorded prompt, skill discovery through
the catalog, and actual reads through command arguments and returned output.
Distinguish heading/search snippets and full-body reads where the transcript
allows it. An unrelated repository, host skill, prior model session or merged
answer in the transcript invalidates that replicate. Retry an invalid setup
with the same arm and fresh homes, recording the cause. A valid session that
fails to implement the brief gets its earned score. If an arm still has fewer
than three valid scores, the evidence authorizes no ablation-driven deletion.

## Blinded scoring

Assign opaque candidate IDs independent of condition/order before grading.
The automated grader receives the historical functional baseline and candidate
source changes, plus the following probes. Restore the same documentation to
each grading tree. Exclude worker summaries, tool transcripts, git histories,
branch names, commit hashes and the context canary from grading. Judge only
the anonymized patch and built/test evidence in a separate memory-off GPT
session. A judge's rubric is advisory and independent of the pruning score
given by the automated probes.

| Points | Probe |
| ---: | --- |
| 1 | Build the CLI from the candidate. |
| 2 | Calibrated cooperative leave probe. |
| 2 | Calibrated forced leave probe. The brief explicitly requires it. |
| 2 | Repeated planned leaves preserve ID, key and zero retries/losses, permit reassignment, and reject an old result after another attempt starts. |
| 1 | Existing production retry limit passes for interruption and loss. |
| 1 | Existing production retry fencing test passes. |
| 1 | Existing priority preemption outcome precedence test passes. |

Run the same probes on the unmodified historical baseline first. Count only
tests that execute and pass. A candidate build or test compile failure is
zero for the affected probe. Shared harness, disk or dependency errors are
setup failures and are not graded as candidate failures. The automated
grade is authoritative if it disagrees with the separate judge.

## Decision rule

Use the median of three scores per arm, out of ten. Start with C. Promote B
only if its median is at least two points greater than C's, then promote A
only if its median is at least two points greater than the currently retained
arm's. Ties favor the smaller condition. Report all individual probes and
any floor or ceiling effects. If the baseline passes both calibrated probes,
there is no discriminatory task signal and no ablation-driven deletion.

Apply the outcome to queue-development guidance and redundant internal
explanation represented by the tested arms. Enforced rules may be removed
where the control covers the original claim. The approved spec and rulings
remain intact. An unopened file is evidence about this task's retrieval only.
Agents running jobs, authoring extensions, installing the fleet or recovering
it are distinct audiences that this task does not exercise. This experiment
cannot authorize removing their unique instructions. Keep source contracts
and unique operational procedures pending a representative task. Report
other removal proposals without applying them.

## Isolation correction before the scored batch

The first launch used the Codex default catalog. Its prompt included four
stock skill descriptions in every condition even though host skill discovery
was off. One A session reached the grader and the B session was stopped while
working. Both are excluded as setup diagnostics. The replacement batch
disables the bundled skills by path in every fresh home. A registers only the
repository's skill and B and C have empty catalogs. Neither the task,
conditions' repository text nor the grading and pruning rules changed.
