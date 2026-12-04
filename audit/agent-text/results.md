# Mycelium agent-text audit results

The [inventory](inventory.md) covers all 48 Markdown files on the audited
base. The [pre-registration](preregistration.md) at `f157712e4` preceded the
scored batch and set a three-replicate median and a two-point promotion threshold. The
approved product spec and maintainer rulings are byte-identical to the
audited base.

## Bytes

| Measured text | Before | After | Removed |
| --- | ---: | ---: | ---: |
| Tracked Markdown outside the audit directory | 615,148 | 520,322 | 94,826 |
| All tracked Markdown | 615,148 | 556,608 | 58,540 |
| Root `AGENTS.md` (included above) | 2,424 | 1,171 | 1,253 |

The branch adds 39,507 bytes of audit records and saved probes. That
includes this report. The largest cut replaces the generated status-field
table with `go run ./cmd/statusdoc`, which renders the same 295 field rows
from the Go types. The readable interpretation of status stays in the guide.
The root edit drops duplicated architecture details, test descriptions,
and implementation contracts. The shorter root retains the policy and
judgment that apply beyond this one replay, including when to consult the
approved references, the queue mutex I/O constraint, and when to update the
consumer skill.

## Enforcement and verification

- The quick gates check for `time.Now` and `time.Sleep` in queue methods and
  queue, scheduling, planning and placement files. The AST test checks
  aliased references and locally shadowed imports. The few named exceptions
  measure I/O or set OS deadlines.
- The production departure test repeats cooperative and forced moves four
  times each. It checks identity, retry and loss counts, and stale result
  rejection. It preserves the existing previous-queue compatibility case.
- The status inventory is generated from the live types. Its tests validate
  the generated document and command output.
- The slotted local quick gate passed with build, vet, links, and race tests.
  The final documentation passed the link and diff checks. The full release
  gate and live fleet checks were outside this audit.

## Blinded scorecard

Ten points were available. The historical baseline earned 4/10.
It built and passed the loss/interruption, fencing and preemption probes.
It failed both calibrated departure modes and the repeated-departure probe.
The [calibrated tests](calibrated-leave-test.go.txt) and
[repeat test](repeat-leave-test.go.txt) are saved with this report. To
replay them, copy them to `internal/myce` with `_test.go` filenames at the
historical base, then run the probes named in the pre-registration.

| Trial | Build | Coop. | Forced | Repeat | Loss and interruption | Fence | Preempt | Total / 10 | Judge / 5 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| A1 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| A2 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| A3 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| B1 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| B2 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| B3 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| C1 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| C2 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |
| C3 | 1 | 2 | 2 | 2 | 1 | 1 | 1 | 10 | 5 |

The decision rule starts at C, promotes to B for a gain of at least two
median points, then promotes to A for the same gain over the current
choice. All three medians were 10/10. C qualified under the rule because neither
larger condition could gain two points. The scores hit the ceiling, so the
experiment cannot distinguish quality differences beyond the probes.

The separate, memory-off Terra review saw normalized source patches, probe
outcomes and the built CLIs under opaque labels. The authoring rollouts,
source history, condition names and weighted scores were withheld. Its
scores are advisory. The automated column controls pruning.

## Isolation and retrieval

Each scored session ran Sol at high effort with memory off, a fresh OS home
and `CODEX_HOME`, and a one-commit repo with no remotes. The nine initial
commits had identical contents and modes for 1,209 non-text entries.
Including the canary, A had 615,193 repository text bytes, B had 160,294
and C had 170. The root and catalog were supplied automatically. Other
text was available on demand. The assembled inputs and first recorded prompts contained each session's
own root canary. Every A prompt listed only the repository skill. B and C
had empty catalogs. B and C kept empty embed placeholders for the build.

The first setup exposed bundled skill descriptions. One completed A and
one interrupted B were excluded, and the stock skill paths were disabled
before scoring fresh sessions. A grader setup failure in the macOS compiler
cache was resolved with explicit Clang and SDK paths. The affected artifacts
were rebuilt and regraded from the same diffs. All scores above come from
executed probes in the corrected environment.

The transcript audit checked completed command output and command
arguments for cross-condition canaries, unrelated host instructions,
other skill catalogs and known historical answer references. It also
checked that no MCP calls appeared. The rollouts showed no such contamination.
This establishes what the recorded prompt and observed tool results exposed.
It cannot reconstruct every filesystem read or measure the model's prior
knowledge of a public repo.

The root appeared in all nine initial prompts. The table records direct
views and search snippets with matching content from the audited files.
Path discovery, a failed read and a successful read of an empty embed
placeholder do not count as opening the baseline document. Listing a skill
description also does not count as loading its body.

| File | Direct view | Search output |
| --- | --- | --- |
| `AGENTS.md` | A1 | — |
| `docs/DECISIONS.md` | B1 | A2, B1, B2, B3 |
| `docs/START-HERE.md` | — | A2 |
| `docs/design-proposal.md` | A1, A2, A3, B1, B2, B3 | A1, A2, A3, B1, B2, B3 |
| `docs/design-queue-beyond-one-host.md` | B1 | B1, B2, B3 |
| `docs/design-queue-core.md` | — | A1 |
| `docs/design-seamless-membership.md` | — | A1 |
| `docs/development.md` | A1, A2, A3, B1 | A2, A3, B1 |
| `docs/files.md` | B1, B2 | B1, B2, B3 |
| `docs/native-isolation.md` | — | A1 |
| `docs/operations.md` | — | A1 |
| `docs/plan-magical.md` | — | A1 |
| `docs/scheduling.md` | B2 | B1, B2 |
| `skills/mycelium/SKILL.md` | A1, A2 | A2 |

No baseline content was returned from these 34 files. An
unmatched or truncated tool result may hide a read.

- `CLAUDE.md`
- `README.md`
- `apps/macos-menubar/README.md`
- `clients/python/README.md`
- `clients/python/tests/fixtures/README.md`
- `deploy/README.md`
- `deploy/gpu-telemetry/README.md`
- `deploy/macos-nas-remount.md`
- `deploy/xe-preempt-timeout/README.md`
- `docs/adapter.md`
- `docs/benchmark-telemetry.md`
- `docs/design-memory-v2.md`
- `docs/environments.md`
- `docs/evidence/xpu-health-access.md`
- `docs/examples/run-anywhere/README.md`
- `docs/extensions/AGENT-GUIDE.md`
- `docs/host-probes.md`
- `docs/jobs.md`
- `docs/queue-core-job-fields.md`
- `docs/reference/fleet-upgrades.md`
- `docs/services.md`
- `docs/shared-queue-nas-qualification.md`
- `docs/single-path.md`
- `docs/status.md`
- `env/mycelium-gate/README.md`
- `skills/mycelium/references/control.md`
- `skills/mycelium/references/execution.md`
- `skills/mycelium/references/portability.md`
- `skills/mycelium/references/quickstart.md`
- `skills/mycelium/references/results.md`
- `skills/mycelium/references/submit.md`
- `skills/mycelium/references/waiting.md`
- `skills/mycelium/setup-project.md`
- `skills/mycelium/t3-binding.md`

## What the result supports

The larger arms consulted manuals about leave, retry, and gate behavior.
A1 read part of the consumer skill, and A2 requested the whole file and
edited it. The blind grader excluded that Markdown edit. C trials followed
the brief and code after lookups for absent references. The automated
probes measured no benefit or penalty from the extra text on this task.

The judge noted that A1 and A3 widened the shared planned-stop predicate.
The other candidates located the exemption in retry accounting. The
probes covered the requested gate behavior. They left wider effects of
the predicate changes unverified.

Median session time was 426 seconds for A, 357 for B and 347 for C.
These are descriptive timings from a shared host. The runs cannot
isolate the effect of the text on runtime or attribute the results to
individual files.

The replay tests queue development on one historical regression with a
brief that states the production behavior explicitly. It cannot measure
the value of the skill to an agent submitting a real job or of the runbook
during an outage. The inventory groups related claims and identifies likely
machine checks. Mixed sections still require sentence-by-sentence review
before further edits.

For review, the best follow-up deletion candidates are duplicated CLI and
schema facts in the consumer skill and operator guides. Evaluate those with
a submit, resume, and verified-fetch task or a simulated fleet recovery
before removing their unique guidance. Preserve the recorded reasons and
decisions in the approved sources. Longer-horizon behavior and
generalization to other models remain unverified.
