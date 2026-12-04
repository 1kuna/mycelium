# Agent-facing text inventory

Baseline `6eac979b0`. The corpus includes all tracked Markdown, agent entry points,
skill files, architecture proposals, runbooks, documentation evidence and READMEs.
This overcounts the text supplied to any one agent. The udev rules under
`deploy/` are machine configuration. There are no tracked Cursor or analogous
editor instruction files.

| File | Bytes | Lines |
| --- | ---: | ---: |
| `AGENTS.md` | 2,424 | 39 |
| `CLAUDE.md` | 11 | 1 |
| `README.md` | 4,351 | 103 |
| `apps/macos-menubar/README.md` | 4,072 | 93 |
| `clients/python/README.md` | 4,831 | 112 |
| `clients/python/tests/fixtures/README.md` | 152 | 2 |
| `deploy/README.md` | 2,093 | 34 |
| `deploy/gpu-telemetry/README.md` | 10,246 | 170 |
| `deploy/macos-nas-remount.md` | 3,899 | 90 |
| `deploy/xe-preempt-timeout/README.md` | 10,213 | 183 |
| `docs/DECISIONS.md` | 25,556 | 239 |
| `docs/START-HERE.md` | 10,256 | 228 |
| `docs/adapter.md` | 17,811 | 411 |
| `docs/benchmark-telemetry.md` | 1,107 | 24 |
| `docs/design-memory-v2.md` | 57,481 | 477 |
| `docs/design-proposal.md` | 25,405 | 458 |
| `docs/design-queue-beyond-one-host.md` | 33,252 | 510 |
| `docs/design-queue-core.md` | 30,162 | 548 |
| `docs/design-seamless-membership.md` | 18,281 | 123 |
| `docs/development.md` | 15,572 | 304 |
| `docs/environments.md` | 6,074 | 124 |
| `docs/evidence/xpu-health-access.md` | 1,964 | 40 |
| `docs/examples/run-anywhere/README.md` | 5,377 | 126 |
| `docs/extensions/AGENT-GUIDE.md` | 512 | 9 |
| `docs/files.md` | 10,389 | 215 |
| `docs/host-probes.md` | 2,750 | 57 |
| `docs/jobs.md` | 11,481 | 242 |
| `docs/native-isolation.md` | 10,689 | 204 |
| `docs/operations.md` | 38,309 | 758 |
| `docs/plan-magical.md` | 37,661 | 650 |
| `docs/queue-core-job-fields.md` | 6,365 | 55 |
| `docs/reference/fleet-upgrades.md` | 7,715 | 66 |
| `docs/scheduling.md` | 5,999 | 125 |
| `docs/services.md` | 3,396 | 78 |
| `docs/shared-queue-nas-qualification.md` | 28,729 | 399 |
| `docs/single-path.md` | 17,379 | 271 |
| `docs/status.md` | 98,896 | 413 |
| `env/mycelium-gate/README.md` | 1,835 | 42 |
| `skills/mycelium/SKILL.md` | 12,302 | 250 |
| `skills/mycelium/references/control.md` | 1,105 | 23 |
| `skills/mycelium/references/execution.md` | 2,617 | 60 |
| `skills/mycelium/references/portability.md` | 3,626 | 92 |
| `skills/mycelium/references/quickstart.md` | 1,968 | 66 |
| `skills/mycelium/references/results.md` | 1,308 | 32 |
| `skills/mycelium/references/submit.md` | 8,637 | 177 |
| `skills/mycelium/references/waiting.md` | 5,614 | 103 |
| `skills/mycelium/setup-project.md` | 3,294 | 78 |
| `skills/mycelium/t3-binding.md` | 1,982 | 47 |
| **Total (48 files)** | **615,148** | |

## Claim classification

The ranges below refer to the baseline. Rows group claims that share a source
and treatment. **D** means a copy of behavior already exposed by executable
code, types, configuration, generated output or a canonical document.
**E** means a property that can be enforced, with the current control or the
missing proof named where identified. **J** means source policy, recorded
evidence, rationale, operational judgment or an integration choice that cannot
be inferred solely from a local executable. Example output is D, while the
reason for choosing the worked example or interpreting a result can be J.
D is a removal candidate, including duplicated claims inside a mixed section.
The approved spec and maintainer rulings are protected in every category.

### Root rules

| Baseline lines | Class | Claim and treatment |
| --- | --- | --- |
| AGENTS 3–5 | J | Authority order and where to look up the current constraints. Preserve discovery. |
| AGENTS 6 | J/E | Laptop accessibility is a design criterion. Fake-hardware smoke and scenarios cover specific paths. |
| AGENTS 7–12 | D/J | The one-binary and staged storage architecture are specified in the design documents. The approved staging constraint is a judgment boundary. |
| AGENTS 13–14 | E | Inject time for queue decisions. Check direct wall-clock use in queue methods and scheduling, placement and queue files. Keep OS observation exceptions at those call sites. |
| AGENTS 15 | E/D | The named behavior is already exercised by fake-clock tests. Do not infer adequate coverage of every future path from a count of existing tests. |
| AGENTS 16 | D/E | `myce dev` already exercises its real control path on fake inventory via `TestDevStandaloneSmoke` and worker scenarios. |
| AGENTS 17 | J/E | Portable checkpoint format and ownership are an author-facing contract; torn generations, supersession and resumed publication have local probes. |
| AGENTS 18 | E | Attempt identity is carried by `Execution`; `TestAttemptProtocolStaleResultByKey` checks stale rejection through the API. |
| AGENTS 19–22 | E/J | Completion publication has a concurrency regression test. An arbitrary transitive call under the queue mutex requires design review; a syntax ban on file/network APIs would also reject valid local state commits. Keep the narrow reminder. |
| AGENTS 23–26 | J/E | Release-matched skill is an integration dependency. Embedding, links and runnable examples are testable. Whether a changed user workflow needs a guide edit still takes judgment. |
| AGENTS 28–33 | D/J | The development guide and workflow give the actual gates. The merge, release and test-tool discretion is policy and remains authoritative in the canonical record. |
| AGENTS 35–39 | E/J | Child environment exclusion is already exercised in `job_env_test.go`. Public-data handling and preserving customer work require operator judgment. |
| CLAUDE 1 | J | Cross-harness entry point. It imports the root instructions. |

### Documentation and skill claims

| File / baseline sections | D or E claims and their source | J claims and their source |
| --- | --- | --- |
| README, quick start and setup | D CLI flags, supported entry points and install snippets are resolvable via `myce --help` and release assets. E first local command via dev smoke. | Product orientation, platform tradeoffs, entry point and guide discovery. |
| apps/macos-menubar/README | D build commands and displayed fields track the Swift package and its view types. E package and endpoint tests can verify observed state. | Deciding whether to lend, permission/setup prerequisites and lid behavior. |
| clients/python/README | D signatures, defaults and reply fields track the SDK. E command, waiter and checkpoint examples can run with fake hardware. | Queue authority selection and advice for preserving portable progress across preemption. |
| clients/python/tests/fixtures/README | E Fixture/source consistency is validated by the Python contract tests. | Explains why test fixtures live in a separate location. |
| deploy/README | D Service arguments and unit/plist file locations are in the templates. E installation verification belongs to the installer tests. | Development templates versus installed authority and who may change it. |
| deploy/gpu-telemetry/README | D broker protocol, arguments and scripts are executable. E read-only boundary, socket checks and laptop fixtures cover the broker contract. | Device permissions and a separately authorized installation or group change. |
| deploy/macos-nas-remount | D options and exit codes can come from the helper. E hold and retry state transitions can be probed locally. | SMB authority, installation, manual hold clearing and safe removal. |
| deploy/xe-preempt-timeout/README | D udev match and write are in configuration. E predicates for approved install, verification and rollback are checkable. | Physical kernel/driver tradeoff and authorization for hardware changes. |
| docs/DECISIONS, 1–11 and old numbers | E placement, resource accounting, no token inheritance, file retention, compatibility and release obligations expose specific runtime probes. D historical implementation details repeat code only where a test or type agrees. | Maintainer statements, cited reasons, cross-project priorities and stable ruling IDs. Protected source. |
| docs/START-HERE, steps 1–4, submit explanation and index | D command syntax and result fields are available in help and types. E local examples and returned-file verification can run against dev. | A reader's route from setup to a useful job, choice of progression and where to find each source contract. |
| docs/adapter, entry, init, notification, extensions, migration and debug | D keys, CLI spellings and payload shape in schemas and help. E lintable lock/target compatibility, notification and extension qualification probes. | Source and release boundaries, avoiding unnecessary pinning, when to convert an existing project, recovery after an unconfirmed submission, and meaningful parity/diagnostic evidence. |
| docs/benchmark-telemetry | D field spellings in receipt code. E receipt association can be tested. | Interpretation and limits of the benchmark evidence. |
| docs/design-memory-v2, summary through appendix E | E pool accounting, floors, pressure stops, measured containment and acceptance replays. D descriptions of already implemented samplers and old mechanisms can be checked against current code. | Physical assumptions, rejected designs, measured evidence, allowed limits, rollout order and unresolved calls. The approved direction is linked from MY-60. |
| docs/design-proposal, product through scope | D command spellings and declared fields are recoverable from CLI and schema. E job lifecycle/retry, scheduling, checkpoint custody, host loss, upgrade and fallback behavior also have executable contracts. | Product boundary, consequences, policy when alternatives compete, scope and rationale. Protected source. |
| docs/design-queue-beyond-one-host, recommendation, comparisons, rollout/cutover | D preflight commands/flags and implemented storage fields can derive from code. E coordinator fencing, retention, degraded operation and cutover checkpoints can be exercised with disposable database tests. | Measurements, single-authority choice, dependencies, staged activation, owner consent and safe recovery of live data. The approved design is linked from MY-40. |
| docs/design-queue-core, measurements through swap gates | D old/new type inventories restate type shape where current. E one-writer behavior, deterministic timers, projected views, compatibility and latency checks are executable. | Data-model rationale, the measurements, what to retire, ordering of the live swap and remaining risks. |
| docs/design-seamless-membership, journeys through decisions | D platform values and existing wire statuses. E freeze, save, resume, leave and sleep behavior have testable transitions. | Why those transitions are chosen, manual/host limits, phases and approved behavior under MY-65. |
| docs/development, laptop/release/gates/components | D command lines, default ranges and always-run test inventory can be read from scripts and CI. E core proof, command build, release replay and schema regression live in the gates. | When to run expensive proof, how to interpret gates and evidence, debugging workflow, deployment safety and private authority. |
| docs/environments, lock, discovery, library/cache and tools | D fields and recognized locks can derive from schemas and resolver output. E targets/lock/platform matches and environment hygiene have local probes. | Which environment to author, why to choose an eligible lock, repair and qualification decisions. |
| docs/evidence/xpu-health-access | E installed probe/socket predicates can be checked. | Evidence of the observed access issue and why its fix was selected. |
| docs/examples/run-anywhere/README, checkpoint recipes | D the runnable sample is in the example and SDK. E save/restore recipes can be exercised with fixtures. | Backend selection, comparison, portability and trainer integration choices. |
| docs/extensions/AGENT-GUIDE | D adapter workflow duplicates the target document. E generated CLI links and documented anchors are checkable. | Stable entry point for scaffolded callers plus direction to bounded diagnostic reporting. |
| docs/files, inputs/outputs/retention/checkpoints | D request and manifest fields can be read from schema. E byte verification, custody, expiry and exact-generation races need actual file tests. | Data placement, copy ownership, cleanup authority, platform compatibility and how to make a recoverable save. |
| docs/host-probes, inventory, memory, owner, health | D observation fields and freshness values derive from status types. E platform, provider and health refusal behavior has probe fixtures. | Measurement precedence, caveats and host qualification. |
| docs/jobs, batch/pieces/control/deadlines/wait | D YAML and flags derive from schema/help. E key, revision, release and dependency invariants must be exercised through the actual queue. | Duplicate-versus-new-work decisions and use of pause, deadline or production drain. |
| docs/native-isolation, modes, credentials, platform setup | D option and exit names come from schema and code. E environment allowlist and sandbox boundaries need platform-specific checks. | Threat model and residual limits, approved operator changes and diagnostics. |
| docs/operations, install, activation, upgrades, recovery, daily controls | D command flags, status fields and fixed codes derive from CLI/types. E preflight, verified installs, skill bundle, clean generations, role and custody proof can be exercised. | Authorization to touch live hosts, private credentials, deliberate order of cutover/recovery, preservation of accepted evidence and operator-based changes. |
| docs/plan-magical, diagnosis through open decisions | D current subsystem/file counts are snapshot facts, not standing rules. E deterministic replay, scenario equivalence, budgets and compatibility can be measured. | Incident history, direction, acceptance criteria, sequencing with active refactors and unresolved design questions. |
| docs/queue-core-job-fields, Job and Copy | D field spellings and counts describe a historical version of the Go types. E compatibility requires fixture or schema comparison, beyond reading a list. | Whether a value must persist, can be reconstructed, or is required by an older consumer. |
| docs/reference/fleet-upgrades, failure codes and repairs | D error codes originate in runtime types. E diagnostic paths and failure classes need tests beyond table checks. | Interpretation and repair order require human or operator authority. |
| docs/scheduling, declarations/pressure/policy/usage | D fields, defaults and output keys derive from code/help. E ranking, memory, bounds, fairness and retained evidence are observable in scheduling scenarios. | When to declare or pin a requirement, how to scope a priority policy, and compatibility approval. |
| docs/services, native sidecars | D config and health-check fields are typed. E order, release and endpoint contracts can be tested. | How to translate an existing server into a native job with usable readiness and portable outputs. |
| docs/shared-queue-nas-qualification, harness/data paths/load/results | D harness options and output fields derive from the source. E performance and no-impact checks should come from real measurements. | How to interpret the laptop sample, qualify real storage, select a volume and roll back safely. |
| docs/single-path, ranked items and rejected candidates | D implementation status and counts can be reconfirmed in code. E retained behavior and compatibility after deleting duplicates are testable. | Proposal history, evidence and approval boundaries. Active refactor reference rather than standing instructions. |
| docs/status, lines 1–104 | D flags, output types, status keys and enum values. E status exit classes, hold, upgrade and refusal behavior have contract checks. | How to interpret ambiguous observations and choose the appropriate view or next action. |
| docs/status, lines 105–end | D generated field names and types exactly duplicate the Go declarations. The executable already walks those types. Print the inventory on demand. | A short explanation is still needed for optional presence and projection redaction. |
| env/mycelium-gate/README | D lock and provisioning details in Pixi config. E environment proof via `check-gate-env.sh`. | Which queue catalog authority may register the environment and release meaning of a failure. |
| skills/mycelium/SKILL, header and submit | D supported platforms, flags, examples and receipt shape. E submission, verified delivery, key replay, adapter scaffold and memory behavior. | Skill discovery trigger, class, sizing and portability choices, failure/replay guidance. |
| skills/mycelium/SKILL, run anywhere and save progress | D schema and Python API spellings. E portability checks, actual restore, verified save and stop can be exercised. | Solve real platform gaps, choose a suitable checkpoint cadence and save portable state, especially under loss. |
| skills/mycelium/SKILL, wait through results/control | D typed status and commands. E delivery deduplication, idempotence, status, retention and exact release. | Handback versus waiting, what to do with holds, report to their actual owner and check result content. |
| skills/mycelium/SKILL, everything else | D command behaviors and retired names already appear in help or runtime errors. E host readiness proof and credential isolation. | Permission, recovering instructions, routing to deeper references and safe reports. |
| skills/mycelium/references/control | D flags, revision field and retired routes. E pause/cancel, unconfirmed response and exact release. | Use dependency ordering for stages; when to yield, cancel, resize or retry. |
| skills/mycelium/references/execution | D checkpoint/platform/cache and progress fields. E restored app state, diagnostic and cleanup probes. | How to choose save format, preserve compatibility, select card sharing or prove removal. |
| skills/mycelium/references/portability | D fields, lock syntax, platforms and status keys. E entry and environment compatibility checks. | Which portability fix or exceptional pin is warranted, and how to avoid losing useful hosts. |
| skills/mycelium/references/quickstart | D commands and example outputs. E runnable examples already have a Python quick-gate check. | A minimal useful ordering for new consumers and how to receive verified files. |
| skills/mycelium/references/results | D flags, result shapes, retention default. E output checksums and failed-file retention. | Expectations for reviewing content and using large outputs. |
| skills/mycelium/references/submit | D modes, size/input/model keys, environment syntax and flags. E source/key replay, target checks and mandatory minimum justification. | Choose a mode and a safe retry identity, avoid over-restricting work, state hard isolation/placement constraints. |
| skills/mycelium/references/waiting | D statuses, flags, pause and timeout constants. E runtime wait, notifier, release and retry behavior. | Choose interactive wait or handoff; diagnose each actionable hold without duplicating work or overriding operator decisions. |
| skills/mycelium/setup-project | D install locations and flags. E repeatable dev smoke, conversion and skill install. | Convert old callers without duplicating accepted work; fit approval and result validation to the project. |
| skills/mycelium/t3-binding | D notification fields and retry states. E canary register, event key and replay contracts. | How to bind the project webhook, protect its address and handle a wake or failed delivery. |

### Follow-up candidates

- Generate the queue-core field spelling inventory when the record swap is
  complete. Preserve decisions about which measurements and compatibility fields
  need to survive separately from the generated field names.
- Exercise the bundled skill with a real consumer task through local fake
  workers. The queue-development task cannot decide removal of integration,
  wait, recovery or checkpoint authoring guidance.
- Keep measurements and rejected designs reachable by the work they justify.
  Consolidation of active design work waits for the corresponding swap
  acceptance. A closed implementation ticket alone does not establish that all
  recovery and compatibility claims in its design are redundant.
