# Mycelium

Mycelium shares work across several computers. An agent puts `myce run --` in front of a command, and Mycelium decides where and when it runs.

- **Before you change behavior,** read the [design](docs/design-proposal.md) and [what the maintainer decided](docs/DECISIONS.md). For the queue, planner or worker, also read the [v7 hard constraints](docs/v7/spec.md#1-hard-constraints).
- **Testing:** For the full suite, use `myce run --summary --entry mycelium-gate-full-linux`. For a change, `./scripts/dev.sh --explain` selects tests without running them. From the checkout, pass the printed `go test` command and its arguments to `myce run --summary --`. Mycelium sends uncommitted changes too. Run builds, vet, simulations and repeated trials through Mycelium as well. [Merge checks](docs/development.md#local-merge-proof) say what must pass before merging.
- **Crash and disk-image tests** can fill a disk. Run them elsewhere or one at a time with a size limit. Delete their folders even on failure.
- **The queue lock (`q.mu`):** keep network, remote storage and large file work outside it. Copy what you need under the lock, then check that the job is still yours before you publish. Breaking this once froze every computer (#80).
- **The [skill](skills/mycelium/SKILL.md) is what every other project's agents read.** When you change how a command works, change the skill in the same release. Keep it short: details go in its `references/` pages.
- **Releases and live changes:** protect customer work and fleet credentials. Follow the [runbook](docs/operations.md). A release uses `main`'s CI results, so it needs no full test run of its own.
- **This repository is public.** Keep host names, addresses, other projects' names, private paths, customer data and secrets out of code, docs, tests, commits, issues and PRs.
- Keep it usable and testable on one laptop without a GPU.
