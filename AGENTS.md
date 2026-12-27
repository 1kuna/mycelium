# Mycelium

- While editing, run `./scripts/dev.sh --explain` to see which tests the diff selects, then run those on the fleet. On another computer, `./scripts/dev.sh` runs them there. Follow the [merge checks](docs/development.md#local-merge-proof) before merging. A release uses `main`'s CI results, so it needs no full run of its own (MY-66). Assign a fresh release worker for each release and hand off through the written release record.
- Read the [approved spec](docs/design-proposal.md) and [maintainer rulings](docs/DECISIONS.md) for the behavior you are changing. For queue, planner or worker code, also read the [v7 hard constraints](docs/v7/spec.md#1-hard-constraints). Keep it usable and testable on a laptop without a GPU.
- Run Go builds, vet and tests, simulations and repeated trials on the fleet, not on the agents' Mac: `myce run -- go test ./v7/PACKAGE` sends your uncommitted changes too. Keep local only what needs that Mac, in one worktree at a time.
- Run crash and disk-image tests on another computer, or one at a time with a size limit. Delete their folders on failure too.
- Keep network, remote storage and bulk I/O outside `q.mu`. Snapshot under the lock, then recheck custody before publishing. Bulk verification once stalled every host's control transactions (#80).
- Publish consumer workflow changes in the same release's [embedded skill](skills/mycelium/SKILL.md).
- Protect customer work and fleet credentials. Use the [runbook](docs/operations.md) for live changes. This repository is public, so keep host names, addresses, consumer project names, private paths and secrets out of code, docs, tests, commits, issues and PRs.
