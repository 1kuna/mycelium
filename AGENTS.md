# Mycelium

- Read the [approved spec](docs/design-proposal.md) and [maintainer rulings](docs/DECISIONS.md) for the behavior you are changing. Keep it usable and testable on a laptop without a GPU.
- Keep network, remote storage and bulk I/O outside `q.mu`. Snapshot under the lock, then recheck custody before publishing. Bulk verification once stalled every host's control transactions (#80).
- Publish consumer workflow changes in the same release's [embedded skill](skills/mycelium/SKILL.md).
- Protect customer work and fleet credentials. Use the [runbook](docs/operations.md) for live changes and keep deployment details private.
