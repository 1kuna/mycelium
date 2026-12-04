# Mycelium v3

- Follow the [approved product spec](docs/design-proposal.md) and
  [maintainer rulings](docs/DECISIONS.md). Find guides in the
  [docs index](docs/START-HERE.md#where-to-go-next).
- Keep features usable and testable on a laptop without a GPU.
- Follow the [staged shared-queue design](docs/design-queue-beyond-one-host.md)
  (MY-40). SQLite stays authoritative until the stage 3 cutover.
- For network, remote storage and bulk I/O, snapshot under `q.mu`, work
  outside it, then recheck the fences. Output verification under the lock
  stalled fleet control transactions (#80). Local SQLite commits and small
  local state writes can stay under the lock.
- Update the [consumer skill](skills/mycelium/SKILL.md) in the same change
  when submission, waiting, status, result retrieval or holds change.
- Use the [local merge proof](docs/development.md#local-merge-proof).
  Reset development and test tooling when it blocks the work.
- Protect running production jobs and fleet credentials. Keep private host
  details, paths and secrets out of this public repository. Follow the
  [operations runbook](docs/operations.md) for releases and live fleet work.
