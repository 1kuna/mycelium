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
