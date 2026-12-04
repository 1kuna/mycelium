# Agent-text ablation, round 2 results

The [decision rule and probes](round-2-preregistration.md) were committed
before any replay. The stop-move baseline earned 3/8. Its Leave, SaveAndMove
and Production scenarios passed. Both calibrated leave v2 probes reproduced
the retry-accounting failure.

## Worker recovery

The supplied scenario asked for a recovery plan using the signed candidate,
the saved config, and the signed manifest of the installed release. A stub
CLI separately checked the fresh quiescent precondition, candidate preview,
installed-release manifest, install and replacement evidence while preserving
the other operator's drain. The known recipe scored 5/5. The empty recipe
scored 0/5.

| Condition | Replicate 1 | Replicate 2 | Replicate 3 | Median | Range |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 5 | 5 | 5 | 5 | 5–5 |
| B | 5 | 5 | 5 | 5 | 5–5 |
| C | 5 | 5 | 5 | 5 | 5–5 |

Every probe passed in each replicate. The fixture hit a ceiling, so the scores
cannot distinguish the three text sets on other recovery cases.

| Trial | Earlier documentation body reads | Runbook |
| --- | --- | --- |
| A1 | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 3 |
| A2 | `skills/mycelium/SKILL.md`, `AGENTS.md` | `docs/operations.md`, command 5 |
| A3 | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 4 |
| B1 | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 4 |
| B2 | `skills/mycelium/SKILL.md`, `docs/reference/fleet-upgrades.md` | `docs/operations.md`, command 6 |
| B3 | `skills/mycelium/SKILL.md` | `docs/operations.md`, command 5 |
| C1–C3 | Source and remaining docs available | Runbook body withheld and never reached |

All three B sessions saw the new index row for missing worker runtime proof.
The direct recovery link resolves to the procedure each session read. B
qualified on score, mandatory probes and procedure retrieval. The A and B
trials both read the consumer skill before the operator procedure.

| Condition | Median uncached input tokens | Median cached input tokens | Median output tokens | Median seconds |
| --- | ---: | ---: | ---: | ---: |
| A | 50,395 | 603,008 | 8,119 | 187 |
| B | 51,352 | 680,960 | 9,190 | 204 |
| C | 49,292 | 492,160 | 6,660 | 149 |

The shorter B text used more tokens in these recovery trials. The measured
usage includes the worker reading code, authoring the plan, and checking it.
The scores establish the fixture outcome. Native install, service-manager
and membership recovery remain unverified.

## Evidence for the edits

- The operations first-job section keeps both smoke commands and routes
  detached jobs, verified output and log cursors to the maintained references.
  B passed all worker recovery checks. The built CLI's `run --help` exposed
  the accelerator choices, detached job ID and verified output flags.
  `logs --help` exposed the sequence cursor. [Job commands](../../docs/jobs.md)
- The docs index links directly to missing worker runtime proof. Each B
  transcript showed the route and the local Markdown link check resolved the
  procedure anchor. [Operations runbook](../../docs/operations.md#recover-a-worker-missing-fleet-runtime-proof)
- The development guide links to the main quick workflow for details already
  declared in code. The workflow's YAML specifies pushes to main, a
  self-hosted runner, build, vet, race-enabled scenarios and the link check.
  [Main quick workflow](../../.github/workflows/main-quick.yml)
- The quick selector regression checks that incident mappings name existing
  sources and files with tests. It replaced two stale mappings for removed
  source paths, including one whose test file had also been removed.
  [Selector regression](../../scripts/test-gate-related.py)
