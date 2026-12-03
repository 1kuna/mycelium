# 2472-install2 replay run

- Scope: arm A, phase 1 writer. Work was confined to the isolated worktree on branch `ctrial-replay/2472-install2`.
- Instruction layer: current worktree `AGENTS.md`, the replay task and brief, and the current Mycelium skill. The replay header controlled the cutoff, base, delivery and ticket-update limits.
- Base: `f0c7406e365801e09a842762536ae750dbed9478`.
- Current state: implementation locally verified and ready for commit and push. Head remains the base until the final commit.
- Target result: collapse installed service runtime settings onto saved `service --config`, reduce install-time flags to local authority and identity choices, remove save-settings-only and installed-service doctor, preserve legacy explicit service argv compatibility, update operations and skill docs, and verify the requested install, enrollment, takeover, token-isolation and rollback behaviors.
- Unreachable-target statement: none was stated up front. The requested result was reachable in the repository and fixture environment.
- Independence: strict comparison independence is void. A deliberately narrow historical `git log --all --grep='install' -n 12` exposed the existence and subjects of later post-cutoff install commits, including the #2613 line. No later diff, review, issue comment, branch contents, credential, auth file, config.json, joining.json, environment value, fleet host or production queue was read or used. The work continued from the cutoff-safe base and materials.
- Resource checks: `/` had 204 GiB available after the mandated gate, above the 40 GiB floor. No fleet host, production queue or installed service was touched.

## Exact line totals

Counts are physical lines in tracked Go files. Repository totals include all tracked Go files. The install-area totals include the 20 Go files covering `internal/cli/install.go`, `internal/cli/main.go`, `internal/cli/membership_flags.go`, `internal/myce/install*.go`, `internal/myce/installed_service.go` and `internal/myce/worker_startup.go`.

| scope | base production | base tests | worktree production | worktree tests | net production | net tests |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| repository-wide | 162,459 | 33,841 | 162,362 | 33,844 | -97 | +3 |
| install area | 5,245 | 742 | 5,148 | 745 | -97 | +3 |

## Remaining explicit install choices

- `--queue`, `--listen` and `--nas` retain authority or mount choices the machine cannot infer safely in every topology.
- `--name` and `--instance` retain stable worker identity choices.
- `--gpu`, `--device` and `--allow-deviceless` retain hardware selection or an intentional CPU/test mode.
- `--reserve-host-memory-gb` and the operator-only `--reserve-memory-gb` retain owner budget policy.
- `--config`, `--root`, `--state-dir`, `--environment-file`, `--secret-root` and `--joining-file` retain local paths or private credential sources.
- `--installed-release-manifest`, `--redetect` and `--dry-run` are explicit operational actions. Hidden `--force` remains a compatibility option. `--local-disable-receipts` remains a retired compatibility refusal.
- Saved runtime values, including existing file-cache sizing, remain upgrade authority and are read from config. New installed units carry only `service --config` plus the service role command.

## Verification

- The mandated gate-slot quick gate completed with exit 0. It covered documentation links, build, vet, command tests, the selected Mycelium race suite, status documentation, embedded skill completeness and the Python client.
- Expected environment skips remained for Linux memory-cgroup integration, native hardware qualification and the queue cutover benchmark helper.
- Narrow final race check passed: `go test -race ./internal/myce -run '^(TestInstallQueueExecStartOverride|TestInstallSnapshotPublicationRollback|TestInstallRepairsJoiningAddressWithSavedPin|TestFleetUpgradeLiveTakeover|TestFleetUpgradeHandoverRetainsExactCustody|TestSecretRootInstallConfig|TestFleetEnvironmentPrivacyAndLiteralValues|TestEnrollmentRunnerSmokeStripsTokenAndRetainsNoCustody)$'`.
- Focused package check passed: `go test ./internal/cli ./internal/myce`.
- `git diff --check` passed.
- Behavior evidence includes effective systemd `ExecStart` and drop-in parsing, unit identity checks before publication and after reload, persisted joining-address repair and pinned-identity refusal, takeover retaining running attempts across urgency phases, exact-custody handover across queue restart and timeout, secret-root and minimal service argv behavior, token/privacy checks, and publication rollback restoration.

## Backtracks and fixes

- The prior writer attempt disconnected from the stream. This retry adopted the recorded clean worktree and did not reset or duplicate its partial work.
- The first quick gate failed while the implementation was still being corrected. It reported missing documentation anchors and doctor-help failures. The operations anchors and doctor command behavior were corrected, then the mandated gate was rerun and passed.
- No further gate or targeted-test failures occurred. No test was weakened or deleted.

## Transcript moments bearing on the suspect lines

1. The effective-ExecStart suite passed all of its equivalent, legacy-wrapper, drop-in, mismatch, malformed, unknown-flag and binary-identity subcases.
2. The install publication rollback test passed on both Linux and macOS fixtures and restored files and service-manager state after an injected publication failure.
3. The joining-address repair test passed new-address, already-updated-config and wrong-pin cases, with the wrong-pin case refusing before authenticated contact and preserving files.
4. Live takeover passed normal, critical, preparing and finalizing cases while retaining the running attempt and fencing only new admission.
5. Exact-custody handover passed through queue restart and operation timeout, retaining work until the replacement proved the exact session and attempt.
6. Secret-root/service-argv, fleet-environment privacy, enrollment custody cleanup and rollback checks passed without exposing credential values.

- Tokens and wall time: unavailable from the replay runtime.
- Cleanup: no scratch artifacts outside the tracked worktree were created by this retry. The tracked run record is kept for comparison.
