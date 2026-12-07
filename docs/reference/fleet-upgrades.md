# Fleet release convergence

The [runbook](../operations.md#rolling-fleet-upgrades) covers approving a target
and checking the queue and worker versions. A status row names the current
reason a service is behind. An offline worker waits for its next check-in.
An online worker with unproven takeover waits for its execution obligations
to settle.

## Failure codes and repairs

Repair the cause locally through the authorized owner. An eligible service
can retry after the 15-minute helper budget. A new service process or target
can retry sooner. If a helper stops reporting before verification, status
shows `update_not_verified`. Inspect the service manager and the local
`fleet-update.json` receipt. Preserve existing attempts and their custody when
recovering a service.

Local installer and service updater failures. Updater reports expose a fixed
`failure_code`.

| Code | Next step |
| --- | --- |
| `fleet_authorization_refused` | The authorization call failed, or its returned proof failed readiness/session checks. Inspect `authorization_cause` and the diagnostics below. |
| `fleet_authorization_transient_load` | The authorization request received HTTP 429 and the existing client retry ended before authorization succeeded. Restore queue capacity and check service health. |
| `fleet_instruction_stale`, `fleet_ack_stale`, `fleet_maintenance_changed` | The queue no longer authorizes the update. Check the target and running session. |
| `fleet_ack_failed` | Restore authenticated queue connectivity. |
| `fleet_artifact_download_failed`, `fleet_artifact_transfer_failed` | Restore connectivity to the queue and its publisher; check local disk space. |
| `fleet_artifact_refused` | The bytes did not match the signed size or hash, or the publisher refused. Repair publication or approve a corrected release. |
| `fleet_staging_write_failed`, `fleet_publish_failed` | Repair access or space in the installed binary's directory. |
| `fleet_disk_preflight_failed` | Restore disk space or quota for staging and publishing. The helper received `ENOSPC` or `EDQUOT` before replacing the installed binary. |
| `fleet_signature_refused`, `fleet_publisher_mismatch`, `fleet_publisher_unavailable` | Verify the signed release and the locally provisioned publisher key; rotating trust is local provisioning. |
| `fleet_darwin_identity_refused` | The candidate's signing identity differs from the installed one. Never re-sign locally to bypass it. |
| `fleet_candidate_invalid` | The candidate does not run or reports another version, target or protocol. Publish a corrected release. |
| `fleet_version_refused` | Downgrade or same-version different bytes; compare running, installed and approved versions. |
| `fleet_install_changed` | The installed bytes or settings are neither the running nor the release's. Reinstall through the installer owner. |
| `fleet_binary_unavailable`, `fleet_existing_service_unavailable` | Restore the installed binary and verify the running service. For an enrolled worker sending no runtime proof, follow [missing runtime proof](../operations.md#recover-a-worker-missing-fleet-runtime-proof). |
| `fleet_recovery_not_quiescent` | Keep the host drained or disabled. Wait for queue and local custody to release, and confirm fresh worker check-ins. |
| `fleet_recovery_worker_unproven` | Verify the selected worker, its fresh enrollment session and the service-manager PID. |
| `fleet_recovery_slot_mismatch` | Verify the installed slot matches the active service's kernel executable mapping. Inspect an interrupted publication or unusable process observation before retrying. |
| `fleet_recovery_manifest_required` | Linux hides the executable mapping and the signed installed slot could not be verified. Supply the installed release's signed manifest with `--installed-release-manifest` and check the slot's version, hash and size. |
| `fleet_recovery_runtime_changed` | Check the selected service, session and host drain again. The operation's original evidence changed. |
| `fleet_config_invalid`, `fleet_service_invalid`, `fleet_install_invalid`, `fleet_state_invalid`, `fleet_local_file_invalid`, `fleet_preflight_failed` | Repair saved settings, file permissions or the private state directory through the installer. |
| `fleet_storage_preflight_failed` | Repair the named state or NAS root or mount through the storage owner. |
| `fleet_credentials_unavailable`, `fleet_queue_invalid` | Repair saved credentials or the queue address through the enrollment owner. |
| `fleet_instruction_invalid`, `fleet_target_invalid` | The instruction names another host, service or platform. |
| `fleet_helper_busy`, `fleet_helper_launch_failed`, `fleet_helper_launch_unclassified` | Inspect the transient updater's launchd or systemd registration and the local lock. |
| `fleet_receipt_write_failed` | Repair the state directory's space or permissions. |
| `fleet_restart_failed`, `fleet_health_failed` | The restart or the new process failed. Fix forward with a corrected release; old bytes are never restored automatically. |
| `fleet_failure_code_missing`, `fleet_failure_code_unrecognized` | The service sent no code, or one this queue does not know (for example from an older updater). Inspect its receipt locally. |

### Authorization diagnostics

For `fleet_authorization_refused`, the worker's service log records
`event=fleet_authorization`, and the updater writes its sanitized cause to
`fleet-update.log` in the service's state directory. The queue shows
`authorization_cause` in the service status. Correlate the worker and queue
records at the failing call; a later healthy status does not explain a past
failure.
