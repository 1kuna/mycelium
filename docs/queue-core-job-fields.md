# Queue core job fields

This inventory applies to the queue record swap in [item 6](design-queue-core.md).
At the design merge, the Go types contain 160 direct members on `Job`
(150 JSON fields) and 21 on `Copy`. The design's estimate of 211
does not match the direct field count. Nested `Spec`, extension and recipe
members retain their existing contracts.

[The item 1 census](https://github.com/1kuna/mycelium/issues/2464)
counts job specs and route invocations. It establishes use of spec families,
including model snapshots, resumability and file delivery. Its captured
traffic includes job detail, waits and worker calls. It does not
identify which response fields each released client reads. Every existing
response field stays available under its current API contract, and a
stored compatibility field is removed only after the previous-release
reopen, write-back and worker checks pass.

## Job

| Treatment | Source or purpose | Fields |
| --- | --- | --- |
| Fact | Submission identity and execution contract | `Batch`, `CommandDiscovery`, `Dependency`, `EntryCoverage`, `EnvironmentLock`, `EnvironmentRecipes`, `ExecutionRelease`, `Extensions`, `FanOut`, `Front`, `ID`, `ModelEnvironmentKey`, `ModelEnvironmentNeedsSource`, `OwnerFrozen`, `Queued`, `ResolvedModelSnapshots`, `SidecarEnvironmentRecipes`, `Spec`, `StartByExplicit`, `StartWindow` |
| Fact | Job and attempt state. Store assignment facts on the attempt when the current field duplicates them. | `AllocatedDevices`, `AssignedAt`, `Attempt`, `CleanupCause`, `Completion`, `Copies`, `DiagnosticCode`, `ExecutionCause`, `ExecutionEvidence`, `Extension`, `FaultEvidence`, `FinishedAt`, `HealthRecovery`, `LastHealthAlertAttempt`, `LastStopOutcome`, `Machine`, `NativeCheckFailures`, `Progress`, `Reason`, `ReleaseConfirmed`, `Session`, `StartedAt`, `State`, `StopAt`, `WorkerDataCleanup` |
| Fact | Owner requests, retry counts, backoffs and launch fences | `AdmissionRequeues`, `CancellationScope`, `CancelledAt`, `Control`, `HostAvoidance`, `InfrastructureRetries`, `LaunchCapacityWait`, `Losses`, `MaintenanceResume`, `NativeIsolationRefusals`, `Pause`, `PauseRevision`, `PayloadDiskWait`, `PreemptionCount`, `ProductionBackoff`, `RequeuedByOperator`, `ScarceHostYield`, `StartCapacityBudget`, `StartCapacityWaiting`, `Starts`, `YieldGeneration`, `YieldPause` |
| Fact | Accepted references, file custody or retained compatibility state | `Checkpoint`, `CheckpointExpired`, `CheckpointInputExpiries`, `CheckpointMigration`, `CheckpointMirrors`, `CheckpointTarget`, `Delivery`, `EnvironmentFailureLog`, `FileCheckpoints`, `FileReclamation`, `FileTransport`, `FilesExpired`, `LegacyCheckpointLayout`, `LocalCheckpointGeneration`, `OutputAdmissionPending`, `OutputFiles`, `OutputRefs`, `OutputReservationBytes`, `PendingOutputRefs`, `ResumeFiles` |
| Fact | Measured facts, selected execution needs and policy side effects. Reproduce the attempt-specific values, even when a later plan would select different resources. | `ApplicationProgress`, `CPUDemand`, `CPUFallbackFrom`, `CPUObservation`, `HostMemoryOverrideGB`, `InputsStagedAt`, `Liveness`, `Memory`, `MemoryFallback`, `Stall` |
| Computed | Waiting reason, placement, policy, next action and status projections | `Advanced`, `Cancellation`, `DeadlineGuidance`, `EligibleHosts`, `EligibleUnknownMachines`, `EligibleUnrestricted`, `Finding`, `Hold`, `Isolation`, `ModelLimits`, `Placement`, `PlacementIntent`, `PreemptionPlacement`, `PriorityPolicy`, `QueueOrder`, `RequirementReasons`, `Resources`, `Runtime`, `SpecProjection`, `VariantAdvice`, `VariantEligibility`, `WaitingSince`, `WallTime` |
| Computed | Render from the chosen attempt's admission facts. The current policy and inventory alone cannot reconstruct a historical measurement or capacity decision. | `LastMemoryAdmission`, `MemoryEnvelope`, `StorageEnvelope` |
| Computed | Render from dated transitions and bounded attempt observations. Keep raw worker phase timing and accepted resource samples when they are the only observations. Past waiting explanations are retired by the design. | `AttemptHistory`, `LaunchTimings`, `Ledger`, `LedgerEntries`, `MemoryAttempts`, `PublicationTimings`, `ResourceAttempts`, `StagingTimings`, `StartLatencySeconds`, `StorageAttempts`, `Timing` |
| Reply only | Set for a particular response or observation | `CommandStarted`, `SubmissionReused`, `wait` |
| Runtime only | Worker staging and recovery, scheduler caches and evidence in progress | `gpuSharingRun`, `legacyModelSource`, `planningCPUWork`, `planningMemoryConfiguration`, `planningMemoryIdentity`, `simGatherWait`, `stagedModelSnapshots`, `stagedWork`, `stallProgress` |
| Offer only | Computed into each worker offer from current policy and the host's measured interruptions, never stored. Status computes `PriorityPolicy` the same way. | `CheckpointInterruptionSeconds`, `PriorityPolicy` |

Slice 7 removed the fields no release since r6.36 writes: `DeviceMemoryFloorGB`,
`HostMemoryCharge`, `MeasuredNeeds`, `MemoryCensoredOOMGrowthGB`,
`MemoryOOMFloor`, `OOMCapacity`, `OOMRetries` and the three `…AttemptsDropped`
counters. The production copy of 2026-12-07 held none of them on a job that
could still be placed. Rows are written as ordinary job JSON; the `$refs`
writer is gone and the reader still expands rows in that form.

## Copy

Each `Copy` is an attempt fact. For example, a failed or still-releasing
copy can hold capacity even when the job has a later attempt.

| Treatment | Source or purpose | Fields |
| --- | --- | --- |
| Fact | Attempt identity and custody | `AllocatedDevices`, `Attempt`, `Extension`, `Machine`, `ProcessID`, `Recoverable`, `Session` |
| Fact | Transitions, causes and loss | `LossCharged`, `MoveReason`, `PriorityStop`, `ReleaseConfirmed`, `ReleaseReason`, `ReleasedAt`, `StartedAt`, `StopBackoffUntil`, `StopCause`, `StopRequestedAt`, `StoppedAt` |
| Fact | Progress and measurements | `CPUDemand`, `CheckpointSaveSeconds`, `Liveness`, `Memory`, `Progress` |

`ExecutionEvidence`, `ResourceAttempts`, `StorageAttempts`,
`MemoryAttempts`, `StagingTimings`, `LaunchTimings` and
`PublicationTimings` require particular care. The worker reports
measurements that clocks and current placement cannot reconstruct.
Preserve any such measurements used by projections, learning or old
workers before retiring the old record fields. Use exact attempt identity
and session when comparing the old and new projections.

`WallTime` is a projection from `Spec.WallTime` and the attempt intervals.
`WaitingSince` is the current wait transition, which still needs a durable
time when no existing transition timestamp carries it. Preserve the
underlying reason when it drives policy or records a past outcome.
