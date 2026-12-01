package myce

type AdmissionOutcome string
type AdmissionStage string
type AdmissionPredicate string

// Historical predicate values remain readable in the idle ledger.
const (
	predicateExtensionCandidates  AdmissionPredicate = "extension_candidates"
	predicateCPUFallback          AdmissionPredicate = "cpu_fallback"
	predicateAllowedMachine       AdmissionPredicate = "allowed_machine"
	predicateAttemptReports       AdmissionPredicate = "attempt_reports"
	predicateAvailability         AdmissionPredicate = "availability"
	predicateBatchSlot            AdmissionPredicate = "batch_slot"
	predicateCPUCeiling           AdmissionPredicate = "cpu_ceiling"
	predicateCardGroup            AdmissionPredicate = "card_group"
	predicateCheckpoint           AdmissionPredicate = "checkpoint"
	predicateCheckpointTarget     AdmissionPredicate = "checkpoint_target"
	predicateCleanup              AdmissionPredicate = "cleanup"
	predicateDeviceAdmission      AdmissionPredicate = "device_admission"
	predicateDiskHeadroom         AdmissionPredicate = "disk_headroom"
	predicateEnvironment          AdmissionPredicate = "environment"
	predicateEnvironmentFailure   AdmissionPredicate = "environment_failure"
	predicateExistingAssignment   AdmissionPredicate = "existing_assignment"
	predicateHostBackfill         AdmissionPredicate = "host_backfill"
	predicateLaunchCapacity       AdmissionPredicate = "launch_capacity"
	predicateLeaving              AdmissionPredicate = "leaving"
	predicateMachineCapacity      AdmissionPredicate = "machine_capacity"
	predicateMaintenance          AdmissionPredicate = "maintenance"
	predicateTargetMismatch       AdmissionPredicate = "target_mismatch"
	predicateModelFence           AdmissionPredicate = "model_fence"
	predicateModelProject         AdmissionPredicate = "model_project"
	predicateNativeNetwork        AdmissionPredicate = "native_network"
	predicatePlacementElsewhere   AdmissionPredicate = "placement_elsewhere"
	predicatePreemptionPlacement  AdmissionPredicate = "preemption_placement"
	predicatePreparationActive    AdmissionPredicate = "preparation_active"
	predicatePreparationStopping  AdmissionPredicate = "preparation_stopping"
	predicateProductionAdmission  AdmissionPredicate = "production_admission"
	predicateProjectCapacity      AdmissionPredicate = "project_capacity"
	predicateRecovering           AdmissionPredicate = "recovering"
	predicateReleasePending       AdmissionPredicate = "release_pending"
	predicateReservation          AdmissionPredicate = "reservation"
	predicateSelectionOrder       AdmissionPredicate = "selection_order"
	predicateHostCooldown         AdmissionPredicate = hostAvoidanceHold
	predicateWorkerMemoryContract AdmissionPredicate = "worker_memory_contract"
	predicateSharedHostProfile    AdmissionPredicate = "shared_host_profile"
	predicateSharedHostPressure   AdmissionPredicate = "shared_host_pressure"
	predicateStartupRelease       AdmissionPredicate = "startup_release"
	predicateStorageRoot          AdmissionPredicate = "storage_root"
	predicateTools                AdmissionPredicate = "tools"
	predicateVariantParity        AdmissionPredicate = "variant_parity"
	predicateYieldPlacement       AdmissionPredicate = "yield_placement"
)
