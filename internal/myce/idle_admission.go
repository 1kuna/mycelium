package myce

import "time"

type AdmissionOutcome string
type AdmissionStage string
type AdmissionPredicate string

const (
	AdmissionNotConsidered AdmissionOutcome = "not_considered"
	AdmissionRejected      AdmissionOutcome = "rejected"
	AdmissionNotSelected   AdmissionOutcome = "not_selected"
	AdmissionSelected      AdmissionOutcome = "selected"
	AdmissionCheckin       AdmissionStage   = "checkin"
	AdmissionEligibility   AdmissionStage   = "candidate_eligibility"
	AdmissionPlacement     AdmissionStage   = "placement"
)

type admissionTrace struct {
	machine, session string
	at               time.Time
	period           time.Duration
	jobs             map[string]map[string]IdleDecision
	skipped          AdmissionPredicate
}

func (q *Queue) observeCheckin(m *Machine, skipped AdmissionPredicate) {
	q.contactMu.Lock()
	var period time.Duration
	if contact := q.contacts[m.ID]; contact != nil && contact.session == m.Session {
		period = contact.period
		if period <= 0 && contact.cadence.Mean > 0 {
			period = time.Duration(contact.cadence.Mean * float64(time.Second))
		}
	}
	q.contactMu.Unlock()
	if period > 0 {
		q.admissionTrace = &admissionTrace{machine: m.ID, session: m.Session,
			at: q.clock.Now(), period: period, skipped: skipped}
	}
}

func (t *admissionTrace) decision(outcome AdmissionOutcome, stage AdmissionStage, predicate AdmissionPredicate) IdleDecision {
	return IdleDecision{At: t.at, ExpiresAt: t.at.Add(t.period), Outcome: outcome, Stage: stage, Predicate: predicate}
}

func (t *admissionTrace) record(job string, m *Machine, outcome AdmissionOutcome, predicate AdmissionPredicate) {
	if t == nil || t.machine != m.ID || t.session != m.Session {
		return
	}
	if t.jobs == nil {
		t.jobs = make(map[string]map[string]IdleDecision)
	}
	if t.jobs[job] == nil {
		t.jobs[job] = make(map[string]IdleDecision)
	}
	t.jobs[job][targetKey(m)] = t.decision(outcome, AdmissionPlacement, predicate)
}

// Historical predicate values remain readable in the idle ledger.
const (
	predicateExtensionCandidates  AdmissionPredicate = "extension_candidates"
	predicateCPUFallback          AdmissionPredicate = "cpu_fallback"
	predicateAllowedMachine       AdmissionPredicate = "allowed_machine"
	predicateAttemptReports       AdmissionPredicate = "attempt_reports"
	predicateAvailability         AdmissionPredicate = "availability"
	predicateBatchSlot            AdmissionPredicate = "batch_slot"
	predicateCPUCeiling           AdmissionPredicate = "cpu_ceiling"
	predicateCancelled            AdmissionPredicate = "cancelled"
	predicateCandidateUnavailable AdmissionPredicate = "candidate_unavailable"
	predicateCardGroup            AdmissionPredicate = "card_group"
	predicateCheckpoint           AdmissionPredicate = "checkpoint"
	predicateCheckpointTarget     AdmissionPredicate = "checkpoint_target"
	predicateCleanup              AdmissionPredicate = "cleanup"
	predicateDependency           AdmissionPredicate = "dependency"
	predicateDeviceAdmission      AdmissionPredicate = "device_admission"
	predicateDiskHeadroom         AdmissionPredicate = "disk_headroom"
	predicateEnvironment          AdmissionPredicate = "environment"
	predicateEnvironmentFailure   AdmissionPredicate = "environment_failure"
	predicateExistingAssignment   AdmissionPredicate = "existing_assignment"
	predicateGroupDemand          AdmissionPredicate = "group_demand"
	predicateHostBackfill         AdmissionPredicate = "host_backfill"
	predicateInventory            AdmissionPredicate = "inventory"
	predicateLaunchCapacity       AdmissionPredicate = "launch_capacity"
	predicateLeaving              AdmissionPredicate = "leaving"
	predicateMachineCapacity      AdmissionPredicate = "machine_capacity"
	predicateMaintenance          AdmissionPredicate = "maintenance"
	predicateTargetMismatch       AdmissionPredicate = "target_mismatch"
	predicateModelCall            AdmissionPredicate = "model_call"
	predicateModelFence           AdmissionPredicate = "model_fence"
	predicateModelProject         AdmissionPredicate = "model_project"
	predicateNativeNetwork        AdmissionPredicate = "native_network"
	predicateNativeIsolationSetup AdmissionPredicate = nativeIsolationSetup
	predicatePlacementElsewhere   AdmissionPredicate = "placement_elsewhere"
	predicatePreemptionPlacement  AdmissionPredicate = "preemption_placement"
	predicatePreparationActive    AdmissionPredicate = "preparation_active"
	predicatePreparationStopping  AdmissionPredicate = "preparation_stopping"
	predicateProductionAdmission  AdmissionPredicate = "production_admission"
	predicateProjectCapacity      AdmissionPredicate = "project_capacity"
	predicateRecovering           AdmissionPredicate = "recovering"
	predicateReleasePending       AdmissionPredicate = "release_pending"
	predicateReleasePlan          AdmissionPredicate = "release_plan"
	predicateReservation          AdmissionPredicate = "reservation"
	predicateResources            AdmissionPredicate = "resources"
	predicateSelectionNotReached  AdmissionPredicate = "selection_not_reached"
	predicateSelectionOrder       AdmissionPredicate = "selection_order"
	predicateSelectionSkipped     AdmissionPredicate = "selection_skipped"
	predicateSelected             AdmissionPredicate = "selected"
	predicateHostCooldown         AdmissionPredicate = hostAvoidanceHold
	predicateWorkerMemoryContract AdmissionPredicate = "worker_memory_contract"
	predicateSharedHostProfile    AdmissionPredicate = "shared_host_profile"
	predicateSharedHostPressure   AdmissionPredicate = "shared_host_pressure"
	predicateStartupRelease       AdmissionPredicate = "startup_release"
	predicateStorageRoot          AdmissionPredicate = "storage_root"
	predicateTools                AdmissionPredicate = "tools"
	predicateVariantParity        AdmissionPredicate = "variant_parity"
	predicateWorkerNotLive        AdmissionPredicate = "worker_not_live"
	predicateWorkerSuspect        AdmissionPredicate = "worker_suspect"
	predicateYieldPlacement       AdmissionPredicate = "yield_placement"
)
