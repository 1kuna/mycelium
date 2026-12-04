package myce

import (
	"log"
	"time"
)

// AttemptOutcome preserves the existing classifier's facts, not a new cause
// taxonomy. State is the queue decision after this attempt (queued or terminal).
// DeviceFault records the host excluded from this job's accelerator retries.
// Attempt history does not prove execution release.
type AttemptOutcome struct {
	WorkerDataCleanup  *WorkerDataCleanup      `json:"worker_data_cleanup,omitempty"`
	FaultEvidence      []*FaultEvidence        `json:"fault_evidence,omitempty"`
	SignalEvidence     *SignalEvidence         `json:"signal_evidence,omitempty"`
	DeviceFault        *DeviceFaultLoss        `json:"device_fault,omitempty"`
	ExecutionEvidence  *ExecutionEvidence      `json:"execution_evidence,omitempty"`
	StopObservation    *AttemptStopObservation `json:"stop_observation,omitempty"`
	StopTimeline       *AttemptStopTimeline    `json:"stop_timeline,omitempty"`
	StagingTimings     *StagingTimings         `json:"staging_timings,omitempty"`
	LaunchTimings      *LaunchTimings          `json:"launch_timings,omitempty"`
	PublicationTimings *PublicationTimings     `json:"publication_timings,omitempty"`
	inputsStaged       bool                    // transient positive staging evidence; not part of the wire/history shape.
	lossAlert          bool                    // queue-detected loss or startup expiry, before state changes.
	Placement          *PlacementDecision      `json:"placement,omitempty"`
	Diagnostics        *AttemptDiagnostics     `json:"diagnostics,omitempty"`
	Attempt            int                     `json:"attempt"`
	Machine            string                  `json:"machine"`
	Session            string                  `json:"session"`
	EndedAt            time.Time               `json:"ended_at"`
	State              string                  `json:"state"`
	Reason             string                  `json:"reason,omitempty"`
	ExecutionCause     *RuntimeCause           `json:"execution_cause,omitempty"`
	CleanupCause       *RuntimeCause           `json:"cleanup_cause,omitempty"`
	Forced             bool                    `json:"forced,omitempty"`
	Interrupted        bool                    `json:"interrupted,omitempty"`
	AdmissionRequeue   bool                    `json:"admission_requeue,omitempty"`
	OutOfMemory        bool                    `json:"out_of_memory,omitempty"`
	PoliteStop         bool                    `json:"polite_stop,omitempty"`
	OperatorStop       bool                    `json:"operator_stop,omitempty"`
	PriorityStop       *PriorityPreemption     `json:"priority_stop,omitempty"`

	ResolvedModelSnapshots map[string]string `json:"resolved_model_snapshots,omitempty"`
}

func attemptOutcome(j *Job, r Result) AttemptOutcome {
	var snapshots map[string]string
	if j.StartedAt != nil {
		snapshots = j.ResolvedModelSnapshots
	}
	if r.WorkerDataCleanup == nil && j.Spec.ephemeral() {
		r.WorkerDataCleanup = j.WorkerDataCleanup
	}
	return AttemptOutcome{
		ResolvedModelSnapshots: snapshots,
		WorkerDataCleanup:      r.WorkerDataCleanup,
		FaultEvidence:          j.FaultEvidence, SignalEvidence: r.SignalEvidence,
		ExecutionEvidence: safeExecutionEvidence(r.ExecutionEvidence, j.Attempt),
		StopTimeline:      stopTimeline(j, r),
		inputsStaged:      r.Success || j.StartedAt != nil || j.InputsStagedAt != nil || r.InputsStagedAt != nil,
		StagingTimings:    j.StagingTimings,
		LaunchTimings:     j.LaunchTimings,
		Placement:         j.Placement,
		Attempt:           j.Attempt, Machine: j.Machine, Session: j.Session,
		ExecutionCause: safeAttemptRuntimeCause(j, r.ExecutionCause), CleanupCause: safeAttemptRuntimeCause(j, r.CleanupCause),
		Forced: r.Forced, Interrupted: r.Interrupted, OutOfMemory: r.OutOfMemory,
		PoliteStop: r.PoliteStop, OperatorStop: r.OperatorStop || plannedMaintenanceStop(j),
		PriorityStop: r.PriorityStop,
	}
}

func findAttemptOutcome(j *Job, attempt int, machine, session string) *AttemptOutcome {
	for i := range j.AttemptHistory {
		h := &j.AttemptHistory[i]
		if h.Attempt == attempt && h.Machine == machine && h.Session == session {
			return h
		}
	}
	return nil
}

func (q *Queue) recordAttemptOutcome(j *Job, outcome AttemptOutcome) {
	if j != nil && q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	if outcome.Attempt == 0 || outcome.Machine == "" || outcome.Session == "" {
		return // Never manufacture an attempt for an unassigned job.
	}
	if c := attemptCopy(j, outcome.Attempt, outcome.Machine, outcome.Session); c != nil && c.DeviceFault != nil {
		outcome.DeviceFault, c.DeviceFault = c.DeviceFault, nil
	}
	// Requeue records an outcome before Complete adds its full result. Carry
	// the current safe launch detail into that immutable ledger entry too.
	if outcome.ResolvedModelSnapshots == nil && j.Attempt == outcome.Attempt && j.StartedAt != nil {
		outcome.ResolvedModelSnapshots = j.ResolvedModelSnapshots
	}
	if outcome.ExecutionCause == nil && j.Attempt == outcome.Attempt && j.ExecutionCause != nil && j.ExecutionCause.Predicate != "" {
		outcome.ExecutionCause = safeRuntimeCause(j.ExecutionCause)
	}
	if j.Placement != nil && j.Placement.Attempt == outcome.Attempt {
		outcome.Placement = j.Placement
	}
	if outcome.StagingTimings == nil && j.Attempt == outcome.Attempt {
		outcome.StagingTimings = j.StagingTimings
	}
	if outcome.LaunchTimings == nil && j.Attempt == outcome.Attempt {
		outcome.LaunchTimings = j.LaunchTimings
	}
	outcome.StopObservation = q.attemptStopObservation(outcome.Machine, outcome.Session)
	old := findAttemptOutcome(j, outcome.Attempt, outcome.Machine, outcome.Session)
	if old != nil {
		if outcome.ResolvedModelSnapshots == nil {
			outcome.ResolvedModelSnapshots = old.ResolvedModelSnapshots
		}
		if outcome.WorkerDataCleanup == nil {
			outcome.WorkerDataCleanup = old.WorkerDataCleanup
		}
		if outcome.Placement == nil {
			outcome.Placement = old.Placement
		}
		outcome.StopObservation = old.StopObservation
		outcome.StopTimeline = mergeStopTimeline(old.StopTimeline, outcome.StopTimeline)
		if old.FaultEvidence != nil {
			outcome.FaultEvidence = old.FaultEvidence
		}
		if outcome.DeviceFault == nil {
			outcome.DeviceFault = old.DeviceFault
		}
		if outcome.LaunchTimings == nil {
			outcome.LaunchTimings = old.LaunchTimings
		}
		if outcome.StagingTimings == nil {
			outcome.StagingTimings = old.StagingTimings
		}
		if outcome.PublicationTimings == nil {
			outcome.PublicationTimings = old.PublicationTimings
		}
	}
	outcome.EndedAt = q.clock.Now()
	outcome.State = j.State
	retainFinalizationSummary(j, &outcome)
	// Reuse status redaction, including availability text supplied by workers.
	outcome.Reason = statusJobCopy(&Job{State: j.State, Reason: j.Reason, ExecutionCause: outcome.ExecutionCause}).Reason
	e := JobLedgerEntry{Attempt: outcome.Attempt, Machine: outcome.Machine, Session: outcome.Session, Kind: "outcome", Reason: outcome.Reason, State: outcome.State}
	if e.Reason == "" {
		e.Reason = e.State
	}
	duplicate := false
	for i := len(j.LedgerEntries) - 1; i >= 0; i-- {
		old := j.LedgerEntries[i]
		if old.Attempt == e.Attempt && old.Kind == e.Kind {
			duplicate = old.State == e.State && old.Reason == e.Reason
			break
		}
	}
	if !duplicate {
		q.appendJobLedger(j, e)
		if cause := outcome.ExecutionCause; cause != nil && cause.Predicate != "" {
			log.Printf("event=launch_outcome job=%s attempt=%d predicate=%s reason=%q detail=%q", j.ID, outcome.Attempt, cause.Predicate, cause.Reason, cause.String())
		}
	}
	q.alertAttemptLoss(j, outcome)
	q.recordLaunchRefusalHealth(j, outcome)
	q.recordRemainingAttemptHealth(j, outcome)
	if old != nil {
		*old = outcome
		return
	}
	j.AttemptHistory = append(j.AttemptHistory, outcome)

}
