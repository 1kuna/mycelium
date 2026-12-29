package core

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func recordLoss(j *store.Job) {
	j.Losses++
	if j.Spec.Class == "production" {
		j.InfraRetries++
	}
}

const usageHalfLife = 24 * time.Hour

// priorityStop identifies planned stops that make room for another job.
func priorityStop(c contract.StopCause) bool {
	return c == contract.StopPreempt || c == contract.StopRank || c == contract.StopYield
}

func yieldedTo(a *store.Attempt) string {
	if a.Outcome == contract.OutcomePlanned && a.Stop != nil && a.Stop.Cause == contract.StopYield {
		return a.Stop.For
	}
	return ""
}

// carriesTo is where an attempt that was moved away meant its work to carry on. A grant
// taken back before it was delivered never got there, so that is still where it is going.
func carriesTo(a *store.Attempt) string {
	switch {
	case a.Outcome != contract.OutcomePlanned:
	case a.Stop != nil:
		return a.Stop.To
	case a.Unsent && a.Carried:
		return a.Machine
	}
	return ""
}

// endAttempt records how an attempt ended and settles its job. res carries
// the worker's measurements when it reported a result.
func (q *Queue) endAttempt(w *txn, a *store.Attempt, outcome contract.Outcome, cause *contract.Cause, res *contract.AttemptResult, refusal *contract.AttemptReport) {
	// Also when it ended before this: it may have sent more until now.
	w.drop = append(w.drop, a.Sending...)
	if a.Released {
		a.Sending = nil
	}
	if a.EndedAt != nil {
		return
	}
	// Refusals and exits describe the same worker conditions. Staging,
	// preparation and launch all use the same headroom codes.
	var headroom, launchWait bool
	qualificationRefusal := outcome == contract.OutcomeHostFault && a.Phase == contract.PhaseRefused &&
		cause != nil && cause.Code == contract.CauseQualificationFailed
	unsuited := outcome == contract.OutcomeHostFault && cause != nil && cause.Code == contract.CauseGuestUnsuited
	if outcome == contract.OutcomeHostFault && cause != nil {
		if qualificationRefusal || unsuited {
			// The worker's recorded verdict rules out only that route, and a
			// guest's only guests.
			outcome = contract.OutcomePlanned
		} else if a.Phase == contract.PhaseRefused && cause.BuildDiskReservationGrew() {
			// The next pass can place the job with its corrected disk demand.
			outcome = contract.OutcomePlanned
		} else if pressure := cause.Headroom(nil); pressure != nil {
			headroom, cause, outcome = true, pressure, contract.OutcomePlanned
		} else if cause.Operation == "launch" && cause.Class == "host" && cause.Code == contract.CauseLaunchBusy {
			launchWait, outcome = true, contract.OutcomePlanned
		} else if cause.Code == contract.CauseContactLost {
			outcome = contract.OutcomePlanned // the command never began
		}
	}
	formFault, asReported := q.formFault(a, outcome, cause), outcome
	if formFault != "" {
		outcome = contract.OutcomePlanned // the form's limit, not the job's or the machine's fault
	}
	ended := w.now
	expired := a.ExpiredAt != nil
	if expired {
		ended = *a.ExpiredAt
	}
	a.EndedAt, a.Outcome, a.Cause = tptr(ended), outcome, cause
	// Keep the latest end with the machine so a restart needs no history scan.
	if a.Class == "production" && a.StartedAt != nil { // no result handoff after a launch refusal
		if m := w.machine(a.Machine); m != nil && ended.After(m.LastProductionEnd) {
			m.LastProductionEnd = ended
		}
	}
	var j *store.Job
	if !expired || w.view(a.Ref.Job) != nil {
		j = w.job(a.Ref.Job)
	}
	if j == nil {
		return
	}
	if outcome == contract.OutcomeHostFault && cause != nil && cause.Code == contract.CauseGPUServerLost {
		j.GPUServerLosses++
	}
	if outcome == contract.OutcomeHostFault && cause != nil && cause.Code == contract.CauseOutputUnreadable {
		j.OutputLosses++
	}
	if cause != nil {
		var blocker, refusal string
		switch cause.Code {
		case contract.CauseDiskHeadroom:
			blocker, refusal = contract.CapacityDisk, cmp.Or(cause.Operation, "staging")
		case contract.CauseMemoryHeadroom:
			blocker, refusal = contract.CapacityMemory, cause.Operation
		case string(contract.StopOwner):
			blocker = contract.CapacityOwner
		case contract.CauseMemoryOverExpected:
			if cause.RAMAtReserve {
				blocker = contract.CapacityMemory
			}
		}
		if blocker != "" {
			w.recordCapacity(contract.CapacityMiss{At: w.now, Machine: a.Machine, Job: j.ID, Cause: blocker, Refusal: refusal})
		}
	}
	o := contract.Observation{Job: j.ID, Work: q.work(j), Variant: a.VariantKey, Machine: a.Machine, At: ended, Outcome: outcome}
	if m := q.machines[a.Machine]; m != nil {
		o.Platform, o.Fingerprint = m.rec.Inventory.KindFor(a.Target), m.rec.Inventory.Fingerprint
		badOutput := outcome == contract.OutcomeJobFault && cause != nil && cause.Operation == "outputs" &&
			(cause.Code == "reference_mismatch" || cause.Code == "output_contract")
		if a.ComparisonFingerprint != "" && (outcome == contract.OutcomeAccepted || badOutput) {
			// A change during execution consumes the submission key even
			// though it proves nothing about either implementation.
			o.Comparison = contract.Comparison{
				Fingerprint: a.ComparisonFingerprint, Devices: a.Devices,
				Invalidated: a.ComparisonInvalidated || q.comparisonChanged(a, m.rec.Inventory),
				Matched:     outcome == contract.OutcomeAccepted,
			}
		} else if a.ComparisonFingerprint != "" && j.Spec.Trial != nil && outcome == contract.OutcomeJobFault && cause != nil && cause.Class == "command_exit" &&
			!a.ComparisonInvalidated && !q.comparisonChanged(a, m.rec.Inventory) {
			o.Comparison = contract.Comparison{Devices: a.Devices, Failed: &contract.FailedTrial{
				Fingerprint: a.ComparisonFingerprint, Revision: j.Spec.Trial.Revision, Job: j.ID,
			}}
		}
		var stoppedAt time.Time
		if res != nil {
			stoppedAt = res.MemoryStopAt
		}
		q.fenceMemoryStop(w, a, stoppedAt)
	}
	if outcome == contract.OutcomeAccepted {
		o.Name = workName(j) // stalls are judged against these runs only
		if v := q.variants[j.ID]; j.Trial == nil && j.Spec.Extension == "" && a.Variant >= 0 && a.Variant < len(v) && v[a.Variant].Form != nil && v[a.Variant].Form.Check {
			o.Form = &contract.FormResult{Program: q.program(j), Version: formVersion(a)} // an extension checks itself each time
			w.dropSource(j.ID)
		}
	}
	if res != nil {
		o.Run, o.Setup, o.Staging, o.StagedBytes, o.Peaks, o.CPUCores, o.Quiet = res.Run, res.Setup, res.Staging, res.StagedBytes, res.Peaks, res.CPUCores, res.Quiet
		if v := q.variants[a.Ref.Job]; float64(a.Threads) > math.Ceil(max(1, a.Cores)) && a.Variant < len(v) && o.CPUCores < float64(a.Threads+1) {
			// Cores it only used because it was lent them are not what it needs.
			o.CPUCores = min(o.CPUCores, max(a.Cores, float64(max(v[a.Variant].CPUCores, v[a.Variant].MinCPUCores))))
		}
		o.Prepared = !a.Prepare && outcome == contract.OutcomeAccepted && res.Setup > res.Staging
		o.ReadyEnvironment = o.Prepared && a.ReadyEnvironment
		if pk := o.Peaks["ram"]; pk.Killed {
			pk.Seen = res.PeakSamples["ram"]
			o.Peaks = maps.Clone(o.Peaks)
			o.Peaks["ram"] = pk
		}
		a.Peaks = o.Peaks
		o.Disk, o.Beside = res.Disk, res.Beside
		a.Disk, a.Beside, a.CPU = res.Disk, res.Beside, res.CPU
		if res.Setup > 0 && res.Staging >= 0 && res.Staging <= res.Setup {
			a.WorkerSetup = &contract.WorkerSetup{
				StagingSeconds:     res.Staging.Seconds(),
				PreparationSeconds: (res.Setup - res.Staging).Seconds(),
				StagedBytes:        res.StagedBytes,
			}
		}
		if len(a.Devices) == 1 && !a.Whole && res.DeviceOverlap != nil &&
			*res.DeviceOverlap >= 0 && *res.DeviceOverlap <= res.Run {
			o.DeviceOverlap = res.DeviceOverlap
		}
		a.PeakSamples = mergePeakSamples(a.PeakSamples, res.PeakSamples, a.Expected)
		recordWorkerStop(a, res.StopKind, res.MemoryAtStop)
		if res.MemoryAtStop != nil && cause != nil && cause.RAMAtReserve {
			a.MemoryAtStop = res.MemoryAtStop
		}
	} else if a.StartedAt != nil {
		o.Run = ended.Sub(*a.StartedAt)
	}
	if unsuited && cause.GuestVersion != 0 { // one that doesn't name its version speaks for this job only
		o.Program, o.NoGuest, o.Guest = q.program(j), cmp.Or(cause.Reason, causeText(cause)), cause.GuestVersion
	}
	if len(o.Peaks) > 0 {
		o.MemoryWork = memoryWork(j)
		o.Program = q.program(j)
	}
	if headroom && cause.Code == contract.CauseMemoryHeadroom && o.Peaks["ram"].Killed {
		// The wait costs no retry, but a kernel kill is evidence for R5.
		// A refused allocation alone says nothing about this job's peak.
		o.Outcome = contract.OutcomeHostFault
	}
	if formFault != "" && onlyRoom(a, cause) {
		o.Outcome = asReported // what it used is still evidence of what it needs
	}
	if c := j.SaveFor(a.VariantKey); c != nil && c.Attempt == a.Ref.Attempt {
		o.SaveSeconds = c.SaveSeconds
	}
	ramProbeKilled := a.MemorySources["ram"] == contract.MemoryRAMProbe && cause != nil && cause.Code == "memory_killed"
	if ramProbeKilled {
		// The kernel found the cap too low. This does not establish a peak.
		o.Peaks = nil
	}
	stripNonMemoryRAMRaise(&o, a)
	excludeUnprovenMemoryStop(&o, a)
	if checkoutPeak(o, a) {
		o.CheckoutMemory = j.CheckoutMemoryRecipe
	}
	// A memory stop recast as planned above is still no evidence of need.
	o.Stopped = a.StartedAt != nil && o.Outcome == outcome &&
		(outcome == contract.OutcomePlanned || outcome == contract.OutcomeCancelled)
	w.obs = append(w.obs, o)
	w.observed = append(w.observed, a.Ref)
	if j.Trial == nil { // the queue's own checks cost their project nothing
		q.chargeUsage(w, j.Spec.Project, a, o.Run)
	}
	if expired {
		if a.StartedAt != nil && outcome == contract.OutcomeHostFault {
			recordLoss(j)
		}
		return
	}
	if j.Attempt != a.Ref.Attempt || j.State.Terminal() {
		return
	}
	switch {
	case a.StartedAt == nil || ramProbeKilled:
	case o.Peaks["ram"].Killed:
		j.MemoryKills++
	case !ranShort(a) && (a.Stop == nil || !priorityStop(a.Stop.Cause)): // else it hasn't shown that it can run
		j.MemoryKills = 0
		j.Refusals = j.Refusals.Without(func(r contract.Refusal) bool { return r.Machine == a.Machine && r.Stopped })
	}
	buildRefusal := a.Phase == contract.PhaseRefused && cause != nil && cause.Code == contract.CauseEnvironmentBuildFailed
	environmentWait := outcome == contract.OutcomePlanned && a.Phase == contract.PhaseRefused && cause != nil && cause.Code == contract.CauseEnvironmentNotReady
	lastLaunchStep := launchFailureStep(cause)
	holdEnvironment := environmentWait && cause.DetailCode != contract.EnvironmentCacheMiss && !w.viewWithdrawn(a.Machine, cause)
	if holdEnvironment {
		lastLaunchStep = "requested the attempt environment"
	}
	// Every other host fault before the command starts keeps the route too.
	// Races with the machine's own readings were set aside as planned above,
	// and a worker that lost isolated builds has already withdrawn them.
	if lastLaunchStep == "" && !buildRefusal && outcome == contract.OutcomeHostFault &&
		a.StartedAt == nil && a.Phase == contract.PhaseRefused && cause != nil && cause.Code != contract.CauseIsolatedBuildUnavailable {
		lastLaunchStep = "received the launch grant"
	}
	if j.Trial != nil {
		w.trialEnded(j, a, outcome, cause, res, formFault)
	}
	switch {
	case j.CancelledAt != nil:
		q.settleCancel(w, j)
	case j.Trial != nil && outcome != contract.OutcomeAccepted:
		j.Cause = cause
		q.finish(w, j, contract.StateCancelled, "", "check ended without a result: "+cmp.Or(formFault, causeText(cause)))
	case formFault != "":
		j.Cause, j.FormFailed, j.FormWhy, j.FormBy = cause, a.VariantKey, formFault, formVersion(a)
		if rebuildFault(cause) {
			j.FormWhy = ""
			w.rebuildFailed(a.Machine, &contract.FormBuild{Job: j.ID, Work: q.work(j), Program: q.program(j), Variant: a.VariantKey}, cause, j.FormBy)
		} else if onlyRoom(a, cause) {
			j.FormWhy = ""
			w.formVerdict(j.ID, a.Machine, q.work(j), a.VariantKey, contract.FormResult{Program: q.program(j), Version: j.FormBy, Unsettled: formFault})
		}
		q.requeue(w, j, "runs as written instead: "+formFault)
	case j.Spec.ReplicaDrainSeconds > 0 && a.Stop != nil && priorityStop(a.Stop.Cause):
		// Demand ends with this drain. Only a new request may load a successor.
		j.CancelledAt = tptr(w.now)
		q.finish(w, j, contract.StateCancelled, "", "model unloaded for higher-priority work")
	case outcome == contract.OutcomeAccepted:
		if a.CacheOutputs && res.OutputsCached {
			m := w.machine(a.Machine)
			m.CachedResults = append(slices.Clip(m.CachedResults), store.CachedResult{
				AttemptRef: a.Ref, Parent: j.Parent, Piece: j.Piece,
			})
		}
		j.ExitCode, j.Cause, j.Outputs, j.RebuiltBy = res.ExitCode, nil, res.Outputs, a.RebuiltBy
		if j.FormFailed != "" && j.FormWhy != "" && contract.WrittenKey(a.VariantKey) {
			// The job was fine as written, so the form was at fault.
			w.formVerdict(j.ID, a.Machine, q.work(j), j.FormFailed, contract.FormResult{Program: q.program(j), Version: j.FormBy, Refused: j.FormWhy})
		}
		q.finish(w, j, contract.StateSucceeded, "", "")
	case unsuited:
		j.Cause, j.NoGuest = cause, cmp.Or(cause.Reason, causeText(cause))
		if j.Checkpoint.Whole() { // only a guest could have woken it
			w.dropSave(j.Checkpoint)
			j.Checkpoint = nil
		}
		q.requeue(w, j, "a guest can't run it: "+j.NoGuest)
	case ramProbeKilled:
		j.RAMProbeFloor = a.Expected["ram"]
		j.Cause = cause
		q.requeue(w, j, fmt.Sprintf("memory stop: it needed more than the %.3g GiB this try was limited to, so it runs again without that limit", memoryGiB(a.Expected["ram"])))
	case a.MemorySources["ram"] == contract.MemoryRAMProbe && cause != nil && cause.Code == contract.CauseRAMProbeUnavailable:
		j.Cause = cause
		q.requeue(w, j, "the memory limit could not be set, so the command never ran and will wait for normal RAM placement")
	case outcome == contract.OutcomeJobFault && cause != nil && cause.Code == contract.CauseMemoryOverExpected:
		// A memory stop is a move (spec §2.5): the job keeps its ID and
		// spends no retry, and its next attempt waits for the raised E
		// (memory v2 R5). When what ended it already meets or exceeds every
		// compatible machine's static RAM ceiling, fail cleanly instead of
		// stranding the job in the queue.
		j.Cause = cause
		if msg := q.memoryExceedsFleet(j, a); msg != "" {
			q.finish(w, j, contract.StateFailed, "memory_exceeds_fleet", msg)
			return
		}
		q.requeue(w, j, "memory stop: "+cmp.Or(cause.Reason, "over its expected peak"))
	case a.StartedAt == nil && a.Phase == contract.PhaseRefused && cause != nil &&
		(buildRefusal || cause.Operation == "environment" && (outcome == contract.OutcomeHostFault || outcome == contract.OutcomeJobFault)) &&
		q.retryNodeSetup(w, j, a.Machine, "", []string{a.VariantKey}, cause):
	case outcome == contract.OutcomeJobFault:
		if res != nil {
			j.ExitCode = res.ExitCode
		}
		j.Cause = cause
		if a.Phase == contract.PhaseRefused {
			code := cause.LaunchFaultCode()
			if code == "start_deadline_exceeded" {
				q.finish(w, j, contract.StateFailed, code, "production start deadline exceeded")
			} else {
				q.finish(w, j, contract.StateFailed, code, fmt.Sprintf("launch refused (%s): %s; fix and resubmit",
					code, cmp.Or(cause.Reason, causeText(cause))))
			}
			return
		}
		if cause != nil && cause.Code != "" {
			q.finish(w, j, contract.StateFailed, cause.Code, cmp.Or(cause.Reason, causeText(cause)))
			return
		}
		if j.ExitCode != nil {
			q.finish(w, j, contract.StateFailed, "command_failed", fmt.Sprintf("the command exited with code %d", *j.ExitCode))
			return
		}
		q.finish(w, j, contract.StateFailed, "command_failed", "the command failed")
	case outcome == contract.OutcomeHostFault && j.OutputLosses > maxOutputLosses && cause != nil && cause.Code == contract.CauseOutputUnreadable:
		recordLoss(j)
		j.Cause = cause
		q.finish(w, j, contract.StateFailed, cause.Code, fmt.Sprintf("its outputs could not be read after any of %d runs: %s", j.OutputLosses, cmp.Or(cause.Reason, causeText(cause))))
	case a.StartedAt == nil && launchWait:
		j.Cause = cause
		j.Refusals = j.Refusals.Once(a.Machine, w.now)
		detail := cmp.Or(cause.Reason, causeText(cause))
		w.recordCapacity(contract.CapacityMiss{At: w.now, Machine: a.Machine, Job: j.ID, Cause: contract.CauseLaunchBusy, Refusal: detail})
		q.requeue(w, j, detail)
	case a.StartedAt == nil && lastLaunchStep != "" && (outcome == contract.OutcomeHostFault || launchWait || holdEnvironment):
		detail := cmp.Or(cause.Reason, causeText(cause)) + ". Last completed step: " + lastLaunchStep
		j.Cause = cause
		if cause.Code == "launcher_failed" || cause.Code == "supervisor_failed" || cause.Code == "sidecar_failed" {
			recordLoss(j)
		}
		q.retryLaunch(w, j, contract.Refusal{Machine: a.Machine, Variant: a.VariantKey, Kind: contract.RefusedLaunch, Reason: detail, Worker: w.workerOf(a)})
		q.requeue(w, j, detail)
	case outcome == contract.OutcomeHostFault && buildRefusal && cause.PackagesRefused():
		q.refuseEnvironment(w, j, a.Machine, []string{a.VariantKey}, cause)
	case outcome == contract.OutcomeHostFault && buildRefusal:
		q.retryEnvironmentBuild(w, j, a.Machine, "", []string{a.VariantKey}, cause)
	case qualificationRefusal:
		j.Cause = cause
		j.Refusals = j.Refusals.Once(a.Machine, w.now)
		q.requeue(w, j, cause.Reason)
	case headroom || launchWait || environmentWait:
		j.Cause = cause
		if a.Phase == contract.PhaseRefused && cause.DetailCode == contract.DetailCacheNotFreed {
			q.retryLaunch(w, j, contract.Refusal{Machine: a.Machine, Variant: a.VariantKey, Kind: contract.RefusedCache, Reason: cause.Reason, Worker: w.workerOf(a)})
		} else if a.Phase == contract.PhaseRefused && cause.ReservationSuperseded() {
			// Nothing to wait for but the next reading: see RAMFloor.
		} else if headroom {
			var read *contract.Refusal
			if refusal != nil {
				read = refusal.Refused
			} else if res != nil {
				read = res.Refused
			}
			var peak contract.PoolPeak
			if a.StartedAt != nil {
				peak = o.Peaks["ram"]
			}
			if msg := q.memoryExceedsFleet(j, a); peak.Killed && msg != "" {
				q.finish(w, j, contract.StateFailed, "memory_exceeds_fleet", msg)
				return
			}
			w.waitForRoom(j, a, cause, read, peak)
		}
		q.requeue(w, j, cmp.Or(cause.Reason, causeText(cause)))
	case outcome == contract.OutcomeHostFault && a.StartedAt != nil:
		j.Cause = cause
		recordLoss(j)
		if cause != nil && cause.Operation == "follow" {
			// Its guest failed, not the machine. Nothing reports that mended,
			// so without a pause the only route would fail again every second.
			q.refuseLaunch(w, j, contract.Refusal{Machine: a.Machine, Variant: a.VariantKey, Kind: contract.RefusedLaunch, Reason: cmp.Or(cause.Reason, causeText(cause)),
				At: w.now, After: contract.EnvironmentRetryDelay, Worker: w.workerOf(a)})
		}
		why := "lost: " + causeText(cause)
		if cause != nil {
			why = strings.Join(slices.DeleteFunc([]string{why, cause.DetailCode, cause.Reason}, func(s string) bool { return s == "" }), ": ")
		}
		q.requeue(w, j, why)
	case outcome == contract.OutcomePlanned && a.Stop != nil && a.Stop.Cause == contract.StopPause && j.Pause != nil:
		j.State, j.Reason = contract.StatePaused, j.Pause.Reason
		j.PausedAt = tptr(w.now)
		w.note(j.ID, "yielded")
	default:
		if a.Stop != nil && priorityStop(a.Stop.Cause) {
			j.PlannedStops++
			j.LastPlannedStop = w.now
			if a.StartedAt != nil && a.LastSave.IsZero() {
				j.Thrown += max(0, w.now.Sub(*a.StartedAt))
			}
			if a.Stop.Cause == contract.StopPreempt {
				j.Preemptions++
			}
			j.YieldTo = yieldedTo(a)
		}
		if a.StartedAt != nil && ranShort(a) {
			if short, ok := a.MemoryAtStop.RanOut("it ran out of memory there"); ok {
				short.Machine = a.Machine
				// A job past its size gets a larger one next. Production is only
				// stopped for that.
				if !a.Peaks["ram"].OverE && a.Class != "production" && a.Class != "interactive" {
					if short = short.StoppedAfter(j.Refusals.RAM(a.Machine), a.RAMRoom); short.Next() != "" {
						short.Reason = fmt.Sprintf("it was stopped %d times in a row as the machine ran out of memory, though it kept to its size of %s", short.Times, gibBytes(a.Expected["ram"]))
					}
				}
				j.Refusals = j.Refusals.With(short)
			}
		}
		j.CarryTo = carriesTo(a)
		detail := causeText(cause)
		if cause != nil && cause.Code == contract.CauseContactLost {
			j.Cause, detail = cause, cmp.Or(cause.Reason, detail)
		}
		if cause == nil && a.Stop != nil {
			detail = "stop: " + string(a.Stop.Cause)
		}
		q.requeue(w, j, string(outcome)+": "+detail)
	}
}

// retryLaunch keeps a job off a machine it could not start on, longer each
// time in a row. Nothing the worker reports shows whether the fault cleared.
func (q *Queue) retryLaunch(w *txn, j *store.Job, r contract.Refusal) {
	last := j.Refusals.Launch(r.Machine, r.Variant)
	if replicaEngine(j) {
		last = w.machine(r.Machine).Refusals[q.work(j)].Launch("", r.Variant)
	}
	r.At = w.now
	q.refuseLaunch(w, j, r.Again(last))
}

// workerOf is the worker a's launch met.
func (w *txn) workerOf(a *store.Attempt) contract.WorkerID {
	on := w.machine(a.Machine).Worker()
	on.Session = a.Session
	return on
}

func (q *Queue) retryEnvironmentBuild(w *txn, j *store.Job, machine, recipe string, variants []string, cause *contract.Cause) {
	j.Cause = cause
	finding := cmp.Or(cause.Reason, causeText(cause))
	if cause.DetailCode != "" {
		finding = cause.DetailCode + ": " + finding
	}
	recordLoss(j)
	for _, key := range variants {
		q.retryLaunch(w, j, contract.Refusal{Machine: machine, Variant: key, Recipe: recipe, Kind: contract.RefusedSetup, Reason: "environment build failed: " + finding, Worker: w.machine(machine).Worker()})
	}
	q.requeue(w, j, "environment build failed on "+machine+cause.BuildTiming()+": "+finding)
}

// refuseEnvironment keeps a job off a machine whose platform its packages
// don't support. Repeating the install there can't help, so the job waits for
// a machine that hasn't refused it, and fails once every machine has.
// Packages that can't be solved at all are refused for every machine at once.
func (q *Queue) refuseEnvironment(w *txn, j *store.Job, machine string, variants []string, cause *contract.Cause) {
	finding := cmp.Or(cause.Reason, contract.BuildDiagnosticReason(cause.DetailCode))
	for _, key := range variants {
		q.refuseLaunch(w, j, contract.Refusal{Machine: machine, Variant: key, Kind: contract.RefusedPlatform, Reason: finding, At: w.now, Worker: w.machine(machine).Worker()})
	}
	j.Cause = cause
	if cause.DetailCode == contract.BuildDiagnosticUnsolvable {
		q.refuseLocks(w, j, machine, variants, finding)
		if q.unsupportedEverywhere(w, j) {
			q.finish(w, j, contract.StateFailed, cause.DetailCode, finding+
				". Change the pinned packages or the Python version, update the lock and resubmit")
			return
		}
	}
	if q.unsupportedEverywhere(w, j) {
		q.finish(w, j, contract.StateFailed, cause.DetailCode, finding+
			", and no other machine can run this job; use a version that supports one of them and resubmit")
		return
	}
	q.requeue(w, j, "environment can't be installed on "+machine+cause.BuildTiming()+": "+finding)
}

// refuseLocks keeps the job from trying the locks of the variants refused on
// machine anywhere else. A variant with another lock can still run.
func (q *Queue) refuseLocks(w *txn, j *store.Job, machine string, refused []string, finding string) {
	var bad []contract.Variant
	for _, v := range q.variants[j.ID] {
		if slices.Contains(refused, contract.VariantKeyOn(v, w.machine(machine).Inventory.KindFor(v.Target))) {
			bad = append(bad, v)
		}
	}
	for id, known := range q.machines {
		m := &known.rec
		if updated := w.machines[id]; updated != nil {
			m = updated
		}
		for _, v := range q.variants[j.ID] {
			if slices.ContainsFunc(bad, v.SameLocks) {
				q.refuseLaunch(w, j, contract.Refusal{Machine: id, Variant: contract.VariantKeyOn(v, m.Inventory.KindFor(v.Target)),
					Kind: contract.RefusedPlatform, Reason: finding, At: w.now, Worker: m.Worker()})
			}
		}
	}
}

// unsupportedEverywhere reports whether every machine large enough for the
// job has already refused its packages.
func (q *Queue) unsupportedEverywhere(w *txn, j *store.Job) bool {
	jv := q.staticJob(j.Spec)
	for id, m := range q.machines {
		mv := q.staticMachine(m)
		rec := &m.rec
		if updated := w.machines[id]; updated != nil {
			rec = updated
		}
		for _, v := range q.variants[j.ID] {
			if _, why := pour.StaticFit(&jv, &v, &mv); why != "" {
				continue
			}
			r := j.Refusals.Launch(id, contract.VariantKeyOn(v, rec.Inventory.KindFor(v.Target)))
			if r.Kind != contract.RefusedPlatform || !r.Holds(rec.Worker(), w.now) {
				return false
			}
		}
	}
	return true
}

// replicaEngine reports a model engine. A new job replaces it, so its machine
// keeps what happened to its recipe.
func replicaEngine(j *store.Job) bool {
	return j.Parent != "" && j.Spec.Class == "interactive" && j.Spec.Preemptible
}

func (q *Queue) refuseLaunch(w *txn, j *store.Job, r contract.Refusal) {
	j.Refusals = j.Refusals.With(r)
	if !replicaEngine(j) {
		return
	}
	m := w.machine(r.Machine)
	r.Machine = ""
	m.Refusals = maps.Clone(m.Refusals)
	if m.Refusals == nil {
		m.Refusals = map[contract.WorkKey]contract.Refusals{}
	}
	m.Refusals[q.work(j)] = m.Refusals[q.work(j)].With(r)
	maps.DeleteFunc(m.Refusals, func(_ contract.WorkKey, all contract.Refusals) bool {
		return !slices.ContainsFunc(all, func(r contract.Refusal) bool { return r.Recent(m.Worker(), w.now) })
	})
}

// launched forgets why a's machine refused j before a launch that worked.
// Another variant may still fail there.
func (q *Queue) launched(w *txn, j *store.Job, a *store.Attempt) {
	j.SidecarFailures = 0
	of := func(machine string) func(contract.Refusal) bool {
		return func(r contract.Refusal) bool {
			return r.Machine == machine && (r.Variant == "" || r.Variant == a.VariantKey) && !r.Stopped // that counts runs
		}
	}
	j.Refusals = j.Refusals.Without(of(a.Machine))
	m := q.machines[a.Machine]
	if vs := q.variants[j.ID]; m != nil && a.Prepare && a.Variant >= 0 && a.Variant < len(vs) && vs[a.Variant].Environment != nil {
		m.noteSetUp(vs[a.Variant].Environment.Key, w.now.Add(-a.RunBeforeReport))
	}
	if m == nil || !replicaEngine(j) {
		return
	}
	work := q.work(j)
	if left := m.rec.Refusals[work].Without(of("")); len(left) < len(m.rec.Refusals[work]) {
		rec := w.machine(a.Machine)
		rec.Refusals = maps.Clone(rec.Refusals)
		if rec.Refusals[work] = left; len(left) == 0 {
			delete(rec.Refusals, work)
		}
	}
}

// maxSidecarTries ends a job whose sidecar can never get ready. Nothing tells
// that from a slow machine on the first failure.
const maxSidecarTries = 3

// sidecarOutcome makes a sidecar that wasn't ready in time, or exited first, a
// failed launch: the command never started, and the same sidecar can be ready
// on another machine or once this one is less busy. Workers report it as the
// job's fault, which the last try still is.
func sidecarOutcome(j *store.Job, a *store.Attempt, r *contract.AttemptResult) contract.Outcome {
	if r.Outcome != contract.OutcomeJobFault || r.Cause == nil || r.Cause.Code != "sidecar_failed" {
		return r.Outcome
	}
	cause := *r.Cause
	switch cause.DetailCode {
	case "sidecar_readiness_timeout":
		cause.Reason = "the sidecar was not ready within its readiness timeout, so the command never started"
	case "sidecar_exited_before_ready":
		cause.Reason = "the sidecar exited before it was ready, so the command never started"
	default:
		return r.Outcome
	}
	if a.Stop == nil {
		if j.SidecarFailures++; j.SidecarFailures >= maxSidecarTries {
			cause.Reason += fmt.Sprintf(", %d times in a row; check the sidecar's log and its readiness path and timeout, then resubmit", j.SidecarFailures)
			r.Cause = &cause
			return r.Outcome
		}
	}
	r.Cause = &cause
	return contract.OutcomeHostFault
}

// maxOutputLosses is how many times a job runs again because its outputs could
// not be read. After that it is what the job leaves, not the machine.
const maxOutputLosses = 2

// maxGPUServerLosses is how many GPU servers a job may lose before it starts
// without one, so a broken server never fails it.
const maxGPUServerLosses = 2

func launchFailureStep(cause *contract.Cause) string {
	if cause == nil {
		return ""
	}
	switch cause.Code {
	case "custody_unwritable":
		return "received the launch grant"
	case "attempt_dirs":
		return "recorded attempt custody"
	case "launch_failed", "launch_unavailable", contract.CauseDarwinPlainJobIsolation:
		return "prepared the attempt for launch"
	case contract.CauseLaunchBusy, "launcher_failed", "supervisor_failed":
		return "requested the process launch"
	case "sidecar_failed":
		return "launched the sidecar"
	default:
		return ""
	}
}

// The planner's capability rule already excludes protected image grants
// when the refusal arrives with the worker's withdrawn capability.
func (w *txn) viewWithdrawn(machine string, cause *contract.Cause) bool {
	if cause.DetailCode != contract.EnvironmentViewWithdrawn {
		return false
	}
	inv := w.machine(machine).Inventory
	return !inv.WheelImages && inv.WheelImageViewFailure != ""
}

func (w *txn) refusalSample(machine string) contract.Sample {
	if w.reportFence == machine {
		return w.checkinEvidence
	}
	if m := w.q.machines[machine]; m != nil {
		return m.sample.WithInteractiveReserve(m.rec.InteractiveReserveGB)
	}
	return contract.Sample{}
}

// ranShort says whether a was stopped as its machine ran out of memory.
func ranShort(a *store.Attempt) bool {
	return a.WorkerStop == contract.StopMemory || a.Stop != nil && a.Stop.Cause == contract.StopMemory
}

// waitForRoom keeps j off a's machine until it has the disk or RAM the attempt
// ran short of. read is the worker's own reading then, if it sent one, and peak
// the RAM the attempt used, and gave back.
func (w *txn) waitForRoom(j *store.Job, a *store.Attempt, cause *contract.Cause, read *contract.Refusal, peak contract.PoolPeak) {
	kind, sample := contract.RefusedRAM, w.refusalSample(a.Machine)
	if cause.Code == contract.CauseDiskHeadroom {
		kind = contract.RefusedDisk
	}
	var r contract.Refusal
	switch {
	case read != nil && read.Kind == kind && !read.At.IsZero():
		r = *read
	case kind == contract.RefusedDisk:
		r = sample.OutOfDisk("")
	default:
		r = sample.OutOfRAM("")
	}
	r.Machine, r.Reason = a.Machine, cmp.Or(cause.Reason, causeText(cause))
	if kind == contract.RefusedRAM {
		if peak.Killed { // the opening it had was too small
			peak.Bytes = max(peak.Bytes, peak.Expected) // it may have died before it was read
			r.Need = map[string]uint64{"ram": contract.AddBytes(max(peak.Seen, peak.Expected), sample.RAMReserve())}
			if r.Times = j.MemoryKills; r.Times > 1 {
				r.Reason = fmt.Sprintf("the kernel killed it for lack of memory %d times in a row, the last time with %s of RAM given to it", r.Times, gibBytes(a.Expected["ram"]))
				cause.Reason = r.Reason
			}
		}
		r = r.Freed(peak.Bytes)
		if last := j.Refusals.RAM(a.Machine); last.Stopped && !peak.Killed {
			r = last.NotLaunched(r)
		}
		j.Refusals = j.Refusals.With(r)
		return
	}
	// What the launch itself took comes back, and is no more room than it had.
	var variant contract.Variant
	if v := w.q.variants[j.ID]; a.Variant >= 0 && a.Variant < len(v) {
		variant = v[a.Variant]
	}
	disk := attemptDisk(j)
	own := contract.AddBytes(disk.InputBytes, disk.Writes(variant))
	r.Tried = maps.Clone(r.Tried)
	for id, room := range r.Tried {
		r.Tried[id] = room + min(a.DiskRoom[id]-min(a.DiskRoom[id], room), max(own, r.Need[id]))
	}
	j.Refusals = j.Refusals.With(r.Following(j.Refusals.Disk(a.Machine), a.GrantedAt, j.Spec.Class == "production"))
}

// fenceMemoryStop requires RAM observed after the stopped tree exited.
// A check-in can report release beside a sample from before that release.
func (q *Queue) fenceMemoryStop(w *txn, a *store.Attempt, stoppedAt time.Time) {
	if stoppedAt.IsZero() && a.WorkerStop != contract.StopMemory && (a.Stop == nil || a.Stop.Cause != contract.StopMemory) &&
		(a.Cause == nil || a.Cause.Code != contract.CauseMemoryOverExpected) {
		return
	}
	q.fenceMemoryReading(w, a.Machine, stoppedAt)
}

func (q *Queue) fenceMemoryReading(w *txn, machine string, stoppedAt time.Time) {
	m := q.machines[machine]
	if m == nil {
		return
	}
	at := stoppedAt
	for _, sampleAt := range []time.Time{m.sample.At, w.checkinEvidence.At} {
		if sampleAt.After(at) {
			at = sampleAt
		}
	}
	if at.After(m.rec.MemoryStopAt) {
		w.machine(machine).MemoryStopAt = at
	}
}

func causeText(c *contract.Cause) string {
	if c == nil {
		return "no cause reported"
	}
	return strings.Trim(c.Operation+" "+c.Class+" "+c.Code, " ")
}

// dropSave lets go of a save, but for what a newer one still needs.
func (w *txn) dropSave(c *store.Checkpoint, newer ...contract.FileRef) {
	w.drop = append(w.drop, slices.DeleteFunc(append(refs(c.Files), c.Marker), func(r contract.FileRef) bool {
		return slices.Contains(newer, r)
	})...)
}

// requeue returns a job to the queue. A piece of a paused fan-out returns
// paused under its parent's pause, so no piece runs until the parent
// resumes.
func (q *Queue) requeue(w *txn, j *store.Job, why string) {
	// A grant that never started is still part of the same wait. Keep its
	// age through delivery withdrawals, worker refusals and lost contact.
	a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))
	if a == nil || a.StartedAt != nil || j.State.Terminal() {
		j.WaitingSince = w.now
	}
	j.State = contract.StateQueued
	if h := store.PieceHold(w.jobOr(j.Parent)); h != nil {
		q.pause(w, j, *h)
	}
	w.note(j.ID, why)
}

// retainedJobFiles lists what the job keeps after finishing.
func retainedJobFiles(j *store.Job, inputs contract.FileManifest) []contract.FileRef {
	files := append(refs(inputs), refs(j.Outputs)...)
	if j.Dependency != nil {
		files = append(files, refs(j.Dependency.Files)...)
	}
	if !j.Checkpoint.Whole() {
		files = append(files, j.SavedFiles()...)
	}
	return files
}

// finish moves a job to a terminal state and keeps its files for retention.
func (q *Queue) finish(w *txn, j *store.Job, state contract.JobState, diag, reason string) {
	j.Opening = nil
	j.State, j.Diagnostic, j.Reason, j.FinishedAt = state, diag, reason, tptr(w.now)
	w.note(j.ID, reason)
	inputs := j.OwnInputs
	if !inputsHeld(j, w.view(j.Parent)) {
		inputs = stored(j.Spec)
	}
	w.name(j.Spec, retainedJobFiles(j, inputs)...)
	if j.Checkpoint.Whole() { // it holds the job's memory, and nothing will wake it now
		w.dropSave(j.Checkpoint)
	}
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[id]
		if a.Ref.Job == j.ID {
			if a.ExpiredAt != nil && a.EndedAt == nil {
				q.settleExpiry(w, w.attempt(id))
			}
			w.name(j.Spec, refs(a.Kept)...)
		}
	}
	// A failed job's live attempt still stops through the move path.
	if state != contract.StateSucceeded {
		if a := w.attempt(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})); a != nil && a.Executable() && a.Stop == nil {
			w.orderStop(a, store.StopOrder{Cause: contract.StopCancel, Grace: q.window(a.Machine)})
			if a.Unsent {
				q.releaseAttempt(w, a, nil)
			}
		}
	}
	// A finished fan-out leaves memory with its tally; whether any piece
	// ran stays on its row, so its status reads no piece rows.
	if len(j.Children) > 0 {
		t, ok := w.pieces[j.ID]
		if !ok {
			t = q.pieces[j.ID]
		}
		j.PiecesRan = j.PiecesRan || t.ran
	}
	if pipelineResident(j) && state == contract.StateFailed {
		q.failPipelineStage(w, j)
	}
	var next []jobTask
	if len(j.Children) != 0 {
		j.PiecesRan = j.PiecesRan || q.ran(j)
		next = append(next, jobTask{ID: j.ID, Op: inheritPiece, Children: true})
	}
	if j.Parent != "" {
		next = append(next, jobTask{ID: j.Parent, Op: settlePieces})
	}
	w.walk(append(next, jobTask{ID: j.ID, Op: resolveDependency, Consumers: true})...)
}

// settleParent folds a fan-out's pieces into the parent's state. Pieces that
// finished in earlier writes come from the parent's tally, never their rows:
// this runs under q.mu on every piece's finish.
func (q *Queue) settleParent(w *txn, id string) {
	// A reopened piece can outlive its parent. Check before taking a
	// writable copy so its next finish cannot revise a terminal parent.
	if p := w.view(id); p == nil || p.State.Terminal() {
		return
	}
	p := w.job(id)
	out, ok := w.pieces[id]
	if !ok {
		out = q.pieces[id].clone()
	}
	pending := false
	for _, cid := range p.Children {
		switch c := w.jobs[cid]; {
		case out.done[cid]:
		case c != nil && c.State.Terminal():
			out.count(c)
		case c != nil || q.jobs[cid] != nil:
			pending = true
		default:
			// Neither live nor tallied: a piece row the queue lost.
			out.done[cid] = true
			out.failed = append(out.failed, "?")
		}
	}
	// The parent holds its finished pieces' outputs until it finishes, which
	// holds them for retention as its own: it settles on refs a piece's
	// result verified and retention never let go of.
	w.pieces[id] = out
	p.RebuiltBy = out.rebuilt
	switch {
	case pending:
	case len(out.failed) == 0:
		p.Outputs = maps.Clone(out.files)
		q.finish(w, p, contract.StateSucceeded, "", "")
	case p.CancelledAt != nil:
		q.finish(w, p, contract.StateCancelled, "", "cancel requested")
	default:
		reason, holds := out.failure(len(p.Children))
		p.PieceHolds = holds
		q.finish(w, p, contract.StateFailed, "pieces_failed", reason)
	}
}

// failure renders the failed pieces in a fixed order.
func (out accepted) failure(total int) (string, []contract.PieceHold) {
	failed := slices.Clone(out.failed)
	var holds []contract.PieceHold
	slices.Sort(failed)
	index := map[holdKey]int{}
	for _, key := range failed {
		if h := out.ends[key].hold; h != nil {
			holds = groupHold(holds, index, *h)
		}
	}
	if out.pipeline {
		// The parent is the agent's single completion. Keep task/stage
		// keys with their cause, including when several share a resident.
		groups := map[string][]string{}
		var order []string
		for _, key := range failed {
			cause := cmp.Or(out.findings[key], string(out.ends[key].state), "missing task")
			if len(groups[cause]) == 0 {
				order = append(order, cause)
			}
			groups[cause] = append(groups[cause], key)
		}
		var report strings.Builder
		fmt.Fprintf(&report, "%d/%d task stages failed or cancelled", len(failed), total)
		for _, cause := range order {
			fmt.Fprintf(&report, "; %s: %s", strings.Join(groups[cause], ", "), cause)
		}
		return report.String(), holds
	}
	shown := failed[:min(10, len(failed))]
	reason := fmt.Sprintf("%d/%d pieces failed: %s", len(failed), total, strings.Join(shown, ", "))
	if len(failed) > len(shown) {
		reason += fmt.Sprintf(" and %d more", len(failed)-len(shown))
	}
	for _, finding := range slices.Compact(slices.Sorted(maps.Values(out.findings))) {
		reason += "; " + finding
	}
	return reason, holds
}

// accepted is a live fan-out's finished pieces: the succeeded pieces'
// outputs, each under its piece key, how many succeeded, whether any finished
// piece ever ran, which pieces finished, how each ended, and the keys of
// those that failed. A finished piece leaves memory; status, settling and
// `after:` edges on a piece read this tally instead of its stored row, so
// they read no rows under q.mu.
type accepted struct {
	pipeline bool
	files    contract.FileManifest
	n        int
	ran      bool
	done     map[string]bool      // finished pieces by job ID
	ends     map[string]pieceEnd  // finished pieces by piece key
	failed   []string             // piece keys of finished pieces that didn't succeed
	findings map[string]string    // terminal error by piece key
	rebuilt  []contract.RebuiltBy // what rebuilt programs made, and in which pieces
}

// pieceEnd is how one finished piece ended.
type pieceEnd struct {
	hold      *contract.Hold
	exec      contract.AttemptRef
	state     contract.JobState
	cancelled bool
	at        time.Time
	rebuilt   []contract.RebuiltBy
}

func newAccepted() accepted {
	return accepted{files: contract.FileManifest{}, done: map[string]bool{}, ends: map[string]pieceEnd{}, findings: map[string]string{}}
}

// clone is a copy a write may change; memory keeps the original until the
// write commits.
func (a accepted) clone() accepted {
	c := newAccepted()
	c.pipeline = a.pipeline
	maps.Copy(c.files, a.files)
	maps.Copy(c.done, a.done)
	maps.Copy(c.ends, a.ends)
	maps.Copy(c.findings, a.findings)
	c.n, c.ran, c.failed, c.rebuilt = a.n, a.ran, slices.Clone(a.failed), a.rebuilt
	return c
}

// Only a failed piece can reopen, so accepted files and successes stay put.
// Keep each sibling's evidence even when it reported the same failure.
func (a accepted) reopen(j *store.Job) accepted {
	out := a.clone()
	delete(out.done, j.ID)
	delete(out.ends, j.Piece)
	delete(out.findings, j.Piece)
	out.failed = slices.DeleteFunc(out.failed, func(key string) bool { return key == j.Piece })
	out.ran = false
	for _, end := range out.ends {
		out.ran = out.ran || end.exec.Attempt > 0
	}
	return out
}

// count tallies one finished piece once.
func (a *accepted) count(c *store.Job) {
	if a.done[c.ID] {
		return
	}
	a.done[c.ID] = true
	a.ran = a.ran || c.Attempt > 0
	end := pieceEnd{hold: c.LastHold, exec: contract.AttemptRef{Job: c.ID, Attempt: c.Attempt}, state: c.State, cancelled: c.CancelledAt != nil, rebuilt: c.MadeRebuilt()}
	if c.FinishedAt != nil {
		end.at = *c.FinishedAt
	}
	a.ends[c.Piece] = end
	if c.State != contract.StateSucceeded {
		a.failed = append(a.failed, c.Piece)
		a.pipeline = pipelineTask(c)
		if c.State == contract.StateFailed {
			finding := c.Diagnostic + ": " + c.Reason
			if a.pipeline && c.Diagnostic == "pipeline_task_failed" && len(c.Pipeline.Attempts) > 0 {
				last := c.Pipeline.Attempts[len(c.Pipeline.Attempts)-1]
				finding += " (myce logs " + last.Replica.Job + ")"
			}
			a.findings[c.Piece] = finding
		}
		return
	}
	for name, ref := range c.Outputs {
		a.files[c.Piece+"/"+name] = ref
	}
	for _, r := range end.rebuilt {
		r.Pieces = []string{c.Piece}
		a.rebuilt = contract.AddRebuilt(a.rebuilt, r)
	}
	a.n++
}

const missingOutput = "producer has no accepted output "

// resolve settles a waiting consumer from its producer's state as this write
// sees it (§2 Dependencies): ready with the accepted outputs mapped onto its
// inputs, failed upstream_failed when the producer will never deliver,
// cancelled when the producer was. It is the one place an edge is decided,
// called when a consumer is created or opened and whenever the job or piece
// its edge names finishes, so no order of submit, finish and settle leaves
// a consumer waiting on a producer that already ended.
//
// A fan-out's pieces share its edge, and the fan-out decides it: ready
// passes to every piece, and a producer that will never deliver fails or
// cancels the fan-out, which takes its pieces with it. Deciding it per piece
// would settle the fan-out from whichever pieces existed or finished first.
func (q *Queue) resolve(w *txn, id string) {
	c := w.view(id)
	if !waitingForDependency(c) {
		return
	}
	if p := q.fanOut(w, c); p != nil {
		if dependencyReady(p) {
			q.inherit(w, w.job(id), p)
		}
		return
	}
	a := c.Spec.After
	u := q.upstream(w, a)
	switch {
	case u.waiting:
		return
	case u.state == contract.StateSucceeded:
	case u.cancelled:
		q.cancel(w, w.job(id), upstreamCancelled)
		return
	default:
		q.finish(w, w.job(id), contract.StateFailed, "upstream_failed", "upstream "+a.Job+" did not succeed")
		return
	}
	if len(u.rebuilt) > 0 && c.Spec.EffectiveClass() == "production" {
		q.finish(w, w.job(id), contract.StateFailed, contract.CodeResultRebuilt, rebuiltResult(a.Job, u.rebuilt))
		return
	}
	if u.kept != nil && q.cfg.FileRetention > 0 && q.agedNow().After(u.kept.Add(q.cfg.FileRetention)) {
		q.finish(w, w.job(id), contract.StateFailed, contract.CodeResultExpired, "producer outputs expired")
		return
	}
	files := contract.FileManifest{}
	for _, local := range slices.Sorted(maps.Keys(a.Outputs)) {
		source := a.Outputs[local]
		ref, ok := u.outputs[source]
		if !ok {
			q.finish(w, w.job(id), contract.StateFailed, "upstream_failed", missingOutput+source)
			return
		}
		files[local] = ref
	}
	cj := w.job(id)
	u.rebuilt = slices.Clone(u.rebuilt)
	for i := range u.rebuilt {
		u.rebuilt[i].Pieces = nil // the producer's, not this job's
	}
	dep := &contract.DependencyState{State: "ready", Execution: u.exec, Files: files, RebuiltBy: u.rebuilt}
	dep.ReadyAt = tptr(w.now)
	w.name(cj.Spec, refs(files)...)
	if len(cj.Children) == 0 {
		q.follow(w, cj, dep)
		return
	}
	cj.Dependency = dep
	w.note(cj.ID, "upstream ready")
	w.walkPieces(cj, resolveDependency)
}

// fanOut is the live fan-out whose edge piece c shares, or nil.
func (q *Queue) fanOut(w *txn, c *store.Job) *store.Job {
	if c.Parent == "" {
		return nil
	}
	if p := w.view(c.Parent); sharesEdge(p) {
		return p
	}
	return nil
}

func waitingForDependency(j *store.Job) bool {
	return j != nil && j.Spec.After != nil && !j.State.Terminal() && j.CancelledAt == nil && !dependencyReady(j)
}

func dependencyReady(j *store.Job) bool {
	return j.Dependency != nil && j.Dependency.State == "ready"
}

// A piece never decides its own upstream edge.
func (q *Queue) inherit(w *txn, j, parent *store.Job) {
	if parent.State.Terminal() {
		q.cancel(w, j, "parent "+string(parent.State))
	} else if dependencyReady(parent) {
		q.follow(w, j, parent.Dependency)
	}
}

// follow makes a waiting job ready on its decided edge.
func (q *Queue) follow(w *txn, j *store.Job, dep *contract.DependencyState) {
	d := *dep
	d.Files = maps.Clone(dep.Files)
	j.Dependency, j.WaitingSince = &d, w.now
	if key := j.CheckoutMemoryRecipe; key != "" {
		j.CheckoutMemoryRecipe = key.WithDependencies(d.Files)
	}
	w.note(j.ID, "upstream ready")
	q.markReady(w, j)
}

// rebuiltResult tells a production job's submitter why it can't have a result
// and how to get one it can.
func rebuiltResult(job string, made []contract.RebuiltBy) string {
	target, from := made[0].Platforms()
	return fmt.Sprintf("job %s's result comes from a program written for %s and rebuilt for %s, and production takes only results of programs run as written. "+
		"Run that job again with --platform %s and a new --key, then submit this one after it", job, from, target, from)
}

// edge is what an `after:` edge sees of its producer (the job, or the one
// piece it selects) as of a write.
type edge struct {
	waiting   bool // the producer may still deliver
	state     contract.JobState
	cancelled bool
	exec      contract.AttemptRef
	outputs   contract.FileManifest // accepted outputs by the names the edge maps
	rebuilt   []contract.RebuiltBy  // what rebuilt programs made of them
	kept      *time.Time            // when retention last renewed them; nil while a live parent holds them
}

// upstream reads an edge's producer from memory: this write, the live jobs
// and the live fan-outs' tallies, then the rows read for this write before
// the lock (w.rows). It loads nothing.
func (q *Queue) upstream(w *txn, a *contract.PieceDependency) edge {
	p := w.view(a.Job)
	if p == nil {
		// No such producer, or a finished one this write holds no row of:
		// the parent of a piece that finished after it, which a finished
		// parent's cancellation left unable to succeed. Neither delivers.
		return edge{}
	}
	// Cancelling the job an edge names cancels its consumers once committed,
	// as cancel does for those already waiting, unless it already succeeded.
	if p.CancelledAt != nil && p.State != contract.StateSucceeded {
		return edge{cancelled: true}
	}
	if a.Piece == "" {
		if !p.State.Terminal() {
			return edge{waiting: true}
		}
		return edge{state: p.State, cancelled: p.CancelledAt != nil || p.State == contract.StateCancelled,
			exec: contract.AttemptRef{Job: p.ID, Attempt: p.Attempt}, outputs: p.Outputs, rebuilt: p.RebuiltIn(a.Outputs, p.RebuiltBy), kept: p.FinishedAt}
	}
	// A piece's outputs stay held while its parent is live; once the parent
	// finishes, from the piece's finish, or the parent's if it succeeded on
	// them.
	kept := func(at time.Time) *time.Time {
		switch {
		case !p.State.Terminal():
			return nil
		case p.State == contract.StateSucceeded && p.FinishedAt != nil && p.FinishedAt.After(at):
			return p.FinishedAt
		}
		return &at
	}
	for _, cid := range p.Children {
		c := w.view(cid)
		if c == nil || c.Piece != a.Piece {
			continue
		}
		if !c.State.Terminal() {
			return edge{waiting: true}
		}
		var at time.Time
		if c.FinishedAt != nil {
			at = *c.FinishedAt
		}
		return edge{state: c.State, cancelled: c.CancelledAt != nil || c.State == contract.StateCancelled,
			exec: contract.AttemptRef{Job: c.ID, Attempt: c.Attempt}, outputs: c.Outputs, rebuilt: c.MadeRebuilt(), kept: kept(at)}
	}
	t, ok := w.pieces[p.ID]
	if !ok {
		t, ok = q.pieces[p.ID]
	}
	if end, done := t.ends[a.Piece]; ok && done {
		out := contract.FileManifest{}
		for _, source := range a.Outputs {
			if ref, ok := t.files[a.Piece+"/"+source]; ok {
				out[source] = ref
			}
		}
		return edge{state: end.state, cancelled: end.cancelled, exec: end.exec, outputs: out, rebuilt: end.rebuilt, kept: kept(end.at)}
	}
	if !p.State.Terminal() {
		return edge{waiting: true}
	}
	// A finished parent without the piece: it will never deliver.
	return edge{state: p.State, cancelled: p.CancelledAt != nil || p.State == contract.StateCancelled}
}

// expired reports a terminal job whose files passed retention.
func (q *Queue) expired(j *store.Job) bool {
	return q.cfg.FileRetention > 0 && j.FinishedAt != nil && q.agedNow().After(j.FinishedAt.Add(q.cfg.FileRetention))
}

// memoryExceedsFleet reports an actionable error when what a proven RAM stop
// or a kernel kill shows the job needs already reached or exceeded every compatible registered
// machine's static RAM ceiling (capacity less reserve), so no retry can run.
func (q *Queue) memoryExceedsFleet(j *store.Job, a *store.Attempt) string {
	pk := a.Peaks["ram"]
	if !pk.OverE || !pk.Killed && !provenMemoryStop(a) || len(q.machines) == 0 {
		return ""
	}
	from := max(pk.Bytes, pk.Expected)
	if pk.Killed { // only what was read of its own memory proves a need: see Outgrew
		from = pk.Seen
	}
	if from == 0 {
		return ""
	}
	variants := q.variants[j.ID]
	if len(variants) == 0 {
		return ""
	}
	jv := q.staticJob(j.Spec)
	var bestCeil uint64
	matched := false
	for _, m := range q.machines {
		mv := q.staticMachine(m)
		for i := range variants {
			if ceil, why := pour.StaticFit(&jv, &variants[i], &mv); why == "" {
				matched = true
				bestCeil = max(bestCeil, ceil)
				if ceil > from {
					return ""
				}
			}
		}
	}
	if !matched {
		return ""
	}
	return fmt.Sprintf("observed RAM peak %s reached the largest compatible machine's %s ceiling; reduce memory use or batch size and resubmit",
		gibBytes(from), gibBytes(bestCeil))
}

// work is the sibling execution identity of a job (command + environment +
// extension + models + memory limit + isolation, omitting inputs and piece
// args); a fan-out's pieces share their parent's.
func (q *Queue) work(j *store.Job) contract.WorkKey {
	if j.Trial != nil {
		return j.Trial.Work // its spec left out what a check must not repeat
	}
	var parent *store.Job
	if j.Parent != "" {
		parent = q.jobs[j.Parent]
	}
	return workRecipe(j, parent)
}

// chargeUsage adds an attempt's slot-seconds to its project's decayed use.
func (q *Queue) chargeUsage(w *txn, project string, a *store.Attempt, run time.Duration) {
	if run <= 0 {
		return
	}
	u, ok := w.usage[project]
	if !ok {
		u = q.usage[project]
	}
	w.usage[project] = chargeSlots(u, w.now, *a.EndedAt, slotSeconds(a, run))
}

func chargeSlots(u store.Use, now, ended time.Time, seconds float64) store.Use {
	u = decay(u, now)
	charge := decay(store.Use{At: ended, Seconds: seconds}, now)
	u.Seconds += charge.Seconds
	return u
}

func slotSeconds(a *store.Attempt, run time.Duration) float64 {
	return run.Seconds() * float64(max(1, len(a.Devices)))
}

func decay(u store.Use, now time.Time) store.Use {
	if !u.At.IsZero() && now.After(u.At) {
		u.Seconds *= math.Exp2(-now.Sub(u.At).Seconds() / usageHalfLife.Seconds())
	}
	u.At = now
	return u
}

// settleCancel finishes a cancelled job once none of its attempts can still
// hold a machine.
func (q *Queue) settleCancel(w *txn, j *store.Job) {
	if j.State.Terminal() {
		return
	}
	if q.holding(w, j.ID) || q.holdsPipelineItem(w, j) {
		j.State = contract.StateStopping
		return
	}
	q.finish(w, j, contract.StateCancelled, "", "cancel requested")
}

// holding reports whether any attempt of the job still holds a machine.
func (q *Queue) holding(w *txn, job string) bool {
	for id, a := range q.attempts {
		if a.Ref.Job != job {
			continue
		}
		if wa := w.attempts[id]; wa != nil {
			a = wa
		}
		if a.Live() {
			return true
		}
	}
	for _, a := range w.attempts {
		if a.Ref.Job == job && a.Live() {
			return true
		}
	}
	return false
}

const (
	cancelRequested   = "cancel requested"
	parentCancelled   = "parent cancelled"
	upstreamCancelled = "upstream cancelled"
)

// Stop grants first. Descendants must see CancelledAt before they
// settle their parent. A terminal settlement writes its own diagnostic,
// so the upstream provenance is the final operation of this visit.
func (q *Queue) cancel(w *txn, j *store.Job, why string) {
	var next []jobTask
	if firstCancellation(j) {
		if j.State.Terminal() {
			j.CancelAcked = tptr(w.now)
		} else {
			j.CancelledAt = tptr(w.now)
			w.note(j.ID, why)
			if j.Attempt > 0 {
				next = append(next, jobTask{ID: j.ID, Op: stopGrants})
			}
			settle := settleCancellation
			if len(j.Children) > 0 {
				next = append(next, jobTask{ID: j.ID, Op: cancelPiece, Children: true})
				settle = settlePieces
			}
			next = append(next, jobTask{ID: j.ID, Op: cancelDependent, Consumers: true}, jobTask{ID: j.ID, Op: settle})
		}
	}
	if why == upstreamCancelled {
		next = append(next, jobTask{ID: j.ID, Op: markUpstream})
	}
	w.walk(next...)
}

// cancelAttempt applies one stop order independently of family settlement.
func (q *Queue) cancelAttempt(w *txn, wa *store.Attempt) {
	switch {
	case wa.ExpiredAt != nil && wa.EndedAt == nil:
		w.orderStop(wa, store.StopOrder{Cause: contract.StopCancel})
		q.settleExpiry(w, wa)
	case wa.Executable() && (wa.Stop == nil || wa.Stop.Cause != contract.StopCancel):
		w.orderStop(wa, store.StopOrder{Cause: contract.StopCancel, Grace: q.window(wa.Machine)})
		if wa.Unsent {
			q.releaseAttempt(w, wa, nil)
		}
	}
}

// orderStop commits the stop and fixes the release forecast on the first order.
func (w *txn) orderStop(a *store.Attempt, stop store.StopOrder) {
	stop.At = w.now
	a.Stop = &stop
	if a.ReleaseBy.IsZero() {
		a.ReleaseBy = w.now.Add(w.q.leaves(a, stop) + w.q.window(a.Machine))
	}
}

// leaves is how soon a stopped attempt should be gone. Later than that it is
// late, and what waits for its room looks elsewhere. For a program that is
// frozen that is long before its grace ends.
func (q *Queue) leaves(a *store.Attempt, stop store.StopOrder) time.Duration {
	if !stop.Save || a.CanMove != contract.MoveProgram {
		return stop.Grace
	}
	return min(stop.Grace, q.freezing(a))
}

func (q *Queue) freezing(a *store.Attempt) time.Duration {
	ram := a.Expected["ram"]
	if m := q.machines[a.Machine]; m != nil {
		for _, r := range m.sample.Attempts {
			if r.Ref == a.Ref {
				ram = max(ram, r.Footprint["ram"], r.HighWater["ram"])
			}
		}
	}
	return contract.FreezeTime(ram)
}

// window is one control window for a machine: its measured check-in
// allowance, the time a stop or kill directive needs to reach it.
func (q *Queue) window(machine string) time.Duration {
	if m := q.machines[machine]; m != nil {
		return m.allowance()
	}
	return 3 * idlePeriod
}
