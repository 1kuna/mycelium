package myce

import (
	"fmt"
	"maps"
	"strings"
	"time"
)

const recoveryAttentionDelay = 2 * time.Minute

// Status presentation consumes measured facts and the existing queue projection.
// It never selects a hypha or changes an admission decision.
func HyphaAvailability(m *Machine) string {
	state := hyphaAvailability(m)
	if m.AwakeAssertion == nil || m.Gone || m.Suspect {
		return state
	}
	if *m.AwakeAssertion {
		return state + "; awake assertion held"
	}
	return state + "; awake assertion released"
}

func hyphaAvailability(m *Machine) string {
	switch {
	case m.Disabled != "":
		return "disabled by operator"
	case m.Gone:
		return "offline; waiting for this hypha to return"
	case m.Leaving:
		return "leaving; no new work"
	case m.Recovering:
		state := "recovering saved attempts; no new work"
		if m.Suspect {
			state = "suspect; waiting for worker contact; " + state
		}
		if m.RecoveringSince != nil {
			state += " since " + m.RecoveringSince.UTC().Format(time.RFC3339)
		}
		if m.RecoveryNeedsAttention {
			state += "; needs attention (recovery longer than 2 minutes)"
		}
		return state
	case m.Suspect:
		return "suspect; waiting for worker contact; no new work"
	}
	if m.CPUCapacityReason != "" && m.GPU == "cpu" {
		return m.CPUCapacityReason
	}
	if why := inventoryWaitingReason(m); why != "" {
		return why
	}
	if reason := capabilityUnavailableReason(m); reason != "" {
		return reason
	}
	if a := machineAvailability(m); a != nil && !a.Available {
		return availabilityWords(a.Reason)
	}
	if m.AdmissionReason != "" {
		return admissionWords(m.AdmissionReason)
	}
	if m.MemoryError != "" || m.HostMemoryError != "" {
		return "waiting for memory readings"
	}
	if a := machineAvailability(m); a != nil && a.Available && a.Reason == "CPU thermal coverage waived for desktop" {
		return "available for work; CPU thermal coverage waived for desktop"
	}
	if m.CPUIsolation == "not-enforced" {
		return "available for work; GPU isolation is not enforced for CPU work (Metal has no device mask)"
	}
	return "available for work"
}

func availabilityWords(reason string) string {
	switch reason {
	case "waiting for 5 idle minutes":
		return "hypha in use by its owner; waiting for 5 idle minutes"
	case "on battery":
		return "hypha on battery; waiting for external power"
	case "cooling down":
		return "hypha hot; waiting to cool down"
	case "owner signals stale":
		return "hypha availability readings are out of date"
	case "power source unavailable":
		return "hypha power source is unknown"
	case "external power required":
		return "hypha needs external power"
	case "owner activity unavailable":
		return "hypha owner activity is unknown"
	case "host CPU thermal coverage unavailable":
		return "host CPU thermal coverage unavailable"
	case "heat sensing unavailable":
		return "hypha temperature is unknown"
	default:
		return "hypha availability is unknown"
	}
}
func admissionWords(reason string) string {
	if reason == "planned host maintenance" {
		return reason
	}
	if strings.HasPrefix(reason, "maximum simultaneous jobs reached") {
		return "simultaneous job limit reached; reservations do not measure utilization"
	}
	return availabilityWords(reason)
}

// A mount can withhold storage-dependent work while the hypha still takes
// compatible jobs. Show its current evidence alongside general availability.
func compactMountStatus(m *Machine) string {
	var mounts []HostMountHealth
	if h := m.HostHealth; h != nil && len(h.History) > 0 {
		mounts = h.History[len(h.History)-1].Mounts
	}
	var status string
	for _, root := range []struct{ role, label string }{
		{"nas", "NAS mount"}, {"checkpoint", "checkpoint mount"}, {"job-files", "job-files mount"},
	} {
		cause := ""
		for _, mount := range mounts {
			if mount.Root == root.role {
				cause = mountStatusWords(mount.Reason)
				break
			}
		}
		if cause == "" {
			for _, unavailable := range m.UnavailableRoots {
				if unavailable.Root == root.role {
					cause = mountStatusWords(unavailable.Reason)
					break
				}
			}
		}
		if cause != "" {
			status += "; " + root.label + " " + cause
		}
	}
	return status
}

func mountStatusWords(reason string) string {
	switch reason {
	case "mount_probe_stalled":
		return "stalled"
	case "mount_probe_failed":
		return "unreachable"
	case mountNotMounted, "configured NAS mount missing":
		return "missing"
	case "mount_macos_approval_required":
		return "needs macOS approval"
	case "mount_linux_operator_required":
		return "access denied; operator action required"
	case "mount_inventory_unavailable", "configured NAS mount inventory unavailable":
		return "inventory unavailable"
	case "mount_automount_pending":
		return "waiting for automount confirmation"
	default:
		return ""
	}
}

// JobStatusLine presents the current state and its most relevant reason and action.
func JobStatusLine(j *Job) string {
	blocker := observeJobReason(j)
	line := JobState(j)
	if j.Machine != "" {
		line += " on " + j.Machine
	}
	if blocker.reason != "" {
		line += ". " + strings.Join(strings.Fields(blocker.reason), " ")
	}
	if blocker.next != "" {
		line += "; next: " + strings.Join(strings.Fields(blocker.next), " ")
	}
	if failure := j.CheckpointConversionFailure; failure != nil {
		line += ". Checkpoint conversion"
		if failure.AttemptedGeneration != nil {
			line += fmt.Sprintf(" of generation %d", *failure.AttemptedGeneration)
		}
		line += fmt.Sprintf(" failed during %s (%s)", failure.Phase, failure.Reason)
	}
	if verified := j.LastVerifiedCheckpoint; verified != nil {
		line += fmt.Sprintf(". Last verified checkpoint generation %d", verified.Generation)
		if verified.At != nil {
			line += " at " + verified.At.UTC().Format(time.RFC3339)
		}
	}
	return line
}

// JobReason is the job's one current reason and its next action, as default
// status, wait and run print it.
func JobReason(j *Job) string {
	blocker := observeJobReason(j)
	if blocker.finding != nil && j.DiagnosticCode == deadEndWait {
		return blocker.finding.Text()
	}
	reason := blocker.text()
	if recovery := j.HealthRecovery; recovery != nil && !blocker.recovery {
		if reason != "" {
			reason += "; "
		}
		reason += recovery.Summary
		if recovery.NextStep != "" {
			reason += "; " + recovery.NextStep
		}
	}
	if j.State == "queued" && len(j.NativeIsolationRefusals) != 0 {
		if reason != "" {
			reason += "; "
		}
		reason += "native isolation refused on " + nativeIsolationRefusalDetails(j)
	}
	if c := j.WorkerDataCleanup; c != nil {
		if reason != "" {
			reason += "; "
		}
		reason += "worker data cleanup: " + c.State
	}
	return reason
}

// JobHold is the job's one hold record: the queue's wait for a queued job, or
// its pause. Nil when nothing holds it.
func JobHold(j *Job) *Hold {
	if j.State == "paused" && j.Pause != nil {
		if j.Hold != nil && (j.Hold.Kind == "paused" || j.Hold.Kind == checkpointFloorMissingHold || j.Hold.Kind == modelSnapshotResumeHold || j.Hold.Kind == nativeIsolationSetup) {
			return j.Hold
		}
		return pauseHold(j)
	}
	if j.State == "queued" {
		return j.Hold
	}
	return nil
}

// jobStatusReason selects the public blocker once. Its owner, next action and
// evidence travel with the hold; formatting only decides which to show.
type jobStatusReason struct {
	hold         *Hold
	finding      *JobFinding
	reason, next string
	recovery     bool
}

func observeJobReason(j *Job) jobStatusReason {
	hold := JobHold(j)
	switch {
	case hold != nil && hold.TargetLimit != nil:
		return jobStatusReason{hold: hold, reason: hold.TargetLimit.Reason, next: hold.TargetLimit.Next}
	case j.Finding != nil && (hold == nil || j.DiagnosticCode == deadEndWait):
		return jobStatusReason{finding: j.Finding, reason: j.Finding.What, next: j.Finding.Action}
	case hold != nil && hold.Reason != "":
		return jobStatusReason{hold: hold, reason: hold.Reason, next: hold.Next}
	case hold == nil && j.HealthRecovery != nil:
		return jobStatusReason{reason: j.HealthRecovery.Summary, next: j.HealthRecovery.NextStep, recovery: true}
	}
	reason := j.Reason
	if hold != nil {
		reason = ""
	}
	if reason == "" {
		switch j.State {
		case "queued":
			reason = "waiting for a hypha to take this job"
		case "running":
			reason = "running now"
		case "stopping":
			reason = "waiting for this attempt to stop"
		}
	}
	return jobStatusReason{hold: hold, reason: reason}
}

func (r jobStatusReason) text() string {
	if r.finding != nil {
		return r.finding.Text()
	}
	if r.hold != nil {
		if text := r.hold.Text(); text != "" {
			return text
		}
	}
	if r.next != "" {
		return r.reason + "; next: " + r.next
	}
	return r.reason
}

// Called on a detached status copy. The scheduler's reason
// is authoritative; status only words it for readers.
func (q *Queue) statusWaitingReason(j *Job, wait *Hold) string {
	j.Hold = wait
	if j.Hold == nil {
		j.Hold = q.jobHold(j)
	}
	if j.Hold != nil {
		if budget := q.startStatusBudget(j); budget != "" {
			hold := *j.Hold
			if hold.Detail != "" {
				hold.Detail += "; "
			}
			hold.Detail += budget
			j.Hold = &hold
		}
		return holdReason(j.Hold)
	}
	return statusWaitingText(j, j.Reason)
}

func statusWaitingText(j *Job, reason string) string {
	const legacyRequeue = "requeued: disabled by operator; "
	const requeue = "requeued after being disabled; "
	prefix := ""
	for strings.HasPrefix(reason, legacyRequeue) {
		prefix += requeue
		reason = strings.TrimPrefix(reason, legacyRequeue)
	}
	if strings.HasPrefix(reason, "waiting for an extension for ") {
		return prefix + "no extension is installed for this " + statusWorkType(j)
	}
	if strings.HasPrefix(reason, "waiting for a qualified extension for ") {
		return prefix + "no hypha has a qualified extension for this " + statusWorkType(j)
	}
	// Environment keys may be absolute lock-file paths. Never display them.
	if key := j.Spec.Environment.Key(); key != "" {
		reason = strings.ReplaceAll(reason, key, "required software")
	}
	reason = statusWaitWords.Replace(reason)
	if reason == "" {
		reason = "waiting for a hypha to take this job"
	}
	return prefix + reason
}

var statusWaitWords = strings.NewReplacer(
	"waiting for a worker to pull this job", "waiting for a hypha to take this job",
	"waiting for a busy machine to make room", "waiting for a busy hypha to make room",
	"waiting for a free machine", "waiting for a free hypha",
	"NAS checkpoint root is unreachable", "saved progress storage is unavailable",
	"building environment:", "preparing software:",
	"environment not ready:", "software not ready:",
	"concurrent experiment cap", "simultaneous experiment limit",
	"GPU memory share cap", "accelerator memory share limit",
	"telemetry unavailable", "memory readings unavailable",
)

func statusWorkType(j *Job) string {
	if j.Spec.Program != nil {
		return "program"
	}
	return "kind of work"
}

func (q *Queue) projectJob(stored *Job, placement queuePlacement, forStatus bool) *Job {
	value := *stored
	if !forStatus {
		value = cloneJob(stored)
		q.projectCancellation(&value, stored)
	}
	j := &value
	if j.State == "queued" {
		j.Reason = ""
		if !forStatus {
			j.Reason = holdReason(placement.hold)
		}
		if j.RequeuedByOperator {
			j.Reason = "requeued: disabled by operator; " + j.Reason
		}
	}
	if !forStatus || j.State != "queued" {
		if budget := q.startStatusBudget(j); budget != "" {
			j.Reason = budget
			if j.State == "queued" && placement.hold != nil {
				j.Reason = holdReason(placement.hold) + "; " + budget
			}
		}
	}
	projectReleasedJobReason(j)
	j.QueueOrder = placement.order
	q.projectStatusLifecycle(j)
	if terminal(j.State) && j.LastStopOutcome == "release pending" {
		j.Reason += "; release pending"
	}
	return j
}

func projectReleasedJobReason(j *Job) {
	if j.State == "running" && j.ReleaseConfirmed {
		j.Reason = "execution released; awaiting final result publication"
		if cause := safeRuntimeCause(j.ExecutionCause); cause != nil && cause.Finalization != nil {
			j.Reason += "; " + cause.String()
		}
	}
}

func (q *Queue) projectStatusLifecycle(j *Job) {
	j.Reason = statusStopReason(j)
	j.Spec.Class = jobClass(j.Spec)
	j.PriorityPolicy = q.priorityMatch(j.Spec)
	q.projectRuntime(j)
}

func statusStopReason(j *Job) string {
	if j.State == "stopping" && j.Reason == priorityPreemptionCause {
		if c := currentAttemptCopy(j); c != nil &&
			(c.StopCause == memoryPressureCause || c.PriorityStop != nil && c.PriorityStop.Cause == memoryPressureCause) {
			return memoryPressureCause
		}
	}
	return j.Reason
}

func (q *Queue) projectCompactJob(stored *Job) *Job {
	j := *stored
	if j.State == "queued" && j.Reason == "" {
		j.Reason = "waiting; use myce status JOB_ID for placement diagnostics"
	}
	projectReleasedJobReason(&j)
	q.projectStatusLifecycle(&j)
	j = statusJobValue(&j)
	j.Timing = nil
	return &j
}

// projectStatusJob projects a selected detail or history row. The captured
// context owns the facts, and projection leaves the stored row intact.
func (q *Queue) projectStatusJob(stored *Job, placement queuePlacement, receipt bool) *Job {
	j := q.projectJob(stored, placement, true)
	if receipt && j.Resources == nil {
		j.Resources = jobResources(j)
	}
	q.projectJobDiagnostics(j, placement.hold, true, receipt)
	return j
}

func (q *Queue) projectJobDiagnostics(j *Job, wait *Hold, forStatus, jobReply bool) {
	projectCommandStarted(j)
	if j.State == "queued" {
		if forStatus {
			j.Reason = q.statusWaitingReason(j, wait)
			wait = j.Hold
		}
		if wait != nil && wait.code != "" {
			j.DiagnosticCode = wait.code
		}
	} else if j.ExecutionCause != nil && j.ExecutionCause.Class == cpuIsolationUnavailable {
		j.DiagnosticCode = cpuIsolationUnavailable
	}
	if forStatus {
		q.statusEligibility(j)
		q.projectVariantEligibility(j)
		if j.State == "paused" {
			j.Hold = pauseHold(j)
		}
		lock := j.EnvironmentLock
		// Status projection owns a fully detached view. Redaction can reuse
		// its fields without another JSON round-trip for every job.
		*j = statusJobValue(j)
		if q.statusResume[j.ID] {
			j.Finding.Action = "myce resume " + j.ID
		}
		if !jobReply && j.Cancellation != nil {
			ack := *j.Cancellation
			ack.SubmissionKey = nil
			j.Cancellation = &ack
		}
		if jobReply {
			if lock != nil {
				copied := *lock
				copied.SHA256 = maps.Clone(lock.SHA256)
				j.EnvironmentLock = &copied
			}
		}
	}
}

// UnifiedMemoryOwnerReserve is the configured host reserve. Older workers may
// still report part of it on a unified device.
func (m *Machine) UnifiedMemoryOwnerReserve() (float64, bool) {
	unified := m.UnifiedMemory
	reserve := 0.0
	if m.MemoryObservation != nil {
		reserve = m.MemoryObservation.ReserveGB
	}
	if unified {
		reserve = max(reserve, m.ReservedMemoryGB)
	}
	for _, d := range m.Devices {
		if d.UnifiedMemory {
			unified = true
			reserve = max(reserve, d.ReserveMemoryGB)
		}
	}
	return reserve, unified
}

func (q *Queue) projectStatusMachine(m *Machine, compact bool) Machine {
	now := q.clock.Now()
	copy := cloneMachine(m)
	copy.Suspect = q.workerSuspect(m, now)
	if m.Gone || copy.Suspect || q.unreported[m.ID] {
		copy.MemoryShadow = nil
		copy.AwakeAssertion = nil
	}
	copy.ExternalMemory = q.externalMemoryStatus(hostID(m))
	if copy.IOPressure != nil {
		copy.IOPressure.AgeSeconds += max(0, now.Sub(copy.IOPressure.ReceivedAt).Seconds())
	}
	for i, v := range copy.DiskVolumes {
		copy.DiskVolumes[i] = q.currentDiskVolume(v, m.DiskReceivedAt)
	}
	copy.RecoveryNeedsAttention = m.Recovering && m.RecoveringSince != nil && now.Sub(*m.RecoveringSince) > recoveryAttentionDelay
	q.machineDeviceStatus(&copy, m)
	copy.AdmissionReason = q.machineLimitReason(m)
	copy.Disabled = ""
	copy.LastResort = q.s.HostMaintenance[hostID(m)].LastResort
	if q.maintenanceBlocked(hostID(m)) {
		copy.Disabled = "planned host maintenance"
	}
	if a := machineAvailability(m); a != nil && !a.Available {
		copy.AdmissionReason = a.Reason
	}
	copy.ReservedMemoryGB, copy.MemoryUsedGB = 0, 0 // Used is total − free.
	copy.retiredModelReports = retiredModelReports{}
	return copy
}
