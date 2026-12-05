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

// JobStatusLine combines execution state with the projected reason.
func JobStatusLine(j *Job) string {
	line := JobState(j)
	if j.Machine != "" {
		line += " on " + j.Machine
	}
	if reason := JobReason(j); reason != "" {
		line += ". " + strings.Join(strings.Fields(reason), " ")
	}
	if j.StartBudget != "" && j.StartBudget != j.Reason {
		line += "; " + j.StartBudget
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
	return line + JobPlanAge(j)
}

func JobPlanAge(j *Job) string {
	if j.PlanAgeSeconds != nil {
		return fmt.Sprintf("; placement plan age %.1fs", *j.PlanAgeSeconds)
	}
	return ""
}

func JobReason(j *Job) string {
	if j.Hold != nil {
		return j.Hold.FullText()
	}
	if j.Finding != nil {
		return j.Finding.Text()
	}
	if j.HealthRecovery != nil {
		return j.HealthRecovery.Summary + "; " + j.HealthRecovery.NextStep
	}
	return j.Reason
}

func (q *Queue) jobStatusHold(j *Job) *Hold {
	switch j.State {
	case "paused":
		return pauseHold(j)
	case "queued":
		return plannerHold(q.publishedPlan.Load().reason(j.ID))
	default:
		return nil
	}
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

// Project one job from the pinned plan and its committed lifecycle facts.
func (q *Queue) projectStatusJob(stored *Job, public, receipt bool) *Job {
	value := *stored
	if !public {
		value = cloneJob(stored)
		q.projectCancellation(&value, stored)
	}
	j := &value
	j.QueueOrder = 0
	switch j.State {
	case "queued":
		plan := q.publishedPlan.Load()
		j.Hold, j.QueueOrder = plannerHold(plan.reason(j.ID)), plan.order(j.ID)
		j.Reason = holdReason(j.Hold)
		j.DiagnosticCode = j.Hold.code
	default:
		j.Hold = q.jobStatusHold(j)
		if j.ExecutionCause != nil && j.ExecutionCause.Class == cpuIsolationUnavailable {
			j.DiagnosticCode = cpuIsolationUnavailable
		} else if j.Hold != nil && j.Hold.code != "" {
			j.DiagnosticCode = j.Hold.code
		}
	}
	j.StartBudget = q.startStatusBudget(j)
	if j.StartBudget != "" && j.Hold == nil {
		j.Reason = j.StartBudget
	}
	projectReleasedJobReason(j)
	q.projectStatusLifecycle(j)
	if terminal(j.State) && j.LastStopOutcome == "release pending" {
		j.Reason += "; release pending"
	}
	projectCommandStarted(j)
	if !public {
		return j
	}
	if q.observationSelection == nil || !q.observationSelection.compact {
		q.statusEligibility(j)
	}
	lock := j.EnvironmentLock
	if receipt {
		j.PlanAgeSeconds = q.publishedPlan.Load().age(q.clock.Now())
		if j.Resources == nil {
			j.Resources = jobResources(j)
		}
	}
	*j = statusJobValue(j)
	if q.statusResume[j.ID] {
		j.Finding.Action = "myce resume " + j.ID
	}
	if !receipt && j.Cancellation != nil {
		ack := *j.Cancellation
		ack.SubmissionKey = nil
		j.Cancellation = &ack
	}
	if receipt && lock != nil {
		copied := *lock
		copied.SHA256 = maps.Clone(lock.SHA256)
		j.EnvironmentLock = &copied
	}
	return j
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
