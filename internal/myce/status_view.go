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

func resourceWords(platform string) string {
	if name := backendFor(platform).resourceName; name != "" {
		return name
	}
	return "unknown resource"
}
func profileSize(n uint64) string {
	if n == 0 {
		return "unknown"
	}
	return fmt.Sprintf("%.1f GiB", float64(n)/(1<<30))
}

// CapabilityProfileLines is additive: benchmark/ranking code owns the profile.
func CapabilityProfileLines(m *Machine) []string {
	p := m.CapabilityProfile
	if p == nil {
		return []string{"capability profile not reported"}
	}
	layout := "memory layout unknown"
	switch p.MemoryLayout {
	case "unified":
		layout = "unified memory (shared by CPU and accelerators)"
	case "separate":
		layout = "separate system and accelerator memory"
	}
	cpus := "CPU count unknown"
	if p.LogicalCPUs > 0 {
		cpus = fmt.Sprintf("%d logical CPUs", p.LogicalCPUs)
	}
	platform := p.OS + "/" + p.Arch
	if p.OS == "" || p.Arch == "" {
		platform = "operating system or architecture unknown"
	}
	lines := []string{fmt.Sprintf("%s; %s; %s", platform, cpus, layout), "system memory: " + profileSize(p.SystemMemoryBytes)}
	for _, a := range p.Accelerators {
		resource := resourceWords(a.Type)
		if a.Name != "" {
			resource += " (" + a.Name + ")"
		}
		lines = append(lines, resource+": "+profileSize(a.MemoryBytes))
	}
	if m.GPU == "cpu" {
		lines = append(lines, fmt.Sprintf("CPU admission: %d unreserved / %d admitted logical cores (%d reserved for owner); utilization unknown; no accelerator required", m.FreeCPUCores, m.EffectiveCPUCores, m.CPUReserveCores))
	} else if len(p.Accelerators) == 0 {
		lines = append(lines, "accelerator measurements not reported")
	}
	if len(m.DiskVolumes) == 0 {
		lines = append(lines, "local storage: "+profileSize(p.DiskFreeBytes)+" free / "+profileSize(p.DiskTotalBytes)+" total (startup)")
	} else {
		for _, v := range m.DiskVolumes {
			label := strings.Join(v.Roots, "+") + " disk: "
			if v.Error != "" {
				if !v.SampledAt.IsZero() {
					lines = append(lines, fmt.Sprintf("%sdisk reading unavailable; last reported %.1f / %.1f GiB free (age %.1fs)", label, float64(v.FreeBytes)/(1<<30), float64(v.TotalBytes)/(1<<30), v.AgeSeconds))
				} else {
					lines = append(lines, label+"disk reading unavailable")
				}
				continue
			}
			rate := "change unknown"
			if v.ChangeBytesPerHour != nil {
				rate = fmt.Sprintf("%+.2f GiB/h", *v.ChangeBytesPerHour/(1<<30))
			}
			lines = append(lines, fmt.Sprintf("%s%.1f / %.1f GiB free; %s", label, float64(v.FreeBytes)/(1<<30), float64(v.TotalBytes)/(1<<30), rate)+fmt.Sprintf(" (age %.1fs)", v.AgeSeconds))
		}
	}
	return lines
}
func ExtensionStatus(r ExtensionReport) string {
	work := "kind of work"
	name := strings.TrimPrefix(r.Work, "kind:")
	if strings.HasPrefix(r.Work, "program:") {
		work = "program"
		name = strings.TrimPrefix(r.Work, "program:")
	}
	state := "qualified"
	if !r.Qualified {
		state = "not qualified; setup and check required"
		if r.CheckState != "" {
			state = "not qualified; native check " + r.CheckState
		}
		if reason := extensionReportDiagnostic(r.Reason); reason != "" && (r.CheckState == "" || reason != "setup and check required") {
			state = "not qualified; " + reason
		}
	}
	return fmt.Sprintf("%s@%s · %s %s · %s", r.Name, r.Version, work, name, state)
}

// JobReason is the job's one current reason and its next action, as default
// status, wait and run print it. JobReasonDetail adds the evidence.
func JobReason(j *Job) string {
	return jobReason(j, false)
}

// JobReasonDetail adds the hold's evidence and the isolation note, for detail
// views (status --history and the status page).
func JobReasonDetail(j *Job) string {
	return jobReason(j, true)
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
	return line
}

func jobReason(j *Job, detail bool) string {
	blocker := observeJobReason(j)
	if blocker.finding != nil && j.DiagnosticCode == deadEndWait {
		return blocker.finding.Text()
	}
	reason := blocker.text(detail)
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
	if isolation := jobNativeIsolationStatus(j); detail && isolation != "" {
		if reason != "" {
			reason += "; "
		}
		reason += isolation
	}
	if detail && j.Finding != nil && blocker.finding == nil {
		if reason != "" {
			reason += "; "
		}
		reason += j.Finding.Text()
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

func (r jobStatusReason) text(detail bool) string {
	if r.finding != nil {
		return r.finding.Text()
	}
	if r.hold != nil {
		if detail {
			return r.hold.FullText()
		}
		if text := r.hold.Text(); text != "" {
			return text
		}
	}
	if r.next != "" {
		return r.reason + "; next: " + r.next
	}
	return r.reason
}

func JobWork(j *Job) string {
	if j.Spec.ExtensionCheck != nil {
		return "checking extension: " + j.Spec.Extension + " (" + j.Spec.ExtensionCheck.Work + ")"
	}
	if j.Spec.Extension != "" {
		return "extension: " + j.Spec.Extension
	}
	if j.Spec.Kind != "" {
		return "kind of work: " + j.Spec.Kind
	}
	if j.Spec.Program != nil {
		return "program: " + j.Spec.Program.Type
	}
	return "program"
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
	} else if stored.Delivery != nil {
		delivery := *stored.Delivery
		value.Delivery = &delivery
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
			j.Reason = q.startWaitingReason(j) + "; " + budget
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
func (q *Queue) projectStatusJob(stored *Job, call *ModelCall, placement queuePlacement, receipt bool) *Job {
	var j *Job
	if call != nil {
		j = q.projectCall(call)
		if j.State == "queued" && placement.hold == nil {
			placement.hold = q.callWait(call)
		}
	} else {
		j = q.projectJob(stored, placement, true)
	}
	if receipt && j.Resources == nil {
		j.Resources = jobResources(j)
	}
	q.projectJobDiagnostics(j, placement.hold, true, receipt)
	return j
}

func (q *Queue) projectJobDiagnostics(j *Job, wait *Hold, forStatus, jobReply bool) {
	projectCommandStarted(j)
	j.YieldPlan = q.yieldProjection(j)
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
	copy.ModelCopySeconds = map[string]float64{}
	if !compact {
		for _, model := range q.models.Models {
			if q.modelFitsMachine(model, m) {
				copy.ModelCopySeconds[model.Name] = q.loadSeconds(model.Name, m)
			}
		}
	}
	return copy
}

type EfficiencyMetrics struct {
	IdleCompatibleGPUHours    *float64 `json:"idle_compatible_gpu_hours"`
	UnjustifiedHostPins       int      `json:"unjustified_host_pins"`
	NonProductionGPUBusyShare *float64 `json:"non_production_gpu_busy_share"`
}

func (r *EfficiencyReport) efficiencyMetrics() EfficiencyMetrics {
	var m EfficiencyMetrics
	for _, p := range r.Restrictions {
		m.UnjustifiedHostPins += p.UnjustifiedHostPins
	}
	if u := r.Utilization; u != nil {
		var idle, observed float64
		for _, c := range u.Cards {
			if c.Platform == "cpu" {
				continue
			}
			for state, hours := range c.Hours {
				if state != cardUnknown {
					observed += hours
				}
			}
			idle += c.Hours[cardIdleWorkWaiting]
		}
		if observed > 0 {
			m.IdleCompatibleGPUHours = &idle
		}
		if u.nonProductionHours > 0 {
			share := u.nonProductionBusyHours / u.nonProductionHours
			m.NonProductionGPUBusyShare = &share
		}
	}
	return m
}

func (r *EfficiencyReport) EfficiencyLines(project string) []string {
	idle, pins, busy := "unknown", "unknown", "unknown"
	if r != nil {
		metrics := r.Metrics
		if metrics == nil {
			legacy := r.efficiencyMetrics()
			metrics = &legacy
		}
		if hours := metrics.IdleCompatibleGPUHours; hours != nil {
			idle = fmt.Sprintf("%.1f", *hours)
		}
		count := metrics.UnjustifiedHostPins
		if project != "" {
			count = 0
			for _, p := range r.Restrictions {
				if p.Project == project {
					count = p.UnjustifiedHostPins
					break
				}
			}
		}
		pins = fmt.Sprint(count)
		if share := metrics.NonProductionGPUBusyShare; share != nil {
			busy = fmt.Sprintf("%.1f%%", *share*100)
		}
	}
	return []string{idle + " idle GPU-hours while compatible work waited",
		pins + " jobs naming a machine without a qualifying placement reason",
		busy + " GPU busy share outside production activity"}
}
