package myce

import (
	"fmt"
	"log"
	"slices"
	"time"
)

// Budget includes up to 15s accelerator TERM grace, 120s cleanup escalation,
// and 15s for reporting and replacement launch; grace never extends StartBy.
const ProductionStartTimeout = maxGPUStopGrace + StopGrace + 15*time.Second

// Bound unavailable-route and stuck-preparation detection. Qualified capacity
// waiting is separate from this relative startup budget.
const MaxProductionStartWindow = time.Hour

func startCapacityBudget(j *Job) time.Duration {
	if j.StartCapacityBudget != nil {
		return *j.StartCapacityBudget
	}
	return j.StartWindow
}

func productionStartWindow(s Spec) time.Duration {
	if s.StartWindow != "" {
		window, _ := time.ParseDuration(s.StartWindow) // validated at submission
		return window
	}
	return ProductionStartTimeout
}

// Keep the durable original length separate from the advancing recovery cutoff.
// An absolute caller deadline always wins over a relative declaration.
func initializeStartDeadline(j *Job, since time.Time) {
	if relativeStartPaused(j) {
		return
	}
	if j.Spec.ExtensionCheck != nil && j.Spec.ExtensionCheck.Timeout != "" {
		// Reuse the startup fence without promoting qualification to production.
		// One hour bounds unavailable-route/preparation waits at the existing
		// maximum start window. Capacity waiting pauses this startup budget,
		// independently of the execution budget.
		if j.Spec.StartBy == nil {
			j.StartWindow = MaxProductionStartWindow
			deadline := since.Add(j.StartWindow)
			j.Spec.StartBy = &deadline
		} else if j.StartWindow == 0 {
			j.StartWindow = j.Spec.StartBy.Sub(j.Queued)
		}
		return
	}
	if j.Spec.Priority != "production" {
		return
	}
	if j.Spec.StartBy == nil {
		j.StartWindow = productionStartWindow(j.Spec)
		deadline := since.Add(j.StartWindow)
		j.Spec.StartBy = &deadline
	} else if j.StartWindow == 0 {
		j.StartWindow = j.Spec.StartBy.Sub(j.Queued)
	}
}

// Older records did not distinguish generated and caller-owned cutoffs. Keep
// their persisted timestamp authoritative; new submissions always store the bit,
// including false, so generated relative windows remain distinguishable.
func absoluteStartBy(j *Job) bool {
	return j.Spec.StartBy != nil && (j.StartByExplicit == nil || *j.StartByExplicit)
}

func relativeStartPaused(j *Job) bool {
	return j.State == "paused" && !absoluteStartBy(j)
}

func (q *Queue) startupPending(j *Job) bool {
	if relativeStartPaused(j) {
		return false
	}
	if j.Spec.childFanOut() && j.FanOut != nil {
		// A logical parent holds no launch slot. Its relative window belongs
		// to each physical child from assignment, including the first wave.
		if !absoluteStartBy(j) || j.FanOut.Next == len(j.Spec.FanOut.Pieces) {
			return false
		}
		// An expired tail cannot dispatch, but already materialized children
		// retain their own startup/recovery windows and accepted-start rights.
		// Settle them before failing the parent, whose failure cancels children.
		for _, id := range j.FanOut.Children {
			if child := q.s.Jobs[id]; child != nil && !terminal(child.State) {
				return false
			}
		}
	}
	if q.startCapacityPaused(j) {
		return false // Capacity is not failed startup; absolute cutoffs still bind.
	}
	return j.Spec.StartBy != nil && !terminal(j.State) && !cancelled(j) && (j.State == "queued" || j.StartedAt == nil)
}

func (q *Queue) startCapacityPaused(j *Job) bool {
	return j.Spec.StartBy != nil && !absoluteStartBy(j) && !terminal(j.State) && !cancelled(j) &&
		(q.launchCapacityPending(j) || j.State == "queued" && j.StartCapacityWaiting || q.offLimitsReleaseWait(j, q.clock.Now()))
}

// offLimitsRoute reports whether an operator has taken j's current route off
// limits: its host is disabled or drained, or its allocated card is disabled.
func (q *Queue) offLimitsRoute(j *Job) bool {
	m := allocationMachine(q.s.Machines[j.Machine], j.AllocatedDevices)
	return m != nil && (q.maintenanceBlocked(hostID(m)) || !j.Spec.Needs.cpuOnly() && q.deviceAdmissionBlocked(m))
}

// offLimitsReleaseWait reports whether a withdrawn, never-started production
// offer is waiting for its release on a route an operator took off limits.
// Like a queued wait on that route, this is capacity waiting, not failed
// startup. MaxProductionStartWindow from the stop request bounds a release
// that never arrives; after it, the relative window binds again and the
// start-deadline path fails the job and retains the release.
func (q *Queue) offLimitsReleaseWait(j *Job, now time.Time) bool {
	if j.State != "stopping" || j.StartedAt != nil || j.Spec.Priority != "production" || j.Spec.StartBy == nil || absoluteStartBy(j) || cancelled(j) {
		return false
	}
	return withinReleaseWaitBound(j, now) && q.offLimitsRoute(j)
}

// withinReleaseWaitBound reports whether now is less than
// MaxProductionStartWindow after the current attempt's stop request.
func withinReleaseWaitBound(j *Job, now time.Time) bool {
	c := currentAttemptCopy(j)
	return c != nil && c.StopRequestedAt != nil && now.Before(c.StopRequestedAt.Add(MaxProductionStartWindow))
}

// withdrawnOfferGivenUp reports whether a withdrawn, never-started production
// offer has reached give_up_at. Like a queued job, it has not started, so
// give_up_at binds it whether or not its relative window is paused.
func withdrawnOfferGivenUp(j *Job, now time.Time) bool {
	return j.State == "stopping" && j.StartedAt == nil && j.Spec.Priority == "production" && !cancelled(j) && expired(j.Spec.GiveUpAt, now)
}

func (q *Queue) startWaitingReason(j *Job, scans ...*placementScan) string {
	if h := q.diskWait(j, "", scans...); h != nil {
		return h.Detail
	}
	machines := q.planningMachines(scans...)
	for _, m := range machines {
		if !q.projectAllows(j.Spec.Project, m.ID) || !j.Spec.allowsMachine(m.ID) || !jobBackendAllows(j, m.GPU) {
			continue
		}
		if j.Machine != "" && j.Machine != m.ID {
			continue
		}
		// A matching platform alone does not qualify an extension or satisfy
		// its OS/architecture target. Explain only routes dispatch can use.
		if !jobTargetMatches(j, m) || len(extensionJobs(j, m, true)) == 0 {
			continue
		}
		host := hostID(m)
		if h := q.startupReleaseHold(host); h.Kind != "" {
			return h.Detail
		}
		if q.maintenanceBlocked(host) {
			if q.s.HostMaintenance[host].Mode == "drained" {
				return "waiting for drained host " + host + " to return"
			}
			return "host " + host + " in planned maintenance"
		}
		if j.State == "queued" {
			continue
		}
		if m.Gone || q.unreported[m.ID] {
			return "waiting for worker " + m.ID + " to report"
		}
		return "waiting for command start on " + m.ID + " (preparing environment or command)"
	}
	return q.waitReason(j)
}

// Expire before planning any new reclaim or assignment. Release custody is independent.
func (q *Queue) maintainStartDeadlines() {
	now := q.clock.Now()
	for _, j := range q.liveJobs() {
		if j.Spec.Priority == "production" && !terminal(j.State) && !relativeStartPaused(j) && (j.Spec.StartBy != nil || dependencyReady(j)) {
			if j.Spec.StartBy == nil || j.StartWindow == 0 {
				q.touchJob(j.ID)
				initializeStartDeadline(j, j.Queued)
			}
		}
	}
	// Resolve the backlog in one immutable planning pass. Deadline transitions
	// below can change jobs, so discard this evidence cache before applying them.
	type capacityStatus struct{ waiting, ready, rearm bool }
	capacity := func() map[*Job]capacityStatus {
		previous := q.memoryPlanning
		q.memoryPlanning = newMemoryPlanningCache()
		defer func() { q.memoryPlanning = previous }()
		scan := q.placementScan()
		status := map[*Job]capacityStatus{}
		for _, j := range q.liveJobs() {
			if j.State == "queued" && j.Spec.StartBy != nil && !absoluteStartBy(j) {
				waiting, ready := q.queuedCapacityStatus(j, scan)
				// Fence planning sizes the backlog. Keep it off ordinary check-ins;
				// only an expired production budget needs this final expiry guard.
				rearm := false
				if ready && j.Spec.Priority == "production" && !j.Spec.childFanOut() && expired(j.Spec.StartBy, now) {
					if q.hostBackfillWaitingReason(j, scan) != "" {
						waiting, ready = true, false
						rearm = true
					}
				}
				status[j] = capacityStatus{waiting, ready, rearm}
			}
		}
		return status
	}()
	for _, j := range q.liveJobs() {
		if status, ok := capacity[j]; ok {
			if j.StartCapacityWaiting != status.waiting || j.StartCapacityWaiting && status.ready || status.rearm {
				q.touchJob(j.ID)
			}
			if (j.StartCapacityWaiting && status.ready || status.rearm) && j.Spec.StartBy != nil {
				// Capacity recovered before dispatch. Restore startup time without
				// hiding a later unavailable/disabled-route diagnosis. Re-arm a
				// fenced expiry too, bounding fence checks to once per budget.
				deadline := now.Add(startCapacityBudget(j))
				j.Spec.StartBy = &deadline
			}
			j.StartCapacityWaiting = status.waiting
		} else if j.State == "stopping" && j.StartedAt == nil {
			waiting := q.offLimitsReleaseWait(j, now)
			if j.StartCapacityWaiting != waiting {
				q.touchJob(j.ID)
				if j.StartCapacityWaiting && !q.offLimitsRoute(j) && j.Spec.StartBy != nil && withinReleaseWaitBound(j, now) {
					// The route came back before the release arrived and within
					// the pause bound. Give the release the relative budget
					// again, as a queued wait gets. Past the bound, the expired
					// window stands and the job fails below.
					deadline := now.Add(startCapacityBudget(j))
					j.Spec.StartBy = &deadline
				}
				j.StartCapacityWaiting = waiting
			}
		}
		giveUp := withdrawnOfferGivenUp(j, now)
		pending := q.startupPending(j) || giveUp
		executionExpired := false
		if check := j.Spec.ExtensionCheck; check != nil && check.Timeout != "" && j.StartedAt != nil && !terminal(j.State) && !cancelled(j) {
			timeout, _ := time.ParseDuration(check.Timeout) // validated at submission
			executionExpired = !now.Before(j.StartedAt.Add(timeout))
		}
		if !pending && !executionExpired {
			continue
		}
		if pending && !executionExpired && j.State == "running" && absoluteStartBy(j) && recordedStartRefusal(j) != "" {
			continue // The refusal report requeues it and restores the caller's remainder.
		}
		if !expired(j.Spec.StartBy, now) && !executionExpired && !giveUp {
			continue
		}
		q.touchJob(j.ID)
		reason := q.startWaitingReason(j)
		if j.State == "queued" && expired(j.Spec.GiveUpAt, now) && j.Spec.GiveUpAt.Before(*j.Spec.StartBy) {
			j.State = "failed"
			j.Reason = "give-up time reached"
			j.FinishedAt = &now
			continue
		}
		if j.State == "running" || j.State == "stopping" {
			if c := currentAttemptCopy(j); c != nil && c.StopRequestedAt == nil {
				c.StopRequestedAt = &now
			}
			j.StopAt = &now
			j.LastStopOutcome = "release pending"
			q.retainRelease(j)
			key := releaseKey(HostRelease{Job: j.ID, Machine: j.Machine, Session: j.Session, Attempt: j.Attempt})
			if r, ok := q.s.HostReleases[key]; ok {
				r.CleanupFailed = true
				q.s.HostReleases[key] = r
			}
		}
		outcome := attemptOutcome(j, Result{Interrupted: true})
		j.State = "failed"
		j.StartCapacityWaiting = false
		j.Reason = "production start deadline exceeded: " + reason
		if giveUp {
			j.Reason = "give-up time reached: " + reason
		}
		if j.Spec.ExtensionCheck != nil {
			j.Reason = "never started: " + reason
			if executionExpired {
				j.Reason = "check execution timeout exceeded"
			}
		}
		j.FinishedAt = &now
		for i := range j.Copies {
			j.Copies[i].Recoverable = false
		}
		outcome.lossAlert = !executionExpired && expired(j.Spec.StartBy, now)
		// Public receipts deliberately redact internal placement detail. Keep
		// one queue-local diagnostic even when no attempt was ever assigned.
		event := "production_start_failed"
		if j.Spec.ExtensionCheck != nil {
			event = "extension_check_timeout"
		}
		log.Printf("event=%s job=%s attempt=%d reason=%q", event, j.ID, j.Attempt, j.Reason)
		q.recordAttemptOutcome(j, outcome)
	}
}

// Keep a failed startup's resources fenced until its exact execution is released.
// The zero Hold means no fence.
func (q *Queue) startupReleaseHold(host string) Hold {
	h, operator := Hold{}, false
	for _, r := range q.s.HostReleases {
		j := q.s.Jobs[r.Job]
		if r.Host == host && j != nil && terminal(j.State) && j.Spec.StartBy != nil {
			m := q.s.Machines[r.Machine]
			operator = operator || m == nil || m.Gone
			h = scopedHold("startup_release", host, fmt.Sprintf("host %s: production startup release pending", host), operator)
		}
	}
	return h
}

func pausedStartBudget(j *Job) string {
	return fmt.Sprintf("%.0fs left to start (paused for capacity)", startCapacityBudget(j).Seconds())
}

// startStatusBudget uses only lifecycle facts. Compact status can show the
// clock without diagnosing placement for every waiting job.
func (q *Queue) startStatusBudget(j *Job) string {
	if q.startCapacityPaused(j) {
		return pausedStartBudget(j)
	}
	if q.startupPending(j) {
		return fmt.Sprintf("%.0fs left to start", max(0, j.Spec.StartBy.Sub(q.clock.Now()).Seconds()))
	}
	return ""
}

// startEligibleHosts lists the physical hosts whose policy and capacity could
// start j, independent of maintenance mode and temporary availability.
func (q *Queue) startEligibleHosts(j *Job) []string {
	cache := q.memoryPlanning
	if cache == nil || q.s.Jobs[j.ID] != j {
		return q.findStartEligibleHosts(j)
	}
	if hosts, ok := cache.startHosts[j]; ok {
		return hosts
	}
	hosts := q.findStartEligibleHosts(j)
	if cache.startHosts == nil {
		cache.startHosts = map[*Job][]string{}
	}
	cache.startHosts[j] = hosts
	return hosts
}

func (q *Queue) findStartEligibleHosts(j *Job) []string {
	var hosts []string
	for _, m := range q.startEligibilityTargets() {
		if !q.projectAllows(j.Spec.Project, m.ID) || !j.Spec.allowsMachine(m.ID) || !jobBackendAllows(j, m.GPU) {
			continue
		}
		memory := m.TotalMemoryGB
		if memory == 0 {
			memory = j.Spec.Needs.MemoryGB
		}
		if !q.fitsWithoutHostMemory(j, m, memory) {
			continue
		}
		if host := hostID(m); !slices.Contains(hosts, host) {
			hosts = append(hosts, host)
		}
	}
	return hosts
}

func (q *Queue) startEligibilityTargets() []*Machine {
	cache := q.memoryPlanning
	if cache != nil && cache.startTargets != nil {
		return cache.startTargets
	}
	targets := q.plannerMachines()
	for i, m := range targets {
		capacity := *m
		capacity.Gone, capacity.Leaving, capacity.CheckpointUnavailable = false, false, false
		capacity.MemoryError = ""
		targets[i] = &capacity
	}
	if cache != nil {
		cache.startTargets = targets
	}
	return targets
}

// startPlacementRejection names the failed start-fence predicate, or "". The
// names are fixed labels, safe to log without host, path or volume detail.
func (q *Queue) startPlacementRejection(j *Job) string {
	m := q.s.Machines[j.Machine]
	if j.StartedAt == nil && q.sharedFileHold(j) {
		return "checkpoint_store_unavailable"
	}
	if j.StartedAt == nil && measuredDarwinMemory(m) && !q.poolCustodyAllows(j, m) {
		return "memory_pool_custody"
	}
	if j.StartedAt == nil && !j.Spec.Needs.cpuOnly() && q.deviceAdmissionBlocked(allocationMachine(m, j.AllocatedDevices)) {
		return "device_disabled"
	}
	if q.startDiskFloorReason(j, m) != "" {
		return "disk_floor"
	}
	return q.startPlacementPolicyRejection(j)
}

// A worker reporting Started has already executed; retain the policy fences
// without treating its existing files as a new disk allocation.
func (q *Queue) startPlacementPolicyAllowed(j *Job) bool {
	return q.startPlacementPolicyRejection(j) == ""
}

func (q *Queue) startPlacementPolicyRejection(j *Job) string {
	owner := q.s.Machines[j.Machine]
	m := allocationMachine(owner, j.AllocatedDevices)
	if m == nil {
		return "machine_unavailable"
	}
	if q.preparationStopping(m) {
		return "preparation_stopping"
	}
	switch {
	case j.StartedAt == nil && j.ScarceHostYield != nil && !q.yieldPlacementAllows(j, m):
		return "scarce_host_yield"
	case j.StartedAt == nil && q.sharedHostAdmissionRefusal(j, m) != "":
		return "shared_host_profile"
	case !jobTargetMatches(j, m):
		return "execution_target"
	case !cpuFits(j, m):
		return "cpu_fit"
	}
	if j.StartedAt == nil && j.Spec.Needs.Model == "" {
		root := storageRootBlock(j, m)
		if root.Reason == mountProbePending {
			return startStorageProbePending
		}
		if root.Root != "" {
			return string(predicateStorageRoot)
		}
	}
	if !q.placementPolicyAllowed(j, m, false) {
		return "placement_policy"
	}
	return ""
}

const startStorageProbePending = "storage_root_probe_pending"
