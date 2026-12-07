package myce

import (
	"bytes"
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// StatusJobsPage describes the rows a paged status read returned.
type StatusJobsPage struct {
	Mode       string `json:"mode"`
	Total      int    `json:"total"`
	Returned   int    `json:"returned"`
	NextBefore string `json:"next_before,omitempty"`
}

type statusOptions struct {
	jobs, project, before string
	since, idleSince      time.Time
	limit                 int
	full, compactEvidence bool
	idleIntervals         bool
	sections              []string
}

func parseStatusOptions(v url.Values) (statusOptions, error) {
	invalid := func(err error) (statusOptions, error) { return statusOptions{}, reject("status_query_invalid", err) }
	o := statusOptions{jobs: cmp.Or(v.Get("jobs"), "active"), project: v.Get("project"), before: v.Get("before")}
	if o.jobs != "recent" && o.jobs != "active" && o.jobs != "all" {
		return invalid(nil)
	}
	for _, section := range strings.Split(v.Get("sections"), ",") {
		switch section {
		case "":
		case "alerts":
			o.sections = append(o.sections, "health")
		case "jobs", "machines", "storage", "work", "health", "usage", "diagnostics", "idle":
			o.sections = append(o.sections, section)
		default:
			return invalid(nil)
		}
	}
	var err error
	if s := v.Get("idle_since"); s != "" {
		if o.idleSince, err = time.Parse(time.RFC3339Nano, s); err != nil || !o.idleSince.Equal(time.Unix(0, o.idleSince.UnixNano())) {
			return invalid(err)
		}
	}
	if s := v.Get("idle_intervals"); s != "" {
		if s != "true" {
			return invalid(nil)
		}
		o.idleIntervals = true
	}
	if (!o.idleSince.IsZero() || o.idleIntervals) && !contains(o.sections, "idle") {
		return invalid(nil)
	}
	if s := v.Get("limit"); s != "" {
		if o.limit, err = strconv.Atoi(s); err != nil || o.limit < 1 {
			return invalid(err)
		}
	}
	if s := v.Get("since"); s != "" {
		if o.since, err = time.Parse(time.RFC3339Nano, s); err != nil {
			return invalid(err)
		}
	}
	if s := v.Get("detail"); s != "" {
		if s != "full" {
			return invalid(nil)
		}
		o.full = true
		if v.Get("jobs") == "" {
			o.jobs = "all"
		}
	}
	if s := v.Get("compact_evidence"); s != "" {
		if s != "true" || o.full || len(o.sections) == 0 {
			return invalid(nil)
		}
		o.compactEvidence = true
	}
	return o, nil
}

// statusShape is the document a status query asks for.
type statusShape int

const (
	shapeDocument statusShape = iota // sections, pages, history or detail=full
	shapeSummary                     // the default: current work, no sections
	shapeMachines                    // the machines section of current work
	shapeIdle                        // the idle section alone
)

func (o *statusOptions) shape() statusShape {
	switch {
	case o == nil || o.full:
		return shapeDocument
	case slices.Equal(o.sections, []string{"idle"}):
		return shapeIdle
	case o.jobs != "active" || o.before != "":
		return shapeDocument
	case len(o.sections) == 0 && o.limit == 0:
		return shapeSummary
	case slices.Equal(o.sections, []string{"machines"}):
		return shapeMachines
	}
	return shapeDocument
}

// sectionTrims drop what a section read did not ask for.
var sectionTrims = map[string]func(*Snapshot){
	"storage":     func(s *Snapshot) { s.StorageObservations, s.FileStore = nil, nil },
	"work":        func(s *Snapshot) { s.WorkCurves = nil },
	"health":      func(s *Snapshot) { s.HealthAlerts = nil },
	"usage":       func(s *Snapshot) { s.Usage = UsageReport{} },
	"diagnostics": func(s *Snapshot) { s.RequestLatencies, s.EvidenceRetention = nil, nil },
	"machines": func(s *Snapshot) {
		for i, m := range s.Machines {
			c := compactMachine(m)
			s.Machines[i] = &c
		}
	},
}

// statusSelection is the rows one read returns. Filters select rows; they
// never change the fleet context the rows are projected against.
type statusSelection struct {
	ids      map[string]bool // nil selects every job
	page     *StatusJobsPage
	summary  bool // compact rows: the default summary and the machines section
	machines bool // the machines section keeps full machine rows
	private  bool
}

func (s statusSelection) mode() rowMode {
	switch {
	case s.private:
		return rowPrivate
	case s.summary:
		return rowSummary
	}
	return rowDetail
}

func (o *statusOptions) selectJobs(jobs map[string]*Job) (statusSelection, error) {
	if o == nil {
		return statusSelection{}, nil
	}
	sel := statusSelection{ids: map[string]bool{}, page: &StatusJobsPage{Mode: o.jobs}, summary: o.shape() == shapeSummary || o.shape() == shapeMachines, machines: o.shape() == shapeMachines}
	var history []*Job
	for _, j := range jobs {
		if o.project != "" && j.Spec.Project != o.project || !o.since.IsZero() && j.Queued.Before(o.since) || o.jobs == "active" && !mutableJob(j) {
			continue
		}
		sel.page.Total++
		if o.jobs == "recent" && mutableJob(j) {
			sel.ids[j.ID] = true
		} else {
			history = append(history, j)
		}
	}
	sort.Slice(history, func(a, b int) bool {
		if !history[a].Queued.Equal(history[b].Queued) {
			return history[a].Queued.After(history[b].Queued)
		}
		return history[a].ID > history[b].ID
	})
	start := 0
	if o.before != "" {
		i := slices.IndexFunc(history, func(j *Job) bool { return j.ID == o.before })
		if i < 0 {
			return sel, reject("status_query_invalid", nil)
		}
		start = i + 1
	}
	end := len(history)
	if !o.full && o.jobs != "active" {
		end = start + min(end-start, max(1, o.limit))
	}
	for _, j := range history[start:end] {
		sel.ids[j.ID] = true
	}
	if end < len(history) && end > start {
		sel.page.NextBefore = history[end-1].ID
	}
	sel.page.Returned = len(sel.ids)
	return sel, nil
}

func (s statusSelection) has(id string) bool { return s.ids == nil || s.ids[id] }

// JSON does not carry a machine's private scalar ledgers. A capture keeps them
// by value beside the public inputs and restores them into detached machines.
type observationMachineLedger struct {
	memoryShadow              *MemoryShadowReport
	ramOwners                 ramOwnersSample
	healthDelivery            *hostHealthDelivery
	toolInventory             *toolInventory
	cpuLedger                 bool
	cpuCapacityBeforeControl  int
	deviceReservationDebtGB   float64
	hostReservationDebtGB     float64
	hostMemoryIdleBurstGB     float64
	hostMemoryAllowanceActive bool
	hostRAMGateSeen           map[attemptKey]bool
}

func (q *Queue) machineLedger(m *Machine) observationMachineLedger {
	return observationMachineLedger{healthDelivery: q.freezeHostHealthDelivery(m), toolInventory: m.toolInventory, cpuLedger: m.cpuLedger,
		cpuCapacityBeforeControl: m.cpuCapacityBeforeControl, memoryShadow: m.MemoryShadow, ramOwners: m.ramOwners,
		deviceReservationDebtGB: m.deviceReservationDebtGB, hostReservationDebtGB: m.hostReservationDebtGB, hostMemoryIdleBurstGB: m.hostMemoryIdleBurstGB,
		hostMemoryAllowanceActive: m.hostMemoryAllowanceActive, hostRAMGateSeen: m.hostRAMGateSeen}
}

func (l observationMachineLedger) restore(m *Machine) {
	m.toolInventory, m.cpuLedger, m.cpuCapacityBeforeControl = l.toolInventory, l.cpuLedger, l.cpuCapacityBeforeControl
	m.MemoryShadow, m.ramOwners = l.memoryShadow, l.ramOwners
	m.deviceReservationDebtGB, m.hostReservationDebtGB = l.deviceReservationDebtGB, l.hostReservationDebtGB
	m.hostMemoryIdleBurstGB, m.hostMemoryAllowanceActive, m.hostRAMGateSeen = l.hostMemoryIdleBurstGB, l.hostMemoryAllowanceActive, l.hostRAMGateSeen
	if m.HostHealth != nil {
		m.HostHealth.delivery = l.healthDelivery
	}
}

type observationState struct {
	State        state
	Environments EnvironmentCatalog
	Unreported   map[string]bool
}

// frozenClock is a clock stopped at one instant: a detached view's or a
// solve's projection time.
type frozenClock time.Time

func (c frozenClock) Now() time.Time { return time.Time(c) }

// statusSummaryInputs are the published counts a summary reports.
type statusSummaryInputs struct {
	retained int
	delivery HealthAlertDelivery
	notify   []StatusNotify
}

// statusSource is one read's private committed source: the pinned
// publication, or a copy of the live queue before the first publication and
// in simulation. id selects a receipt; summary loads current work only.
func (q *Queue) statusSource(ctx context.Context, id string, summary, machines bool) (*Queue, statusSummaryInputs, error) {
	index := q.readIndex(ctx)
	if q.simulation || index == nil || index.capture == nil || index.capture.generation == nil || q.unpublishedRecords() {
		return q.liveSource(ctx, id, liveCopy{history: !summary, collections: !summary || machines})
	}
	readAt := q.clock.Now()
	q.capturedRead(id)
	inputs := statusSummaryInputs{index.capture.retained, index.capture.delivery, index.capture.notify}
	var v *Queue
	var err error
	if summary {
		v, err = index.capture.statusQueue(ctx, readAt, machines)
	} else {
		v, err = index.capture.readQueue(ctx, id, readAt)
	}
	if err != nil {
		return nil, inputs, err
	}
	v.observationLive = map[string]*Job{}
	for key, j := range v.s.Jobs {
		if mutableJob(j) {
			v.observationLive[key] = j
		}
	}
	return v, inputs, nil
}

// liveSource copies the live queue under q.mu into rows this read owns.
// Retained rows are copied as their payload-free status inputs, and resume
// and cancellation facts that need the originals are taken here. A summary
// copies current work only.
type liveCopy struct{ history, collections bool }

func (q *Queue) liveSource(ctx context.Context, id string, scope liveCopy) (*Queue, statusSummaryInputs, error) {
	if err := admitObservationProjection(ctx); err != nil {
		return nil, statusSummaryInputs{}, err
	}
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		return nil, statusSummaryInputs{}, err
	}
	v := &Queue{clock: q.detachedClock(q.clock.Now()), nasAvailable: q.nasAvailable, evidenceRetention: q.evidenceRetention, simulation: q.simulation,
		lossTimeouts: q.lossTimeouts, productionInfrastructureRetries: q.productionInfrastructureRetries, networkQuiet: q.networkQuiet, root: q.root,
		files: q.files, memoryEvidence: q.memoryEvidence, hostMemoryLedgers: q.hostMemoryLedgers, detachedRead: true, statusResume: map[string]bool{},
		statusOwned: true}
	q.freezeContactView(v)
	v.hostMemorySamples = make(map[string]map[attemptKey]hostMemorySample, len(q.hostMemorySamples))
	for machine, samples := range q.hostMemorySamples {
		v.hostMemorySamples[machine] = maps.Clone(samples)
	}
	inputs := statusSummaryInputs{len(q.s.Jobs), *q.healthAlertDelivery(), q.notifyFailures()}
	s := q.s
	s.Jobs, s.Submissions = make(map[string]*Job, len(q.s.Jobs)), map[string]*submissionRecord{}
	if !scope.collections {
		s.Health.Events, s.WorkObservations, s.StorageObservations, s.ExternalMemory = nil, nil, nil, nil
	}
	var custody *Queue
	if scope.history && slices.ContainsFunc(slices.Collect(maps.Values(q.s.Jobs)), func(j *Job) bool { return j.CancelledAt != nil || j.FanOut != nil }) {
		custody = &Queue{s: state{Jobs: map[string]*Job{}, Submissions: map[string]*submissionRecord{}, HostReleases: maps.Clone(q.s.HostReleases)}}
		for key, j := range q.s.Jobs {
			custody.s.Jobs[key] = cancellationInputs(j).job()
		}
		for key, r := range q.s.Submissions {
			if r.Job != nil && q.s.Jobs[r.JobID] == nil {
				custody.s.Submissions[key] = &submissionRecord{Kind: r.Kind, JobID: r.JobID, Job: cancellationInputs(r.Job).job()}
			}
		}
	}
	for key, j := range q.s.Jobs {
		if (!scope.history || id != "") && key != id && !mutableJob(j) {
			continue
		}
		row := statusJobInputs(j)
		if mutableJob(j) {
			row = *j
		}
		row.LedgerEntries = nil
		s.Jobs[key] = &row
		if j.State == "failed" && q.checkJobResume(j, j.PauseRevision) == nil {
			v.statusResume[key] = true
		}
	}
	for key, r := range q.s.Submissions {
		if r.Job != nil && q.s.Jobs[r.JobID] == nil && mutableJob(r.Job) {
			s.Submissions[key] = r
		}
	}
	maps.Copy(s.Submissions, q.qualificationReportInputs())
	ledgers := make(map[string]observationMachineLedger, len(s.Machines))
	for key, m := range s.Machines {
		ledgers[key] = q.machineLedger(m)
	}
	captured := observationState{State: s, Environments: q.environments, Unreported: q.unreported}
	var detached observationState
	if err = chargeProjectionValue(ctx, captured); err == nil {
		detached = copyObservation(captured)
	}
	unlock()
	q.capturedRead(id)
	if err != nil {
		return nil, inputs, err
	}
	for key, m := range detached.State.Machines {
		ledgers[key].restore(m)
	}
	v.s, v.environments, v.unreported = detached.State, detached.Environments, detached.Unreported
	v.statusCustody = v
	if custody != nil {
		v.statusCustody = custody.cancellationObservation()
	}
	v.observationLive = map[string]*Job{}
	for key, j := range v.s.Jobs {
		if mutableJob(j) {
			v.observationLive[key] = j
		}
	}
	return v, inputs, ctx.Err()
}

// custody is the cancellation view rows are projected against. The live
// queue's is never kept: its jobs change after this read.
func (v *Queue) custody() *Queue {
	if !v.detachedRead {
		return v.cancellationObservation()
	}
	if v.statusCustody == nil {
		v.statusCustody = v.cancellationObservation()
	}
	return v.statusCustody
}

func (q *Queue) statusSnapshotOptions(o *statusOptions, contexts ...context.Context) (Snapshot, error) {
	s, _, err := q.statusRead(o, contexts...)
	return s, err
}

// statusRead projects one status document from one publication and, when a
// returned row waits, the plan of that generation.
func (q *Queue) statusRead(o *statusOptions, contexts ...context.Context) (Snapshot, planRead, error) {
	ctx, finish, err := q.requestBudgets.projectionContext(q.pinStatusRead(requestContext(contexts)))
	if err != nil {
		return Snapshot{}, planRead{}, err
	}
	defer finish()
	shape := o.shape()
	if shape == shapeIdle {
		now := q.clock.Now()
		idle, err := q.readIdleStatus(ctx, o, now)
		return Snapshot{Now: now, Idle: idle, QueueCapabilities: servedCapabilities}, planRead{}, err
	}
	summary := shape == shapeSummary || shape == shapeMachines
	if o != nil && !summary {
		owned := *o
		limit, err := q.requestBudgets.pageLimit(ctx, reflect.TypeFor[Job](), owned.limit)
		if err != nil {
			return Snapshot{}, planRead{}, err
		}
		owned.limit = min(cmp.Or(owned.limit, limit), limit)
		o = &owned
	}
	ctx = q.pinStatusContact(ctx)
	v, inputs, err := q.statusSource(ctx, "", summary, shape == shapeMachines)
	if err != nil {
		return Snapshot{}, planRead{}, err
	}
	sel, err := o.selectJobs(v.s.Jobs)
	if err != nil {
		return Snapshot{}, planRead{}, err
	}
	read := q.planFor(ctx, v, sel)
	var budgets []*requestBudgets
	if !summary {
		budgets = append(budgets, &q.requestBudgets)
	}
	out, err := v.statusDocument(ctx, sel, read, false, budgets...)
	if err != nil {
		return Snapshot{}, planRead{}, err
	}
	out.RejectedRequests = q.rejectedRequests.snapshot()
	if summary {
		out.Machines = slices.DeleteFunc(out.Machines, func(m *Machine) bool { return m.Replacement != nil })
		if shape == shapeSummary {
			out.Summary = v.statusSummary(o, inputs, q.operatorFindings())
		}
		delivery := inputs.delivery
		out.HealthAlertDelivery = &delivery
	} else {
		out.RequestLatencies = q.requestLatencies.snapshot()
		asked := func(section string) bool { return o == nil || o.full || slices.Contains(o.sections, section) }
		if asked("usage") {
			out.Usage, err = v.readUsage(q.usageReader, out.Now.Add(-7*24*time.Hour), ctx)
		}
		if err == nil && o != nil && contains(o.sections, "idle") {
			out.Idle, err = q.readIdleStatus(ctx, o, out.Now)
		}
		if err == nil && asked("storage") {
			q.readStorageStatus(ctx, &out, v.captureFileStoreStatus())
		}
		if o != nil && !o.full {
			for section, trim := range sectionTrims {
				if !asked(section) {
					trim(&out)
				}
			}
			if !asked("jobs") && o.jobs == "active" {
				for i, j := range out.Jobs {
					c := compactStatusJob(j)
					c.Timing = nil
					out.Jobs[i] = &c
				}
			}
			if o.compactEvidence {
				dropRetainedEvidence(&out)
			}
			out.Machines = slices.DeleteFunc(out.Machines, func(m *Machine) bool { return m.Replacement != nil })
		}
	}
	out.Freshness = q.statusFreshness(readCommitted(v.clock), read, false)
	if err == nil {
		err = ctx.Err()
	}
	return out, read, err
}

// statusDocument projects the fleet fields and the selected rows. stream
// leaves the rows to the caller, which encodes them one at a time.
func (v *Queue) statusDocument(ctx context.Context, sel statusSelection, read planRead, stream bool, budgets ...*requestBudgets) (Snapshot, error) {
	defer v.memoizeExtensionQualifications(nil)()
	out := Snapshot{Now: v.clock.Now(), EvidenceRetention: v.evidenceRetention, HealthAlerts: slices.Clone(v.s.Health.Events), FleetUpgrade: v.fleetUpgradeStatus(),
		QueueRelease: CurrentRelease(), QueueCapabilities: servedCapabilities, Jobs: []*Job{}, Machines: []*Machine{}, JobsPage: sel.page,
		HealthAlertDelivery: v.healthAlertDelivery(), ComponentExclusions: v.componentExclusions(), Reservations: v.reservations(), PriorityPolicy: v.priorityPolicyRecord()}
	out.RestartGrace = v.restartGraceStatus(out.Now)
	var warnings []string
	if v.networkQuiet {
		warnings = append(warnings, "most workers quiet: waiting for the network to return")
	}
	if out.RestartGrace.Active && slices.ContainsFunc(slices.Collect(maps.Keys(v.unreported)), func(id string) bool {
		m := v.s.Machines[id]
		return m != nil && !v.maintenanceBlocked(hostID(m))
	}) {
		warnings = append(warnings, "queue restarted: waiting for workers to report")
	}
	if !v.checkpointsAvailable() {
		warnings = append(warnings, "NAS checkpoint root is unreachable; checkpoint-dependent jobs will not start")
	}
	for _, id := range slices.Sorted(maps.Keys(v.s.Machines)) {
		if m := v.s.Machines[id]; m.Replacement == nil && !m.Gone && m.CheckpointUnavailable {
			warnings = append(warnings, "NAS checkpoint root is unreachable on worker "+m.ID)
		}
	}
	out.Warning = strings.Join(warnings, "; ")
	hosts := map[string]bool{}
	for _, m := range v.s.Machines {
		hosts[hostID(m)] = true
	}
	for _, r := range v.s.HostReleases {
		hosts[r.Host] = true
	}
	for host := range v.s.HostMaintenance {
		hosts[host] = true
	}
	out.HostStates = make(map[string]string, len(hosts))
	for host := range hosts {
		out.HostStates[host] = v.hostMaintenanceStatus(host).State
		out.DeviceMaintenance = append(out.DeviceMaintenance, v.deviceMaintenanceStatus(host)...)
	}
	slices.SortFunc(out.DeviceMaintenance, func(a, b DeviceMaintenance) int {
		return strings.Compare(a.Host+"/"+deviceMaintenanceKey(a.Platform, a.Identity), b.Host+"/"+deviceMaintenanceKey(b.Platform, b.Identity))
	})
	for _, key := range slices.Sorted(maps.Keys(v.s.StorageObservations)) {
		out.StorageObservations = append(out.StorageObservations, v.s.StorageObservations[key])
	}
	for _, key := range slices.Sorted(maps.Keys(v.s.WorkObservations)) {
		out.WorkCurves = append(out.WorkCurves, v.s.WorkObservations[key])
	}
	if sel.summary {
		out.FleetUpgrade = copyObservationValue(reflect.ValueOf(out.FleetUpgrade)).Interface().(*FleetUpgradeStatus)
	}
	for _, m := range v.s.Machines {
		source := m
		if sel.summary && !sel.machines {
			c := compactMachine(m)
			source = &c
		}
		copy := v.statusMachine(source, m)
		out.Machines = append(out.Machines, &copy)
	}
	sort.Slice(out.Machines, func(i, k int) bool { return out.Machines[i].ID < out.Machines[k].ID })
	if stream {
		return out, nil
	}
	for _, j := range v.s.Jobs {
		if !sel.has(j.ID) {
			continue
		}
		row, err := v.statusRow(ctx, j, read, sel.mode())
		if err != nil {
			return out, err
		}
		out.Jobs = append(out.Jobs, row)
	}
	sampleStatusProjection(out.Jobs, budgets)
	sort.SliceStable(out.Jobs, func(i, k int) bool { return statusBefore(out.Jobs[i], out.Jobs[k]) })
	return out, nil
}

// rowMode is how much of a job a row shows.
type rowMode int

const (
	rowDetail  rowMode = iota // a status page or history row
	rowSummary                // the default summary
	rowReceipt                // one job's status
	rowPrivate                // the in-process writer snapshot, unredacted
)

// statusRow projects one job: a private copy, its reason from the plan (or
// its lifecycle hold), then the public redaction.
func (v *Queue) statusRow(ctx context.Context, stored *Job, read planRead, mode rowMode) (*Job, error) {
	j := *stored // A live copy's rows are already this read's own.
	switch {
	case mode == rowPrivate:
		j = cloneJob(stored)
	case !v.statusOwned:
		input := statusJobInputs(stored)
		if mutableJob(stored) || mode == rowReceipt {
			// Payloads the redaction drops are never copied; their markers
			// are taken from the stored job first.
			input = *stored
			if input.SpecProjection == nil && input.RequirementReasons == nil {
				input.RequirementReasons = requirementReasonStatus(stored)
			}
			input.LedgerEntries, input.Extensions, input.EnvironmentRecipes, input.SidecarEnvironmentRecipes = nil, nil, nil, nil
		}
		if err := chargeProjectionValue(ctx, &input); err != nil {
			return nil, err
		}
		j = cloneJob(&input)
	}
	projectCommandStarted(&j)
	if stored.CancelledAt != nil || stored.FanOut != nil {
		v.custody().projectCancellation(&j, stored)
	}
	j.statusStartup = v.statusStartup(stored)
	switch {
	case j.State == "queued":
		hold := read.hold(stored)
		j.Reason, j.DiagnosticCode, j.QueueOrder = holdReason(hold), cmp.Or(hold.code, j.DiagnosticCode), read.order(stored.ID)
		if mode != rowPrivate {
			j.Hold = hold
		} else if j.RequeuedByOperator {
			j.Reason = "requeued: disabled by operator; " + j.Reason
		}
	default:
		if j.State == "paused" && mode != rowPrivate {
			j.Hold = pauseHold(stored)
		}
		if j.ExecutionCause != nil && j.ExecutionCause.Class == cpuIsolationUnavailable {
			j.DiagnosticCode = cpuIsolationUnavailable
		}
	}
	if j.State == "running" && j.ReleaseConfirmed {
		j.Reason = "execution released; awaiting final result publication"
		if cause := safeRuntimeCause(j.ExecutionCause); cause != nil && cause.Finalization != nil {
			j.Reason += "; " + cause.String()
		}
	}
	if j.State == "stopping" && j.Reason == priorityPreemptionCause {
		if c := currentAttemptCopy(&j); c != nil && (c.StopCause == memoryPressureCause || c.PriorityStop != nil && c.PriorityStop.Cause == memoryPressureCause) {
			j.Reason = memoryPressureCause
		}
	}
	j.Spec.Class = jobClass(j.Spec)
	j.PriorityPolicy = v.priorityMatch(j.Spec)
	v.projectRuntime(&j)
	if terminal(j.State) && j.LastStopOutcome == "release pending" {
		j.Reason += "; release pending"
	}
	if mode == rowPrivate {
		return &j, nil
	}
	if mode != rowSummary {
		v.statusEligibility(&j)
	}
	lock := stored.EnvironmentLock
	j = statusJobValue(&j)
	if j.Finding != nil && (v.statusResume[j.ID] || v.statusResume == nil && stored.State == "failed" && v.checkJobResume(stored, stored.PauseRevision) == nil) {
		j.Finding.Action = "myce resume " + j.ID
	}
	switch mode {
	case rowSummary:
		j = compactStatusJob(&j)
	case rowReceipt:
		if lock != nil {
			copied := *lock
			copied.SHA256 = maps.Clone(lock.SHA256)
			j.EnvironmentLock = &copied
		}
		if j.Resources == nil {
			j.Resources = jobResources(stored)
		}
		if stored.FanOut != nil {
			j.ExecutionRelease = v.custody().observedRelease(stored)
		} else {
			j.ExecutionRelease = (&Queue{s: state{HostReleases: v.s.HostReleases}}).observedRelease(stored)
		}
	default:
		if j.Cancellation != nil {
			ack := *j.Cancellation
			ack.SubmissionKey = nil
			j.Cancellation = &ack
		}
	}
	return &j, nil
}

// writerSnapshot is the in-process document of the writer's own state,
// unredacted, with the writer's plan of it. The caller holds the writer turn.
func (q *Queue) writerSnapshot(ctx context.Context) (Snapshot, error) {
	p := &publishedPlan{order: map[string]int{}}
	p.plan, _ = q.placementPlan()
	for i, start := range p.plan.Starts {
		p.order[start.Job] = i + 1
	}
	return q.statusDocument(ctx, statusSelection{private: true}, planRead{plan: p}, false)
}

// planFor reads the plan only when a selected row waits for it.
func (q *Queue) planFor(ctx context.Context, v *Queue, sel statusSelection) planRead {
	for id, j := range v.s.Jobs {
		if j.State == "queued" && sel.has(id) {
			return q.readPlan(ctx)
		}
	}
	return planRead{}
}

func (r planRead) order(id string) int {
	if r.plan == nil || r.refreshing {
		return 0
	}
	return r.plan.order[id]
}

// compactStatusJob keeps a summary row's current lifecycle facts. Retained
// attempts, ledgers and member manifests stay in detail reads.
func compactStatusJob(j *Job) Job {
	var copies []Copy
	for _, c := range j.Copies {
		if !c.ReleaseConfirmed {
			copies = append(copies, Copy{Machine: c.Machine, Session: c.Session, Attempt: c.Attempt, StartedAt: c.StartedAt, StoppedAt: c.StoppedAt, AllocatedDevices: c.AllocatedDevices, StopCause: c.StopCause, Progress: c.Progress, Liveness: c.Liveness})
		}
	}
	return Job{ID: j.ID, State: j.State, Attempt: j.Attempt, Machine: j.Machine, Session: j.Session, CommandStarted: j.CommandStarted, Copies: copies, OwnerFrozen: j.OwnerFrozen,
		Spec: j.Spec, SpecProjection: j.SpecProjection, Queued: j.Queued, AssignedAt: j.AssignedAt, StartedAt: j.StartedAt, FinishedAt: j.FinishedAt,
		WaitingSince: j.WaitingSince, Starts: j.Starts, AdmissionRequeues: j.AdmissionRequeues, Losses: j.Losses, PreemptionCount: j.PreemptionCount,
		AllocatedDevices: j.AllocatedDevices, Hold: j.Hold, Finding: j.Finding, Reason: j.Reason, DiagnosticCode: j.DiagnosticCode,
		StartWindow: j.StartWindow, StartCapacityWaiting: j.StartCapacityWaiting, StartCapacityBudget: j.StartCapacityBudget, statusStartup: j.statusStartup,
		Pause: j.Pause, CancelledAt: j.CancelledAt, ReleaseConfirmed: j.ReleaseConfirmed, LastStopOutcome: j.LastStopOutcome, StopAt: j.StopAt,
		PriorityPolicy: j.PriorityPolicy, QueueOrder: j.QueueOrder, ApplicationProgress: j.ApplicationProgress, ExecutionCause: j.ExecutionCause, CleanupCause: j.CleanupCause,
		NativeIsolationRefusals: j.NativeIsolationRefusals, Liveness: j.Liveness, WallTime: j.WallTime, Progress: j.Progress, Stall: j.currentStall(), Runtime: j.Runtime,
		CheckpointInputExpiries: j.CheckpointInputExpiries, CheckpointConversionFailure: j.CheckpointConversionFailure, LastVerifiedCheckpoint: j.LastVerifiedCheckpoint,
		RequirementReasons: j.RequirementReasons, Ledger: j.Ledger}
}

// compactMachine drops retained telemetry and inventories before the copy.
func compactMachine(m *Machine) Machine {
	c := *m
	c.ToolInventory, c.HygieneCollection, c.ExternalMemory, c.MemoryObservation = nil, nil, nil, nil
	c.CachedSharedInputs, c.SharedInputEvidence, c.SharedInputCache = nil, nil, nil
	c.ModelSnapshots, c.ModelSnapshotBytes, c.ExtensionReports, c.EnvironmentReports = nil, nil, nil, nil
	c.EnvironmentBuildSeconds, c.EnvironmentBytes, c.Environments = nil, nil, nil
	for _, r := range m.EnvironmentReports {
		switch r.State {
		case "failed", "uploading", "retry":
			r.Log = ""
			c.EnvironmentReports = append(c.EnvironmentReports, r)
		case "building":
			c.EnvironmentReports = append(c.EnvironmentReports, EnvironmentReport{Key: r.Key, State: r.State, Attempt: r.Attempt, Kind: r.Kind})
		}
	}
	c.Devices = slices.Clone(m.Devices)
	for i := range c.Devices {
		d := &c.Devices[i]
		d.FaultEvidence, d.ExtensionReports, d.RetiredModels, d.Releases, d.Attempts = nil, nil, nil, nil, nil
	}
	if m.HostHealth != nil {
		h := *m.HostHealth
		h.Baseline, h.Foreign, h.ForeignServices = nil, nil, nil
		if len(h.History) > 0 {
			h.History = h.History[len(h.History)-1:]
		}
		c.HostHealth = &h
	}
	return c
}

// statusMachine projects one machine from a copy of source; m supplies the
// private ledgers a copy does not carry. Contact, ages and admission are
// judged at the read's clock.
func (v *Queue) statusMachine(source, m *Machine) Machine {
	now, host := v.clock.Now(), hostID(m)
	c := cloneMachine(source)
	contact := v.workerSuspect(m, now)
	silent := m.Gone || contact || v.unreported[m.ID]
	c.Suspect, c.ExternalMemory, c.LastResort = contact, v.externalMemoryStatus(host), v.s.HostMaintenance[host].LastResort
	c.MemoryShadow, c.AwakeAssertion = map[bool]*MemoryShadowReport{false: c.MemoryShadow}[silent], map[bool]*bool{false: c.AwakeAssertion}[silent]
	c.RecoveryNeedsAttention = m.Recovering && m.RecoveringSince != nil && now.Sub(*m.RecoveringSince) > 2*time.Minute
	if p := c.IOPressure; p != nil {
		p.AgeSeconds += max(0, now.Sub(p.ReceivedAt).Seconds())
	}
	for i := range c.DiskVolumes {
		c.DiskVolumes[i] = v.currentDiskVolume(c.DiskVolumes[i], m.DiskReceivedAt)
	}
	v.machineDeviceStatus(&c, m)
	c.Disabled = when(v.maintenanceBlocked(host), "planned host maintenance")
	c.AdmissionReason = v.machineLimitReason(m)
	if a := machineAvailability(m); a != nil && !a.Available {
		c.AdmissionReason = a.Reason
	}
	c.ReservedMemoryGB, c.MemoryUsedGB, c.retiredModelReports = 0, 0, retiredModelReports{} // Used is total − free.
	return c
}

// dropRetainedEvidence keeps current machine state for a compact section
// read: no curves, health baselines, older health samples or fault evidence.
// Machines are copied, because published status can share their layers.
func dropRetainedEvidence(s *Snapshot) {
	s.WorkCurves = nil
	machines := make([]*Machine, len(s.Machines))
	for i, source := range s.Machines {
		m := *source
		m.Devices = slices.Clone(m.Devices)
		for d := range m.Devices {
			m.Devices[d].FaultEvidence = nil
		}
		if source.HostHealth != nil {
			health := *source.HostHealth
			health.Baseline, health.History = nil, health.History[max(0, len(health.History)-1):]
			m.HostHealth = &health
		}
		machines[i] = &m
	}
	s.Machines = machines
}

// statusBefore orders rows by priority tier, then running, waiting and
// settled work, then the plan's start order.
func statusBefore(a, b *Job) bool {
	rank := func(j *Job) int {
		switch j.State {
		case "running", "stopping":
			return 0
		case "queued":
			return 1
		}
		return 2
	}
	order := func(j *Job) int {
		if j.QueueOrder == 0 {
			return int(^uint(0) >> 1)
		}
		return j.QueueOrder
	}
	if c := cmp.Or(cmp.Compare(a.PriorityPolicy.Index, b.PriorityPolicy.Index), cmp.Compare(rank(a), rank(b)), cmp.Compare(order(a), order(b)), a.Queued.Compare(b.Queued)); c != 0 {
		return c < 0
	}
	return a.ID < b.ID
}

func (q *Queue) statusFreshness(captured time.Time, read planRead, cached bool) *SnapshotFreshness {
	now := q.clock.Now()
	f := &SnapshotFreshness{CapturedAt: captured, ServedAt: now, AgeSeconds: max(0, now.Sub(captured).Seconds()), Cached: cached}
	age, refreshing := read.age(now)
	if read.plan != nil {
		f.PlanAgeSeconds = &age
	}
	f.PlanRefreshing = refreshing
	return f
}

// statusCache holds the two documents of the last read without a query, for
// one committed generation, bounded by plan, contact and startup deadlines.
type statusCache struct {
	refresh           chan struct{} // One refresh at a time; see takeRefresh.
	mu                sync.Mutex
	key               planKey
	expires, captured time.Time
	read              planRead
	snapshot, compact string
}

func (q *Queue) cachedStatus(compact bool, contexts ...context.Context) (string, error) {
	ctx, finish, err := q.requestBudgets.projectionContext(q.pinStatusRead(requestContext(contexts)))
	if err != nil {
		return "", err
	}
	defer finish()
	c := &q.statusCache
	index := q.readIndex(ctx)
	hit := func() (string, bool, error) {
		c.mu.Lock()
		data, captured, read := c.snapshot, c.captured, c.read
		if compact {
			data = c.compact
		}
		ok := data != "" && c.key.generation != 0 && c.key == q.planKey(index, q.contactRevision.Load()) && q.clock.Now().Before(c.expires)
		c.mu.Unlock()
		if !ok {
			return "", false, nil
		}
		allocation := projectionAllocation(ctx)
		if int64(len(data)) > (allocation.limit-allocation.held)/6 || !allocation.charge(6*int64(len(data))) {
			return "", true, projectionRefusal(allocation.limit - allocation.held)
		}
		out, err := q.withFreshness(data, captured, read, true)
		return out, true, err
	}
	if data, ok, err := hit(); ok || err != nil {
		return data, err
	}
	owner := c.takeRefresh(ctx)
	if owner {
		defer func() { <-c.refresh }()
		if data, ok, err := hit(); ok || err != nil {
			return data, err
		}
	}
	ctx = q.pinStatusContact(ctx)
	s, read, err := q.statusRead(&statusOptions{jobs: "active"}, ctx)
	if err != nil {
		return "", err
	}
	s = publicStatusValue(s)
	captured := s.Freshness.CapturedAt
	s.Freshness, s.QueueRuntime = nil, nil
	snapshot, err := json.Marshal(s)
	if err != nil {
		return "", err
	}
	view, err := json.Marshal(newCompactStatus(s))
	if err != nil {
		return "", err
	}
	if contacts, _ := ctx.Value(planContactKey{}).(*Queue); owner && contacts != nil && !read.refreshing {
		var expires time.Time
		if read.plan != nil {
			expires = read.plan.validUntil
		} else {
			expires = contacts.statusDeadline(nil, nil)
		}
		for _, j := range s.Jobs {
			if startup := j.statusStartup; startup != nil && startup.cacheDeadline.After(s.Now) && startup.cacheDeadline.Before(expires) {
				expires = startup.cacheDeadline
			}
		}
		c.mu.Lock()
		c.key, c.expires, c.captured, c.read, c.snapshot, c.compact = q.planKey(index, contacts.contactRevision.Load()), expires, captured, read, string(snapshot), string(view)
		c.mu.Unlock()
	}
	if compact {
		return q.withFreshness(string(view), captured, read, false)
	}
	return q.withFreshness(string(snapshot), captured, read, false)
}

// takeRefresh waits, for readWait, to be the read that refreshes the cache;
// false means another read still is, and this one answers on its own.
func (c *statusCache) takeRefresh(ctx context.Context) bool {
	c.mu.Lock()
	if c.refresh == nil {
		c.refresh = make(chan struct{}, 1)
	}
	slot := c.refresh
	c.mu.Unlock()
	timer := time.NewTimer(readWait(ctx))
	defer timer.Stop()
	select {
	case slot <- struct{}{}:
		return true
	case <-timer.C:
	case <-ctx.Done():
	}
	return false
}

// withFreshness splices this response's freshness and runtime into a cached
// immutable document without decoding it.
func (q *Queue) withFreshness(data string, captured time.Time, read planRead, cached bool) (string, error) {
	metadata, err := json.Marshal(struct {
		Freshness    *SnapshotFreshness  `json:"freshness"`
		QueueRuntime *QueueRuntimeStatus `json:"queue_runtime"`
	}{q.statusFreshness(captured, read, cached), q.queueRuntimeStatus()})
	if err != nil {
		return "", err
	}
	return data[:len(data)-1] + "," + string(metadata[1:]), nil
}

// pinStatusRead pins one publication for a whole read, so its rows and the
// plan it reads come from the same committed generation.
func (q *Queue) pinStatusRead(ctx context.Context) context.Context {
	if _, pinned := ctx.Value(pinnedReadKey{}).(*publishedReadIndex); pinned {
		return ctx
	}
	return pinRead(ctx, q.publishedReads.Load())
}

// findObservationJob resolves an exact ID, else a unique prefix of at least
// eight characters; FindJob words a miss or an ambiguity.
func (q *Queue) findObservationJob(id string) (*Job, error) {
	if exact, ok := q.s.Jobs[id]; ok {
		return exact, nil
	}
	prefixed := slices.Collect(func(yield func(*Job) bool) {
		for key, j := range q.s.Jobs {
			if len(id) >= jobPrefixLength && strings.HasPrefix(key, id) && !yield(j) {
				return
			}
		}
	})
	return FindJob(prefixed, id)
}

// jobSnapshotRead is one job's status receipt and the freshness of the
// committed state and plan behind it.
func (q *Queue) jobSnapshotRead(id string, contexts ...context.Context) (*Job, *SnapshotFreshness, error) {
	ctx, finish, err := q.requestBudgets.projectionContext(q.pinStatusRead(requestContext(contexts)))
	if err != nil {
		return nil, nil, err
	}
	defer finish()
	stored, err := q.settledJob(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	var v *Queue
	if stored != nil {
		ctx = q.pinStatusContact(ctx)
		if v, err = q.settledSource(ctx, stored); err != nil {
			return nil, nil, err
		}
	} else {
		if id, err = q.resolveReadJobID(ctx, id); err != nil {
			return nil, nil, err
		}
		ctx = q.pinStatusContact(ctx)
		if v, _, err = q.statusSource(ctx, id, false, false); err != nil {
			return nil, nil, err
		}
		if stored, err = v.findObservationJob(id); err != nil {
			return nil, nil, err
		}
	}
	var read planRead
	if stored.State == "queued" {
		read = q.readPlan(ctx)
	}
	j, err := v.statusRow(ctx, stored, read, rowReceipt)
	if err != nil {
		return nil, nil, err
	}
	if allocation := projectionAllocation(ctx); allocation != nil {
		data, err := json.Marshal(j)
		if err != nil {
			return nil, nil, err
		}
		if int64(len(data)) > (allocation.limit-allocation.held)/6 || !allocation.charge(6*int64(len(data))) {
			return nil, nil, projectionRefusal(allocation.limit - allocation.held)
		}
	}
	return j, q.statusFreshness(readCommitted(v.clock), read, false), nil
}

// serveStatusHistory streams the full document: fleet fields once, then one
// private row at a time, so only that row and its encoding are live.
func (q *Queue) serveStatusHistory(w http.ResponseWriter, r *http.Request, o statusOptions) {
	ctx := pinRead(r.Context(), q.publishedReads.Load())
	ctx, finish, err := q.requestBudgets.projectionContext(ctx)
	if err != nil {
		respond(w, nil, err)
		return
	}
	defer finish()
	ctx = q.pinStatusContact(ctx)
	v, _, err := q.statusSource(ctx, "", false, false)
	if err == nil {
		var sel statusSelection
		if sel, err = o.selectJobs(v.s.Jobs); err == nil {
			read := q.planFor(ctx, v, sel)
			var out Snapshot
			if out, err = v.statusDocument(ctx, sel, read, true); err == nil {
				err = q.streamStatus(ctx, w, v, out, sel, read, o)
			}
		}
	}
	if err != nil {
		respond(w, nil, err)
	}
}

func (q *Queue) streamStatus(ctx context.Context, w http.ResponseWriter, v *Queue, out Snapshot, sel statusSelection, read planRead, o statusOptions) error {
	var rows []*Job
	for _, j := range v.s.Jobs {
		if sel.has(j.ID) {
			rows = append(rows, j)
		}
	}
	allocation := projectionAllocation(ctx)
	if !allocation.charge(3 * int64(len(rows)) * int64(reflect.TypeFor[Job]().Size())) {
		return projectionRefusal(allocation.limit - allocation.held)
	}
	ordered := make([]*Job, len(rows))
	for i, j := range rows {
		ordered[i] = &Job{ID: j.ID, State: j.State, Queued: j.Queued, QueueOrder: read.order(j.ID), PriorityPolicy: v.priorityMatch(j.Spec)}
	}
	index := make(map[string]*Job, len(rows))
	for _, j := range rows {
		index[j.ID] = j
	}
	sort.SliceStable(ordered, func(i, k int) bool { return statusBefore(ordered[i], ordered[k]) })
	var err error
	out.RequestLatencies = q.requestLatencies.snapshot()
	out.RejectedRequests = q.rejectedRequests.snapshot()
	if out.Usage, err = v.readUsage(q.usageReader, out.Now.Add(-7*24*time.Hour), ctx); err != nil {
		return err
	}
	if contains(o.sections, "idle") {
		if out.Idle, err = q.readIdleStatus(ctx, &o, out.Now); err != nil {
			return err
		}
	}
	q.readStorageStatus(ctx, &out, v.captureFileStoreStatus())
	out.Freshness = q.statusFreshness(readCommitted(v.clock), read, false)
	out.QueueRuntime = q.queueRuntimeStatus()
	out = publicStatusValue(out)
	if err = chargeProjectionValue(ctx, out); err != nil {
		return err
	}
	data, err := json.Marshal(out)
	if err != nil {
		return err
	}
	// Snapshot has one non-omitted jobs array; splice the rows into it.
	position := bytes.Index(data, []byte(`"jobs":[]`)) + len(`"jobs":[`)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if _, err = w.Write(data[:position]); err != nil {
		return nil
	}
	for i, key := range ordered {
		if ctx.Err() != nil {
			return nil
		}
		mark := allocation.markProjection()
		j, err := v.statusRow(ctx, index[key.ID], read, rowDetail)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		encoded, err := json.Marshal(j)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		if i > 0 {
			encoded = append([]byte{','}, encoded...)
		}
		if _, err = w.Write(encoded); err != nil {
			return nil
		}
		allocation.rewindProjection(mark)
	}
	_, _ = io.WriteString(w, string(data[position:])+"\n")
	return nil
}

// openUsageReader opens a separate read-only WAL connection: usage and log
// reads get their own SQLite snapshot and never borrow the writer's.
func openUsageReader(path string) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	dsn := (&url.URL{Scheme: "file", Path: abs, RawQuery: "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)"}).String()
	db, err := sql.Open("sqlite", dsn)
	if err == nil {
		db.SetMaxOpenConns(1)
		err = db.Ping()
	}
	if err != nil && db != nil {
		db.Close()
		return nil, err
	}
	return db, err
}
