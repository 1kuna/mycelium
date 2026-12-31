package api

import (
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// Status projects one View into the compact status document: counts,
// fleet metrics, alerts, one row per machine, current and paused jobs, and
// one sentence with its next action in Detail ("SENTENCE; next: ACTION").
func Status(v contract.View, local *contract.CompactLocal) contract.CompactStatus {
	out := compactStatus(v, local, idleSpells(v))
	out.Jobs, out.Paused, _ = selectJobs(v, statusQuery{jobs: "active"})
	return out
}

func compactStatus(v contract.View, local *contract.CompactLocal, spells []spell) contract.CompactStatus {
	out := contract.CompactStatus{Pipelines: pipelineStatus(v, ""), Now: v.At, Counts: map[string]int{}, Numbers: numbers(v, spells), Alerts: alerts(v, spells), Local: local}
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if j.FanOut != nil && j.FanOut.Replicas {
			out.Replicas = append(out.Replicas, replicaStatus(v, *j)...)
		}
		if !j.State.Terminal() {
			out.Counts[countKey(j.State)]++
		}
	}
	for _, m := range v.Machines {
		row := compactMachine(v, m)
		out.Machines = append(out.Machines, row)
		if row.State == "idle" || row.State == "busy" {
			out.Counts["available"]++
		}
		if m.Off != "" || len(m.DevicesOff) > 0 {
			if out.Hosts == nil {
				out.Hosts = map[string]string{}
			}
			if m.Off != "" {
				out.Hosts[m.ID] = "off: " + m.Off
			}
			for d, why := range m.DevicesOff {
				out.Hosts[m.ID+"/"+d] = "off: " + why
			}
		}
	}
	slices.SortFunc(out.Replicas, func(a, b contract.ReplicaDevice) int {
		return cmp.Or(cmp.Compare(a.Parent, b.Parent), cmp.Compare(a.Machine, b.Machine), cmp.Compare(a.Device, b.Device))
	})
	out.Detail = headline(v, out)
	return out
}

// A grant or release can commit between planning and this read. Count only
// the reservations in this view, including attempts awaiting exact release.
func replicaStatus(v contract.View, parent contract.Job) []contract.ReplicaDevice {
	rows := map[contract.ReplicaLocation]contract.ReplicaDevice{}
	for _, m := range v.Machines {
		key := contract.ReplicaLocation{Parent: parent.ID, Machine: m.ID}
		if !parent.State.Terminal() {
			for _, d := range m.Inventory.Devices {
				key.Device = d.ID
				rows[key] = contract.ReplicaDevice{Reason: cmp.Or(v.Plan.ReplicaReasons[key], "awaiting placement update")}
			}
		}
		for _, a := range m.Running {
			if !slices.Contains(parent.FanOut.Children, a.Ref.Job) {
				continue
			}
			for _, device := range a.Devices {
				key.Device = device
				row := rows[key]
				row.Reason = ""
				switch {
				case a.Stopping || a.Exited:
					row.Draining++
				case a.Launching:
					row.Starting++
				default:
					row.Running++
				}
				rows[key] = row
			}
		}
	}
	out := make([]contract.ReplicaDevice, 0, len(rows))
	for key, row := range rows {
		row.Parent, row.Name = parent.ID, cmp.Or(parent.Spec.Name, parent.ID)
		row.Machine, row.Device = key.Machine, key.Device
		out = append(out, row)
	}
	return out
}

func countKey(s contract.JobState) string {
	switch s {
	case contract.StateQueued:
		return "waiting"
	case contract.StateStopping:
		return "running"
	}
	return string(s)
}

// Keep the planner's fair-share and dependency tie breakers. A job may
// have arrived or changed priority since the most recent plan.
func jobOrder(v contract.View) func(string, string) int {
	positions := map[string]int{}
	tiers := map[string]int{}
	for i, id := range v.Plan.Ranked {
		positions[id] = i + 1
	}
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if !j.State.Terminal() {
			tiers[j.ID] = contract.JobTier(class(j.Spec), j.Spec.JobPriority)
		}
	}
	return func(a, b string) int {
		return cmp.Or(cmp.Compare(tiers[a], tiers[b]), cmp.Compare(cmp.Or(positions[a], len(positions)+1), cmp.Or(positions[b], len(positions)+1)), strings.Compare(a, b))
	}
}

func rankState(s contract.JobState) int {
	return slices.Index([]contract.JobState{contract.StateRunning, contract.StateStopping, contract.StateQueued, contract.StatePaused}, s)
}

func compactJob(j *contract.Job, now time.Time) contract.CompactJob {
	c := contract.CompactJob{
		ID: j.ID, Name: j.Spec.Name, Project: j.Spec.Project, SubmissionKey: j.Spec.SubmissionKey,
		Class: class(j.Spec), Priority: j.Spec.JobPriority, State: j.State, Attempt: j.Attempt, Machine: j.Machine,
		VariantAdvice: j.VariantAdvice, Hold: j.Hold, PieceHolds: j.PieceHolds, Stall: j.Stall, RebuiltBy: j.RebuiltBy,
	}
	if j.Batch != nil {
		c.Parent = j.Batch.Parent
	}
	switch {
	case j.State.Terminal():
		c.Since, c.Reason, c.Next = j.FinishedAt, j.Reason, j.Next
		return c
	case j.State == contract.StateQueued || j.State == contract.StatePaused:
		since := j.WaitingSince
		if since.IsZero() {
			since = j.Queued
		}
		c.Since = &since
	case j.StartedAt != nil:
		c.Since = j.StartedAt
	case j.AssignedAt != nil:
		c.Since = j.AssignedAt
	default:
		since := j.Queued
		c.Since = &since
	}
	if j.Hold != nil {
		c.Reason, c.Next = j.Hold.SummaryAt(now), j.Hold.Next
	} else if j.Stall != nil {
		c.Reason, c.Next = j.Stall.String(), j.Stall.Action(j.ID)
	} else if j.State != contract.StateRunning || j.StartedAt == nil {
		c.Reason = j.Reason
	}
	return c
}

func class(s contract.Spec) string { return cmp.Or(s.Class, s.Priority) }

func compactMachine(v contract.View, m contract.MachineView) contract.CompactMachine {
	k := m.Inventory.Kind
	c := contract.CompactMachine{ID: m.ID, Kind: k.OS + "/" + k.Arch + "/" + strings.Join(k.Platforms, "+"), Version: m.Version}
	c.WorkerService = m.Inventory.WorkerService
	for _, a := range m.Running {
		switch {
		case a.Inactive:
			c.ReleasePending++
		case !a.Launching:
			c.Running++
		}
	}
	c.Personal = m.Inventory.Personal || m.Sample.Owner.Personal || m.Inventory.Chassis == "laptop"
	var detail []string
	c.CgroupWarning = m.Inventory.CgroupWarning
	switch {
	case m.Off != "":
		c.State = "off"
		detail = append(detail, "off: "+m.Off)
	case m.Silent:
		c.State = "silent"
		switch {
		case !m.LastSeen.IsZero():
			detail = append(detail, "missed check-ins since "+m.LastSeen.UTC().Format(time.RFC3339))
		case !v.OpenedAt.IsZero():
			detail = append(detail, "has not checked in since this queue opened")
		default:
			detail = append(detail, "never checked in")
		}
	case !m.Fresh:
		c.State = "unknown"
		detail = append(detail, "no report yet")
	case c.Personal && !m.Lending:
		c.State = "not lending"
	case len(m.Running) > 0:
		c.State = "busy"
	default:
		c.State = "idle"
	}
	if c.ReleasePending != 0 {
		detail = append(detail, fmt.Sprintf("pending release (%d)", c.ReleasePending))
	}
	if m.Sample.LauncherPending {
		detail = append(detail, "waiting for the job launcher. See the worker's startup log")
	}
	if c.CgroupWarning != "" {
		detail = append(detail, c.CgroupWarning)
	}
	c.DarwinPlainJobFailure = m.Inventory.DarwinPlainJobFailure
	if c.DarwinPlainJobFailure != "" {
		detail = append(detail, "plain macOS jobs: "+c.DarwinPlainJobFailure)
	}
	viewFailure := m.Inventory.WheelImageViewFailure
	c.WheelImageViewFailure = viewFailure
	if viewFailure != "" {
		detail = append(detail, "wheel images: "+viewFailure)
	}
	if reason := m.Inventory.IsolatedEnvironmentBuilds; reason != "" && reason != "ready" && reason != viewFailure {
		detail = append(detail, "isolated builds: "+reason)
	}
	if m.Fresh && !m.Silent && m.Off == "" {
		c.IsolatedPythonBuilds = cmp.Or(m.Inventory.IsolatedEnvironmentBuilds, "not reported")
		c.NPMCacheProtection = "not reported"
		if m.Inventory.Fingerprint != "" {
			if lane, ok := m.Inventory.Lane(contract.ExecutionTarget{OS: k.OS, Arch: k.Arch, Platform: "cpu"}); ok {
				switch {
				case lane.SupportsReadOnlyCache():
					c.NPMCacheProtection = "ready"
				case k.OS == "linux":
					c.NPMCacheProtection = "requires bubblewrap (bwrap)"
				case k.OS == "darwin":
					c.NPMCacheProtection = "requires Seatbelt"
				default:
					c.NPMCacheProtection = "unavailable on " + k.OS
				}
			}
		}
	}
	if lacks := m.Inventory.GuestKernel; lacks != "" {
		detail = append(detail, "guests: "+lacks)
	}
	if cleanup := m.DarwinCleanupDetail(); cleanup != "" {
		detail = append(detail, cleanup)
	}
	if care := m.Inventory.MachineCare; care != "" && care != "current" {
		detail = append(detail, care)
	}
	if reason := m.Inventory.DarwinJobRetirement.Fault; reason != "" {
		detail = append(detail, reason)
	}
	for _, d := range m.Inventory.Devices {
		if d.Fault != "" {
			detail = append(detail, d.ID+" fault: "+d.Fault)
		}
	}
	for _, d := range slices.Sorted(maps.Keys(m.DevicesOff)) {
		detail = append(detail, d+" off: "+m.DevicesOff[d])
	}
	for _, s := range v.Plan.Idle {
		if s.Machine == m.ID && !s.Legitimate {
			detail = append(detail, s.Slot+" idle while "+s.Job+" waits ("+s.Code+")")
		}
	}
	c.Detail = strings.Join(detail, "; ")
	return c
}

// headline is the one sentence and next action: the first thing that needs
// someone other than Mycelium, else a summary of the fleet.
func headline(v contract.View, s contract.CompactStatus) string {
	for _, a := range s.Alerts {
		if a.Owner != contract.OwnerMycelium {
			return "attention: " + a.Text + "; next: " + alertNext(a)
		}
	}
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if j.State == contract.StateQueued {
			if len(j.VariantAdvice) > 0 {
				return "attention: unused capacity for job " + j.ID + "; next: " + j.VariantAdvice[0]
			}
			if h := j.Hold; h != nil && h.Owner != contract.OwnerMycelium {
				return "attention: job " + j.ID + " " + h.SummaryAt(v.At) + "; next: " + h.Next
			}
		}
	}
	state := "ok"
	if len(s.Alerts) > 0 {
		state = "attention: " + s.Alerts[0].Text + ";"
	}
	return fmt.Sprintf("%s %d running, %d waiting, %d paused on %d available hyphae; next: %s",
		state, s.Counts["running"], s.Counts["waiting"], s.Counts["paused"], s.Counts["available"], idleNext(s))
}

func idleNext(s contract.CompactStatus) string {
	if s.Counts["running"]+s.Counts["waiting"] == 0 {
		return "submit work with myce run"
	}
	return "myce status JOB_ID for one job, --sections jobs,machines for detail, --history for everything"
}

func alertNext(a contract.Alert) string {
	switch a.Code {
	case "machine_silent":
		return "check that " + a.Machine + " is up and its worker running"
	case contract.AlertQueueMovePending:
		return "install the queue's release on " + a.Machine
	case contract.AlertPlannerFailed:
		return "read the crash in the queue's log; the queue plans again on its own once the cause is gone"
	case contract.AlertMemoryUnreadable:
		return "check that the worker on " + a.Machine + " can read the RAM counters in /proc/meminfo"
	case "storage_unavailable":
		return "reconnect the declared NAS root"
	case "webhook_retrying":
		return "check the webhook receivers"
	case "device_fault":
		return "check " + a.Machine + " and its device inventory with myce status --sections machines"
	case "host_faults":
		return "check " + a.Machine + " and the retained job failures with myce status --history"
	}
	return "myce status --sections health"
}

// ---- fleet metrics --------------------------------------------------------

// busyWindow is the span of device time the GPU share covers: the queue
// keeps finished jobs' records for its file retention (72 h by default), so this is the longest span whose attempts the view still holds.
const busyWindow = 72 * time.Hour

func numbers(v contract.View, spells []spell) contract.FleetNumbers {
	var n contract.FleetNumbers
	for _, s := range spells {
		switch {
		case s.defect:
			n.IdleWhileWaitingDefectSlotHours += s.hours
		case s.opportunity:
			n.IdleWhileWaitingOpportunitySlotHours += s.hours
		default:
			n.IdleWhileWaitingLegitimateSlotHours += s.hours
		}
	}
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if !j.State.Terminal() && unreasonedPin(j.Spec) {
			n.UnreasonedPins++
		}
	}
	n.GPUBusyShare = busyShare(v)
	return n
}

func unreasonedPin(s contract.Spec) bool {
	if a := s.Advanced; a != nil && a.Pin != nil && (a.Pin.Host != "" || a.Pin.Device != "") && strings.TrimSpace(a.Pin.Reason) == "" {
		return true
	}
	if len(s.AllowedMachines) > 0 && !s.HasPlacementReason("allowed_machines") {
		return true
	}
	if s.Extension != "" || s.ExtensionDigest != "" || len(s.Targets) == 0 || s.HasPlacementReason("targets") {
		return false
	}
	system := s.Targets[0].OS
	return system != "" && !slices.ContainsFunc(s.Targets, func(t contract.ExecutionTarget) bool {
		return t.OS != system
	})
}

type spell struct {
	machine, slot string
	start         time.Time
	hours         float64
	defect        bool
	opportunity   bool
}

// idleSpells measures each slot the latest plan lists idle beside a ready
// job: the spell began when both were true, the later of the job starting
// to wait and the slot's last attempt ending. A slot listed for several
// jobs counts once. A defect takes precedence over an authoring opportunity,
// which takes precedence over a legitimate hold.
func idleSpells(v contract.View) []spell {
	if len(v.Plan.Idle) == 0 {
		return nil
	}
	type location struct{ machine, slot string }
	type slotHistory struct {
		finished *time.Time
		index    int
	}
	slots := make(map[location]slotHistory, len(v.Plan.Idle))
	waiting := make(map[string]time.Time, len(v.Plan.Idle))
	for _, s := range v.Plan.Idle {
		slots[location{s.Machine, s.Slot}] = slotHistory{index: -1}
		waiting[s.Job] = v.Plan.At
	}
	record := func(machine, slot string, finished *time.Time) {
		key := location{machine, slot}
		if h, ok := slots[key]; ok && (h.finished == nil || finished.After(*h.finished)) {
			h.finished = finished
			slots[key] = h
		}
	}
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if _, ok := waiting[j.ID]; ok {
			waiting[j.ID] = cmp.Or(j.WaitingSince, j.Queued, v.Plan.At)
		}
		if j.FinishedAt != nil {
			record(j.Machine, "cpu", j.FinishedAt)
			for _, d := range j.AllocatedDevices {
				record(j.Machine, d, j.FinishedAt)
			}
		}
	}
	out := make([]spell, 0, len(slots))
	for _, s := range v.Plan.Idle {
		key := location{s.Machine, s.Slot}
		h := slots[key]
		start := waiting[s.Job]
		if h.finished != nil && h.finished.After(start) {
			start = *h.finished
		}
		hours := max(0, v.At.Sub(start).Hours())
		i := h.index
		if i < 0 {
			h.index = len(out)
			slots[key] = h
			out = append(out, spell{machine: s.Machine, slot: s.Slot, start: start, hours: hours,
				defect: !s.Legitimate && !s.Opportunity, opportunity: s.Opportunity})
			continue
		}
		if hours > out[i].hours {
			out[i].hours, out[i].start = hours, start
		}
		out[i].defect = out[i].defect || !s.Legitimate && !s.Opportunity
		out[i].opportunity = out[i].opportunity || s.Opportunity
	}
	return out
}

// busyShare is GPU utilization over busyWindow: device time busy with
// non-production attempts over device time production didn't use.
func busyShare(v contract.View) float64 {
	from := v.At.Add(-busyWindow)
	devices := 0
	for _, m := range v.Machines {
		devices += len(m.Inventory.Devices)
	}
	var prod, other float64
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if j.StartedAt == nil || len(j.AllocatedDevices) == 0 {
			continue
		}
		end := v.At
		if j.FinishedAt != nil {
			end = *j.FinishedAt
		}
		start := *j.StartedAt
		if start.Before(from) {
			start = from
		}
		busy := max(0, end.Sub(start).Hours()) * float64(len(j.AllocatedDevices))
		if class(j.Spec) == "production" {
			prod += busy
		} else {
			other += busy
		}
	}
	free := float64(devices)*busyWindow.Hours() - prod
	if free <= 0 {
		return 0
	}
	return min(1, other/free)
}

// ---- alerts ---------------------------------------------------------------

// Alerts is the view's health: the queue's own alerts plus those derived
// here, one per code and machine: a silent machine, a defect idle slot that
// survived a pass after the machine's fresh check-in, an unreachable NAS
// root, device faults and repeated host faults.
func Alerts(v contract.View) []contract.Alert {
	return alerts(v, idleSpells(v))
}

func alerts(v contract.View, spells []spell) []contract.Alert {
	out := slices.Clone(v.Alerts)
	add := func(a contract.Alert) {
		if !slices.ContainsFunc(out, func(o contract.Alert) bool { return o.Code == a.Code && o.Machine == a.Machine }) {
			out = append(out, a)
		}
	}
	if f := v.Plan.Failed; f != nil {
		add(contract.Alert{Code: contract.AlertPlannerFailed, Owner: contract.OwnerOperator, Since: f.Since,
			Text: "the planner crashed, so nothing new starts; what runs goes on: " + f.Text})
	}
	machines := map[string]contract.MachineView{}
	for _, m := range v.Machines {
		machines[m.ID] = m
		if m.Silent && m.Off == "" {
			since := m.LastSeen
			text := m.ID + " missed its check-ins since " + since.UTC().Format(time.RFC3339)
			if since.IsZero() {
				since = v.OpenedAt
				text = m.ID + " has not checked in since this queue opened"
			}
			add(contract.Alert{Code: "machine_silent", Owner: contract.OwnerOperator, Machine: m.ID, Since: since, Text: text})
		}
		for _, d := range m.Inventory.Devices {
			if d.Fault != "" {
				add(contract.Alert{Code: "device_fault", Owner: contract.OwnerOperator, Machine: m.ID, Since: m.Sample.At,
					Text: m.ID + " quarantined " + d.ID + ": " + d.Fault})
			}
		}
	}
	for _, s := range spells {
		m, ok := machines[s.machine]
		if s.defect && ok && m.Fresh && m.Sample.At.After(s.start) && !v.Plan.At.Before(m.Sample.At) {
			add(contract.Alert{Code: "idle_while_waiting", Owner: contract.OwnerMycelium, Machine: s.machine, Since: s.start,
				Text: s.machine + " left " + s.slot + " idle while ready work waited, after a fresh check-in"})
		}
	}
	var storage *contract.Alert
	// A missing job in the view has the same zero waiting time as a job
	// without a recorded start to its wait.
	storageWaits := map[string]time.Time{}
	for id, reason := range v.Plan.Reasons {
		if reason.Code == contract.ReasonStorageDown {
			storageWaits[id] = time.Time{}
		}
	}
	faults := map[string][]time.Time{}
	for i := range v.Jobs {
		j := &v.Jobs[i]
		if _, ok := storageWaits[j.ID]; ok {
			storageWaits[j.ID] = j.WaitingSince
		}
		if j.ExecutionCause != nil && j.ExecutionCause.Class == string(contract.OutcomeHostFault) && j.Machine != "" && j.FinishedAt != nil {
			faults[j.Machine] = append(faults[j.Machine], *j.FinishedAt)
		}
	}
	for _, id := range slices.Sorted(maps.Keys(storageWaits)) {
		since := storageWaits[id]
		if storage == nil || since.Before(storage.Since) {
			storage = &contract.Alert{Code: "storage_unavailable", Owner: contract.OwnerOperator, Since: since,
				Text: "a declared NAS root is unreachable; work that needs it waits"}
		}
	}
	if storage != nil {
		add(*storage)
	}
	for _, id := range slices.Sorted(maps.Keys(faults)) {
		if at := faults[id]; len(at) >= 2 {
			add(contract.Alert{Code: "host_faults", Owner: contract.OwnerOperator, Machine: id, Since: slices.MinFunc(at, time.Time.Compare),
				Text: id + " ended " + strconv.Itoa(len(at)) + " retained jobs with host faults"})
		}
	}
	slices.SortStableFunc(out, func(a, b contract.Alert) int {
		return cmp.Or(cmp.Compare(ownerRank(a.Owner), ownerRank(b.Owner)), a.Since.Compare(b.Since), strings.Compare(a.Machine, b.Machine))
	})
	return out
}

func ownerRank(o contract.Owner) int {
	if o == contract.OwnerMycelium {
		return 1
	}
	return 0
}

// ---- GET /api/status ------------------------------------------------------

// statusQuery is a parsed status query.
type statusQuery struct {
	sections []string // nil = the whole compact document
	jobs     string   // active | recent | all
	project  string
	since    time.Time
	sinceAge time.Duration
	limit    int
	before   string
	full     bool
}

var sectionNames = []string{"jobs", "machines", "health", "alerts", "work", "idle", "storage", "usage", "diagnostics"}

func parseStatusQuery(q url.Values) (statusQuery, error) {
	bad := refusal(http.StatusBadRequest, "status_query_invalid")
	o := statusQuery{jobs: cmp.Or(q.Get("jobs"), "active"), project: q.Get("project"), before: q.Get("before")}
	if !slices.Contains([]string{"active", "recent", "all"}, o.jobs) {
		return o, bad
	}
	if v := q.Get("view"); v != "" && v != "snapshot" {
		return o, bad
	}
	for _, s := range strings.Split(q.Get("sections"), ",") {
		if s == "" {
			continue
		}
		if !slices.Contains(sectionNames, s) {
			return o, bad
		}
		o.sections = append(o.sections, s)
	}
	if s := q.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return o, bad
		}
		o.limit = n
	}
	if s := q.Get("since"); s != "" {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			o.since = t
		} else if age, err := time.ParseDuration(s); err == nil && age > 0 {
			o.sinceAge = age
		} else {
			return o, bad
		}
	}
	if s := q.Get("detail"); s != "" {
		if s != "full" {
			return o, bad
		}
		o.full = true
		if q.Get("jobs") == "" {
			o.jobs = "all"
		}
	}
	return o, nil
}

func (o statusQuery) wants(names ...string) bool {
	if o.sections == nil || o.full {
		return true
	}
	return slices.ContainsFunc(o.sections, func(s string) bool { return slices.Contains(names, s) })
}

// statusDoc is the status reply: the compact document, plus the idle slots
// for sections=idle, the job page for paged selections, and the plan and
// machine detail for detail=full.
type statusDoc struct {
	contract.CompactStatus
	Idle     *idleSection `json:"idle,omitempty"`
	JobsPage *jobsPage    `json:"jobs_page"`
	Plan     *planDetail  `json:"plan,omitempty"`
	Rows     []machineRow `json:"machines,omitempty"` // sections=machines and detail=full: r6.77's machines shape
}

type idleSection struct {
	Slots   []idleSlot           `json:"slots"`
	Devices []contract.DeviceFit `json:"devices,omitempty"`
}

type idleSlot struct {
	Owner       contract.Owner `json:"owner"`
	Next        string         `json:"next,omitempty"`
	Clears      string         `json:"clears,omitempty"`
	By          *time.Time     `json:"by,omitempty"`
	Machine     string         `json:"machine"`
	Slot        string         `json:"slot"`
	Job         string         `json:"job"`
	Code        string         `json:"code"`
	Legitimate  bool           `json:"legitimate"`
	Opportunity bool           `json:"opportunity,omitempty"`
	Since       time.Time      `json:"since"`
	Hours       float64        `json:"hours"`
}

// jobsPage describes the rows a status read returned (r6.77's
// status-jobs-page-v1): the jobs= mode, how many jobs matched the
// selection before paging, how many rows came back, and the cursor.
type jobsPage struct {
	Mode       string `json:"mode"`
	Total      int    `json:"total"`
	Returned   int    `json:"returned"`
	NextBefore string `json:"next_before,omitempty"`
}

type planDetail struct {
	At      time.Time                 `json:"at"`
	Ranked  []string                  `json:"ranked"`
	Reasons map[string]*contract.Hold `json:"reasons"`
	Starts  []contract.Start          `json:"starts"`
	Stops   []contract.Stop           `json:"stops"`
	Fences  []contract.Fence          `json:"fences"`
}

func (s *server) document(v contract.View, o statusQuery) statusDoc {
	if o.sinceAge > 0 {
		o.since = v.At.Add(-o.sinceAge)
	}
	spells := idleSpells(v)
	doc := statusDoc{CompactStatus: compactStatus(v, s.o.Local, spells)}
	doc.Release = s.o.Release
	if o.project != "" {
		doc.Pipelines = pipelineStatus(v, o.project)
	}
	doc.Jobs, doc.Paused, doc.JobsPage = selectJobs(v, o)
	if !o.wants("jobs") {
		doc.Jobs, doc.Paused = nil, nil
	}
	doc.JobsPage.Returned = len(doc.Jobs) + len(doc.Paused)
	if !o.wants("machines", "storage") {
		doc.Machines, doc.Hosts = nil, nil
	}
	if !o.wants("machines") {
		doc.Replicas = nil
	}
	if !o.wants("health", "alerts", "diagnostics") {
		doc.Alerts = nil
	}
	if !o.wants("work", "usage", "idle") {
		doc.Counts, doc.Numbers = nil, contract.FleetNumbers{}
	}
	if o.wants("idle") && (o.full || o.sections != nil) {
		doc.Idle = idleOf(v, spells)
	}
	if o.full {
		doc.Plan = &planDetail{At: v.Plan.At, Ranked: v.Plan.Ranked, Reasons: map[string]*contract.Hold{}, Starts: v.Plan.Starts, Stops: v.Plan.Stops, Fences: v.Plan.Fences}
		for i := range v.Jobs {
			j := &v.Jobs[i]
			if j.Hold != nil && !j.State.Terminal() {
				doc.Plan.Reasons[j.ID] = j.Hold
			}
		}
	}
	if o.full || slices.Contains(o.sections, "machines") {
		doc.Rows = machineRows(v)
	}
	return doc
}

func idleOf(v contract.View, spells []spell) *idleSection {
	out := &idleSection{Slots: []idleSlot{}, Devices: v.Plan.DeviceFits}
	waiting := map[string]*contract.Job{}
	for i := range v.Jobs {
		if j := &v.Jobs[i]; j.State == contract.StateQueued {
			waiting[j.ID] = j
		}
	}
	for _, s := range v.Plan.Idle {
		i := slices.IndexFunc(spells, func(p spell) bool { return p.machine == s.Machine && p.slot == s.Slot })
		row := idleSlot{Machine: s.Machine, Slot: s.Slot, Job: s.Job, Code: s.Code,
			Legitimate: s.Legitimate, Opportunity: s.Opportunity, Since: spells[i].start, Hours: spells[i].hours}
		row.explain(&v, waiting[s.Job])
		out.Slots = append(out.Slots, row)
	}
	return out
}

// The job's nearest start can be on another machine. Only report a repair
// for this slot when the plan actually associates it with the same route.
func (s *idleSlot) explain(v *contract.View, j *contract.Job) {
	s.Next = "myce status " + s.Job
	s.Owner, _ = contract.ReasonOwner(s.Code)
	if s.Opportunity {
		s.Owner = contract.OwnerYou
	} else if s.Owner == "" {
		s.Owner = contract.OwnerMycelium
	}
	if j == nil {
		return
	}
	if !s.Opportunity {
		if h := j.Hold; h != nil && h.Code == s.Code && (h.Scope == "" || h.Scope == s.Machine) {
			s.Clears, s.By = h.Clears, h.By
			s.Next = cmp.Or(h.Next, s.Next)
		}
		return
	}
	if v.Policy.MachineRestriction(j.Spec.Project, j.Spec.EffectiveClass(), s.Machine) != "" {
		return
	}
	available := slices.ContainsFunc(v.Machines, func(m contract.MachineView) bool {
		_, off := m.DevicesOff[s.Slot]
		return m.ID == s.Machine && m.Fresh && !m.Silent && m.Off == "" && !off
	})
	if !available {
		return
	}
	for _, a := range v.Plan.Capacity {
		if a.Job == s.Job && a.Machine == s.Machine && a.Cause == s.Code && slices.Contains(a.Slots, s.Slot) {
			s.Next = cmp.Or(a.Action, s.Next)
			return
		}
	}
}

// selectJobs orders active jobs by state and planner rank, and history by
// submission time. Only rows on the chosen page are projected.
func selectJobs(v contract.View, o statusQuery) (jobs, paused []contract.CompactJob, page *jobsPage) {
	page = &jobsPage{Mode: o.jobs}
	var picked []*contract.Job
	for i := range v.Jobs {
		j := &v.Jobs[i]
		terminal := j.State.Terminal()
		if (o.jobs == "active" && terminal) || (o.project != "" && j.Spec.Project != o.project) || (!o.since.IsZero() && j.Queued.Before(o.since)) {
			continue
		}
		picked = append(picked, j)
	}
	page.Total = len(picked)
	if o.jobs == "active" {
		order := jobOrder(v)
		slices.SortStableFunc(picked, func(a, b *contract.Job) int {
			return cmp.Or(cmp.Compare(rankState(a.State), rankState(b.State)), order(a.ID, b.ID))
		})
	} else {
		slices.SortStableFunc(picked, func(a, b *contract.Job) int {
			return cmp.Or(b.Queued.Compare(a.Queued), strings.Compare(a.ID, b.ID))
		})
	}
	if o.before != "" {
		if i := slices.IndexFunc(picked, func(j *contract.Job) bool { return j.ID == o.before }); i >= 0 {
			picked = picked[i+1:]
		}
	}
	if o.limit > 0 && len(picked) > o.limit {
		picked = picked[:o.limit]
		page.NextBefore = picked[len(picked)-1].ID
	}
	for _, j := range picked {
		if j.State == contract.StatePaused {
			paused = append(paused, compactJob(j, v.At))
		} else {
			jobs = append(jobs, compactJob(j, v.At))
		}
	}
	return jobs, paused, page
}

func (s *server) statusView(ctx context.Context) (contract.View, error) {
	v, err := s.q.View(ctx)
	if err != nil {
		return v, err
	}
	hooks, err := webhookFailures(ctx, s.q, v)
	if hooks != nil {
		v.Alerts = append(slices.Clone(v.Alerts), contract.Alert{Code: "webhook_retrying", Owner: contract.OwnerOperator,
			Text: fmt.Sprintf("Webhook delivery retrying after failure (%d submission, %d completion)",
				hooks.SubmissionRetrying, hooks.CompletionRetrying)})
	}
	return v, err
}

var statusGzipWriters = sync.Pool{
	New: func() any { return gzip.NewWriter(io.Discard) },
}

func (s *server) status(w http.ResponseWriter, r *http.Request) {
	o, err := parseStatusQuery(r.URL.Query())
	if err != nil {
		fail(w, err)
		return
	}
	v, err := s.statusView(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	data, err := json.Marshal(s.document(v, o))
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Add("Vary", "Accept-Encoding")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if acceptsGzip(r.Header.Values("Accept-Encoding")) {
		w.Header().Set("Content-Encoding", "gzip")
		z := statusGzipWriters.Get().(*gzip.Writer)
		z.Reset(w)
		_, _ = z.Write(data)
		_ = z.Close()
		// Drop the response writer reference even after a failed write.
		z.Reset(io.Discard)
		statusGzipWriters.Put(z)
		return
	}
	_, _ = w.Write(data)
}

func acceptsGzip(headers []string) bool {
	any := false
	for _, header := range headers {
		for _, coding := range strings.Split(header, ",") {
			name, param, _ := strings.Cut(coding, ";")
			name = strings.ToLower(strings.TrimSpace(name))
			if name != "gzip" && name != "*" {
				continue
			}
			allowed := true
			if param != "" {
				key, value, ok := strings.Cut(strings.TrimSpace(param), "=")
				q, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
				allowed = ok && strings.EqualFold(strings.TrimSpace(key), "q") && err == nil && q > 0 && q <= 1
			}
			if name == "gzip" {
				return allowed
			}
			any = allowed
		}
	}
	return any
}
