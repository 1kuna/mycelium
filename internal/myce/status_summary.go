package myce

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

// StatusSummary marks the default projection. A missing diagnostic is not
// absent evidence; sections and detail=full return the rest.
type StatusSummary struct {
	RetainedJobs int                `json:"retained_jobs"`
	Alerts       []StatusAlertGroup `json:"alert_groups"`
	NotQuiescent []StatusQuiescence `json:"not_quiescent,omitempty"`
	Notify       []StatusNotify     `json:"notify_failures,omitempty"`
	Operator     []string           `json:"operator_findings,omitempty"`
	Diagnostics  string             `json:"diagnostics"`
}

// StatusNotify is a settled job whose completion notification is failing. It
// names the receiver, never its URL.
type StatusNotify struct {
	JobID   string      `json:"job_id"`
	Project string      `json:"project"`
	Target  string      `json:"target"`
	Finding *JobFinding `json:"finding"`
}

// StatusQuiescence is a host a drain, disable or fleet upgrade still waits on.
type StatusQuiescence struct {
	Host     string         `json:"host"`
	Mode     string         `json:"mode"`
	Attempts []StatusHolder `json:"attempts,omitempty"`
	Other    []string       `json:"other,omitempty"`
}

type StatusHolder struct {
	JobID   string `json:"job_id"`
	Name    string `json:"name,omitempty"`
	Attempt int    `json:"attempt"`
	State   string `json:"state"`
	Reason  string `json:"reason,omitempty"`
}

// StatusAlertGroup folds active conditions of one kind into one row, with
// counts per host or project scope. Hash-like subjects are counted only.
type StatusAlertGroup struct {
	Kind   string         `json:"kind"`
	Count  int            `json:"count"`
	Since  time.Time      `json:"since"`
	Scopes map[string]int `json:"scopes,omitempty"`
}

// Called under q.mu; the index holds only undelivered webhook jobs.
func (q *Queue) notifyFailures() []StatusNotify {
	var out []StatusNotify
	for id := range q.completionPending {
		if j := q.observationJob(id); j != nil {
			if f := notifyFinding(j); f != nil {
				out = append(out, StatusNotify{JobID: j.ID, Project: j.Spec.Project, Target: j.Completion.WebhookTarget, Finding: f})
			}
		}
	}
	slices.SortFunc(out, func(a, b StatusNotify) int { return strings.Compare(a.JobID, b.JobID) })
	return out
}

func (v *Queue) statusSummary(o *statusOptions, in statusSummaryInputs, operator []string) *StatusSummary {
	s := &StatusSummary{RetainedJobs: in.retained, Alerts: statusAlertGroups(v.s.Health.Conditions), NotQuiescent: v.notQuiescentHosts(), Operator: operator,
		Diagnostics: "summary; use sections or detail=full; job reasons come from the published plan"}
	for _, n := range in.notify {
		if o.project == "" || n.Project == o.project {
			s.Notify = append(s.Notify, n)
		}
	}
	return s
}

// notQuiescentHosts covers only hosts in maintenance or the active fleet
// step, with what still holds each.
func (q *Queue) notQuiescentHosts() []StatusQuiescence {
	upgrading := ""
	if h := q.fleetActiveHost(); h != nil {
		upgrading = h.Host
	}
	hosts := map[string]bool{}
	for _, m := range q.s.Machines {
		if host := hostID(m); m.Replacement == nil && (q.maintenanceBlocked(host) || host == upgrading) {
			hosts[host] = true
		}
	}
	var out []StatusQuiescence
	for _, host := range slices.Sorted(maps.Keys(hosts)) {
		st := q.hostMaintenanceStatus(host)
		if st.Quiescent {
			continue
		}
		row := StatusQuiescence{Host: host, Mode: st.Policy.Mode}
		if host == upgrading {
			row.Mode += "; fleet upgrade"
		}
		for _, a := range st.Attempts {
			holder := StatusHolder{JobID: a.ID, Attempt: a.Attempt, State: a.State, Reason: a.StopCause}
			if j := q.s.Jobs[a.ID]; j != nil {
				holder.Name = j.Spec.Name
			}
			row.Attempts = append(row.Attempts, holder)
		}
		if len(st.Workers) == 0 {
			row.Other = append(row.Other, "no worker has reported")
		}
		for _, w := range st.Workers {
			if !w.Fresh {
				row.Other = append(row.Other, "worker "+w.Machine.ID+" has no fresh custody report")
			}
		}
		if st.Sidecars > 0 {
			row.Other = append(row.Other, fmt.Sprintf("%d sidecars", st.Sidecars))
		}
		if st.Preparations > 0 {
			row.Other = append(row.Other, fmt.Sprintf("%d preparations", st.Preparations))
		}
		if !q.maintenanceBlocked(host) {
			row.Other = append(row.Other, "admission still enabled until its next idle moment")
		}
		out = append(out, row)
	}
	return out
}

// "efficiency/<subject>/<metric>" and "reports/<host>/<code>" group by their
// final code; other keys by their first segment, scoped by the second.
func statusAlertGroups(conditions map[string]healthCondition) []StatusAlertGroup {
	groups := map[string]*StatusAlertGroup{}
	for key, c := range conditions {
		if !c.Active {
			continue
		}
		parts := strings.Split(key, "/")
		kind, scope := parts[0], ""
		if len(parts) >= 3 && (kind == "efficiency" || kind == "reports") {
			kind, scope = kind+"/"+parts[len(parts)-1], strings.Join(parts[1:len(parts)-1], "/")
		} else if len(parts) >= 2 {
			scope = parts[1]
		}
		if strings.HasPrefix(scope, "work:") || len(scope) >= 16 && strings.Trim(scope, "0123456789abcdef") == "" {
			scope = ""
		}
		g := groups[kind]
		if g == nil {
			g = &StatusAlertGroup{Kind: kind, Since: c.Since}
			groups[kind] = g
		}
		g.Count++
		if c.Since.Before(g.Since) {
			g.Since = c.Since
		}
		if scope != "" {
			if g.Scopes == nil {
				g.Scopes = map[string]int{}
			}
			g.Scopes[scope]++
		}
	}
	out := make([]StatusAlertGroup, 0, len(groups))
	for _, g := range groups {
		out = append(out, *g)
	}
	slices.SortFunc(out, func(a, b StatusAlertGroup) int {
		if a.Count != b.Count {
			return b.Count - a.Count
		}
		return strings.Compare(a.Kind, b.Kind)
	})
	return out
}

// compactInputs decodes the state record and current work only; the machines
// section adds each host's external memory ring.
func (g *readGeneration) compactInputs(ctx context.Context, detailMachines bool) (state, error) {
	allocation := projectionAllocation(ctx)
	load := func(key string, record *readRecord) (any, error) {
		if allocation != nil && !record.decoded.Load() {
			group, _, _ := strings.Cut(key, "/")
			if err := chargeReadRecord(allocation, group, record); err != nil {
				return nil, err
			}
		}
		return record.decode(key)
	}
	value, err := load("state", readGet(g.root, "state"))
	if err != nil {
		return state{}, err
	}
	s := *value.(*state)
	s.Jobs, s.Submissions = map[string]*Job{}, map[string]*submissionRecord{}
	readWalk(g.root, true, func(key string, record *readRecord) {
		if err == nil {
			err = ctx.Err()
		}
		if err != nil {
			return
		}
		group, id, _ := strings.Cut(key, "/")
		var value any
		if value, err = load(key, record); err != nil {
			return
		}
		switch group {
		case "jobs":
			s.Jobs[id] = value.(*Job)
		case "submissions":
			s.Submissions[id] = value.(*submissionRecord)
		}
	})
	if detailMachines && err == nil {
		s.ExternalMemory = map[string]*externalMemoryRing{}
		for _, m := range s.Machines {
			key := "external_memory/" + hostID(m)
			if record := readGet(g.root, key); record != nil && s.ExternalMemory[hostID(m)] == nil {
				if value, err = load(key, record); err != nil {
					return state{}, err
				}
				s.ExternalMemory[hostID(m)] = value.(*externalMemoryRing)
			}
		}
	}
	resolveReadSubmissionJobs(&s)
	return s, err
}

// CompactStatus is the default GET /api/status document, rendered by `myce
// status` and the web page: what runs, what waits and why, one row per hypha
// and alerts grouped by kind.
type CompactStatus struct {
	Now              time.Time            `json:"now"`
	QueueRelease     RunningRelease       `json:"queue_release"`
	QueueRuntime     *QueueRuntimeStatus  `json:"queue_runtime,omitempty"`
	RestartGrace     *RestartGraceStatus  `json:"restart_grace,omitempty"`
	RetainedJobs     int                  `json:"retained_jobs"`
	Counts           map[string]int       `json:"counts"`
	Alerts           []StatusAlertGroup   `json:"alert_groups,omitempty"`
	NotQuiescent     []StatusQuiescence   `json:"not_quiescent,omitempty"`
	Notify           []StatusNotify       `json:"notify_failures,omitempty"`
	Operator         []string             `json:"operator_findings,omitempty"`
	AlertDelivery    *HealthAlertDelivery `json:"health_alert_delivery,omitempty"`
	FleetUpgrade     []string             `json:"fleet_upgrade,omitempty"`
	HostStates       map[string]string    `json:"host_states,omitempty"`
	Warning          string               `json:"warning,omitempty"`
	Hyphas           []CompactHypha       `json:"hyphas"`
	Jobs             []CompactJob         `json:"jobs,omitempty"`
	Paused           []CompactPaused      `json:"paused,omitempty"`
	Detail           string               `json:"detail"`
	Freshness        *SnapshotFreshness   `json:"freshness,omitempty"`
	RejectedRequests []RejectedRequest    `json:"rejected_requests,omitempty"`

	QueueCapabilities []string `json:"queue_capabilities,omitempty"`
	// Local is filled by the CLI on this machine, never by the queue.
	Local *CompactLocal `json:"local,omitempty"`
}

// CompactLocal names the queue address serving the status page and the host
// this machine's installed worker reports as.
type CompactLocal struct {
	Queue string `json:"queue,omitempty"`
	Host  string `json:"host,omitempty"`
}

type CompactHypha struct {
	AwakeAssertion       *bool               `json:"awake_assertion,omitempty"`
	MemoryShadow         *MemoryShadowReport `json:"memory_shadow,omitempty"`
	MemoryContainment    *MemoryContainment  `json:"memory_containment,omitempty"`
	FleetProofIssue      FleetProofIssue     `json:"fleet_proof_issue,omitempty"`
	ID                   string              `json:"id"`
	GPU                  string              `json:"gpu"`
	FreeMemoryGB         float64             `json:"free_memory_gb"`
	Availability         string              `json:"availability"`
	HostRAMGB            *float64            `json:"host_ram_for_admission_gb,omitempty"`
	FreeCPU              *int                `json:"free_cpu_cores,omitempty"`
	CPU                  *int                `json:"cpu_cores,omitempty"`
	ControlPlaneCPUCores float64             `json:"control_plane_cpu_cores,omitempty"`
	Running              int                 `json:"running,omitempty"`
	// Release is set only when it differs from the queue's, or is "unknown".
	Release            string              `json:"release,omitempty"`
	Preparing          []string            `json:"preparing,omitempty"`
	ResultPublications []ResultPublication `json:"result_publications,omitempty"`
}

type CompactJob struct {
	ID             string        `json:"id"`
	Name           string        `json:"name"`
	Project        string        `json:"project"`
	SubmissionKey  string        `json:"submission_key,omitempty"`
	Class          string        `json:"class,omitempty"`
	State          string        `json:"state"`
	Attempt        int           `json:"attempt,omitempty"`
	Machine        string        `json:"machine,omitempty"`
	Since          *time.Time    `json:"since,omitempty"`
	Reason         string        `json:"reason,omitempty"`
	Stall          *AttemptStall `json:"stall,omitempty"`
	Next           string        `json:"next,omitempty"`
	CommandStarted bool          `json:"command_started"`
	Finding        *JobFinding   `json:"finding,omitempty"`
}

type CompactPaused struct {
	Project string   `json:"project"`
	Reason  string   `json:"reason"`
	Next    string   `json:"next,omitempty"`
	Count   int      `json:"count"`
	IDs     []string `json:"ids"`
}

const compactStatusDetail = "status JOB_ID for one job, --sections jobs,machines for detail, --history for everything"

// newCompactStatus projects a summary snapshot. Reasons are whole; the text
// view bounds them to one line.
func newCompactStatus(s Snapshot) CompactStatus {
	c := CompactStatus{Now: s.Now, QueueRelease: s.QueueRelease, QueueRuntime: s.QueueRuntime, RestartGrace: s.RestartGrace, Counts: map[string]int{}, Hyphas: []CompactHypha{},
		Detail: compactStatusDetail, Freshness: s.Freshness, RejectedRequests: s.RejectedRequests, QueueCapabilities: s.QueueCapabilities, Warning: s.Warning}
	if s.Summary != nil {
		c.RetainedJobs, c.Alerts, c.NotQuiescent, c.Notify, c.Operator = s.Summary.RetainedJobs, s.Summary.Alerts, s.Summary.NotQuiescent, s.Summary.Notify, s.Summary.Operator
	}
	if d := s.HealthAlertDelivery; d != nil && d.Pending > 0 {
		c.AlertDelivery = d
	}
	if u := s.FleetUpgrade; u != nil && (u.State != "complete" || slices.ContainsFunc(u.Hosts, func(h FleetHostStatus) bool { return h.Outcome == FleetHostDeferred })) {
		line := fmt.Sprintf("fleet upgrade %s: release=%s state=%s", u.Operation, u.Release, u.State)
		if u.Host != "" {
			line += " host=" + u.Host
		}
		c.FleetUpgrade = append(c.FleetUpgrade, line)
		for _, h := range u.Hosts {
			line := fmt.Sprintf("host %s: phase=%s wait=%s failure=%s outcome=%s deferred_reason=%s", h.Host, h.Phase, h.Wait, h.Failure, h.Outcome, h.DeferredReason)
			if h.AuthorizationCause != "" {
				line += fmt.Sprintf(" authorization_cause=%q", h.AuthorizationCause)
			}
			if h.TakeoverWait != "" {
				line += " takeover_wait=" + h.TakeoverWait
			}
			c.FleetUpgrade = append(c.FleetUpgrade, line)
		}
	}
	for host, state := range s.HostStates {
		if state != "healthy" {
			if c.HostStates == nil {
				c.HostStates = map[string]string{}
			}
			c.HostStates[host] = state
		}
	}
	running := map[string]int{}
	for _, j := range s.Jobs {
		group := compactJobGroup(j.State)
		c.Counts[group]++
		if j.Machine != "" && group != "paused" {
			running[j.Machine]++
		}
	}
	for _, m := range s.Machines {
		h := CompactHypha{ID: m.ID, GPU: m.GPU, FreeMemoryGB: m.FreeMemoryGB, Availability: HyphaAvailability(m), Running: running[m.ID], FleetProofIssue: m.FleetProofIssue,
			MemoryContainment: m.MemoryContainment, MemoryShadow: m.MemoryShadow, ResultPublications: m.ResultPublications, ControlPlaneCPUCores: m.ControlPlaneCPUCores}
		if !m.Gone && !m.Suspect {
			h.AwakeAssertion = m.AwakeAssertion
			h.Availability += compactMountStatus(m)
		}
		if m.HostMemoryMeasured {
			ram := m.FreeHostMemoryGB
			h.HostRAMGB = &ram
		}
		if m.CapabilityProfile != nil {
			free, total := m.FreeCPUCores, m.EffectiveCPUCores
			h.FreeCPU, h.CPU = &free, &total
		}
		if m.Release == nil {
			h.Release = "unknown"
		} else if s.QueueRelease.Version != "" && m.Release.Version != s.QueueRelease.Version {
			h.Release = m.Release.Version
		}
		for _, r := range m.EnvironmentReports {
			if r.State == "building" || r.State == "uploading" {
				h.Preparing = append(h.Preparing, r.Key+": "+r.State)
			}
		}
		c.Hyphas = append(c.Hyphas, h)
	}
	for _, j := range s.Jobs {
		reason, next := jobReason(j)
		if compactJobGroup(j.State) == "paused" {
			i := slices.IndexFunc(c.Paused, func(p CompactPaused) bool { return p.Project == j.Spec.Project && p.Reason == reason })
			if i < 0 {
				c.Paused = append(c.Paused, CompactPaused{Project: j.Spec.Project, Reason: reason, Next: strings.ReplaceAll(next, j.ID, "JOB_ID")})
				i = len(c.Paused) - 1
			}
			c.Paused[i].Count++
			c.Paused[i].IDs = append(c.Paused[i].IDs, j.ID)
			continue
		}
		if reason == "running now" {
			reason = ""
		}
		c.Jobs = append(c.Jobs, CompactJob{ID: j.ID, Name: j.Spec.Name, Project: j.Spec.Project, SubmissionKey: j.Spec.SubmissionKey, Class: j.Spec.Class, State: j.State,
			Attempt: j.Attempt, Machine: j.Machine, Since: statusJobSince(j), Reason: reason, Next: next, Finding: j.Finding, CommandStarted: commandStarted(j), Stall: j.Stall})
	}
	slices.SortStableFunc(c.Paused, func(a, b CompactPaused) int { return b.Count - a.Count })
	return c
}

func compactJobGroup(state string) string {
	switch state {
	case "running", "stopping":
		return "running"
	case "queued":
		return "waiting"
	case "paused":
		return "paused"
	}
	return "other"
}

func statusJobSince(j *Job) *time.Time {
	if j.State == "queued" {
		since := j.WaitingSince
		if since.IsZero() {
			since = j.Queued
		}
		if since.IsZero() {
			return nil
		}
		return &since
	}
	if j.StartedAt != nil {
		return j.StartedAt
	}
	return j.AssignedAt
}
