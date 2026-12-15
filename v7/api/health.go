package api

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	project := r.URL.Query().Get("project")
	if r.URL.Query().Has("project") && (strings.TrimSpace(project) == "" || strings.Contains(project, "/")) {
		fail(w, refusal(http.StatusBadRequest, "health_project_invalid"))
		return
	}
	v, err := s.q.View(r.Context())
	if err == nil {
		v.CapacityHistory, err = s.q.CapacityHistory(v.At.Add(-contract.CapacityWindow), v.At)
	}
	var webhooks *contract.WebhookFailures
	if err == nil && project == "" {
		webhooks, err = webhookFailures(r.Context(), s.q, v)
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	report := healthOf(v, project)
	report.Webhooks = webhooks
	_ = json.NewEncoder(w).Encode(report)
}

type actionKey struct{ cause, text string }

type machineCapacity struct {
	row      contract.MachineHealth
	misses   map[string]map[string]bool // cause -> distinct jobs
	requests map[string]contract.HealthAction
	actions  map[actionKey]map[string]uint64 // action -> minimum bytes per job
}

func (m *machineCapacity) miss(cause, job string) {
	if m.misses[cause] == nil {
		m.misses[cause] = map[string]bool{}
	}
	m.misses[cause][job] = true
}

func readyProgress(v contract.View, out *contract.HealthReport) {
	// Only exact attempts count. A retried holder may have finished a
	// different attempt since the opening was recorded.
	charged := map[contract.AttemptRef]bool{}
	finished := map[contract.AttemptRef]*time.Time{}
	if len(v.Plan.Openings) > 0 {
		for _, m := range v.Machines {
			for _, a := range m.Running {
				charged[a.Ref] = true
			}
		}
		for _, j := range v.Jobs {
			if j.FinishedAt != nil {
				finished[contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}] = j.FinishedAt
			}
		}
	}
	for _, j := range v.Jobs {
		if j.State != contract.StateQueued || j.FanOut != nil {
			continue
		}
		if out.Project != "" && j.Spec.Project != out.Project {
			continue
		}
		if j.Dependency != nil && j.Dependency.State != "ready" || j.Spec.After != nil && j.Dependency == nil {
			continue
		}
		since := cmp.Or(j.WaitingSince, j.Queued)
		o := v.Plan.Openings[j.ID]
		if since.After(v.Plan.At) {
			o = nil
		}
		if o != nil && o.Since.Before(since) {
			since = o.Since
		}
		old := out.OldestReady
		if !since.IsZero() && (old == nil || since.Before(old.Since) || since.Equal(old.Since) && j.ID < old.ID) {
			out.OldestReady = &contract.ReadyWait{ID: j.ID, Since: since}
		}
		if o != nil {
			row := contract.OpeningProgress{ID: j.ID, Since: o.Since, Generation: o.Generation, Holders: len(o.Releases)}
			for _, ref := range o.Releases {
				if charged[ref] {
					row.StillCharged++
				}
				if at := finished[ref]; at != nil && !at.Before(o.Since) && (row.LastFinish == nil || at.After(*row.LastFinish)) {
					row.LastFinish = at
				}
			}
			out.Openings = append(out.Openings, row)
		}
	}
	slices.SortFunc(out.Openings, func(a, b contract.OpeningProgress) int {
		return cmp.Or(a.Since.Compare(b.Since), strings.Compare(a.ID, b.ID))
	})
}

func healthOf(v contract.View, project string) contract.HealthReport {
	out := contract.HealthReport{From: v.At.Add(-contract.CapacityWindow), Now: v.At, Project: project, Machines: []contract.MachineHealth{}}
	machines := map[string]*machineCapacity{}
	machine := func(id string) *machineCapacity {
		if m := machines[id]; m != nil {
			return m
		}
		m := &machineCapacity{
			row:    contract.MachineHealth{ID: id, Missed: map[string]int{}, Refusals: map[string]int{}, Actions: []contract.HealthAction{}},
			misses: map[string]map[string]bool{}, requests: map[string]contract.HealthAction{}, actions: map[actionKey]map[string]uint64{},
		}
		machines[id] = m
		return m
	}
	projects := map[string]string{}
	if project == "" {
		for _, m := range v.Machines {
			machine(m.ID)
		}
		for _, s := range idleSpells(v) {
			idle := &machine(s.machine).row.Idle
			switch {
			case s.defect:
				idle.Defect += s.hours
			case s.opportunity:
				idle.Opportunity += s.hours
			default:
				idle.Legitimate += s.hours
			}
		}
	} else {
		for _, j := range v.Jobs {
			projects[j.ID] = j.Spec.Project
		}
		for id, hours := range projectIdleHours(v, project, out.From) {
			machine(id).row.Idle.Opportunity = hours
		}
	}
	inScope := func(job, observedProject, cause string) bool {
		return project == "" || cmp.Or(observedProject, projects[job]) == project &&
			(cause == contract.CapacityVariant || cause == contract.CapacityPin)
	}
	for _, miss := range v.CapacityHistory {
		if miss.Slot != "" || miss.At.Before(out.From) || miss.At.After(out.Now) || !inScope(miss.Job, miss.Project, miss.Cause) {
			continue
		}
		m := machine(miss.Machine)
		if miss.Job != "" {
			m.miss(miss.Cause, miss.Job)
		}
		if miss.Refusal != "" {
			m.row.Refusals[miss.Refusal]++
			if miss.Remedy != "" {
				action := m.requests[miss.Remedy]
				action.Cause, action.Action = contract.CapacityDisk, miss.Remedy
				action.Bytes = max(action.Bytes, miss.Bytes)
				action.Requests++
				m.requests[miss.Remedy] = action
			}
		}
	}
	waiting := map[string]bool{}
	fresh := map[string]bool{}
	readyProgress(v, &out)
	for _, j := range v.Jobs {
		waiting[j.ID] = j.State == contract.StateQueued
		if !j.State.Terminal() && (project == "" || j.Spec.Project == project) && (j.Hold != nil || len(j.PieceHolds) > 0) {
			out.Waiting = append(out.Waiting, contract.WaitState{
				ID: j.ID, Priority: j.Spec.JobPriority, State: j.State, Revision: j.Revision, Reason: j.Reason,
				Hold: j.Hold, PieceHolds: j.PieceHolds, VariantAdvice: j.VariantAdvice,
			})
		}
		if prep := j.EnvironmentPreparation; project == "" && waiting[j.ID] && prep != nil {
			row := &machine(prep.Machine).row
			if row.Environments == nil {
				row.Environments = map[string]int{}
			}
			row.Environments[prep.State]++
		}
	}
	order := jobOrder(v)
	slices.SortFunc(out.Waiting, func(a, b contract.WaitState) int { return order(a.ID, b.ID) })
	for _, m := range v.Machines {
		fresh[m.ID] = m.Fresh && !m.Silent && m.Off == ""
	}
	for _, a := range v.Plan.Capacity {
		if !waiting[a.Job] || !fresh[a.Machine] || !inScope(a.Job, a.Project, a.Cause) {
			continue
		}
		m := machine(a.Machine)
		m.miss(a.Cause, a.Job)
		k := actionKey{a.Cause, a.Action}
		if m.actions[k] == nil {
			m.actions[k] = map[string]uint64{}
		}
		old, found := m.actions[k][a.Job]
		if !found || a.Bytes < old {
			m.actions[k][a.Job] = a.Bytes
		}
	}
	for _, id := range slices.Sorted(maps.Keys(machines)) {
		m := machines[id]
		for cause, jobs := range m.misses {
			m.row.Missed[cause] = len(jobs)
			if project != "" {
				if m.row.BlockedJobs == nil {
					m.row.BlockedJobs = map[string][]string{}
				}
				m.row.BlockedJobs[cause] = slices.Sorted(maps.Keys(jobs))
			}
		}
		for k, jobs := range m.actions {
			var bytes uint64
			for _, need := range jobs {
				bytes = max(bytes, need)
			}
			m.row.Actions = append(m.row.Actions, contract.HealthAction{Cause: k.cause, Action: actionText(k, bytes), Bytes: bytes, Jobs: len(jobs)})
		}
		for _, a := range m.requests {
			if a.Action == "free" {
				a.Action = fmt.Sprintf("Free %s at the file store, based on the headroom at refusal", gibRoundedUp(a.Bytes))
			}
			m.row.Actions = append(m.row.Actions, a)
		}
		slices.SortFunc(m.row.Actions, func(a, b contract.HealthAction) int {
			return cmp.Or(cmp.Compare(a.Cause, b.Cause), cmp.Compare(a.Action, b.Action))
		})
		out.Machines = append(out.Machines, m.row)
	}
	return out
}

func projectIdleHours(v contract.View, project string, from time.Time) map[string]float64 {
	type slot struct{ machine, id string }
	type span struct{ start, end time.Time }
	spans := map[slot][]span{}
	for _, evidence := range [][]contract.CapacityMiss{v.CapacityHistory, v.CapacitySpells} {
		for _, e := range evidence {
			if e.Project != project || e.Slot == "" || e.Since.IsZero() {
				continue
			}
			start, end := e.Since, e.At
			if start.Before(from) {
				start = from
			}
			if end.After(v.At) {
				end = v.At
			}
			if end.After(start) {
				key := slot{e.Machine, e.Slot}
				spans[key] = append(spans[key], span{start, end})
			}
		}
	}
	hours := map[string]float64{}
	for key, intervals := range spans {
		slices.SortFunc(intervals, func(a, b span) int { return a.start.Compare(b.start) })
		var through time.Time
		for _, interval := range intervals {
			start := interval.start
			if through.After(start) {
				start = through
			}
			if interval.end.After(start) {
				hours[key.machine] += interval.end.Sub(start).Hours()
				through = interval.end
			}
		}
	}
	return hours
}

func actionText(k actionKey, bytes uint64) string {
	switch k.cause {
	case contract.CapacityDisk:
		return fmt.Sprintf("Recover up to %s of headroom on the worker volumes with the least space", gibRoundedUp(bytes))
	case contract.CapacityMemory:
		action := k.text
		if bytes > 0 {
			free := fmt.Sprintf("Free at least %s of RAM while keeping the reserve", gibRoundedUp(bytes))
			if action == "" {
				return free
			}
			return free + " and " + action
		}
		return "Clear OS memory pressure"
	default:
		return k.text
	}
}

func gibRoundedUp(bytes uint64) string {
	return fmt.Sprintf("%.2f GiB", math.Ceil(float64(bytes)*100/(1<<30))/100)
}
