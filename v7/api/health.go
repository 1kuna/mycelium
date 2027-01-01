package api

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
)

type healthHistoryReader interface {
	ReadHealthHistory(ctx context.Context, from, through, now time.Time) (contract.Reliability, json.RawMessage, error)
}

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	project := r.URL.Query().Get("project")
	if r.URL.Query().Has("project") && (strings.TrimSpace(project) == "" || strings.Contains(project, "/")) {
		fail(w, refusal(http.StatusBadRequest, "health_project_invalid"))
		return
	}
	v, err := s.q.View(r.Context())
	if err != nil {
		fail(w, err)
		return
	}
	from, through, err := healthPeriod(r.URL.Query(), v.At)
	if err == nil {
		// A spell that ends after the period may have begun inside it.
		v.CapacityHistory, err = s.q.CapacityHistory(from, v.At)
	}
	var webhooks *contract.WebhookFailures
	var reliability *contract.Reliability
	var history json.RawMessage
	if err == nil && project == "" {
		webhooks, err = webhookFailures(r.Context(), s.q, v)
	}
	if err == nil && project == "" {
		var counts contract.Reliability
		if reader, ok := s.q.(healthHistoryReader); ok {
			counts, history, err = reader.ReadHealthHistory(r.Context(), from, through, v.At)
		} else {
			counts, err = s.q.Reliability(from, through)
		}
		reliability = &counts
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	report := healthOf(v, project, from, through)
	report.Reliability = reliability
	report.Webhooks = webhooks
	if project == "" {
		var state struct{ Failure *contract.AlertFailure }
		if loadSetting(r.Context(), s.q, noticeKey, &state) == nil {
			report.AlertFailure = state.Failure
		}
	}
	if s.o.HookRetrying != nil && project == "" {
		report.HookRetrying = s.o.HookRetrying()
	}
	if s.o.RecordRetention != nil {
		state := s.o.RecordRetention()
		report.RecordRetention = &state
	}
	if s.o.QueueBackup != nil {
		state := s.o.QueueBackup()
		report.QueueBackup = &state
	}
	if s.o.Holders != nil && project == "" {
		report.Holders = s.o.Holders()
	}
	if s.o.FileCopies != nil && project == "" {
		state := s.o.FileCopies()
		report.FileCopies = &state
	}
	reply(w, struct {
		LastTwoDays json.RawMessage `json:"last_two_days,omitempty"`
		contract.HealthReport
	}{history, report})
}

// healthPeriod reads since (a duration) and until (a time, now by default).
func healthPeriod(q url.Values, now time.Time) (from, through time.Time, err error) {
	since, through := contract.HealthWindow, now
	if text := q.Get("until"); text != "" {
		if through, err = time.Parse(time.RFC3339, text); err != nil || through.After(now) {
			return from, through, refusal(http.StatusBadRequest, "health_period_invalid")
		}
	}
	if text := q.Get("since"); text != "" {
		if since, err = time.ParseDuration(text); err != nil || since <= 0 {
			return from, through, refusal(http.StatusBadRequest, "health_period_invalid")
		}
	}
	if from = through.Add(-since); from.Before(now.Add(-contract.CapacityWindow)) {
		return from, through, refusal(http.StatusBadRequest, "health_period_expired")
	}
	return from, through, nil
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

func healthOf(v contract.View, project string, from, through time.Time) contract.HealthReport {
	out := contract.HealthReport{Pipelines: pipelineStatus(v, project), From: from, Through: through, Now: v.At, Project: project, Machines: []contract.MachineHealth{}}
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
			row := &machine(m.ID).row
			row.MachineCare = m.Inventory.MachineCare
			row.Down, row.LastSeen, row.Leftover, row.OOMD = m.Silent && m.Off == "", m.LastSeen, m.BuildCleanup, m.Inventory.OOMD
			for _, a := range m.Running {
				if a.UnconfirmedCustody && len(a.Devices) > 0 && !a.CustodyInactiveAt.IsZero() &&
					v.At.Sub(a.CustodyInactiveAt) >= contract.MachineLossGrace {
					row.UnconfirmedReleases = append(row.UnconfirmedReleases, contract.UnconfirmedRelease{
						Ref: a.Ref, Devices: a.Devices, Since: a.CustodyInactiveAt,
					})
				}
			}
			slices.SortFunc(row.UnconfirmedReleases, func(a, b contract.UnconfirmedRelease) int {
				return cmp.Or(a.Since.Compare(b.Since), cmp.Compare(a.Ref.Job, b.Ref.Job), cmp.Compare(a.Ref.Attempt, b.Ref.Attempt))
			})
		}
		for _, d := range v.Plan.DeviceFits {
			machine(d.Machine).row.Devices = append(machine(d.Machine).row.Devices, d)
		}
		for id, rows := range v.IdleBy(from, through) {
			machine(id).row.IdleBy = rows
		}
	} else {
		for _, j := range v.Jobs {
			projects[j.ID] = j.Spec.Project
		}
		for id, hours := range v.OpportunityHours(project, from, through) {
			machine(id).row.Opportunity = hours
		}
	}
	inScope := func(job, observedProject, cause string) bool {
		return project == "" || cmp.Or(observedProject, projects[job]) == project &&
			(cause == contract.CapacityVariant || cause == contract.CapacityPin)
	}
	for _, miss := range v.CapacityHistory {
		if miss.Slot != "" || miss.At.Before(out.From) || miss.At.After(through) || !inScope(miss.Job, miss.Project, miss.Cause) {
			continue
		}
		m := machine(miss.Machine)
		if miss.Cause == contract.CauseLaunchBusy {
			if m.row.LaunchRefusals == nil {
				m.row.LaunchRefusals = map[string]int{}
			}
			m.row.LaunchRefusals[miss.Refusal]++
			continue
		}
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
		if through.Equal(v.At) { // what blocks a job now says nothing about an earlier period
			m.miss(a.Cause, a.Job)
		}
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
			m.row.Actions = append(m.row.Actions, contract.HealthAction{Cause: k.cause, Action: (contract.CapacityAction{Cause: k.cause, Action: k.text, Bytes: bytes}).Description(), Bytes: bytes, Jobs: len(jobs)})
		}
		for _, a := range m.requests {
			if a.Action == "free" {
				a.Action = fmt.Sprintf("Free %s at the file store, based on the headroom at refusal", contract.CapacityGiB(a.Bytes))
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
