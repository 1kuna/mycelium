package api

import (
	"cmp"
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"net/http"
	"slices"

	"mycelium/v7/contract"
)

func (s *server) health(w http.ResponseWriter, r *http.Request) {
	v, err := s.q.View(r.Context())
	if err == nil {
		v.CapacityHistory, err = s.q.CapacityHistory(v.At.Add(-contract.CapacityWindow), v.At)
	}
	var webhooks *contract.WebhookFailures
	if err == nil {
		webhooks, err = webhookFailures(r.Context(), s.q, v)
	}
	if err != nil {
		fail(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json")
	report := healthOf(v)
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

func healthOf(v contract.View) contract.HealthReport {
	out := contract.HealthReport{Pipelines: pipelineStatus(v), From: v.At.Add(-contract.CapacityWindow), Now: v.At, Machines: []contract.MachineHealth{}}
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
	for _, miss := range v.CapacityHistory {
		if miss.At.Before(out.From) || miss.At.After(out.Now) {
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
	for _, j := range v.Jobs {
		waiting[j.ID] = j.State == contract.StateQueued
		if prep := j.EnvironmentPreparation; waiting[j.ID] && prep != nil {
			row := &machine(prep.Machine).row
			if row.Environments == nil {
				row.Environments = map[string]int{}
			}
			row.Environments[prep.State]++
		}
	}
	for _, m := range v.Machines {
		fresh[m.ID] = m.Fresh && !m.Silent && m.Off == ""
	}
	for _, a := range v.Plan.Capacity {
		if !waiting[a.Job] || !fresh[a.Machine] {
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
