package myce

import (
	"fmt"
	"sort"
)

// HostObligation identifies exact retained work; enumeration never releases custody.
type HostObligation struct {
	Launch      *HostLaunch `json:"launch,omitempty"`
	Preparation bool        `json:"preparation,omitempty"`
	Result      Result      `json:"execution"`
}

func obligationKey(p HostObligation) string {
	if p.Launch != nil {
		return "preparation/" + p.Launch.Attempt
	}
	return fmt.Sprintf("execution/%t/%s", p.Preparation, releaseKey(HostRelease{Job: p.Result.ID, Machine: p.Result.Machine, Session: p.Result.Session, Attempt: p.Result.Attempt}))
}
func (q *Queue) executionHost(machine string) string {
	if m := q.s.Machines[machine]; m != nil {
		return hostID(m)
	}
	return ""
}
func (q *Queue) hostObligations(host string) []HostObligation {
	cache := q.memoryPlanning
	if cache == nil {
		return q.collectHostObligations(host)
	}
	if obligations, ok := cache.hostObligations[host]; ok {
		return obligations
	}
	if cache.hostObligations == nil {
		cache.hostObligations = make(map[string][]HostObligation)
	}
	// The immutable pass can test hundreds of jobs against the same exact
	// custody. Keep even an empty result, and rebuild after any mutation.
	obligations := q.collectHostObligations(host)
	cache.hostObligations[host] = obligations
	return obligations
}

func (q *Queue) collectHostObligations(host string) []HostObligation {
	pending := map[string]HostObligation{}
	add := func(p HostObligation) { pending[obligationKey(p)] = p }
	// Keep the borrowed job maps in place: a read can see retained history,
	// but only copies with outstanding custody contribute to the result.
	addJob := func(j *Job) {
		for _, c := range j.Copies {
			if !c.ReleaseConfirmed && q.executionHost(c.Machine) == host {
				add(HostObligation{Result: Result{Machine: c.Machine, Session: c.Session, Execution: Execution{ID: j.ID, Attempt: c.Attempt}}})
			}
		}
	}
	jobs := q.liveJobs()
	var removed map[string]*Job
	if q.records != nil {
		removed = q.records.removed
	}
	for id, j := range jobs {
		if removed[id] == nil {
			addJob(j)
		}
	}
	if q.records == nil || !q.records.updating {
		keyed := map[string]*Job{}
		for _, r := range q.s.Submissions {
			if r.Job != nil && jobs[r.JobID] == nil && removed[r.JobID] == nil && keyed[r.JobID] == nil {
				keyed[r.JobID] = r.Job
				addJob(r.Job)
			}
		}
	}
	for _, j := range removed {
		addJob(j)
	}
	for _, r := range q.s.HostReleases {
		if r.Host == host {
			add(HostObligation{Preparation: r.Preparation, Result: Result{Machine: r.Machine, Session: r.Session, Execution: Execution{ID: r.Job, Attempt: r.Attempt}}})
		}
	}
	for _, l := range q.s.PreparationPlans {
		if q.executionHost(l.Machine) == host {
			copy := l
			add(HostObligation{Launch: &copy, Preparation: true, Result: Result{Machine: l.Machine, Session: l.Session, Execution: Execution{ID: "preparation"}}})
		}
	}
	for _, m := range q.s.Machines {
		if hostID(m) == host && q.untrackedPreparations(m) > 0 {
			add(HostObligation{Preparation: true, Result: Result{Machine: m.ID, Session: m.Session, Execution: Execution{ID: "preparation"}}})
		}
	}
	keys := make([]string, 0, len(pending))
	for key := range pending {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	out := make([]HostObligation, 0, len(keys))
	for _, key := range keys {
		out = append(out, pending[key])
	}
	return out
}
func obligationSession(p HostObligation) (string, string) {
	if p.Launch != nil {
		return p.Launch.Machine, p.Launch.Session
	}
	return p.Result.Machine, p.Result.Session
}

func hostPreparing(m *Machine) bool {
	for _, r := range m.EnvironmentReports {
		if r.State == "building" {
			return true
		}
	}
	return false
}
