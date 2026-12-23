package core

import (
	"math"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// setThreads fixes how many threads each new attempt is told to run, apart
// from the cores it is charged. The two used to be one number, so a command
// told 1 used 1, was measured at 1 and was told 1 for ever, on any machine.
//
// A job that names cpu_cores is told that many. One that names none is told
// its charge plus a share of the cores its machine has spare: this decision's
// starts split half of them, so later arrivals find room, and a busy machine
// gives none. Production, and work checked against another run's output, keep
// their charge: a thread count can change the last digits of a result.
func (q *Queue) setThreads(w *txn, granted []*store.Attempt) {
	if q.legacyPlacement {
		return
	}
	sharing := map[string][]*store.Attempt{}
	for _, a := range granted {
		s := &w.jobOr(a.Ref.Job).Spec
		a.Threads = max(1, int(math.Ceil(a.Cores)))
		switch {
		case s.Class == "production" || s.ExtensionDigest != "" || s.Trial != nil || len(s.Reference) != 0 || a.Prepare:
		case s.Needs.CPUCores > 0:
			a.Threads = max(a.Threads, s.Needs.CPUCores)
		case !a.Backfill:
			sharing[a.Machine] = append(sharing[a.Machine], a)
		}
	}
	for id, attempts := range sharing {
		extra := int(q.spareCores(w, q.machines[id])/2) / len(attempts)
		for _, a := range attempts {
			a.Threads += max(0, extra)
		}
	}
}

// spareCores is what no work on m uses or has been promised. The machine's
// own reading covers an attempt once it has run for a check-in; until then
// it is taken to use every thread it was told to.
func (q *Queue) spareCores(w *txn, m *machine) float64 {
	inv := admissionInventory(&m.rec)
	capacity := float64(inv.LogicalCPUs)
	if inv.Role == "interactive" && inv.SliceCores > 0 {
		capacity = min(capacity, inv.SliceCores)
	}
	settled := map[contract.AttemptRef]bool{}
	for _, r := range m.sample.Attempts {
		settled[r.Ref] = true
	}
	free := m.sample.FreeCPUs
	count := func(a *store.Attempt) {
		if a.Machine != m.rec.ID || a.Released {
			return
		}
		capacity -= a.Cores
		if !settled[a.Ref] || a.StartedAt == nil || w.now.Sub(*a.StartedAt) <= m.allowance() {
			free -= max(a.Cores, float64(a.Threads))
		}
	}
	for id, a := range q.attempts {
		if w.attempts[id] == nil {
			count(a)
		}
	}
	for _, a := range w.attempts {
		count(a)
	}
	return min(capacity, free)
}
