package myce

import (
	"time"
)

type shadowCandidate struct {
	priority  int
	resumable bool
	started   time.Time
}

// shadowObservation holds the stop candidates for one worker sample.
type shadowObservation struct {
	candidates  map[Execution]shadowCandidate
	newestFirst bool
}

func (o shadowObservation) victim(pool MemoryShadowPool) (MemoryShadowAttempt, shadowCandidate, bool) {
	var victim MemoryShadowAttempt
	var rank shadowCandidate
	var overshoot float64
	for _, a := range pool.Attempts {
		candidate, ok := o.candidates[Execution{ID: a.ID, Attempt: a.Attempt}]
		if !ok || a.FootprintGB == nil {
			continue
		}
		over := max(0, *a.FootprintGB-a.ExpectedGB)
		preferred := candidate.before(rank, over, overshoot)
		if o.newestFirst && !candidate.started.Equal(rank.started) {
			preferred = candidate.started.After(rank.started)
		}
		if victim.ID == "" || preferred {
			victim, rank, overshoot = a, candidate, over
		}
	}
	return victim, rank, victim.ID != ""
}

func (a shadowCandidate) before(b shadowCandidate, aOver, bOver float64) bool {
	if a.priority != b.priority {
		return a.priority > b.priority
	}
	if aOver != bOver {
		return aOver > bOver
	}
	if a.resumable != b.resumable {
		return a.resumable
	}
	return a.started.After(b.started)
}
