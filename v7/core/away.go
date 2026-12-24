package core

import (
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// A worker always has a request waiting here (contract.RouteCheckinHint) and
// makes the next one as soon as one is answered. So a machine that is cut off
// or dead shows in seconds, long before its other work is given up.

// awayAfter is how long a machine may be without a waiting request before it
// counts as away: room for a few lost packets, or a dial that took a second try.
const awayAfter = 3 * time.Second

// presence is what the waiting requests of one machine say.
type presence struct {
	session string
	waiting int
	left    time.Time     // when the last one ended, if none waits
	late    time.Duration // how long the next one has taken to come, at worst, and forgotten slowly
}

func (h *checkinHints) time() time.Time {
	if h.now == nil {
		return time.Now()
	}
	return h.now()
}

func (h *checkinHints) came(id contract.WorkerSession) {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.present[id.Machine]
	if p == nil || p.session != id.Session {
		if h.present == nil {
			h.present = map[string]*presence{}
		}
		p = &presence{session: id.Session}
		h.present[id.Machine] = p
	}
	if p.waiting++; !p.left.IsZero() {
		p.late = max(h.time().Sub(p.left), p.late*99/100)
		p.left = time.Time{}
	}
}

func (h *checkinHints) went(id contract.WorkerSession) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if p := h.present[id.Machine]; p != nil && p.session == id.Session {
		if p.waiting--; p.waiting == 0 {
			p.left = h.time()
		}
	}
}

// away reports a machine that had requests waiting and no longer has. One that
// is often late with the next gets longer.
func (h *checkinHints) away(machine, session string, seen, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.present[machine]
	if p == nil || p.session != session || p.waiting > 0 {
		return false
	}
	if seen.After(p.left) {
		return now.Sub(seen) > max(awayAfter, 2*p.late)
	}
	return now.Sub(p.left) > max(awayAfter, 2*p.late)
}

// markAway notes which machines are away. When most are, the trouble is
// likelier this machine's own, and none is.
func (q *Queue) markAway(now time.Time) {
	var away, all int
	for id, m := range q.machines {
		if m.away = !m.lost && q.checkinHints.away(id, m.rec.Session, m.lastSeen, now); m.away {
			away++
		}
		if !m.lost {
			all++
		}
	}
	if 2*away > all {
		for _, m := range q.machines {
			m.away = false
		}
	}
}

// goesOnElsewhere reports whether a's job is better begun on another machine
// at once than after the wait for its own: it does nothing outside its own
// files, and has less to do again than that wait is long. The queue takes one
// machine's result, so a wrong guess costs that work and nothing else.
func (q *Queue) goesOnElsewhere(w *txn, a *store.Attempt) bool {
	m, j := q.machines[a.Machine], w.view(a.Ref.Job)
	if m == nil || !m.away || j == nil || a.CanMove != contract.MoveProgram || !j.Spec.SavesWhole() || a.StartedAt == nil {
		return false
	}
	since := *a.StartedAt
	if a.LastSave.After(since) {
		since = a.LastSave
	}
	return w.now.Sub(since) < machineLossGrace
}
