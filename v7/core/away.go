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
// counts as away: room for the few seconds that Wi-Fi may stand still under load.
const awayAfter = 5 * time.Second

// presence is what the waiting requests of one machine say.
type presence struct {
	session string
	waiting int
	left    time.Time     // when the last one ended, if none waits, or the machine was heard from since
	late    time.Duration // how long the next one has taken to come, at worst, less a tenth for each since
}

func (h *checkinHints) came(id contract.WorkerSession) {
	if h.now == nil {
		return
	}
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
		p.late = max(h.now().Sub(p.left), p.late*9/10)
		p.left = time.Time{}
	}
}

func (h *checkinHints) went(id contract.WorkerSession) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if p := h.present[id.Machine]; p != nil && p.session == id.Session {
		if p.waiting--; p.waiting == 0 {
			p.left = h.now()
		}
	}
}

// heard notes that a machine with no request waiting spoke some other way.
func (h *checkinHints) heard(machine, session string, at time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if p := h.present[machine]; p != nil && p.session == session && p.waiting == 0 && at.After(p.left) {
		p.left = at
	}
}

// away reports a machine that had requests waiting and no longer has. One that
// is often late with the next gets longer.
func (h *checkinHints) away(machine, session string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	p := h.present[machine]
	if p == nil || p.session != session || p.waiting > 0 {
		return false
	}
	return now.Sub(p.left) > p.allowance()
}

func (p *presence) allowance() time.Duration { return max(awayAfter, 2*p.late) }

// Exclude only the portion of queue delay when each request was missing.
// The watermark prevents the following tick counting the same delay again.
func (h *checkinHints) excuseDelay(from, to time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.delayedThrough.After(from) {
		from = h.delayedThrough
	}
	if !to.After(from) {
		return
	}
	for _, p := range h.present {
		if p.waiting == 0 && !p.left.IsZero() && p.left.Before(to) {
			start := maxTime(p.left, from, time.Time{})
			p.left = p.left.Add(to.Sub(start))
		}
	}
	h.delayedThrough = to
}

// notices is how long the loss of a machine takes to show.
func (h *checkinHints) notices(machine string) time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if p := h.present[machine]; p != nil {
		return p.allowance()
	}
	return machineLossGrace
}

// markAway notes which machines are away. When most are, the trouble is
// likelier this machine's own, and none is.
func (q *Queue) markAway(now time.Time) {
	q.checkinHints.excuseDelay(q.mu.lateFrom, q.mu.lateTo)
	var away, all int
	for id, m := range q.machines {
		if m.away = !m.lost && q.checkinHints.away(id, m.rec.Session, now); m.away {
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
	if m == nil || !m.away || j == nil {
		return false
	}
	if a.StartedAt == nil { // it was to wake there, and hasn't yet
		return j.Checkpoint.Whole()
	}
	// With a copy it goes on whatever the machine's last word was: that its
	// program had ended, say, as everything there was ending.
	if a.CanMove != contract.MoveProgram && !(j.Checkpoint.Whole() && j.Checkpoint.Attempt == a.Ref.Attempt) {
		return false
	}
	since := *a.StartedAt
	if a.LastSave.After(since) {
		since = a.LastSave
	}
	return w.now.Sub(since) < machineLossGrace
}
