package myce

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/internal/placement"
)

// IdleReport is the per-slot ledger over its window.
type IdleReport struct {
	Slots   *UtilizationReport `json:"slots,omitempty"`
	Since   time.Time          `json:"since"`
	Through time.Time          `json:"through"`
}

type idleCapture struct {
	index    *publishedReadIndex
	revision uint64
}

type slotEvidence struct {
	State  string
	Reason AdmissionPredicate
}

type idleObservation struct {
	slotEvidence
	validUntil     time.Time
	inventoryUntil time.Time
	slot           SlotRefusal
}

var synchronousIdleHistoryDefault bool

type idleHistory struct {
	captureMu sync.Mutex
	latest    uint64
	pending   idleCapture
	done      chan struct{}
	stopped   bool

	mu       sync.Mutex
	previous map[idleSeries]idleObservation
	at       time.Time
	revision uint64
	since    map[idleSeries]time.Time // When each slot's current evidence began.
	hours    map[idleSeries]map[int64]map[idleSpan]float64
	dirty    bool

	path    string
	flushMu sync.Mutex
}

// A replaceable mailbox bounds speculative projection under pressure. A
// displaced commit is detected by revision and produces an unknown span.
func (q *Queue) offerIdleCapture(c idleCapture) {
	h := &q.idleHistory
	h.captureMu.Lock()
	if h.stopped || c.revision <= h.latest {
		h.captureMu.Unlock()
		return
	}
	h.latest, h.pending = c.revision, c
	done := h.done
	if done == nil {
		done = make(chan struct{})
		h.done = done
		// Deterministic queue fixtures use synchronous idle evidence.
		// Fleet check-ins schedule the projection in the background.
		if synchronousIdleHistoryDefault {
			h.captureMu.Unlock()
			h.build()
			return
		}
		go h.build()
	}
	h.captureMu.Unlock()
	if synchronousIdleHistoryDefault {
		<-done
	}
}

func (h *idleHistory) build() {
	for {
		h.captureMu.Lock()
		c := h.pending
		h.pending = idleCapture{}
		if c.index == nil {
			close(h.done)
			h.done = nil
			h.captureMu.Unlock()
			return
		}
		h.captureMu.Unlock()

		at := c.index.capture.source.clock.Now()
		next, err := projectIdleCapture(c, at)
		h.mu.Lock()
		h.observe(c.revision, at, next, err == nil)
		h.mu.Unlock()
	}
}

func projectIdleCapture(c idleCapture, at time.Time) (map[idleSeries]idleObservation, error) {
	ctx := context.Background()
	source, err := c.index.capture.detachedQueue(ctx, at, func(g *readGeneration) (state, error) { return g.live(ctx) })
	if err != nil {
		return nil, err
	}
	return source.idleObservations(at), nil
}

// idleObservations reads each slot's demand from the plan: a ready or paused
// job uses a slot when the plan doesn't rule its machine out for the job and
// the job runs on that slot. A job the plan starts elsewhere doesn't. Its
// reason there is the slot's refusal: its plan reason on the machine, its
// own wait when it fits there, or its offer there awaiting the worker's next
// check-in.
func (q *Queue) idleObservations(now time.Time) map[idleSeries]idleObservation {
	plan, facts := q.placementPlan()
	needs := make(map[string]placement.Needs, len(facts.snapshot.Jobs))
	for _, j := range facts.snapshot.Jobs {
		needs[j.ID] = j.Needs
	}
	starts := make(map[string]placement.Start, len(plan.Starts))
	for _, st := range plan.Starts {
		starts[st.Job] = st
	}
	var demand []*Job
	for id := range plan.Here {
		if j := q.s.Jobs[id]; j != nil && (j.State == "queued" || j.State == "paused" && j.Pause != nil) && !expired(j.Spec.GiveUpAt, now) {
			demand = append(demand, j)
		}
	}
	slices.SortFunc(demand, func(a, b *Job) int { return strings.Compare(a.ID, b.ID) })
	result := make(map[idleSeries]idleObservation, len(q.s.Machines))
	for _, id := range slices.Sorted(maps.Keys(q.s.Machines)) {
		m := q.s.Machines[id]
		if m.Replacement != nil {
			continue
		}
		until := m.LastSeen.Add(q.machineLossTimeout(m.ID))
		fresh := !q.unreported[m.ID] && now.Before(until) && q.workerFresh(m, now)
		for _, t := range q.machineTargets(m) {
			var slot []slotDemand
			for _, j := range demand {
				why := plan.Here[j.ID][m.ID]
				// A host without per-card inventory is one slot for all its work.
				uses := needs[j.ID].Uses(t.GPU, t.Device) || m.Devices == nil && needs[j.ID].Uses("cpu", "")
				if why.Rules() || !uses {
					continue
				}
				if st, ok := starts[j.ID]; ok {
					if !startsOn(st, m, t) {
						continue
					}
					why = placement.Reason{Kind: placement.StartingSoon, Code: "starting", Machine: m.ID,
						Owner: placement.OwnerMycelium, Clears: "the worker takes the offer", By: q.reportBy(m)}
				} else if why.Kind == "" {
					why = plan.Waiting[j.ID]
				}
				slot = append(slot, slotDemand{j, why})
			}
			result[slotIdleSeries(t)] = q.observeSlot(m, t, slot, fresh, until)
		}
	}
	return result
}

// detectIdleDefects alerts on each slot idle while work waits under a defect
// that survived a pass after its machine's next fresh check-in: the slot's
// span began before the machine's latest check-in, and an observation taken
// after that check-in still shows it (#2847).
func (q *Queue) detectIdleDefects() {
	h := &q.idleHistory
	type slot struct {
		series idleSeries
		reason AdmissionPredicate
		since  time.Time
	}
	var defects []slot
	h.mu.Lock()
	at := h.at
	for series, e := range h.previous {
		if e.State == cardIdleWorkWaiting && e.slot.Defect != "" {
			defects = append(defects, slot{series, e.Reason, h.since[series]})
		}
	}
	h.mu.Unlock()
	slices.SortFunc(defects, func(a, b slot) int { return strings.Compare(string(a.series), string(b.series)) })
	seen := map[string]bool{}
	for _, d := range defects {
		var id IdleSlotIdentity
		if json.Unmarshal([]byte(d.series), &id) != nil {
			continue
		}
		m := q.s.Machines[id.Machine]
		if m == nil {
			continue
		}
		key := "idle-defect/" + id.Machine + "/" + id.Device
		seen[key] = true
		q.observeCurrentHealth(key, d.since.Before(m.LastSeen) && !at.Before(m.LastSeen),
			HealthAlert{Kind: "idle_while_waiting", Host: id.Host, Device: id.Device, Reason: string(d.reason)})
	}
	for _, key := range slices.Sorted(maps.Keys(q.s.Health.Conditions)) {
		if strings.HasPrefix(key, "idle-defect/") && !seen[key] {
			q.observeCurrentHealth(key, false, HealthAlert{})
		}
	}
}

// startsOn reports whether the start takes the slot t of machine m: its one
// slot, its CPU pool for a start without cards, or one of its cards.
func startsOn(st placement.Start, m, t *Machine) bool {
	switch {
	case st.Machine != m.ID:
		return false
	case m.Devices == nil:
		return true
	case t.GPU == "cpu":
		return len(st.Devices) == 0
	}
	return slices.Contains(st.Devices, t.Device)
}

func (e *idleObservation) expire(at time.Time) {
	if e.validUntil.IsZero() || at.Before(e.validUntil) {
		e.validUntil = at
	}
}

func (h *idleHistory) observe(revision uint64, at time.Time, next map[idleSeries]idleObservation, valid bool) {
	displaced := !valid || revision != h.revision+1
	for series, old := range h.previous {
		if at.After(h.at) {
			stop, gap := at, idleStaleInventory
			if displaced {
				stop, gap = h.at, idleDisplacedCapture
			} else if !old.validUntil.IsZero() {
				stop = minTime(stop, old.validUntil)
			}
			h.extend(series, h.at, stop, old)
			from := maxTime(h.at, stop)
			if !displaced && !old.inventoryUntil.IsZero() && from.Before(old.inventoryUntil) {
				cut := minTime(at, old.inventoryUntil)
				h.extend(series, from, cut, unknownIdleObservation(idleMissingReport))
				from = cut
			}
			h.extend(series, from, at, unknownIdleObservation(gap))
		}
	}
	if !valid {
		next = maps.Clone(h.previous)
		for series := range next {
			next[series] = unknownIdleObservation(idleDisplacedCapture)
		}
	}
	since := make(map[idleSeries]time.Time, len(next))
	for series, e := range next {
		if old, ok := h.previous[series]; ok && old.slotEvidence == e.slotEvidence && old.slot == e.slot {
			since[series] = h.since[series]
		} else {
			since[series] = at
		}
	}
	h.previous, h.at, h.revision, h.since = next, maxTime(h.at, at), revision, since
}

func unknownIdleObservation(reason string) idleObservation {
	return idleObservation{slotEvidence: slotEvidence{State: cardUnknown, Reason: AdmissionPredicate(reason)}}
}

// extend counts the span from start to end in each hour it covers.
func (h *idleHistory) extend(series idleSeries, start, end time.Time, e idleObservation) {
	span := idleSpan{e.State, string(e.Reason), e.slot.Activity, e.slot.Defect}
	for start.Before(end) {
		hour := start.Truncate(time.Hour)
		stop := minTime(end, hour.Add(time.Hour))
		h.add(series, hour.Unix(), span, stop.Sub(start).Seconds())
		start = stop
	}
}
