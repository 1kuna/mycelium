package myce

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"mycelium/internal/planner"
)

// A card's head is a queued job that can start on no target now and would
// start first on this card once its holders release it. Heads take cards in
// rank order, one card each. Lower-ranked work that would still hold the card
// at the head's start, without leaving the head its room, takes another card
// or waits. Work that ends first or fits beside the head still starts (MY-70).
//
// A release is known only from a holder's recorded duration, and only until
// the holder outruns it: after that nothing says when the card frees. Such a
// holder, like one with no recorded duration, never releases in the forecast.
// A head that needs it gone has no known start and reserves nothing.
type cardHead struct {
	job   *Job      // sized for this card
	start time.Time // when the head is expected to start
	room  Machine   // the card at start
}

// cardRelease is a card after one known release: its room and the holders
// still on it.
type cardRelease struct {
	at        time.Time
	room      Machine
	remaining []*Job
}

type cardForecast struct {
	card     *Machine
	releases []cardRelease
}

func (q *Queue) cardHeadFor(m *Machine, scan *placementScan) *cardHead {
	if scan.cardHeads == nil {
		scan.cardHeads = q.findCardHeads(scan)
	}
	return scan.cardHeads[targetKey(m)]
}

func discreteCard(m *Machine) bool {
	return m.GPU != "cpu" && m.Devices != nil && m.Device != "" && !m.UnifiedMemory && len(m.groupMembers) == 0
}

// findCardHeads settles every discrete card's head across the fleet.
func (q *Queue) findCardHeads(scan *placementScan) map[string]*cardHead {
	heads := map[string]*cardHead{}
	now := q.clock.Now()
	live := q.placementLiveness(scan)
	holders := map[string][]*Job{}
	for _, j := range q.liveJobs() {
		if batchReservesCapacity(j) && !j.Spec.Needs.cpuOnly() {
			holders[j.Machine] = append(holders[j.Machine], j)
		}
	}
	var cards []*cardForecast
	for _, m := range scan.machines {
		if live[m.ID] && discreteCard(m) {
			if f := q.cardForecast(m, holders[m.ID], now); f != nil {
				cards = append(cards, f)
			}
		}
	}
	if len(cards) == 0 {
		return heads
	}
	if q.memoryPlanning == nil {
		if scan.memory == nil {
			scan.memory = newMemoryPlanningCache()
		}
		q.memoryPlanning = scan.memory
		defer func() { q.memoryPlanning = nil }()
	}
	var waiting []*Job
	for _, j := range q.liveJobs() {
		if j.State == "queued" && !cancelled(j) && !jobPaused(j) && dependencyReady(j) && backfillFiniteExecution(j) && !j.Spec.Needs.cpuOnly() {
			waiting = append(waiting, j)
		}
	}
	// Highest rank first, so each card goes to the highest-ranked job that
	// would start on it first. Equal ranks keep a stable order.
	slices.SortFunc(waiting, func(a, b *Job) int {
		return cmp.Or(q.comparePriority(a.Spec, b.Spec), cmp.Compare(q.weight(b.Spec.Project), q.weight(a.Spec.Project)), cmp.Compare(a.ID, b.ID))
	})
	for _, j := range waiting {
		if len(heads) == len(cards) {
			break
		}
		key, h := q.firstCardFor(j, cards, heads)
		if h != nil && !q.startsNow(j, scan) {
			heads[key] = h
		}
	}
	return heads
}

func (q *Queue) cardForecast(card *Machine, hostHolders []*Job, now time.Time) *cardForecast {
	type timed struct {
		j   *Job
		end time.Time
	}
	var ends []timed
	var stay []*Job
	for _, j := range hostHolders {
		if !batchOnTarget(j, card) {
			continue
		}
		if end := q.poolHolderEnd(j, now); end.After(now) {
			ends = append(ends, timed{j, end})
		} else {
			stay = append(stay, j) // No recorded duration, or overrun it.
		}
	}
	if len(ends) == 0 {
		return nil
	}
	slices.SortStableFunc(ends, func(a, b timed) int { return a.end.Compare(b.end) })
	f := &cardForecast{card: card}
	released := make([]*Job, 0, len(ends))
	for i, e := range ends {
		released = append(released, e.j)
		remaining := slices.Clone(stay)
		for _, later := range ends[i+1:] {
			remaining = append(remaining, later.j)
		}
		f.releases = append(f.releases, cardRelease{at: e.end, room: q.drainProjection(card, released), remaining: remaining})
	}
	return f
}

// firstCardFor returns the unclaimed card j would start on first, once a
// known release leaves it room and custody j can join.
func (q *Queue) firstCardFor(j *Job, cards []*cardForecast, heads map[string]*cardHead) (string, *cardHead) {
	var key string
	var first *cardHead
	for _, f := range cards {
		card := f.card
		if heads[targetKey(card)] != nil || !q.placementAllowed(j, card) || !q.preemptionPlacementAllows(j, card) ||
			!deviceAllowed(j, card) || !q.checkpointReady(j, card) {
			continue
		}
		for _, c := range q.memoryCandidates(j, card) {
			if !environmentReady(c, card) || q.capReasonFor(c, card) != "" {
				continue
			}
			for _, r := range f.releases {
				if first != nil && !r.at.Before(first.start) {
					break
				}
				if q.fits(c, &r.room, r.room.FreeMemoryGB) && q.joinsCardHolders(c, card, r.remaining) {
					key, first = targetKey(card), &cardHead{job: c, start: r.at, room: r.room}
					break
				}
			}
		}
	}
	return key, first
}

// startsNow reports whether j has a target it could be offered on now.
func (q *Queue) startsNow(j *Job, scan *placementScan) bool {
	for _, m := range scan.machines {
		if !q.placementAllowed(j, m) || !q.preemptionPlacementAllows(j, m) || !q.checkpointReady(j, m) {
			continue
		}
		for _, c := range q.memoryCandidates(j, m) {
			if environmentReady(c, m) && q.capReasonFor(c, m) == "" && q.immediateProjectionFits(c, m, scan) {
				return true
			}
		}
	}
	return false
}

// joinsCardHolders applies the co-tenant rules of deviceCoTenants to the
// holders still on the card after a release.
func (q *Queue) joinsCardHolders(j *Job, card *Machine, holders []*Job) bool {
	if len(holders) == 0 {
		return true
	}
	if !sharesDevice(j, card.GPU) {
		return false
	}
	for _, h := range holders {
		tier := q.comparePriority(h.Spec, j.Spec)
		if !sharesDevice(h, card.GPU) || tier < 0 || isolatesDeviceTiers(card) && tier != 0 {
			return false
		}
	}
	return true
}

// cardHeadWait is the wait for lower-ranked candidate j on target m, which
// is one card or a group of cards, when one of those cards has a head j
// would keep waiting.
func (q *Queue) cardHeadWait(j *Job, m *Machine, scan *placementScan) planner.Reason {
	cards, share := []*Machine{m}, j.Spec.Needs.MemoryGB
	if len(m.groupMembers) > 0 {
		cards, share = m.groupMembers, share/float64(len(m.groupMembers))
	}
	for _, card := range cards {
		h := q.cardHeadFor(card, scan)
		if h == nil || h.job.ID == j.ID || !q.outranks(h.job.Spec, j.Spec) ||
			q.finishesBeforeDrain(j, card, &h.start) || q.fitsBesideCardHead(j, share, card, h) {
			continue
		}
		return planner.Reason{Kind: planner.StartingSoon, Code: "backfill_reservation",
			Detail: fmt.Sprintf("waiting for card %s capacity reserved for job %s", card.Device, h.job.ID)}
	}
	return planner.Reason{}
}

func (q *Queue) fitsBesideCardHead(j *Job, share float64, card *Machine, h *cardHead) bool {
	if !sharesDevice(j, card.GPU) || !sharesDevice(h.job, card.GPU) ||
		isolatesDeviceTiers(card) && q.comparePriority(j.Spec, h.job.Spec) != 0 {
		return false
	}
	room := h.room
	room.FreeMemoryGB -= share
	return q.fits(h.job, &room, room.FreeMemoryGB)
}
