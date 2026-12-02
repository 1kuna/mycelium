package myce

import (
	"cmp"
	"fmt"
	"slices"
	"time"

	"mycelium/internal/planner"
)

// A card's head is the highest-ranked job waiting for that card: it fits
// none of its host's cards now, and this card is the first to fit it once
// holders with recorded durations release. Lower-ranked work that would
// still hold the card then, without leaving the head its room, takes another
// card or waits. Work that ends first or fits beside the head still starts
// (MY-70). With no known release there is no start to protect, and placement
// is unchanged.
type cardHead struct {
	job   *Job      // sized for this card
	start time.Time // when the head is expected to fit
	room  Machine   // the card at start
}

// cardForecast is one card after each recorded release: rooms[i] is the card
// once its holders up to i release, at ends[i].
type cardForecast struct {
	card  *Machine
	rooms []Machine
	ends  []time.Time
}

func (q *Queue) cardHeadFor(m *Machine, scan *placementScan) *cardHead {
	key := targetKey(m)
	if h, ok := scan.cardHeads[key]; ok {
		return h
	}
	if scan.cardHeads == nil {
		scan.cardHeads = make(map[string]*cardHead)
	}
	scan.cardHeads[key] = nil
	for k, h := range q.findCardHeads(m) {
		scan.cardHeads[k] = h
	}
	return scan.cardHeads[key]
}

func discreteCard(m *Machine) bool {
	return m.GPU != "cpu" && m.Devices != nil && m.Device != "" && !m.UnifiedMemory && len(m.groupMembers) == 0
}

// findCardHeads settles the heads of every discrete card on m's host that
// shares m's backend.
func (q *Queue) findCardHeads(m *Machine) map[string]*cardHead {
	owner := q.s.Machines[m.ID]
	if owner == nil || !discreteCard(m) {
		return nil
	}
	var cards []*Machine
	forecasts := map[string]*cardForecast{}
	for _, card := range q.machineTargets(owner) {
		if discreteCard(card) && card.GPU == m.GPU {
			cards = append(cards, card)
			if f := q.cardForecast(card); f != nil {
				forecasts[targetKey(card)] = f
			}
		}
	}
	if len(forecasts) == 0 {
		return nil
	}
	var waiting []*Job
	for _, j := range q.liveJobs() {
		if j.State == "queued" && !cancelled(j) && !jobPaused(j) && dependencyReady(j) && backfillFiniteExecution(j) && !j.Spec.Needs.cpuOnly() {
			waiting = append(waiting, j)
		}
	}
	// Highest rank first. Equal ranks keep their planner order below.
	slices.SortFunc(waiting, func(a, b *Job) int {
		return cmp.Or(q.comparePriority(a.Spec, b.Spec), cmp.Compare(q.weight(b.Spec.Project), q.weight(a.Spec.Project)), cmp.Compare(a.ID, b.ID))
	})
	heads := map[string]*cardHead{}
	for _, j := range waiting {
		settled := true
		for key := range forecasts {
			if h := heads[key]; h == nil || !q.outranks(h.job.Spec, j.Spec) {
				settled = false
			}
		}
		if settled {
			break
		}
		key, h := q.firstCardFor(j, cards, forecasts)
		if h == nil {
			continue
		}
		card := forecasts[key].card
		if current := heads[key]; current == nil || !q.outranks(current.job.Spec, h.job.Spec) && q.plannerPrecedes(h.job, current.job, card) {
			heads[key] = h
		}
	}
	return heads
}

func (q *Queue) cardForecast(card *Machine) *cardForecast {
	now := q.clock.Now()
	type holder struct {
		j   *Job
		end time.Time
	}
	var holders []holder
	for _, j := range q.liveJobs() {
		if !batchReservesCapacity(j) || !batchOnTarget(j, card) {
			continue
		}
		// A holder without a recorded duration never releases in this
		// forecast; heads it keeps waiting have no known start.
		if end := q.poolHolderEnd(j, now); !end.IsZero() {
			if end.Before(now) {
				end = now
			}
			holders = append(holders, holder{j, end})
		}
	}
	if len(holders) == 0 {
		return nil
	}
	slices.SortStableFunc(holders, func(a, b holder) int { return a.end.Compare(b.end) })
	f := &cardForecast{card: card}
	released := make([]*Job, 0, len(holders))
	for _, h := range holders {
		released = append(released, h.j)
		f.rooms, f.ends = append(f.rooms, q.drainProjection(card, released)), append(f.ends, h.end)
	}
	return f
}

// firstCardFor returns the card j would start on first when it fits none of
// them now, if a recorded release decides it and j could start then.
func (q *Queue) firstCardFor(j *Job, cards []*Machine, forecasts map[string]*cardForecast) (string, *cardHead) {
	var key string
	var first *cardHead
	for _, card := range cards {
		if !q.placementAllowed(j, card) || !deviceAllowed(j, card) {
			continue
		}
		f := forecasts[targetKey(card)]
		for _, c := range q.memoryCandidates(j, card) {
			if q.fits(c, card, card.FreeMemoryGB) {
				return "", nil // It starts now.
			}
			if f == nil {
				continue
			}
			for i := range f.rooms {
				if first != nil && !f.ends[i].Before(first.start) {
					break
				}
				if q.fits(c, &f.rooms[i], f.rooms[i].FreeMemoryGB) {
					key, first = targetKey(card), &cardHead{job: c, start: f.ends[i], room: f.rooms[i]}
					break
				}
			}
		}
	}
	if first == nil {
		return "", nil
	}
	card := forecasts[key].card
	if !environmentReady(first.job, card) || q.capReasonFor(first.job, card) != "" || !q.checkpointReady(first.job, card) ||
		q.offerPolicyHold(first.job, card) != nil {
		return "", nil
	}
	return key, first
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
