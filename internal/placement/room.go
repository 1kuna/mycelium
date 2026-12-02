package placement

import (
	"slices"
	"strings"
	"time"
)

// window is how many clean runs set a work's expected peak: their maximum
// covers the next run 95% of the time (memory v2, constants).
const window = 20

// room is one machine's unclaimed capacity during a pass. Starts debit it at
// once; a stop credits nothing until its release.
type room struct {
	m         *Machine
	ram       float64 // Slack: free less every holder's hold (R1).
	cores     int     // Free cores; ignored when the machine reports none.
	slots     int     // Free slots; ignored when the machine has no limit.
	disk      float64 // Free above the floor on the guarding volume.
	hasDisk   bool
	cards     []*cardRoom
	holders   []*holder
	preparing map[string]bool // The worker's one build turn, by environment.
	fences    []fence
}

type cardRoom struct {
	*Card
	slack     float64
	holders   int
	exclusive bool
}

// holder is a live attempt, or a start made earlier in this pass.
type holder struct {
	job       *Job
	tier      int
	attempt   int
	session   string
	cores     int
	ram       float64 // Commitment: the larger of its expected size and high-water (R1).
	footprint float64
	expected  float64
	cards     map[string]float64 // Commitment per card.
	cardUse   map[string]float64 // Footprint per card.
	start     time.Time          // When it was offered.
	end       time.Time          // Expected end; zero when unknown or already overrun.
	whole     bool
	alone     bool // Cold on unified memory: it holds the machine alone.
	stopping  bool
	stopCause string
	stopFor   string
	pass      bool
}

func newRoom(m *Machine) *room {
	r := &room{m: m, ram: m.RAM.Free, preparing: make(map[string]bool), cores: m.Cores, slots: m.Slots}
	for i := range m.Cards {
		c := &m.Cards[i]
		r.cards = append(r.cards, &cardRoom{Card: c, slack: c.Free})
	}
	if len(m.Disks) > 0 {
		r.disk, r.hasDisk = m.Disks[0].Free-m.Disks[0].Floor, true
	}
	for _, p := range m.Preparing {
		r.cores -= max(1, p.Cores)
		r.preparing[p.Environment] = true
	}
	return r
}

// cold reports work with no measured size on this platform: no clean run and
// no earlier attempt's peak.
func cold(j *Job, platform string) bool {
	s := expectedSize(j, platform)
	return !s.ramKnown && s.prior == 0
}

// hold debits one live attempt from the room.
func (r *room) hold(j *Job, a *Attempt, tier int, now time.Time) {
	key := AttemptKey{j.ID, a.Number}
	use := r.m.RAM.Usage[key]
	h := &holder{job: j, tier: tier, attempt: a.Number, session: a.Session, cores: a.Cores, expected: a.RAM, whole: j.Needs.Exclusive == "host",
		stopping: a.Stopping, stopCause: a.StopCause, stopFor: a.StopFor, start: a.Offered,
		cards: make(map[string]float64), cardUse: make(map[string]float64)}
	if h.start.IsZero() {
		h.start = a.Started
	}
	// Solitary custody: a first accelerator run on unified memory can't be
	// sized beside anything, so nothing joins it until it is measured.
	h.alone = strings.HasSuffix(a.Platform, "/unified") && cold(j, a.Platform)
	if cold(j, a.Platform) {
		// A first run holds all the room it took (R6), but its expected size
		// is only its declared floor: that's what overage is measured from.
		h.expected = max(j.Needs.MinRAM, minimumRAM)
	}
	h.footprint = use.Footprint
	h.ram = max(a.RAM, a.HighWaterRAM, use.HighWater, use.Footprint)
	r.ram -= h.ram - h.footprint
	for _, c := range r.cards {
		if !slices.Contains(a.Devices, c.ID) || c.Unified {
			continue
		}
		u := c.Usage[key]
		commit := max(a.Card, a.HighWaterCard, u.HighWater, u.Footprint)
		c.slack -= commit - u.Footprint
		c.holders++
		c.exclusive = c.exclusive || j.Needs.Exclusive == "device"
		h.cards[c.ID], h.cardUse[c.ID] = commit, u.Footprint
	}
	if took, ok := expectedDuration(j, a.Platform); ok && a.Started.Add(took).After(now) {
		h.end = a.Started.Add(took)
	}
	r.debit(h)
}

func (r *room) debit(h *holder) {
	r.cores -= h.cores
	r.slots--
	r.holders = append(r.holders, h)
}

func (r *room) capped() float64 {
	committed := 0.0
	for _, h := range r.holders {
		committed += h.ram
	}
	return min(r.ram, r.m.RAM.Capacity-committed)
}

// reach is the RAM slack with nothing running.
func (r *room) reach() float64 {
	s := r.ram
	for _, h := range r.holders {
		s += h.ram
	}
	return min(s, r.m.RAM.Capacity)
}

func (r *room) whole() *holder {
	for _, h := range r.holders {
		if h.whole || h.alone {
			return h
		}
	}
	return nil
}

// devices reports whether any holder uses a card other than keep.
func (r *room) devices(keep string) bool {
	return slices.ContainsFunc(r.holders, func(h *holder) bool {
		for id := range h.cards {
			if id != keep {
				return true
			}
		}
		return false
	})
}

func (r *room) value() float64 {
	v := 0.0
	for _, c := range r.m.Cards {
		v += 1000 + c.Capacity
	}
	return v + r.m.RAM.Capacity
}

// save snapshots the room's counters; the returned function restores them.
// Tentative reservations (a move's destination) use it to roll back.
func (r *room) save() func() {
	ram, cores, slots, disk, n := r.ram, r.cores, r.slots, r.disk, len(r.holders)
	type card struct {
		slack     float64
		holders   int
		exclusive bool
	}
	cards := make([]card, len(r.cards))
	for i, c := range r.cards {
		cards[i] = card{c.slack, c.holders, c.exclusive}
	}
	return func() {
		r.ram, r.cores, r.slots, r.disk, r.holders = ram, cores, slots, disk, r.holders[:n]
		for i, c := range r.cards {
			c.slack, c.holders, c.exclusive = cards[i].slack, cards[i].holders, cards[i].exclusive
		}
	}
}

func (m *Machine) platform(backend string, unified bool) string {
	layout := "discrete"
	switch {
	case backend == "cpu":
		layout = "host"
	case unified:
		layout = "unified"
	}
	return strings.Join([]string{m.OS, m.Arch, backend, layout}, "/")
}

// size is a job's expected peak on one platform (memory v2 R5, R6).
type size struct {
	ram, card    float64
	ramKnown     bool
	cardKnown    bool
	prior        float64 // Largest high-water of earlier attempts here.
	duration     time.Duration
	durationKnow bool
}

func expectedSize(j *Job, platform string) size {
	var s size
	runs := 0
	for i := len(j.History) - 1; i >= 0 && runs < window; i-- {
		r := j.History[i]
		if r.Platform != platform {
			continue
		}
		runs++
		s.ram, s.ramKnown = max(s.ram, r.RAM), true
		if r.Card > 0 {
			s.card, s.cardKnown = max(s.card, r.Card), true
		}
		if r.Took > s.duration {
			s.duration = r.Took
		}
		s.durationKnow = true
	}
	// A stop over the expected size raises the next one (R5); a stop within
	// it measured the owners, not the job. A later clean run of this job
	// replaces the raise with what it measured.
	var raise, raiseCard float64
	for _, a := range j.Attempts {
		if a.Live || a.Platform != platform {
			continue
		}
		s.prior = max(s.prior, a.HighWaterRAM)
		switch {
		case a.Ended == "succeeded":
			raise, raiseCard = 0, 0
		case a.Ended == "memory" && a.HighWaterRAM > a.RAM:
			raise = max(raise, 2*max(a.HighWaterRAM, a.RAM))
		}
		if a.Ended == "memory" && a.HighWaterCard > a.Card && a.Card > 0 {
			raiseCard = max(raiseCard, 2*max(a.HighWaterCard, a.Card))
		}
	}
	if raise > 0 {
		s.ram, s.ramKnown = max(s.ram, raise), true
	}
	if raiseCard > 0 {
		s.card, s.cardKnown = max(s.card, raiseCard), true
	}
	if s.ramKnown {
		s.ram = max(s.ram, s.prior)
	}
	return s
}

func expectedDuration(j *Job, platform string) (time.Duration, bool) {
	s := expectedSize(j, platform)
	return s.duration, s.durationKnow
}
