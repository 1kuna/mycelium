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
//
// RAM is the queue's two-arm room (hostMemoryRoom): the live arm is the
// admission reading less every holder's unspent growth, the allowance arm,
// when an allowance is in force, the allowance less every holder's charge.
type room struct {
	m            *Machine
	ram          float64 // The live arm.
	known        bool    // The admission reading exists, and is fresh on a measured route.
	cores        int     // Free cores; ignored when the machine reports none.
	slots        int     // Free slots; ignored when the machine has no limit.
	disk         float64 // Free above the floor on the guarding volume.
	hasDisk      bool
	cards        []*cardRoom
	holders      []*holder
	batchOffered bool // A new payload offer made in this pass.
	fences       []fence
}

type cardRoom struct {
	*Card
	slack     float64
	known     bool
	holders   int
	stopping  int   // Holders stopping or awaiting release: nothing joins until they release.
	tiers     []int // Each holder's tier.
	exclusive bool  // Held whole: nothing joins it.
}

// holder is a live attempt, or a start made earlier in this pass.
type holder struct {
	job       *Job
	execution *Attempt
	prep      *Preparation
	tier      int
	attempt   int
	session   string
	cores     int
	charge    float64 // The charge it started with, frozen.
	ram       float64 // Commitment: the larger of its charge and high-water (R1).
	footprint float64
	expected  float64
	cards     map[string]float64 // Commitment per card.
	cardUse   map[string]float64 // Footprint per card.
	start     time.Time          // When it was offered.
	started   time.Time          // Its start acknowledgement; zero before it.
	stopAt    time.Time
	end       time.Time // Expected end; zero when unknown or already overrun.
	whole     bool
	exclusive bool // It has its cards to itself.
	alone     bool // Cold on unified memory: it holds the machine alone.
	stopping  bool
	overdue   bool
	stopCause string
	stopFor   string
	pass      bool

	buildDemand *Job // A waiting job whose rank the preparation inherits.
}

func (h *holder) preparationLaunch() string {
	if h.prep != nil {
		return h.prep.Launch
	}
	return ""
}

// admits is the pool's admission reading: the sample on a measured route,
// where a stale sample admits nothing, and the host's own reading elsewhere.
func (pl *Pool) admits() (float64, bool) {
	switch {
	case pl.Unknown || pl.Measured && pl.Stale:
		return 0, false
	case !pl.Measured && pl.Reading != nil:
		return *pl.Reading, true
	}
	return pl.Free, true
}

func newRoom(m *Machine) *room {
	r := &room{m: m, cores: m.Cores - m.OccupiedCores, slots: m.Slots - m.OccupiedSlots}
	r.ram, r.known = m.RAM.admits()
	for i := range m.Cards {
		c := &cardRoom{Card: &m.Cards[i]}
		c.slack, c.known = c.admits()
		if c.Unified {
			c.slack, c.known = 1, true // Unified cards spend RAM, while card custody still applies.
		}
		r.cards = append(r.cards, c)
	}
	// Card order is the cards' IDs, never the inventory's.
	slices.SortFunc(r.cards, func(a, b *cardRoom) int { return strings.Compare(a.ID, b.ID) })
	if len(m.Disks) > 0 {
		r.disk, r.hasDisk = m.Disks[0].Free-m.Disks[0].Floor, true
	}
	return r
}

func (r *room) holdPreparation(j *Job, prep *Preparation, tier int, planned bool) {
	h := &holder{job: j, prep: prep, tier: tier, cores: max(1, prep.Cores), session: r.m.Session,
		start: prep.Started, started: prep.Started, whole: prep.Whole, stopAt: prep.StopDeadline,
		stopFor: prep.StopFor, stopping: prep.Stopping, overdue: prep.StopOverdue, pass: planned}
	if prep.Device != "" {
		h.cards, h.exclusive = map[string]float64{prep.Device: 0}, true
		for _, c := range r.cards {
			if c.ID == prep.Device {
				c.join(0, tier, true)
			}
		}
	}
	r.debit(h)
}

// cold reports work with no measured size on this platform: no clean run and
// no earlier attempt's peak.
func cold(j *Job, platform string, cards int) bool {
	s := expectedSize(j, platform, cards)
	return !s.ramKnown && s.prior == 0
}

// hold debits one live attempt from the room. Only the current worker
// session's sample can describe an attempt.
func (r *room) hold(j *Job, a *Attempt, tier int, now time.Time) {
	key := AttemptKey{j.ID, a.Number}
	current := a.Session == r.m.Session
	var use Usage
	if current {
		use = r.m.RAM.Usage[key]
	}
	h := &holder{job: j, execution: a, stopAt: a.StopDeadline, tier: tier, attempt: a.Number, session: a.Session, cores: a.Cores, charge: a.RAM, expected: a.RAM,
		whole: j.Needs.Exclusive == "host", stopping: a.Stopping, overdue: a.StopOverdue, stopCause: a.StopCause, stopFor: a.StopFor,
		start: a.Offered, started: a.Started, cards: make(map[string]float64), cardUse: make(map[string]float64)}
	if h.start.IsZero() {
		h.start = a.Started
	}
	// Solitary custody (poolCustodyConflicts): a first CUDA run on unified
	// memory, or an offer at the 64 KiB floor on a measured Mac, can't be
	// sized beside anything, so nothing joins it until it is measured.
	h.alone = cold(j, a.Platform, len(a.Devices)) && (strings.HasSuffix(a.Platform, "/cuda/unified") || a.Measured && r.m.OS == "darwin" && a.RAM <= minimumRAM)
	if a.Solitary != nil {
		h.alone = *a.Solitary
	}
	if cold(j, a.Platform, len(a.Devices)) {
		// A first run holds all the room it took (R6), but its expected size
		// is only its declared floor: that's what overage is measured from.
		h.expected = max(j.Needs.MinRAM, minimumRAM)
	}
	h.footprint = use.Footprint
	h.ram = max(a.RAM, a.HighWaterRAM, use.HighWater, use.Footprint)
	r.ram -= h.ram - h.footprint
	whole := holdsCardsWhole(j, a.Platform, len(a.Devices), a.Measured)
	for _, c := range r.cards {
		if !slices.Contains(a.Devices, c.ID) {
			continue
		}
		var u Usage
		if current {
			u = c.Usage[key]
		}
		commit := max(a.Card, a.HighWaterCard, u.HighWater, u.Footprint)
		if c.Declared {
			u.Footprint = 0 // A fixed budget already includes resident custody.
		}
		if c.Unified {
			commit, u.Footprint = 0, 0
		}
		c.join(commit-u.Footprint, tier, whole)
		if a.Stopping {
			c.stopping++
		}
		h.exclusive = whole
		h.cards[c.ID], h.cardUse[c.ID] = commit, u.Footprint
	}
	// Only a started attempt's measured duration ends it (poolHolderEnd).
	if took, ok := expectedDuration(j, a.Platform, len(a.Devices)); ok && !a.Stopping && !a.Started.IsZero() && a.Started.Add(took).After(now) {
		h.end = a.Started.Add(took)
	}
	r.debit(h)
}

// join adds a holder to the card: the room it still takes there, its tier
// (tier isolation) and whether it holds the card whole.
func (c *cardRoom) join(slack float64, tier int, whole bool) {
	c.slack -= slack
	c.holders++
	c.tiers = append(c.tiers, tier)
	c.exclusive = c.exclusive || whole
}

// holdsCardsWhole is the queue's card custody (sharesDevice): a
// device-exclusive job, a first run with no card size, and a multi-card group
// not offered from measurements each hold their cards alone.
func holdsCardsWhole(j *Job, platform string, cards int, measured bool) bool {
	return j.Needs.Exclusive == "device" || !strings.HasSuffix(platform, "/unified") && !expectedSize(j, platform, cards).cardKnown || cards > 1 && !measured
}

func (r *room) debit(h *holder) {
	r.cores -= h.cores
	if h.prep == nil {
		r.slots--
	}
	r.holders = append(r.holders, h)
}

func (r *room) committed() float64 {
	c := 0.0
	for _, h := range r.holders {
		c += h.ram
	}
	return c
}

// capped is the RAM room now: the live arm, within the allowance arm when an
// allowance is in force.
func (r *room) capped() float64 {
	if a := r.m.RAM.Allowance; a > 0 || r.m.RAM.AllowanceActive {
		return min(r.ram, a-r.m.RAM.OutsideCommitment-r.committed())
	}
	return r.ram
}

// reach is the RAM room with nothing running.
func (r *room) reach() float64 {
	s := r.ram + r.committed()
	if a := r.m.RAM.Allowance; a > 0 || r.m.RAM.AllowanceActive {
		return min(s, a-r.m.RAM.OutsideCommitment)
	}
	return s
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

// save snapshots the room's counters; the returned function restores them.
// Tentative reservations (a move's destination) use it to roll back.
func (r *room) save() func() {
	ram, cores, slots, disk, n, offered := r.ram, r.cores, r.slots, r.disk, len(r.holders), r.batchOffered
	type card struct {
		slack     float64
		holders   int
		tiers     int
		exclusive bool
	}
	cards := make([]card, len(r.cards))
	for i, c := range r.cards {
		cards[i] = card{c.slack, c.holders, len(c.tiers), c.exclusive}
	}
	return func() {
		r.ram, r.cores, r.slots, r.disk, r.holders, r.batchOffered = ram, cores, slots, disk, r.holders[:n], offered
		for i, c := range r.cards {
			c.slack, c.holders, c.tiers, c.exclusive = cards[i].slack, cards[i].holders, c.tiers[:cards[i].tiers], cards[i].exclusive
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
	evidence     string
	ramKnown     bool
	cardKnown    bool
	prior        float64 // Largest high-water of earlier attempts here.
	raisedFrom   float64 // R5: what a raise that sets ram doubled, its peak or the old E.
	whole        bool    // R5: the raise passed the largest pool; ram is what it reached.
	duration     time.Duration
	durationKnow bool
}

// sizing is the platform a size is learned on: OS, backend and memory
// layout (the queue's memoryPlatform). Architecture doesn't change a peak.
func sizing(platform string) string {
	if p := strings.Split(platform, "/"); len(p) == 4 {
		return p[0] + "/" + p[2] + "/" + p[3]
	}
	return platform
}

func expectedSize(j *Job, platform string, cards int) size {
	var s size
	var floorRAM, floorCard float64
	key, count := sizing(platform), max(1, cards)
	window := func(runs []Run) {
		n := 0
		for i := len(runs) - 1; i >= 0; i-- {
			r := runs[i]
			if sizing(r.Platform) != key || max(1, r.Cards) != count {
				continue
			}
			if r.RAMFloor > 0 || r.CardFloor > 0 {
				floorRAM, floorCard = max(floorRAM, r.RAMFloor), max(floorCard, r.CardFloor)
				continue
			}
			// The duration is the last measured one (the queue's
			// lastAcceptedSeconds); a run without one teaches none.
			if !j.Unbounded && !s.durationKnow && r.Took > 0 {
				s.duration, s.durationKnow = r.Took, true
			}
			if n++; n > window {
				continue
			}
			s.ram, s.ramKnown = max(s.ram, r.RAM), true
			if r.Card > 0 {
				s.card, s.cardKnown = max(s.card, r.Card), true
			}
		}
	}
	// R6: the exact work's runs, else its family's on this platform.
	window(j.History)
	if s.ramKnown {
		s.evidence = "exact"
	} else {
		duration, known := s.duration, s.durationKnow
		window(j.FamilyRuns)
		if s.ramKnown {
			s.evidence = "family"
		}
		s.duration, s.durationKnow = duration, known
	}
	// A stop over the expected size raises the next one (R5); a stop within
	// it measured the owners, not the job. A later clean run of this job
	// replaces the raise with what it measured.
	var raise, raiseCard float64
	for _, a := range j.Attempts {
		if a.Live || sizing(a.Platform) != key || max(1, len(a.Devices)) != count {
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
	old := s.ram
	if raise = max(raise, floorRAM); raise > 0 {
		s.evidence = "exact"
		s.ram, s.ramKnown = max(s.ram, raise), true
	}
	if raiseCard = max(raiseCard, floorCard); raiseCard > 0 {
		s.card, s.cardKnown = max(s.card, raiseCard), true
	}
	if s.ramKnown {
		s.ram = max(s.ram, s.prior)
	}
	if raise > 0 && s.ram == raise {
		s.raisedFrom = max(raise/2, old)
	}
	return s
}

// median is the queue's memoryMedian.
func median(v []float64) float64 {
	s := slices.Clone(v)
	slices.Sort(s)
	n := len(s)
	if n%2 == 1 {
		return s[n/2]
	}
	return (s[n/2-1] + s[n/2]) / 2
}

func expectedDuration(j *Job, platform string, cards int) (time.Duration, bool) {
	s := expectedSize(j, platform, cards)
	return s.duration, s.durationKnow
}
