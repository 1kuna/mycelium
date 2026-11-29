package myce

import (
	"math"
	"time"
)

const firstOwnersWindow = 24 * time.Hour

// Checkpoint proof every 30s to bound lost observation time after a crash
// without staging all memory evidence and writing the owners row on each ping.
const ownersProofCheckpoint = 30 * time.Second

type memoryOwnersHold struct {
	PeakGB       float64
	Window       time.Duration
	BelowSince   time.Time // Effective start, shifted forward by unproven time.
	BelowThrough time.Time `json:",omitzero"`
	LapsedAt     time.Time
	LapsedPeakGB float64 `json:",omitempty"`
}

func ownersKey(m *Machine, pool string) memoryEvidenceKey {
	return memoryEvidenceKey{Family: identityHash(hostID(m)), Pool: pool}
}

func (e *memoryEvidence) writeOwners(key memoryEvidenceKey, hold memoryOwnersHold) {
	e.owners[key] = hold
	e.write(memoryEvidenceRowKey{kind: "projection", key: key}, hold)
}

func (h memoryOwnersHold) clearProof() memoryOwnersHold {
	h.BelowSince, h.BelowThrough = time.Time{}, time.Time{}
	return h
}

func (h memoryOwnersHold) stopped(now time.Time, s *memoryStopSample) memoryOwnersHold {
	if h.PeakGB == 0 {
		if h.recentLapse(now) {
			h.Window *= 2
		} else {
			h.Window = firstOwnersWindow
		}
	}
	if s.OwnersPeakGB > h.PeakGB || s.OwnersGB >= h.PeakGB {
		h = h.clearProof()
	}
	h.PeakGB = max(h.PeakGB, s.OwnersPeakGB)
	if s.OwnersGB < h.PeakGB && h.BelowSince.IsZero() {
		h.BelowSince, h.BelowThrough = now, now
	}
	return h
}

func (h memoryOwnersHold) recentLapse(now time.Time) bool {
	return h.Window > 0 && !h.LapsedAt.IsZero() && !now.Before(h.LapsedAt) && now.Sub(h.LapsedAt) < h.Window
}

func (h memoryOwnersHold) observeBelow(now, previous time.Time, continuous bool) memoryOwnersHold {
	if h.BelowSince.IsZero() {
		h.BelowSince, h.BelowThrough = now, now
		return h
	}
	through := maxTime(h.BelowSince, maxTime(h.BelowThrough, previous))
	if !now.After(through) {
		return h
	}
	if !continuous {
		h.BelowSince = h.BelowSince.Add(now.Sub(through))
	}
	if now.Sub(h.BelowSince) >= h.Window {
		h.LapsedAt, h.LapsedPeakGB, h.PeakGB = now, h.PeakGB, 0
		return h.clearProof()
	}
	if !continuous || now.Sub(h.BelowThrough) >= ownersProofCheckpoint {
		h.BelowThrough = now
	}
	return h
}

// RAM evidence is from one accepted check-in, with age translated into the
// queue's clock. Physical use bounds attribution from above even when some
// attempt footprints are missing.
type ramOwnersSample struct {
	at, belowThrough time.Time
	maxAge           time.Duration
	total, keep      float64
	used, owners     float64
	physical, exact  bool
}

func ramOwnersReading(m *Machine, pool *MemoryShadowPool) ramOwnersSample {
	var s ramOwnersSample
	o := m.MemoryObservation
	if (o == nil || !o.AttributionUnknown) && pool != nil && pool.ReachGB != nil && validRate(pool.OwnersGB) {
		s.exact, s.owners = true, pool.OwnersGB
	}
	if !m.HostMemoryMeasured || m.HostMemoryError != "" {
		return s
	}
	raw := math.Inf(1)
	if m.CapabilityProfile != nil {
		s.total = float64(m.CapabilityProfile.SystemMemoryBytes) / (1 << 30)
	}
	if validHostMemoryObservation(o) {
		s.total, s.keep, raw = o.TotalGB, o.ReserveGB, o.TotalGB-o.UsedGB
	}
	if p := pool; p != nil && p.FreeGB != nil && validMemoryValue(p.KeepGB) {
		s.keep = max(s.keep, p.KeepGB)
		if free := *p.FreeGB + p.KeepGB; validMemoryValue(free) {
			raw = min(raw, free)
		}
	}
	if g := m.HostRAMGate; g != nil && !g.Unavailable && g.valid() {
		raw = min(raw, g.RawGB)
		// The paired admission reading has already removed the worker's
		// explicit reserve. Preserve it when the observation probe is absent.
		s.keep = max(s.keep, g.RawGB-m.HostAvailableMemoryGB)
	}
	if validRate(s.total) && validMemoryValue(raw) && raw <= s.total {
		s.physical, s.used = true, s.total-raw
	}
	return s
}

func (s ramOwnersSample) fresh(now time.Time) bool {
	age := now.Sub(s.at)
	return !s.at.IsZero() && age >= 0 && age < s.maxAge
}

func (s ramOwnersSample) below(peak float64) bool {
	if s.exact {
		return s.owners < peak
	}
	return s.physical && s.used < peak
}

func (q *Queue) observeMemoryOwners(m, old *Machine, received time.Time, maxAge time.Duration) {
	var pool *MemoryShadowPool
	at := received
	if report := m.MemoryShadow; report != nil && report.stopForecast {
		pool = memoryPoolReading(m, "ram")
		at = time.Time{}
		if report.sampleAge >= 0 {
			at = received.Add(-report.sampleAge)
		}
	}
	s := ramOwnersReading(m, pool)
	s.at, s.maxAge = at, maxAge
	if !s.fresh(q.clock.Now()) {
		s = ramOwnersSample{}
	}
	var prior ramOwnersSample
	if old != nil && hostID(old) == hostID(m) {
		prior = old.ramOwners
		if !s.at.IsZero() && s.at.Before(prior.at) {
			m.ramOwners = prior
			return
		}
	}
	m.ramOwners = s
	holds := q.currentMemoryEvidence().owners
	if len(holds) == 0 {
		return
	}
	key := ownersKey(m, "ram")
	h := holds[key]
	peak := h.PeakGB
	if peak == 0 && h.recentLapse(s.at) {
		peak = h.LapsedPeakGB
	}
	if peak == 0 {
		return
	}

	var next memoryOwnersHold
	switch {
	case s.exact && s.owners >= peak, !s.exact && s.physical && s.used >= peak && q.hostMemoryQuiescent(m):
		// A real return ends the running window. If the peak just lapsed,
		// re-arm it before another attempt needs to prove it with a stop.
		next = h.clearProof()
		if h.PeakGB == 0 {
			next = h.stopped(s.at, &memoryStopSample{OwnersGB: peak, OwnersPeakGB: peak})
		}
	case h.PeakGB > 0 && s.below(peak):
		previous := prior.belowThrough
		if h.BelowThrough.IsZero() && !h.BelowSince.IsZero() && old != nil && prior.at.IsZero() &&
			!old.LastSeen.Before(h.BelowSince) && ramOwnersReading(old, memoryPoolReading(old, "ram")).below(peak) {
			// Legacy rows kept the window start and the last worker report.
			previous = old.LastSeen
		}
		continuous := previous.Equal(prior.at) && prior.below(peak) &&
			!previous.Before(h.BelowSince) && s.at.Sub(previous) < min(prior.maxAge, s.maxAge)
		next = h.observeBelow(s.at, previous, continuous)
		m.ramOwners.belowThrough = s.at
	default:
		next = h
		// Checkpoint once when evidence goes missing, then leave that part of
		// the window paused until another qualified sample arrives.
		if !h.BelowSince.IsZero() && prior.belowThrough.After(h.BelowThrough) {
			next.BelowThrough = prior.belowThrough
		}
	}
	if next != h {
		q.stagedMemoryEvidence().writeOwners(key, next)
	}
}

// ramOwnersDeduction applies R5 to both the live signed room and the reach of
// an empty pool. With no attribution, a fresh physical reading lets us use
// the smaller of existing headroom and the room that would remain with the
// entire peak resident, after keep and every Mycelium commitment.
func (q *Queue) ramOwnersDeduction(m *Machine, room, committed float64) (hold, peak float64, source string) {
	holds := q.currentMemoryEvidence().owners
	if len(holds) == 0 {
		return 0, 0, ""
	}
	peak = holds[ownersKey(m, "ram")].PeakGB
	if peak == 0 {
		return 0, 0, ""
	}
	s := m.ramOwners
	if !s.fresh(q.clock.Now()) || m.Gone || q.unreported[m.ID] {
		return peak, peak, "unavailable"
	}
	if s.exact {
		return max(0, peak-s.owners), peak, "attributed"
	}
	if s.physical {
		keep := max(s.keep, q.pooledKeep(m))
		roomAtPeak := s.total - keep - peak - committed
		return min(peak, max(0, room-roomAtPeak)), peak, "physical_peak_bound"
	}
	return peak, peak, "unavailable"
}

func (q *Queue) ramOwnersStatus(m *Machine, source string) *RAMOwnersStatus {
	holds := q.currentMemoryEvidence().owners
	if len(holds) == 0 {
		return nil
	}
	h := holds[ownersKey(m, "ram")]
	if h.PeakGB == 0 && h.LapsedAt.IsZero() {
		return nil
	}
	state := "waiting_below_peak"
	if h.PeakGB == 0 {
		state = "lapsed"
	} else if !h.BelowSince.IsZero() {
		state = "paused"
		if source != "unavailable" && m.ramOwners.below(h.PeakGB) {
			state = "observing"
		}
	}
	through := maxTime(h.BelowThrough, m.ramOwners.belowThrough)
	var below time.Duration
	if !h.BelowSince.IsZero() {
		below = max(0, through.Sub(h.BelowSince))
	}
	return &RAMOwnersStatus{Source: source, WindowState: state, WindowSeconds: h.Window.Seconds(), BelowPeakSeconds: below.Seconds()}
}
