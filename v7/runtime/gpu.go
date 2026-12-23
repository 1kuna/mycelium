//go:build darwin || linux

package runtime

import (
	"maps"
	"time"
)

// engineTime is one DRM client's use of one engine. Xe counts GPU clock
// cycles beside the cycles that passed; i915 counts nanoseconds.
type engineTime struct {
	device      string
	used, total uint64
	nanoseconds bool
}

// engineMeter turns engine counters into GPU seconds used by one attempt.
type engineMeter struct {
	at      time.Time
	last    map[string]engineTime
	seconds map[string]float64 // Device.ID -> total
}

func (m *engineMeter) read(now time.Time, next map[string]engineTime) map[string]float64 {
	if m.seconds == nil {
		m.seconds = map[string]float64{}
	}
	elapsed := now.Sub(m.at).Seconds()
	for key, e := range next {
		m.seconds[e.device] += 0
		was, seen := m.last[key]
		if !seen || e.used < was.used {
			continue // its first reading: nothing to measure from
		}
		switch {
		case e.nanoseconds:
			m.seconds[e.device] += float64(e.used-was.used) / 1e9
		case e.total > was.total:
			m.seconds[e.device] += float64(e.used-was.used) / float64(e.total-was.total) * elapsed
		}
	}
	m.at, m.last = now, next
	return maps.Clone(m.seconds)
}
