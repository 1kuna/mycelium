package probe

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// poolHistory measures one pool's keep (memory v2): the largest burst of
// others' use (a rise in the pool's used memory less the attempts'
// footprints) and, on a pool the kernel doesn't contain, the stop term: the
// fastest attempt growth times the stop time. Both are maxima over hourly
// buckets of the last day, the owners' window memory v2 keeps.
type poolHistory struct {
	lastFree  uint64
	lastFoot  map[contract.AttemptRef]uint64
	lastRead  bool // every attempt's footprint was read at the last sample
	bursts    [24]uint64
	growth    [24]float64 // bytes per second
	hour      int64
	sampledAt time.Time
}

const keepBuckets = 24

// observe folds in one reading: free memory and each attempt's footprint,
// with read false when some attempt's footprint couldn't be read whole.
//
// Others' use is the pool's used memory less every attempt's footprint, so a
// burst is the fall in free memory less the change in the footprints' sum.
// An attempt first sampled held nothing at the last sample: its whole
// footprint is its own growth. The interval measures others' use only when
// every attempt's footprint is known at both ends: a reading that failed
// misses the attempt's memory, and an attempt gone from the sample (exited,
// or let go while its tree still ends) has no reading at this end, so the
// interval would charge the attempt's own change to the owners.
//
// Growth is a rate over the interval, which is never taken as shorter than
// the detection period: a reading cannot place growth more finely than
// that, and a step that landed between two close readings (one a host
// signal took) is a step, not a rate to extrapolate over a whole stop time.
func (h *poolHistory) observe(now time.Time, free uint64, foot map[contract.AttemptRef]uint64, read bool) {
	hour := now.Unix() / 3600
	if hour != h.hour {
		for i := h.hour + 1; i <= hour && i-h.hour <= keepBuckets; i++ {
			h.bursts[i%keepBuckets], h.growth[i%keepBuckets] = 0, 0
		}
		h.hour = hour
	}
	b := hour % keepBuckets
	known := read && h.lastRead && !h.sampledAt.IsZero() && now.After(h.sampledAt)
	for ref := range h.lastFoot {
		if _, ok := foot[ref]; !ok {
			known = false
		}
	}
	if known {
		over := max(now.Sub(h.sampledAt), contract.MemoryPeriod).Seconds()
		own := 0.0 // change in the footprints' sum, bytes
		for ref, f := range foot {
			d := float64(f) - float64(h.lastFoot[ref])
			own += d
			h.growth[b] = max(h.growth[b], d/over)
		}
		if burst := float64(h.lastFree) - float64(free) - own; burst > 0 {
			h.bursts[b] = max(h.bursts[b], uint64(burst))
		}
	}
	h.lastFree, h.lastFoot, h.lastRead, h.sampledAt = free, foot, read, now
}

// keep is max(owner reserve, idle burst), plus the stop term when the pool
// is uncontained: the fastest growth times the stop time, the longest an
// attempt can grow before the worker sees it over its E and stops it. The
// stop time is the worker's detection period plus a reading's duration,
// never the gap since the last reading: that gap is 5 s when nothing is
// running, while a running attempt is read every detection period.
func (h *poolHistory) keep(reserve uint64, contained bool, stop time.Duration) uint64 {
	burst, growth := uint64(0), 0.0
	for i := range h.bursts {
		burst, growth = max(burst, h.bursts[i]), max(growth, h.growth[i])
	}
	k := max(reserve, burst)
	if !contained {
		k += uint64(growth * stop.Seconds())
	}
	return k
}

func (p *local) pool(name string, now time.Time, capacity, free, reserve uint64, contained bool, readings []contract.AttemptReading, read bool, stop time.Duration) contract.Pool {
	h := p.pools[name]
	if h == nil {
		h = &poolHistory{}
		p.pools[name] = h
	}
	foot := map[contract.AttemptRef]uint64{}
	for _, r := range readings {
		foot[r.Ref] = r.Footprint[name]
	}
	h.observe(now, free, foot, read)
	keep := h.keep(reserve, contained, stop)
	return contract.Pool{Name: name, CapacityBytes: capacity, FreeBytes: free - min(free, keep), KeepBytes: keep, Contained: contained}
}

// pauses learns the owner's usual pause between bursts of input: each time
// input resumes, the idle time it ended is one pause. The usual pause is the
// 90th percentile of the last 64.
type pauses struct {
	lastIdle time.Duration
	seen     []time.Duration
}

const pauseWindow = 64

func (p *pauses) observe(idle, resolution time.Duration) {
	if idle < p.lastIdle && p.lastIdle > resolution {
		p.seen = append(p.seen, p.lastIdle)
		if len(p.seen) > pauseWindow {
			p.seen = p.seen[1:]
		}
	}
	p.lastIdle = idle
}

func (p *pauses) usual() time.Duration {
	if len(p.seen) == 0 {
		return 0
	}
	s := slices.Clone(p.seen)
	slices.Sort(s)
	return s[len(s)*9/10]
}
