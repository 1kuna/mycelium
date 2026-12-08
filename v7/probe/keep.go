package probe

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

// poolHistory measures one pool's keep (memory v2): the largest burst of
// others' use (a fall in free memory that the attempts' own growth doesn't
// explain) and, on a pool the kernel doesn't contain, the stop term: the
// fastest attempt growth times the detection interval. Both are maxima over
// hourly buckets of the last day, the owners' window memory v2 keeps.
type poolHistory struct {
	lastFree  uint64
	lastFoot  map[contract.AttemptRef]uint64
	bursts    [24]uint64
	growth    [24]float64 // bytes per second
	hour      int64
	sampledAt time.Time
}

const keepBuckets = 24

func (h *poolHistory) observe(now time.Time, free uint64, foot map[contract.AttemptRef]uint64, interval time.Duration) {
	hour := now.Unix() / 3600
	if hour != h.hour {
		for i := h.hour + 1; i <= hour && i-h.hour <= keepBuckets; i++ {
			h.bursts[i%keepBuckets], h.growth[i%keepBuckets] = 0, 0
		}
		h.hour = hour
	}
	b := hour % keepBuckets
	if !h.sampledAt.IsZero() && interval > 0 {
		var grew uint64
		for ref, f := range foot {
			if prev, ok := h.lastFoot[ref]; ok && f > prev {
				grew += f - prev
				h.growth[b] = max(h.growth[b], float64(f-prev)/interval.Seconds())
			}
		}
		if h.lastFree > free && h.lastFree-free > grew {
			h.bursts[b] = max(h.bursts[b], h.lastFree-free-grew)
		}
	}
	h.lastFree, h.lastFoot, h.sampledAt = free, foot, now
}

// keep is max(owner reserve, idle burst), plus the stop term when the pool
// is uncontained.
func (h *poolHistory) keep(reserve uint64, contained bool, interval time.Duration) uint64 {
	burst, growth := uint64(0), 0.0
	for i := range h.bursts {
		burst, growth = max(burst, h.bursts[i]), max(growth, h.growth[i])
	}
	k := max(reserve, burst)
	if !contained {
		k += uint64(growth * interval.Seconds())
	}
	return k
}

func (p *local) pool(name string, capacity, free, reserve uint64, contained bool, readings []contract.AttemptReading, interval time.Duration) contract.Pool {
	h := p.pools[name]
	if h == nil {
		h = &poolHistory{}
		p.pools[name] = h
	}
	foot := map[contract.AttemptRef]uint64{}
	for _, r := range readings {
		foot[r.Ref] = r.Footprint[name]
	}
	h.observe(time.Now(), free, foot, interval)
	keep := h.keep(reserve, contained, interval)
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
