package fill

import (
	"cmp"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// Memory forecasts what running jobs will still take from each pool and
// says when a pool is about to run out. Update it from every memory reading.
type Memory struct {
	at     time.Time
	gap    time.Duration // between the last two readings
	jobs   map[contract.AttemptRef]*footprints
	usual  mean               // peak of jobs that ended here
	growth map[string]float64 // steepest recent growth of all jobs together, bytes/s
	last   map[string]uint64  // total footprint at the last reading
	Relief time.Duration      // how long the last freeze took to act
}

type footprints struct {
	known map[string]uint64    // learned peaks
	pools map[string][]reading // thinned as they age, always spanning the whole run
	high  map[string]uint64
	rate  map[string]float64
	held  time.Duration // spent frozen, which says nothing about its growth
}

type reading struct {
	at    time.Time
	bytes uint64
}

// Observe folds in one memory reading. known holds each attempt's learned
// peaks; a guess or a declared size does not belong there. frozen are the
// attempts held in place.
func (m *Memory) Observe(s *contract.Sample, known map[contract.AttemptRef]map[string]uint64, frozen map[contract.AttemptRef]bool) {
	if m.jobs == nil {
		m.jobs, m.growth = map[contract.AttemptRef]*footprints{}, map[string]float64{}
	}
	dt := s.At.Sub(m.at)
	if m.at.IsZero() || dt < 0 {
		dt = 0
	}
	total := map[string]uint64{}
	present := map[contract.AttemptRef]bool{}
	for i := range s.Attempts {
		r := &s.Attempts[i]
		present[r.Ref] = true
		if r.Incomplete || r.Footprint == nil {
			continue
		}
		j := m.jobs[r.Ref]
		if j == nil {
			j = &footprints{pools: map[string][]reading{}, high: map[string]uint64{}, rate: map[string]float64{}}
			m.jobs[r.Ref] = j
		}
		j.known = known[r.Ref]
		if frozen[r.Ref] {
			j.held += dt
		}
		at := s.At.Add(-j.held)
		for pool, b := range r.Footprint {
			total[pool] += b
			j.high[pool] = max(j.high[pool], b, r.HighWater[pool])
			h := j.pools[pool]
			if frozen[r.Ref] && len(h) > 0 {
				h[len(h)-1].bytes, j.rate[pool] = b, 0 // it may have been moved out
				continue
			}
			if len(h) > 0 {
				if ran := at.Sub(h[len(h)-1].at).Seconds(); dt > 0 && ran > 0 {
					j.rate[pool] = (float64(b) - float64(h[len(h)-1].bytes)) / ran
				}
			}
			j.pools[pool] = thin(append(h, reading{at, b}))
		}
		r.Growth = j.rate
	}
	for ref, j := range m.jobs {
		if !present[ref] {
			if j.high["ram"] > 0 {
				m.usual.add(float64(j.high["ram"]))
			}
			delete(m.jobs, ref)
		}
	}
	if dt > 0 {
		m.gap = dt
		for pool, b := range total {
			// Remember a spike for a few seconds: allocations come in
			// bursts, and the next one is as steep as the last.
			rate := (float64(b) - float64(m.last[pool])) / dt.Seconds()
			m.growth[pool] = max(rate, m.growth[pool]*math.Exp2(-dt.Seconds()/5), 0)
		}
	}
	m.at, m.last = s.At, total
}

// thin keeps about 64 readings that still span the run, by dropping every
// second one of the older half.
func thin(h []reading) []reading {
	if len(h) <= 64 {
		return h
	}
	out := h[:0]
	for i, r := range h {
		if i == 0 || i >= len(h)/2 || i%2 == 0 {
			out = append(out, r)
		}
	}
	return out
}

// Ahead is how much more of a pool the attempt is expected to take. A
// learned peak answers it. Otherwise a job is expected to gain as much again
// as it gained over the second half of its life so far: nothing once it is
// level, half its size while it climbs steadily. It can always go back to
// its own high-water mark.
func (m *Memory) Ahead(ref contract.AttemptRef, pool string) uint64 {
	j := m.jobs[ref]
	if j == nil || len(j.pools[pool]) == 0 {
		return uint64(m.usual.value(0))
	}
	h := j.pools[pool]
	now := h[len(h)-1]
	if peak := j.known[pool]; peak > 0 && peak >= j.high[pool] {
		return peak - now.bytes
	}
	middle := now.at.Add(-now.at.Sub(h[0].at) / 2)
	i, _ := slices.BinarySearchFunc(h, middle, func(r reading, t time.Time) int { return r.at.Compare(t) })
	was := h[min(i, len(h)-1)].bytes
	ahead := now.bytes - min(now.bytes, was)
	if len(h) < 3 { // too new to have a shape: expect what jobs here usually take
		ahead = max(ahead, uint64(max(0, m.usual.value(0)-float64(now.bytes))))
	}
	return max(ahead, j.high[pool]-now.bytes)
}

// margin is what running jobs could take before the worker has seen it and
// acted: their steepest growth over two readings and one freeze.
func (m *Memory) margin(pool string) uint64 {
	return uint64(m.growth[pool] * (2*m.gap + m.Relief).Seconds())
}

// Room is what a pool can hand out: free now, less what running jobs are
// expected to take, less what they could take before the worker reacts.
func (m *Memory) Room(p contract.Pool) uint64 { return m.room(p, nil) }

// room leaves out what the jobs in held would take: they do not run.
func (m *Memory) room(p contract.Pool, held map[contract.AttemptRef]bool) uint64 {
	var ahead uint64
	for ref := range m.jobs {
		if !held[ref] {
			ahead += m.Ahead(ref, p.Name)
		}
	}
	return p.FreeBytes - min(p.FreeBytes, ahead+m.margin(p.Name))
}

// Short reports that a pool runs out before the worker could act twice, or
// that the system itself says it is running out.
func (m *Memory) Short(p contract.Pool) bool {
	return p.Short || m.Gone(p)
}

// Gone reports that running jobs could take all that is left before the
// worker could act. A pool that is low while nothing grows is only full.
func (m *Memory) Gone(p contract.Pool) bool {
	margin := m.margin(p.Name)
	return margin > 0 && p.FreeBytes <= margin
}

// Job is one running attempt as a candidate for relief.
type Job struct {
	Ref       contract.AttemptRef
	Footprint uint64
	Growth    float64
	Work      float64 // seconds of computing lost if it starts over
	Movable   string
	Frozen    bool
}

// Freeze picks the jobs to hold so that what keeps running stops outrunning
// free memory: the ones with the least work done, never the last one
// running. Holding a job loses nothing.
func (m *Memory) Freeze(p contract.Pool, jobs []Job) []contract.AttemptRef {
	var can []Job
	running, growth := 0, 0.0
	for _, j := range jobs {
		if j.Frozen {
			continue
		}
		running++
		growth += max(0, j.Growth)
		if j.Movable == contract.MovableFreeze {
			can = append(can, j)
		}
	}
	slices.SortFunc(can, func(a, b Job) int { return cmp.Or(cmp.Compare(a.Work, b.Work), compareRef(b.Ref, a.Ref)) })
	var out []contract.AttemptRef
	for _, j := range can {
		// One reading's growth can miss a job about to climb, so always
		// hold at least one while the pool is short.
		if running <= 1 || len(out) > 0 && !p.Short && growth*(2*m.gap+m.Relief).Seconds() < float64(p.FreeBytes) {
			break
		}
		out = append(out, j.Ref)
		running--
		growth -= max(0, j.Growth)
	}
	return out
}

// PutBack picks the job to stop and start again later when holding was not
// enough: the least work lost for each byte it frees.
func PutBack(jobs []Job) (contract.AttemptRef, bool) {
	best, found := Job{}, false
	for _, j := range jobs {
		if j.Movable == "" || j.Footprint == 0 {
			continue
		}
		if !found || j.Work/float64(j.Footprint) < best.Work/float64(best.Footprint) {
			best, found = j, true
		}
	}
	return best.Ref, found
}

// Thaw picks the held job to continue: the one with the most work done, once
// the pool has room for what it may still take. A job that was held grew
// faster than expected, so it must be able to double. With nothing else
// running it continues regardless, or the machine would sit still.
func (m *Memory) Thaw(p contract.Pool, jobs []Job) (contract.AttemptRef, bool) {
	best, found, running, held := Job{}, false, false, map[contract.AttemptRef]bool{}
	for _, j := range jobs {
		held[j.Ref] = j.Frozen
		if !j.Frozen {
			running = true
		} else if !found || j.Work > best.Work {
			best, found = j, true
		}
	}
	if !found || running && (m.Short(p) || m.room(p, held) < best.Footprint) {
		return contract.AttemptRef{}, false
	}
	return best.Ref, true
}

func compareRef(a, b contract.AttemptRef) int {
	return cmp.Or(cmp.Compare(a.Job, b.Job), cmp.Compare(a.Attempt, b.Attempt))
}
