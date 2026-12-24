// Package room says how much memory a machine has left. The planner, the check
// that delivers a grant, the worker's check before a launch and its builds all
// take it from here: when they counted differently, one granted what the next
// refused, over and over.
package room

import (
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// Pool is what is left of a memory pool with every job counted. The planner
// charges what it starts to Free itself.
type Pool struct {
	Cap     int64 // the most it lends
	Free    int64
	Cache   int64  // part of Free that is any file cache
	Reclaim int64  // part of Free that is file cache its worker can't free
	Advice  string // what lets its worker free that
	Now     int64  // what the reading shows free above the reserve, whatever jobs may still take

	away, reserve int64 // see Owed
	back          float64
}

// AtOnce is what is free, or what the worker can free, before a launch. A CUDA
// launch beside others on a unified machine can't use anything else.
func (p *Pool) AtOnce() int64 { return p.Free - p.Reclaim }

// Bare is what is free without freeing any cache.
func (p *Pool) Bare() int64 { return p.Free - p.Cache }

// Count is what a job that is there counts for, in each pool.
type Count struct {
	Need  map[string]int64 // nil for one that holds nothing any more
	held  map[string]int64 // of Need, what the free reading doesn't show yet
	Read  bool             // its RAM is measured, and how fast it grows
	Rate  float64          // bytes of RAM it takes each second
	Grows int64            // RAM it is still expected to take
	Over  int64            // RAM used past what it was granted
}

// Owed is what programs will take back within d of what they have compressed or
// swapped out, past what the reserve covers. Only work that someone waits on may
// start in that. Nothing is stopped for it.
func (p *Pool) Owed(d time.Duration) int64 {
	return max(0, int64(min(float64(p.away), p.back*d.Seconds()))-p.reserve)
}

// Holds says whether a grant of need, which Free has charged already, can still
// begin. Others may have taken a little more since it was planned, and free
// memory always wobbles, so it goes ahead while they leave some of its room and
// the rest of what it needs is there.
func (p *Pool) Holds(need, rest int64) bool {
	return p.Free >= 0 || p.Free+need > 0 && p.Now >= rest
}

func clamp(b uint64) int64 { return int64(min(b, math.MaxInt64)) }

// Of is what a counts for at now. A reading replaces a promise: a job counts
// for what it was granted or has used, whichever is more, and in a pool where
// that was only a guess for what it uses plus as much growth again as its rate
// predicts, or for the size it has turned out to have.
func Of(a *contract.RunningAttempt, rd *contract.AttemptReading, now time.Time) Count {
	c := Count{Need: map[string]int64{}, held: map[string]int64{}}
	if a.Exited && !a.Inactive && rd == nil {
		return Count{} // its processes are gone; only its result is still being settled
	}
	for name, granted := range a.Expected {
		size, answered := granted, false
		if n, ok := a.Known[name]; ok {
			size, answered = n, true
		}
		need, foot := clamp(size), int64(0)
		if rd != nil {
			peak := clamp(rd.HighWater[name])
			foot = clamp(rd.Footprint[name])
			if g, ok := rd.Growth[name]; ok && a.Guessed && !a.Launching && !slices.Contains(a.Stated, name) {
				if !answered && foot > 0 { // one that has taken nothing yet says nothing
					// As much again as it has is the most its past can promise.
					need = foot + min(foot, int64(max(0, g)*now.Sub(a.StartedAt).Seconds()))
					if need-foot > foot/2 { // still climbing: it may well take what it was given
						need = max(need, clamp(size))
					}
				}
				need = max(need, foot)
				if name == "ram" {
					c.Read, c.Rate, c.Grows = true, max(0, g), need-foot
				}
			}
			need = max(need, foot, peak)
			if name == "ram" {
				c.Over = max(0, peak-clamp(granted))
			}
		}
		c.Need[name], c.held[name] = need, need-foot
	}
	return c
}

// Pools is what m has left of each pool, with its work counted as in counts,
// which goes with m.Running.
func Pools(m *contract.MachineView, counts []Count) map[string]*Pool {
	unread := map[contract.AttemptRef]bool{}
	for i := range m.Running {
		unread[m.Running[i].Ref] = true
	}
	for i := range m.Sample.Attempts {
		delete(unread, m.Sample.Attempts[i].Ref)
	}
	pools := map[string]*Pool{}
	for _, pl := range m.Sample.Pools {
		free := clamp(pl.FreeBytes) - clamp(pl.AdmissionReserve())
		now, bare := free-clamp(pl.OthersCache()), free-clamp(min(pl.ReclaimableBytes, pl.FreeBytes))
		total, held, unlisted := int64(0), int64(0), int64(0)
		for i, c := range counts {
			total, held = total+c.Need[pl.Name], held+c.held[pl.Name]
			if unread[m.Running[i].Ref] {
				unlisted += c.Need[pl.Name]
			}
		}
		if pl.Name == "ram" { // a canceled installer, which no reading shows
			total, held = total+clamp(m.BuildRAM), held+clamp(m.BuildRAM)
		}
		p := &Pool{Cap: clamp(pl.Ceiling()), Advice: pl.CacheAdvice, Now: free, away: clamp(pl.AwayBytes), reserve: clamp(pl.AdmissionReserve()), back: pl.BackRate}
		p.Free = min(free-held, p.Cap-total)
		if most, ok := m.Sample.Fill.Room[pl.Name]; ok {
			p.Free = min(p.Free, clamp(most)-unlisted)
		}
		// What only the sums rule out takes nothing from what is free at once.
		p.Reclaim, p.Cache = max(0, p.Free-(now-held)), max(0, p.Free-(bare-held))
		pools[pl.Name] = p
	}
	return pools
}

// Left is Pools for work counted at now.
func Left(m *contract.MachineView, now time.Time) map[string]*Pool {
	pools, _ := left(m, now)
	return pools
}

func left(m *contract.MachineView, now time.Time) (map[string]*Pool, []Count) {
	readings := map[contract.AttemptRef]*contract.AttemptReading{}
	for i := range m.Sample.Attempts {
		readings[m.Sample.Attempts[i].Ref] = &m.Sample.Attempts[i]
	}
	counts := make([]Count, len(m.Running))
	for i := range m.Running {
		counts[i] = Of(&m.Running[i], readings[m.Running[i].Ref], now)
	}
	return Pools(m, counts), counts
}

// Crowds says whether a launch on devices, which m.Running has too, joins
// others on a unified CUDA device. It then needs its RAM free at once.
func Crowds(m *contract.MachineView, devices []string) bool {
	return slices.ContainsFunc(m.Inventory.Devices, func(d contract.Device) bool {
		n := 0
		for i := range m.Running {
			if slices.Contains(m.Running[i].Devices, d.ID) {
				n++
			}
		}
		return n > 1 && d.UnifiedCUDA() && slices.Contains(devices, d.ID)
	})
}

// Refuses says why the launch of a on devices, which m.Running has too, can't
// go ahead now, or "". An OS warning only holds back new grants.
func Refuses(m *contract.MachineView, a contract.AttemptRef, guestRAM string, devices []string, now time.Time) string {
	pools, counts := left(m, now)
	need, rest := int64(0), int64(0)
	for i := range m.Running {
		if m.Running[i].Ref == a { // its supervisor may be there already
			need, rest = counts[i].Need["ram"], counts[i].held["ram"]
		}
	}
	ram := pools["ram"]
	switch {
	case ram == nil:
		return "the worker has no host RAM reading"
	case slices.ContainsFunc(m.Sample.Pools, contract.Pool.AtAdmissionReserve):
		return "available RAM is at or below the launch reserve"
	case !ram.Holds(need, rest):
		return "host RAM reservations no longer fit above the launch reserve"
	case Crowds(m, devices) && ram.AtOnce() < 0:
		return "shared CUDA reservations exceed immediately available RAM"
	}
	if guest := pools[guestRAM]; guestRAM != "" && (guest == nil || guest.Free < 0) {
		return "the guest RAM reading cannot confirm its reservations"
	}
	return ""
}

// RAM is the host RAM left for one more job or build.
func RAM(m *contract.MachineView, now time.Time) uint64 {
	if ram := Left(m, now)["ram"]; ram != nil {
		return uint64(max(0, ram.Free))
	}
	return 0
}
