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

// Count is what a job that is there counts for, in each pool.
type Count struct {
	Full  map[string]int64 // what it was granted or has used, whichever is more
	Need  map[string]int64 // what it is expected to take where that is less
	foot  map[string]int64 // what the free reading shows of it already
	Read  bool             // its RAM is measured, and how fast it grows
	Rate  float64          // bytes of RAM it takes each second
	Grows int64            // RAM it is still expected to take
	Over  int64            // RAM used past what it was granted
}

func clamp(b uint64) int64 { return int64(min(b, math.MaxInt64)) }

// Of is what a counts for at now. A reading replaces a guess: where nobody
// knew its size, a job needs what it uses plus as much growth again as its
// rate predicts, or the size it has turned out to have.
//
// That can turn out too little, and then something has to go. So production
// always counts in full, and so does all that is beside it: see InFull.
func Of(a *contract.RunningAttempt, rd *contract.AttemptReading, now time.Time) Count {
	c := Count{Full: map[string]int64{}, Need: map[string]int64{}, foot: map[string]int64{}}
	if a.Exited && !a.Inactive && rd == nil {
		return c // its processes are gone; only its result is still being settled
	}
	for name, granted := range a.Expected {
		size, answered := granted, false
		if n, ok := a.Known[name]; ok {
			size, answered = n, true
		}
		need, foot, peak := clamp(size), int64(0), int64(0)
		if rd != nil {
			foot, peak = clamp(rd.Footprint[name]), clamp(rd.HighWater[name])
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
		full := max(clamp(granted), need)
		if a.Class == "production" {
			need = full
		}
		c.Full[name], c.Need[name], c.foot[name] = full, need, foot
	}
	return c
}

// InFull says whether all of m's work counts for what it was granted, not for
// what it is expected to take: beside production, so that nothing there can
// grow into its room, and where the worker can't make room by itself once
// work takes more than it was expected to.
func InFull(m *contract.MachineView) bool {
	return !m.Sample.Relieves || len(m.BuildMemory) > 0 || m.BuildRAM > 0 ||
		slices.ContainsFunc(m.Running, func(a contract.RunningAttempt) bool { return a.Class == "production" })
}

// Pool is what is left of a memory pool with every job counted. The planner
// charges what it starts to Free itself.
type Pool struct {
	Cap     int64 // the most it lends
	Free    int64
	Cache   int64  // part of Free that is any file cache
	Reclaim int64  // part of Free that is file cache its worker can't free
	Advice  string // what lets its worker free that
}

// Pools is what m has left of each pool, with its work counted as in counts,
// which goes with m.Running: for what it needs, or in full.
func Pools(m *contract.MachineView, counts []Count, full bool) map[string]*Pool {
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
			n := c.Need[pl.Name]
			if full {
				n = c.Full[pl.Name]
			}
			total, held = total+n, held+n-c.foot[pl.Name]
			if unread[m.Running[i].Ref] {
				unlisted += n
			}
		}
		if pl.Name == "ram" {
			total, held = total+clamp(m.BuildRAM), held+clamp(m.BuildRAM)
			for _, b := range m.BuildMemory {
				cap, foot := clamp(b.Cap), clamp(b.Footprint)
				total, held = total+max(cap, foot), held+max(0, cap-foot)
			}
		}
		p := &Pool{Cap: clamp(pl.Ceiling()), Advice: pl.CacheAdvice}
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

// Left is Pools for m's work as it counts at now.
func Left(m *contract.MachineView, now time.Time) map[string]*Pool {
	return left(m, now, InFull(m))
}

func left(m *contract.MachineView, now time.Time, full bool) map[string]*Pool {
	readings := map[contract.AttemptRef]*contract.AttemptReading{}
	for i := range m.Sample.Attempts {
		readings[m.Sample.Attempts[i].Ref] = &m.Sample.Attempts[i]
	}
	counts := make([]Count, len(m.Running))
	for i := range m.Running {
		counts[i] = Of(&m.Running[i], readings[m.Running[i].Ref], now)
	}
	return Pools(m, counts, full)
}

// RAM is the host RAM left for one more job or build.
func RAM(m *contract.MachineView, now time.Time) uint64 {
	if ram := Left(m, now)["ram"]; ram != nil {
		return uint64(max(0, ram.Free))
	}
	return 0
}

// BuildRAM is the room left after every live job's full promise.
func BuildRAM(m *contract.MachineView, now time.Time) uint64 {
	if ram := left(m, now, true)["ram"]; ram != nil {
		return uint64(max(0, ram.Free))
	}
	return 0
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

// Short is how much more RAM a launch on devices, which m.Running has too,
// needs free at once.
func Short(m *contract.MachineView, devices []string, now time.Time) uint64 {
	if ram := Left(m, now)["ram"]; ram != nil && Crowds(m, devices) {
		return uint64(max(0, ram.Reclaim-ram.Free))
	}
	return 0
}

// Refuses says why a launch on devices, which m.Running has too, can't go ahead
// now, or "". An OS warning only holds back new grants.
func Refuses(m *contract.MachineView, guestRAM string, devices []string, now time.Time) string {
	pools := Left(m, now)
	ram := pools["ram"]
	switch {
	case ram == nil:
		return "the worker has no host RAM reading"
	case slices.ContainsFunc(m.Sample.Pools, contract.Pool.AtAdmissionReserve):
		return "available RAM is at or below the launch reserve"
	case ram.Free < 0:
		return "host RAM reservations no longer fit above the launch reserve"
	case Short(m, devices, now) > 0:
		return "shared CUDA reservations exceed immediately available RAM"
	}
	if guest := pools[guestRAM]; guestRAM != "" && (guest == nil || guest.Free < 0) {
		return "the guest RAM reading cannot confirm its reservations"
	}
	return ""
}
