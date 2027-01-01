package worker

import (
	"context"
	"fmt"
	"slices"
	"time"

	"mycelium/v7/contract"
)

// watchUnifiedRAM keeps the stop path running while the driver is busy
// allocating. Only the full measurement path asks CUDA which job owns memory.
func (w *worker) watchUnifiedRAM(ctx context.Context, read func() (contract.Pool, error)) {
	var prior ramMark
	for {
		select {
		case <-ctx.Done():
			return
		case <-w.clock.After(contract.MemoryPeriod):
		}
		w.mu.Lock()
		watch := slices.ContainsFunc(w.inventory.Devices, contract.Device.UnifiedCUDA) && !w.asleep
		w.mu.Unlock()
		if !watch {
			prior = ramMark{}
			continue
		}
		ram, err := read()
		if err != nil {
			prior = ramMark{}
			continue
		}
		now := w.clock.Now()
		w.mu.Lock()
		w.stopUnifiedOverage(ram, prior, now)
		w.mu.Unlock()
		prior = ramMark{unifiedFree(ram), now}
	}
}

func unifiedFree(ram contract.Pool) uint64 {
	return ram.FreeBytes - min(ram.FreeBytes, ram.ReclaimableBytes)
}

// A last known overage is enough to single out one attempt when immediately
// free RAM is already low or would run out of headroom before a kill drains.
// An old sample is never used to credit RAM to the scheduler.
func (w *worker) stopUnifiedOverage(ram contract.Pool, prior ramMark, now time.Time) {
	if w.asleep {
		return
	}
	short := ram.AtReserve()
	free := unifiedFree(ram)
	if !short {
		elapsed := now.Sub(prior.at)
		headroom := free - min(free, ram.ReserveBytes)
		if elapsed <= 0 || prior.free <= free ||
			float64(headroom)*float64(elapsed) > float64(prior.free-free)*float64(yieldTime+contract.MemoryPeriod) {
			return
		}
	}
	var victim *attempt
	var largest uint64
	for _, a := range w.attempts {
		if !a.live() || a.xpu || !w.usesUnifiedCUDALocked(a) {
			continue
		}
		if a.stop != nil && a.stop.kill {
			if now.Sub(a.stop.at) < yieldTime {
				return // a device context is still draining
			}
			continue
		}
		booked, used := a.launch.Expected["ram"], a.reading.Releasable("ram")
		if booked == 0 || used <= booked || a.mainStarted() == nil {
			continue
		}
		if over := used - booked; over > largest || over == largest && a.ref.Job < victim.ref.Job {
			victim, largest = a, over
		}
	}
	if victim == nil {
		return
	}
	why := fmt.Sprintf("unified memory fell to %s immediately free (reserve %s). This attempt was last seen using %s of a %s booking. Lower the command's memory use or request that much combined host and device memory, then resubmit",
		gib(free), gib(ram.ReserveBytes), gib(victim.reading.Releasable("ram")), gib(victim.launch.Expected["ram"]))
	w.haltLocked(victim, stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: short, reason: why,
		reading: &contract.MemoryStopReading{At: now, UnifiedEmergency: true, Pools: map[string]contract.StopPool{
			"ram": {FreeBytes: ram.FreeBytes, ReserveBytes: ram.ReserveBytes},
		}},
	})
	w.poke()
}
