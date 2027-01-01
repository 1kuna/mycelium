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
			continue
		}
		ram, err := read()
		if err != nil || !ram.AtReserve() {
			continue
		}
		now := w.clock.Now()
		w.mu.Lock()
		w.stopUnifiedOverage(ram, now)
		w.mu.Unlock()
	}
}

// A last known overage can single out one ordinary attempt during a measured
// shortage. The general policy still decides what can give way based on live,
// paired measurements, including production, services and estimated bookings.
func (w *worker) stopUnifiedOverage(ram contract.Pool, now time.Time) {
	if w.asleep {
		return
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
		if a.launch.Pipeline != nil || contract.JobTier(a.launch.Class, a.priority) <= contract.JobTier("interactive", "low") ||
			(a.launch.RAMSource != contract.MemoryDeclared && a.launch.RAMSource != contract.MemoryLearned) {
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
	why := fmt.Sprintf("unified memory fell to %s available (reserve %s). This attempt was last seen using %s of a %s booking. Lower the command's memory use or request that much combined host and device memory, then resubmit",
		gib(ram.FreeBytes), gib(ram.ReserveBytes), gib(victim.reading.Releasable("ram")), gib(victim.launch.Expected["ram"]))
	w.haltLocked(victim, stopReq{cause: contract.StopMemory, kill: true, ramAtReserve: true, reason: why,
		reading: &contract.MemoryStopReading{At: now, UnifiedEmergency: true, Pools: map[string]contract.StopPool{
			"ram": {FreeBytes: ram.FreeBytes, ReserveBytes: ram.ReserveBytes},
		}},
	})
	w.poke()
}
