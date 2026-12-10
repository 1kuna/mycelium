package worker

import (
	"slices"
	"time"

	"mycelium/v7/contract"
)

type ownersPeak struct {
	hours      [24]uint64
	hour       time.Time
	previous   uint64
	paired     bool
	generation uint64
}

func (p *ownersPeak) observe(now time.Time, ram contract.Pool, idle bool) uint64 {
	hour := now.Truncate(time.Hour)
	steps := min(hour.Sub(p.hour)/time.Hour, time.Duration(len(p.hours)))
	for i := range int(steps) {
		p.hours[hour.Add(-time.Duration(i)*time.Hour).Hour()] = 0
	}
	p.hour = hour
	used := ram.CapacityBytes - min(ram.CapacityBytes, ram.FreeBytes)
	if idle && p.paired {
		i := hour.Hour()
		p.hours[i] = max(p.hours[i], min(used, p.previous))
	}
	p.previous, p.paired = used, idle
	var peak uint64
	for _, used := range p.hours {
		peak = max(peak, used)
	}
	return peak
}

// observeDeviceOwners records the unmanaged peak without subtracting a
// separately sampled attempt footprint. An attempt can already allocate
// during qualification and can still hold memory during cleanup.
func (w *worker) observeDeviceOwners(p *contract.Pool, unchanged bool) {
	used := p.CapacityBytes - min(p.CapacityBytes, p.FreeBytes)
	clear := unchanged
	for _, a := range w.attempts {
		if slices.Contains(a.launch.Devices, p.Name) {
			clear = false
			break
		}
	}
	peak, known := w.deviceOwners[p.Name]
	if clear {
		if w.deviceOwners == nil {
			w.deviceOwners = map[string]uint64{}
		}
		peak, known = max(peak, used), true
		w.deviceOwners[p.Name] = peak
	}
	if !known {
		// Reattaching to an occupied card may precede its first idle sample.
		// Every used byte is an upper bound on unmanaged usage.
		peak = used
	}
	p.OwnersPeakBytes = max(p.OwnersPeakBytes, peak)
}
