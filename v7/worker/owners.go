package worker

import (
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
