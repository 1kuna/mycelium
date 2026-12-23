package probe

import (
	"time"

	"mycelium/v7/contract"
)

// waits are seconds something has waited for each resource since boot; nil
// where this system keeps no such counter.
type waits struct{ cpu, memory, memoryFull, disk *float64 }

// senses turns counters into shares of the last interval. Only the sampler
// uses it, one sample at a time.
type senses struct {
	at     time.Time
	last   waits
	gpuAt  time.Time
	gpuUse map[string]float64
}

func (m *senses) stalls(now waits, at time.Time) contract.StallSense {
	dt := at.Sub(m.at).Seconds()
	first := m.at.IsZero() || dt <= 0
	share := func(was, is *float64) *float64 {
		if first || was == nil || is == nil {
			return nil
		}
		v := min(1, max(0, *is-*was)/dt)
		return &v
	}
	out := contract.StallSense{CPU: share(m.last.cpu, now.cpu), Memory: share(m.last.memory, now.memory),
		MemoryFull: share(m.last.memoryFull, now.memoryFull), Disk: share(m.last.disk, now.disk)}
	m.at, m.last = at, now
	return out
}

// devices reports each GPU's activity: the driver's own figure for the whole
// card, or, where only per-process counters exist (Intel), what this
// worker's jobs used of it. A card with neither says nothing.
func (m *senses) devices(devs []contract.Device, busy map[string]float64, s contract.Sample) []contract.DeviceSense {
	used := map[string]float64{}
	for _, r := range s.Attempts {
		for id, seconds := range r.DeviceSeconds {
			used[id] += seconds
		}
	}
	dt := s.At.Sub(m.gpuAt).Seconds()
	var out []contract.DeviceSense
	for _, d := range devs {
		sense := contract.DeviceSense{ID: d.ID}
		is, now := used[d.ID]
		was, before := m.gpuUse[d.ID]
		if b, ok := busy[d.ID]; ok {
			sense.Busy = &b
		} else if now && before && dt > 0 {
			b := min(1, max(0, is-was)/dt)
			sense.Busy = &b
		}
		out = append(out, sense)
	}
	m.gpuAt, m.gpuUse = s.At, used
	return out
}
