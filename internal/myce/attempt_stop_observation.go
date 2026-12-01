package myce

import "time"

// A queue-clock receipt snapshot at the first outcome, kept across later
// cleanup replays. Nil means there was no fresh accepted host report.
type AttemptStopObservation struct {
	IOPressure               *IOPressure `json:"io_pressure" jsonschema:"nullable"`
	At                       time.Time   `json:"at"`
	HostSampleAgeSeconds     float64     `json:"host_sample_age_seconds"`
	HeadroomGB               *float64    `json:"headroom_gb" jsonschema:"nullable"`
	PhysicalUsedGB           *float64    `json:"physical_used_gb" jsonschema:"nullable"`
	MemoryPressure           *float64    `json:"memory_pressure" jsonschema:"nullable"`
	PressureUnit             string      `json:"pressure_unit"`
	PressureAgeSeconds       *float64    `json:"pressure_age_seconds" jsonschema:"nullable"`
	SwapGrowthBytesPerSecond *float64    `json:"swap_growth_bytes_per_second" jsonschema:"nullable"`
}

func (q *Queue) attemptStopObservation(machine, session string) *AttemptStopObservation {
	m := q.s.Machines[machine]
	now := q.clock.Now()
	if m == nil || m.Session != session || m.Gone || now.Before(m.LastSeen) || !now.Before(m.LastSeen.Add(q.machineLossTimeout(m.ID))) {
		return nil
	}
	o := &AttemptStopObservation{At: now, HostSampleAgeSeconds: now.Sub(m.LastSeen).Seconds(), PressureUnit: "unknown"}
	if p := safeIOPressure(m.IOPressure); p != nil {
		p.ReceivedAt = m.IOPressure.ReceivedAt
		p.AgeSeconds += max(0, now.Sub(p.ReceivedAt).Seconds())
		if p.Unavailable == "" && (p.ReceivedAt.IsZero() || now.Before(p.ReceivedAt) || p.AgeSeconds >= q.machineLossTimeout(m.ID).Seconds()) {
			p.Unavailable = "stale"
		}
		o.IOPressure = p
	}
	if m.MemoryObservation != nil {
		headroom := m.MemoryObservation.TotalGB - m.MemoryObservation.UsedGB
		used := m.MemoryObservation.UsedGB
		o.HeadroomGB, o.PhysicalUsedGB = &headroom, &used
	}
	if h := m.HostHealth; h != nil && len(h.History) > 0 {
		sample := h.History[len(h.History)-1]
		age := o.HostSampleAgeSeconds + h.AgeSeconds
		if sample.Error == "" && age >= 0 && age < q.machineLossTimeout(m.ID).Seconds() {
			pressure, swap := sample.Pressure, sample.SwapGrowth
			o.MemoryPressure, o.SwapGrowthBytesPerSecond, o.PressureAgeSeconds = &pressure, &swap, &age
			if m.CapabilityProfile != nil {
				switch m.CapabilityProfile.OS {
				case "linux":
					o.PressureUnit = "memory_psi_some_avg10_percent"
				case "darwin":
					o.PressureUnit = "memory_pressure_level"
				}
			}
		}
	}
	return o
}
