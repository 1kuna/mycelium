package myce

import (
	"context"
	"slices"
	"time"
)

const (
	measuredXPUCardCapability  = "measured_xpu_card_v1"
	measuredXPUGroupCapability = "measured_xpu_group_v1"
)

func measuredXPUCard(m *Machine) bool {
	return hasMeasuredXPU(m) && m.GPU == "xpu" && !m.UnifiedMemory
}

func measuredXPUGroup(m *Machine) bool {
	return measuredXPUCard(m) && slices.Contains(m.Capabilities, measuredXPUGroupCapability)
}

func hasMeasuredXPU(m *Machine) bool {
	return measuredLinuxRAM(m) &&
		cardStopKeep("xpu") > 0 && slices.Contains(m.Capabilities, measuredXPUCardCapability)
}

func measuredCardOffer(p MemoryPools, platform string) bool {
	return platform == "xpu" && p.Card != nil
}

// readsCardFree reports whether this worker reads the card's device-wide
// free memory. Without it, launch checks the card's own memory source.
func readsCardFree(d MachineDevice) bool {
	return workerMachineProbe().XeFreeMemory != nil && d.pciAddress != ""
}

func (w Worker) boundCards() []MachineDevice {
	if len(w.selectedDevices) != 0 {
		return w.selectedDevices
	}
	if w.selectedDevice == nil {
		return nil
	}
	return []MachineDevice{*w.selectedDevice}
}

// The worker's slack has already debited the remaining growth of attempts
// represented in the sample. Subtract newer offers once.
func (q *Queue) applyMeasuredCardRoom(m *Machine, d MachineDevice) {
	m.FreeMemoryGB, m.deviceReservationDebtGB = 0, 0
	pool, now := memoryPoolReading(m, "card/"+d.ID), q.clock.Now()
	if !q.freshMemoryPools(m, now) || !d.MemoryMeasured || m.MemoryError != "" ||
		pool == nil || pool.SlackGB == nil || pool.FreeGB == nil {
		if m.MemoryError == "" {
			m.MemoryError = "device memory sample unavailable"
		}
		return
	}
	name := "card/" + d.ID
	for _, r := range q.s.HostReleases {
		if !r.CPUOnly && q.batchReleaseOnTarget(r, m) &&
			sampledPoolAttempt(m, name, Execution{ID: r.Job, Attempt: r.Attempt}, r.Session) == nil {
			// A retained execution no longer reporting its footprint still
			// owns the card, even after a queue or worker restart.
			m.MemoryError = "device memory held until exact release"
			return
		}
	}
	var unseen float64
	for _, j := range q.liveJobs() {
		if batchReservesCapacity(j) && batchOnTarget(j, m) &&
			sampledPoolAttempt(m, name, Execution{ID: j.ID, Attempt: j.Attempt}, j.Session) == nil {
			unseen += deviceShareGB(j)
		}
	}
	room := min(*pool.SlackGB-unseen, d.BudgetGB-pool.CommitmentGB-unseen)
	m.FreeMemoryGB, m.deviceReservationDebtGB = max(0, room), max(0, -room)
}

func (q *Queue) cardReleaseCommitment(j *Job, m *Machine) float64 {
	if measuredXPUCard(m) {
		if a := sampledPoolAttempt(m, "card/"+m.Device, Execution{ID: j.ID, Attempt: j.Attempt}, j.Session); a != nil && a.CommitmentGB != nil {
			return *a.CommitmentGB
		}
	}
	return deviceShareGB(j)
}

func (w Worker) checkMeasuredCard(ctx context.Context, d MachineDevice, need, committed, hold float64) error {
	source := workerMachineProbe().XeFreeMemory
	if source == nil || d.pciAddress == "" {
		return checkMemoryPool(need, 0, 0, hold, false)
	}
	raw, err := source(ctx, d.pciAddress)
	keep := d.ReserveMemoryGB + cardStopKeep(d.Platform)
	available := min(raw, d.BudgetGB-committed+keep+hold)
	return checkMemoryPool(need, available, keep, hold, err == nil && validMemoryValue(raw))
}

func sampledCardCommitment(j *Job, s hostMemorySample, id string, now time.Time) (commitment, hold float64) {
	commitment = deviceShareGB(j)
	if reading, ok := s.cardReadings[id]; ok {
		commitment = max(commitment, reading.PeakGB, reading.GB)
		if reading.fresh(now, deviceMemorySamplePeriod) {
			return commitment, commitment - reading.GB
		}
		return commitment, commitment
	}
	if len(j.AllocatedDevices) > 1 {
		return commitment, commitment
	}
	commitment = max(commitment, s.devicePeakGB, s.deviceGB)
	if !s.deviceAt.IsZero() &&
		!now.Before(s.deviceAt) && now.Sub(s.deviceAt) < deviceMemorySampleFreshFor {
		return commitment, commitment - s.deviceGB
	}
	return commitment, commitment
}
