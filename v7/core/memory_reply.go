package core

import (
	"maps"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// mergePeakSamples keeps the observations independent of learning's
// balanced device estimate and of the attempt's eventual outcome.
func mergePeakSamples(prior, next, expected map[string]uint64) map[string]uint64 {
	var merged map[string]uint64
	for pool, bytes := range next {
		if _, granted := expected[pool]; !granted {
			continue
		}
		if old, sampled := prior[pool]; sampled && old >= bytes {
			continue
		}
		if merged == nil {
			merged = make(map[string]uint64, len(prior)+len(next))
			maps.Copy(merged, prior)
		}
		merged[pool] = bytes
	}
	if merged == nil {
		return prior
	}
	return merged
}

// Prefer the planner's triggering sample for a queue order. Replace it
// when the worker reports a different stop, such as an escalated R4 kill.
func recordWorkerStop(a *store.Attempt, kind contract.StopCause, reading *contract.MemoryStopReading) {
	if reading != nil && (a.MemoryAtStop == nil || a.Stop != nil && kind != "" && kind != a.Stop.Cause) {
		a.MemoryAtStop = reading
	}
	if kind != "" {
		a.WorkerStop = kind
	}
}

func attemptMemory(a *store.Attempt) contract.AttemptMemory {
	out := contract.AttemptMemory{Attempt: a.Ref.Attempt, Machine: a.Machine, Session: a.Session}
	if len(a.Peaks) > 0 || len(a.PeakSamples) > 0 {
		// Keep the existing summary fields, including the legacy balanced
		// card peak. The individual samples are in pools_gb.
		p := &contract.MemoryPeak{
			HostGB:   memoryGiB(max(a.PeakSamples["ram"], a.Peaks["ram"].Bytes)),
			DeviceGB: memoryGiB(a.Peaks["card"].Bytes),
		}
		if _, ok := a.Peaks["ram"]; a.UnifiedMemory && (ok || len(a.PeakSamples) > 0) {
			p.CombinedHostGB = &p.HostGB
		}
		if len(a.PeakSamples) != 0 {
			p.PoolsGB = make(map[string]float64, len(a.PeakSamples))
			var device float64
			for pool, bytes := range a.PeakSamples {
				p.PoolsGB[pool] = memoryGiB(bytes)
				if pool != "ram" {
					device += p.PoolsGB[pool]
				}
			}
			if len(a.Devices) == 1 {
				p.DeviceGB = max(p.DeviceGB, device)
			}
		}
		out.MemoryPeak = p
	}
	if len(a.Expected) != 0 {
		envelope := &contract.MemoryEnvelope{Machine: a.Machine, Enforcement: "scheduler",
			HostGB: memoryGiB(a.Expected["ram"]), Pools: make(map[string]contract.MemoryPoolCharge, len(a.Expected))}
		if a.EnforceDeviceMemory {
			envelope.Enforcement = "cgroup-v2-dmem"
			if len(a.CappedDevices) > 0 {
				envelope.Enforcement = "mixed"
			}
		}
		envelope.Source = a.MemorySources["ram"]
		if envelope.Source == "" {
			envelope.Source = "unknown" // grants made before provenance was stored
		}
		for pool, bytes := range a.Expected {
			charge := contract.MemoryPoolCharge{GiB: memoryGiB(bytes), Source: a.MemorySources[pool],
				Enforced: slices.Contains(a.Devices, pool) && contract.CapsDevice(a.EnforceDeviceMemory, a.CappedDevices, pool)}
			envelope.Pools[pool] = charge
			if pool != "ram" {
				envelope.DeviceGB += charge.GiB
				if charge.Source != "" && charge.Source != envelope.Source {
					envelope.Source = "mixed"
				}
			}
		}
		out.MemoryEnvelope = envelope
	}
	kind := a.WorkerStop
	if kind == "" && a.Stop != nil {
		kind = a.Stop.Cause
	}
	if kind == "" && a.Cause != nil {
		switch {
		case a.Cause.Operation == "stop":
			kind = contract.StopCause(a.Cause.Code)
		case a.Cause.Code == contract.CauseMemoryOverExpected || a.Cause.Code == contract.CauseDeviceMemoryLimit || a.Cause.Code == "memory_killed":
			kind = contract.StopMemory
		case a.Cause.Code == "wall_time_exceeded":
			kind = "wall_time"
		}
	}
	if kind != "" || a.Outcome == contract.OutcomeHostFault || a.Outcome == contract.OutcomeCancelled {
		out.Stop = &contract.AttemptStop{Kind: kind, Outcome: a.Outcome, Cause: a.Cause, Readings: a.MemoryAtStop}
	}
	return out
}

func memoryGiB(bytes uint64) float64 { return float64(bytes) / (1 << 30) }
