package contract

import "time"

// DeviceMemoryFreshFor bounds the difference between an asynchronous device
// reading and the host sample it is paired with.
const DeviceMemoryFreshFor = 5 * MemoryPeriod

// MemoryStopReading holds the sample behind a stop. At is the sample time,
// which may precede the stop order. Pool names follow the grant.
type MemoryStopReading struct {
	At    time.Time           `json:"sample_at"`
	Pools map[string]StopPool `json:"pools"`
}

type StopPool struct {
	FootprintBytes *uint64 `json:"footprint_bytes,omitempty"`
	FreeBytes      uint64  `json:"free_bytes"`
	ReserveBytes   uint64  `json:"reserve_bytes"`
	Pressure       bool    `json:"pressure"`
}

func (s Sample) MemoryAtStop(ref AttemptRef) *MemoryStopReading {
	if s.At.IsZero() || s.MemoryStale || len(s.Pools) == 0 {
		return nil
	}
	var foot map[string]uint64
	for _, r := range s.Attempts {
		if r.Ref == ref && !r.Incomplete {
			foot = r.Footprint
			break
		}
	}
	out := &MemoryStopReading{At: s.At, Pools: map[string]StopPool{}}
	for _, p := range s.Pools {
		b, ok := foot[p.Name]
		if p.Name != "ram" && !ok {
			continue
		}
		pool := StopPool{FreeBytes: p.FreeBytes, ReserveBytes: p.ReserveBytes, Pressure: p.Pressure || p.OSWarning}
		if ok {
			pool.FootprintBytes = &b
		}
		out.Pools[p.Name] = pool
	}
	if len(out.Pools) == 0 {
		return nil
	}
	return out
}

// Releasable excludes daemon-owned containers that outlive a stop.
func (r AttemptReading) Releasable(pool string) uint64 {
	n := r.Footprint[pool]
	return n - min(n, r.ContainerUse[pool])
}
