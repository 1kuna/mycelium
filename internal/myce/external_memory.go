package myce

import (
	"fmt"
	"maps"
	"math"
	"math/bits"
	"sort"
	"time"
)

// HostMemoryObservation is simultaneous best-effort host used RAM and current
// worker/descendant RSS. It never uses
// reservations or historical attempt peaks. Unknown attribution does not
// invalidate the independent physical-memory measurement.
type HostMemoryObservation struct {
	BaselineVersion int `json:"baseline_version,omitempty"`
	// Quiescent is a worker-local zero-custody assertion. The queue must also
	// reconcile whole-host custody before using UsedGB as a baseline.
	Quiescent bool    `json:"quiescent_v1,omitempty"`
	ReserveGB float64 `json:"reserve_gb,omitempty"`
	// AttributionUnknown excludes a physical sample from owners' history
	// when an overlapping local dev runtime prevents qualification.
	AttributionUnknown bool    `json:"attribution_unknown,omitempty"`
	TotalGB            float64 `json:"total_gb"`
	UsedGB             float64 `json:"used_gb"`
	MyceliumGB         float64 `json:"mycelium_gb"`
}
type externalMemoryBucket struct {
	Quiescent  *externalMemoryBucket `json:"quiescent_v1,omitempty"`
	Windows    uint64                `json:"windows,omitempty"`
	ByteCounts map[uint8]uint64      `json:"byte_counts,omitempty"`
	ByteMax    map[uint8]float64     `json:"byte_max,omitempty"`
	// Idle quantiles use lower endpoints: binning must never erase variation.
	ByteMin map[uint8]float64 `json:"byte_min,omitempty"`
	Values  map[uint64]uint64 `json:"values,omitempty"`
	End     time.Time         `json:"end,omitempty"`
	Start   time.Time         `json:"start"`
	Counts  map[uint8]uint32  `json:"counts"`
	MaxGB   float64           `json:"max_gb"`
	PeakAt  time.Time         `json:"peak_at"`
}
type externalMemoryRing struct {
	Rebase       *hostMemoryRebase             `json:"rebase,omitempty"`
	RebasedFrom  time.Time                     `json:"rebased_from,omitzero"`
	WasQuiescent bool                          `json:"was_quiescent,omitempty"`
	Slots        int                           `json:"slots,omitempty"`
	LastAt       time.Time                     `json:"last_at,omitempty"`
	Cadence      time.Duration                 `json:"cadence,omitempty"`
	Buckets      map[int]*externalMemoryBucket `json:"buckets"`
}
type ExternalMemoryWindow struct {
	Windows uint64    `json:"windows,omitempty"`
	Samples uint64    `json:"samples"`
	Buckets int       `json:"buckets"`
	P50GB   float64   `json:"p50_gb"`
	P95GB   float64   `json:"p95_gb"`
	MaxGB   float64   `json:"max_gb"`
	PeakAt  time.Time `json:"peak_at"`
	FirstAt time.Time `json:"first_bucket_at"`
	LastAt  time.Time `json:"last_bucket_at"`
}

// Summary keeps missing observations visibly unknown in text status.
func (w ExternalMemoryWindow) Summary() string {
	if w.Samples == 0 {
		return "unknown (no samples)"
	}
	return fmt.Sprintf("%.2f/%.2f/%.2f GiB (peak %s; %d samples)", w.P50GB, w.P95GB, w.MaxGB, w.PeakAt.Format(time.RFC3339), w.Samples)
}

type ExternalMemoryHistory struct {
	// This separately qualified history never consumes legacy RSS residuals.
	Quiescent         *ExternalMemoryHistory    `json:"quiescent_v1,omitempty"`
	RebaseRequestedAt time.Time                 `json:"rebase_requested_at,omitzero"`
	RebaseProgress    *HostMemoryRebaseProgress `json:"rebase_progress,omitempty"`
	RebasedFrom       time.Time                 `json:"rebased_from,omitzero"`
	Day               ExternalMemoryWindow      `json:"24h"`
	Week              ExternalMemoryWindow      `json:"7d"`
}

func externalBinUpper(i int) float64 {
	if i == 0 {
		return 0
	}
	return .125 * math.Pow(1.2, float64(i-1))
}
func (q *Queue) recordExternalMemory(m *Machine) hostMemoryQuiescence {
	o := m.MemoryObservation
	if !validHostMemoryObservation(o) {
		return memoryUnavailable
	}
	host := hostID(m)
	if o.AttributionUnknown {
		// The physical reading remains usable for pressure. A local dev
		// workload can neither contribute a peak nor extend an idle window.
		if r := q.s.ExternalMemory[host]; r != nil && r.WasQuiescent {
			next := *r
			next.WasQuiescent = false
			q.touchCatalog("external_memory/" + host)
			q.s.ExternalMemory[host] = &next
		}
		return memoryDevWorkload
	}
	if q.s.ExternalMemory == nil {
		q.s.ExternalMemory = map[string]*externalMemoryRing{}
	}
	q.touchCatalog("external_memory/" + host)
	r := q.s.ExternalMemory[host]
	if r == nil {
		r = &externalMemoryRing{Buckets: map[int]*externalMemoryBucket{}}
		q.s.ExternalMemory[host] = r
	}
	// Published rings/buckets are immutable generations, borrowed by status and
	// undo without copying history while control is locked.
	copy := *r
	r = &copy
	r.Buckets = maps.Clone(r.Buckets)
	q.s.ExternalMemory[host] = r
	now := q.clock.Now()
	wasQuiescent := r.WasQuiescent && !r.LastAt.IsZero() && !now.Before(r.LastAt) && now.Sub(r.LastAt) < q.machineLossTimeout(m.ID)
	qualification := q.hostMemoryQuiescence(m)
	r.WasQuiescent = qualification == memoryIdle
	r.LastAt = now
	width := externalBucketSpan(r.Slots)
	start := now.Truncate(width)
	index := externalBucketIndex(now, r.Slots)
	b := r.Buckets[index]
	if b == nil || !b.Start.Equal(start) {
		b = &externalMemoryBucket{Start: start}
	} else {
		cloned := *b
		b = &cloned
	}
	b.ByteCounts, b.ByteMax = maps.Clone(b.ByteCounts), maps.Clone(b.ByteMax)
	if b.ByteCounts == nil {
		b.ByteCounts = map[uint8]uint64{}
		b.ByteMax = map[uint8]float64{}
	}
	r.Buckets[index] = b
	b.End = now
	v := o.UsedGB - o.MyceliumGB
	// One bin per bit of an addressable byte count. Values beyond the physical
	// uint64 address range saturate in the final bin; exact observed maxima stay.
	bytes := uint64(min(float64(^uint64(0)>>1), math.Ceil(v*(1<<30))))
	bin := uint8(bits.Len64(bytes))
	b.ByteCounts[bin]++
	b.ByteMax[bin] = max(b.ByteMax[bin], v)
	if b.PeakAt.IsZero() || v > b.MaxGB {
		b.MaxGB, b.PeakAt = v, now
	}
	if r.WasQuiescent {
		// No RSS subtraction: idle worker/control overhead and uncharged driver
		// memory stay protected. Shared RSS can never grant fictitious capacity.
		idle := &externalMemoryBucket{Start: start}
		if b.Quiescent != nil {
			*idle = *b.Quiescent
		}
		if !wasQuiescent {
			idle.Windows++
		}
		idle.observeIdle(now, o.UsedGB)
		b.Quiescent = idle
	}
	return qualification
}

// observeIdle mutates only this generation, including the histogram.
func (b *externalMemoryBucket) observeIdle(at time.Time, used float64) {
	b.ByteCounts, b.ByteMax, b.ByteMin = maps.Clone(b.ByteCounts), maps.Clone(b.ByteMax), maps.Clone(b.ByteMin)
	if b.ByteCounts == nil {
		b.ByteCounts, b.ByteMax = map[uint8]uint64{}, map[uint8]float64{}
	}
	if b.ByteMin == nil {
		b.ByteMin = map[uint8]float64{}
	}
	b.End = at
	bin := uint8(bits.Len64(uint64(min(float64(^uint64(0)>>1), math.Ceil(used*(1<<30))))))
	if prior, ok := b.ByteMin[bin]; !ok || used < prior {
		b.ByteMin[bin] = used
	}
	b.ByteCounts[bin]++
	b.ByteMax[bin] = max(b.ByteMax[bin], used)
	if b.PeakAt.IsZero() || used > b.MaxGB {
		b.MaxGB, b.PeakAt = used, at
	}
}
func (r *externalMemoryRing) window(now time.Time, duration time.Duration) ExternalMemoryWindow {
	var w ExternalMemoryWindow
	values := map[float64]uint64{}
	// Include only actual sample intervals intersecting this public query window.
	cutoff := now.Add(-duration)
	for _, b := range r.Buckets {
		if b.PeakAt.IsZero() || maxTime(b.Start, b.End).Before(cutoff) || b.Start.After(now) {
			continue
		}
		w.Buckets++
		w.Windows += b.Windows
		if w.FirstAt.IsZero() || b.Start.Before(w.FirstAt) {
			w.FirstAt = b.Start
		}
		if b.Start.After(w.LastAt) {
			w.LastAt = b.Start
		}
		for i, n := range b.Counts {
			values[externalBinUpper(int(i))] += uint64(n)
			w.Samples += uint64(n)
		}
		for bin, n := range b.ByteCounts {
			value := b.ByteMax[bin]
			if lower, ok := b.ByteMin[bin]; ok {
				value = lower
			}
			values[value] += n
			w.Samples += n
		}
		for value, n := range b.Values {
			values[math.Float64frombits(value)] += n
			w.Samples += n
		}
		if w.PeakAt.IsZero() || b.MaxGB > w.MaxGB || b.MaxGB == w.MaxGB && b.PeakAt.Before(w.PeakAt) {
			w.MaxGB, w.PeakAt = b.MaxGB, b.PeakAt
		}
	}
	ordered := make([]float64, 0, len(values))
	for value := range values {
		ordered = append(ordered, value)
	}
	sort.Float64s(ordered)
	quantile := func(p float64) float64 {
		target := uint64(math.Ceil(float64(w.Samples) * p))
		var n uint64
		for _, value := range ordered {
			n += values[value]
			if n >= target {
				return min(w.MaxGB, value)
			}
		}
		return w.MaxGB
	}
	if w.Samples > 0 {
		w.P50GB, w.P95GB = quantile(.5), quantile(.95)
	}
	return w
}
func (q *Queue) externalMemoryStatus(host string) *ExternalMemoryHistory {
	r := q.s.ExternalMemory[host]
	if r == nil {
		return nil
	}
	now := q.clock.Now()
	h := &ExternalMemoryHistory{Day: r.window(now, 24*time.Hour), Week: r.window(now, 7*24*time.Hour)}
	if r.Rebase != nil {
		h.RebaseRequestedAt = r.Rebase.RequestedAt
		h.RebaseProgress = r.Rebase.progress()
	}
	if now.Sub(r.RebasedFrom) < 7*24*time.Hour {
		h.RebasedFrom = r.RebasedFrom
	}
	idle := r.quiescentRing()
	if len(idle.Buckets) > 0 {
		h.Quiescent = &ExternalMemoryHistory{Day: idle.window(now, 24*time.Hour), Week: idle.window(now, 7*24*time.Hour)}
	}
	return h
}

func (r *externalMemoryRing) quiescentRing() externalMemoryRing {
	idle := externalMemoryRing{Buckets: map[int]*externalMemoryBucket{}}
	for key, b := range r.Buckets {
		if b.Quiescent != nil {
			idle.Buckets[key] = b.Quiescent
		}
	}
	return idle
}

// The public longest query window supplies the coverage horizon. The number
// of subdivisions is measured from storage/memory and serialization cost.
func externalBucketSpan(slots int) time.Duration {
	return max(time.Nanosecond, 7*24*time.Hour/time.Duration(max(1, slots)))
}

func externalBucketIndex(at time.Time, slots int) int {
	width := externalBucketSpan(slots)
	return int(at.Truncate(width).UnixNano() / int64(width) % int64(max(1, slots)+1))
}
