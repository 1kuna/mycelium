package myce

import (
	"maps"
	"slices"
	"time"
)

const (
	memoryPeakWindow  = 20
	memoryRatioWindow = 200
)

// Host and card observations use separate histories even when recorded by
// the same attempt. Card count is part of the exact identity.
type memoryEvidenceKey struct {
	Platform string
	Pool     string
	Family   string
	Exact    string
}

type memoryEvidencePoint struct {
	Key     memoryEvidenceKey
	At      time.Time
	Peak    float64
	Limited bool
}

type memoryPoolEstimate struct {
	TypicalGB    float64                `json:"typical_gb"`
	ChargeGB     float64                `json:"charge_gb"`
	Evidence     memoryEstimateEvidence `json:"evidence"`
	Alone        bool                   `json:"alone,omitempty"`
	HeldGB       float64                `json:"held_gb,omitempty"`
	PeakGB       float64                `json:"peak_gb,omitempty"`
	PriorPeakGB  float64                `json:"prior_peak_gb,omitempty"`
	Learned      bool                   `json:"learned,omitempty"`
	RetryFloorGB float64                `json:"-"`
}

type memoryEstimateEvidence struct {
	Level string `json:"level"`
	Runs  int    `json:"runs"`
}

type memoryEvidenceSeries struct {
	Peaks     []float64
	Lower     float64
	Raise     *memoryRaise `json:",omitempty"`
	HighWater float64      `json:",omitempty"`
	// Completed production footprints can bound demand even when sampling
	// gaps prevent the run from qualifying shared-device custody.
	CompletedRAMPeaks []float64 `json:",omitempty"`
	// Trailing entries of Peaks, with an empty identity for an unbound sample.
	// Older queues can still use Peaks without input coverage.
	CardInputs []string `json:",omitempty"`
	// Trailing entries of Peaks. Zero means no declared decoded duration.
	CardSeconds []float64 `json:",omitempty"`
}

type memoryEvidence struct {
	exact            map[memoryEvidenceKey]memoryEvidenceSeries
	family           map[memoryEvidenceKey]memoryEvidenceSeries
	first            map[memoryEvidenceKey][]float64
	writes           map[memoryEvidenceRowKey]any
	owners           map[memoryEvidenceKey]memoryOwnersHold
	gpuSharing       map[gpuSharingKey]gpuSharingHistory
	gpuSharingWrites map[gpuSharingKey]gpuSharingHistory
}

func (e *memoryEvidence) stage() *memoryEvidence {
	return &memoryEvidence{
		exact: maps.Clone(e.exact), family: maps.Clone(e.family), first: maps.Clone(e.first),
		writes:     map[memoryEvidenceRowKey]any{},
		owners:     maps.Clone(e.owners),
		gpuSharing: e.gpuSharing,
	}
}

func newMemoryEvidence() *memoryEvidence {
	return &memoryEvidence{
		exact:      map[memoryEvidenceKey]memoryEvidenceSeries{},
		family:     map[memoryEvidenceKey]memoryEvidenceSeries{},
		first:      map[memoryEvidenceKey][]float64{},
		owners:     map[memoryEvidenceKey]memoryOwnersHold{},
		gpuSharing: map[gpuSharingKey]gpuSharingHistory{},
	}
}

func (k memoryEvidenceKey) familyKey() memoryEvidenceKey {
	k.Exact = ""
	return k
}

func (k memoryEvidenceKey) platformKey() memoryEvidenceKey {
	return memoryEvidenceKey{Platform: k.Platform, Pool: k.Pool}
}

func memoryMedian(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	return sorted[(len(sorted)-1)/2]/2 + sorted[len(sorted)/2]/2
}

func appendMemoryValue[T any](values []T, value T, limit int) []T {
	if len(values) == limit {
		values = values[1:]
	}
	return append(slices.Clone(values), value)
}

func (e *memoryEvidence) observe(p memoryEvidencePoint) {
	if !validRate(p.Peak) || p.Key.Platform == "" || p.Key.Family == "" || p.Key.Exact == "" {
		return
	}
	k := p.Key
	exact := e.exact[k]
	if p.Limited {
		exact.Lower = max(exact.Lower, p.Peak)
		e.exact[k] = exact
		e.write(memoryEvidenceRowKey{kind: "exact", key: k}, exact)
		return
	}
	familyKey, platformKey := k.familyKey(), k.platformKey()
	family := e.family[familyKey]
	if len(family.Peaks) == 0 {
		e.first[platformKey] = appendMemoryValue(e.first[platformKey], p.Peak, memoryRatioWindow)
		e.write(memoryEvidenceRowKey{kind: "first", key: platformKey}, e.first[platformKey])
	}
	exact.Peaks = appendMemoryValue(exact.Peaks, p.Peak, memoryPeakWindow)
	family.Peaks = appendMemoryValue(family.Peaks, p.Peak, memoryPeakWindow)
	e.exact[k], e.family[familyKey] = exact, family
	e.write(memoryEvidenceRowKey{kind: "exact", key: k}, exact)
	e.write(memoryEvidenceRowKey{kind: "family", key: familyKey}, family)
}

// A staged copy that also carries the pending rows, so one writer group can
// undo a failed request without losing the rows of the requests before it.
func (e *memoryEvidence) restage() *memoryEvidence {
	s := e.stage()
	s.gpuSharing = maps.Clone(e.gpuSharing)
	s.writes, s.gpuSharingWrites = maps.Clone(e.writes), maps.Clone(e.gpuSharingWrites)
	return s
}
