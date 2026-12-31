package learn

import (
	"cmp"
	"math/bits"
	"slices"
	"sort"
	"time"

	"mycelium/v7/contract"
)

// A PhaseEstimate is the empirical median and upper decile. Samples counts
// comparable measurements. Scope says how close the best available evidence
// was. Neither quantile is a deadline or a guarantee of room.
type PhaseEstimate struct {
	Typical, P90 time.Duration
	Samples      int
	Scope        string
}

type TimingEstimate struct {
	Run, Setup, Release, Restore PhaseEstimate
	RunLowerBound                time.Duration
}

// TimingQuery describes the route and the phase conditions at decision time.
// Elapsed bounds this very attempt and is never added to history.
type TimingQuery struct {
	contract.TimingWork
	Work, Inputs, Program                   contract.WorkKey
	Machine, Fingerprint, Variant           string
	InputBytes, TransferBytes, RestoreBytes uint64
	Elapsed                                 time.Duration
	Resuming, SaveOnStop                    bool
}

type timingPhase uint8

const (
	runPhase timingPhase = iota
	setupPhase
	releasePhase
	restorePhase
)

type timingSample struct {
	TimingQuery
	At    time.Time
	Value time.Duration
}

// TimingHistory retains bounded recent observations per project and machine.
// A broad fallback still stays inside its project. The fleet fallback only
// uses compatible routes with matching command evidence.
type TimingHistory map[string]map[string][4][]timingSample

const timingWindow = 256

// Add takes an attempt receipt at the time it became known to the queue.
func (h TimingHistory) Add(o contract.Observation) {
	t := o.Timing
	if t == nil || t.Project == "" || o.Machine == "" || o.Variant == "" || o.At.IsZero() {
		return
	}
	q := TimingQuery{
		TimingWork: t.TimingWork, Work: o.Work, Inputs: cmp.Or(t.Inputs, o.MemoryWork), Program: cmp.Or(t.Program, o.Program),
		Machine: o.Machine, Fingerprint: o.Fingerprint, Variant: o.Variant,
		InputBytes: t.InputBytes, TransferBytes: t.TransferBytes, RestoreBytes: t.RestoreBytes, Resuming: t.Resuming, SaveOnStop: t.SaveOnStop,
	}
	phases := [...]time.Duration{t.Run, t.Setup, t.Release, t.Restore}
	if o.Outcome != contract.OutcomeAccepted || o.Comparison.Invalidated {
		phases[runPhase] = 0
	}
	hosts := h[t.Project]
	history := hosts[o.Machine]
	for phase, value := range phases {
		if value <= 0 {
			continue
		}
		samples := history[phase]
		i := sort.Search(len(samples), func(i int) bool { return samples[i].At.After(o.At) })
		if i == 0 && len(samples) >= timingWindow && o.At.Before(samples[0].At) {
			continue
		}
		samples = slices.Insert(samples, i, timingSample{q, o.At, value})
		if len(samples) > timingWindow {
			samples = slices.Delete(samples, 0, 1)
		}
		if hosts == nil {
			hosts = make(map[string][4][]timingSample)
			h[t.Project] = hosts
		}
		history[phase] = samples
		hosts[o.Machine] = history
	}
}

// Predict uses only earlier receipts. With no compatible evidence the phase
// is unknown. Callers can retain the incumbent estimate, and cold placement
// remains subject to the usual admission checks.
func (h TimingHistory) Predict(q TimingQuery, now time.Time) TimingEstimate {
	out := TimingEstimate{RunLowerBound: max(0, q.Elapsed)}
	if q.Project == "" {
		return out
	}
	out.Run = h.phase(q, now, runPhase)
	out.Setup = h.phase(q, now, setupPhase)
	out.Release = h.phase(q, now, releasePhase)
	if q.Resuming {
		out.Restore = h.phase(q, now, restorePhase)
	}
	if out.Run.Samples > 0 {
		out.Run.Typical = max(out.Run.Typical, out.RunLowerBound)
		out.Run.P90 = max(out.Run.P90, out.RunLowerBound)
	}
	return out
}

// Weight disjoint groups from broad to close. Four close observations
// contribute half the weight of an available broader distribution. Sparse
// groups therefore cannot wipe out a supported upper tail.
func (h TimingHistory) phase(q TimingQuery, now time.Time, phase timingPhase) PhaseEstimate {
	var groups [5][]time.Duration
	for _, history := range h[q.Project] {
		samples := history[phase]
		end := sort.Search(len(samples), func(i int) bool { return !samples[i].At.Before(now) })
		if end == 0 {
			continue
		}
		fingerprint := samples[end-1].Fingerprint
		for _, s := range samples[:end] {
			if s.Fingerprint != fingerprint || now.Sub(s.At) > 7*24*time.Hour || s.Variant != q.Variant {
				continue
			}
			local := s.Machine == q.Machine
			if local && s.Fingerprint != q.Fingerprint {
				continue
			}
			if phase == releasePhase && s.SaveOnStop != q.SaveOnStop ||
				phase == setupPhase && s.Resuming != q.Resuming {
				continue
			}
			size, other := q.InputBytes, s.InputBytes
			switch phase {
			case setupPhase:
				size, other = q.TransferBytes, s.TransferBytes
			case restorePhase:
				size, other = q.RestoreBytes, s.RestoreBytes
			case releasePhase:
				size, other = 0, 0
			}
			near := closeSize(size, other)
			exact := q.Work != "" && q.Work == s.Work
			similar := q.Program != "" && q.Program == s.Program || q.Tool != "" && q.Tool == s.Tool
			switch {
			case local && exact && near && q.Inputs != "" && q.Inputs == s.Inputs:
				groups[4] = append(groups[4], s.Value)
			case local && exact && near:
				groups[3] = append(groups[3], s.Value)
			case local && similar && near:
				groups[2] = append(groups[2], s.Value)
			case local && (phase == runPhase || near):
				groups[1] = append(groups[1], s.Value)
			case near && (exact || similar):
				groups[0] = append(groups[0], s.Value)
			}
		}
	}

	type weighted struct {
		value  time.Duration
		weight float64
	}
	var values []weighted
	var n int
	var scope string
	scopes := [...]string{"fleet", "machine", "similar", "command", "inputs"}
	for i, group := range groups {
		if len(group) == 0 {
			continue
		}
		share := 1.0
		if len(values) > 0 {
			share = float64(len(group)) / float64(len(group)+4)
			for j := range values {
				values[j].weight *= 1 - share
			}
		}
		for _, value := range group {
			values = append(values, weighted{value, share / float64(len(group))})
		}
		n, scope = len(group), scopes[i]
	}
	if n == 0 {
		return PhaseEstimate{}
	}
	slices.SortFunc(values, func(a, b weighted) int {
		return cmp.Or(cmp.Compare(a.value, b.value), cmp.Compare(a.weight, b.weight))
	})
	var cumulative float64
	var median time.Duration
	for _, v := range values {
		cumulative += v.weight
		if median == 0 && cumulative >= .5-1e-12 {
			median = v.value
		}
		if cumulative >= .9-1e-12 {
			return PhaseEstimate{median, v.value, n, scope}
		}
	}
	return PhaseEstimate{median, values[len(values)-1].value, n, scope}
}

// Near each other on a log scale. Missing sizes can only match themselves.
func closeSize(a, b uint64) bool {
	if a == 0 || b == 0 {
		return a == b
	}
	return bits.Len64(max(a, b))-bits.Len64(min(a, b)) <= 2
}

// ShadowTimingInput supplies the phase conditions that the incumbent
// EstimateInput does not need.
type ShadowTimingInput struct {
	contract.EstimateInput
	Elapsed    time.Duration
	SaveOnStop bool
}

// ShadowEstimator exposes the experimental forecast alongside Estimate.
// Placement currently uses the incumbent Estimator interface.
type ShadowEstimator interface {
	contract.Estimator
	ShadowTiming(input ShadowTimingInput, v contract.Variant, m contract.MachineView, now time.Time) TimingEstimate
}

var _ ShadowEstimator = (*estimator)(nil)

func (e *estimator) ShadowTiming(input ShadowTimingInput, v contract.Variant, m contract.MachineView, now time.Time) TimingEstimate {
	kind := m.Inventory.KindFor(v.Target)
	return e.timing().Predict(TimingQuery{
		TimingWork: input.TimingWork, Work: input.Work, Inputs: input.MemoryWork, Program: input.Program,
		Machine: m.ID, Fingerprint: m.Inventory.Fingerprint, Variant: contract.VariantKeyOn(v, kind),
		InputBytes: input.InputBytes, TransferBytes: input.MissingBytes - min(input.MissingBytes, input.RestoreMissingBytes),
		RestoreBytes: input.RestoreBytes, Resuming: input.Resuming, Elapsed: input.Elapsed, SaveOnStop: input.SaveOnStop,
	}, now)
}
