package planner

import (
	"cmp"
	"slices"
	"time"
)

// HostValue describes the supply of capabilities on the physical host.
// Unknown inventory has no implied spare capacity.
type HostValue struct {
	LastResort bool
	Known      bool
	Scarcity   []int
	RAMGB      float64
}

func CompareHostValue(a, b HostValue) int {
	if order := cmp.Or(prefer(!a.LastResort, !b.LastResort), prefer(a.Known, b.Known)); order != 0 {
		return order
	}
	if !a.Known {
		return 0
	}
	return cmp.Or(slices.Compare(a.Scarcity, b.Scarcity), cmp.Compare(a.RAMGB, b.RAMGB))
}

// ReleaseRoute is an engine or batch route after exact release obligations
// have been projected. Completion is supplied for batch routes.
type ReleaseRoute struct {
	ID, Machine        string
	Host               HostValue
	RecheckRAM         bool
	Stops, Disruptions int
	Readiness          int // Ready, loading, then cold.
	TransferSeconds    float64
	Completion         *Completion
	Moves              []Move
}

type Completion struct {
	Known       bool
	Group       string
	Seconds     float64
	Target      string
	DeviceHost  string // Present only for a single modern device.
	LastUsed    time.Time
	Assignments uint64
}

// CompareCompletion retains the measured-duration and interruption ordering.
// A tie between single cards on one host prefers the least recently used.
func CompareCompletion(a, b Completion, stable bool) (int, bool) {
	if a.Known != b.Known {
		return prefer(a.Known, b.Known), true
	}
	if !a.Known {
		order := cmp.Compare(a.Seconds, b.Seconds)
		return order, order != 0
	}
	order := cmp.Or(cmp.Compare(a.Group, b.Group), cmp.Compare(a.Seconds, b.Seconds))
	if order == 0 && stable {
		if a.DeviceHost != "" && a.DeviceHost == b.DeviceHost {
			order = cmp.Or(a.LastUsed.Compare(b.LastUsed), cmp.Compare(a.Assignments, b.Assignments))
		}
		order = cmp.Or(order, cmp.Compare(a.Target, b.Target))
	}
	return order, true
}

// PreparationRoute ranks already qualified targets for setup and drain
// backfill. Held capacity never becomes an immediate offer.
type PreparationRoute struct {
	Host       HostValue
	NativeCPU  bool
	Tenants    int
	Affinity   int
	Preferred  bool
	Completion Completion
	ModelReady bool
	Setup      float64
}

// PreferPreparation compares qualified routes. An unstable tie leaves the current preparation in place.
func PreferPreparation(a, b PreparationRoute, stable bool) bool {
	if rank := cmp.Or(CompareHostValue(a.Host, b.Host), prefer(a.NativeCPU, b.NativeCPU),
		cmp.Compare(a.Tenants, b.Tenants), cmp.Compare(b.Affinity, a.Affinity), prefer(a.Preferred, b.Preferred)); rank != 0 {
		return rank < 0
	}
	if rank, known := CompareCompletion(a.Completion, b.Completion, stable); known {
		return rank < 0
	}
	if rank := cmp.Or(prefer(a.ModelReady, b.ModelReady), cmp.Compare(a.Setup, b.Setup)); rank != 0 {
		return rank < 0
	}
	if !stable {
		return false
	}
	x, y := a.Completion, b.Completion
	if x.DeviceHost != "" && x.DeviceHost == y.DeviceHost {
		if rank := cmp.Or(x.LastUsed.Compare(y.LastUsed), cmp.Compare(x.Assignments, y.Assignments)); rank != 0 {
			return rank < 0
		}
	}
	return (a.Host.Known || b.Host.Known) && x.Target < y.Target
}

func chooseReleaseRoute(routes []ReleaseRoute) ReleaseRoute {
	if len(routes) == 0 {
		return ReleaseRoute{}
	}
	return slices.MinFunc(routes, func(a, b ReleaseRoute) int {
		order := cmp.Or(prefer(!a.RecheckRAM, !b.RecheckRAM),
			cmp.Compare(a.Stops, b.Stops), cmp.Compare(a.Disruptions, b.Disruptions),
			cmp.Compare(a.Readiness, b.Readiness), CompareHostValue(a.Host, b.Host))
		if order != 0 {
			return order
		}
		if a.Completion != nil && b.Completion != nil {
			rank, _ := CompareCompletion(*a.Completion, *b.Completion, true)
			return rank
		}
		return cmp.Or(cmp.Compare(a.TransferSeconds, b.TransferSeconds),
			cmp.Compare(a.Machine, b.Machine), cmp.Compare(a.ID, b.ID))
	})
}
