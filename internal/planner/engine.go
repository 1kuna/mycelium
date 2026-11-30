package planner

import (
	"cmp"
	"slices"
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

type EngineRoute struct {
	ID, Machine        string
	Host               HostValue
	RecheckRAM         bool
	Stops, Disruptions int
	Readiness          int // Ready, loading, then cold.
	TransferSeconds    float64
}

func chooseEngine(routes []EngineRoute) string {
	if len(routes) == 0 {
		return ""
	}
	return slices.MinFunc(routes, func(a, b EngineRoute) int {
		return cmp.Or(prefer(!a.RecheckRAM, !b.RecheckRAM),
			cmp.Compare(a.Stops, b.Stops), cmp.Compare(a.Disruptions, b.Disruptions),
			cmp.Compare(a.Readiness, b.Readiness), CompareHostValue(a.Host, b.Host),
			cmp.Compare(a.TransferSeconds, b.TransferSeconds), cmp.Compare(a.Machine, b.Machine), cmp.Compare(a.ID, b.ID))
	}).ID
}
