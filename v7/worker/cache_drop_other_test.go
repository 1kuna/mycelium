//go:build !windows

package worker

import (
	"mycelium/v7/contract"
	"mycelium/v7/follow"
)

func cacheDropTestProber(prober contract.Prober) contract.Prober {
	// Keep testing that the guest wrapper forwards cache drops.
	return &follow.Mover{Prober: prober}
}
