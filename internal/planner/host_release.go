package planner

import (
	"cmp"
	"slices"
	"time"
)

// HostRelease describes the headroom and eligible releases on one physical host.
type HostRelease struct {
	Candidates        []HostReleaseCandidate
	BuildHandBack     map[string]int // The last executing holder hands a core back to its preparation.
	FreeGB, NeedGB    float64
	RAMCapacityGB     float64
	CoreDeficit       int
	CoreCapacity      int
	PoolReclaim       bool
	PoolAllowsRelease bool // A measured allowance can support the demand after reclaim.
	AlreadyReleasing  bool
}

type HostReleaseCandidate struct {
	ID, Machine  string
	Tier         Tier
	RAM, Overage float64
	Cores, Calls int
	Engine       bool
	Stopping     bool
	Resumable    bool
	Started      time.Time
}

type HostReleasePlan struct {
	Stops   []string
	Recheck bool // Recheck live headroom after this release before asking for more.
}

func hostReleases(h HostRelease) *HostReleasePlan {
	released := make(map[string]int)
	capacity := func(set []HostReleaseCandidate) (ram float64, cores int) {
		clear(released)
		ram = h.FreeGB
		for _, v := range set {
			ram += v.RAM
			cores += v.Cores
			if count := h.BuildHandBack[v.Machine]; count > 0 {
				released[v.Machine]++
				if released[v.Machine] == count {
					cores--
				}
			}
		}
		return ram, cores
	}
	enough := func(set []HostReleaseCandidate) bool {
		ram, cores := capacity(set)
		return ram >= h.NeedGB && cores >= h.CoreDeficit
	}
	victims := slices.DeleteFunc(slices.Clone(h.Candidates), func(v HostReleaseCandidate) bool {
		_, cores := capacity([]HostReleaseCandidate{v})
		return v.RAM == 0 && cores == 0
	})
	if h.PoolReclaim {
		_, cores := capacity(victims)
		if !h.PoolAllowsRelease || cores < h.CoreDeficit {
			return nil
		}
		slices.SortFunc(victims, comparePoolRelease)
		var chosen []HostReleaseCandidate
		for _, v := range victims {
			ram, cores := capacity(chosen)
			if cores >= h.CoreDeficit && (ram > h.FreeGB || h.AlreadyReleasing) {
				break
			}
			if v.RAM > 0 || cores < h.CoreDeficit {
				chosen = append(chosen, v)
			}
		}
		ram, _ := capacity(chosen)
		if !h.AlreadyReleasing && ram <= h.FreeGB {
			return nil
		}
		return &HostReleasePlan{Stops: releaseIDs(chosen), Recheck: !enough(chosen)}
	}
	if !enough(victims) {
		return nil
	}
	var best HostReleaseCandidate
	var excess float64
	for _, v := range victims {
		ram, cores := capacity([]HostReleaseCandidate{v})
		if ram < h.NeedGB || cores < h.CoreDeficit {
			continue
		}
		over := max(0, ram-max(h.FreeGB, h.NeedGB))/max(1, h.RAMCapacityGB) +
			float64(max(0, cores-h.CoreDeficit))/float64(max(1, h.CoreCapacity))
		// Already stopping work incurs no new disruption, in any tier.
		if best.ID == "" || cmp.Or(prefer(v.Stopping, best.Stopping),
			compareReleaseTier(v, best), cmp.Compare(over, excess), cmp.Compare(v.ID, best.ID)) < 0 {
			best, excess = v, over
		}
	}
	if best.ID != "" {
		return &HostReleasePlan{Stops: []string{best.ID}}
	}
	// Release residency before commands. Later picks can make earlier ones
	// redundant, so prune in reverse order.
	slices.SortFunc(victims, func(a, b HostReleaseCandidate) int {
		if a.Engine && b.Engine {
			return cmp.Or(cmp.Compare(a.Calls, b.Calls), cmp.Compare(a.ID, b.ID))
		}
		return cmp.Or(prefer(a.Engine, b.Engine), cmp.Compare(a.Tier, b.Tier), cmp.Compare(a.ID, b.ID))
	})
	var chosen []HostReleaseCandidate
	for _, v := range victims {
		ram, cores := capacity(chosen)
		if ram >= h.NeedGB && cores >= h.CoreDeficit {
			break
		}
		if ram < h.NeedGB && v.RAM > 0 || cores < h.CoreDeficit {
			chosen = append(chosen, v)
		}
	}
	for i := len(chosen) - 1; i >= 0; i-- {
		if remaining := slices.Delete(slices.Clone(chosen), i, i+1); enough(remaining) {
			chosen = remaining
		}
	}
	if !enough(chosen) {
		return nil
	}
	return &HostReleasePlan{Stops: releaseIDs(chosen)}
}

func compareReleaseTier(a, b HostReleaseCandidate) int {
	if a.Stopping && b.Stopping {
		return 0
	}
	return cmp.Compare(a.Tier, b.Tier)
}

func comparePoolRelease(a, b HostReleaseCandidate) int {
	if byTier := cmp.Compare(a.Tier, b.Tier); byTier != 0 {
		return byTier
	}
	if a.Engine || b.Engine {
		return cmp.Or(prefer(!a.Engine, !b.Engine), cmp.Compare(a.Calls, b.Calls), cmp.Compare(a.ID, b.ID))
	}
	return cmp.Or(cmp.Compare(b.Overage, a.Overage), prefer(a.Resumable, b.Resumable),
		prefer(a.Started.IsZero(), b.Started.IsZero()), b.Started.Compare(a.Started), cmp.Compare(a.ID, b.ID))
}

func releaseIDs(victims []HostReleaseCandidate) []string {
	ids := make([]string, 0, len(victims))
	for _, v := range victims {
		ids = append(ids, v.ID)
	}
	return ids
}
