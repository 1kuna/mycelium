package room

import (
	"cmp"
	"strings"
	"time"

	"mycelium/v7/contract"
)

// Cores is how many cores a machine lends, and how many of those the programs
// outside Mycelium leave.
func Cores(inv *contract.Inventory, outside float64) (lends, left float64) {
	all := float64(inv.LogicalCPUs)
	lends = all
	if inv.Role == "interactive" && inv.SliceCores > 0 {
		lends = min(lends, inv.SliceCores)
	}
	return lends, max(0, min(lends, all-outside))
}

// Claim is what a job that is there can ask of the processors.
type Claim struct {
	Tier   int  // JobTier
	Device bool // it feeds a GPU, which would sit idle too
	Stated bool
	Cores  float64 // what it stated, or was granted if that is more
	Since  time.Time
	Job    string
}

// ClaimOf is the claim of a job that runs v, or nil when that is unknown. One
// that states a single core gets what a job that says nothing gets.
func ClaimOf(v *contract.Variant, granted float64, tier int, device bool, since time.Time, job string) Claim {
	c := Claim{Tier: tier, Device: device, Cores: granted, Since: since, Job: job}
	if v != nil && max(v.CPUCores, v.MinCPUCores) > 1 {
		c.Stated, c.Cores = true, max(granted, float64(v.CPUCores), float64(v.MinCPUCores))
	}
	return c
}

// awaited says whether someone waits on its work now.
func (c Claim) awaited() bool { return c.Tier <= contract.JobTier("interactive", "low") }

func (c Claim) before(o Claim) bool {
	last := func(c Claim) int {
		switch {
		case c.Device:
			return 0
		case c.Stated:
			return 1
		}
		return 2
	}
	return cmp.Or(cmp.Compare(c.Tier, o.Tier), cmp.Compare(last(c), last(o)), c.Since.Compare(o.Since), strings.Compare(c.Job, o.Job)) < 0
}

// Own is how many of a machine's cores c gets whenever it wants them, beside
// the others there. They are handed out by rank, and within a rank to work on a
// GPU first, then to work that states its cores, then by age. A quiet job's
// cores go to anyone who can use them, so jobs may well ask for more than there
// is. Each then keeps its own, and the rest give back what they borrowed. Work
// that someone waits on always has all of its cores.
func Own(cores float64, c Claim, others []Claim) float64 {
	if c.awaited() {
		return c.Cores
	}
	for _, o := range others {
		if o.before(c) {
			cores -= o.Cores
		}
	}
	return max(0, min(cores, c.Cores))
}
