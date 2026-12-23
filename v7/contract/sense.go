package contract

// StallSense is the share of the last interval in which something waited, 0 to
// 1. A nil reading means this machine cannot say.
type StallSense struct {
	CPU        *float64 `json:"cpu,omitempty"`
	Memory     *float64 `json:"memory,omitempty"`      // at least one task waited for memory
	MemoryFull *float64 `json:"memory_full,omitempty"` // every task did
	Disk       *float64 `json:"disk,omitempty"`
}

// DeviceSense is one GPU's activity. Its memory stays in Sample.Pools.
type DeviceSense struct {
	ID   string   `json:"id"`
	Busy *float64 `json:"busy,omitempty"` // 0 to 1; nil means this machine cannot say
}

const (
	FillMore = "more" // output still rises: keep adding
	FillHold = "hold" // more on Limit's resource adds nothing
	FillLess = "less" // memory is short: the worker has frozen the cheapest work
)

// Fill is the worker's own measurement of whether more work would help. An
// empty Verdict comes from a worker that does not measure it.
type Fill struct {
	Verdict string            `json:"verdict,omitempty"`
	Why     string            `json:"why,omitempty"`    // plain reason, e.g. "output stopped rising at 9 jobs"
	Limit   string            `json:"limit,omitempty"`  // what binds: "cpu", "ram", "disk", a device ID or ""
	Output  float64           `json:"output,omitempty"` // the machine's total rate of work now
	Starts  int               `json:"starts,omitempty"` // jobs of unknown size that may start before the next reading; doubles while the machine takes them
	Room    map[string]uint64 `json:"room,omitempty"`   // pool -> bytes safe to hand out now: free, less growth still expected
}

// How a running attempt can be taken off its machine, cheapest first.
const (
	MovableFreeze  = "freeze"
	MovableSave    = "save"
	MovableRestart = "restart"
)

// Sharing is how runs on one kind of GPU ended, alone on their card and
// beside another process. A device fault there takes every process with it.
type Sharing struct {
	Alone        float64 `json:"alone,omitempty"`
	AloneFaults  float64 `json:"alone_faults,omitempty"`
	Shared       float64 `json:"shared,omitempty"`
	SharedFaults float64 `json:"shared_faults,omitempty"`
}

// Loss is how much more often a run is lost to a device fault when shared.
func (s Sharing) Loss() float64 {
	if s.Shared == 0 {
		return 0
	}
	return max(0, s.SharedFaults/s.Shared-s.AloneFaults/max(1, s.Alone))
}

// Safe says shared runs have shown they fault no more than runs alone do.
// One fault is added to both, so a few clean runs prove nothing.
func (s Sharing) Safe() bool {
	return s.Shared > 0 && (s.SharedFaults+1)/(s.Shared+1) <= 2*(s.AloneFaults+1)/(s.Alone+1)
}
