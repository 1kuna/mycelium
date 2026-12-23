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
	Room    map[string]uint64 `json:"room,omitempty"`   // pool -> bytes safe to hand out now: free, less growth still expected
}

// How a running attempt can be taken off its machine, cheapest first.
const (
	MovableFreeze  = "freeze"
	MovableSave    = "save"
	MovableRestart = "restart"
)
