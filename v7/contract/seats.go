package contract

import "time"

// Routes of a queue that several machines hold (#1176).
const (
	RouteSeatAsk    = "POST /api/standbys/ask"    // a worker: should this machine hold a copy?
	RouteSeatReport = "POST /api/standbys/report" // a member: how far its copy is
)

// QueueSettings are how the queue's home was set up. A machine that takes over
// goes by them. A health hook is a program on the home alone.
type QueueSettings struct {
	Planner       string        `json:"planner,omitempty"`
	RebuildFor    []string      `json:"rebuild_for,omitzero"`
	RebuildOnly   []string      `json:"rebuild_projects,omitzero"`
	Shadow        string        `json:"shadow,omitempty"`
	NotifyAllow   []string      `json:"notify_allow,omitempty"`
	FileRetention time.Duration `json:"file_retention,omitempty"`
	Store         *SeatStore    `json:"store,omitempty"`
}

func (n *NodeConfig) Settings() QueueSettings {
	return QueueSettings{n.Planner, n.RebuildFor, n.RebuildOnly, n.Shadow, n.NotifyAllow, n.FileRetention, nil}
}

func (n *NodeConfig) Use(s QueueSettings) {
	n.Planner, n.RebuildFor, n.RebuildOnly, n.Shadow, n.NotifyAllow, n.FileRetention = s.Planner, s.RebuildFor, s.RebuildOnly, s.Shadow, s.NotifyAllow, s.FileRetention
}

// QueueHolder is one machine that holds the queue, for status and health.
type QueueHolder struct {
	Preparation string    `json:"preparation,omitempty"`
	Machine     string    `json:"machine"`
	Runs        bool      `json:"runs,omitempty"`   // the queue runs there now
	Votes       bool      `json:"votes,omitempty"`  // it can take over by itself
	Behind      uint64    `json:"behind,omitempty"` // decisions its copy lacks
	Heard       time.Time `json:"heard,omitzero"`
	Silent      bool      `json:"silent,omitempty"`
}

// SeatAsk is a machine's worker asking whether it should hold a copy of the
// queue.
type SeatAsk struct {
	Machine string    `json:"machine"`
	Holds   bool      `json:"holds,omitempty"`
	Now     time.Time `json:"now,omitzero"` // by its clock
}

// SeatAnswer has what a machine needs to begin a copy, or says to end the one
// it has.
type SeatAnswer struct {
	Begin *SeatPackage `json:"begin,omitempty"`
	End   bool         `json:"end,omitempty"`
}

// SeatPackage lets a machine take part in the queue and run it.
type SeatPackage struct {
	Identity []byte        `json:"identity"` // the queue's joining identity
	Token    string        `json:"token"`
	Listen   string        `json:"listen"`  // plain, for the machine itself
	Joining  string        `json:"joining"` // where other machines reach the queue
	Settings QueueSettings `json:"settings"`
}

// SeatReply answers a member's report.
type SeatReply struct {
	Key      string         `json:"key,omitempty"` // to the queue's copies: for members only, who keep it in memory
	Settings *QueueSettings `json:"settings,omitempty"`
	Lineage  string         `json:"lineage,omitempty"`
	Copy     string         `json:"copy,omitempty"` // what is known of the member's copy
}

// SeatReply.Copy is empty until the copy could be compared with the queue's.
const (
	CopySame    = "same"
	CopyDiffers = "differs" // it must not run the queue, which needs its vote meanwhile
	CopyReplace = "replace" // it has no vote, and should begin another
)

// SeatStore is where on the NAS the queue keeps its files, seen from the
// folder the NAS is mounted at.
type SeatStore struct {
	Path                  string `json:"path"`
	MinFreeBytes          uint64 `json:"min_free_bytes,omitempty"`
	NASCopyBytesPerSecond int64  `json:"nas_copy_bytes_per_second,omitempty"`
}
