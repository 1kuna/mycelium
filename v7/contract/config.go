package contract

import "time"

// NodeConfig is one machine's installed configuration, written by package
// install and read by the queue and worker roles. The token is read from
// TokenFile (mode 0600), never from this struct's JSON, never logged.
type NodeConfig struct {
	Host          string        `json:"host"`                  // stable host ID; kept from r6.77 at cutover
	Roles         []string      `json:"roles"`                 // queue, worker
	Queue         string        `json:"queue"`                 // queue address for workers and clients
	Fingerprint   string        `json:"fingerprint,omitempty"` // pinned identity of the queue's TLS endpoint
	TokenFile     string        `json:"token_file"`
	StateRoot     string        `json:"state_root"` // v7 state; carries .myce-format = "v7"
	CacheRoot     string        `json:"cache_root"`
	NASRoot       string        `json:"nas_root,omitempty"` // checkpoint mirror and shared inputs
	Role          string        `json:"role,omitempty"`     // node | services | interactive
	Personal      bool          `json:"personal,omitempty"`
	ReserveGB     float64       `json:"reserve_gb,omitempty"` // ruled owner reserve (MY-48)
	SliceGB       float64       `json:"slice_gb,omitempty"`   // shared host slice (MY-45, MY-62)
	Slice         string        `json:"slice,omitempty"`      // Linux: the worker's delegated cgroup v2 slice
	ReadRoots     []string      `json:"native_read_roots,omitempty"`
	ExecRoots     []string      `json:"native_exec_roots,omitempty"`
	Listen        string        `json:"listen,omitempty"`         // queue role: plain HTTP for this machine
	JoiningListen string        `json:"joining_listen,omitempty"` // queue role: the pinned TLS endpoint other machines join and work through
	DB            string        `json:"db,omitempty"`             // queue role: SQLite path, or the shared authority DSN file
	FileRetention time.Duration `json:"file_retention,omitempty"` // default 72h (MY-47)
}

// StateFormat is the content of .myce-format in a v7 state root. A non-empty
// root without it stops startup with legacy_state_present (MY-03).
const StateFormat = "v7"
