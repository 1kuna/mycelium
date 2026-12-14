package contract

import "time"

// NodeConfig is one machine's installed configuration, written by package
// install and read by the queue and worker roles. The fleet token is read
// from the joining file when one is installed, else from Credentials (both
// mode 0600), never from this struct's JSON, never logged. Both files keep
// r6.77's formats and paths, so consumers that read an installation (the
// Python client's from_installed) and existing pinned joining files keep
// working across the cutover.
type NodeConfig struct {
	Host          string        `json:"host"`                         // stable host ID; kept from r6.77 at cutover
	Roles         []string      `json:"roles"`                        // queue, worker
	Queue         string        `json:"queue"`                        // queue address for workers and clients
	Credentials   string        `json:"credentials,omitempty"`        // MYCE_TOKEN="..." lines; unpinned installs
	JoiningFile   string        `json:"joining_file,omitempty"`       // pinned authority: version, fingerprint, token, address
	Hidden        []string      `json:"hidden_credentials,omitempty"` // credential files an earlier install used (r6.77's environment file, ...): kept for rollback, never readable by jobs
	StateRoot     string        `json:"state_root"`                   // v7 state, beside r6.77's; the queue claims its root with .myce-format = "v7"
	CacheRoot     string        `json:"cache_root"`
	NASRoot       string        `json:"nas_root,omitempty"`     // checkpoint mirror and shared inputs
	Role          string        `json:"role,omitempty"`         // node | services | interactive
	StorageRole   string        `json:"storage_role,omitempty"` // storage eligibility and worker file lifetime
	Personal      bool          `json:"personal,omitempty"`
	WSLDistro     string        `json:"wsl_distro,omitempty"`
	PersonalApp   bool          `json:"personal_app,omitempty"`
	ReserveGB     float64       `json:"reserve_gb,omitempty"`      // ruled owner reserve (MY-48)
	SliceGB       float64       `json:"slice_gb,omitempty"`        // shared host slice (MY-45, MY-62): RAM
	StorageGB     float64       `json:"storage_gb,omitempty"`      // disk the worker lends Mycelium; everything it stores lives inside (#3372)
	StorageDisk   string        `json:"storage_disk,omitempty"`    // a folder on another disk or a mounted share, lent only to keep the fleet's files
	StorageDiskGB float64       `json:"storage_disk_gb,omitempty"` // how much of it
	SetupPermits  int           `json:"setup_permits,omitempty"`
	SliceCores    float64       `json:"slice_cores,omitempty"` // shared host slice: CPU cores
	Slice         string        `json:"slice,omitempty"`       // Linux: the worker's delegated cgroup v2 slice
	ReadRoots     []string      `json:"native_read_roots,omitempty"`
	ExecRoots     []string      `json:"native_exec_roots,omitempty"`
	Listen        string        `json:"listen,omitempty"`                // queue role: plain HTTP for this machine
	JoiningListen string        `json:"joining_listen,omitempty"`        // queue role: the pinned TLS endpoint other machines join and work through
	DB            string        `json:"db,omitempty"`                    // queue role: SQLite path, or the shared authority DSN file
	FileRetention time.Duration `json:"file_retention,omitempty"`        // default 72h (MY-47)
	Path          string        `json:"path,omitempty"`                  // the service PATH, after tools from completed environment build steps
	UnitEnv       string        `json:"unit_environment_file,omitempty"` // Linux: non-secret variables the unit loads (GPU library paths, r6.77's gpu.env)
	HealthHook    string        `json:"health_hook,omitempty"`           // queue role: executable that receives health alerts (r6.77's MYCE_HEALTH_NOTIFY)
	NotifyAllow   []string      `json:"notify_allow,omitempty"`          // queue role: hosts, addresses and CIDRs completion receivers may use besides public HTTPS (r6.77's MYCE_NOTIFY_ALLOW)
}

// StateFormat is the content of .myce-format in a v7 state root. A non-empty
// root without it stops startup with legacy_state_present (MY-03).
const StateFormat = "v7"

// ImportMarker is where the cutover import leaves its evidence for the
// database at db.
func ImportMarker(db string) string { return db + ".imported" }

// ImportEvidence is written last by the cutover import (docs/v7/spec.md
// §6.1), after the import committed, every file it holds was copied into the
// store beside db and verified, and every cutover check passed (counts match
// r6.77's export, no production blocker). It names the database's exact
// bytes and every copied file, so only that accepted import, with its files
// still in place, passes; install replaces an r6.77 queue only onto such a
// database.
type ImportEvidence struct {
	Release  string    `json:"release"`
	Snapshot time.Time `json:"snapshot_at"`
	DBSHA256 string    `json:"db_sha256"`
	DBSize   int64     `json:"db_size_bytes"`
	Files    []FileRef `json:"files"`         // every file the import holds that was copied and verified
	Missing  int       `json:"missing_files"` // references the r6.77 store lacked (in the report)
}

// FileStoreConfigName is the optional queue file-store configuration beside the database.
const FileStoreConfigName = "file-store.json"
