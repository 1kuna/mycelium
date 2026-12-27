package contract

import "time"

// NodeConfig is one machine's installed configuration, written by package
// install and read by the queue and worker roles. The fleet token is read
// from the joining file when one is installed, else from Credentials (both
// mode 0600), never from this struct's JSON. Clients use these files to
// find the authority for an installed node.
type NodeConfig struct {
	Host          string        `json:"host"`                         // stable host ID
	Roles         []string      `json:"roles"`                        // queue, worker
	Queue         string        `json:"queue"`                        // queue address for workers and clients
	Credentials   string        `json:"credentials,omitempty"`        // MYCE_TOKEN="..." lines; unpinned installs
	JoiningFile   string        `json:"joining_file,omitempty"`       // pinned authority: version, fingerprint, token, address
	Hidden        []string      `json:"hidden_credentials,omitempty"` // credential paths an earlier installation used, hidden from jobs
	StateRoot     string        `json:"state_root"`                   // the queue claims its root with .myce-format = "v7"
	CacheRoot     string        `json:"cache_root"`
	NASRoot       string        `json:"nas_root,omitempty"`     // shared inputs
	Role          string        `json:"role,omitempty"`         // node | services | interactive
	StorageRole   string        `json:"storage_role,omitempty"` // storage eligibility and worker file lifetime
	Personal      bool          `json:"personal,omitempty"`
	Here          bool          `json:"here,omitempty"`         // lent only while `myce attach --here` runs
	Attached      bool          `json:"attached,omitempty"`     // joined with a key of its own, which ends when it leaves
	LinuxGuests   bool          `json:"linux_guests,omitempty"` // a Mac runs ARM Linux jobs; an ARM Linux machine lends them its tools and environments
	MovesJobs     bool          `json:"moves_jobs,omitempty"`   // starts jobs that may move to another machine while they run, and carries on ones that did
	CopiesJobs    bool          `json:"copies_jobs,omitempty"`  // a Mac with MovesJobs also saves copies of such jobs while they run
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
	UnitEnv       string        `json:"unit_environment_file,omitempty"` // Linux: non-secret variables the unit loads, such as GPU library paths
	HealthHook    string        `json:"health_hook,omitempty"`           // queue role: executable that receives health alerts
	Planner       string        `json:"planner,omitempty"`               // queue role: "plan" for the old planner
	RebuildFor    []string      `json:"rebuild_for,omitzero"`            // queue role: the GPU platforms jobs written for another maker may run on, rebuilt; default cuda and metal, [] for none
	RebuildOnly   []string      `json:"rebuild_projects,omitzero"`       // queue role: the only projects whose jobs are rebuilt; default all, [] for none
	Shadow        string        `json:"shadow,omitempty"`                // queue role: a planner that also decides, acting on nothing, into shadow.jsonl beside the database
	Standbys      bool          `json:"standbys,omitempty"`              // queue role: send every decision through a log that other machines can hold, to take over (#1176)
	Member        bool          `json:"member,omitempty"`                // queue role: installed by this machine's worker, to hold a copy of a queue that began elsewhere
	NotifyAllow   []string      `json:"notify_allow,omitempty"`          // queue role: hosts, addresses and CIDRs completion receivers may use besides public HTTPS
	Unknown       string        `json:"-"`                               // a setting in the file that this release doesn't know
}

// StateFormat is the content of .myce-format in a v7 state root. A non-empty
// root without it stops startup with legacy_state_present (MY-03).
const StateFormat = "v7"

// FileStoreConfigName is the optional queue file-store configuration beside the database.
const FileStoreConfigName = "file-store.json"

// QueueKey is the file with the key to the queue's copies (store.Seal). It is
// kept beside the database on the machine where the queue began, and in the NAS
// folder of its files. Another member has it only in memory.
const QueueKey = "queue.key"
