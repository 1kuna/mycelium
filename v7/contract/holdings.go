package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Holdings is POST /api/files/holdings: the verified whole files one
// machine's cache holds, and the bytes it has moved. A worker sends it every
// Period with only Version; it adds Files when the queue answers that it
// does not hold that Version (a changed cache, a new session or a restarted
// queue). The queue keeps the index in memory: it is rebuilt from reports
// and never decides custody.
type Holdings struct {
	Machine string        `json:"machine"`
	Session string        `json:"session"`         // new on every process start
	Seq     uint64        `json:"seq"`             // counts the session's reports: one that arrives after a later one is ignored
	Version string        `json:"version"`         // HoldingsVersion(Files)
	Peer    *PeerEndpoint `json:"peer,omitempty"`  // absent when this machine serves no peers
	Files   []FileRef     `json:"files,omitempty"` // the complete set, only when the queue asked
	Kept    []string      `json:"kept,omitempty"`  // the digests among Files this machine never evicts; sent with Files
	Moved   Moved         `json:"moved"`           // cumulative for Session

	Via     string   `json:"via,omitempty"`     // the machine this one is reached through: a disk or share it lends
	Disk    string   `json:"disk,omitempty"`    // that disk's own ID, the same through every machine that mounts it
	Storage bool     `json:"storage,omitempty"` // the operator marked this machine as storage
	Room    int64    `json:"room,omitempty"`    // bytes it can still keep inside its reservation
	Short   int64    `json:"short,omitempty"`   // bytes a write was refused that kept files occupy
	Failed  []string `json:"failed,omitempty"`  // digests it could not keep since the last report
	Sound   []string `json:"sound,omitempty"`   // digests it checked again and found whole
}

// PeerEndpoint is where a machine serves its cache: a TLS port with a
// per-session certificate and key, which the queue hands to fetchers: machines
// need no secret in common, and none sends another the key it uses at the
// queue. The address is the one the queue saw the report come from.
type PeerEndpoint struct {
	PublicModelKey string `json:"public_model_key,omitempty"` // authorizes reads of public model snapshots only
	Port           int    `json:"port"`
	Pin            string `json:"pin"` // Fingerprint of the certificate
	Key            string `json:"key"` // the bearer key it answers to
}

// HoldingsReply tells the worker whether the queue holds its Version, when
// to report next, and which files to move between its cache and the files
// it keeps. Keep and Drop are the only way a kept file appears or goes: a
// worker makes each Keep durable before it reports it, and unlinks each
// Drop before its next report.
type HoldingsReply struct {
	Known  bool          `json:"known"`
	Period time.Duration `json:"period"`
	Keep   []FileRef     `json:"keep,omitempty"`
	Drop   []string      `json:"drop,omitempty"`
	Gone   []string      `json:"gone,omitempty"`  // those of Drop that the queue deleted: nothing here will read them again
	Check  []FileRef     `json:"check,omitempty"` // files a fetcher could not verify from this machine: hash them again
}

// Leaving is POST /api/files/leaving: Machine is about to leave the fleet
// for good. What it keeps stops counting as a copy, so others are made. It
// asks every second until no file is left that only it keeps, and on until it
// has gone.
type Leaving struct {
	Machine string `json:"machine"`
}

// LeavingReply says how many files only that machine keeps, by the last list
// it sent. Known is false while the queue has no list, as just after it
// restarts. Without Present nothing can be copied from the machine.
type LeavingReply struct {
	Known   bool `json:"known"`
	Present bool `json:"present"`
	Only    int  `json:"only"`
}

// FileSuspects is POST /api/files/holders/SHA256: the machines a download
// read from before its bytes failed the digest. None of them counts as a
// copy, or is offered to fetchers, until it has hashed its file again: a
// whole file is reported Sound, a damaged one is removed.
type FileSuspects struct {
	Machines []string `json:"machines"`
}

// FileHolder is one machine serving a file: GET /api/files/holders/SHA256.
// Fetchers use the base URL with Key and trust only Pin.
type FileHolder struct {
	Machine string `json:"machine"`
	URL     string `json:"url"` // https://HOST:PORT
	Pin     string `json:"pin"`
	Key     string `json:"key"` // empty from a worker older than this field: it answers to the fleet token
}

// FileHolders is the reply of GET /api/files/holders/SHA256.
type FileHolders struct {
	Holders []FileHolder `json:"holders"`
}

// Moved counts payload bytes by the path they took, and cache hits and
// misses for whole files. Peer is bytes this machine fetched from peers;
// Served is bytes it sent to them.
type Moved struct {
	Queue       int64 `json:"queue_bytes"`
	Peer        int64 `json:"peer_bytes"`
	NAS         int64 `json:"nas_bytes"`
	Hub         int64 `json:"hub_bytes"`
	Served      int64 `json:"served_bytes"`
	CacheHits   int64 `json:"cache_hits"`
	CacheMisses int64 `json:"cache_misses"`
}

// Add sums two counts.
func (m Moved) Add(o Moved) Moved {
	return Moved{m.Queue + o.Queue, m.Peer + o.Peer, m.NAS + o.NAS, m.Hub + o.Hub, m.Served + o.Served,
		m.CacheHits + o.CacheHits, m.CacheMisses + o.CacheMisses}
}

// HoldingsSummary is GET /api/files/holdings: the index and the bytes moved
// since the queue process started (Since).
type HoldingsSummary struct {
	Since          time.Time        `json:"since"`
	QueueServed    int64            `json:"queue_served_bytes"`   // blob bytes the queue's store sent
	QueueReceived  int64            `json:"queue_received_bytes"` // upload bytes the queue's store accepted
	Moved          Moved            `json:"moved"`                // every machine's reports, summed
	Machines       []MachineHolding `json:"machines"`
	DistinctFiles  int              `json:"distinct_files"`
	ReplicatedHeld int64            `json:"replicated_bytes"` // bytes held on more than one machine, counted once per extra copy
	Copies         Copies           `json:"copies"`
}

// Copies is how the files the queue's index references, its store holds
// or machines keep are protected. A file is safe when two machines that
// share no host keep it; Waiting names why the single copies are not there
// yet. None counts the referenced files that no present machine keeps and
// the store does not hold, whatever else may have their bytes; NoneSample
// names the first of them.
type Copies struct {
	Safe       int      `json:"safe_files"`
	SafeBytes  int64    `json:"safe_bytes"`
	Under      int      `json:"single_copy_files"`
	UnderBytes int64    `json:"single_copy_bytes"`
	None       int      `json:"no_copy_files"`
	NoneBytes  int64    `json:"no_copy_bytes"`
	NoneSample []string `json:"no_copy_sample,omitempty"`
	Copying    int      `json:"copying"`
	Waiting    string   `json:"waiting,omitempty"`
}

// MachineHolding is one machine's entry in the summary.
type MachineHolding struct {
	Machine  string    `json:"machine"`
	URL      string    `json:"url,omitempty"`
	Files    int       `json:"files"`
	Bytes    int64     `json:"bytes"`
	Moved    Moved     `json:"moved"`
	Kept     int       `json:"kept_files"`
	KeptSize int64     `json:"kept_bytes"`
	Storage  bool      `json:"storage,omitempty"`
	Room     int64     `json:"room,omitempty"`
	Reported time.Time `json:"reported"`
	Current  bool      `json:"current"` // reported within two periods
	Serving  bool      `json:"serving"`
}

// HoldingsVersion is the identity of a set of files and which of them are
// kept, independent of order.
func HoldingsVersion(files []FileRef, kept []string) string {
	sorted := slices.Clone(files)
	slices.SortFunc(sorted, func(a, b FileRef) int { return strings.Compare(a.SHA256, b.SHA256) })
	h := sha256.New()
	for _, f := range sorted {
		h.Write([]byte(f.SHA256 + " " + strconv.FormatInt(f.SizeBytes, 10) + "\n"))
	}
	kept = slices.Clone(kept)
	slices.Sort(kept)
	for _, sha := range kept {
		h.Write([]byte("kept " + sha + "\n"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// IdlePeriod is the check-in period of a machine where nothing changes. A
// machine reports its holdings at the same pace.
const IdlePeriod = 5 * time.Second

// MachineLossGrace is how long the queue waits for a silent machine before it
// gives that machine's grants to others. A deploy has taken 50 seconds. Leave
// five of the longest check-in periods for the worker to report once the
// queue is reachable again. A worker out of contact this long begins no command.
const MachineLossGrace = 50*time.Second + 5*IdlePeriod

// SilentPeriods is how many check-in periods the queue waits before it
// calls a machine silent.
const SilentPeriods = 3
