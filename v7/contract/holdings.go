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
	Version string        `json:"version"`         // HoldingsVersion(Files)
	Peer    *PeerEndpoint `json:"peer,omitempty"`  // absent when this machine serves no peers
	Files   []FileRef     `json:"files,omitempty"` // the complete set, only when the queue asked
	Moved   Moved         `json:"moved"`           // cumulative for Session
}

// PeerEndpoint is where a machine serves its cache: a TLS port with a
// per-session certificate whose pin the queue hands to fetchers. The address
// is the one the queue saw the report come from.
type PeerEndpoint struct {
	Port int    `json:"port"`
	Pin  string `json:"pin"` // Fingerprint of the certificate
}

// HoldingsReply tells the worker whether the queue holds its Version and
// when to report next.
type HoldingsReply struct {
	Known  bool          `json:"known"`
	Period time.Duration `json:"period"`
}

// FileHolder is one machine serving a file: GET /api/files/holders/SHA256.
// Fetchers use the base URL with the fleet token and trust only Pin.
type FileHolder struct {
	Machine string `json:"machine"`
	URL     string `json:"url"` // https://HOST:PORT
	Pin     string `json:"pin"`
}

// FileHolders is the reply of GET /api/files/holders/SHA256.
type FileHolders struct {
	Holders []FileHolder `json:"holders"`
}

// Moved counts payload bytes on the wire by the path they took, and cache hits and
// misses for whole files. Peer is bytes this machine fetched from peers;
// Served is bytes it sent to them.
type Moved struct {
	Queue       int64 `json:"queue_bytes"`
	Peer        int64 `json:"peer_bytes"`
	NAS         int64 `json:"nas_bytes"`
	Hub         int64 `json:"hub_bytes"`
	Served      int64 `json:"served_bytes"`
	Reused      int64 `json:"reused_bytes"`            // bytes taken from chunks the cache already held instead of the wire
	Saved       int64 `json:"compression_saved_bytes"` // original bytes compression kept off the wire, both directions
	CacheHits   int64 `json:"cache_hits"`
	CacheMisses int64 `json:"cache_misses"`
}

// Add sums two counts.
func (m Moved) Add(o Moved) Moved {
	return Moved{m.Queue + o.Queue, m.Peer + o.Peer, m.NAS + o.NAS, m.Hub + o.Hub, m.Served + o.Served, m.Reused + o.Reused, m.Saved + o.Saved,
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
}

// MachineHolding is one machine's entry in the summary.
type MachineHolding struct {
	Machine  string    `json:"machine"`
	URL      string    `json:"url,omitempty"`
	Files    int       `json:"files"`
	Bytes    int64     `json:"bytes"`
	Moved    Moved     `json:"moved"`
	Reported time.Time `json:"reported"`
	Current  bool      `json:"current"` // reported within two periods
	Serving  bool      `json:"serving"`
}

// HoldingsVersion is the identity of a set of files, independent of order.
func HoldingsVersion(files []FileRef) string {
	sorted := slices.Clone(files)
	slices.SortFunc(sorted, func(a, b FileRef) int { return strings.Compare(a.SHA256, b.SHA256) })
	h := sha256.New()
	for _, f := range sorted {
		h.Write([]byte(f.SHA256 + " " + strconv.FormatInt(f.SizeBytes, 10) + "\n"))
	}
	return hex.EncodeToString(h.Sum(nil))
}

// IdlePeriod is the check-in period of a machine where nothing changes. A
// machine reports its holdings at the same pace.
const IdlePeriod = 5 * time.Second
