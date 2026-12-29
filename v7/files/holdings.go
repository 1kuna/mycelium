package files

import (
	"cmp"
	"encoding/json"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
)

// Routes of the content location index (contract.Holdings).
const (
	holdingsPath = "/api/files/holdings"
	holdersPath  = "/api/files/holders/"
)

// index is where verified whole files are, as machines report them. It is
// soft state with its own lock: the queue's decisions never wait on it, and
// a restarted queue relearns it within one period.
type index struct {
	since time.Time
	now   func() time.Time

	served, received atomic.Int64 // the store's own blob bytes out and upload bytes in

	mu       sync.RWMutex
	machines map[string]*holding
	holders  map[string]map[string]struct{} // digest → machines holding it
	retired  contract.Moved                 // earlier sessions' counts
	copies                                  // which of them are kept, and where the next copy goes
}

type holding struct {
	session, version string
	seq              uint64 // the session's latest report applied
	host, pin, key   string // host "" serves no peers
	port             int
	files            map[string]int64
	bytes            int64
	moved            contract.Moved
	reported         time.Time
	keeper           // what it keeps and was asked to keep or drop
}

var emptyHoldings = contract.HoldingsVersion(nil, nil)

func newIndex() *index {
	return &index{since: time.Now(), now: time.Now, machines: map[string]*holding{}, holders: map[string]map[string]struct{}{},
		copies: newCopies()}
}

// current: reported within two periods. One lost report never drops a
// holder; a machine that left stops being offered.
func (h *holding) current(now time.Time) bool {
	return now.Sub(h.reported) <= 2*contract.IdlePeriod
}

// report applies one machine's report. host is the address the report came
// from; a serving machine is reached there on its own port.
func (x *index) report(r contract.Holdings, host string) contract.HoldingsReply {
	return x.reportWithShare(r, host, nil)
}

func (x *index) reportWithShare(r contract.Holdings, host string, shared func(string) bool) contract.HoldingsReply {
	reply := contract.HoldingsReply{Period: contract.IdlePeriod}
	var full map[string]int64
	if r.Files != nil {
		full = make(map[string]int64, len(r.Files))
		for _, f := range r.Files {
			full[f.SHA256] = f.SizeBytes
		}
	}
	if full == nil && r.Version == emptyHoldings {
		full = map[string]int64{} // an empty list does not survive the wire
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	h := x.machines[r.Machine]
	if h == nil {
		h = &holding{files: map[string]int64{}}
		x.machines[r.Machine] = h
	}
	if h.session != r.Session {
		x.retired = x.retired.Add(h.moved)
		h.session, h.moved, h.version, h.seq = r.Session, contract.Moved{}, "", 0
	}
	if r.Seq < h.seq {
		// An earlier report arriving late says nothing about now: applied,
		// it would bring back files this machine has since dropped.
		reply.Known = true
		return reply
	}
	h.seq = r.Seq
	h.moved, h.reported = r.Moved, x.now()
	h.host, h.port, h.pin, h.key = "", 0, "", ""
	if r.Peer != nil {
		h.host, h.port, h.pin, h.key = host, r.Peer.Port, r.Peer.Pin, r.Peer.Key
	}
	if full != nil {
		x.replace(r.Machine, h, full)
		x.keeps(r.Machine, h, r.Kept)
		h.version = r.Version
	}
	// Until the list behind a new version arrives, what this machine is
	// known to keep is out of date.
	h.unlisted = h.version != r.Version
	for _, sha := range r.Sound {
		if _, was := h.suspect[sha]; was {
			delete(h.suspect, sha)
			x.touch(sha)
		}
	}
	if reply.Known = !h.unlisted; reply.Known {
		reply.Keep, reply.Drop = x.instruct(r.Machine, h, r, shared)
		for _, sha := range reply.Drop {
			if _, gone := x.condemned[sha]; gone {
				reply.Gone = append(reply.Gone, sha)
			}
		}
		reply.Check = h.checks()
	}
	return reply
}

func (x *index) replace(machine string, h *holding, files map[string]int64) {
	for sha := range h.files {
		if _, ok := files[sha]; !ok {
			x.drop(sha, machine)
			x.touch(sha)
			delete(h.suspect, sha)
		}
	}
	h.bytes = 0
	for sha, size := range files {
		h.bytes += size
		set := x.holders[sha]
		if set == nil {
			set = map[string]struct{}{}
			x.holders[sha] = set
		}
		if _, held := set[machine]; !held {
			set[machine] = struct{}{}
			x.touch(sha)
		}
	}
	h.files = files
}

func (x *index) drop(sha, machine string) {
	if set := x.holders[sha]; set != nil {
		delete(set, machine)
		if len(set) == 0 {
			delete(x.holders, sha)
		}
	}
}

// url is where a fetcher that reached the queue at queueHost reaches h. A
// report that came over loopback came from the queue's own machine, which
// each fetcher reaches at the address it reached the queue by.
func (h *holding) url(queueHost string) string {
	host := h.host
	if ip := net.ParseIP(host); ip != nil && ip.IsLoopback() && queueHost != "" {
		host = queueHost
	}
	return "https://" + net.JoinHostPort(host, strconv.Itoa(h.port))
}

// Holders lists the current serving machines holding sha, as a fetcher that
// reached the queue at queueHost reaches them. The one heard from last comes
// first: a machine that just vanished falls behind those still there.
func (x *index) Holders(sha, queueHost string) []contract.FileHolder {
	now := x.now()
	x.mu.RLock()
	defer x.mu.RUnlock()
	var out []contract.FileHolder
	for machine := range x.holders[sha] {
		h := x.machines[machine]
		if _, suspect := h.suspect[sha]; h.host != "" && h.current(now) && !suspect {
			out = append(out, contract.FileHolder{Machine: machine, URL: h.url(queueHost), Pin: h.pin, Key: h.key})
		}
	}
	slices.SortFunc(out, func(a, b contract.FileHolder) int {
		return cmp.Or(x.machines[b.Machine].reported.Compare(x.machines[a.Machine].reported), strings.Compare(a.Machine, b.Machine))
	})
	return out
}

// Summary is the index and the bytes moved since the queue started.
func (x *index) Summary() contract.HoldingsSummary {
	now := x.now()
	x.mu.RLock()
	defer x.mu.RUnlock()
	out := contract.HoldingsSummary{Since: x.since, QueueServed: x.served.Load(), QueueReceived: x.received.Load(),
		Moved: x.retired, DistinctFiles: len(x.holders), Machines: []contract.MachineHolding{}}
	for name, h := range x.machines {
		out.Moved = out.Moved.Add(h.moved)
		m := contract.MachineHolding{Machine: name, Files: len(h.files), Bytes: h.bytes,
			Kept: len(h.kept), KeptSize: h.keptBytes, Storage: h.storage, Room: h.room,
			Moved: h.moved, Reported: h.reported, Current: h.current(now), Serving: h.host != ""}
		if m.Serving {
			m.URL = h.url("")
		}
		out.Machines = append(out.Machines, m)
	}
	for sha, set := range x.holders {
		for machine := range set {
			out.ReplicatedHeld += int64(len(set)-1) * x.machines[machine].files[sha]
			break
		}
	}
	slices.SortFunc(out.Machines, func(a, b contract.MachineHolding) int { return strings.Compare(a.Machine, b.Machine) })
	out.Copies = x.protection(now)
	return out
}

// Holders lists the machines currently serving sha, at the addresses they
// reported from.
func (s *Store) Holders(sha string) []contract.FileHolder { return s.index.Holders(sha, "") }

// Holdings summarizes the content location index.
func (s *Store) Holdings() contract.HoldingsSummary { return s.index.Summary() }

// Leaving hears that machine is about to leave the fleet, and says how many
// files only it keeps so far.
func (s *Store) Leaving(machine string) contract.LeavingReply {
	only, known, present := s.index.leave(machine)
	out := contract.LeavingReply{Known: known, Present: present}
	for _, ref := range only {
		if s.cold != nil {
			if f, _, err := s.cold.find(ref.SHA256, ref.SizeBytes); err == nil && f != nil {
				f.Close()
				continue
			}
		}
		out.Only++
	}
	return out
}

func (s *Store) serveLeaving(w http.ResponseWriter, r *http.Request) {
	var req contract.Leaving
	if decodeJSON(w, r, &req) {
		writeJSON(w, s.Leaving(req.Machine))
	}
}

func (s *Store) serveHoldings(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		writeJSON(w, s.index.Summary())
		return
	}
	var report contract.Holdings
	if !decodeJSON(w, r, &report) {
		return
	}
	if report.Machine == "" || report.Session == "" || report.Version == "" ||
		report.Files != nil && contract.HoldingsVersion(report.Files, report.Kept) != report.Version ||
		report.Peer != nil && (report.Peer.Port <= 0 || report.Peer.Port > 65535 || !validSHA(report.Peer.Pin)) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid holdings report")
		return
	}
	invalid := func(sha string) bool { return !validSHA(sha) }
	if slices.ContainsFunc(report.Kept, invalid) || slices.ContainsFunc(report.Failed, invalid) || slices.ContainsFunc(report.Sound, invalid) || report.Room < 0 || report.Short < 0 || len(report.Disk) > 64 {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid holdings report")
		return
	}
	for _, f := range report.Files {
		if !validRef(f) {
			writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid holdings report")
			return
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if first, _, _ := strings.Cut(r.Header.Get("X-Forwarded-For"), ","); first != "" {
		// A queue member forwarded the report; every caller here is a
		// member, which is what a peer address is trusted with.
		host, err = strings.TrimSpace(first), nil
	}
	if err != nil || net.ParseIP(host) == nil {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid holdings report")
		return
	}
	if s.cold == nil {
		writeJSON(w, s.index.report(report, host))
		return
	}
	// Check the mount and file identities outside the location-index lock.
	// The report still has to match a current listing when it is applied.
	proof := s.cold.releaseCopies(r.Context(), s.index.shareCandidates(report))
	writeJSON(w, s.index.reportWithShare(report, host, func(sha string) bool {
		copy := proof[sha]
		if copy == nil {
			return false
		}
		_, changing := s.cold.mutations.Load(sha)
		return !changing && s.cold.copies.get(sha).cold == copy
	}))
}

func (x *index) shareCandidates(r contract.Holdings) []string {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if !x.active() {
		return nil
	}
	var kept []string
	h := x.machines[r.Machine]
	add := func(sha string) {
		_, local := x.own[sha]
		if local || x.policy != nil && !x.policy.Stores(x.owners[sha], r.Machine) {
			kept = append(kept, sha)
		}
	}
	if r.Files != nil {
		for _, sha := range r.Kept {
			add(sha)
		}
	} else if h != nil && h.session == r.Session && h.version == r.Version {
		for sha := range h.kept {
			add(sha)
		}
	}
	return kept
}

func (s *Store) serveHolders(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("hash")
	if !validSHA(sha) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file digest")
		return
	}
	holders := s.index.Holders(sha, requestHost(r))
	if holders == nil {
		holders = []contract.FileHolder{}
	}
	writeJSON(w, contract.FileHolders{Holders: holders})
}

func (s *Store) serveSuspects(w http.ResponseWriter, r *http.Request) {
	sha := r.PathValue("hash")
	var report contract.FileSuspects
	if !decodeJSON(w, r, &report) {
		return
	}
	if !validSHA(sha) {
		writeError(w, http.StatusBadRequest, contract.CodeRequestInvalid, "invalid file digest")
		return
	}
	s.index.suspect(sha, report.Machines)
	writeJSON(w, struct{}{})
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(v)
}

// requestHost is the host the caller addressed the queue by, before any
// queue member forwarded the request.
func requestHost(r *http.Request) string {
	host := r.Host
	if forwarded := r.Header.Get("X-Forwarded-Host"); forwarded != "" {
		host = forwarded
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		return h
	}
	return strings.Trim(host, "[]")
}
