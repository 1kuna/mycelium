package files

import (
	"cmp"
	"context"
	"encoding/json"
	"log"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// CopyHolder is one machine as it stands for one file the queue references.
type CopyHolder struct {
	Machine   string
	Hosts     []string // every host this machine needs to be reachable, itself included
	Disk      string   // the lent disk it is; two machines lending one disk hold the same bytes
	Present   bool     // checking in, lending and allowed to retain data
	Kept      bool     // reported kept by the machine's current session
	Cached    bool     // holds the bytes in its evictable cache
	Keeping   bool     // asked to keep, not yet confirmed
	Releasing bool     // asked to drop: counts for nothing
	Storage   bool     // the operator marked this machine as storage
	WantsOut  bool     // a write on it was refused room that kept files occupy
	Fixed     bool     // the queue's own store while its disk has room: clients read it without a hop
	Room      uint64   // bytes it can still keep inside its reservation
}

// CopyDecision asks at most one machine to keep the file and any number to
// drop it. Sources are the present machines the keeper may fetch from; it
// is empty when the keeper already has the bytes.
type CopyDecision struct {
	Keep    string
	Sources []string
	Drop    []string
	Wants   bool // a copy is wanted and no machine can take it
}

func (h CopyHolder) counts() bool { return h.Present && h.Kept && !h.Releasing }

func independent(a, b CopyHolder) bool {
	return !slices.ContainsFunc(a.Hosts, func(host string) bool { return slices.Contains(b.Hosts, host) })
}

// safe reports two counted copies that no single host takes away.
func safe(hs []CopyHolder) bool {
	for i, a := range hs {
		for _, b := range hs[i+1:] {
			if a.counts() && b.counts() && independent(a, b) {
				return true
			}
		}
	}
	return false
}

// without is hs once gone drops the file: gone leaves, and so does every
// other machine that lends the same disk, since they hold the same bytes.
func without(hs []CopyHolder, gone CopyHolder) []CopyHolder {
	return slices.DeleteFunc(slices.Clone(hs), func(h CopyHolder) bool {
		return h.Machine == gone.Machine || gone.Disk != "" && h.Disk == gone.Disk
	})
}

// better orders keepers: storage machines, then machines that already have
// the bytes, then the most room. Drops take the same order reversed.
func better(a, b CopyHolder) int {
	return cmp.Or(
		-cmp.Compare(rank(a.Storage), rank(b.Storage)),
		-cmp.Compare(rank(a.Cached), rank(b.Cached)),
		-cmp.Compare(a.Room, b.Room),
		cmp.Compare(a.Machine, b.Machine))
}

func rank(b bool) int {
	if b {
		return 1
	}
	return 0
}

// PlaceCopies decides one file. A condemned file is dropped everywhere.
// Otherwise a copy is added while the file is not safe or a holder wants
// out, and a holder is dropped only when two independent copies remain
// without it.
func PlaceCopies(size uint64, condemned bool, hs []CopyHolder) CopyDecision {
	var d CopyDecision
	if condemned {
		for _, h := range hs {
			if h.Present && h.Kept {
				d.Drop = append(d.Drop, h.Machine)
			}
		}
		return d
	}
	hs = slices.Clone(hs)
	slices.SortFunc(hs, better)

	// Drop holders that want out, then the worst, while the rest stay
	// safe. Any subset of these drops leaves the file safe.
	leaving := slices.Clone(hs)
	slices.Reverse(leaving)
	slices.SortStableFunc(leaving, func(a, b CopyHolder) int { return cmp.Compare(rank(b.WantsOut), rank(a.WantsOut)) })
	remaining := hs
	for _, h := range leaving {
		if h.counts() && !h.Fixed && safe(without(remaining, h)) {
			remaining = without(remaining, h)
			d.Drop = append(d.Drop, h.Machine)
		}
	}
	if len(d.Drop) > 0 || slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Present && h.Keeping }) {
		return d
	}

	for _, target := range hs {
		if target.Machine == storeName || !target.Present || target.Kept || target.Room < size {
			continue // the store keeps what it holds and is never asked to keep more
		}
		added := target
		added.Kept, added.Releasing = true, false
		with := append(slices.DeleteFunc(slices.Clone(hs), func(h CopyHolder) bool { return h.Machine == target.Machine }), added)
		if !helps(hs, with, target) {
			continue
		}
		if !target.Cached {
			for _, h := range hs {
				if h.Present && (h.Kept && !h.Releasing || h.Cached) {
					d.Sources = append(d.Sources, h.Machine)
				}
			}
			if len(d.Sources) == 0 {
				return CopyDecision{}
			}
		}
		d.Keep = target.Machine
		return d
	}
	d.Wants = !safe(hs) || slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.counts() && !h.Fixed && h.WantsOut })
	return d
}

// helps reports whether keeping on target makes an unsafe file safe, adds
// a first independent copy, lets a holder that wants out leave, or moves a
// copy from an unmarked machine to a storage machine.
func helps(before, with []CopyHolder, target CopyHolder) bool {
	if !safe(before) {
		return safe(with) || !slices.ContainsFunc(before, func(h CopyHolder) bool { return h.counts() && !independent(h, target) })
	}
	for _, h := range before {
		if h.counts() && !h.Fixed && (h.WantsOut || target.Storage && !h.Storage) && safe(without(with, h)) {
			return true
		}
	}
	return false
}

// storeName is the queue's own store among a file's holders. No machine
// reports under an empty name.
const storeName = ""

// copies is the queue's side of the two-copy rule, inside the location
// index and under its lock. Every file the queue references, the store
// holds or a machine keeps should be kept by two machines that share no
// host. Like the index it is
// soft state: what machines report after a restart rebuilds it, and nothing
// here is a promise a machine has to remember.
type copies struct {
	host      string              // the queue's own machine; "" while the store keeps no copies
	own       map[string]int64    // the store's own files
	refs      map[string]int64    // the files the queue's index references, wherever their bytes are
	unheld    []string            // referenced files nothing reports and the store does not hold, to look for
	readable  map[string]struct{} // those the store can still read, from wherever it reads: it is their source
	offered   string              // the one of them now being given its first kept copy
	doubted   map[string][]string // suspect files read from disk, by machine, until that machine reports
	doubtful  bool                // a suspect appeared or went since they were last written
	listing   map[string]struct{} // files removed while own was first listed; nil once it is complete
	condemned map[string]struct{} // digests retention removed and nothing stored again
	dirty     map[string]struct{} // digests whose holders changed
	fresh     map[string]uint64   // files the store just took, by the report count then
	reports   uint64              // listings applied so far
	waiting   map[string]bool     // digests no free machine could take; true when under two copies
	feeding   string              // the digest a machine is fetching from the store alone
	ownOut    map[string]struct{} // the store's files to move off so its disk has room
	ownReview map[string]struct{} // the store's files it may be able to drop
	ownGoing  map[string]struct{} // the store's files being unlinked now
	rescan    bool                // a machine came free: look at waiting again
	wake      chan struct{}
	lent      chan struct{} // closed when the first machine reports room to keep files
}

// keeper is one machine's side: what it keeps and what it was asked.
type keeper struct {
	kept      map[string]struct{}
	keptBytes int64
	storage   bool
	via       string // the machine it is reached through, when it is a lent disk
	disk      string // the lent disk's own ID, the same through every machine that mounts it
	room      int64
	short     int64
	present   bool                        // serving and current at the last look
	keeping   map[string]contract.FileRef // asked to keep, not yet reported kept
	fetching  string                      // the one of them it has to fetch
	failed    map[string]struct{}         // keeps it could not finish; forgotten when a machine arrives or its room grows
	releasing map[string]struct{}         // asked to drop in its last reply
	review    map[string]struct{}         // kept files to decide again at its next report
	listed    uint64                      // copies.reports at its last listing
	unlisted  bool                        // it reported a version whose list has not arrived
	suspect   map[string]struct{}         // files a fetcher could not verify from it; they count for nothing
	leaving   map[string]struct{}         // kept files to move off so its refused writes fit
}

func newCopies() copies {
	return copies{own: map[string]int64{}, listing: map[string]struct{}{}, condemned: map[string]struct{}{},
		dirty: map[string]struct{}{}, fresh: map[string]uint64{}, waiting: map[string]bool{}, wake: make(chan struct{}, 1), lent: make(chan struct{})}
}

func (x *index) active() bool { return x.host != "" && x.listing == nil }

func (x *index) touch(sha string) {
	if x.host != "" {
		x.dirty[sha] = struct{}{}
	}
}

func (x *index) nudge() {
	select {
	case x.wake <- struct{}{}:
	default:
	}
}

// landed and removed follow the store's own files as they land and go. A
// file that just landed is decided once every present machine has listed
// its files since: its producer put the bytes in its cache before the
// upload, and a decision that has not heard so would fetch them back.
func (x *index) landed(ref contract.FileRef) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if _, held := x.own[ref.SHA256]; held {
		return
	}
	x.own[ref.SHA256] = ref.SizeBytes
	delete(x.condemned, ref.SHA256)
	if x.refs != nil {
		x.refs[ref.SHA256] = ref.SizeBytes // the queue indexes it before the upload is acknowledged
	}
	if x.host != "" {
		x.fresh[ref.SHA256] = x.reports
	}
}

func (x *index) removed(sha string, condemned bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	delete(x.own, sha)
	delete(x.ownGoing, sha)
	delete(x.ownOut, sha)
	if x.listing != nil {
		x.listing[sha] = struct{}{}
	}
	if condemned {
		x.condemned[sha] = struct{}{}
		delete(x.refs, sha)
	}
	x.touch(sha)
	x.nudge()
}

// referenced replaces the files the queue's index references with a later
// reading of it. A file the store took while the index was read stays.
func (x *index) referenced(refs []contract.FileRef) {
	x.mu.Lock()
	defer x.mu.Unlock()
	now := make(map[string]int64, len(refs))
	for _, ref := range refs {
		if _, condemned := x.condemned[ref.SHA256]; !condemned {
			now[ref.SHA256] = ref.SizeBytes
		}
	}
	for sha, size := range x.refs {
		if _, still := now[sha]; still {
			continue
		}
		if _, held := x.own[sha]; held {
			now[sha] = size
		} else {
			x.touch(sha)
		}
	}
	for sha := range now {
		if _, was := x.refs[sha]; !was {
			x.touch(sha)
		}
	}
	x.refs = now
	x.unheld = x.unheld[:0]
	for sha := range now {
		if x.nowhere(sha) {
			x.unheld = append(x.unheld, sha)
		}
	}
	slices.Sort(x.unheld)
	for sha := range x.readable {
		if _, still := now[sha]; !still {
			delete(x.readable, sha)
		}
	}
	x.nudge()
}

// nextUnheld is the next referenced file to look for in the store: one
// that nothing reports and the store does not hold, such as a file only
// its cold tier has. One at a time gets its first kept copy, so the files
// that are already somewhere never wait behind them, and none is looked
// for while no machine is free to take it.
func (x *index) nextUnheld() (contract.FileRef, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.active() || x.feeding != "" || !x.idle() {
		return contract.FileRef{}, false
	}
	if x.offered != "" {
		if _, changed := x.dirty[x.offered]; changed {
			return contract.FileRef{}, false
		}
		if _, waits := x.waiting[x.offered]; waits {
			// No machine could take it after all. The files behind it go
			// on; this one is looked for again later.
			delete(x.waiting, x.offered)
			delete(x.readable, x.offered)
		}
		x.offered = ""
	}
	x.unheld = slices.DeleteFunc(x.unheld, func(sha string) bool { return !x.nowhere(sha) })
	// A file no free machine can take now, for its size or because the
	// machine already failed to fetch it, stays in line; the files behind
	// it go first.
	i := slices.IndexFunc(x.unheld, func(sha string) bool {
		for _, h := range x.machines {
			_, failed := h.failed[sha]
			if h.present && h.fetching == "" && h.room > 0 && h.room >= x.refs[sha] && !failed {
				return true
			}
		}
		return false
	})
	if i < 0 {
		return contract.FileRef{}, false
	}
	sha := x.unheld[i]
	x.unheld = slices.Delete(x.unheld, i, i+1)
	return contract.FileRef{SHA256: sha, SizeBytes: x.refs[sha]}, true
}

// nowhere reports a referenced file whose bytes the store does not hold
// and no present machine reports, and that the store is not already the
// source for.
func (x *index) nowhere(sha string) bool {
	_, referenced := x.refs[sha]
	_, own := x.own[sha]
	_, read := x.readable[sha]
	if !referenced || own || read {
		return false
	}
	for machine := range x.holders[sha] {
		if x.machines[machine].present {
			return false
		}
	}
	return true
}

// offer records that the store can read ref, so a machine may fetch it.
func (x *index) offer(ref contract.FileRef) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.refs[ref.SHA256] != ref.SizeBytes {
		return
	}
	if x.readable == nil {
		x.readable = map[string]struct{}{}
	}
	x.readable[ref.SHA256] = struct{}{}
	x.offered = ref.SHA256
	x.touch(ref.SHA256)
	x.nudge()
}

// feeds reports whether the machine at host is fetching sha from the store
// as the copy the store alone can give: a background read, paced.
func (x *index) feeds(sha, host string) bool {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if x.feeding != sha {
		return false
	}
	for _, h := range x.machines {
		if h.fetching == sha && h.host == host {
			return true
		}
	}
	return false
}

// doubt stops counting machine h's copy of sha until it has hashed it.
func (x *index) doubt(h *holding, sha string) {
	if _, was := h.suspect[sha]; !was {
		h.suspect = set(h.suspect, sha)
		x.doubtful = true
		x.touch(sha)
	}
}

// trust counts it again, or forgets a file the machine no longer has.
func (x *index) trust(h *holding, sha string) {
	if _, was := h.suspect[sha]; was {
		delete(h.suspect, sha)
		x.doubtful = true
		x.touch(sha)
	}
}

// suspects is every suspect file by machine when any changed since it was
// last asked, for the store to write down.
func (x *index) suspects() (map[string][]string, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.doubtful {
		return nil, false
	}
	x.doubtful = false
	out := map[string][]string{}
	for machine, shas := range x.doubted {
		out[machine] = shas
	}
	for machine, h := range x.machines {
		if len(h.suspect) > 0 {
			out[machine] = slices.Sorted(maps.Keys(h.suspect))
		}
	}
	return out, true
}

// remember takes the suspects a previous queue process wrote down. Each
// machine's apply when it first reports its files to this process.
func (x *index) remember(doubted map[string][]string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.doubted = doubted
	for machine, h := range x.machines {
		if h.version != "" {
			x.recall(machine, h) // it listed its files before the record was read
		}
	}
}

// recall doubts what a previous queue process doubted of machine's files,
// now that it has listed them, until the machine has hashed them.
func (x *index) recall(machine string, h *holding) {
	shas, had := x.doubted[machine]
	if !had {
		return
	}
	for _, sha := range shas {
		if _, held := h.files[sha]; held {
			x.doubt(h, sha)
		}
	}
	delete(x.doubted, machine)
	x.doubtful = true
}

// listed completes own with what the store held when it opened.
func (x *index) listed(files map[string]int64, condemned []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for sha, size := range files {
		if _, gone := x.listing[sha]; !gone {
			x.own[sha] = size
		}
	}
	for _, sha := range condemned {
		if _, back := x.own[sha]; !back {
			x.condemned[sha] = struct{}{}
		}
	}
	x.listing = nil
	for sha := range x.own {
		x.touch(sha)
	}
	for _, h := range x.machines {
		for sha := range h.kept {
			x.touch(sha)
		}
	}
	x.nudge()
}

// suspect records that a download could not verify sha from machines.
func (x *index) suspect(sha string, machines []string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	for _, machine := range machines {
		if h := x.machines[machine]; h != nil {
			if _, held := h.files[sha]; held {
				x.doubt(h, sha)
			}
		}
	}
	x.nudge()
}

// hosts is every host a machine needs to be reachable.
func (h *holding) hosts(name string) []string {
	hosts := []string{name}
	if h.via != "" {
		hosts = append(hosts, h.via)
	}
	if h.disk != "" {
		// A share mounted by several machines is one host however it is reached.
		hosts = append(hosts, "disk:"+h.disk)
	}
	return hosts
}

// checks lists the files a machine should hash again.
func (h *holding) checks() []contract.FileRef {
	var out []contract.FileRef
	for _, sha := range slices.Sorted(maps.Keys(h.suspect)) {
		out = append(out, contract.FileRef{SHA256: sha, SizeBytes: h.files[sha]})
	}
	return out
}

// keeps applies which of a machine's files it reports as kept.
func (x *index) keeps(machine string, h *holding, kept []string) {
	now := make(map[string]struct{}, len(kept))
	h.keptBytes = 0
	for _, sha := range kept {
		size, held := h.files[sha]
		if !held {
			continue
		}
		now[sha] = struct{}{}
		h.keptBytes += size
		if _, was := h.kept[sha]; !was {
			x.touch(sha)
			delete(x.readable, sha) // its first copy exists: the next comes from this machine
		}
		if _, asked := h.keeping[sha]; asked {
			delete(h.keeping, sha)
			x.fetched(h, sha)
		}
	}
	for sha := range h.kept {
		if _, still := now[sha]; !still {
			x.touch(sha)
		}
	}
	h.kept = now
}

func (x *index) fetched(h *holding, sha string) {
	if h.fetching == sha {
		h.fetching = ""
		if x.feeding == sha {
			x.feeding = ""
		}
		x.rescan = true
	}
}

// look notices machines that arrived or went: their files' copies changed.
func (x *index) look(now time.Time) {
	for _, h := range x.machines {
		present := h.host != "" && h.current(now)
		if present == h.present {
			continue
		}
		h.present = present
		for sha := range h.files {
			x.touch(sha)
		}
		for sha := range h.keeping {
			x.touch(sha)
			x.fetched(h, sha)
		}
		h.keeping, h.releasing = nil, nil
		if present {
			x.rescan = true
			for _, other := range x.machines {
				other.failed = nil
			}
		}
		if present && h.storage {
			// Files on unmarked machines may now move here.
			for sha := range x.own {
				x.touch(sha)
			}
			for _, other := range x.machines {
				for sha := range other.kept {
					x.touch(sha)
				}
			}
		}
	}
	for sha, since := range x.fresh {
		heard := true
		for _, h := range x.machines {
			heard = heard && (!h.present || h.listed > since)
		}
		if heard {
			delete(x.fresh, sha)
			x.touch(sha)
		}
	}
}

// instruct answers one machine's report: the files to keep, and the kept
// files it may drop. A drop is decided here, against who is present now,
// and never repeated from an earlier answer: a machine that still reports
// a file after being told to drop it is asked again only if that is still
// right.
func (x *index) instruct(machine string, h *holding, r contract.Holdings) (keep []contract.FileRef, drop []string) {
	if r.Room > 0 {
		select {
		case <-x.lent:
		default:
			close(x.lent)
		}
	}
	if !x.active() {
		return nil, nil
	}
	x.reports++
	h.listed, h.storage, h.via, h.disk = x.reports, r.Storage, r.Via, r.Disk
	if r.Room > h.room {
		h.failed, x.rescan = nil, true
	}
	h.room = r.Room
	if r.Short != h.short {
		h.short = r.Short
		x.relieve(h)
	}
	for _, sha := range r.Failed {
		if _, asked := h.keeping[sha]; asked {
			delete(h.keeping, sha)
			h.failed = set(h.failed, sha)
			x.fetched(h, sha)
			x.touch(sha)
			if sha == x.offered {
				// The store could not feed it after all. The files behind
				// it go on; this one is looked for again later.
				delete(x.readable, sha)
				x.offered = ""
			}
		}
	}
	x.look(x.now())
	for sha := range h.releasing {
		h.review = set(h.review, sha)
	}
	h.releasing = nil
	for sha := range h.review {
		if _, kept := h.kept[sha]; !kept {
			continue
		}
		if x.mayDrop(sha, machine) {
			h.releasing = set(h.releasing, sha)
			drop = append(drop, sha)
		} else {
			x.touch(sha) // perhaps later, once every list is current
		}
	}
	h.review = nil
	for _, ref := range h.keeping {
		keep = append(keep, ref)
	}
	slices.Sort(drop)
	slices.SortFunc(keep, func(a, b contract.FileRef) int { return cmp.Compare(a.SHA256, b.SHA256) })
	x.nudge()
	return keep, drop
}

func set(m map[string]struct{}, sha string) map[string]struct{} {
	if m == nil {
		m = map[string]struct{}{}
	}
	m[sha] = struct{}{}
	return m
}

// relieve picks the kept files that make room for the write a machine
// refused, in a stable order.
func (x *index) relieve(h *holding) {
	for sha := range h.leaving {
		x.touch(sha)
	}
	h.leaving = nil
	var freed int64
	for _, sha := range slices.Sorted(maps.Keys(h.kept)) {
		if freed >= h.short {
			break
		}
		h.leaving = set(h.leaving, sha)
		freed += h.files[sha]
		x.touch(sha)
	}
}

// file is a digest's size, and whether the two-copy rule covers it: the
// queue's index references it, the store holds it, or some machine keeps
// it. A file that is only in caches came from elsewhere and is not the
// queue's. The size is the index's or the store's; a file neither knows
// takes the largest a keeper reports, so a truncated copy never sets it.
func (x *index) file(sha string) (size int64, covered bool) {
	size, covered = x.refs[sha]
	if own, held := x.own[sha]; held {
		size, covered = own, true
	}
	known := covered
	for machine := range x.holders[sha] {
		h := x.machines[machine]
		if _, kept := h.kept[sha]; kept {
			covered = true
			if !known {
				size = max(size, h.files[sha])
			}
		}
	}
	if !covered {
		for machine := range x.holders[sha] {
			size = max(size, x.machines[machine].files[sha])
		}
	}
	if _, condemned := x.condemned[sha]; condemned {
		covered = true
	}
	return size, covered
}

// mayDrop reports whether machine may drop sha now: retention removed the
// file, or two other machines on different hosts keep it. Only machines
// whose current list the queue holds count here, so a copy another machine
// has since dropped never stands in for one.
func (x *index) mayDrop(sha, machine string) bool {
	size, _ := x.file(sha)
	_, condemned := x.condemned[sha]
	hs := x.holdersOf(sha, size, false, false)
	for i := range hs {
		if h := x.machines[hs[i].Machine]; h != nil && h.unlisted {
			hs[i].Present = false
		}
	}
	return slices.Contains(PlaceCopies(uint64(size), condemned, hs).Drop, machine)
}

// holdersOf lists the store and every machine that holds or is fetching
// sha. With candidates it adds each present machine with room for it;
// free leaves out the candidates that are busy with another fetch.
func (x *index) holdersOf(sha string, size int64, candidates, free bool) []CopyHolder {
	var hs []CopyHolder
	if _, ok := x.own[sha]; ok {
		c := CopyHolder{Machine: storeName, Hosts: []string{x.host}, Present: true, Kept: true}
		_, c.WantsOut = x.ownOut[sha]
		_, c.Releasing = x.ownGoing[sha]
		c.Fixed = !c.WantsOut
		hs = append(hs, c)
	} else if _, ok := x.readable[sha]; ok {
		// The store reads these bytes from somewhere it does not count,
		// its cold tier: a source for the first kept copy, not a copy.
		hs = append(hs, CopyHolder{Machine: storeName, Hosts: []string{x.host}, Present: true, Cached: true})
	}
	for name, h := range x.machines {
		_, held := h.files[sha]
		_, keeping := h.keeping[sha]
		room := h.room
		for _, ref := range h.keeping {
			room -= ref.SizeBytes
		}
		if _, failed := h.failed[sha]; failed {
			room = 0
		}
		if _, suspect := h.suspect[sha]; suspect || held && h.files[sha] != size {
			continue // unverified or short bytes are no copy, and no place to put one
		}
		if !held && !keeping && (!candidates || !h.present || room < size || free && h.fetching != "") {
			continue
		}
		c := CopyHolder{Machine: name, Hosts: h.hosts(name), Disk: h.disk, Present: h.present, Cached: held, Keeping: keeping,
			Storage: h.storage, Room: uint64(max(room, 0))}
		if _, kept := h.kept[sha]; kept {
			c.Kept, c.Cached = true, false
		}
		_, c.Releasing = h.releasing[sha]
		_, c.WantsOut = h.leaving[sha]
		hs = append(hs, c)
	}
	return hs
}

// decide places one file's copies. Machines it names for a drop decide
// that themselves at their next report (mayDrop). A keep that needs a
// transfer goes to a machine that is not already fetching; with none free
// the file waits. One machine at a time fetches a file only the store
// holds, so repair never multiplies the reads on the queue's disk.
func (x *index) decide(sha string) {
	size, covered := x.file(sha)
	if !covered {
		delete(x.waiting, sha)
		return
	}
	_, condemned := x.condemned[sha]
	for machine := range x.holders[sha] {
		// Bytes of another size are not this file: their holder hashes
		// them again, and removes what the hash proves wrong.
		if h := x.machines[machine]; !condemned && h.files[sha] != size {
			x.doubt(h, sha)
		}
	}
	all := x.holdersOf(sha, size, true, false)
	d := PlaceCopies(uint64(size), condemned, all)
	for _, machine := range d.Drop {
		if h := x.machines[machine]; h != nil {
			h.review = set(h.review, sha)
		} else if machine == storeName {
			x.ownReview = set(x.ownReview, sha)
		}
	}
	if d.Keep == "" {
		if delete(x.waiting, sha); d.Wants {
			x.waiting[sha] = !safe(all)
		}
		return
	}
	ref := contract.FileRef{SHA256: sha, SizeBytes: size}
	target := x.machines[d.Keep]
	if _, cached := target.files[sha]; cached {
		target.keeping = keepRef(target.keeping, ref)
		delete(x.waiting, sha)
		return
	}
	fromStore := !slices.ContainsFunc(d.Sources, func(machine string) bool { return machine != storeName })
	if fromStore && x.feeding != "" {
		x.waiting[sha] = !safe(all)
		return
	}
	if target.fetching != "" {
		d = PlaceCopies(uint64(size), false, x.holdersOf(sha, size, true, true))
		if d.Keep == "" {
			x.waiting[sha] = !safe(all)
			return
		}
		target = x.machines[d.Keep]
	}
	target.keeping, target.fetching = keepRef(target.keeping, ref), sha
	if fromStore {
		x.feeding = sha
	}
	delete(x.waiting, sha)
}

func keepRef(m map[string]contract.FileRef, ref contract.FileRef) map[string]contract.FileRef {
	if m == nil {
		m = map[string]contract.FileRef{}
	}
	m[ref.SHA256] = ref
	return m
}

// settleBatch decides up to n changed files, then, when a machine came
// free, the waiting ones: files under two copies before files that only
// want to move. It reports whether changed files remain.
func (x *index) settleBatch(n int) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	if !x.active() {
		return false
	}
	x.look(x.now())
	for sha := range x.dirty {
		if n--; n < 0 {
			return true
		}
		delete(x.dirty, sha)
		x.decide(sha)
	}
	if !x.rescan {
		return false
	}
	x.rescan = false
	for _, under := range []bool{true, false} {
		for _, sha := range slices.Sorted(maps.Keys(x.waiting)) {
			if !x.idle() {
				return false
			}
			if x.waiting[sha] == under {
				x.decide(sha)
			}
		}
	}
	return false
}

// idle reports a present machine that is not fetching.
func (x *index) idle() bool {
	for _, h := range x.machines {
		if h.present && h.fetching == "" && h.room > 0 {
			return true
		}
	}
	return false
}

// settle decides every changed file. The lock is released between batches
// so reports and fetchers never wait behind a long pass.
func (x *index) settle() {
	for x.settleBatch(1024) {
	}
}

// relieveOwn picks the store's files to move off when its disk is short
// bytes of the room it should have, in a stable order.
func (x *index) relieveOwn(short uint64) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if short == 0 && len(x.ownOut) == 0 {
		return
	}
	for sha := range x.ownOut {
		x.touch(sha)
	}
	x.ownOut = nil
	var freed uint64
	for _, sha := range slices.Sorted(maps.Keys(x.own)) {
		if freed >= short {
			break
		}
		x.ownOut = set(x.ownOut, sha)
		freed += uint64(x.own[sha])
		x.touch(sha)
	}
}

// releaseOwn returns the store's files it may unlink now, each marked as
// going so no other holder is dropped against it meanwhile.
func (x *index) releaseOwn() []string {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.look(x.now())
	var out []string
	for sha := range x.ownReview {
		if _, held := x.own[sha]; held && x.mayDrop(sha, storeName) {
			x.ownGoing = set(x.ownGoing, sha)
			out = append(out, sha)
		}
	}
	x.ownReview = nil
	return out
}

// confirmOwn decides again, as the store is about to unlink sha, whether
// it still may: the holders it counted on may have left since releaseOwn.
// A file that has to stay counts as the store's copy again.
func (x *index) confirmOwn(sha string) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.look(x.now())
	delete(x.ownGoing, sha)
	if _, held := x.own[sha]; held && x.mayDrop(sha, storeName) {
		x.ownGoing = set(x.ownGoing, sha)
		return true
	}
	x.touch(sha)
	x.nudge()
	return false
}

// keepOwn puts back a file the store could not unlink.
func (x *index) keepOwn(sha string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	delete(x.ownGoing, sha)
	x.touch(sha)
}

// elsewhere reports whether a present machine keeps sha at size (-1: any
// size), and whether the file is known at all: the queue's index
// references it, or a machine, present or not, was last known to keep it.
func (x *index) elsewhere(sha string, size int64) (present, known bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	if ref, ok := x.refs[sha]; ok && (size < 0 || ref == size) {
		known = true
	}
	for machine := range x.holders[sha] {
		h := x.machines[machine]
		if _, kept := h.kept[sha]; !kept || size >= 0 && h.files[sha] != size {
			continue
		}
		_, suspect := h.suspect[sha]
		known = true
		present = present || h.host != "" && h.current(x.now()) && !suspect
	}
	return present, known
}

// protection counts the covered files by how many copies count: two that
// share no host, at least one, or none. A file the queue references whose
// bytes no present machine keeps and the store does not hold has none,
// wherever else its bytes may be.
func (x *index) protection(now time.Time) contract.Copies {
	var out contract.Copies
	if !x.active() {
		return out
	}
	seen := map[string]struct{}{}
	count := func(sha string) {
		if _, done := seen[sha]; done {
			return
		}
		seen[sha] = struct{}{}
		size, _ := x.file(sha)
		hs := x.holdersOf(sha, size, false, false)
		for i := range hs {
			// A machine that fell silent since anything last reported is
			// away now, whether or not the rule has looked yet.
			if h := x.machines[hs[i].Machine]; h != nil {
				hs[i].Present = h.host != "" && h.current(now)
			}
		}
		switch {
		case safe(hs):
			out.Safe++
			out.SafeBytes += size
		case slices.ContainsFunc(hs, CopyHolder.counts):
			out.Under++
			out.UnderBytes += size
		default:
			out.None++
			out.NoneBytes += size
			out.NoneSample = append(out.NoneSample, sha)
		}
	}
	defer func() {
		slices.Sort(out.NoneSample)
		out.NoneSample = out.NoneSample[:min(len(out.NoneSample), 20)]
	}()
	for sha := range x.refs {
		count(sha)
	}
	for sha := range x.own {
		count(sha)
	}
	others, room := 0, false
	for name, h := range x.machines {
		for sha := range h.kept {
			if _, condemned := x.condemned[sha]; !condemned {
				count(sha)
			}
		}
		out.Copying += len(h.keeping)
		if h.host != "" && h.current(now) && !slices.Contains(h.hosts(name), x.host) {
			others++
			room = room || h.room > 0
		}
	}
	switch {
	case out.Under == 0 || out.Copying > 0:
	case others == 0:
		out.Waiting = "no other machine is serving files: files stay at one copy until one joins"
	case !room:
		out.Waiting = "no other machine has room in a storage reservation: set storage_gb on one"
	default:
		out.Waiting = "no machine independent of the current holder has room for the remaining files"
	}
	return out
}

// refsPeriod is how often the files the queue's index references are read
// again. Files the store takes or retention removes are followed as they
// happen; the reading catches what changed any other way.
const refsPeriod = time.Minute

// KeepCopies starts the two-copy rule for this store, the kept files of the
// queue's own machine host: it reads the files the queue's index references
// (refs, which takes no queue lock) and lists what the store holds, then
// answers each machine's holdings report with the files to keep and drop
// until ctx ends. Both are read when the first machine offers room, so a
// fleet that lends none pays nothing, and nothing is decided before both
// are complete.
func (s *Store) KeepCopies(ctx context.Context, host string, refs func() ([]contract.FileRef, error)) {
	s.index.mu.Lock()
	s.index.host = host
	s.index.mu.Unlock()
	s.loadSuspects()
	seek := make(chan struct{}, 1)
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-s.index.lent:
		}
		for read := false; !read; {
			referenced, err := refs()
			if read = err == nil; read {
				s.index.referenced(referenced)
				continue
			}
			log.Printf("queue: could not read the file index, so no file is placed yet: %v", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(contract.IdlePeriod):
			}
		}
		files, condemned := s.list()
		s.index.listed(files, condemned)
		again := time.NewTicker(refsPeriod)
		defer again.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-again.C:
				if referenced, err := refs(); err == nil {
					s.index.referenced(referenced)
				}
			case <-s.index.wake:
			}
			s.index.relieveOwn(s.short())
			s.index.settle()
			for _, sha := range s.index.releaseOwn() {
				if err := s.release(sha); err != nil {
					log.Printf("queue: could not release %s to the machines that keep it: %v", sha, err)
				}
			}
			s.saveSuspects()
			select {
			case seek <- struct{}{}:
			default:
			}
		}
	}()
	// Looking for a file in the store's cold tier can wait on a share for
	// as long as the share likes. It has its own turn, so the files that
	// are somewhere are never placed late because of it.
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-seek:
				s.offerUnheld()
			}
		}
	}()
}

// offerUnheld looks in the store, cold tier included, for the next
// referenced file that nothing reports, and offers it to the machines when
// it is there. A file that is not there is passed over until the index is
// read again; a store that cannot say now is asked again at the next wake.
func (s *Store) offerUnheld() {
	ref, ok := s.index.nextUnheld()
	if !ok {
		return
	}
	f, _, _, err := s.find(ref.SHA256, ref.SizeBytes)
	if f != nil {
		f.Close()
		s.index.offer(ref)
		return
	}
	s.index.mu.Lock()
	if err != nil {
		s.index.unheld = slices.Insert(s.index.unheld, 0, ref.SHA256)
	} else {
		s.index.nudge() // not there: look for the next one
	}
	s.index.mu.Unlock()
}

func (s *Store) suspectsPath() string { return filepath.Join(s.root, "suspects.json") }

// saveSuspects writes down which copies are not trusted, so a restarted
// queue does not count them again before their machines have hashed them.
func (s *Store) saveSuspects() {
	doubted, changed := s.index.suspects()
	if !changed {
		return
	}
	data, err := json.Marshal(doubted)
	if err == nil {
		err = writeAtomic(s.suspectsPath(), data)
	}
	if err != nil {
		log.Printf("queue: could not record suspect copies: %v", err)
		s.index.mu.Lock()
		s.index.doubtful = true // written at the next wake
		s.index.mu.Unlock()
	}
}

// loadSuspects reads them back. A record that cannot be read is no reason
// to trust or to doubt anything: the next failed read names its holders.
func (s *Store) loadSuspects() {
	data, err := os.ReadFile(s.suspectsPath())
	if missing(err) {
		return
	}
	var doubted map[string][]string
	if err == nil {
		err = json.Unmarshal(data, &doubted)
	}
	if err != nil {
		log.Printf("queue: could not read suspect copies: %v", err)
		return
	}
	s.index.remember(doubted)
}

// short is how far the store's disk is from the room it should have: the
// headroom worker caches keep, or its floor plus the uploads now refused.
func (s *Store) short() uint64 {
	free, total, err := s.disk(s.root)
	if err != nil {
		return 0
	}
	floor := s.floor
	if floor == 0 {
		floor = Floor(total)
	}
	target := max(min(total/5, 150*gib), floor+min(s.Demand(), ^uint64(0)-floor))
	return target - min(target, free)
}

// release unlinks one of the store's own files that two other machines
// keep, decided again under the placement lock just before the unlink. No
// tombstone is left: the file is still stored, elsewhere.
func (s *Store) release(sha string) error {
	lock := s.placement(sha)
	lock.Lock()
	defer lock.Unlock()
	if !s.index.confirmOwn(sha) {
		return nil
	}
	if err := s.local.removeStored(sha); err != nil {
		s.index.keepOwn(sha)
		return err
	}
	return localfs.SyncParent(s.blobPath(sha))
}

// list reads the store's file names and sizes once, outside every lock.
func (s *Store) list() (map[string]int64, []string) {
	files := map[string]int64{}
	var condemned []string
	shards, _ := os.ReadDir(filepath.Join(s.root, "blobs"))
	for _, shard := range shards {
		entries, _ := os.ReadDir(filepath.Join(s.root, "blobs", shard.Name()))
		for _, e := range entries {
			name := e.Name()
			if sha, gone := strings.CutSuffix(name, ".expired"); gone && validSHA(sha) {
				condemned = append(condemned, sha)
			} else if info, err := e.Info(); err == nil && validSHA(name) && info.Mode().IsRegular() {
				files[name] = info.Size()
			}
		}
	}
	return files, condemned
}
