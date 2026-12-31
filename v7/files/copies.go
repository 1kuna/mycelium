package files

import (
	"cmp"
	"context"
	"iter"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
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
	Going     bool     // about to leave: counts for nothing, and can still be read from
	Barred    bool     // the file's owner doesn't let it be stored here: counts for nothing
	Storage   bool     // the operator marked this machine as storage
	StandsBy  bool     // the job this saves would go on here
	WantsOut  bool     // a write on it was refused room that kept files occupy
	Trouble   answer   // what its failures so far say about giving it the file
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

func (h CopyHolder) counts() bool {
	return h.Present && h.Kept && !h.Releasing && !h.Going && !h.Barred
}

// takes reports whether the machine can take a file it doesn't keep.
func (h CopyHolder) takes(size uint64) answer {
	if !h.Present || h.Going || h.Barred || h.Room == 0 || h.Room < size {
		return no
	}
	return h.Trouble
}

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

// better orders keepers: the machine a saved job would go on at, storage machines, then machines that already have
// the bytes, then the most room. Drops take the same order reversed.
func better(a, b CopyHolder) int {
	return cmp.Or(
		-cmp.Compare(rank(a.StandsBy), rank(b.StandsBy)),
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

// PlaceCopies decides one file. A condemned file is dropped everywhere, from
// caches too.
// Otherwise a copy is added while the file is not safe or a holder wants
// out, and a holder is dropped only when two independent copies remain
// without it.
func PlaceCopies(size uint64, condemned bool, hs []CopyHolder) CopyDecision {
	var d CopyDecision
	if condemned {
		for _, h := range hs {
			if h.Present && (h.Kept || h.Cached) {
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
		if target.Kept || target.takes(size) != yes {
			continue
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
	host      string           // the queue's own machine; "" while the store keeps no copies
	own       map[string]int64 // the store's own files
	refs      map[string]int64 // the files the queue's index references, wherever their bytes are
	asks      *errands         // the files decisions wait for
	doubt     func(storedFile) // has the store's own copy of a file read
	turn      int
	owners    map[string]map[string]int // whose each of those files is: empty if nothing named it yet
	naming    naming                    // what the queue said about that since
	policy    *contract.Policy          // where owners let their files be stored
	onShare   shareCheck                // nil without a NAS
	back      map[string]*fetching      // files the queue has no copy of and needs one
	backWake  chan struct{}
	backTurn  int
	listing   map[string]struct{}               // files removed while own was first listed; nil once it is complete
	condemned map[string]struct{}               // digests retention removed and nothing stored again
	dirty     map[string]struct{}               // digests whose holders changed
	fresh     map[string]uint64                 // files the store just took, by the report count then
	reports   uint64                            // listings applied so far
	standby   atomic.Pointer[map[string]string] // files of running jobs' saves, and the machine each job would go on at
	waiting   map[string]bool                   // digests no free machine could take; true when under two copies
	feeding   [2]string                         // the digests machines are fetching from the store alone, by slot
	ownOut    map[string]struct{}               // the store's files to move off so its disk has room
	ownReview map[string]struct{}               // the store's files it may be able to drop
	ownGoing  map[string]struct{}               // the store's files being unlinked now
	rescan    bool                              // a machine came free: look at waiting again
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
	present   bool                // serving and current at the last look
	asked     time.Time           // when it last said it is about to leave
	going     bool                // whether that still held at the last look
	keeping   map[string]asked    // asked to keep, not yet reported kept
	asking    int64               // the bytes of those
	fetching  [2]string           // those of them it has to fetch, by slot
	trouble   trouble             // with keeping files
	failed    map[string]*trouble // with one file; tried again at once when a machine arrives or its room grows
	releasing map[string]struct{} // asked to drop in its last reply
	review    map[string]struct{} // kept files to decide again at its next report
	listed    uint64              // copies.reports at its last listing
	unlisted  bool                // it reported a version whose list has not arrived
	suspect   map[string]struct{} // files a fetcher could not verify from it; they count for nothing
	leaving   map[string]struct{} // kept files to move off so its refused writes fit
}

// shareCheck says whether the NAS has a copy of a file (there) that was read
// back right (good). If that copy will be the only one, it must have been read
// just now: a share that is gone since would take the file with it.
type shareCheck func(sha string, only bool) (good, there bool)

type asked struct {
	contract.FileRef
	at time.Time
}

// slot is which of a machine's two fetches a file takes: a small one never
// waits for a large one.
func slot(size int64) int {
	if size > largeFile {
		return 1
	}
	return 0
}

// fetching is a file the queue's own store fetches from a machine.
type fetching struct {
	trouble
	inLine
	busy bool
}

const maxRetry = 10 * time.Minute

func newCopies() copies {
	return copies{asks: &errands{files: map[string]*errand{}, wake: make(chan struct{}, 1)}, own: map[string]int64{}, listing: map[string]struct{}{}, condemned: map[string]struct{}{},
		dirty: map[string]struct{}{}, fresh: map[string]uint64{}, waiting: map[string]bool{}, wake: make(chan struct{}, 1), back: map[string]*fetching{}, backWake: make(chan struct{}, 1), lent: make(chan struct{})}
}

// starting: the queue can't tell yet which files its machines keep. It reads
// its own lists once a machine offers to keep files, and every machine there
// has reported within two periods.
func (x *index) starting() bool {
	if x.host == "" || x.listing == nil {
		return false
	}
	select {
	case <-x.lent:
		return true
	default:
		return x.now().Sub(x.since) <= 2*contract.IdlePeriod
	}
}

// unheard: the queue can't tell yet what its machines keep or could take.
func (x *index) unheard() bool {
	if x.host == "" {
		return false
	}
	if x.now().Sub(x.since) <= 2*contract.IdlePeriod {
		return true
	}
	select {
	case <-x.lent:
		return x.listing != nil
	default:
		return false
	}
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
		if _, indexed := x.refs[ref.SHA256]; !indexed && x.owners[ref.SHA256] == nil {
			x.owners[ref.SHA256] = map[string]int{}
		}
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
		delete(x.owners, sha)
	}
	x.touch(sha)
	x.nudge()
}

// referenced replaces the files the queue's index references with a later
// reading of it. A file the store took while the index was read stays.
func (x *index) referenced(refs []contract.OwnedFile) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.hear()
	owners := make(map[string]map[string]int, len(refs))
	now := make(map[string]int64, len(refs))
	for _, ref := range refs {
		if _, condemned := x.condemned[ref.SHA256]; !condemned {
			now[ref.SHA256] = ref.SizeBytes
			owners[ref.SHA256] = ref.For
		}
	}
	for sha, size := range x.refs {
		if _, still := now[sha]; still {
			continue
		}
		if _, held := x.own[sha]; held {
			now[sha], owners[sha] = size, x.owners[sha]
		} else {
			x.touch(sha)
		}
	}
	for sha := range now {
		if _, was := x.refs[sha]; !was {
			x.touch(sha)
		}
	}
	before := x.owners
	x.refs, x.owners = now, owners
	for sha, was := range before { // named while the index was read
		if _, still := now[sha]; still {
			x.addOwners(sha, was)
		}
	}
	x.nudge()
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
				h.suspect = set(h.suspect, sha)
				x.touch(sha)
			}
		}
	}
	x.nudge()
}

// leaving reports a machine, or the one it is reached through, that said it
// is about to leave and has not gone back on it: it says so again every
// second while it waits, and goes at once after.
func (x *index) leaving(h *holding, now time.Time) bool {
	if via := x.machines[h.via]; h.via != "" && via != nil && x.leaving(via, now) {
		return true
	}
	return now.Sub(h.asked) <= 4*contract.IdlePeriod
}

// leave hears that machine is about to leave. Its copies stop counting at
// once, so others are made, and it reports the files no other machine keeps
// yet, from the last list it sent. known: the queue has that list. present:
// the machine is still there to copy them from.
func (x *index) leave(machine string) (only []contract.FileRef, known, present bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	now := x.now()
	if h := x.machines[machine]; h != nil {
		h.asked = now
	}
	x.look(now)
	x.nudge()
	for name, h := range x.machines {
		if name != machine && h.via != machine {
			continue
		}
		if h.unlisted || x.listing != nil {
			return nil, false, h.present
		}
		known, present = known || name == machine, present || h.present
		for sha := range h.kept {
			size, _ := x.file(sha)
			if _, condemned := x.condemned[sha]; !condemned && !slices.ContainsFunc(x.holdersOf(sha, size, false, false), CopyHolder.counts) {
				only = append(only, contract.FileRef{SHA256: sha, SizeBytes: size})
			}
		}
	}
	return only, known, present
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
		}
		if _, asked := h.keeping[sha]; asked {
			h.unask(sha)
			x.fetched(h, sha)
			h.trouble = trouble{}
		}
		delete(h.failed, sha)
	}
	for sha := range h.kept {
		if _, still := now[sha]; !still {
			x.touch(sha)
		}
	}
	h.kept = now
}

// refused hears that a machine couldn't keep sha. began is when it was asked,
// if it simply never finished. The store's own copy may be why.
func (x *index) refused(h *holding, sha string, began time.Time) {
	size := h.keeping[sha].SizeBytes
	h.unask(sha)
	f := h.failed[sha]
	if f == nil {
		if f = (&trouble{}); h.failed == nil {
			h.failed = map[string]*trouble{}
		}
		h.failed[sha] = f
	}
	if _, own := x.own[sha]; own && x.doubt != nil && (f.since.IsZero() || size <= largeFile) {
		x.doubt(blobFile(contract.FileRef{SHA256: sha, SizeBytes: size}))
	}
	f.fail(sha, began, x.now(), maxRetry)
	h.trouble.fail(sha, time.Time{}, x.now(), maxRetry)
	x.fetched(h, sha)
	x.touch(sha)
}

func (x *index) fetched(h *holding, sha string) {
	for i := range h.fetching {
		if h.fetching[i] == sha {
			h.fetching[i] = ""
			if x.feeding[i] == sha {
				x.feeding[i] = ""
			}
			x.rescan = true
		}
	}
}

// look notices machines that arrived or went: their files' copies changed.
func (x *index) look(now time.Time) {
	for _, h := range x.machines {
		present, going := h.host != "" && h.current(now), x.leaving(h, now)
		if present == h.present && going == h.going {
			continue
		}
		h.present, h.going = present, going
		for sha := range h.files {
			x.touch(sha)
		}
		for sha := range h.keeping {
			x.touch(sha)
			x.fetched(h, sha)
		}
		h.keeping, h.asking, h.releasing = nil, 0, nil
		if present {
			x.rescan = true
			for _, other := range x.machines {
				other.again(now)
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
	for _, h := range x.machines {
		if t := &h.trouble; !t.retry.IsZero() && !now.Before(t.retry) {
			t.retry, x.rescan = time.Time{}, true
		}
		least := takesAtLeast
		if !h.trouble.since.IsZero() { // it got nothing done since it failed
			least = time.Minute
		}
		for sha, f := range h.failed {
			if !f.retry.IsZero() && !now.Before(f.retry) {
				f.retry = time.Time{}
				x.touch(sha)
				x.rescan = true
			}
		}
		for sha, a := range h.keeping {
			if now.Sub(a.at) > takesFor(a.SizeBytes, least) { // the files behind it go on
				x.refused(h, sha, a.at)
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
	if r.Room > 0 || len(h.kept) > 0 {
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
		h.again(x.now())
	}
	h.room = r.Room
	if r.Short != h.short {
		h.short = r.Short
		h.leaving = x.relieve(h.leaving, maps.Keys(h.kept), h.files, uint64(h.short))
	}
	for _, sha := range r.Failed {
		if _, asked := h.keeping[sha]; asked {
			x.refused(h, sha, time.Time{})
		}
	}
	x.look(x.now())
	for sha := range h.releasing {
		h.review = set(h.review, sha)
	}
	h.releasing = nil
	if x.onShare != nil && !h.storage {
		for sha := range h.kept {
			if x.localAndShare(sha) {
				h.review = set(h.review, sha)
			}
		}
	}
	for sha := range h.review {
		_, kept := h.kept[sha]
		_, has := h.files[sha]
		if _, gone := x.condemned[sha]; !kept && !(gone && has) {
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
	for _, a := range h.keeping {
		keep = append(keep, a.FileRef)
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

// relieve selects the same stable prefix for a keeper and the queue.
// Revisit both sets so a shrinking shortage cancels old moves too.
func (x *index) relieve(old map[string]struct{}, held iter.Seq[string], sizes map[string]int64, short uint64) map[string]struct{} {
	for sha := range old {
		x.touch(sha)
	}
	if short == 0 {
		return nil
	}
	var leaving map[string]struct{}
	for _, sha := range slices.Sorted(held) {
		leaving = set(leaving, sha)
		x.touch(sha)
		size := uint64(sizes[sha])
		if size >= short {
			break
		}
		short -= size
	}
	return leaving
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
// file, two other machines on different hosts keep it, or its owner allows no
// copy there and enough others are left. Only machines
// whose current list the queue holds count here, so a copy another machine
// has since dropped never stands in for one.
func (x *index) mayDrop(sha, machine string) bool {
	if h := x.machines[machine]; h != nil && !h.storage && x.localAndShare(sha) {
		return true
	}
	size, _ := x.file(sha)
	_, condemned := x.condemned[sha]
	x.hear()
	hs := x.holdersOf(sha, size, false, false)
	for i := range hs {
		if h := x.machines[hs[i].Machine]; h != nil && h.unlisted {
			hs[i].Present = false
		}
	}
	if slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Machine == machine && h.Barred }) && !condemned {
		if slices.ContainsFunc(hs, func(h CopyHolder) bool {
			return h.counts() && (h.Machine != storeName || x.onShare == nil || x.localAndShare(sha))
		}) {
			return true
		}
		if x.onShare != nil {
			// If only the share can take custody, require a fresh readback.
			good, _ := x.onShare(sha, true)
			return good
		}
		return false
	}
	return slices.Contains(PlaceCopies(uint64(size), condemned, hs).Drop, machine)
}

// A remembered NAS check can only stand in for an extra copy while the
// queue has its local copy. The cold tier alone verifies and demotes that copy.
func (x *index) localAndShare(sha string) bool {
	_, local := x.own[sha]
	_, going := x.ownGoing[sha]
	if x.onShare == nil || !local || going {
		return false
	}
	good, _ := x.onShare(sha, false)
	return good
}

// holdersOf lists the store and every machine that holds or is fetching
// sha. With candidates it adds the other machines; free leaves out those of
// them that are busy with another fetch. A file
// nothing has named yet stays where it is: who may keep it isn't known.
func (x *index) holdersOf(sha string, size int64, candidates, free bool) []CopyHolder {
	var hs []CopyHolder
	owners := x.owners[sha]
	unnamed := len(owners) == 0
	var standby map[string]string
	if at := x.standby.Load(); at != nil {
		standby = *at
	}
	if _, ok := x.own[sha]; ok {
		c := CopyHolder{Machine: storeName, Hosts: []string{x.host}, Present: true, Kept: true}
		_, c.WantsOut = x.ownOut[sha]
		_, c.Releasing = x.ownGoing[sha]
		c.Fixed = !c.WantsOut
		hs = append(hs, c)
	}
	for name, h := range x.machines {
		_, held := h.files[sha]
		_, keeping := h.keeping[sha]
		room := h.room - h.asking
		// An older worker can still advertise its cap as a storage offer.
		if unnamed || x.onShare != nil && !h.storage {
			room = 0
		}
		failed := cmp.Or(h.failed[sha], &trouble{})
		if _, suspect := h.suspect[sha]; suspect || held && h.files[sha] != size {
			continue // unverified or short bytes are no copy, and no place to put one
		}
		barred := x.policy != nil && !unnamed && !x.policy.Stores(owners, name)
		if !held && !keeping && (!candidates || free && h.fetching[slot(size)] != "") {
			continue
		}
		c := CopyHolder{Machine: name, Hosts: h.hosts(name), Disk: h.disk, Present: h.present, Going: h.going, Barred: barred, Cached: held, Keeping: keeping,
			Trouble: answers(&h.trouble, failed, x.now()),
			Storage: h.storage, StandsBy: standby[sha] == name, Room: uint64(max(room, 0))}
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
// transfer goes to a machine that is not already fetching one like it; with none
// free the file waits. One machine at a time fetches a small file only the store
// holds, and one a large one, so repair never multiplies the reads on the queue's disk.
func (x *index) decide(sha string) {
	size, covered := x.file(sha)
	if !covered {
		delete(x.waiting, sha)
		for _, h := range x.machines {
			delete(h.failed, sha)
		}
		return
	}
	_, condemned := x.condemned[sha]
	for machine := range x.holders[sha] {
		// Bytes of another size are not this file: their holder hashes
		// them again, and removes what the hash proves wrong.
		if h := x.machines[machine]; !condemned && h.files[sha] != size {
			h.suspect = set(h.suspect, sha)
		}
	}
	all := x.holdersOf(sha, size, true, false)
	if !condemned && x.stranded(sha, all) {
		x.fetchBack(contract.FileRef{SHA256: sha, SizeBytes: size})
	}
	for i, c := range all {
		if c.Barred && c.Keeping { // asked before its owner said no
			h := x.machines[c.Machine]
			h.unask(sha)
			x.fetched(h, sha)
			all[i].Keeping = false
		}
		if c.Barred && c.Kept { // mayDrop decides, at each report until then
			h := x.machines[c.Machine]
			h.review = set(h.review, sha)
		}
	}
	if safe(all) {
		for _, h := range x.machines {
			delete(h.failed, sha)
		}
	}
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
		target.ask(ref, x.now())
		delete(x.waiting, sha)
		return
	}
	at := slot(size)
	fromStore := !slices.ContainsFunc(d.Sources, func(machine string) bool { return machine != storeName })
	if fromStore && x.feeding[at] != "" {
		x.waiting[sha] = !safe(all)
		return
	}
	if target.fetching[at] != "" {
		d = PlaceCopies(uint64(size), false, x.holdersOf(sha, size, true, true))
		if d.Keep == "" {
			x.waiting[sha] = !safe(all)
			return
		}
		target = x.machines[d.Keep]
	}
	target.ask(ref, x.now())
	target.fetching[at] = sha
	if fromStore {
		x.feeding[at] = sha
	}
	delete(x.waiting, sha)
}

// stranded reports a file that only machines hold which may not keep it.
func (x *index) stranded(sha string, hs []CopyHolder) bool {
	if slices.ContainsFunc(hs, CopyHolder.counts) || !slices.ContainsFunc(hs, func(h CopyHolder) bool { return h.Barred && h.Present && h.Kept }) {
		return false
	}
	if x.onShare == nil {
		return true
	}
	_, there := x.onShare(sha, true)
	return !there
}

// comesBack reports a file the queue's own store should fetch: one that is
// stranded, or one that a decision waits for and that only one machine has.
func (x *index) comesBack(sha string, hs []CopyHolder) bool {
	if x.stranded(sha, hs) {
		return true
	}
	if _, held := x.own[sha]; held || !x.asks.wanted(sha, x.now()) || !slices.ContainsFunc(hs, CopyHolder.counts) || safe(hs) {
		return false
	}
	if x.onShare == nil {
		return true
	}
	_, there := x.onShare(sha, false)
	return !there
}

// fetchBack has the queue's own store take a file.
func (x *index) fetchBack(ref contract.FileRef) *fetching {
	b := x.back[ref.SHA256]
	if b == nil {
		b = &fetching{inLine: inLine{x.now(), ref.SizeBytes, ref.SizeBytes}}
		x.back[ref.SHA256] = b
	}
	select {
	case x.backWake <- struct{}{}:
	default:
	}
	return b
}

// nextBack picks a file to fetch back now, in the order of the share's errands.
func (x *index) nextBack() (contract.FileRef, bool) {
	x.mu.Lock()
	defer x.mu.Unlock()
	now, large := x.now(), 0
	for _, b := range x.back {
		if b.busy && b.size > largeFile {
			large++
		}
	}
	for {
		var next string
		for sha, b := range x.back {
			if !b.busy && !b.resting(now) && (large < errandRunners/2 || b.size <= largeFile) &&
				(next == "" || b.before(&x.back[next].inLine, x.backTurn) < 0) {
				next = sha
			}
		}
		if next == "" {
			return contract.FileRef{}, false
		}
		size, _ := x.file(next)
		if _, condemned := x.condemned[next]; condemned || !x.comesBack(next, x.holdersOf(next, size, false, false)) {
			delete(x.back, next)
			continue
		}
		x.backTurn++
		x.back[next].busy = true
		return contract.FileRef{SHA256: next, SizeBytes: size}, true
	}
}

// again has h's failures tried again at once. They still count.
func (h *holding) again(now time.Time) {
	for _, f := range h.failed {
		f.retry = now
	}
	if h.trouble.retry.After(now) {
		h.trouble.retry = now
	}
}

func (h *holding) ask(ref contract.FileRef, now time.Time) {
	h.unask(ref.SHA256)
	if h.keeping == nil {
		h.keeping = map[string]asked{}
	}
	h.keeping[ref.SHA256] = asked{ref, now}
	h.asking += ref.SizeBytes
}

func (h *holding) unask(sha string) {
	h.asking -= h.keeping[sha].SizeBytes
	delete(h.keeping, sha)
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
	x.hear()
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
	waiting := slices.Collect(maps.Keys(x.waiting))
	x.turn++
	x.asks.inOrder(waiting, x.turn)
	for _, under := range []bool{true, false} {
		for _, sha := range waiting {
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

// idle reports a present machine that can fetch another file.
func (x *index) idle() bool {
	for _, h := range x.machines {
		if h.present && slices.Contains(h.fetching[:], "") && h.room > 0 && (x.onShare == nil || h.storage) {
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
	x.ownOut = x.relieve(x.ownOut, maps.Keys(x.own), x.own, short)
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

// kept reports whether any machine was last known to keep sha.
func (x *index) kept(sha string) bool {
	x.mu.RLock()
	defer x.mu.RUnlock()
	for machine := range x.holders[sha] {
		if _, kept := x.machines[machine].kept[sha]; kept {
			return true
		}
	}
	return x.starting()
}

// elsewhere reports whether a present machine keeps sha at size (-1: any
// size), and whether the file is known at all: the queue's index
// references it, or a machine, present or not, was last known to keep it.
// A queue that has just started can't say yet, so any file may be known.
func (x *index) elsewhere(sha string, size int64) (present, known bool) {
	x.mu.RLock()
	defer x.mu.RUnlock()
	known = x.starting()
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
		out.Waiting = "no machine independent of the current holder has room for the remaining files and may keep them"
	}
	return out
}

// refsPeriod is how often the files the queue's index references are read
// again. Files the store takes or retention removes are followed as they
// happen; the reading catches what changed any other way.
const refsPeriod = time.Minute

// StandBy says which machine each file of a running job's save is wanted at,
// so that the second copy the file gets anyway is the one that helps. The queue
// says it while it holds its own lock, so it waits for none here.
func (s *Store) StandBy(at map[string]string) {
	s.index.standby.Store(&at)
}

// KeepCopies starts the two-copy rule for this store, the kept files of the
// queue's own machine host: it reads the files the queue's index references
// (refs, which takes no queue lock) and lists what the store holds, then
// answers each machine's holdings report with the files to keep and drop
// until ctx ends. Both are read when a machine offers room or reports
// existing kept files. Nothing is decided before both reads are complete.
func (s *Store) KeepCopies(ctx context.Context, host string, refs func() ([]contract.OwnedFile, error)) {
	s.index.mu.Lock()
	s.index.host = host
	s.index.mu.Unlock()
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
		for range errandRunners { // a machine that hangs holds up only its own
			go s.fetchesBack(ctx)
		}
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
				s.lookAgain()
			case <-s.index.wake:
			}
			short, _ := s.shortfall(0, false) // no release when the disk cannot be read
			s.index.relieveOwn(short)
			s.index.settle()
			for _, sha := range s.index.releaseOwn() {
				if err := s.release(sha); err != nil {
					log.Printf("queue: could not release %s to the machines that keep it: %v", sha, err)
				}
			}
		}
	}()
}

// fetchesBack fetches files back until ctx ends.
func (s *Store) fetchesBack(ctx context.Context) {
	again := time.NewTicker(contract.IdlePeriod)
	defer again.Stop()
	for {
		for s.bringBack(ctx) {
		}
		select {
		case <-ctx.Done():
			return
		case <-s.index.backWake:
		case <-again.C:
		}
	}
}

// bringBack fetches one file the queue needs a copy of. Machines that may not
// keep it drop it once the queue or the NAS has it. It reports whether to continue.
func (s *Store) bringBack(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	ref, ok := s.index.nextBack()
	if !ok {
		return false
	}
	err := s.fetchKept(ctx, ref)
	canceled := ctx.Err() != nil
	if err != nil && !canceled {
		log.Printf("queue: could not fetch %s back from the machines that keep it: %v", ref.SHA256, err)
	}
	s.index.mu.Lock()
	defer s.index.mu.Unlock()
	if f := s.index.back[ref.SHA256]; f != nil && err != nil {
		f.busy = false
		if !canceled {
			f.fail(ref.SHA256, time.Time{}, s.index.now(), maxRetry)
		}
	} else {
		delete(s.index.back, ref.SHA256)
	}
	return !canceled
}

func (s *Store) fetchKept(ctx context.Context, ref contract.FileRef) error {
	err := unavailable()
	for _, h := range s.index.Holders(ref.SHA256, "") {
		watched, tick, stop := watchProgress(ctx, refusesFor)
		var res *http.Response
		if res, err = s.askHolder(watched, h, http.MethodGet, ref.SHA256, nil); err == nil {
			err = s.putVerified(watched, &ticker{r: res.Body, tick: tick}, ref, returnBlob)
			res.Body.Close()
		}
		if stop(); err == nil {
			return nil
		}
	}
	return err
}

// shortfall is how far the store's disk is from the room it should have: the
// routine headroom, its floor plus refused uploads, or the physical target
// the cold tier can reach for a waiting worker.
func (s *Store) shortfall(worker uint64, cold bool) (uint64, error) {
	free, total, err := s.disk(s.root)
	if err != nil {
		return 0, err
	}
	floor := s.floor
	if floor == 0 {
		floor = Floor(total)
	}
	routine := cleanLine(total)
	if cold {
		// Let the queue drop redundant bytes before a worker on the same
		// disk reaches its own cleanup line and evicts reusable files.
		routine = total / 4
	}
	target := max(worker, routine, floor+min(s.Demand(), ^uint64(0)-floor))
	return target - min(target, free), nil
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
	if err := s.removeStored(sha); err != nil {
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
