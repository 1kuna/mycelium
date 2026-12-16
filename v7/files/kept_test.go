package files

import (
	"bytes"
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// fleet is a queue's store and workers that keep files for it, each with a
// real cache, peer server and holdings reporter, stepped by hand.
type fleet struct {
	t       *testing.T
	q       *queueSide
	mu      sync.Mutex // now: the queue's own loop reads it when a test runs one
	now     time.Time
	workers map[string]*fleetWorker
}

type fleetWorker struct {
	cache  string
	stager *Stager
	keeper *Keeper
	peers  *Peers
	r      *reporter
	off    bool
}

func newFleet(t *testing.T) *fleet {
	f := &fleet{t: t, q: newQueueSide(t), now: time.Now(), workers: map[string]*fleetWorker{}}
	x := f.q.store.index
	x.now = f.clock
	x.host = "queue-host"
	x.listed(f.q.store.list())
	return f
}

func (f *fleet) clock() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fleet) advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

func (f *fleet) join(machine string, lent uint64, storage bool) *fleetWorker {
	f.t.Helper()
	cache := f.t.TempDir()
	t := NewTransfer(f.q.srv.URL, "secret-token", f.q.srv.Client()).(*transfer)
	w := &fleetWorker{cache: cache, stager: NewStager(cache, "", t, NewSweeper(lent))}
	if err := os.MkdirAll(filepath.Join(cache, "files"), 0o755); err != nil {
		f.t.Fatal(err)
	}
	w.keeper = w.stager.Keep(lent)
	w.r = &reporter{base: f.q.srv.URL, token: "secret-token", hc: f.q.srv.Client(), dir: filepath.Join(cache, "files"), moved: &t.moved,
		keeper: w.keeper, report: contract.Holdings{Machine: machine, Session: randomName(), Storage: storage}}
	f.workers[machine] = w
	f.start(machine)
	return w
}

func (f *fleet) start(machine string) {
	f.t.Helper()
	w := f.workers[machine]
	p, err := ServePeers(w.cache, "secret-token", w.r.moved)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { p.Close() })
	w.peers, w.off, w.r.report.Peer = p, false, p.Endpoint()
}

// kill takes a machine off the network and lets the queue notice.
func (f *fleet) kill(machine string) {
	w := f.workers[machine]
	w.peers.Close()
	w.off = true
	f.advance(3 * contract.IdlePeriod)
	for _, live := range f.workers {
		if !live.off {
			if _, err := live.r.once(context.Background()); err != nil {
				f.t.Fatal(err)
			}
		}
	}
}

// settle runs report rounds until no machine is asked for anything and no
// fetch is running, checking after every round that no file lost a copy
// it could have kept.
func (f *fleet) settle(floor map[string]int) {
	f.t.Helper()
	x := f.q.store.index
	for range 40 {
		for _, machine := range slices.Sorted(maps.Keys(f.workers)) {
			w := f.workers[machine]
			if w.off {
				continue
			}
			if _, err := w.r.once(context.Background()); err != nil {
				f.t.Fatal(err)
			}
			for busy := true; busy; time.Sleep(time.Millisecond) {
				w.keeper.mu.Lock()
				busy = len(w.keeper.fetching)+len(w.keeper.checking) > 0
				w.keeper.mu.Unlock()
			}
			x.settle()
			for sha, want := range floor {
				if got := len(f.keepers(sha)); got < want {
					f.t.Fatalf("%s has %d copies after %s reported, want at least %d", sha[:8], got, machine, want)
				}
			}
		}
		x.mu.RLock()
		quiet := len(x.dirty) == 0 && len(x.fresh) == 0
		for _, h := range x.machines {
			quiet = quiet && len(h.keeping) == 0 && len(h.releasing) == 0 && len(h.review) == 0 && len(h.suspect) == 0
		}
		x.mu.RUnlock()
		if quiet {
			return
		}
	}
	f.t.Fatal("the fleet did not settle")
}

// keepers lists who keeps sha right now, by the files on disk of the
// machines that are up.
func (f *fleet) keepers(sha string) []string {
	var out []string
	if ok, _ := exists(f.q.store.blobPath(sha)); ok {
		out = append(out, "queue-host")
	}
	for machine, w := range f.workers {
		if ok, _ := exists(keptPath(w.cache, sha)); ok && !w.off {
			out = append(out, machine)
		}
	}
	slices.Sort(out)
	return out
}

func (f *fleet) want(sha string, machines ...string) {
	f.t.Helper()
	if got := f.keepers(sha); !slices.Equal(got, machines) {
		f.t.Fatalf("%s kept on %v, want %v", sha[:8], got, machines)
	}
}

func (f *fleet) read(ref contract.FileRef, data []byte) {
	f.t.Helper()
	dest := filepath.Join(f.t.TempDir(), "got")
	if err := f.q.t.Get(context.Background(), ref, dest); err != nil {
		f.t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
		f.t.Fatal("wrong bytes")
	}
}

// publish uploads data as machine's job output would.
func (f *fleet) publish(machine string, data []byte) contract.FileRef {
	f.t.Helper()
	path := filepath.Join(f.t.TempDir(), "output")
	writeFile(f.t, path, data)
	file, err := os.Open(path)
	if err != nil {
		f.t.Fatal(err)
	}
	defer file.Close()
	w := f.workers[machine]
	w.stager.Adopt(context.Background(), file)
	ref, err := w.stager.t.Put(context.Background(), file)
	if err != nil {
		f.t.Fatal(err)
	}
	return ref
}

const lent = 1 << 30

// A result is safe as soon as its producer is asked to keep the bytes it
// already has: the queue's store sends nothing for the second copy.
func TestAResultIsKeptTwiceWithNothingSent(t *testing.T) {
	f := newFleet(t)
	f.join("producer", lent, false)
	f.join("idle", lent, false)
	f.settle(nil)
	ref := f.publish("producer", pattern(1<<20))
	served := f.q.store.index.served.Load()
	f.settle(nil)
	f.want(ref.SHA256, "producer", "queue-host")
	if sent := f.q.store.index.served.Load() - served; sent != 0 {
		t.Fatalf("the queue sent %d bytes for the second copy", sent)
	}
	if c := f.q.store.Holdings().Copies; c.Safe != 1 || c.Under != 0 {
		t.Fatalf("copies %+v, want one safe file", c)
	}
}

// With no NAS and the queue's own copy gone, a machine that dies is
// replaced from the surviving machine, every file stays readable, and a
// machine that comes back is trimmed without the count passing under two.
func TestALostHolderIsReplacedFromTheSurvivor(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("b", lent, false)
	data := pattern(2 << 20)
	ref := f.publish("a", data)
	f.settle(nil)
	if err := f.q.store.removeStored(ref.SHA256); err != nil { // the queue's disk needed the room
		t.Fatal(err)
	}
	f.settle(nil)
	f.want(ref.SHA256, "a", "b")

	f.join("c", lent, false)
	f.kill("a")
	f.read(ref, data) // before any repair
	served := f.q.store.index.served.Load()
	f.settle(map[string]int{ref.SHA256: 1})
	f.want(ref.SHA256, "b", "c")
	if sent := f.q.store.index.served.Load() - served; sent != 0 {
		t.Fatalf("the queue sent %d bytes; the survivor holds them", sent)
	}
	f.read(ref, data)

	f.start("a")
	f.settle(map[string]int{ref.SHA256: 2})
	if got := f.keepers(ref.SHA256); len(got) != 2 {
		t.Fatalf("kept on %v after the holder returned, want two", got)
	}
	f.read(ref, data)
}

// The queue's store is a holder like any machine: when it is the survivor,
// one machine fetches from it.
func TestTheStoreRepairsALostWorker(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	f.join("b", lent, false)
	f.kill("a")
	f.settle(map[string]int{ref.SHA256: 1})
	f.want(ref.SHA256, "b", "queue-host")
}

// A worker on the queue's own machine is no second copy, and a fleet of
// one machine says why its files stay at one.
func TestOneMachineStaysAtOneCopy(t *testing.T) {
	f := newFleet(t)
	f.join("queue-host", lent, false)
	data := pattern(1 << 20)
	ref := f.publish("queue-host", data)
	f.settle(nil)
	f.want(ref.SHA256, "queue-host")
	f.read(ref, data)
	if c := f.q.store.Holdings().Copies; c.Under != 1 || c.Waiting == "" {
		t.Fatalf("copies %+v, want one single-copy file and the reason", c)
	}
}

// A machine marked as storage takes the copy, and the unmarked producer is
// released once it has.
func TestAStorageMachineIsPreferred(t *testing.T) {
	f := newFleet(t)
	f.join("producer", lent, false)
	ref := f.publish("producer", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "producer", "queue-host")
	f.join("vault", lent, true)
	f.settle(map[string]int{ref.SHA256: 2})
	f.want(ref.SHA256, "queue-host", "vault")
}

// A file retention removes is dropped by every machine that kept it; a
// machine with nothing lent is never asked to keep one.
func TestRetentionAndReservations(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("unlent", 0, false)
	ref := f.publish("unlent", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	if err := f.q.store.Remove(context.Background(), ref); err != nil {
		t.Fatal(err)
	}
	f.settle(nil)
	f.want(ref.SHA256)
}

// A machine whose kept files crowd out a job's write hands them to another
// machine before it lets go.
func TestKeptFilesMakeWayForWork(t *testing.T) {
	f := newFleet(t)
	a := f.join("a", lent, false)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	f.join("b", lent, false)
	a.stager.sweep.(*sweeper).refused.Store(1)
	f.settle(map[string]int{ref.SHA256: 2})
	f.want(ref.SHA256, "b", "queue-host")
}

// A machine that announced a changed file list the queue has not received
// may have dropped the file already, so it cannot be one of the two copies
// that let another machine drop.
func TestADropNeedsTwoCurrentLists(t *testing.T) {
	x := newIndex()
	x.host = "queue-host"
	x.listed(nil, nil)
	ref := refOf([]byte("kept"))
	files, kept := []contract.FileRef{ref}, []string{ref.SHA256}
	report := func(machine string, list bool) contract.HoldingsReply {
		r := contract.Holdings{Machine: machine, Session: "s", Version: contract.HoldingsVersion(files, kept),
			Peer: &contract.PeerEndpoint{Port: 1, Pin: ref.SHA256}, Room: 1}
		if list {
			r.Files, r.Kept = files, kept
		} else {
			r.Version = contract.HoldingsVersion(nil, nil) + "x"
		}
		return x.report(r, "127.0.0.1")
	}
	for _, machine := range []string{"a", "b", "c"} {
		report(machine, true)
	}
	x.settle()         // c, the last in the order, is the surplus copy
	report("a", false) // a's files changed; its list is on the way
	if reply := report("c", true); len(reply.Drop) != 0 {
		t.Fatalf("c was told to drop %v while a's list was unknown", reply.Drop)
	}
	report("a", true)
	x.settle()
	if reply := report("c", true); !slices.Equal(reply.Drop, kept) {
		t.Fatalf("c was told to drop %v with two current copies elsewhere, want %v", reply.Drop, kept)
	}
}

// A kept file that went bad on disk stops counting as soon as a fetcher
// cannot verify it: the holder hashes it, removes it, and another machine
// takes the copy from the one that is whole.
func TestADamagedCopyStopsCounting(t *testing.T) {
	f := newFleet(t)
	a := f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	data := pattern(1 << 20)
	ref := f.publish("a", data)
	f.settle(nil)
	if err := f.q.store.removeStored(ref.SHA256); err != nil {
		t.Fatal(err)
	}
	f.settle(nil)
	f.want(ref.SHA256, "a", "b")
	f.join("c", lent, false)

	bad := keptPath(a.cache, ref.SHA256)
	if err := os.Chmod(bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, pattern(1<<20-1), 0o644); err != nil {
		t.Fatal(err)
	}
	f.q.t.(*transfer).suspect(context.Background(), ref, contract.FileSuspects{Machines: []string{"a", "b"}})
	if holders := f.q.store.Holders(ref.SHA256); len(holders) != 0 {
		t.Fatalf("suspects are still offered: %v", holders)
	}
	f.settle(nil)
	// b was whole and counts again; a's bytes went, and a second whole copy
	// was fetched from b.
	got := f.keepers(ref.SHA256)
	if len(got) != 2 || !slices.Contains(got, "b") {
		t.Fatalf("kept on %v, want b and one more", got)
	}
	for _, machine := range got {
		if kept, _ := os.ReadFile(keptPath(f.workers[machine].cache, ref.SHA256)); !bytes.Equal(kept, data) {
			t.Fatalf("%s keeps damaged bytes", machine)
		}
	}
	f.read(ref, data)
}

// A share lent through a machine is a storage machine of its own, but no
// second copy beside that machine's own disk: both go when it does. When
// the share is detached, its copies stop counting and nothing is written
// to the folder left behind.
func TestALentDiskIsReachedThroughItsMachine(t *testing.T) {
	f := newFleet(t)
	a := f.join("a", lent, false)
	disk := t.TempDir()
	if err := PrepareDisk(disk); err != nil {
		t.Fatal(err)
	}
	tr := a.stager.t.(*transfer)
	moved := &meter{}
	peers, err := ServePeers(disk, "secret-token", moved)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peers.Close() })
	share := &fleetWorker{cache: disk, stager: NewStager(disk, "", tr, NewSweeper(lent)), peers: peers}
	share.keeper = share.stager.Keep(lent)
	share.r = &reporter{base: f.q.srv.URL, token: "secret-token", hc: f.q.srv.Client(), dir: filepath.Join(disk, "files"), moved: moved,
		keeper: share.keeper, marker: filepath.Join(disk, diskMarker),
		report: contract.Holdings{Machine: "a+storage", Via: "a", Session: randomName(), Storage: true, Peer: peers.Endpoint()}}
	f.workers["a+storage"] = share
	f.settle(nil)

	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a+storage", "queue-host") // the marked disk is preferred, and a is released
	if err := f.q.store.removeStored(ref.SHA256); err != nil {
		t.Fatal(err)
	}
	f.settle(nil)
	if c := f.q.store.Holdings().Copies; c.Under != 1 {
		t.Fatalf("copies %+v: a and its disk are one copy", c)
	}
	f.join("b", lent, false)
	f.settle(nil)
	f.want(ref.SHA256, "a+storage", "b")

	if err := os.Remove(filepath.Join(disk, diskMarker)); err != nil { // the share went away
		t.Fatal(err)
	}
	if _, err := share.r.once(context.Background()); err == nil {
		t.Fatal("a detached disk still reported its files")
	}
}

// A queue disk short of room hands its files to the machines that keep
// them, never below two copies, and still answers for them: a client that
// knows only the queue reads the file through it.
func TestTheStoreHandsFilesOffWhenItsDiskIsShort(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.settle(nil)
	data := pattern(1 << 20)
	ref := f.publish("a", data)
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	hand := func() {
		t.Helper()
		x := f.q.store.index
		x.relieveOwn(1)
		f.settle(map[string]int{ref.SHA256: 2})
		for _, sha := range x.releaseOwn() {
			if err := f.q.store.release(sha); err != nil {
				t.Fatal(err)
			}
		}
	}
	hand()
	f.want(ref.SHA256, "a", "queue-host") // nowhere else to put it yet
	f.join("b", lent, false)
	hand()
	hand()
	f.want(ref.SHA256, "a", "b")

	through := func() {
		t.Helper()
		if ok, err := f.q.store.Stat(context.Background(), ref); !ok || err != nil {
			t.Fatalf("the queue no longer vouches for the file: %v %v", ok, err)
		}
		dest := filepath.Join(t.TempDir(), "got")
		if err := f.q.t.(*transfer).get(context.Background(), blobsPath+ref.SHA256, ref, dest, false); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
			t.Fatal("wrong bytes through the queue")
		}
	}
	through()
	// A cold tier that never had the file does not stand in the way.
	index := coldInventory{ref}
	f.q.store.WithColdTier(t.TempDir(), "", 100, &index, contract.NewFakeClock(time.Now()), nil)
	through()
}

// loop runs the queue's own turn as KeepCopies does between reports.
func (f *fleet) loop() {
	f.t.Helper()
	s := f.q.store
	s.index.settle()
	s.offerUnheld()
	s.saveSuspects()
}

// Files only the store's cold tier has reach two machines one at a time,
// each read from the store once and from a machine after that.
func TestColdFilesReachTwoMachinesOneAtATime(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	s, x := f.q.store, f.q.store.index
	index := coldInventory{}
	cold := s.WithColdTier(t.TempDir(), "", 100, &index, contract.NewFakeClock(time.Now()), nil)
	var refs []contract.FileRef
	for i := range 3 {
		data := append(pattern(1<<20), byte(i))
		ref := refOf(data)
		writeFile(t, blobPath(cold.path, ref.SHA256), data)
		refs = append(refs, ref)
	}
	index = coldInventory(refs)
	lost := refOf([]byte("referenced, and nowhere")) // passed over, not waited for
	x.referenced(append(slices.Clone(refs), lost))
	if c := s.Holdings().Copies; c.None != 4 {
		t.Fatalf("status %+v, want four files with no copy", c)
	}
	for range 40 {
		f.loop()
		x.settle()
		x.mu.RLock()
		fetching, sha, host := 0, "", ""
		for _, h := range x.machines {
			if h.fetching != "" {
				fetching, sha, host = fetching+1, h.fetching, h.host
			}
		}
		x.mu.RUnlock()
		if fetching > 1 {
			t.Fatalf("%d machines read from the store at once", fetching)
		}
		// Only that machine's read of that file is paced as a background copy.
		if fetching == 1 && (!x.feeds(sha, host) || x.feeds(sha, "192.0.2.1") || x.feeds(lost.SHA256, host)) {
			t.Fatal("the read the store paces is not the one machine's fetch of the one file")
		}
		f.settle(nil)
		if s.Holdings().Copies.Safe == 3 {
			break
		}
	}
	for _, ref := range refs {
		f.want(ref.SHA256, "a", "b")
	}
	if c := s.Holdings().Copies; c.Safe != 3 || c.None != 1 || !slices.Equal(c.NoneSample, []string{lost.SHA256}) {
		t.Fatalf("status %+v, want the three cold files safe and the lost one named", c)
	}
	if served := x.served.Load(); served > 3<<20+3 {
		t.Fatalf("the store sent %d bytes for 3 MiB of files: second copies came from it too", served)
	}
}

// A copy a download could not verify stays out of the count across a
// queue restart, until its machine has hashed it.
func TestASuspectCopyIsRememberedAcrossARestart(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.settle(nil)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	s := f.q.store
	s.index.suspect(ref.SHA256, []string{"a"})
	f.loop()

	// The queue restarts: a new index that knows only what was written.
	s.index = newIndex()
	s.index.now = f.clock
	s.index.host = "queue-host"
	s.loadSuspects()
	s.index.listed(s.list())
	a := f.workers["a"]
	a.r.report.Version = "" // as after any queue restart, the full list is sent again
	body := a.r.report
	body.Files, body.Kept, body.Seq = a.r.files, a.r.kept, body.Seq+1
	body.Version = contract.HoldingsVersion(body.Files, body.Kept)
	reply := s.index.report(body, "127.0.0.1")
	if len(reply.Check) != 1 || reply.Check[0].SHA256 != ref.SHA256 {
		t.Fatalf("the restarted queue asked a to check %v, want the suspect file", reply.Check)
	}
	if got := s.Holders(ref.SHA256); len(got) != 0 {
		t.Fatalf("the restarted queue offers the suspect copy on %v", got)
	}
	if c := s.Holdings().Copies; c.Safe != 0 {
		t.Fatalf("status %+v counts the suspect copy", c)
	}
	// Hashed and found whole, it counts again, and the record is cleared.
	f.settle(nil)
	f.loop()
	if c := s.Holdings().Copies; c.Safe != 1 {
		t.Fatalf("status %+v after a hashed its file", c)
	}
	if data, _ := os.ReadFile(s.suspectsPath()); string(data) != "{}" {
		t.Fatalf("suspects on disk are %s", data)
	}
}

// An upload tried again does not copy the unchanged file into the cache
// again.
func TestAnUnchangedFileIsAdoptedOnce(t *testing.T) {
	f := newFleet(t)
	a := f.join("a", lent, false)
	path := filepath.Join(t.TempDir(), "checkpoint")
	writeFile(t, path, pattern(1<<20))
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	a.stager.Adopt(context.Background(), file)
	cached := filepath.Join(a.cache, contract.FileKey(refOf(pattern(1<<20))))
	before, err := os.Stat(cached)
	if err != nil {
		t.Fatal(err)
	}
	tmp := filepath.Join(a.cache, "tmp") // where a second copy would be written
	quiet, err := os.Stat(tmp)
	if err != nil {
		t.Fatal(err)
	}
	a.stager.Adopt(context.Background(), file)
	if now, err := os.Stat(tmp); err != nil || !now.ModTime().Equal(quiet.ModTime()) {
		t.Fatal("the unchanged file was copied again")
	}
	if after, err := os.Stat(cached); err != nil || !os.SameFile(before, after) {
		t.Fatal("the cached file was replaced")
	}
}
