package files

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// lend adds a lent disk at root, reached through machine via.
func (f *fleet) lend(via, root string) *fleetWorker {
	f.t.Helper()
	tr := f.workers[via].stager.t.(*transfer)
	moved := &meter{}
	peers, err := ServePeers(root, "secret-token", moved)
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { peers.Close() })
	w := &fleetWorker{cache: root, stager: NewStager(root, "", tr, NewSweeper(lent)), peers: peers}
	w.keeper = w.stager.Keep(lent)
	w.r = &reporter{base: f.q.srv.URL, token: "secret-token", hc: f.q.srv.Client(), dir: filepath.Join(root, "files"), moved: moved,
		keeper: w.keeper, marker: filepath.Join(root, diskMarker),
		report: contract.Holdings{Machine: via + "+storage", Via: via, Session: randomName(), Storage: true, Peer: peers.Endpoint()}}
	f.workers[via+"+storage"] = w
	return w
}

func (f *fleet) handOff() {
	f.t.Helper()
	x := f.q.store.index
	x.relieveOwn(1)
	f.settle(nil)
	for _, sha := range x.releaseOwn() {
		if err := f.q.store.release(sha); err != nil {
			f.t.Fatal(err)
		}
	}
}

// One share mounted by two machines is one copy: the same bytes on the
// same disk. The store must not hand its file off against it.
func TestOneShareLentByTwoMachinesIsOneCopy(t *testing.T) {
	f := newFleet(t)
	f.join("a", 0, false)
	f.join("b", 0, false)
	share := t.TempDir()
	if err := PrepareDisk(share); err != nil {
		t.Fatal(err)
	}
	f.lend("a", share)
	f.lend("b", share)
	f.settle(nil)
	ref := f.publish("a", pattern(1<<20))
	x := f.q.store.index
	for range 12 {
		for _, machine := range []string{"a", "a+storage", "b", "b+storage"} {
			w := f.workers[machine]
			w.keeper.changed.Store(true)
			if _, err := w.r.once(context.Background()); err != nil {
				t.Fatal(err)
			}
			for busy := true; busy; time.Sleep(time.Millisecond) {
				w.keeper.mu.Lock()
				busy = len(w.keeper.fetching) > 0
				w.keeper.mu.Unlock()
			}
			x.relieveOwn(1)
			x.settle()
			for _, sha := range x.releaseOwn() {
				if err := f.q.store.release(sha); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if ok, _ := exists(f.q.store.blobPath(ref.SHA256)); !ok {
		onShare, _ := exists(keptPath(share, ref.SHA256))
		t.Fatalf("the store unlinked its copy against one share counted twice (on the share: %v; status %+v)", onShare, f.q.store.Holdings().Copies)
	}
}

// A kept file whose size is not the file's is no copy of it, whether or
// not a fetcher has tripped over it yet: the store keeps its own until the
// short one has been hashed, removed and fetched whole again.
func TestAKeptFileOfTheWrongSizeIsNoCopy(t *testing.T) {
	f := newFleet(t)
	a := f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.q.store.index.relieveOwn(1) // the store wants out: b takes a copy
	f.settle(nil)
	if got := f.keepers(ref.SHA256); len(got) != 3 {
		t.Fatalf("kept on %v, want the store and both machines", got)
	}
	bad := keptPath(a.cache, ref.SHA256)
	if err := os.Chmod(bad, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bad, pattern(1<<10), 0o644); err != nil {
		t.Fatal(err)
	}
	a.keeper.changed.Store(true)
	if _, err := a.r.once(context.Background()); err != nil {
		t.Fatal(err)
	}
	x := f.q.store.index
	x.relieveOwn(1)
	x.settle()
	if going := x.releaseOwn(); len(going) != 0 {
		t.Fatalf("the store may release %v against a truncated copy: one whole copy would be left", going)
	}
	f.handOff()
	whole := 0
	for _, path := range []string{f.q.store.blobPath(ref.SHA256), bad, keptPath(f.workers["b"].cache, ref.SHA256)} {
		if info, err := os.Stat(path); err == nil && info.Size() == ref.SizeBytes {
			whole++
		}
	}
	if whole < 2 {
		t.Fatalf("%d whole copies are left after the hand-off", whole)
	}
}

// A file that could not be read is not a file that failed its digest:
// only a completed hash that differs proves the bytes are bad.
func TestACheckThatCannotReadKeepsTheFile(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads everything")
	}
	f := newFleet(t)
	a := f.join("a", lent, false)
	f.settle(nil)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	kept := keptPath(a.cache, ref.SHA256)
	if err := os.Chmod(kept, 0); err != nil { // stands in for a share that errors on read
		t.Fatal(err)
	}
	a.keeper.check(ref)
	if ok, _ := exists(kept); !ok {
		t.Fatal("a whole kept file was unlinked because reading it failed once")
	}
}

func listReport(x *index, machine, session string, seq uint64, files []contract.FileRef, kept []string, short int64) contract.HoldingsReply {
	if files == nil {
		files = []contract.FileRef{}
	}
	return x.report(contract.Holdings{Machine: machine, Session: session, Seq: seq, Version: contract.HoldingsVersion(files, kept),
		Files: files, Kept: kept, Peer: &contract.PeerEndpoint{Port: 1, Pin: refOf(nil).SHA256}, Room: 1, Short: short}, "127.0.0.1")
}

// A machine's earlier list, delivered again after it dropped the file,
// does not bring the copy back.
func TestALateListDoesNotBringBackADroppedCopy(t *testing.T) {
	x := newIndex()
	x.host = "queue-host"
	x.listed(nil, nil)
	ref := refOf([]byte("kept"))
	files, kept := []contract.FileRef{ref}, []string{ref.SHA256}
	for _, machine := range []string{"a", "b", "c"} {
		listReport(x, machine, "s", 1, files, kept, 0)
	}
	x.settle()
	listReport(x, "a", "s", 2, files, kept, 1) // a needs the room
	x.settle()
	if reply := listReport(x, "a", "s", 3, files, kept, 1); !slices.Equal(reply.Drop, kept) {
		t.Fatalf("a was told to drop %v", reply.Drop)
	}
	listReport(x, "a", "s", 4, files, nil, 0) // a dropped it: b and c keep it
	x.settle()
	listReport(x, "a", "s", 3, files, kept, 0) // the earlier list arrives again
	x.settle()
	if reply := listReport(x, "c", "s", 2, files, kept, 0); len(reply.Drop) != 0 {
		t.Fatal("c was told to drop against a copy a no longer has: b is the only one left")
	}
}

// The store's hand-off is decided again when it happens: a holder that
// left between the decision and the unlink no longer stands for a copy.
func TestTheStoreChecksAgainBeforeItUnlinks(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	x := f.q.store.index
	x.relieveOwn(1)
	f.settle(nil)
	x.relieveOwn(1)
	f.settle(nil)
	going := x.releaseOwn()
	if len(going) != 1 {
		t.Fatalf("the store may release %v, want the file", going)
	}
	f.kill("b") // while the store works through its list
	if err := f.q.store.release(ref.SHA256); err != nil {
		t.Fatal(err)
	}
	if got := f.keepers(ref.SHA256); len(got) < 2 {
		t.Fatalf("kept on %v: the store unlinked after a holder left", got)
	}
}

// A file the queue's index references is counted whether or not anything
// reports its bytes: with no copy that counts it is named in the status,
// and a read of it is told to come back, not that the file never existed.
func TestAReferencedFileWithNoCopyIsCountedAndNamed(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	kept := f.publish("a", pattern(1<<20))
	gone := refOf(pattern(1 << 10)) // referenced, its bytes on no machine: a cold file, or one whose holders are away
	x := f.q.store.index
	x.referenced([]contract.FileRef{kept, gone})
	f.settle(nil)
	c := f.q.store.Holdings().Copies
	if c.Safe != 1 || c.Under != 0 || c.None != 1 || c.NoneBytes != gone.SizeBytes || !slices.Equal(c.NoneSample, []string{gone.SHA256}) {
		t.Fatalf("status %+v, want one safe file and the other named as having no copy", c)
	}
	if _, err := f.q.store.Stat(context.Background(), gone); err == nil {
		t.Fatal("a referenced file with no copy was reported as not stored, so a sender would upload over it unasked")
	}
	req, _ := http.NewRequest(http.MethodGet, f.q.srv.URL+blobsPath+gone.SHA256, nil)
	req.Header.Set("Authorization", "Bearer secret-token")
	res, err := f.q.srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("a read of a referenced file with no copy answered %d, want unavailable", res.StatusCode)
	}

	// The store hands the kept file off; with both holders away it is
	// still counted, as a file with no copy.
	f.handOff()
	f.handOff()
	f.want(kept.SHA256, "a", "b")
	f.kill("a")
	f.now = f.now.Add(3 * contract.IdlePeriod)
	if c := f.q.store.Holdings().Copies; c.Safe != 0 || c.None != 2 {
		t.Fatalf("status %+v with every holder away, want both files counted with no copy", c)
	}
}

// ---- Slice 3 review ---------------------------------------------------------

// coldFleet is a fleet whose store reads cold files from a second folder.
func coldFleet(t *testing.T, machines ...string) (*fleet, *ColdTier, *coldInventory) {
	f := newFleet(t)
	for _, m := range machines {
		f.join(m, lent, false)
	}
	f.settle(nil)
	index := &coldInventory{}
	cold := f.q.store.WithColdTier(t.TempDir(), "", 100, index, contract.NewFakeClock(time.Now()), nil)
	return f, cold, index
}

// One cold file whose bytes no machine can verify must not stop the cold
// files behind it from getting their kept copies. The index is read again
// between rounds, as the minute tick does while paced copies run.
func TestOneBadColdFileDoesNotHoldUpTheRest(t *testing.T) {
	f, cold, index := coldFleet(t, "a", "b")
	s, x := f.q.store, f.q.store.index
	bad := refOf(pattern(1 << 20))
	rotten := pattern(1 << 20)
	rotten[100] ^= 0xff // same size, wrong bytes: only a hash finds it
	writeFile(t, blobPath(cold.path, bad.SHA256), rotten)
	refs := []contract.FileRef{bad}
	var good []contract.FileRef
	for i := 0; len(good) < 3; i++ {
		data := append(pattern(1<<20), byte(i))
		// Good files that sort after the bad one, so it is always first in line.
		if ref := refOf(data); ref.SHA256 > bad.SHA256 {
			writeFile(t, blobPath(cold.path, ref.SHA256), data)
			good = append(good, ref)
		}
	}
	refs = append(refs, good...)
	*index = coldInventory(refs)
	for range 60 {
		x.referenced(refs)
		f.loop()
		x.settle()
		// Reports without the harness's wait for quiet: the bad file never is.
		for _, m := range []string{"a", "b"} {
			w := f.workers[m]
			if _, err := w.r.once(context.Background()); err != nil {
				t.Fatal(err)
			}
			for busy := true; busy; time.Sleep(time.Millisecond) {
				w.keeper.mu.Lock()
				busy = len(w.keeper.fetching)+len(w.keeper.checking) > 0
				w.keeper.mu.Unlock()
			}
			x.settle()
		}
		if s.Holdings().Copies.Safe == 3 {
			return
		}
	}
	t.Fatalf("status %+v after 60 rounds: the good cold files wait behind the bad one", s.Holdings().Copies)
}

// An empty cold file gets kept copies like any other.
func TestAnEmptyColdFileIsKept(t *testing.T) {
	f, cold, index := coldFleet(t, "a", "b")
	s, x := f.q.store, f.q.store.index
	empty := refOf(nil)
	writeFile(t, blobPath(cold.path, empty.SHA256), nil)
	*index = coldInventory{empty}
	x.referenced([]contract.FileRef{empty})
	for range 10 {
		f.loop()
		f.settle(nil)
	}
	if c := s.Holdings().Copies; c.Safe != 1 {
		t.Fatalf("status %+v: the empty cold file has no kept copies", c)
	}
}

// hungInventory is a cold tier that stops answering once hung is set.
type hungInventory struct {
	coldInventory
	hung atomic.Bool
	hang chan struct{}
}

func (i *hungInventory) IndexedFile(sha string) (contract.FileRef, bool, error) {
	if i.hung.Load() {
		<-i.hang
	}
	return i.coldInventory.IndexedFile(sha)
}

// A cold tier that hangs while the queue looks for a cold file must not
// stop the files that are somewhere from being placed: here a file whose
// second holder leaves is in the store's own folder the whole time.
func TestAHungColdLookupDoesNotStopPlacement(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	s, x := f.q.store, f.q.store.index
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	coldRef := refOf(pattern(1 << 10))
	index := &hungInventory{coldInventory: coldInventory{coldRef}, hang: make(chan struct{})}
	s.WithColdTier(t.TempDir(), "", 100, index, contract.NewFakeClock(time.Now()), nil)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { close(index.hang); cancel() })
	s.KeepCopies(ctx, "queue-host", func() ([]contract.FileRef, error) {
		return []contract.FileRef{coldRef, ref}, nil
	})
	time.Sleep(200 * time.Millisecond) // the index is read and the loop is running
	index.hung.Store(true)
	x.nudge()
	time.Sleep(200 * time.Millisecond) // the loop is now inside the cold lookup
	f.kill("a")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := f.workers["b"].r.once(context.Background()); err != nil {
			t.Fatal(err)
		}
		x.nudge()
		if slices.Contains(f.keepers(ref.SHA256), "b") {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("the file is kept on %v after its holder left: nothing is placed while the cold lookup hangs", f.keepers(ref.SHA256))
}

// A machine that reports before the restarted queue has read its record
// of suspects is doubted all the same.
func TestSuspectsApplyToAMachineThatReportedFirst(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.settle(nil)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	s := f.q.store
	s.index.suspect(ref.SHA256, []string{"a"})
	f.loop()

	// The queue restarts. Its server answers reports before Run starts
	// the two-copy rule, which is where the record is read.
	s.index = newIndex()
	s.index.now = func() time.Time { return f.now }
	a := f.workers["a"]
	body := a.r.report
	body.Files, body.Kept, body.Seq = a.r.files, a.r.kept, body.Seq+1
	body.Version = contract.HoldingsVersion(body.Files, body.Kept)
	s.index.report(body, "127.0.0.1")
	s.index.host = "queue-host"
	s.loadSuspects()
	s.index.listed(s.list())
	body.Files, body.Kept, body.Seq = nil, nil, body.Seq+1 // unchanged: the version alone
	reply := s.index.report(body, "127.0.0.1")
	if len(reply.Check) != 1 {
		t.Fatalf("the restarted queue asked a to check %v, want the suspect file", reply.Check)
	}
	if got := s.Holders(ref.SHA256); len(got) != 0 {
		t.Fatalf("the restarted queue offers the suspect copy on %v", got)
	}
}

// Only a fetch made ahead of need tells the queue so. A job's own read of
// the file a machine is being fed is not held to the background pace.
func TestOnlyBackgroundFetchesAreMarked(t *testing.T) {
	var marked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		marked = append(marked, r.Header.Get(backgroundHeader))
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	tr := NewTransfer(srv.URL, "secret-token", srv.Client())
	ref, dest := refOf(pattern(1<<10)), filepath.Join(t.TempDir(), "got")
	_ = tr.Get(context.Background(), ref, dest)
	asJob := len(marked)
	_ = tr.Get(WithBackground(context.Background()), ref, dest)
	if asJob == 0 || len(marked) == asJob || slices.Contains(marked[:asJob], "1") || slices.Contains(marked[asJob:], "") {
		t.Fatalf("requests were marked %q, the first %d for a job", marked, asJob)
	}
}
