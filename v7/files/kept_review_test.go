package files

import (
	"context"
	"os"
	"path/filepath"
	"slices"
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
// not a fetcher has tripped over it yet.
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
	f.handOff()
	if ok, _ := exists(f.q.store.blobPath(ref.SHA256)); !ok {
		t.Fatal("the store unlinked its copy against a truncated one: one whole copy is left")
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

func listReport(x *index, machine, session string, files []contract.FileRef, kept []string, short int64) contract.HoldingsReply {
	if files == nil {
		files = []contract.FileRef{}
	}
	return x.report(contract.Holdings{Machine: machine, Session: session, Version: contract.HoldingsVersion(files, kept),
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
		listReport(x, machine, "s", files, kept, 0)
	}
	x.settle()
	listReport(x, "a", "s", files, kept, 1) // a needs the room
	x.settle()
	if reply := listReport(x, "a", "s", files, kept, 1); !slices.Equal(reply.Drop, kept) {
		t.Fatalf("a was told to drop %v", reply.Drop)
	}
	listReport(x, "a", "s", files, nil, 0) // a dropped it: b and c keep it
	x.settle()
	listReport(x, "a", "s", files, kept, 0) // the earlier list arrives again
	x.settle()
	if reply := listReport(x, "c", "s", files, kept, 0); len(reply.Drop) != 0 {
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
