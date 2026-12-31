package files

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// fleet is a queue's store and workers that keep files for it, each with a
// real cache, peer server and holdings reporter, stepped by hand.
type fleet struct {
	t       testing.TB
	q       *queueSide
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

func newFleet(t testing.TB) *fleet {
	f := &fleet{t: t, q: newQueueSide(t), now: time.Now(), workers: map[string]*fleetWorker{}}
	x := f.q.store.index
	x.now = func() time.Time { return f.now }
	x.host, x.since = "queue-host", f.now.Add(-time.Hour)
	x.listed(f.q.store.list())
	close(x.lent)
	f.q.store.stored = func(ref contract.FileRef) error {
		f.q.store.Named([]contract.OwnedFile{{FileRef: ref, For: contract.Spec{Project: "open"}.FileOwners()}})
		return nil
	}
	return f
}

// join models older reporters that offer their reservation even without
// the storage role. The queue decides whether to use that offer.
func (f *fleet) join(machine string, lent uint64, storage bool) *fleetWorker {
	f.t.Helper()
	cache := f.t.TempDir()
	t := NewTransfer(f.q.srv.URL, "secret-token", f.q.srv.Client()).(*transfer)
	w := &fleetWorker{cache: cache, stager: NewStager(cache, "", t, NewSweeper(lent))}
	if err := os.MkdirAll(filepath.Join(cache, "files"), 0o755); err != nil {
		f.t.Fatal(err)
	}
	w.keeper = w.stager.Keep(true)
	w.r = &reporter{base: f.q.srv.URL, token: "secret-token", hc: f.q.srv.Client(), dir: filepath.Join(cache, "files"), moved: &t.moved,
		keeper: w.keeper, report: contract.Holdings{Machine: machine, Session: randomName(), Storage: storage}}
	f.workers[machine] = w
	f.start(machine)
	return w
}

func (f *fleet) start(machine string) {
	f.t.Helper()
	w := f.workers[machine]
	p, err := ServePeers(w.cache, w.r.moved)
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
	f.now = f.now.Add(3 * contract.IdlePeriod)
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
	w.stager.Adopt(context.Background(), file, false)
	ref, err := w.stager.t.Put(context.Background(), file)
	if err != nil {
		f.t.Fatal(err)
	}
	return ref
}

const lent = 1 << 30

func TestAdoptArchiveRetainsBytesWithoutWritingACopy(t *testing.T) {
	for _, canLink := range []bool{true, false} {
		t.Run(strconv.FormatBool(canLink), func(t *testing.T) {
			if canLink && runtime.GOOS == "windows" {
				t.Skip("archive linking is disabled on Windows")
			}
			s := NewStager(t.TempDir(), "", nil, NewSweeper(lent))
			s.Keep(true)
			if !canLink {
				s.link = func(string, string) error { return errors.ErrUnsupported }
			}
			path := filepath.Join(t.TempDir(), "image.tar.gz")
			data := pattern(1 << 20)
			writeFile(t, path, data)
			f, err := os.OpenFile(path, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			before, err := f.Stat()
			if err != nil {
				t.Fatal(err)
			}
			s.AdoptArchive(t.Context(), f)
			cached := filepath.Join(s.root, contract.FileKey(refOf(data)))
			info, err := os.Stat(cached)
			if err != nil || os.SameFile(before, info) != canLink {
				t.Fatalf("cached archive identity mismatch: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(cached); err != nil || !bytes.Equal(got, data) {
				t.Fatalf("cached archive did not survive removal: %v", err)
			}
		})
	}
}

type stalledKeep struct {
	contract.Transfer
	started chan struct{}
	finish  chan struct{}
}

func (g stalledKeep) Get(ctx context.Context, ref contract.FileRef, dest string) error {
	close(g.started) // a duplicate download also fails the test
	// Even a successful transfer can return just as Drop cancels it.
	select {
	case <-g.finish:
	case <-ctx.Done():
	}
	return os.WriteFile(dest, []byte("a"), 0o600)
}

func TestKeeperCoalescesWorkAcrossReports(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	g := stalledKeep{started: make(chan struct{}), finish: make(chan struct{})}
	s := NewStager(t.TempDir(), "", g, NewSweeper(lent))
	k := s.Keep(true)
	defer func() {
		stop()
		eventually(t, "keep cancellation", func() bool {
			k.mu.Lock()
			defer k.mu.Unlock()
			return len(k.fetching) == 0
		})
	}()
	a, b := refOf([]byte("a")), refOf([]byte("b"))
	writeFile(t, filepath.Join(s.root, contract.FileKey(b)), []byte("b"))
	k.apply(ctx, contract.HoldingsReply{Keep: []contract.FileRef{a}})
	select {
	case <-g.started:
	case <-time.After(2 * time.Second):
		t.Fatal("missing download")
	}
	k.apply(ctx, contract.HoldingsReply{Keep: []contract.FileRef{a, b, b}})
	// A cancelled reader can leave without cancelling the shared fetch.
	reader, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	work := t.TempDir()
	go func() {
		_, err := s.Stage(reader, contract.Launch{Inputs: contract.FileManifest{"in": a}}, work)
		done <- err
	}()
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("stage: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("cancelled reader waiting on stalled download")
	}
	eventually(t, "independent local keep during blocked transfer", func() bool {
		got, err := hashFile(keptPath(s.root, b.SHA256))
		return err == nil && got == b
	})
	// Withdrawal must win both an in-flight transfer and a delayed
	// local link, without waiting for either to finish.
	lock := s.keyLock(contract.FileKey(b))
	if err := lock.Acquire(ctx, 1); err != nil {
		t.Fatal(err)
	}
	k.apply(ctx, contract.HoldingsReply{Keep: []contract.FileRef{b}})
	k.apply(ctx, contract.HoldingsReply{Drop: []string{a.SHA256, b.SHA256}})
	lock.Release(1)
	close(g.finish)
	eventually(t, "withdrawn keeps", func() bool {
		k.mu.Lock()
		defer k.mu.Unlock()
		return len(k.fetching) == 0
	})
	for _, ref := range []contract.FileRef{a, b} {
		if _, err := os.Stat(keptPath(s.root, ref.SHA256)); !os.IsNotExist(err) {
			t.Errorf("withdrawn copy reappeared: %s, %v", ref.SHA256, err)
		}
	}
	k.apply(ctx, contract.HoldingsReply{Keep: []contract.FileRef{b}})
	eventually(t, "replacement keep", func() bool {
		got, err := hashFile(keptPath(s.root, b.SHA256))
		return err == nil && got == b
	})
}

func TestKeepDuringStagingSharesOneTransfer(t *testing.T) {
	f := newFleet(t)
	f.join("producer", lent, false)
	w := f.join("reader", lent, false)
	ref := f.publish("producer", pattern(1<<20))
	served := f.q.store.index.served.Load()
	ctx := t.Context()
	// The holdings reporter must stay responsive while the job owns the miss.
	path, _, err := w.stager.file(ctx, ref, t.TempDir(), func(ctx context.Context, tmp string) error {
		reported := make(chan struct{})
		go func() {
			w.keeper.apply(ctx, contract.HoldingsReply{Keep: []contract.FileRef{ref}})
			close(reported)
		}()
		select {
		case <-reported:
		case <-time.After(2 * time.Second):
			t.Fatal("holdings reply blocked on an input transfer")
		}
		return w.stager.t.Get(ctx, ref, tmp)
	})
	if err != nil {
		t.Fatal(err)
	}
	eventually(t, "kept copy", func() bool {
		w.keeper.mu.Lock()
		defer w.keeper.mu.Unlock()
		return len(w.keeper.fetching) == 0
	})
	if sent := f.q.store.index.served.Load() - served; !carried(sent, ref.SizeBytes) {
		t.Fatalf("origin served %d bytes for a %d byte file", sent, ref.SizeBytes)
	}
	cached, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	kept, err := os.Stat(keptPath(w.cache, ref.SHA256))
	if err != nil || !os.SameFile(cached, kept) {
		t.Fatalf("kept copy does not share the staged file: %v", err)
	}
	// A later request to retain the cache must not certify a damaged
	// shard as an independent durable copy, even if its length matches.
	w.keeper.drop(ref.SHA256)
	if err := os.Chmod(path, 0o644); err != nil {
		t.Fatal(err)
	}
	writeFile(t, path, make([]byte, ref.SizeBytes))
	if err := w.keeper.fetch(ctx, ref); err != nil {
		t.Fatal(err)
	}
	if got, err := hashFile(keptPath(w.cache, ref.SHA256)); err != nil || got != ref {
		t.Fatalf("kept unverified bytes: %v, %v", got, err)
	}
}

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

// A file retention removes is dropped by every machine that kept it, from its
// cache too; a machine with nothing lent is never asked to keep one.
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
	for _, m := range []string{"a", "unlent"} { // one kept it, the other only used it
		if ok, _ := exists(filepath.Join(f.workers[m].cache, "files", ref.SHA256)); ok {
			t.Fatalf("a file that is gone for good still fills the cache of %s", m)
		}
	}
}

func TestKeeperUsesCurrentReservationOnlyWhenOffered(t *testing.T) {
	sweep := NewSweeper(lent).(*sweeper)
	for _, offer := range []bool{false, true} {
		k := NewStager(t.TempDir(), "", nil, sweep).Keep(offer)
		for _, cap := range []uint64{lent, 2 * lent, 0} {
			sweep.Lend(cap)
			var want int64
			if offer {
				want = int64(cap)
			}
			if got, _ := k.room(); got != want {
				t.Errorf("reservation %d, offer %t: room %d, want %d", cap, offer, got, want)
			}
		}
	}
}

func TestKeeperWithoutOfferStillObeysOlderQueuesRelease(t *testing.T) {
	s := NewStager(t.TempDir(), "", nil, NewSweeper(lent))
	k := s.Keep(false)
	keep := refOf([]byte("request left over from the preceding session"))
	drop := refOf([]byte("existing copy safe elsewhere"))
	writeFile(t, filepath.Join(s.root, contract.FileKey(keep)), []byte("request left over from the preceding session"))
	writeFile(t, keptPath(s.root, drop.SHA256), []byte("existing copy safe elsewhere"))
	k.apply(t.Context(), contract.HoldingsReply{Keep: []contract.FileRef{keep}, Drop: []string{drop.SHA256}})
	eventually(t, "refused keep", func() bool {
		failed, _ := k.takeFailed()
		return slices.Contains(failed, keep.SHA256)
	})
	for _, ref := range []contract.FileRef{keep, drop} {
		if _, err := os.Stat(keptPath(s.root, ref.SHA256)); !os.IsNotExist(err) {
			t.Errorf("unexpected kept file %s: %v", ref.SHA256, err)
		}
	}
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
	sweep := a.stager.sweep
	SetDisk(sweep, func(string) (uint64, uint64, error) { return 500 * lent, 1000 * lent, nil })
	ctx := WithWriteOwner(f.t.Context(), contract.AttemptRef{Job: "launch", Attempt: 1})
	if err := sweep.Trim(ctx, a.cache, false); err != nil {
		t.Fatal(err)
	}
	if err := CheckHeadroom(ctx, sweep, a.cache, lent); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("launch write with a kept file in the way: %v", err)
	}
	f.want(ref.SHA256, "a", "queue-host")
	f.settle(map[string]int{ref.SHA256: 2})
	f.want(ref.SHA256, "b", "queue-host")
	if err := CheckHeadroom(ctx, sweep, a.cache, lent); err != nil {
		t.Fatalf("launch write after moving the kept copy: %v", err)
	}
}

func TestMountedStoreReleasesLegacyKeeperOnlyWithBothQueueCopies(t *testing.T) {
	f := newFleet(t)
	w := f.join("legacy", lent, false)
	ref := f.publish("legacy", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "legacy", "queue-host")
	s := f.q.store
	index := &coldInventory{}
	if err := index.store(ref); err != nil {
		t.Fatal(err)
	}
	stored := s.stored
	s.stored = func(ref contract.FileRef) error { return errors.Join(stored(ref), index.store(ref)) }
	clock := contract.NewFakeClock(f.now)
	c := s.WithColdTier(t.TempDir(), "", 1, index, clock, nil)
	copyAll(t, c)

	report := func() {
		t.Helper()
		if _, err := w.r.once(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// A cold-only queue cannot retire the worker's copy.
	if err := s.removeStored(ref.SHA256); err != nil {
		t.Fatal(err)
	}
	report()
	f.want(ref.SHA256, "legacy")
	if err := s.Put(t.Context(), bytes.NewReader(pattern(1<<20)), ref); err != nil {
		t.Fatal(err)
	}

	// After a restart, the same on-disk share must be checked again.
	c = s.WithColdTier(c.path, "", 1, index, clock, nil)
	report()
	f.want(ref.SHA256, "legacy", "queue-host")
	copyAll(t, c)

	// The mount swaps after the background check. The report can
	// release the worker copy because the local copy is still present.
	if err := os.Rename(c.path, c.path+".original"); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(c.path, 0700); err != nil {
		t.Fatal(err)
	}
	report()
	f.want(ref.SHA256, "queue-host")
	f.read(ref, pattern(1<<20))
	clock.Advance(scanEvery)
	copyAll(t, c)
	path := filepath.Join(c.path, blobFile(ref).path())
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, pattern(1<<20)) {
		t.Fatalf("background comparison did not restore the NAS copy: %v", err)
	}

	// An old reporter still offers reservation space. Only a storage
	// worker can get a new copy alongside the mounted tier.
	fresh := f.publish("legacy", pattern(100))
	f.settle(nil)
	f.want(fresh.SHA256, "queue-host")
	f.join("storage", lent, true)
	f.settle(nil)
	f.want(fresh.SHA256, "queue-host", "storage")
}

func TestHoldingsReportDoesNotWaitForHungNAS(t *testing.T) {
	f := newFleet(t)
	w := f.join("legacy", lent, false)
	ref := f.publish("legacy", pattern(128))
	f.settle(nil)
	s := f.q.store
	index := &coldInventory{}
	if err := index.store(ref); err != nil {
		t.Fatal(err)
	}
	c := s.WithColdTier(t.TempDir(), "", 1, index, contract.NewFakeClock(f.now), nil)
	copyAll(t, c)
	started, unblock, stopped := make(chan struct{}, 2), make(chan struct{}), make(chan struct{})
	c.open = func() (*os.Root, error) {
		started <- struct{}{}
		<-unblock
		return nil, errShareGone
	}
	go func() {
		defer close(stopped)
		_, _ = c.pass(t.Context(), noPause)
	}()
	defer func() { close(unblock); <-stopped }()
	<-started
	done := make(chan error, 1)
	go func() {
		_, err := w.r.once(t.Context())
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("holdings report waited for the NAS")
	}
}

func TestUnavailableNASLetsApprovedWorkerReplaceBarredCopy(t *testing.T) {
	f := newFleet(t)
	f.join("legacy", lent, false)
	ref := f.publish("legacy", pattern(128))
	f.settle(nil)
	f.want(ref.SHA256, "legacy", "queue-host")

	s := f.q.store
	// A bare mountpoint cannot hold a NAS copy.
	path := t.TempDir()
	s.WithColdTier(path, filepath.Dir(path), 1, &coldInventory{}, contract.NewFakeClock(f.now), nil)
	f.join("approved", lent, true)
	s.UsePolicy(contract.Policy{StoredOn: map[string][]string{"open": {"approved"}}})
	f.settle(nil)
	f.want(ref.SHA256, "approved", "queue-host")
}

func TestBarredKeeperWaitsForTheOnlyShareCopyToBeReadBack(t *testing.T) {
	f := newFleet(t)
	w := f.join("legacy", lent, false)
	data := []byte("no longer allowed here")
	ref := f.publish("legacy", data)
	f.settle(nil)
	f.want(ref.SHA256, "legacy", "queue-host")
	s := f.q.store
	index := &coldInventory{}
	if err := index.store(ref); err != nil {
		t.Fatal(err)
	}
	clock := contract.NewFakeClock(f.now)
	c := s.WithColdTier(t.TempDir(), "", 1, index, clock, nil)
	copyAll(t, c)
	clock.Advance(coldMinAge)
	forceCold(s)
	runCold(t, c, 1)
	f.want(ref.SHA256, "legacy")

	c.heard(storedFile{}, true, errShareGone)
	s.UsePolicy(contract.Policy{StoredOn: map[string][]string{"open": {"elsewhere"}}})
	report := func() {
		t.Helper()
		s.index.settle()
		if _, err := w.r.once(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	report()
	f.want(ref.SHA256, "legacy")
	clock.Advance(errandGap + time.Second)
	report()
	f.want(ref.SHA256, "legacy")
	copyAll(t, c)
	report()
	f.want(ref.SHA256)
	f.read(ref, data)
}

// Time the worker report and release after the background process has
// verified the NAS copies. The fixture writes the three locations directly.
func BenchmarkRelease34000LegacyKeeps(b *testing.B) {
	for b.Loop() {
		b.StopTimer()
		f := newFleet(b)
		w := f.join("legacy", lent, false)
		s := f.q.store
		c := s.WithColdTier(b.TempDir(), "", 1, &coldInventory{}, contract.NewFakeClock(f.now), nil)
		for i := range 34_000 {
			data := strconv.AppendInt(nil, int64(i), 10)
			ref := refOf(data)
			file := blobFile(ref)
			shared := filepath.Join(c.path, file.path())
			writeFile(b, s.blobPath(ref.SHA256), data)
			writeFile(b, shared, data)
			cache := filepath.Join(w.cache, contract.FileKey(ref))
			writeFile(b, cache, data)
			if err := os.Link(cache, keptPath(w.cache, ref.SHA256)); err != nil {
				b.Fatal(err)
			}
			info, err := os.Stat(shared)
			if err != nil {
				b.Fatal(err)
			}
			s.index.landed(ref)
			c.copies.landed(file)
			c.copies.copied(file, coldCopy{info: info, checked: true})
		}
		b.StartTimer()
		if _, err := w.r.once(b.Context()); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		if entries := w.keeper.Entries(); len(entries) != 0 {
			b.Fatalf("%d kept names remain", len(entries))
		}
		b.StartTimer()
	}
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
	peers, err := ServePeers(disk, moved)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peers.Close() })
	share := &fleetWorker{cache: disk, stager: NewStager(disk, "", tr, NewSweeper(lent)), peers: peers}
	share.keeper = share.stager.Keep(true)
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
		if err := f.q.t.(*transfer).get(context.Background(), blobsPath+ref.SHA256, ref, dest, false, nil, false); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(dest); !bytes.Equal(got, data) {
			t.Fatal("wrong bytes through the queue")
		}
	}
	through()
	// Workers from before peers had keys of their own answer to the fleet
	// token, and are read through the queue and directly while they update.
	f.q.store.peerToken = "secret-token"
	for _, w := range f.workers {
		w.peers.key, w.r.report.Peer.Key = "secret-token", ""
	}
	f.settle(nil)
	through()
	before := f.q.store.index.served.Load()
	f.read(ref, data)
	if direct := f.q.t.(*transfer).moved.peer.Load(); direct == 0 || f.q.store.index.served.Load() != before {
		t.Fatalf("read %d bytes from the holders themselves", direct)
	}
	// A cold tier that never had the file does not stand in the way.
	index := coldInventory{refs: []contract.FileRef{ref}}
	f.q.store.WithColdTier(t.TempDir(), "", 100, &index, contract.NewFakeClock(time.Now()), nil)
	through()
}

// Once every machine that kept a file the store handed off is gone, a sender
// that still has the bytes stores them again.
func TestALostFileCanBeStoredAgain(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	f.join("b", lent, false)
	data := pattern(1 << 20)
	ref := f.publish("a", data)
	f.settle(nil)
	f.handOff()
	f.want(ref.SHA256, "a", "b")
	f.kill("a")
	f.kill("b")
	// A queue that has just started has heard from nobody and read no index.
	started := newIndex()
	started.host = "queue-host"
	if _, known := started.elsewhere(ref.SHA256, -1); !known {
		t.Fatal("a queue that just started says the file never existed")
	}
	started.now = func() time.Time { return time.Now().Add(time.Minute) }
	if _, known := started.elsewhere(ref.SHA256, -1); known {
		t.Fatal("no machine keeps files, and an unknown one is still expected")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "again")
	writeFile(t, path, data)
	if _, err := putPath(ctx, f.q.t, path); err != nil {
		t.Fatal(err)
	}
	f.want(ref.SHA256, "queue-host")
}

// A machine about to leave stops counting at once: what it keeps is copied
// to another, nothing new is put on it, and nobody drops a copy against it.
// Changing its mind counts it again.
func TestALeavingMachineHandsOverItsCopies(t *testing.T) {
	f := newFleet(t)
	f.join("a", lent, false)
	ref := f.publish("a", pattern(1<<20))
	f.settle(nil)
	f.want(ref.SHA256, "a", "queue-host")
	x := f.q.store.index
	if out := f.q.store.Leaving("a"); !out.Known || out.Only != 0 {
		t.Fatalf("the store has it: %+v", out)
	}
	if err := f.q.store.removeStored(ref.SHA256); err != nil { // now only a has it
		t.Fatal(err)
	}
	if out := f.q.store.Leaving("a"); !out.Known || out.Only != 1 {
		t.Fatalf("only a keeps it: %+v", out)
	}
	if out := f.q.store.Leaving("stranger"); out.Known {
		t.Fatalf("a machine that never reported: %+v", out)
	}
	f.join("b", lent, false)
	f.settle(nil)
	if out := f.q.store.Leaving("a"); !out.Known || out.Only != 0 {
		t.Fatalf("b should keep it now: %+v", out)
	}
	f.kill("b")
	f.kill("a")
	if out := f.q.store.Leaving("a"); !out.Known || out.Present || out.Only != 1 {
		t.Fatalf("a has gone with the only copy: %+v", out)
	}
	f.start("a")
	f.start("b")
	f.settle(nil)
	if x.mayDrop(ref.SHA256, "b") {
		t.Fatal("b could drop the last copy against a leaving machine")
	}
	f.want(ref.SHA256, "a", "b")
}
