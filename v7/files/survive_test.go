package files

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func owned(project string, refs ...contract.FileRef) []contract.OwnedFile {
	var out []contract.OwnedFile
	for _, ref := range refs {
		out = append(out, contract.OwnedFile{FileRef: ref, For: contract.Spec{Project: project}.FileOwners()})
	}
	return out
}

// waits counts the files a decision would wait for.
func waits(s *Store, refs ...contract.FileRef) int {
	files := make([]storedFile, len(refs))
	for i, ref := range refs {
		files[i] = blobFile(ref)
	}
	some, _ := s.awaited(files)
	return len(some)
}

func TestADecisionWaitsForItsFilesOnTheShare(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	other := store(t, s, "read back for hours")
	copyAll(t, c)
	c.copies.proven.drop(blobFile(other))
	c.copies.nextScan = time.Time{}
	reading, stuck := make(chan struct{}), make(chan struct{})
	defer close(stuck)
	c.verify = func(*os.Root, string, contract.FileRef, context.Context, *turn) error {
		close(reading)
		<-stuck
		return errors.New("ended")
	}
	c.copies.change(other.SHA256, func(f *fileCopies) { f.cold = nil })
	go c.Run(t.Context(), noPause)
	<-reading // the driver is busy and stays so

	ref := store(t, s, "a result")
	if err := s.Protect(t.Context(), owned("open", ref)); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(blobPath(c.path, ref.SHA256)); err != nil || string(got) != "a result" {
		t.Fatalf("the share has %q, %v", got, err)
	}

	// A share that hangs holds nothing up for long.
	flushing, hung := make(chan struct{}), make(chan struct{})
	defer close(hung)
	c.flush = func(*os.Root, string) error { close(flushing); <-hung; return errors.New("ended") }
	late, done := store(t, s, "a late result"), make(chan error, 1)
	go func() { done <- s.Protect(t.Context(), owned("open", late)) }()
	<-flushing
	select {
	case err := <-done:
		t.Fatalf("did not wait for the copy: %v", err)
	case <-time.After(3 * protectPoll):
	}
	clock.Advance(refusesFor)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// A share that refuses one try isn't given up on, and one that is away holds
// decisions up only until that is clear.
func TestAShareThatIsAwayHoldsNothingUp(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	open := c.open
	var away atomic.Bool
	away.Store(true)
	refused := make(chan struct{}, 100)
	c.open = func() (*os.Root, error) {
		if away.Load() {
			refused <- struct{}{}
			return nil, unavailable()
		}
		return open()
	}
	go c.runErrands(t.Context(), noPause)
	first := store(t, s, "a result")
	if waits(s, first) != 1 {
		t.Fatal("did not wait at all")
	}
	<-refused
	waitFor(t, func() bool { return !s.errands.has(blobFile(first)) })
	clock.Advance(refusesFor)
	if waits(s, first) != 1 {
		t.Fatal("gave up after one refusal")
	}
	<-refused
	next := store(t, s, "the next one")
	waitFor(t, func() bool { return waits(s, first) == 0 })
	if waits(s, next) != 0 {
		t.Fatal("still waits for a share that is away")
	}
	away.Store(false)
	waitFor(t, func() bool {
		clock.Advance(50 * time.Millisecond)
		waits(s, next)
		return c.copies.get(next.SHA256).coldGood()
	})
	if err := s.Protect(t.Context(), owned("open", store(t, s, "after it came back"))); err != nil {
		t.Fatal(err)
	}
	if n := len(c.copies.files); n != 3 || !c.copies.get(refOf([]byte("after it came back")).SHA256).coldGood() {
		t.Fatal("didn't wait for a share that came back")
	}
}

func waitFor(t *testing.T, done func() bool) {
	t.Helper()
	for range 2000 {
		if done() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("it never happened")
}

// A copy that can't be read back at first is read or made again before the
// decision goes ahead.
func TestOneFailedReadBackDoesNotEndTheWait(t *testing.T) {
	for name, found := range map[string]string{"wrong bytes": "the wrong bytes", "one bad read": "the right bytes"} {
		t.Run(name, func(t *testing.T) {
			s, c, _, clock := secondCopies(t)
			s.RequireSecondCopies()
			ref := store(t, s, "the right bytes")
			writeFile(t, blobPath(c.path, ref.SHA256), []byte(found))
			if err := scanNow(t, c); err != nil {
				t.Fatal(err)
			}
			if name == "one bad read" {
				verify, reads := c.verify, 0
				c.verify = func(r *os.Root, p string, f contract.FileRef, ctx context.Context, at *turn) error {
					if reads++; reads == 1 {
						return errors.New("input/output error")
					}
					return verify(r, p, f, ctx, at)
				}
			}
			go c.runErrands(t.Context(), noPause)
			waitFor(t, func() bool { clock.Advance(100 * time.Millisecond); return waits(s, ref) == 0 })
			got, _ := os.ReadFile(blobPath(c.path, ref.SHA256))
			if f := c.copies.get(ref.SHA256); string(got) != "the right bytes" || !f.coldGood() || f.tries != 0 {
				t.Fatalf("confirmed with %q on the share, %+v", got, f)
			}
		})
	}
}

// hang has the share stop halfway through ref's copy.
func hang(t *testing.T, s *Store, c *ColdTier, ref contract.FileRef) {
	t.Helper()
	stuck, at := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(stuck) })
	flush := c.flush
	c.flush = func(r *os.Root, path string) error {
		if strings.HasSuffix(path, ref.SHA256) {
			close(at)
			<-stuck
			return errors.New("ended")
		}
		return flush(r, path)
	}
	for range errandRunners {
		go c.runErrands(t.Context(), noPause)
	}
	if waits(s, ref) != 1 {
		t.Fatal("did not wait")
	}
	<-at
}

// What happens to one file neither ends nor prolongs the wait for another.
func TestAHungFileIsOnlyItsOwnProblem(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	hung := store(t, s, "hung")
	hang(t, s, c, hung)
	clock.Advance(refusesFor - time.Second)
	if waits(s, hung) != 1 {
		t.Fatal("gave up on it too soon")
	}
	next := store(t, s, "next")
	clock.Advance(time.Second)
	if err := s.Protect(t.Context(), owned("open", next)); err != nil {
		t.Fatal(err)
	}
	if !c.copies.get(next.SHA256).coldGood() {
		t.Fatal("the next decision was confirmed without its copy")
	}
	if waits(s, hung) != 0 {
		t.Fatal("still waits for a file that moves no byte while others do")
	}
}

// The owner's rule decides which machines keep a project's files, before a
// copy is made and after one was.
func TestFilesAreKeptOnlyWhereTheirOwnerLetsThem(t *testing.T) {
	f := newFleet(t)
	s := f.q.store
	s.RequireSecondCopies()
	rule := func(on ...string) {
		s.UsePolicy(contract.Policy{StoredOn: map[string][]string{"strict": on}})
	}
	rule("approved")
	f.join("approved", lent, false)
	f.join("other", lent, true) // the better place, if it were allowed
	f.settle(nil)
	s.stored = nil // named below, not on arrival
	strict, both, private, unnamed := f.publish("other", pattern(100)), f.publish("other", pattern(200)), f.publish("other", pattern(300)), f.publish("other", pattern(400))
	s.Named(owned("strict", strict, both))
	s.Named(owned("open", both))
	s.Named([]contract.OwnedFile{{FileRef: private, For: contract.Spec{Project: "open", WorkerData: contract.WorkerDataEphemeral}.FileOwners()}})
	f.settle(nil)
	f.want(strict.SHA256, "approved", "queue-host")
	f.want(both.SHA256, "approved", "queue-host")
	f.want(private.SHA256, "queue-host")
	f.want(unnamed.SHA256, "queue-host")
	if err := s.Protect(t.Context(), owned("strict", strict)); err != nil {
		t.Fatal(err)
	}

	rule()
	f.settle(nil)
	f.want(strict.SHA256, "queue-host")
	f.want(both.SHA256, "queue-host")
	if err := s.Protect(t.Context(), owned("strict", strict)); err != nil {
		t.Fatalf("waited for a copy nobody may keep: %v", err)
	}
	if h := s.CopiesHealth(); h.State != "waiting" || h.Counts == nil || h.Counts.OneCopy != 4 || h.Reason == "" {
		t.Errorf("health %+v", h)
	}
}

func TestADecisionWaitsForAMachineToKeepItsFiles(t *testing.T) {
	f := newFleet(t)
	f.q.store.RequireSecondCopies()
	f.join("producer", lent, false)
	f.settle(nil)
	ref := f.publish("producer", pattern(1<<20))
	done := make(chan error, 1)
	go func() { done <- f.q.store.Protect(t.Context(), owned("open", ref)) }()
	select {
	case err := <-done:
		t.Fatalf("did not wait for the copy: %v", err)
	case <-time.After(3 * protectPoll):
	}
	f.settle(nil)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	f.want(ref.SHA256, "producer", "queue-host")
}

type deposed struct {
	contract.Queue
	refs     []contract.FileRef
	finished bool
}

func (q *deposed) CondemnFiles(context.Context, time.Time) ([]contract.FileRef, error) {
	return slices.Clone(q.refs), nil
}
func (q *deposed) FinishFileSweep(context.Context, []contract.FileRef) error {
	q.finished = true
	return nil
}
func (q *deposed) Confirm() error { return errors.New("another machine runs the queue") }

func TestRetentionRemovesNothingItsQueueCannotConfirm(t *testing.T) {
	s, _, _, clock := secondCopies(t)
	ref := store(t, s, "still wanted there")
	q := &deposed{refs: []contract.FileRef{ref}}
	if err := Sweep(t.Context(), q, s, time.Hour, clock); err == nil || q.finished {
		t.Fatalf("swept: %v, finished %v", err, q.finished)
	}
	assertHot(t, s, ref, true)
}

// A comparison of both disks rebuilds what the queue knows of each file while
// a decision's copy may be halfway.
func TestAScanLeavesADecisionsCopyAlone(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	s.RequireSecondCopies()
	s.disk = roomy
	c.disk = func(*os.Root) (uint64, uint64, error) { return roomy("") }
	data := string(pattern(1 << 20))
	ref := store(t, s, data)
	half, again, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var checks atomic.Int64
	paused := func() bool { // looked at before a copy and before each of its reads
		switch checks.Add(1) {
		case 3:
			close(half)
			<-finish
		case 6: // a second copy of the file, unless the first went on
			select {
			case <-finish:
			default:
				close(again)
				<-t.Context().Done()
			}
		}
		return false
	}
	for range errandRunners {
		go c.runErrands(t.Context(), paused)
	}
	done := make(chan error, 1)
	go func() { done <- s.Protect(t.Context(), owned("open", ref)) }()
	select {
	case <-half:
	case err := <-done:
		t.Fatalf("decided before a copy began: %v", err)
	}
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	select {
	case <-again:
	case <-time.After(4 * protectPoll):
	}
	close(finish)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(blobPath(c.path, ref.SHA256)); err != nil || string(got) != data {
		t.Fatalf("the share has %d of %d bytes, %v", len(got), len(data), err)
	}
}

// Only the bytes that were hashed count, whoever else writes to the folder.
func TestACopyChangedAsItWasPublishedDoesNotCount(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	ref := store(t, s, "the right bytes")
	open := c.flush
	c.flush = func(root *os.Root, path string) error {
		writeFile(t, filepath.Join(c.path, path+".other"), []byte("the wrong bytes"))
		if err := root.Rename(path+".other", path); err != nil {
			return err
		}
		return open(root, path)
	}
	copyAll(t, c)
	if f := c.copies.get(ref.SHA256); f.coldGood() {
		t.Fatal("counted a copy that isn't the one it checked")
	}
}

// An SMB share gives a file its own time as it is published.
func TestAShareMaySetItsOwnTime(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	ref := store(t, s, "a result")
	flush := c.flush
	c.flush = func(root *os.Root, path string) error {
		return errors.Join(os.Chtimes(filepath.Join(c.path, path), time.Time{}, time.Unix(1, 0)), flush(root, path))
	}
	copyAll(t, c)
	if f := c.copies.get(ref.SHA256); !f.coldGood() || f.tries != 0 || c.copies.refusals != 0 {
		t.Fatalf("made its copy again: %+v", f)
	}
}

func TestReadingACopyBackIsProgress(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	ref := store(t, s, "found on the share")
	copyAll(t, c)
	c.copies.proven.drop(blobFile(ref))
	if err := os.Chtimes(blobPath(c.path, ref.SHA256), clock.Now(), clock.Now()); err != nil {
		t.Fatal(err)
	}
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	c.verify = func(_ *os.Root, _ string, _ contract.FileRef, _ context.Context, turn *turn) error {
		for range 5 {
			clock.Advance(refusesFor - time.Second)
			if _, err := turn.writer(io.Discard).Write([]byte("x")); err != nil {
				return err
			}
			if waits(s, ref) != 1 {
				t.Error("gave up while it is read")
			}
		}
		return nil
	}
	go c.runErrands(t.Context(), noPause)
	if err := s.Protect(t.Context(), owned("open", ref)); err != nil {
		t.Fatal(err)
	}
	if !c.copies.get(ref.SHA256).coldGood() {
		t.Fatal("went ahead before the copy was read back")
	}
}

// Each file's time begins with its own copy, however long the line is.
func TestAMovingShareGetsEveryFile(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	var refs []contract.FileRef
	for i := range 60 {
		refs = append(refs, store(t, s, fmt.Sprintf("file %02d", i)))
	}
	flush := c.flush
	c.flush = func(r *os.Root, p string) error {
		waits(s, refs...) // the decision looks at least once per step
		clock.Advance(refusesFor - time.Second)
		return flush(r, p)
	}
	go c.runErrands(t.Context(), noPause)
	for {
		err := s.Protect(t.Context(), owned("open", refs...))
		if err == nil {
			break
		}
		if t.Context().Err() != nil {
			t.Fatal(err)
		}
	}
	for i, ref := range refs {
		if got, _ := os.ReadFile(blobPath(c.path, ref.SHA256)); string(got) != fmt.Sprintf("file %02d", i) || !c.copies.get(ref.SHA256).coldGood() {
			t.Errorf("file %d has one copy", i)
		}
	}
}

// A few quick errors in a row are one bad moment.
func TestQuickErrorsAreNoProof(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	ref := store(t, s, "a result")
	began := clock.Now()
	flush := c.flush
	var broken atomic.Bool
	broken.Store(true)
	c.flush = func(r *os.Root, p string) error {
		if broken.Load() {
			return errors.New("input/output error")
		}
		return flush(r, p)
	}
	go c.runErrands(t.Context(), noPause)
	step := func(until time.Duration) (waited bool) {
		waitFor(t, func() bool {
			clock.Advance(100 * time.Millisecond)
			waited = waits(s, ref) == 1
			return !waited || clock.Now().Sub(began) >= until
		})
		return waited
	}
	if !step(refusesFor - time.Second) {
		t.Fatalf("gave up after %s", clock.Now().Sub(began))
	}
	if step(3 * refusesFor) {
		t.Fatal("still waits for a file the share keeps failing")
	}
	broken.Store(false)
	other := store(t, s, "another")
	if err := s.Protect(t.Context(), owned("open", other)); err != nil || !c.copies.get(other.SHA256).coldGood() {
		t.Fatalf("the next decision didn't wait: %v", err)
	}
}

// The queue's own copy may be the bad one.
func TestAFileWithNoGoodCopyIsAskedForAgain(t *testing.T) {
	const data = "the right bytes"
	for _, name := range []string{"wrong bytes", "one bad read", "no share"} {
		t.Run(name, func(t *testing.T) {
			var s *Store
			var c *ColdTier
			var f *fleet
			var ref contract.FileRef
			if name == "no share" {
				f = newFleet(t)
				s = f.q.store
				f.join("other", lent, false)
				f.settle(nil)
				s.stored = nil
			} else {
				s, c, _, _ = secondCopies(t)
			}
			s.RequireSecondCopies()
			ref = store(t, s, data)
			at := s.blobPath(ref.SHA256)
			if err := os.Chmod(at, 0o600); err != nil {
				t.Fatal(err)
			}
			if name == "one bad read" {
				if os.Getuid() == 0 {
					t.Skip("root reads everything")
				}
				os.Chmod(at, 0)
				go c.runErrands(t.Context(), noPause)
				if waits(s, ref) != 1 {
					t.Fatal("did not wait")
				}
				waitFor(t, func() bool {
					s.errands.mu.Lock()
					defer s.errands.mu.Unlock()
					return !s.errands.files[ref.SHA256].here.last.IsZero()
				})
				os.Chmod(at, 0o600)
				c.clock.(*contract.FakeClock).Advance(time.Second)
				if err := s.Protect(t.Context(), owned("open", ref)); err != nil || !c.copies.get(ref.SHA256).coldGood() {
					t.Fatalf("confirmed without its copy: %v", err)
				}
				return
			}
			writeFile(t, at, []byte("the wrong bytes"))
			protect := func() error {
				if f == nil {
					return s.Protect(t.Context(), owned("open", ref))
				}
				for range 60 { // the machine refuses those bytes each time
					if some, lost := s.awaited([]storedFile{blobFile(ref)}); len(lost) != 0 {
						return damagedFile()
					} else if len(some) == 0 {
						return nil
					}
					f.now = f.now.Add(contract.IdlePeriod)
					w := f.workers["other"]
					if _, err := w.r.once(t.Context()); err != nil {
						t.Fatal(err)
					}
					waitFor(t, func() bool { w.keeper.mu.Lock(); defer w.keeper.mu.Unlock(); return len(w.keeper.fetching) == 0 })
					s.index.settle()
				}
				return errors.New("never decided")
			}
			if f == nil {
				go c.runErrands(t.Context(), noPause)
			} else {
				s.Named(owned("open", ref))
			}
			var refused *contract.APIError
			if err := protect(); !errors.As(err, &refused) || refused.Code != contract.CodeFileStoreBusy {
				t.Fatalf("no good copy is left: %v", err)
			}
			if ok, err := s.Stat(t.Context(), ref); ok || !errors.As(err, &refused) || refused.Code != contract.CodeFileStoreBusy {
				t.Fatalf("the sender wouldn't send it again: %v %v", ok, err)
			}
			web := httptest.NewServer(s.Handler())
			defer web.Close()
			from := filepath.Join(t.TempDir(), "again")
			writeFile(t, from, []byte(data))
			again, err := os.Open(from)
			if err != nil {
				t.Fatal(err)
			}
			defer again.Close()
			if _, err := Upload(t.Context(), web.URL, "", web.Client(), again, nil); err != nil {
				t.Fatal(err)
			}
			if f != nil {
				f.now = f.now.Add(maxRetry)
			}
			if err := protect(); err != nil {
				t.Fatal(err)
			}
			if got, _ := os.ReadFile(at); string(got) != data {
				t.Fatalf("the store still has %q", got)
			}
		})
	}
}

// A queue that just started knows nothing of its machines yet.
func TestARestartWaitsToHearFromItsMachines(t *testing.T) {
	f := newFleet(t)
	s := f.q.store
	ref := f.q.storeBytes(t, pattern(100))
	s.index.since = f.now
	if waits(s, ref) != 1 {
		t.Error("confirmed before any machine could report")
	}
	f.now = f.now.Add(2*contract.IdlePeriod + time.Second)
	s.index.listing = map[string]struct{}{}
	if waits(s, ref) != 1 {
		t.Error("confirmed before the queue had read its own files")
	}
	s.index.listing = nil
	if waits(s, ref) != 0 {
		t.Error("waits although no machine is there")
	}
}

// One failed fetch, or one that never ends, is what it takes a machine to be
// asked again or given up on.
func TestOnlyAMachineThatKeepsFailingIsGivenUpOn(t *testing.T) {
	f := newFleet(t)
	f.join("other", lent, false)
	f.settle(nil)
	s, x := f.q.store, f.q.store.index
	ask := func(ref contract.FileRef) *holding {
		x.settle()
		x.mu.Lock()
		defer x.mu.Unlock()
		h := x.machines["other"]
		if _, asked := h.keeping[ref.SHA256]; !asked {
			t.Fatal("not asked")
		}
		return h
	}
	later := func(after time.Duration) {
		f.now = f.now.Add(after)
		x.mu.Lock()
		x.machines["other"].reported = f.now
		x.mu.Unlock()
	}
	s.stored = nil
	named := func(data []byte) contract.FileRef {
		ref := store(t, s, string(data))
		s.Named(owned("open", ref))
		x.mu.Lock()
		clear(x.fresh)
		x.touch(ref.SHA256)
		x.mu.Unlock()
		return ref
	}
	ref := named(pattern(100))
	for tries, start := 0, f.now; ; tries++ {
		h := ask(ref)
		x.mu.Lock()
		x.refused(h, ref.SHA256, time.Time{})
		wait := h.failed[ref.SHA256].retry.Sub(f.now)
		x.mu.Unlock()
		if waits(s, ref) == 0 {
			if f.now.Sub(start) < refusesFor || tries < 2 {
				t.Fatalf("given up on after %d tries in %s", tries+1, f.now.Sub(start))
			}
			break
		}
		if tries > 10 {
			t.Fatal("a machine that keeps failing holds the decision up for good")
		}
		later(wait)
	}
	slow := named(pattern(200))
	ask(slow)
	later(takesAtLeast - time.Second)
	if waits(s, slow) != 1 {
		t.Fatal("gave up on a copy under way")
	}
	later(2 * time.Second)
	if waits(s, slow) != 0 {
		t.Fatal("a copy that never ends holds the decision up for good")
	}
}

func TestAWheelWaitsForItsCopyOnTheShare(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	s.RequireSecondCopies()
	data := "a wheel"
	ref := refOf([]byte(data))
	if err := s.putProjectWheel(t.Context(), strings.NewReader(data), s.projectWheelPath(wheelScope("p"), ref.SHA256), ref); err != nil {
		t.Fatal(err)
	}
	go c.runErrands(t.Context(), noPause)
	if err := s.ProtectProjectWheels(t.Context(), "p", []contract.FileRef{ref}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(c.path, wheelsFolder, wheelScope("p"), ref.SHA256)); err != nil || string(got) != data {
		t.Fatalf("the share has %q, %v", got, err)
	}
}

// Nothing has to be set for production work: its files stay with the queue,
// and a copy made elsewhere before anyone knew goes.
func TestProductionFilesStayWithTheQueue(t *testing.T) {
	f := newFleet(t)
	s := f.q.store
	s.UsePolicy(contract.Policy{StoredOn: map[string][]string{"ruled": {"approved"}}})
	f.join("approved", lent, false)
	f.join("other", lent, true)
	f.settle(nil)
	s.stored = nil // named below, not on arrival
	production := func(project string, files ...contract.FileRef) (all []contract.OwnedFile) {
		for _, file := range files {
			all = append(all, contract.OwnedFile{FileRef: file, For: contract.Spec{Project: project, Class: "production"}.FileOwners()})
		}
		return all
	}
	upload, plain, shared, ruled := f.publish("other", pattern(100)), f.publish("other", pattern(200)), f.publish("other", pattern(300)), f.publish("other", pattern(400))
	s.Named(owned("open", plain, shared))
	s.Named(production("ruled", ruled))
	f.settle(nil)
	f.want(upload.SHA256, "queue-host")
	f.want(plain.SHA256, "other", "queue-host")
	f.want(shared.SHA256, "other", "queue-host")
	f.want(ruled.SHA256, "approved", "queue-host")

	s.Named(production("open", upload, shared))
	f.settle(nil)
	f.want(upload.SHA256, "queue-host")
	f.want(plain.SHA256, "other", "queue-host")
	f.want(shared.SHA256, "queue-host")

	// The queue's own copy can have moved to the NAS.
	onShare := false
	s.index.mu.Lock()
	s.index.onShare = func(sha string, _ bool) (bool, bool) { return onShare && sha == plain.SHA256, sha == plain.SHA256 }
	s.index.mu.Unlock()
	s.index.removed(plain.SHA256, false)
	if err := os.Remove(s.blobPath(plain.SHA256)); err != nil {
		t.Fatal(err)
	}
	s.Named(production("open", plain))
	for range 3 { // it is asked about at each report, so this never settles
		if _, err := f.workers["other"].r.once(t.Context()); err != nil {
			t.Fatal(err)
		}
		s.index.settle()
	}
	f.want(plain.SHA256, "other")
	onShare = true
	f.settle(nil)
	f.want(plain.SHA256)
}

// A machine drops a copy it may no longer keep once the one on the NAS was
// read back, not merely written.
func TestABarredCopyStaysUntilTheSharesIsReadBack(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	ref := store(t, s, "customer data")
	copyAll(t, c)
	onShare := func(only bool) bool { good, _ := s.index.onShare(ref.SHA256, only); return good }
	if !c.copies.get(ref.SHA256).coldGood() || onShare(true) {
		t.Fatal("a copy nobody has read back stands in for another")
	}
	reads, verify := 0, c.verify
	c.verify = func(r *os.Root, p string, f contract.FileRef, ctx context.Context, at *turn) error {
		if reads++; reads == 1 {
			return ErrIntegrity
		}
		return verify(r, p, f, ctx, at)
	}
	copyAll(t, c)
	if !onShare(true) || reads != 2 {
		t.Fatalf("not good again after %d reads", reads)
	}

	// The share may be gone since.
	clock.Advance(readAgain + time.Second)
	if !onShare(false) || onShare(true) {
		t.Fatal("an old look at the share stands in for the only other copy")
	}
	copyAll(t, c)
	if !onShare(true) || reads != 3 {
		t.Fatalf("not looked at again: %d reads", reads)
	}
}

// A file handed to machines that may no longer keep it comes back first.
func TestAFileOnlyForbiddenMachinesHoldComesBack(t *testing.T) {
	f := newFleet(t)
	s := f.q.store
	s.RequireSecondCopies()
	s.UsePolicy(contract.Policy{})
	f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	data := pattern(100)
	ref := f.publish("a", data)
	f.settle(nil)
	f.handOff()
	f.handOff()
	f.want(ref.SHA256, "a", "b")
	named := []contract.OwnedFile{{FileRef: ref, For: contract.Spec{Project: "open", Class: "production"}.FileOwners()}}
	s.Named(named)
	if waits(s, ref) != 1 {
		t.Error("didn't wait for the queue to have it")
	}
	for range 5 {
		for _, w := range f.workers {
			if _, err := w.r.once(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		s.index.settle()
	}
	f.want(ref.SHA256, "a", "b")
	if !s.bringBack(t.Context()) || s.bringBack(t.Context()) {
		t.Fatal("not fetched once")
	}
	if err := s.Protect(t.Context(), named); err != nil {
		t.Fatal(err)
	}
	f.settle(nil)
	f.want(ref.SHA256, "queue-host")
	f.read(ref, data)
}

// A file only the NAS has is looked for there, though no scan has found it.
func TestADecisionFindsAFileTheScanHasNotReached(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	s.RequireSecondCopies()
	ref := refOf([]byte("on the share"))
	writeFile(t, blobPath(c.path, ref.SHA256), []byte("on the share"))
	go c.runErrands(t.Context(), noPause)
	if err := s.Protect(t.Context(), owned("open", ref)); err != nil {
		t.Fatal(err)
	}
	if got := c.copies.get(ref.SHA256); got.hot || !got.coldGood() {
		t.Fatalf("%+v", got)
	}
}
