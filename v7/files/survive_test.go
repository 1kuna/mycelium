package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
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
	some, _, _ := settled(s, refs...)
	return len(some)
}

// settled is what a decision comes to, once the queue has read its own copies
// that the decision asks about.
func settled(s *Store, refs ...contract.FileRef) (waits, lost []storedFile, one bool) {
	files := make([]storedFile, len(refs))
	for i, ref := range refs {
		files[i] = blobFile(ref)
	}
	for {
		before, _, _ := s.awaited(files, takesFor(sizeOf(files), takesAtLeast))
		read := readings(s)
		waits, lost, one = s.awaited(files, takesFor(sizeOf(files), takesAtLeast))
		if !read && !readings(s) && len(waits) == len(before) {
			return waits, lost, one
		}
	}
}

// readings waits until no copy of the queue's own is being read, and reports
// whether one was.
func readings(s *Store) (any bool) {
	for {
		busy := false
		for range s.reading.Range {
			busy = true
		}
		if !busy {
			return any
		}
		any = true
		time.Sleep(time.Millisecond)
	}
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
	refused, again := make(chan struct{}, 100), make(chan struct{})
	var tries atomic.Int32
	c.open = func() (*os.Root, error) {
		if away.Load() {
			if tries.Add(1) == 2 {
				<-again
			}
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
	close(again)
	<-refused
	next := store(t, s, "the next one")
	waitFor(t, func() bool { return waits(s, first) == 0 })
	if waits(s, next) != 0 {
		t.Fatal("still waits for a share that is away")
	}
	if err := s.Protect(t.Context(), owned("open", next)); err != nil {
		t.Fatal(err)
	}
	if h := c.Health(); h.OneCopyDecisions != 1 || !h.LastOneCopyDecision.Equal(clock.Now()) {
		t.Fatalf("health doesn't say that a result went ahead with one copy: %+v", h)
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
	if err := Sweep(t.Context(), q, s, time.Hour, clock.Now()); err == nil || q.finished {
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
	half, finish := make(chan struct{}), make(chan struct{})
	var checks atomic.Int64
	paused := func() bool { // looked at before a copy and before each of its reads
		if checks.Add(1) == 3 {
			close(half)
			<-finish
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
	if file, ok := c.nextMissing(); ok {
		t.Errorf("background copier selected a file still being copied: %s", file.key())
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

// However long the line is, each file gets its copy within the decision's time.
func TestAMovingShareGetsEveryFile(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	var refs []contract.FileRef
	for i := range 30 {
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
				waitFor(t, func() bool { _, seen := s.damaged.Load(ref.SHA256); return seen })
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
					if some, lost, _ := settled(s, ref); len(lost) != 0 {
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
			if _, err := Upload(t.Context(), web.URL, "", web.Client(), again, nil, nil); err != nil {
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

func TestAWheelWaitsForItsCopyOnTheShare(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	s.RequireSecondCopies()
	data := "a wheel"
	ref := refOf([]byte(data))
	if err := s.putProjectWheel(t.Context(), strings.NewReader(data), s.projectWheelPath(WheelScope("p"), ref.SHA256), ref); err != nil {
		t.Fatal(err)
	}
	go c.runErrands(t.Context(), noPause)
	if err := s.ProtectProjectWheels(t.Context(), "p", nil, []contract.FileRef{ref}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(c.path, wheelsFolder, WheelScope("p"), ref.SHA256)); err != nil || string(got) != data {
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
	s.index.onShare = func(sha string, only bool) (bool, bool) {
		there := sha == plain.SHA256
		return there && onShare && !only, there
	}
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
	if _, err := f.workers["other"].r.once(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.want(plain.SHA256, "other") // a remembered NAS check cannot replace the last reachable copy
	if err := s.Put(t.Context(), bytes.NewReader(pattern(200)), plain); err != nil {
		t.Fatal(err)
	}
	f.settle(nil)
	f.want(plain.SHA256, "queue-host")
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
	c.heard(storedFile{}, true, errShareGone)
	if onShare(true) {
		t.Fatal("a share known to be gone stands in for the only other copy")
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

// share is a NAS in simulated time: how long each copy takes there, and what
// comes of it.
type share struct {
	c    *ColdTier
	r    *errands
	now  time.Time
	copy func(e *errand) (time.Duration, error)
	busy []flight
	good map[string]bool

	single int // files a decision went ahead with that have one copy
}

type flight struct {
	e    *errand
	ends time.Time
	err  error
}

// decide has each decision look once and returns the files it still waits for.
func (n *share) decide(files []storedFile) (waits []storedFile) {
	return n.decideIn(files, takesFor(sizeOf(files), takesAtLeast))
}

func (n *share) decideIn(files []storedFile, most time.Duration) (waits []storedFile) {
	shared := make([]fileCopies, len(files))
	for i, f := range files {
		if shared[i] = (fileCopies{file: f, hot: true}); n.good[f.key()] {
			shared[i].cold = &coldCopy{checked: true}
		}
	}
	began := n.r.began(files, n.now)
	n.r.ask(files, sizeOf(files), n.now)
	for i, v := range n.r.look(files, make([]standing, len(files)), shared, most, began, n.now) {
		switch v {
		case comes:
			waits = append(waits, files[i])
		case single:
			n.single++
		}
	}
	return waits
}

func (n *share) step(by time.Duration) {
	n.now = n.now.Add(by)
	n.c.clock.(*contract.FakeClock).Advance(by)
	n.busy = slices.DeleteFunc(n.busy, func(f flight) bool {
		if n.now.Before(f.ends) {
			return false
		}
		n.good[f.e.file.key()] = f.err == nil
		n.c.copies.files[f.e.file.key()] = &fileCopies{file: f.e.file, hot: true, cold: &coldCopy{checked: f.err == nil}}
		n.c.heard(f.e.file, errors.Is(f.err, errShareGone), f.err)
		n.r.end(f.e, f.err, true, n.now)
		return true
	})
	for len(n.busy) < errandRunners {
		e := n.r.begin(n.now)
		if e == nil {
			return
		}
		took, err := n.copy(e)
		n.busy = append(n.busy, flight{e, n.now.Add(took), err})
	}
}

func newShare(copy func(*errand) (time.Duration, error)) *share {
	now, x := time.Now(), newIndex()
	c := &ColdTier{hot: &Store{index: x, errands: x.asks}, clock: contract.NewFakeClock(now)}
	c.copies.files = map[string]*fileCopies{}
	return &share{c: c, r: x.asks, now: now, copy: copy, good: map[string]bool{}}
}

func fileNo(i int, size int64) storedFile {
	return blobFile(contract.FileRef{SHA256: refOf(fmt.Append(nil, i)).SHA256, SizeBytes: size})
}

// Hours of a new file each second, against a NAS in every kind of trouble. No
// decision waits for good, and they don't pile up.
func TestNoWaitLastsForGood(t *testing.T) {
	broken := errors.New("input/output error")
	const never = 1000 * time.Hour
	fails := func(after time.Duration) func(*errand) (time.Duration, error) {
		return func(*errand) (time.Duration, error) { return after, broken }
	}
	for name, c := range map[string]struct {
		copy    func(*errand) (time.Duration, error)
		most    time.Duration // that any decision may wait
		oneCopy bool
	}{
		"fine":          {func(*errand) (time.Duration, error) { return 2 * time.Second, nil }, 10 * time.Second, false},
		"3 s a file":    {func(*errand) (time.Duration, error) { return 3 * time.Second, nil }, 10 * time.Second, false},
		"5 s a file":    {func(*errand) (time.Duration, error) { return 5 * time.Second, nil }, takesAtLeast + time.Second, true},
		"10 s a file":   {func(*errand) (time.Duration, error) { return 10 * time.Second, nil }, takesAtLeast + time.Second, true},
		"fails in 1 s":  {fails(time.Second), time.Minute, true},
		"fails in 10 s": {fails(10 * time.Second), time.Minute, true},
		"fails in 25 s": {fails(25 * time.Second), 2 * time.Minute, true},
		"fails in 45 s": {fails(45 * time.Second), 2 * time.Minute, true},
		"hangs":         {fails(never), time.Minute, true},
		"has no room":   {func(*errand) (time.Duration, error) { return 200 * time.Millisecond, &nasFloorError{} }, 5 * time.Second, true},
		"fails each file once": {func(e *errand) (time.Duration, error) {
			if e.there.since.IsZero() {
				return time.Second, broken
			}
			return time.Second, nil
		}, time.Minute, false},
		"moves a byte now and then": {func(e *errand) (time.Duration, error) {
			e.moved.Store(1 << 62)
			return never, nil
		}, takesAtLeast + time.Minute, true},
	} {
		t.Run(name, func(t *testing.T) {
			n := newShare(c.copy)
			began, let := map[string]time.Time{}, 0
			var open []storedFile
			for i := range 2 * 3600 {
				file := fileNo(i, 1000)
				began[file.key()], open = n.now, append(open, file)
				var still []storedFile
				for _, f := range open { // each is a decision of its own
					if len(n.decide([]storedFile{f})) == 1 {
						still = append(still, f)
					} else if !n.good[f.key()] {
						let++
					}
					if waited := n.now.Sub(began[f.key()]); waited > c.most {
						t.Fatalf("a decision has waited %s after %d s", waited, i)
					}
				}
				open = still
				for range 5 {
					n.step(200 * time.Millisecond)
				}
			}
			if (let > 0) != c.oneCopy {
				t.Errorf("%d went ahead with one copy", let)
			}
		})
	}
}

// A large file the NAS drops out on each time doesn't wait for good, though small
// ones get through, and a full NAS answers thousands of files at once.
func TestOneFileCannotHoldADecisionForGood(t *testing.T) {
	n := newShare(func(e *errand) (time.Duration, error) {
		if e.file.SizeBytes > 1000 {
			return 20 * time.Second, errShareGone
		}
		return time.Second, nil
	})
	large, start := fileNo(0, 1<<20), n.now
	for i := 1; len(n.decide([]storedFile{large})) == 1; i++ {
		n.decide([]storedFile{fileNo(i, 1000)})
		if n.step(time.Second); n.now.Sub(start) > 5*time.Minute {
			t.Fatal("still waits for a file the share never takes")
		}
	}
	if n.now.Sub(start) < refusesFor {
		t.Fatal("gave up after one failure")
	}

	n = newShare(func(*errand) (time.Duration, error) { return 200 * time.Millisecond, &nasFloorError{} })
	var many []storedFile
	for i := range 3000 {
		many = append(many, fileNo(i, 1000))
	}
	for start = n.now; len(n.decide(many)) != 0; n.step(200 * time.Millisecond) {
		if n.now.Sub(start) > 5*time.Second {
			t.Fatal("asks a full share about each file")
		}
	}
}

// A copy that is lost while its decision waits for another file doesn't start
// the limit again. For the next decision it does, though others used the file
// all the time.
func TestALostCopyKeepsTheDecisionsLimit(t *testing.T) {
	n := newShare(func(e *errand) (time.Duration, error) {
		e.moved.Store(1 << 62)
		return 1000 * time.Hour, nil
	})
	common, start := fileNo(0, 1000), n.now
	n.good[common.key()] = true
	waits := func(files ...storedFile) bool {
		n.step(10 * time.Second)
		return len(n.decide(files)) != 0
	}
	for waits(common, fileNo(1, 1000)) {
		n.good[common.key()] = n.now.Sub(start) < takesAtLeast-time.Minute
	}
	if took := n.now.Sub(start); took < takesAtLeast || took > takesAtLeast+time.Minute {
		t.Errorf("went ahead after %s", took)
	}

	n.good[common.key()] = true
	for i := range 3 * 360 {
		waits(common, fileNo(2+i/60, 1000))
	}
	n.good[common.key()] = false
	for start = n.now; waits(common); {
	}
	if took := n.now.Sub(start); took < takesAtLeast || took > takesAtLeast+time.Minute {
		t.Errorf("the next decision went ahead after %s", took)
	}
}

// Four copies crawl on: two large ones that may take hours, and two others.
func TestAPlaceThatGetsNothingDoneHasALimit(t *testing.T) {
	n := newShare(func(e *errand) (time.Duration, error) {
		e.moved.Store(1 << 62)
		return 1000 * time.Hour, nil
	})
	for i, size := range []int64{300 << 30, 300 << 30, 1 << 30, 1 << 30} {
		n.decide([]storedFile{fileNo(i, size)})
		n.step(0)
	}
	small, start := fileNo(9, 1000), n.now
	for len(n.decide([]storedFile{small})) == 1 {
		if n.step(10 * time.Second); n.now.Sub(start) > takesAtLeast+time.Minute {
			t.Fatal("waits for as long as the large files may take")
		}
	}
	if n.now.Sub(start) < takesAtLeast || n.single != 1 {
		t.Fatalf("went ahead after %s, %d with one copy", n.now.Sub(start), n.single)
	}
}

// More small files than the share can take leave a larger one its turn.
func TestALargerFileGetsItsTurn(t *testing.T) {
	n := newShare(func(e *errand) (time.Duration, error) { return 5 * time.Second, nil })
	larger, start := fileNo(-1, 1<<20), n.now
	var small []storedFile
	for i := range 100 {
		small = append(small, fileNo(i, 1000))
	}
	n.decide(small[:4]) // which keep the share busy when the larger one comes
	n.step(0)
	for i := 100; len(n.decide([]storedFile{larger})) == 1; i++ {
		small = append(small, fileNo(i, 1000))
		for _, f := range small {
			n.decide([]storedFile{f})
		}
		if n.step(time.Second); n.now.Sub(start) > 5*time.Minute {
			t.Fatal("small files keep it out for good")
		}
	}
	if !n.good[larger.key()] {
		t.Fatal("went ahead without its copy")
	}
}

// One file's failures say nothing about another.
func TestOneFilesFailuresDoNotCondemnTheShare(t *testing.T) {
	bad := fileNo(0, 1000)
	n := newShare(func(e *errand) (time.Duration, error) {
		if e.file == bad {
			return time.Second, errors.New("input/output error")
		}
		return time.Second, nil
	})
	for len(n.decide([]storedFile{bad})) == 1 {
		n.step(time.Second)
	}
	if len(n.decide([]storedFile{fileNo(1, 1000)})) != 1 {
		t.Fatal("went ahead with one copy while the share is fine")
	}
	// Another decision may be done with a file this one still thinks it needs.
	done := []storedFile{fileNo(2, 1000)}
	if v := n.r.look(done, make([]standing, 1), []fileCopies{{file: done[0], hot: true}}, takesAtLeast, n.now, n.now); v[0] != comes {
		t.Fatal("didn't look again")
	}
}

// 400 GiB on its way at 100 MiB/s holds up nobody's small result, and still all
// arrives while small ones keep coming.
func TestSmallFilesDoNotWaitBehindAHugeSubmission(t *testing.T) {
	for _, size := range []int64{100 << 20, 50 << 30} {
		n := newShare(func(e *errand) (time.Duration, error) {
			e.moved.Store(1 << 62)
			return time.Duration(e.file.SizeBytes/(25<<20)+1) * time.Second, nil
		})
		var huge []storedFile
		for i := range int(400 << 30 / size) {
			huge = append(huge, fileNo(-i-1, size))
		}
		start, most := n.now, takesFor(sizeOf(huge), takesAtLeast)
		var small storedFile
		var asked time.Time
		for i := 0; len(huge) > 0; i++ {
			if i%60 == 0 {
				small, asked = fileNo(i, 1000), n.now
			}
			if len(n.decide([]storedFile{small})) == 1 && n.now.Sub(asked) > 20*time.Second {
				t.Fatalf("a small result has waited %s behind files of %d MiB", n.now.Sub(asked), size>>20)
			}
			if i%10 == 0 {
				huge = n.decideIn(huge, most)
			}
			if n.step(time.Second); n.now.Sub(start) > 5*time.Hour {
				t.Fatalf("%d files of the submission still wait", len(huge))
			}
		}
		if len(n.good) < int(400<<30/size) {
			t.Fatal("went ahead without its copies")
		}
	}
}

// A machine that fails, or keeps going away, while its room and the other
// machines change holds up nothing for good.
func TestAFailingMachineIsGivenUpOn(t *testing.T) {
	for _, how := range []string{"fails", "goes away", "hangs"} {
		t.Run(how, func(t *testing.T) {
			f := newFleet(t)
			s, x := f.q.store, f.q.store.index
			f.join("bad", lent, false)
			f.join("flaky", 0, false)
			f.settle(nil)
			s.stored = nil
			began, most, oneCopy := map[contract.FileRef]time.Time{}, time.Duration(0), false
			var open []contract.FileRef
			for i := range 3 * 720 { // three hours, 5 s at a time
				f.now = f.now.Add(contract.IdlePeriod)
				if i%12 == 0 {
					ref := store(t, s, fmt.Sprint("file ", i))
					s.Named(owned("open", ref))
					began[ref], open = f.now, append(open, ref)
				}
				x.mu.Lock()
				clear(x.fresh)
				for _, ref := range open {
					x.touch(ref.SHA256)
				}
				bad, flaky := x.machines["bad"], x.machines["flaky"]
				if i%8 < 4 {
					flaky.reported = f.now
				}
				if how != "goes away" || i%8 < 4 {
					bad.reported = f.now
				}
				says := contract.Holdings{Room: lent + int64(i/4)}
				if how == "fails" {
					says.Failed = slices.Collect(maps.Keys(bad.keeping))
				}
				if bad.reported == f.now {
					x.instruct("bad", bad, says)
				}
				x.mu.Unlock()
				x.settle()
				open = slices.DeleteFunc(open, func(ref contract.FileRef) bool {
					some, _, one := settled(s, ref)
					oneCopy = oneCopy || one
					return len(some) == 0
				})
				for _, ref := range open {
					most = max(most, f.now.Sub(began[ref]))
				}
			}
			limit := 3 * time.Minute
			if how == "hangs" {
				limit = takesAtLeast + 2*time.Minute // the first time, nobody can tell it from a slow one
			}
			if most > limit || how != "goes away" && most < refusesFor || len(open) > 3 || !oneCopy {
				t.Errorf("waited up to %s, %d still wait, went ahead with one copy: %v", most, len(open), oneCopy)
			}
		})
	}
}

// No machine gets a large file done in time, while each keeps small ones all
// along. Its decision goes ahead once, and the machines go on trying.
func TestAFileTooSlowForEveryMachineHasALimit(t *testing.T) {
	f := newFleet(t)
	x := f.q.store.index
	x.doubt = nil // no bytes are stored here
	large, start := fileNo(-1, 10<<30), f.now
	most, waited, tries := takesFor(large.SizeBytes, takesAtLeast), time.Duration(0), 0
	has, asked := map[string]map[string]int64{"a": {}, "b": {}}, map[string]bool{}
	report := func(machine string) {
		r := contract.Holdings{Machine: machine, Session: "s", Peer: &contract.PeerEndpoint{Port: 1}, Room: 1 << 40, Version: fmt.Sprint(len(has[machine]))}
		r.Files = []contract.FileRef{}
		for sha, size := range has[machine] {
			r.Files, r.Kept = append(r.Files, contract.FileRef{SHA256: sha, SizeBytes: size}), append(r.Kept, sha)
		}
		slow := false
		for _, ref := range x.report(r, "10.0.0.1").Keep {
			if ref.SHA256 != large.SHA256 {
				has[machine][ref.SHA256] = ref.SizeBytes
			} else {
				slow = true
			}
		}
		if slow && !asked[machine] {
			tries++
		}
		asked[machine] = slow
	}
	decide := func(file storedFile, most time.Duration) verdict {
		files := []storedFile{file}
		began := x.asks.began(files, f.now)
		x.asks.ask(files, file.SizeBytes, f.now)
		return x.asks.look(files, x.standings(files), nil, most, began, f.now)[0]
	}
	upload := func(file storedFile) {
		x.landed(file.FileRef)
		f.q.store.Named(owned("open", file.FileRef))
	}
	report("a")
	report("b")
	upload(large)
	for i := 0; f.now.Sub(start) < 6*time.Hour; i++ {
		small := fileNo(i, 1000)
		upload(small)
		for step := 0; ; step++ {
			f.now = f.now.Add(contract.IdlePeriod)
			report("a")
			report("b")
			x.settle()
			if decide(small, takesAtLeast) == goesOn {
				break
			} else if step > 6 {
				t.Fatalf("a small file waits behind the large one after %s", f.now.Sub(start))
			}
		}
		if waited == 0 && decide(large, most) == single {
			waited = f.now.Sub(start)
		}
	}
	if waited < most || waited > most+time.Minute {
		t.Errorf("the large file's decision went ahead after %s, not %s", waited, most)
	}
	if tries < 5 {
		t.Errorf("the machines tried only %d times", tries)
	}
}

// A small file the queue needs back doesn't wait behind huge ones.
func TestASmallFileComesBackBesideHugeOnes(t *testing.T) {
	for range 20 { // maps are read in any order
		x := newFleet(t).q.store.index
		x.referenced(nil)
		x.policy = &contract.Policy{StoredOn: map[string][]string{"strict": {}}}
		r := contract.Holdings{Machine: "a", Session: "s", Peer: &contract.PeerEndpoint{Port: 1}, Room: 1 << 40, Version: "1"}
		small := fileNo(0, 1000)
		for i := range 9 {
			ref := small.FileRef
			if i > 0 {
				ref = fileNo(i, 100<<30).FileRef
			}
			x.owners[ref.SHA256] = contract.Spec{Project: "strict"}.FileOwners()
			r.Files, r.Kept = append(r.Files, ref), append(r.Kept, ref.SHA256)
		}
		x.report(r, "10.0.0.1")
		x.settle()
		var got []contract.FileRef
		for ref, ok := x.nextBack(); ok; ref, ok = x.nextBack() {
			got = append(got, ref)
		}
		if len(got) != errandRunners/2+1 || !slices.Contains(got, small.FileRef) {
			t.Fatalf("fetches %+v at once", got)
		}
	}
}

func TestCanceledFetchBackDoesNotClaimCopy(t *testing.T) {
	s := newFleet(t).q.store
	x := s.index
	x.referenced(nil)
	x.policy = &contract.Policy{StoredOn: map[string][]string{"strict": {}}}
	ref := fileNo(0, 1000).FileRef
	x.owners[ref.SHA256] = contract.Spec{Project: "strict"}.FileOwners()
	x.report(contract.Holdings{
		Machine: "a", Session: "s", Peer: &contract.PeerEndpoint{Port: 1},
		Room: 1000, Version: "1", Files: []contract.FileRef{ref}, Kept: []string{ref.SHA256},
	}, "127.0.0.1")
	x.settle()

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if s.bringBack(ctx) {
		t.Fatal("canceled runner tried a fetch")
	}
	if got, ok := x.nextBack(); !ok || got != ref {
		t.Fatalf("wanted copy no longer available to another runner: %+v, %v", got, ok)
	}
}

// What a failed read left doesn't outlive the copy: the share has the file.
func TestAMissingCopyIsNotAnUnreadableOne(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	s.RequireSecondCopies()
	ref := store(t, s, "a result")
	copyAll(t, c)
	if err := os.Remove(s.blobPath(ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	now := s.index.now()
	s.damaged.Store(ref.SHA256, damage{of: blobFile(ref), trouble: trouble{since: now.Add(-time.Hour), last: now.Add(-errandGap), retry: now}})
	s.lookAgain()
	waitFor(t, func() bool { return s.spoiled() == 0 })
	if ok, err := s.Stat(t.Context(), ref); !ok || err != nil {
		t.Fatalf("the share's copy doesn't count: %v", err)
	}
}

// Only one machine has the file. The queue takes a copy before it goes ahead.
func TestTheQueueTakesACopyBackBeforeItDecides(t *testing.T) {
	f := newFleet(t)
	s := f.q.store
	s.RequireSecondCopies()
	f.join("a", lent, false)
	f.join("b", lent, false)
	f.settle(nil)
	data := pattern(100)
	ref := f.publish("a", data)
	f.settle(nil)
	f.handOff()
	f.handOff()
	f.want(ref.SHA256, "a", "b")
	f.kill("b")
	if waits(s, ref) != 1 {
		t.Fatal("went ahead with one copy")
	}
	if !s.bringBack(t.Context()) || waits(s, ref) != 0 {
		t.Fatal("the queue didn't take it")
	}
	f.want(ref.SHA256, "a", "queue-host")

	// Retention may remove it on the way.
	if err := s.Remove(t.Context(), ref); err != nil {
		t.Fatal(err)
	}
	if err := s.putVerified(t.Context(), strings.NewReader(string(data)), ref, returnBlob); err != nil {
		t.Fatal(err)
	}
	if ok, _ := exists(s.blobPath(ref.SHA256)); ok {
		t.Fatal("brought back what retention removed")
	}
}

// Damage ends in a clear answer: a download fails at once, a decision asks for
// the file again, and an upload replaces it.
func TestADamagedOnlyCopyEndsInAClearAnswer(t *testing.T) {
	for _, how := range []string{"wrong bytes", "unreadable"} {
		t.Run(how, func(t *testing.T) {
			if how == "unreadable" && os.Getuid() == 0 {
				t.Skip("root reads everything")
			}
			s, c, _, clock := secondCopies(t)
			s.RequireSecondCopies()
			copyAll(t, c)
			ref := store(t, s, "the right bytes")
			at := s.blobPath(ref.SHA256)
			s.damaged.Store(ref.SHA256, damage{of: blobFile(ref)})
			if ok, _ := s.presentLocal(ref.SHA256, ref.SizeBytes); ok {
				t.Error("an upload doesn't replace a file in doubt")
			}
			s.damaged.Delete(ref.SHA256)
			if err := os.Chmod(at, 0o600); err != nil {
				t.Fatal(err)
			}
			if how == "unreadable" {
				os.Chmod(at, 0)
			} else {
				writeFile(t, at, []byte("the wrong bytes"))
			}
			away := c.open // the share takes nothing, so nobody has read the file yet
			c.open = func() (*os.Root, error) { return nil, unavailable() }
			for start := clock.Now(); ; clock.Advance(5 * time.Second) {
				c.heard(storedFile{}, true, errShareGone)
				some, lost, _ := settled(s, ref)
				if len(lost) == 1 {
					break
				}
				if len(some) == 0 || clock.Now().Sub(start) > 2*time.Minute {
					t.Fatal("didn't ask for the file again")
				}
			}
			web := httptest.NewServer(s.Handler())
			defer web.Close()
			client := NewTransfer(web.URL, "", web.Client())
			ctx, stop := context.WithTimeout(t.Context(), 10*time.Second)
			defer stop()
			if how == "unreadable" { // a disk may come round, so nothing is final
				res, err := web.Client().Get(web.URL + blobsPath + ref.SHA256)
				if err != nil || res.StatusCode != http.StatusServiceUnavailable {
					t.Fatalf("the download says %v, %v", res, err)
				}
				res.Body.Close()
				os.Chmod(at, 0o600)
				clock.Advance(errandGap)
				if err := client.Get(ctx, ref, filepath.Join(t.TempDir(), "got")); err != nil || s.bad(ref.SHA256) {
					t.Fatalf("still no download: %v", err)
				}
				return
			}
			if err := client.Get(ctx, ref, filepath.Join(t.TempDir(), "got")); !errors.Is(err, ErrIntegrity) {
				t.Fatalf("the download ended with %v", err)
			}
			writeFile(t, at, []byte("the right bytes")) // which nobody reads: wrong stays wrong
			clock.Advance(errandGap)
			err := client.Get(ctx, ref, filepath.Join(t.TempDir(), "got"))
			if settled(s, ref); !errors.Is(err, ErrIntegrity) || !s.wrong(ref.SHA256) {
				t.Fatalf("read a file known to be damaged once more: %v", err)
			}
			writeFile(t, at, []byte("the wrong bytes"))
			from := filepath.Join(t.TempDir(), "again")
			writeFile(t, from, []byte("the right bytes"))
			if _, err := putPath(ctx, client, from); err != nil {
				t.Fatal(err)
			}
			if got, err := os.ReadFile(at); err != nil || string(got) != "the right bytes" || s.bad(ref.SHA256) {
				t.Fatalf("not replaced: %q, %v", got, err)
			}
			c.heard(blobFile(ref), false, sourceError{ErrIntegrity})
			if settled(s, ref); s.bad(ref.SHA256) {
				t.Fatal("a late report hides the good copy")
			}
			c.open = away
			s.errands.nas = trouble{}
			go c.runErrands(t.Context(), noPause)
			if err := s.Protect(t.Context(), owned("open", ref)); err != nil || !c.copies.get(ref.SHA256).coldGood() {
				t.Fatalf("no second copy: %v", err)
			}
		})
	}
}

// On a machine that only helps the queue out, a private file waits for the NAS,
// and is refused while that takes none. Another file goes ahead.
func TestAVisitorKeepsNoPrivateFile(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	open := contract.Spec{Project: "open"}.FileOwners()
	s.Visits(func(owners map[string]int) bool { return maps.Equal(owners, open) }, nil)
	go c.Run(t.Context(), noPause)
	private := owned("private", store(t, s, "private"))
	if err := errors.Join(s.Takes(private[0].For), s.Protect(t.Context(), private)); err != nil {
		t.Fatalf("the share takes it: %v", err)
	}
	c.flush = func(*os.Root, string) error { return errors.New("no share") }
	stays := func(err error) bool {
		var api *contract.APIError
		return errors.As(err, &api) && api.Code == contract.CodeFileStaysHome
	}
	protect := func(files []contract.OwnedFile) error {
		done := make(chan error, 1)
		go func() { done <- s.Protect(t.Context(), files) }()
		for {
			select {
			case err := <-done:
				return err
			case <-time.After(protectPoll):
				clock.Advance(refusesFor / 10)
			}
		}
	}
	if err := protect(owned("private", store(t, s, "another"))); !stays(err) {
		t.Errorf("kept without the share: %v", err)
	}
	if err := protect(owned("open", store(t, s, "anyone's"))); err != nil {
		t.Error(err)
	}
	s.cold = nil
	if err := s.Takes(private[0].For); !stays(err) {
		t.Errorf("taken without a share: %v", err)
	}
	if err := s.Takes(open); err != nil {
		t.Error(err)
	}
}

// The same goes for a private job's wheels, which only the NAS gets a second
// copy of.
func TestAVisitorKeepsNoPrivateWheel(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	open := contract.Spec{Project: "open"}.FileOwners()
	s.Visits(func(owners map[string]int) bool { return maps.Equal(owners, open) }, nil)
	wheels := func(project string, n int) (refs []contract.FileRef) {
		for i := range n {
			data := fmt.Sprint(project, i)
			w := refOf([]byte(data))
			if err := s.putProjectWheel(t.Context(), strings.NewReader(data), s.projectWheelPath(WheelScope(project), w.SHA256), w); err != nil {
				t.Fatal(err)
			}
			refs = append(refs, w)
		}
		return refs
	}
	protect := func(project string, refs []contract.FileRef) error {
		done := make(chan error, 1)
		go func() {
			done <- s.ProtectProjectWheels(t.Context(), project, contract.Spec{Project: project}.FileOwners(), refs)
		}()
		for {
			select {
			case err := <-done:
				return err
			case <-time.After(protectPoll):
				clock.Advance(refusesFor / 10)
			}
		}
	}
	stays := func(err error) bool {
		var api *contract.APIError
		return errors.As(err, &api) && api.Code == contract.CodeFileStaysHome
	}
	c.flush = func(*os.Root, string) error { return errors.New("no share") }
	go c.Run(t.Context(), noPause)
	if err := protect("private", wheels("private", 2)); !stays(err) {
		t.Errorf("kept while the share takes none: %v", err)
	}
	if err := protect("open", wheels("open", 2)); err != nil {
		t.Error(err)
	}
	s.cold = nil
	if err := protect("private", wheels("private", 1)); !stays(err) {
		t.Errorf("kept without a share: %v", err)
	}
	if err := errors.Join(protect("private", nil), protect("open", wheels("open", 1))); err != nil {
		t.Error(err)
	}
}

func TestAVisitorRefusesWheelFoundAfterFailedShareFlush(t *testing.T) {
	s, c, _, clock := secondCopies(t)
	s.RequireSecondCopies()
	s.Visits(func(map[string]int) bool { return false }, nil)
	const project, data = "private", "a private wheel"
	ref := refOf([]byte(data))
	file := wheelFile(filepath.Join(wheelsFolder, WheelScope(project), ref.SHA256), ref.SizeBytes)
	if err := s.putProjectWheel(t.Context(), strings.NewReader(data), filepath.Join(s.root, file.path()), ref); err != nil {
		t.Fatal(err)
	}
	refused := errors.New("share refused the flush")
	c.flush = func(*os.Root, string) error { return refused }
	root, err := c.openShare()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	if _, err := c.saveOne(t.Context(), root, file, noPause, speed{}); !errors.Is(err, refused) {
		t.Fatalf("initial publication should fail at the flush: %v", err)
	}
	if err := c.scan(t.Context(), root, noPause); err != nil {
		t.Fatal(err)
	}
	if cold, ok := c.copies.cold(file.key()); !ok || cold.checked {
		t.Fatalf("scan should find an unchecked wheel: found %v, checked %v", ok, cold.checked)
	}
	_, readErr := c.readCopy(t.Context(), root, file, nil, false)
	if !errors.Is(readErr, refused) {
		t.Errorf("readback should report the flush refusal: %v", readErr)
	}

	s.errands.ask([]storedFile{file}, file.SizeBytes, clock.Now())
	clock.Advance(takesAtLeast)
	owners := contract.Spec{Project: project}.FileOwners()
	var refusal *contract.APIError
	if err := s.ProtectProjectWheels(t.Context(), project, owners, []contract.FileRef{ref}); !errors.As(err, &refusal) || refusal.Code != contract.CodeFileStaysHome {
		t.Fatalf("visitor should refuse the wheel without a durable share copy: %v", err)
	}
}

// A helper hands back everything it took in, and what is of no use to anyone
// holds nothing up. A queue that runs on yet another machine gets only what may
// be there, and the rest waits for the NAS or for home.
func TestEverythingIsHandedBack(t *testing.T) {
	root := t.TempDir()
	helper, err := OpenStore(root, 1)
	if err != nil {
		t.Fatal(err)
	}
	wheel := func(project, data string) contract.FileRef {
		w := refOf([]byte(data))
		if err := helper.putProjectWheel(t.Context(), strings.NewReader(data), helper.projectWheelPath(WheelScope(project), w.SHA256), w); err != nil {
			t.Fatal(err)
		}
		return w
	}
	const open, private, both, rotten = "open", "private", "private, and on the NAS", "private, and no longer good on the NAS"
	projects := []string{open, private, both, rotten}
	file, wheels := map[string]contract.FileRef{}, map[string]contract.FileRef{}
	for _, project := range projects {
		file[project], wheels[project] = store(t, helper, "a file: "+project), wheel(project, "a wheel: "+project)
	}
	unnamed, bad := store(t, helper, "nobody named it"), store(t, helper, "a damaged one")
	short, other := wheel(open, "cut short"), wheel(open, "a damaged wheel")
	if err := errors.Join(
		os.WriteFile(helper.blobPath(bad.SHA256), []byte("other bytes"), 0o600),
		os.WriteFile(helper.uploadPath(bad.SHA256), []byte("half"), 0o600),
		os.Truncate(helper.projectWheelPath(WheelScope(open), short.SHA256), 0),
		os.WriteFile(helper.projectWheelPath(WheelScope(open), other.SHA256), []byte("other bytes"), 0o600),
	); err != nil {
		t.Fatal(err)
	}

	next, c, _, _ := secondCopies(t)
	next.Visits(func(owners map[string]int) bool { return owners[open] != 0 }, func(sha, scope string) (map[string]int, error) {
		for _, project := range projects {
			if sha == file[project].SHA256 && scope == "" || scope == WheelScope(project) {
				return map[string]int{project: 1}, nil
			}
		}
		return nil, nil
	})
	for _, project := range []string{both, rotten} {
		store(t, next, "a file: "+project)
		if err := next.putProjectWheel(t.Context(), strings.NewReader("a wheel: "+project), next.projectWheelPath(WheelScope(project), wheels[project].SHA256), wheels[project]); err != nil {
			t.Fatal(err)
		}
	}
	copyAll(t, c)
	copyAll(t, c)
	for _, project := range []string{both, rotten} {
		if err := errors.Join(os.Remove(next.blobPath(file[project].SHA256)), os.Remove(next.projectWheelPath(WheelScope(project), wheels[project].SHA256))); err != nil {
			t.Fatal(err)
		}
	}
	share, err := c.open()
	if err != nil {
		t.Fatal(err)
	}
	defer share.Close()
	if err := errors.Join(
		share.WriteFile(blobPath("", file[rotten].SHA256), bytes.Repeat([]byte("x"), int(file[rotten].SizeBytes)), 0o600),
		share.WriteFile(filepath.Join(wheelsFolder, WheelScope(rotten), wheels[rotten].SHA256), nil, 0o600),
	); err != nil {
		t.Fatal(err)
	}
	there := func(s *Store, project string) (n int) {
		for _, path := range []string{s.blobPath(file[project].SHA256), s.projectWheelPath(WheelScope(project), wheels[project].SHA256)} {
			if _, err := os.Stat(path); err == nil {
				n++
			}
		}
		return n
	}
	srv := httptest.NewServer(next.Handler())
	defer srv.Close()
	err = HandBack(t.Context(), root, NewTransfer(srv.URL, "", srv.Client()))
	if err == nil || !strings.HasPrefix(err.Error(), "5 files wait") {
		t.Errorf("four private files and an unnamed one should wait: %v", err)
	}
	for project, want := range map[string][2]int{open: {0, 2}, private: {2, 0}, both: {0, 0}, rotten: {2, 0}} {
		if got := [2]int{there(helper, project), there(next, project)}; got != want {
			t.Errorf("%s: %d of 2 here and %d there, want %v", project, got[0], got[1], want)
		}
	}
	if left, _ := filepath.Glob(filepath.Join(root, "*", "*", "*")); len(left) != 5 {
		t.Errorf("left: %v", left)
	}

	home, err := OpenStore(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	srv2 := httptest.NewServer(home.Handler())
	defer srv2.Close()
	if err := HandBack(t.Context(), root, NewTransfer(srv2.URL, "", srv2.Client())); err != nil {
		t.Fatal(err)
	}
	if ok, err := home.Stat(t.Context(), unnamed); !ok || err != nil || there(home, private) != 2 {
		t.Errorf("home lacks files: %v", err)
	}
	if left, err := os.ReadDir(root); len(left) != 0 || err != nil {
		t.Errorf("still there: %v %v", left, err)
	}
}

func TestHandBackKeepsOriginalWhenUpgradedShareProofHidesCorruption(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	helper, err := OpenStore(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}
	const good, bad = "good data", "bad bytes"
	ref := store(t, helper, good)
	store(t, s, good)
	if err := os.Remove(s.blobPath(ref.SHA256)); err != nil {
		t.Fatal(err)
	}
	s.Visits(func(map[string]int) bool { return false }, func(string, string) (map[string]int, error) {
		return map[string]int{"private": 1}, nil
	})
	file := blobFile(ref)
	share := blobPath(c.path, ref.SHA256)
	writeFile(t, share, []byte(good))
	info, err := os.Stat(share)
	if err != nil {
		t.Fatal(err)
	}
	writeFile(t, c.copies.proven.path, []byte(file.key()+" "+stamp(info)+"\n"))
	if err := os.Remove(share); err != nil {
		t.Fatal(err)
	}
	writeFile(t, share, []byte(bad))
	if err := os.Chtimes(share, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	if err := scanNow(t, c); err != nil {
		t.Fatal(err)
	}
	root, err := c.openShare()
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := c.checkCopy(t.Context(), root, file, noPause); err != nil || !c.copies.get(file.key()).coldGood() {
		t.Fatalf("expected a legacy proof upgraded on matching metadata: %v", err)
	}
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var refusal *contract.APIError
	if err := HandBack(ctx, helper.root, NewTransfer(srv.URL, "", srv.Client())); !errors.As(err, &refusal) || refusal.Code != contract.CodeFileStaysHome {
		t.Errorf("hand-back should refuse a corrupt share copy: %v", err)
	}
	if contents, err := os.ReadFile(helper.blobPath(ref.SHA256)); err != nil || string(contents) != good {
		t.Fatalf("original did not survive hand-back: %q, %v", contents, err)
	}
}

func TestCanceledCopyErrandReturnsToIdle(t *testing.T) {
	s, c, _, clock := coldFixture(t)
	ref := blobFile(refOf([]byte("copy to a second store")))
	r := s.errands
	now := clock.Now()
	r.ask([]storedFile{ref}, ref.SizeBytes, now)
	r.look([]storedFile{ref}, []standing{alone}, []fileCopies{{hot: true}}, time.Minute, now, now)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c.runErrands(ctx, func() bool {
		cancel()
		return true
	})
	if r.has(ref) {
		t.Fatal("canceled runner left its copy marked in progress")
	}
}
