package files

import (
	"context"
	"errors"
	"io"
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
	clock.Advance(shareStalled)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestAShareThatIsAwayHoldsNothingUp(t *testing.T) {
	s, c, _, _ := secondCopies(t)
	s.RequireSecondCopies()
	c.open = func() (*os.Root, error) { return nil, unavailable() }
	go c.Run(t.Context(), noPause)
	start := time.Now()
	if err := s.Protect(t.Context(), owned("open", store(t, s, "a result"))); err != nil {
		t.Fatal(err)
	}
	if took := time.Since(start); took > protectWait/2 {
		t.Fatalf("took %s", took)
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
	for range askedCopiers {
		go c.serveAsked(t.Context(), paused)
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
			clock.Advance(shareStalled - time.Second)
			if _, err := turn.writer(io.Discard).Write([]byte("x")); err != nil {
				return err
			}
			if safe, coming := c.outlives(blobFile(ref)); safe || !coming {
				t.Errorf("safe %v, coming %v while it is read", safe, coming)
			}
		}
		return nil
	}
	go c.serveAsked(t.Context(), noPause)
	if err := s.Protect(t.Context(), owned("open", ref)); err != nil {
		t.Fatal(err)
	}
	if !c.copies.get(ref.SHA256).coldGood() {
		t.Fatal("went ahead before the copy was read back")
	}
}

func TestAWaitThatWasGivenUpStartsAnew(t *testing.T) {
	f := newFleet(t)
	f.join("other", lent, false)
	f.settle(nil)
	x := f.q.store.index
	ref := f.publish("other", pattern(100))
	coming := func(after time.Duration) bool {
		f.now = f.now.Add(after)
		x.mu.Lock()
		for _, h := range x.machines {
			h.reported = f.now
		}
		x.mu.Unlock()
		_, coming := x.outlives(ref)
		return coming
	}
	coming(0)
	if !coming(keeperWait + time.Second) {
		t.Fatal("a new decision paid for the time an abandoned one waited")
	}
	for range keeperWait / (30 * time.Second) {
		coming(30 * time.Second)
	}
	if coming(time.Second) {
		t.Fatal("a machine that never finishes held the decision up for good")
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
	go c.serveAsked(t.Context(), noPause)
	if err := s.ProtectProjectWheels(t.Context(), "p", []contract.FileRef{ref}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(c.path, wheelsFolder, wheelScope("p"), ref.SHA256)); err != nil || string(got) != data {
		t.Fatalf("the share has %q, %v", got, err)
	}
}

// Files from before owners were recorded keep getting second copies, where
// every project's rule allows them. An upload nothing named yet waits.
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
	s.index.onShare = func(sha string, _ int64) bool { return onShare && sha == plain.SHA256 }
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
