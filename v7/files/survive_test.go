package files

import (
	"context"
	"errors"
	"os"
	"slices"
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
