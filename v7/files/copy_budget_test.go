package files

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type advancingCopyClock struct{ *contract.FakeClock }

func (c advancingCopyClock) After(delay time.Duration) <-chan time.Time {
	c.Advance(delay)
	return c.FakeClock.After(0)
}

func TestNASCopyBudgetSharesRateWithoutAccumulatingCredit(t *testing.T) {
	clock := advancingCopyClock{contract.NewFakeClock(time.Unix(0, 0))}
	budget := NewNASCopyBudget(1000, clock)
	a := budget.reader(t.Context(), strings.NewReader(strings.Repeat("a", 100)))
	b := budget.reader(t.Context(), strings.NewReader(strings.Repeat("b", 100)))
	buf := make([]byte, 128)
	checkRead := func(r io.Reader, wantByte byte, wantAt time.Time) {
		t.Helper()
		n, err := r.Read(buf)
		if err != nil || n != 10 || buf[0] != wantByte || !clock.Now().Equal(wantAt) {
			t.Fatalf("read %d bytes starting with %q at %v, err %v; want 10 bytes of %q at %v",
				n, buf[0], clock.Now(), err, wantByte, wantAt)
		}
	}
	start := clock.Now()
	checkRead(a, 'a', start)
	checkRead(b, 'b', start.Add(10*time.Millisecond))
	clock.Advance(time.Minute)
	resume := clock.Now()
	checkRead(a, 'a', resume)
	checkRead(b, 'b', resume.Add(10*time.Millisecond))
}

type copyWaitClock struct {
	*contract.FakeClock
	waiting chan struct{}
}

func (c copyWaitClock) After(d time.Duration) <-chan time.Time {
	ch := c.FakeClock.After(d)
	c.waiting <- struct{}{}
	return ch
}

func TestNASCopyBudgetCancellationDoesNotSpendARead(t *testing.T) {
	clock := copyWaitClock{contract.NewFakeClock(time.Unix(0, 0)), make(chan struct{}, 1)}
	budget := NewNASCopyBudget(1000, clock)
	buf := make([]byte, 10)
	if _, err := budget.reader(t.Context(), strings.NewReader("0123456789")).Read(buf); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	src := strings.NewReader("untouched")
	result := make(chan error, 1)
	go func() {
		_, err := budget.reader(ctx, src).Read(buf)
		result <- err
	}()
	select {
	case <-clock.waiting:
	case <-time.After(3 * time.Second):
		t.Fatal("second stream did not wait for the shared budget")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || src.Len() != len("untouched") {
			t.Fatalf("paced read = %v, %d bytes left", err, src.Len())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("paced read did not wake on cancellation")
	}
}

func TestColdTierPauseStopsPreparingCopy(t *testing.T) {
	s, c, index, clock := coldFixture(t)
	c.budget = NewNASCopyBudget(1000, advancingCopyClock{clock})
	ref := putHot(t, s, index, strings.Repeat("contents", 12))
	forceCold(s)
	start := clock.Now()
	n, _, err := c.demote(t.Context(), func() bool { return clock.Now().After(start) })
	if n != 0 || err != nil || !clock.Now().Equal(start.Add(10*time.Millisecond)) {
		t.Fatalf("paused demotion = %d, %v at %v", n, err, clock.Now())
	}
	assertHot(t, s, ref, true)
	for _, path := range []string{blobPath(c.path, ref.SHA256), filepath.Join(c.path, "tmp", "cold-tier.partial")} {
		if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("paused copy left %s: %v", path, err)
		}
	}
	runCold(t, c, 0)
	clock.Advance(coldMinAge)
	runCold(t, c, 1)
	assertHot(t, s, ref, false)
}

func TestStorageOffCancelsPacedWrite(t *testing.T) {
	trial, err := NewStorageTrial(t.TempDir(), "three", []string{"a", "b", "c"})
	if err != nil {
		t.Fatal(err)
	}
	defer trial.Close()
	clock := copyWaitClock{contract.NewFakeClock(time.Unix(0, 0)), make(chan struct{}, 1)}
	trial.budget = NewNASCopyBudget(1000, clock)
	store, err := OpenStore(t.TempDir(), 0, WithStorageTrial(trial))
	if err != nil {
		t.Fatal(err)
	}
	body := strings.Repeat("payload", 10)
	ref := refOf([]byte(body))
	done := make(chan error, 1)
	go func() { done <- store.Put(t.Context(), bytesReader(body), ref) }()
	select {
	case <-clock.waiting:
	case <-time.After(3 * time.Second):
		t.Fatal("writer never reached the paced second read")
	}
	if err := trial.SetOnline("a", false); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("accepted a fenced write")
		}
	case <-time.After(time.Second):
		t.Fatal("Off did not cancel the waiting copy")
	}
	if ok, err := store.Stat(t.Context(), ref); ok || err != nil {
		t.Fatalf("unpublished bytes visible: %v %v", ok, err)
	}
	trial.budget = NewNASCopyBudget(1000, advancingCopyClock{clock.FakeClock})
	if err := store.Put(t.Context(), bytesReader(body), ref); err != nil {
		t.Fatal(err)
	}
	readBlob(t, store, ref, body)
}
