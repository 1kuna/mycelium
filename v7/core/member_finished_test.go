package core

import (
	"errors"
	"testing"
	"time"

	"mycelium/v7/internal/paged"
)

type askedClock struct {
	asked chan struct{}
	fire  chan time.Time
}

func (askedClock) Now() time.Time { return time.Time{} }
func (c askedClock) After(time.Duration) <-chan time.Time {
	c.asked <- struct{}{}
	return c.fire
}

// A store that turns the first build away must not leave the member
// without its finished-job index for the rest of its life.
func TestPrimeRetriesBusyStore(t *testing.T) {
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	ctx := t.Context()
	clock := askedClock{asked: make(chan struct{}), fire: make(chan time.Time)}
	done := make(chan error, 1)
	// Hold every bulk read slot, then let the build find them taken.
	var hold func() error
	hold = func() error {
		err := e.data.Read(ctx, func(*paged.View) error { return hold() })
		if !errors.Is(err, paged.ErrBusy) {
			return err
		}
		go func() { done <- e.prime(ctx, clock) }()
		select {
		case <-clock.asked:
			return nil
		case err := <-done:
			return errors.Join(errors.New("build gave up"), err)
		}
	}
	if err := hold(); err != nil {
		t.Fatal(err)
	}
	clock.fire <- time.Time{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if built, _ := e.finished.upTo(^uint64(0), func(*finishedState) error { return nil }); !built {
		t.Fatal("finished-job index not built")
	}
}
