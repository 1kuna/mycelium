package files

import (
	"context"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

func reserveAndRelease(s contract.Sweeper, ctx context.Context, volume string, bytes uint64) error {
	r, err := s.Reserve(ctx, volume, bytes)
	if r != nil {
		r.Release()
	}
	return err
}

func TestDiskAdmissionWaitsForCopyReservation(t *testing.T) {
	for _, waiter := range []string{"copy", "staging"} {
		t.Run(waiter, func(t *testing.T) {
			volume := t.TempDir()
			synctest.Test(t, func(t *testing.T) {
				s := NewSweeper().(*sweeper)
				free := uint64(58 * gib)
				s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
				first, err := s.Reserve(t.Context(), volume, 10*gib)
				if err != nil {
					t.Fatal(err)
				}
				defer first.Release()
				free -= 8 * gib // the first copy is still writing

				done := make(chan error, 1)
				go func() {
					if waiter == "staging" {
						done <- reserveAndRelease(s, t.Context(), volume, 6*gib)
						return
					}
					second, err := s.Reserve(t.Context(), volume, 6*gib)
					if second != nil {
						second.Release()
					}
					done <- err
				}()
				synctest.Wait()
				select {
				case err := <-done:
					t.Fatalf("admission returned while the first copy was in flight: %v", err)
				default:
				}

				free -= 2 * gib
				first.Release()
				if err := <-done; err != nil {
					t.Fatalf("request fits after the copy finishes: %v", err)
				}
			})
		})
	}
}

func TestDiskAdmissionRefusesWhenCopySettlesWithoutEnoughSpace(t *testing.T) {
	volume := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := NewSweeper().(*sweeper)
		free := uint64(50 * gib)
		s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
		copy, err := s.Reserve(t.Context(), volume, 6*gib)
		if err != nil {
			t.Fatal(err)
		}
		defer copy.Release()
		done := make(chan error, 1)
		go func() { done <- reserveAndRelease(s, t.Context(), volume, 6*gib) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("admission returned before sampling the finished copy: %v", err)
		default:
		}

		free -= 6 * gib
		copy.Release()
		if err := <-done; !errors.Is(err, ErrNoRoom) || causeCode(t, err).Class != "storage_full" {
			t.Fatalf("6 GiB cannot fit with 4 GiB above the floor: %v", err)
		}
	})
}

func TestDiskAdmissionResumesWhenCancelledCopyReleasesReservation(t *testing.T) {
	volume := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := NewSweeper().(*sweeper)
		s.disk = func(string) (uint64, uint64, error) { return 50 * gib, 1000 * gib, nil }
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		acquired := make(chan error, 1)
		go func() {
			copy, err := s.Reserve(ctx, volume, 10*gib)
			if copy != nil {
				defer copy.Release()
			}
			acquired <- err
			<-ctx.Done() // the owner abandons its copy
		}()
		if err := <-acquired; err != nil {
			t.Fatal(err)
		}
		waitCtx, stopWaiting := context.WithCancel(t.Context())
		defer stopWaiting()
		waiting, done := make(chan error, 1), make(chan error, 1)
		go func() { waiting <- reserveAndRelease(s, waitCtx, volume, gib) }()
		go func() { done <- reserveAndRelease(s, t.Context(), volume, 10*gib) }()
		synctest.Wait()
		stopWaiting()
		if err := <-waiting; !errors.Is(err, context.Canceled) {
			t.Errorf("cancelling a blocked admission returned %v", err)
		}
		select {
		case err := <-done:
			t.Fatalf("admission returned while the cancelled copy was still held: %v", err)
		default:
		}

		cancel()
		if err := <-done; err != nil {
			t.Fatalf("cancelled copy should give back the full reservation: %v", err)
		}
	})
}

// shelf is an Evictable whose removals free bytes on a fake disk.
type shelf struct {
	entries []contract.CacheEntry
	freed   *uint64
	removed []string
}

func (s *shelf) Entries() []contract.CacheEntry { return s.entries }
func (s *shelf) Remove(_ context.Context, key string) error {
	for i, e := range s.entries {
		if e.Key == key {
			*s.freed += e.Bytes
			s.removed = append(s.removed, key)
			s.entries = append(s.entries[:i], s.entries[i+1:]...)
			return nil
		}
	}
	return errors.New("unknown")
}

func TestSweepFreesByTheOneDiskRule(t *testing.T) {
	vol := t.TempDir()
	var freed uint64
	at := func(h int) time.Time { return time.Unix(0, 0).Add(time.Duration(h) * time.Hour) }
	gb := uint64(gib)
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "prod", Volume: vol, Bytes: gb, LastUsed: at(1)},
		{Key: "exp", Volume: vol, Bytes: gb, LastUsed: at(1)},
		{Key: "old-fail", Volume: vol, Bytes: gb, Failure: true, LastUsed: at(2)},
		{Key: "new-fail", Volume: vol, Bytes: gb, Failure: true, LastUsed: at(5)},
		{Key: "idle-new", Volume: vol, Bytes: gb, LastUsed: at(9)},
		{Key: "idle-old", Volume: vol, Bytes: gb, LastUsed: at(3)},
		{Key: "live", Volume: vol, Bytes: 100 * gb, InUse: true},
	}}
	s := NewSweeper().(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"prod": "production", "exp": "experiment"})
	total := uint64(1000) * gb // floor 40 GiB
	s.disk = func(string) (uint64, uint64, error) { return 40*gb + freed, total, nil }

	if err := reserveAndRelease(s, context.Background(), vol+"/not-yet", 0); err != nil || len(cache.removed) != 0 {
		t.Fatalf("the floor holds: removed %v, %v", cache.removed, err)
	}
	if err := reserveAndRelease(s, context.Background(), vol, 4*gb); err != nil {
		t.Fatal(err)
	}
	want := []string{"idle-old", "idle-new", "old-fail", "new-fail"}
	if !reflect.DeepEqual(cache.removed, want) {
		t.Fatalf("removed %v, want %v", cache.removed, want)
	}
	err := reserveAndRelease(s, context.Background(), vol, 10*gb)
	if !errors.Is(err, ErrNoRoom) || causeCode(t, err).Class != "storage_full" {
		t.Fatalf("beyond every rebuildable entry: %v", err)
	}
	if len(cache.entries) != 3 {
		t.Fatalf("lost a production, queued or running entry: %v", cache.entries)
	}
}

func TestFloorMatchesTheHelper(t *testing.T) {
	for _, c := range []struct{ total, floor uint64 }{
		{2000 * gib, 40 * gib},
		{100 * gib, 25 * gib},
		{1 * gib, 256 * mib},
		{10000 * gib, 100 * gib},
	} {
		if got := Floor(c.total); got != c.floor {
			t.Errorf("Floor(%d) = %d, want %d", c.total, got, c.floor)
		}
	}
}

func TestSweepUnderFloorKeepsQueuedAndProductionEntries(t *testing.T) {
	vol := t.TempDir()
	var freed uint64
	gb := uint64(gib)
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "queued-input", Volume: vol, Bytes: 8 * gb},
		{Key: "running-input", Volume: vol, Bytes: 8 * gb, InUse: true},
		{Key: "production-environment", Volume: vol, Bytes: 8 * gb},
		{Key: "idle-input", Volume: vol, Bytes: 3 * gb},
		{Key: "idle-environment", Volume: vol, Bytes: 2 * gb},
	}}
	s := NewSweeper().(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"queued-input": "experiment", "production-environment": "production"})
	s.disk = func(string) (uint64, uint64, error) { return 36*gb + freed, 1000 * gb, nil }
	if err := reserveAndRelease(s, context.Background(), vol, gb); err != nil || freed != 5*gb {
		t.Fatalf("could not stage after reclaiming idle entries: %v, removed %v", err, cache.removed)
	}
	if err := reserveAndRelease(s, context.Background(), vol, 2*gb); !errors.Is(err, ErrNoRoom) || freed != 5*gb {
		t.Fatalf("reclaimed held entries: %v, removed %v", err, cache.removed)
	}
}

func TestCacheTrimRestoresHeadroomAndOperatorCanReclaimTheRest(t *testing.T) {
	vol := t.TempDir()
	gb := uint64(gib)
	var freed uint64
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "queued", Volume: vol, Bytes: 50 * gb},
		{Key: "production", Volume: vol, Bytes: 50 * gb},
		{Key: "running", Volume: vol, Bytes: 50 * gb, InUse: true},
		{Key: "idle-input", Volume: vol, Bytes: 20 * gb},
		{Key: "idle-environment", Volume: vol, Bytes: 30 * gb, LastUsed: time.Unix(1, 0)},
	}}
	s := NewSweeper().(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"queued": "experiment", "production": "production"})
	s.disk = func(string) (uint64, uint64, error) { return 135*gb + freed, 915 * gb, nil }
	if err := s.Trim(context.Background(), vol, false); err != nil || freed != 20*gb {
		t.Fatalf("headroom trim removed %v: %v", cache.removed, err)
	}
	if err := s.Trim(context.Background(), vol, true); err != nil || freed != 50*gb {
		t.Fatalf("operator trim removed %v: %v", cache.removed, err)
	}
	if len(cache.entries) != 3 {
		t.Fatalf("lost a held entry: %v", cache.entries)
	}
}

func TestUnboundedPrewarmYieldsDiskToAnExactWriter(t *testing.T) {
	volume := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := NewSweeper().(*sweeper)
		free := uint64(50 * gib)
		s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
		background, err := s.ReserveBuild(t.Context(), volume, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		defer background.Release()
		finished := make(chan error, 1)
		go func() { finished <- reserveAndRelease(s, t.Context(), volume, 6*gib) }()
		synctest.Wait()
		if background.Context().Err() == nil {
			t.Fatal("optional builder did not yield to foreground disk demand")
		}
		select {
		case err := <-finished:
			t.Fatalf("foreground writer entered before background cleanup: %v", err)
		default:
		}

		free -= 2 * gib // bytes the build retained in its verified cache
		background.Release()
		if err := <-finished; err != nil {
			t.Fatalf("copy fits after background cleanup: %v", err)
		}
	})
}

func TestGrowingBuildRetainsDiskLeaseUntilCleanup(t *testing.T) {
	volume := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		s := NewSweeper().(*sweeper)
		var free atomic.Uint64
		free.Store(50 * gib)
		s.disk = func(string) (uint64, uint64, error) { return free.Load(), 1000 * gib, nil }
		build, err := s.ReserveBuild(t.Context(), volume, 0, false)
		if err != nil {
			t.Fatal(err)
		}
		defer build.Release()
		free.Store(39 * gib)
		<-build.Context().Done()
		if err := context.Cause(build.Context()); !errors.Is(err, ErrNoRoom) {
			t.Fatalf("a growing build should stop at disk pressure: %v", err)
		}
		free.Store(50 * gib)
		demand := make(chan error, 1)
		go func() { demand <- reserveAndRelease(s, t.Context(), volume, 6*gib) }()
		synctest.Wait()
		select {
		case err := <-demand:
			t.Fatalf("disk lease was released before the build cleaned up: %v", err)
		default:
		}
		build.Release()
		if err := <-demand; err != nil {
			t.Fatal(err)
		}
	})
}
