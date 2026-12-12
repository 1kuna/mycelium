package files

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestCopyAdmissionsReserveSharedVolumeHeadroom(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper()
	s.(*sweeper).disk = func(string) (uint64, uint64, error) { return 46 * gib, 1000 * gib, nil }
	var wg sync.WaitGroup
	admitted := make(chan contract.DiskReservation, 2)
	for range 2 {
		wg.Go(func() {
			reservation, err := s.Reserve(t.Context(), volume, 4*gib)
			if err == nil {
				admitted <- reservation
			} else if !errors.Is(err, ErrNoRoom) {
				t.Errorf("unexpected admission error: %v", err)
			}
		})
	}
	wg.Wait()
	if n := len(admitted); n != 1 {
		t.Fatalf("%d concurrent copies admitted against 6 GiB of headroom", n)
	}
	if err := s.Need(t.Context(), volume, 3*gib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("non-copy demand ignored the reservation: %v", err)
	}
	(<-admitted).Release()
	reservation, err := s.Reserve(t.Context(), volume, 4*gib)
	if err != nil {
		t.Fatal(err)
	}
	reservation.Release()
}

func TestReservationCreditsPreallocatedBytes(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper().(*sweeper)
	free := uint64(48 * gib)
	s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
	build, err := s.Reserve(t.Context(), volume, 4*gib)
	if err != nil {
		t.Fatal(err)
	}
	defer build.Release()

	free -= 2 * gib
	build.AccountAllocated(2 * gib)
	build.AccountAllocated(2 * gib) // reports are cumulative
	copy, err := s.Reserve(t.Context(), volume, 2*gib)
	if err != nil {
		t.Fatalf("preallocated staging was double counted: %v", err)
	}
	defer copy.Release()
	if err := s.Need(t.Context(), volume, 3*gib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("pending writes should still hold 4 GiB: %v", err)
	}

	build.Release()
	build.AccountAllocated(0)
	build.Release()
	if err := s.Need(t.Context(), volume, 5*gib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("releasing the build should leave the copy's hold: %v", err)
	}
	copy.Release()
	if err := s.Need(t.Context(), volume, 6*gib); err != nil {
		t.Fatalf("releasing both holds should leave all 6 GiB of free headroom: %v", err)
	}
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

	if err := s.Need(context.Background(), vol+"/not-yet", 0); err != nil || len(cache.removed) != 0 {
		t.Fatalf("the floor holds: removed %v, %v", cache.removed, err)
	}
	if err := s.Need(context.Background(), vol, 4*gb); err != nil {
		t.Fatal(err)
	}
	want := []string{"idle-old", "idle-new", "old-fail", "new-fail"}
	if !reflect.DeepEqual(cache.removed, want) {
		t.Fatalf("removed %v, want %v", cache.removed, want)
	}
	err := s.Need(context.Background(), vol, 10*gb)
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
	if err := s.Need(context.Background(), vol, gb); err != nil || freed != 5*gb {
		t.Fatalf("could not stage after reclaiming idle entries: %v, removed %v", err, cache.removed)
	}
	if err := s.Need(context.Background(), vol, 2*gb); !errors.Is(err, ErrNoRoom) || freed != 5*gb {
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
