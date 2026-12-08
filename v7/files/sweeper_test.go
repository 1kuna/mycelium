package files

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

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
		{Key: "prod", Volume: vol, Bytes: gb, NeededBy: "production", LastUsed: at(1)},
		{Key: "exp", Volume: vol, Bytes: gb, NeededBy: "experiment", LastUsed: at(1)},
		{Key: "old-fail", Volume: vol, Bytes: gb, Failure: true, LastUsed: at(2)},
		{Key: "new-fail", Volume: vol, Bytes: gb, Failure: true, LastUsed: at(5)},
		{Key: "idle-new", Volume: vol, Bytes: gb, LastUsed: at(9)},
		{Key: "idle-old", Volume: vol, Bytes: gb, LastUsed: at(3)},
		{Key: "live", Volume: vol, Bytes: 100 * gb, InUse: true},
	}}
	s := NewSweeper(contract.NewFakeClock(time.Now())).(*sweeper)
	s.Register(cache)
	total := uint64(1000) * gb // floor 40 GiB
	s.disk = func(string) (uint64, uint64, error) { return 40*gb + freed, total, nil }

	if err := s.Need(context.Background(), vol+"/not-yet", 0); err != nil || len(cache.removed) != 0 {
		t.Fatalf("the floor holds: removed %v, %v", cache.removed, err)
	}
	if err := s.Need(context.Background(), vol, 5*gb); err != nil {
		t.Fatal(err)
	}
	want := []string{"idle-old", "idle-new", "old-fail", "new-fail", "exp"}
	if !reflect.DeepEqual(cache.removed, want) {
		t.Fatalf("removed %v, want %v", cache.removed, want)
	}
	err := s.Need(context.Background(), vol, 10*gb)
	if !errors.Is(err, ErrNoRoom) || causeCode(t, err).Class != "storage_full" {
		t.Fatalf("beyond every rebuildable entry: %v", err)
	}
	if cache.removed[len(cache.removed)-1] != "prod" || len(cache.entries) != 1 || cache.entries[0].Key != "live" {
		t.Fatalf("production last, live never: %v", cache.entries)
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
