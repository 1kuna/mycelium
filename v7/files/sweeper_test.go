package files

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func TestCopyAdmissionsReserveSharedVolumeHeadroom(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper()
	s.(*sweeper).disk = func(string) (uint64, uint64, error) { return 46 * gib, 1000 * gib, nil }
	var wg sync.WaitGroup
	admitted := make(chan func(), 2)
	for i := range 2 {
		wg.Go(func() {
			write := contract.DiskWrite{Path: filepath.Join(volume, strconv.Itoa(i)), Bytes: 4 * gib}
			reservation, err := s.Reserve(t.Context(), write)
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
	(<-admitted)()
	reservation, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(volume, "next"), Bytes: 4 * gib})
	if err != nil {
		t.Fatal(err)
	}
	reservation()
}

func TestReservationCreditsPreallocatedBytes(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper().(*sweeper)
	free := uint64(40*gib + 8*mib)
	s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
	stage := filepath.Join(volume, "staging")
	build, err := s.Reserve(t.Context(), contract.DiskWrite{Path: stage, Bytes: 4 * mib})
	if err != nil {
		t.Fatal(err)
	}
	defer build()

	if err := os.WriteFile(stage, make([]byte, 2*mib), 0600); err != nil {
		t.Fatal(err)
	}
	free -= 2 * mib
	copy, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(volume, "copy"), Bytes: 2 * mib})
	if err != nil {
		t.Fatalf("preallocated staging was double counted: %v", err)
	}
	defer copy()
	if err := s.Need(t.Context(), volume, 3*mib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("pending writes should still hold 4 MiB: %v", err)
	}

	build()
	build()
	if err := s.Need(t.Context(), volume, 5*mib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("releasing the build should leave the copy's hold: %v", err)
	}
	copy()
	if err := s.Need(t.Context(), volume, 6*mib); err != nil {
		t.Fatalf("releasing both holds should leave all 6 MiB of free headroom: %v", err)
	}
}

func TestReservationCreditsAnInProgressPublication(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper().(*sweeper)
	const budget = 96 * mib
	free := uint64(40*gib + 256*mib)
	s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
	stage := filepath.Join(volume, "staging")
	publish := filepath.Join(volume, "publish")
	build, err := s.Reserve(t.Context(),
		contract.DiskWrite{Path: stage, Bytes: budget},
		contract.DiskWrite{Path: publish, Bytes: budget})
	if err != nil {
		t.Fatal(err)
	}
	defer build()
	if err := os.WriteFile(stage, make([]byte, budget), 0600); err != nil {
		t.Fatal(err)
	}
	free -= budget
	source := observedPublication{
		FS: fstest.MapFS{"payload": {Data: make([]byte, 64*mib)}},
		midCopy: func() {
			free -= 32 * mib
			// A write that leaves 80 MiB fits beside the pending 64 MiB.
			if err := s.Need(t.Context(), volume, free-40*gib-80*mib); err != nil {
				t.Fatalf("competing admission with room for the rest of publication: %v", err)
			}
			if err := s.Need(t.Context(), volume, free-40*gib-48*mib); !errors.Is(err, ErrNoRoom) {
				t.Fatalf("competing admission should leave room to finish publication: %v", err)
			}
		},
	}
	if err := localfs.CopyDiskTree(publish, source); err != nil {
		t.Fatal(err)
	}
	if free != 40*gib+128*mib {
		t.Fatal("publication did not check admission mid-copy")
	}
}

type observedPublication struct {
	fs.FS
	midCopy func()
}

func (s observedPublication) Open(name string) (fs.File, error) {
	f, err := s.FS.Open(name)
	if err != nil || name != "payload" {
		return f, err
	}
	return &observedPublicationFile{File: f, midCopy: s.midCopy}, nil
}

type observedPublicationFile struct {
	fs.File
	read    int
	midCopy func()
}

func (f *observedPublicationFile) Read(b []byte) (int, error) {
	const halfway = 32 * mib
	if f.read == halfway {
		f.midCopy()
	}
	if f.read < halfway {
		b = b[:min(len(b), halfway-f.read)]
	}
	n, err := f.File.Read(b)
	f.read += n
	return n, err
}

func TestReservationRejectsOverlappingTargets(t *testing.T) {
	s := NewSweeper().(*sweeper)
	s.disk = func(string) (uint64, uint64, error) { return 48 * gib, 1000 * gib, nil }
	dir := filepath.Join(t.TempDir(), "publish")
	release, err := s.Reserve(t.Context(), contract.DiskWrite{Path: dir, Bytes: mib})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	if _, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(dir, "payload"), Bytes: mib}); !errors.Is(err, errReservationOverlap) {
		t.Fatalf("overlapping hold could credit the same file twice: %v", err)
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
