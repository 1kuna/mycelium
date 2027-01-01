package files

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func TestCopyAdmissionsReserveSharedVolumeHeadroom(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper(0)
	s.(*sweeper).disk = func(string) (uint64, uint64, error) { return Floor(1000*gib) + 6*gib, 1000 * gib, nil }
	var wg sync.WaitGroup
	admitted := make(chan contract.DiskReservation, 2)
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
	if err := CheckHeadroom(t.Context(), s, volume, 3*gib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("non-copy demand ignored the reservation: %v", err)
	}
	(<-admitted).Release()
	reservation, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(volume, "next"), Bytes: 4 * gib})
	if err != nil {
		t.Fatal(err)
	}
	reservation.Release()
}

func TestReservationDoesNotSpendSpaceFreedByPendingWrite(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper(0).(*sweeper)
	free := uint64(50e9 + 12*mib)
	s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
	path := filepath.Join(volume, "publication")
	hold, err := s.Reserve(t.Context(), contract.DiskWrite{Path: path, Bytes: 8 * mib})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	if err := os.WriteFile(path, make([]byte, 8*mib), 0600); err != nil {
		t.Fatal(err)
	}
	// Simulate a pending writer replacing its file as free space is sampled.
	// An allocation scan taken before this sample still sees the old blocks.
	s.disk = func(string) (uint64, uint64, error) {
		return free, 1000 * gib, os.Truncate(path, 0)
	}
	next, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(volume, "competing"), Bytes: 8 * mib})
	if err == nil {
		next.Release()
	}
	if !errors.Is(err, ErrNoRoom) {
		t.Fatalf("12 MiB of headroom admitted two 8 MiB holds: %v", err)
	}
}

func TestReservationReleasesOnlyCompletedPreallocation(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper(0).(*sweeper)
	free := uint64(50e9 + 20*mib)
	s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
	backing := filepath.Join(volume, "backing")
	hold, err := s.Reserve(t.Context(),
		contract.DiskWrite{Path: backing, Bytes: 8 * mib},
		contract.DiskWrite{Path: filepath.Join(volume, "publication"), Bytes: 8 * mib})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	if _, err := hold.Allocate(backing, 8*mib, func() (bool, error) {
		free -= 8 * mib
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	id, err := localfs.Volume(volume)
	if err != nil {
		t.Fatal(err)
	}
	volumes := []contract.DiskVolume{{ID: id, Roots: []string{volume}}, {ID: "other", Roots: []string{volume}}}
	paired := SampleWrites(s, volumes)
	if paired[0].WritesUnpaired || paired[0].FreeBytes != free || len(paired[0].Writes) != 1 ||
		paired[0].Writes[0].Peak != 16*mib || paired[0].Writes[0].Remaining != 8*mib ||
		!paired[1].WritesUnpaired || len(paired[1].Writes) != 0 {
		t.Fatalf("preallocation and free space came from different receipts: %+v", paired)
	}
	if err := CheckHeadroom(t.Context(), s, volume, 4*mib); err != nil {
		t.Fatalf("completed allocation still counted against the hold: %v", err)
	}
	if err := CheckHeadroom(t.Context(), s, volume, 5*mib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("pending publication lost its hold: %v", err)
	}
	hold.Release()
	if settled := SampleWrites(s, volumes)[0]; len(settled.Writes) != 0 || settled.FreeBytes != free || settled.WritesUnpaired {
		t.Fatalf("last release lost its paired free reading: %+v", settled)
	}
	if err := CheckHeadroom(t.Context(), s, volume, 12*mib); err != nil {
		t.Fatalf("cleanup did not release the remaining hold: %v", err)
	}
}

func TestCacheCountDoesNotLoseConcurrentPublication(t *testing.T) {
	root := t.TempDir()
	s := NewSweeper(4 * gib).(*sweeper)
	s.disk = func(string) (uint64, uint64, error) { return 500 * gib, 1000 * gib, nil }
	publish := filepath.Join(root, "publish")
	dst := filepath.Join(root, "image")
	hold, err := s.Reserve(WithWriteContent(t.Context(), "env/image"),
		contract.DiskWrite{Path: filepath.Join(root, "stage"), Bytes: gib},
		contract.DiskWrite{Path: publish, Bytes: gib})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	if err := os.Mkdir(publish, 0700); err != nil {
		t.Fatal(err)
	}
	scanned, resume := make(chan struct{}), make(chan struct{})
	const stored = 768 * mib
	var first sync.Once
	cache := scanShelf{entries: func() []contract.CacheEntry {
		_, err := os.Stat(dst)
		first.Do(func() {
			close(scanned)
			<-resume
		})
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return []contract.CacheEntry{{Key: "image", Volume: root, Bytes: stored}}
	}}
	count := make(chan []candidate, 1)
	go func() { count <- s.count([]contract.Evictable{cache}) }()
	<-scanned
	err = PublishWithStagingHold(hold, gib, gib/2, stored, func() error { return os.Rename(publish, dst) })
	close(resume)
	if entries := <-count; err != nil || len(entries) != 1 {
		t.Fatalf("recount missed the published entry: entries=%d err=%v", len(entries), err)
	}
	if s.stored != stored {
		t.Fatalf("published image charged %d bytes, want %d", s.stored, stored)
	}
	receipt := hold.(*heldDiskReservation).reservation.receipt
	if receipt.Peak != gib || receipt.Remaining != gib/2 || receipt.Content != "" {
		t.Fatalf("hold still includes publication: %+v", receipt)
	}
}

type scanShelf struct {
	contract.Evictable
	entries func() []contract.CacheEntry
}

func (s scanShelf) Entries() []contract.CacheEntry { return s.entries() }

func TestSampleWritesSeparatesPrivateCopies(t *testing.T) {
	root := t.TempDir()
	id, err := localfs.Volume(root)
	if err != nil {
		t.Fatal(err)
	}
	s := NewSweeper(0).(*sweeper)
	s.disk = func(string) (uint64, uint64, error) { return 48 * gib, 1000 * gib, nil }
	volumes := []contract.DiskVolume{{ID: id, Roots: []string{root}}}
	for i := 1; i <= 2; i++ {
		ctx := WithWriteOwner(t.Context(), contract.AttemptRef{Job: "job", Attempt: i})
		h, err := s.Need(ctx, root, mib)
		if err != nil {
			t.Fatal(err)
		}
		defer h.Release()
	}
	rows := SampleWrites(s, volumes)[0].Writes
	if len(rows) != 2 || rows[0].ID >= rows[1].ID || rows[0].Owner.Attempt != 1 || rows[1].Owner.Attempt != 2 ||
		rows[0].Content != "" || rows[1].Content != "" || rows[0].Remaining+rows[1].Remaining != 2*mib {
		t.Fatalf("private copies collapsed: %+v", rows)
	}
}

func TestAllocationAndAdmissionShareOneHandoff(t *testing.T) {
	volume := t.TempDir()
	path := filepath.Join(volume, "backing")
	s := NewSweeper(0).(*sweeper)
	free := uint64(50e9 + 12*mib)
	s.disk = func(string) (uint64, uint64, error) { return free, 1000 * gib, nil }
	hold, err := s.Reserve(t.Context(), contract.DiskWrite{Path: path, Bytes: 8 * mib})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	result := make(chan error, 1)
	_, err = hold.Allocate(path, 8*mib, func() (bool, error) {
		free -= 8 * mib
		// An admission must never sample between the syscall and the hold adjustment.
		if s.spaceMu.TryLock() {
			s.spaceMu.Unlock()
			t.Error("admission could sample an allocation while it was still reserved")
		}
		go func() { result <- CheckHeadroom(t.Context(), s, volume, 4*mib) }()
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := <-result; err != nil {
		t.Fatalf("physical allocation was counted twice: %v", err)
	}
}

func TestInputDownloadHoldsBytesThroughFailure(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper(0).(*sweeper)
	s.disk = func(string) (uint64, uint64, error) { return 50e9 + 12*mib, 1000 * gib, nil }
	stager := NewStager(volume, "", nil, s)
	ref := contract.FileRef{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 8 * mib}
	dir := t.TempDir()
	failure := errors.New("interrupted download")
	_, _, err := stager.file(t.Context(), ref, dir, func(_ context.Context, dest string) error {
		if err := os.WriteFile(dest, []byte("partial"), 0600); err != nil {
			return err
		}
		if err := CheckHeadroom(t.Context(), s, volume, 8*mib); !errors.Is(err, ErrNoRoom) {
			t.Fatalf("competing write ignored active download: %v", err)
		}
		return failure
	})
	if !errors.Is(err, failure) {
		t.Fatalf("download error = %v", err)
	}
	if err := CheckHeadroom(t.Context(), s, volume, 12*mib); err != nil {
		t.Fatalf("cleanup leaked a download hold: %v", err)
	}
}

func TestConcurrentBuildLeavesTooLittleForTinyInputAndRestore(t *testing.T) {
	volume := t.TempDir()
	block, err := localfs.AllocationBlockSize(volume)
	if err != nil {
		t.Fatal(err)
	}
	const buildBytes = 8 * mib
	s := NewSweeper(0).(*sweeper)
	s.disk = func(string) (uint64, uint64, error) {
		return 50e9 + buildBytes + block, 1000 * gib, nil
	}
	build, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(volume, "build"), Bytes: buildBytes})
	if err != nil {
		t.Fatal(err)
	}
	defer build.Release()
	stager := NewStager(volume, "", nil, s)
	ref := contract.FileRef{SHA256: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", SizeBytes: 1}
	dir := t.TempDir()
	_, _, err = stager.file(t.Context(), ref, dir, func(context.Context, string) error {
		t.Fatal("admitted an input whose block and metadata do not fit")
		return nil
	})
	if !errors.Is(err, ErrNoRoom) {
		t.Fatalf("tiny input error = %v", err)
	}
	l := contract.Launch{Resumable: true, Resume: &contract.FileCheckpoint{
		Generation: 1, Files: contract.FileManifest{"generation-1/state": ref},
	}}
	budget, err := RestoreDiskBytes(volume, l)
	if err != nil {
		t.Fatal(err)
	}
	if budget < 7*block {
		t.Fatalf("restore budget %d omitted file blocks, directory or markers", budget)
	}
	if err := CheckHeadroom(t.Context(), s, volume, budget); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("tiny restore error = %v", err)
	}
	build.Release()
	if err := CheckHeadroom(t.Context(), s, volume, budget); err != nil {
		t.Fatalf("restore after build released its hold: %v", err)
	}
}

func TestStartupReservationNeverEvictsOrSpendsAnotherHold(t *testing.T) {
	volume := t.TempDir()
	s := NewSweeper(0).(*sweeper)
	var freed uint64
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{{Key: "idle", Volume: volume, Bytes: 8 * mib}}}
	s.Register(cache)
	s.disk = func(string) (uint64, uint64, error) { return 50e9 + 12*mib + freed, 1000 * gib, nil }
	build, err := s.Need(t.Context(), volume, 8*mib)
	if err != nil {
		t.Fatal(err)
	}
	defer build.Release()
	write := contract.DiskWrite{Path: filepath.Join(volume, "probe"), Bytes: 8 * mib, NoEvict: true}
	if probe, err := s.Reserve(t.Context(), write); !errors.Is(err, ErrNoRoom) {
		if probe != nil {
			probe.Release()
		}
		t.Fatalf("startup probe should be refused: %v", err)
	}
	if len(cache.removed) != 0 {
		t.Fatalf("startup probe evicted cache: %v", cache.removed)
	}
	build.Release()
	probe, err := s.Reserve(t.Context(), write)
	if err != nil {
		t.Fatal(err)
	}
	probe.Release()
}

func TestReservationRejectsOverlappingTargets(t *testing.T) {
	s := NewSweeper(0).(*sweeper)
	s.disk = func(string) (uint64, uint64, error) { return 48 * gib, 1000 * gib, nil }
	dir := filepath.Join(t.TempDir(), "publish")
	release, err := s.Reserve(t.Context(), contract.DiskWrite{Path: dir, Bytes: mib})
	if err != nil {
		t.Fatal(err)
	}
	defer release.Release()
	if _, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(dir, "payload"), Bytes: mib}); !errors.Is(err, errReservationOverlap) {
		t.Fatalf("overlapping hold was admitted: %v", err)
	}
}

func TestReservationFollowsFilesystemCaseSensitivity(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "probe"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	_, probeErr := os.Stat(filepath.Join(root, "PROBE"))
	if probeErr != nil && !errors.Is(probeErr, os.ErrNotExist) {
		t.Fatal(probeErr)
	}
	s := NewSweeper(0).(*sweeper)
	s.disk = func(string) (uint64, uint64, error) { return 48 * gib, 1000 * gib, nil }
	first, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(root, "publish"), Bytes: mib})
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	second, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(root, "PUBLISH"), Bytes: mib})
	if second != nil {
		defer second.Release()
	}
	if probeErr == nil && !errors.Is(err, errReservationOverlap) {
		t.Fatalf("case-insensitive alias was not rejected: %v", err)
	}
	if probeErr != nil && err != nil {
		t.Fatalf("distinct target on case-sensitive volume was rejected: %v", err)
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
	s := NewSweeper(0).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"prod": "production", "exp": "experiment"})
	total := uint64(1000) * gb // no reservation given: the room above the 50 GB floor
	s.disk = func(string) (uint64, uint64, error) { return Floor(total) + freed, total, nil }

	if err := CheckHeadroom(context.Background(), s, vol+"/not-yet", 0); err != nil || len(cache.removed) != 0 {
		t.Fatalf("an empty demand evicted: removed %v, %v", cache.removed, err)
	}
	if err := CheckHeadroom(context.Background(), s, vol, 4*gb); err != nil {
		t.Fatal(err)
	}
	want := []string{"idle-old", "idle-new", "old-fail", "new-fail"}
	if !reflect.DeepEqual(cache.removed, want) {
		t.Fatalf("removed %v, want %v", cache.removed, want)
	}
	err := CheckHeadroom(context.Background(), s, vol, 10*gb)
	if !errors.Is(err, ErrNoRoom) || causeCode(t, err).Class != "storage_full" || causeCode(t, err).Code != contract.CauseDiskHeadroom {
		t.Fatalf("beyond every entry nobody is using: %v", err)
	}
	stager := NewStager(t.TempDir(), "", nil, s)
	_, err = stager.reserve(t.Context(), vol, 10*gb)
	if got := causeCode(t, err); got.Operation != "input_staging" || got.Class != "storage_full" || got.Code != contract.CauseDiskHeadroom {
		t.Fatalf("staging lost the sweep's disk refusal: %+v", got)
	}
	if len(cache.removed) != 4 {
		t.Fatalf("writes that can never fit evicted %v", cache.removed[4:])
	}
	if err := CheckHeadroom(context.Background(), s, vol, 6*gb); err != nil || len(cache.entries) != 1 || cache.entries[0].Key != "live" {
		t.Fatalf("a write that needs the room takes waiting work's entries, never a running one's: %v", cache.entries)
	}
}

// A production environment is minutes of building that the next production
// job would wait for, so an experiment's inputs make room before it does.
func TestProductionEntriesAreEvictedLast(t *testing.T) {
	vol := t.TempDir()
	var freed uint64
	gb := uint64(gib)
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "image", ProtectionKey: "registered", Volume: vol, Bytes: gb},
		{Key: "production-input", Volume: vol, Bytes: gb},
		{Key: "queued-input", Volume: vol, Bytes: gb, LastUsed: time.Unix(1, 0)},
	}}
	s := NewSweeper(0).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"registered": "production", "production-input": "production", "queued-input": "experiment"})
	s.disk = func(string) (uint64, uint64, error) { return Floor(1000*gb) + freed, 1000 * gb, nil }
	if err := CheckHeadroom(t.Context(), s, vol, gb); err != nil || !reflect.DeepEqual(cache.removed, []string{"queued-input"}) {
		t.Fatalf("removed %v, %v", cache.removed, err)
	}
	if err := CheckHeadroom(WithSpare(t.Context()), s, vol, 3*gb); !errors.Is(err, ErrNoRoom) || len(cache.removed) != 1 {
		t.Fatalf("other work took what production reads: removed %v, %v", cache.removed, err)
	}
}

func TestTrimKeepsTheStoreInsideItsReservation(t *testing.T) {
	vol := t.TempDir()
	gb := uint64(gib)
	var freed uint64
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "queued", Volume: vol, Bytes: 50 * gb},
		{Key: "running", Volume: vol, Bytes: 50 * gb, InUse: true},
		{Key: "idle-input", Volume: vol, Bytes: 20 * gb},
		{Key: "idle-environment", Volume: vol, Bytes: 30 * gb, LastUsed: time.Unix(1, 0)},
	}}
	// The owner lowered the reservation to 130 GiB below the 150 the store holds.
	s := NewSweeper(130 * gb).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"queued": "experiment"})
	s.disk = func(string) (uint64, uint64, error) { return 500 * gb, 1000 * gb, nil }
	if err := s.Trim(context.Background(), vol, false); err != nil || freed != 20*gb {
		t.Fatalf("trim removed %v: %v", cache.removed, err)
	}
	if err := s.Trim(context.Background(), vol, false); err != nil || freed != 20*gb {
		t.Fatalf("trim inside the reservation removed %v: %v", cache.removed, err)
	}
	if err := s.Trim(context.Background(), vol, true); err != nil || freed != 50*gb {
		t.Fatalf("operator trim removed %v: %v", cache.removed, err)
	}
	if len(cache.entries) != 2 {
		t.Fatalf("a background trim took waiting work's or a running attempt's entry: %v", cache.entries)
	}
}

func TestTrimWithoutAReservationRestoresHeadroom(t *testing.T) {
	vol := t.TempDir()
	gb := uint64(gib)
	var freed uint64
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "queued", Volume: vol, Bytes: 50 * gb},
		{Key: "running", Volume: vol, Bytes: 50 * gb, InUse: true},
		{Key: "idle-input", Volume: vol, Bytes: 20 * gb},
		{Key: "idle-environment", Volume: vol, Bytes: 30 * gb, LastUsed: time.Unix(1, 0)},
	}}
	s := NewSweeper(0).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"queued": "experiment"})
	s.disk = func(string) (uint64, uint64, error) { return 100e9 - 15*gb + freed, 915 * gb, nil }
	if err := s.Trim(context.Background(), vol, false); err != nil || freed != 20*gb {
		t.Fatalf("headroom trim removed %v: %v", cache.removed, err)
	}
}

// The shared Mac has about 100 GiB free, less than any other machine would
// restore, and its owner's files come first.
func TestSharedMachineKeepsEnvironmentsWithinItsFreeSpace(t *testing.T) {
	const gb = gib
	for _, tt := range []struct {
		free uint64 // once everything here is gone
		want []string
	}{
		{100, []string{"render", "listen", "rare"}},
		{80, []string{"render", "listen"}},
		{70, []string{"render"}},
		{59, nil},
		{30, nil},
	} {
		vol := t.TempDir()
		var freed uint64
		cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
			{Key: "input", Volume: vol, Bytes: gb / 2},
			{Key: "image", Volume: vol, Bytes: gb, Recreate: time.Hour},
			{Key: "rare", Volume: vol, Bytes: 2 * gb, Recreate: time.Second, Environment: true},
			{Key: "listen", Volume: vol, Bytes: 2 * gb, Recreate: 20 * time.Second, Environment: true},
			{Key: "render", Volume: vol, Bytes: 3 * gb / 2, Recreate: 77 * time.Second, Environment: true},
			{Key: "python", Volume: vol, Bytes: gb / 4, InUse: true, Environment: true},
		}}
		s := NewSweeper(0).(*sweeper)
		s.Register(cache)
		for _, e := range cache.entries {
			Read(s, e.Key, e.Recreate, e.Bytes)
		}
		s.disk = func(string) (uint64, uint64, error) { return tt.free*gb - 7*gb + freed, 926 * gb, nil }
		for range 2 { // what one pass leaves, the next leaves too
			if err := TrimShared(t.Context(), s, vol); err != nil {
				t.Fatal(err)
			}
		}
		var kept []string
		for _, e := range cache.entries {
			if !e.InUse {
				kept = append(kept, e.Key)
			}
		}
		slices.Sort(kept)
		slices.Sort(tt.want)
		if !slices.Equal(kept, tt.want) || SharedOver(s, vol) {
			t.Errorf("with %d GiB free it keeps %v, not %v", tt.free, kept, tt.want)
		}
		if len(kept) == 0 {
			continue
		}
		if left := tt.free*gb - 7*gb + freed; left < 50*gb {
			t.Errorf("from %d GiB: they leave the machine %d", tt.free, left/gb)
		}
		// The owner's files take the rest: the next reading notices.
		freed -= tt.free*gb - 41*gb
		if !SharedOver(s, vol) {
			t.Errorf("from %d GiB: keeps %v beside 1 GiB of room", tt.free, kept)
		}
	}
}

// The acceptance for #3372: once the reservation is full, new work gets
// room by evicting cache, and the store never outgrows the reservation
// however much disk is free.
func TestFullReservationAdmitsNewWorkByEvictingCache(t *testing.T) {
	vol := t.TempDir()
	gb := uint64(gib)
	var freed uint64
	at := func(h int) time.Time { return time.Unix(0, 0).Add(time.Duration(h) * time.Hour) }
	cache := &shelf{freed: &freed}
	for i := range 10 {
		cache.entries = append(cache.entries, contract.CacheEntry{Key: "input-" + strconv.Itoa(i), Volume: vol, Bytes: 10 * gb, LastUsed: at(i), InUse: i == 9})
	}
	s := NewSweeper(100 * gb).(*sweeper)
	s.Register(cache)
	free := func() uint64 { return 2000*gb + freed } // the disk is nowhere near full
	s.disk = func(string) (uint64, uint64, error) { return free(), 4000 * gb, nil }
	stored := func() (n uint64) {
		for _, e := range cache.entries {
			n += e.Bytes
		}
		return n
	}
	hold, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(vol, "attempt"), Bytes: 25 * gb})
	if err != nil {
		t.Fatalf("new work found no room in a full reservation: %v", err)
	}
	if want := []string{"input-0", "input-1", "input-2"}; !reflect.DeepEqual(cache.removed, want) {
		t.Fatalf("evicted %v, want the three least recently used %v", cache.removed, want)
	}
	if stored()+25*gb > 100*gb {
		t.Fatalf("store %d GiB plus the 25 GiB write outgrew the 100 GiB reservation", stored()/gb)
	}
	id, err := localfs.Volume(vol)
	if err != nil {
		t.Fatal(err)
	}
	sample := SampleWrites(s, []contract.DiskVolume{{ID: id, Roots: []string{vol}}})[0]
	if sample.LentBytes != 100*gb || sample.RoomBytes != 30*gb || len(sample.Writes) != 1 || sample.Writes[0].Remaining != 25*gb {
		t.Fatalf("the queue sees room %d GiB lent %d GiB writes %+v, want 30 GiB before the 25 GiB pending write inside 100",
			sample.RoomBytes/gb, sample.LentBytes/gb, sample.Writes)
	}
	s.lent = 60 * gb // the store holds 70
	if less := SampleWrites(s, []contract.DiskVolume{{ID: id, Roots: []string{vol}}})[0]; less.RoomBytes != 0 || less.OverBytes != 10*gb {
		t.Fatalf("room %d GiB, over by %d GiB, want 0 and 10", less.RoomBytes/gb, less.OverBytes/gb)
	}
	s.lent = 100 * gb
	if _, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(vol, "too-big"), Bytes: 70 * gb}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("a write larger than everything evictable was admitted: %v", err)
	}
	if len(cache.removed) != 3 {
		t.Fatalf("a write that can never fit evicted %v", cache.removed[3:])
	}
	rest, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(vol, "fits"), Bytes: 60 * gb})
	if err != nil {
		t.Fatal(err)
	}
	rest.Release()
	if len(cache.entries) != 1 || cache.entries[0].Key != "input-9" {
		t.Fatalf("lost the running attempt's input: %v", cache.entries)
	}
	hold.Release()
	// Physical space still bounds a generous reservation.
	s.disk = func(string) (uint64, uint64, error) { return 5 * gb, 4000 * gb, nil }
	if _, err := s.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(vol, "full-disk"), Bytes: 6 * gb}); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("admitted a write the disk cannot hold: %v", err)
	}
}

// The acceptance for #3373: replaying one access trace through the real
// sweep, the learned value refetches fewer bytes than least recently used.
// Each attempt reads a shared model most of the time, one of a few rotating
// datasets, and a burst of one-off inputs that a recency rule mistakes for
// the entries worth keeping.
func TestLearnedValueRefetchesLessThanRecencyOnAReplayedTrace(t *testing.T) {
	type read struct {
		key   string
		bytes uint64
	}
	rng := rand.New(rand.NewPCG(3373, 1))
	var trace [][]read
	for i := range 300 {
		var attempt []read
		if rng.IntN(10) < 7 {
			attempt = append(attempt, read{"model", 40 * gib})
		}
		attempt = append(attempt, read{"dataset-" + strconv.Itoa(rng.IntN(4)), 15 * gib})
		for j := range rng.IntN(3) {
			attempt = append(attempt, read{"once-" + strconv.Itoa(i) + "-" + strconv.Itoa(j), 25 * gib})
		}
		trace = append(trace, attempt)
	}
	replay := func(learned bool) (refetched uint64) {
		vol := t.TempDir()
		cache := &shelf{freed: new(uint64)}
		s := NewSweeper(120 * gib).(*sweeper)
		s.disk = func(string) (uint64, uint64, error) { return 4000 * gib, 8000 * gib, nil }
		s.Register(cache)
		clock := time.Unix(0, 0)
		for _, attempt := range trace {
			if learned {
				Ran(s)
			}
			for _, r := range attempt {
				clock = clock.Add(time.Second)
				i := slices.IndexFunc(cache.entries, func(e contract.CacheEntry) bool { return e.Key == r.key })
				var produced time.Duration
				if i < 0 {
					hold, err := s.Reserve(WithWriteContent(t.Context(), r.key), contract.DiskWrite{Path: filepath.Join(vol, "fetch"), Bytes: r.bytes})
					if err != nil {
						t.Fatal(err)
					}
					hold.Finish()
					hold.Release()
					refetched += r.bytes
					produced = time.Duration(r.bytes/(100*mib)) * time.Second
					cache.entries = append(cache.entries, contract.CacheEntry{Key: r.key, Volume: vol, Bytes: r.bytes})
					i = len(cache.entries) - 1
				}
				cache.entries[i].LastUsed = clock
				if learned {
					Read(s, r.key, produced, r.bytes)
				}
			}
		}
		return refetched
	}
	recency, value := replay(false), replay(true)
	t.Logf("refetched %d GiB by recency, %d GiB by learned value", recency/gib, value/gib)
	if value >= recency {
		t.Fatalf("learned value refetched %d GiB, no fewer than recency's %d GiB", value/gib, recency/gib)
	}
}

// What reads taught survives a worker restart, and history of entries long
// gone is forgotten.
func TestLearnedValuePersistsAcrossRestart(t *testing.T) {
	vol, path := t.TempDir(), filepath.Join(t.TempDir(), "cache-value.json")
	cache := &shelf{freed: new(uint64), entries: []contract.CacheEntry{{Key: "model", Volume: vol, Bytes: gib}}}
	first := NewSweeper(0)
	if err := Learn(first, path); err != nil {
		t.Fatal(err)
	}
	first.Register(cache)
	Ran(first)
	Read(first, "model", time.Minute, gib)
	Read(first, "gone", time.Minute, gib)
	for range 100 {
		Ran(first)
	}
	if err := first.Trim(t.Context(), vol, false); err != nil {
		t.Fatal(err)
	}
	again := NewSweeper(0)
	if err := Learn(again, path); err != nil {
		t.Fatal(err)
	}
	learned := again.(*sweeper).assets
	if learned.Value("model", gib, 0) == 0 || learned.Value("model", gib, 0) != first.(*sweeper).assets.Value("model", gib, 0) {
		t.Fatalf("restart lost the stored entry's value: %+v", learned.Keys)
	}
	if _, kept := learned.Keys["gone"]; kept {
		t.Fatal("kept the faded history of an entry no longer stored")
	}
}

// Copies for less urgent jobs once left too little room for what they had still
// to write. Each check of the floor then evicted, until production's own images
// were gone too, and its next job had to wait for them (Dec 24).
func TestRestoringTheFloorKeepsWhatProductionReads(t *testing.T) {
	vol, freed := t.TempDir(), uint64(0)
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "image", ProtectionKey: "registered", Volume: vol, Bytes: 8 * gib},
		{Key: "queued", Volume: vol, Bytes: 8 * gib},
		{Key: "idle", Volume: vol, Bytes: 8 * gib},
	}}
	s := NewSweeper(0).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"registered": "production", "queued": "experiment"})
	free := uint64(40 * gib)
	s.disk = func(string) (uint64, uint64, error) { return Floor(1000*gib) + free + freed, 1000 * gib, nil }
	if _, err := s.Need(WithSpare(t.Context()), vol, 40*gib); err != nil {
		t.Fatal(err)
	}
	free = 0 // other programs took it, or the copy counts what it wrote twice
	if err := CheckHeadroom(t.Context(), s, vol, 0); !errors.Is(err, ErrNoRoom) || !reflect.DeepEqual(cache.removed, []string{"idle", "queued"}) {
		t.Fatalf("restoring the floor removed %v: %v", cache.removed, err)
	}
}

// A production launch whose files are all here asks for no bytes, but the disk
// must be at its floor. It was refused while another job's image could go.
func TestProductionLaunchWithNothingToWriteRestoresTheFloor(t *testing.T) {
	vol, freed := t.TempDir(), uint64(0)
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{{Key: "image", Volume: vol, Bytes: 8 * gib}}}
	s := NewSweeper(0).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"image": "production"})
	short := uint64(30 * gib)
	s.disk = func(string) (uint64, uint64, error) { return Floor(1000*gib) - short + freed, 1000 * gib, nil }
	if err := CheckHeadroom(t.Context(), s, vol, 1); !errors.Is(err, ErrNoRoom) || len(cache.removed) > 0 {
		t.Fatalf("removed %v for a launch that still can't fit: %v", cache.removed, err)
	}
	short = 5 * gib
	if err := CheckHeadroom(WithSpare(t.Context()), s, vol, 1); !errors.Is(err, ErrNoRoom) || len(cache.removed) > 0 {
		t.Fatalf("other work's launch removed %v: %v", cache.removed, err)
	}
	if err := CheckHeadroom(t.Context(), s, vol, 1); err != nil || !reflect.DeepEqual(cache.removed, []string{"image"}) {
		t.Fatalf("production's launch removed %v: %v", cache.removed, err)
	}
}

// A write ahead of need takes only entries nobody reads: never a running
// attempt's, never one queued work reads, and it gives up instead.
func TestPrefetchEvictsOnlyEntriesNobodyReads(t *testing.T) {
	vol := t.TempDir()
	gb := uint64(gib)
	var freed uint64
	cache := &shelf{freed: &freed, entries: []contract.CacheEntry{
		{Key: "running", Volume: vol, Bytes: 40 * gb, InUse: true},
		{Key: "queued", Volume: vol, Bytes: 40 * gb},
		{Key: "idle", Volume: vol, Bytes: 20 * gb},
	}}
	s := NewSweeper(100 * gb).(*sweeper)
	s.Register(cache)
	s.SetNeeded(map[string]string{"queued": "experiment"})
	s.disk = func(string) (uint64, uint64, error) { return 2000 * gb, 4000 * gb, nil }
	ahead := WithBackground(t.Context())
	hold, err := s.Reserve(ahead, contract.DiskWrite{Path: filepath.Join(vol, "next"), Bytes: 15 * gb})
	if err != nil || !reflect.DeepEqual(cache.removed, []string{"idle"}) {
		t.Fatalf("prefetch removed %v: %v", cache.removed, err)
	}
	hold.Release()
	if _, err := s.Reserve(ahead, contract.DiskWrite{Path: filepath.Join(vol, "more"), Bytes: 30 * gb}); !errors.Is(err, ErrNoRoom) || len(cache.entries) != 2 {
		t.Fatalf("prefetch took a running or queued entry: removed %v: %v", cache.removed, err)
	}
}

// A restarted worker takes back a running job's whole hold before it knows how
// much of it is on disk. Counting those bytes twice once emptied the caches.
func TestResumedHoldEvictsNothingBeforeItsCount(t *testing.T) {
	const written = 55 * gib // of 60 GiB held
	vol := t.TempDir()
	var freed uint64
	cache := &shelf{freed: &freed}
	for i := range 10 {
		cache.entries = append(cache.entries, contract.CacheEntry{Key: strconv.Itoa(i), Volume: vol, Bytes: 5 * gib})
	}
	s := NewSweeper(900 * gib).(*sweeper)
	s.Register(cache)
	s.disk = func(string) (uint64, uint64, error) { return Floor(1000*gib) + 10*gib + freed, 1000 * gib, nil }
	hold, err := Resume(t.Context(), s, vol, 60*gib, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := CheckHeadroom(t.Context(), s, vol, 0); err != nil || len(cache.removed) > 0 {
		t.Fatalf("the startup pass evicted %v, %v", cache.removed, err)
	}
	wrote := make(chan error)
	go func() { wrote <- CheckHeadroom(t.Context(), s, vol, 5*gib) }()
	select {
	case err := <-wrote:
		t.Fatalf("a write didn't wait for the count: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	Settle(hold, written)
	if err := <-wrote; err != nil || len(cache.removed) > 0 {
		t.Fatalf("a write that fits evicted %v, %v", cache.removed, err)
	}
}

// A spare write that can't fit beside the room kept for production costs no
// idle file, even when it is smaller than that room.
func TestSpareWriteBesideKeptRoomEvictsNothing(t *testing.T) {
	const gib = 1 << 30
	root, freed := t.TempDir(), uint64(0)
	idle := &shelf{freed: &freed}
	for i := range 6 {
		idle.entries = append(idle.entries, contract.CacheEntry{Key: fmt.Sprint("model", i), Volume: root, Bytes: 2 * gib})
	}
	s := NewSweeper(0).(*sweeper)
	s.Register(idle)
	s.disk = func(string) (uint64, uint64, error) { return Floor(1000*gib) + 19*gib + freed, 1000 * gib, nil }
	Keep(s, map[string]uint64{root: 20 * gib})
	if err := CheckHeadroom(WithSpare(t.Context()), s, root, 19*gib+gib/2); !errors.Is(err, ErrNoRoom) || len(idle.removed) > 0 {
		t.Errorf("evicted %v, then: %v", idle.removed, err)
	}
	if err := CheckHeadroom(WithSpare(t.Context()), s, root, 5*gib); err != nil {
		t.Errorf("refused a write that fits beside the kept room: %v", err)
	}
}

// Idle files that can't be removed are no room to wait for, until they can.
func TestFilesThatStayAreNoRoom(t *testing.T) {
	const gib = 1 << 30
	root, freed := t.TempDir(), uint64(0)
	idle := &shelf{entries: []contract.CacheEntry{{Key: "open", Volume: root, Bytes: 4 * gib}}, freed: &freed}
	held := &stuckShelf{shelf: idle, stuck: true}
	s := NewSweeper(8 * gib).(*sweeper)
	s.Register(held)
	s.disk = func(string) (uint64, uint64, error) { return 900*gib + freed, 1000 * gib, nil }
	id, err := localfs.Volume(root)
	if err != nil {
		t.Fatal(err)
	}
	reach := func() uint64 {
		if err := s.Trim(t.Context(), root, false); err != nil {
			t.Fatal(err)
		}
		v := SampleWrites(s, []contract.DiskVolume{{ID: id, Roots: []string{root}}})[0]
		if v.QuotaRoom == nil || v.QuotaRoom.ForProduction != v.Reach(true) {
			t.Fatalf("quota on a volume with ample physical space: %+v", v)
		}
		return v.Idle.ForProduction
	}
	if got := reach(); got != 4*gib {
		t.Fatalf("%d idle bytes before trying", got)
	}
	if err := CheckHeadroom(t.Context(), s, root, 6*gib); !errors.Is(err, ErrNoRoom) {
		t.Fatal(err)
	}
	if got := reach(); got != 0 {
		t.Errorf("counts on %d bytes that can't be removed", got)
	}
	held.stuck = false
	if err := CheckHeadroom(t.Context(), s, root, 6*gib); err != nil {
		t.Errorf("did not try again: %v", err)
	}
	idle.entries = []contract.CacheEntry{{Key: "open", Volume: root, Bytes: 4 * gib}}
	if got := reach(); got != 4*gib {
		t.Errorf("counts on %d bytes once the file was removed and came back", got)
	}
}

type stuckShelf struct {
	*shelf
	stuck bool
}

func (s *stuckShelf) Remove(ctx context.Context, key string) error {
	if s.stuck {
		return errors.New("still open")
	}
	return s.shelf.Remove(ctx, key)
}

func TestTrimStillCountsAnEntryThatChangedBeforeEviction(t *testing.T) {
	root := t.TempDir()
	var freed uint64
	entry := contract.CacheEntry{Key: "idle", Volume: root, Bytes: 4 * gib}
	cache := &shelf{entries: []contract.CacheEntry{entry}, freed: &freed}
	s := NewSweeper(2 * gib).(*sweeper)
	s.Register(cache)
	s.disk = func(string) (uint64, uint64, error) { return 500 * gib, 1000 * gib, nil }
	s.SetEvictionGuard(func(context.Context, []contract.DemandPair) contract.EvictionPermit {
		return func(_ int, evict func() error) error {
			cache.entries[0].LastUsed = time.Unix(1, 0)
			return evict()
		}
	})
	if err := s.Trim(t.Context(), root, false); err != nil {
		t.Fatal(err)
	}
	if freed != 0 || s.stored != entry.Bytes {
		t.Fatalf("freed %d bytes, still counted %d, want 0 freed and %d counted", freed, s.stored, entry.Bytes)
	}
}

func TestRecountForgetsEvictionFailuresForAbsentEntries(t *testing.T) {
	root := t.TempDir()
	entry := contract.CacheEntry{Key: "model", Volume: root, Bytes: 4 * gib}
	var freed uint64
	cache := &stuckShelf{shelf: &shelf{entries: []contract.CacheEntry{entry}, freed: &freed}, stuck: true}
	s := NewSweeper(8 * gib).(*sweeper)
	s.Register(cache)
	s.disk = func(string) (uint64, uint64, error) { return 900*gib + freed, 1000 * gib, nil }

	if err := CheckHeadroom(t.Context(), s, root, 6*gib); !errors.Is(err, ErrNoRoom) {
		t.Fatalf("failed eviction: %v", err)
	}
	if !s.stuck[stuckKey(entry)] {
		t.Fatal("failed eviction was not recorded")
	}
	cache.entries = nil // the owner removed the entry independently
	if err := s.Trim(t.Context(), root, false); err != nil {
		t.Fatal(err)
	}
	if s.stuck[stuckKey(entry)] {
		t.Fatal("recount retained the eviction failure for an absent entry")
	}
}
