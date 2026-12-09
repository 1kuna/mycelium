package files

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"mycelium/v7/contract"
)

func TestMigrationResumesAfterShareOutage(t *testing.T) {
	ctx := context.Background()
	local := t.TempDir()
	legacy, err := OpenStore(local, 0)
	if err != nil {
		t.Fatal(err)
	}
	values := map[string][]byte{}
	var digests []string
	for _, data := range [][]byte{[]byte("accepted result"), []byte("staged input"), []byte("verified upload")} {
		ref := refOf(data)
		digests = append(digests, ref.SHA256)
		values[ref.SHA256] = data
		if err := legacy.Put(ctx, bytes.NewReader(data), ref); err != nil {
			t.Fatal(err)
		}
	}
	sort.Strings(digests)
	mount := filepath.Join(t.TempDir(), "mount")
	shared := filepath.Join(mount, "store")
	if _, err := OpenStore(shared, 0); err != nil {
		t.Fatal(err)
	}
	// Simulate one verified publish interrupted before it could unlink the
	// source and one same-sized corrupt preload that must never publish.
	writeFirst := func(path string, data []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		writeFile(t, path, data)
	}
	first := digests[0]
	writeFirst(blobPath(shared, first), values[first])
	second := digests[1]
	writeFirst(filepath.Join(shared, "seed", second[:2], second), make([]byte, len(values[second])))

	open := func() *Store {
		t.Helper()
		s, err := OpenStore(shared, 0, WithStoreLocation(local, mount), WithDurableSync(func(context.Context) error { return nil }))
		if err != nil {
			t.Fatal(err)
		}
		s.checkMount = func(_ *os.Root, _ bool) error {
			if _, err := os.Stat(mount); err != nil {
				return unavailable()
			}
			return nil
		}
		return s
	}
	s := open()
	var moved Migration
	offline := mount + "-offline"
	err = s.Migrate(ctx, nil, func(p Migration) {
		moved = p
		if p.Files == 1 {
			if err := os.Rename(mount, offline); err != nil {
				t.Fatal(err)
			}
		}
	})
	var api *contract.APIError
	if !errors.As(err, &api) || api.Status != http.StatusServiceUnavailable || moved.Files != 1 {
		t.Fatalf("interrupted migration: %+v, %v", moved, err)
	}
	if _, err := os.Stat(blobPath(local, second)); err != nil {
		t.Fatalf("unverified source lost: %v", err)
	}
	s = open() // restart while the share is absent
	read := func(sha string) {
		t.Helper()
		f, err := s.Open(ctx, refOf(values[sha]))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		data, err := io.ReadAll(f)
		if err != nil || !bytes.Equal(data, values[sha]) {
			t.Fatalf("read %s: %q, %v", sha, data, err)
		}
	}
	read(second)
	if _, err := s.Open(ctx, refOf(values[first])); !errors.As(err, &api) || api.Status != http.StatusServiceUnavailable {
		t.Fatalf("missing migrated file reported as lost during outage: %v", err)
	}
	newData := []byte("bytes arriving while the share is down")
	if err := s.Put(ctx, bytes.NewReader(newData), refOf(newData)); !errors.As(err, &api) || api.Status != http.StatusServiceUnavailable {
		t.Fatalf("unmounted write: %v", err)
	}
	if _, err := os.Stat(mount); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("store recreated its mount on the local volume: %v", err)
	}
	if err := os.Rename(offline, mount); err != nil {
		t.Fatal(err)
	}
	moved = Migration{}
	if err := s.Migrate(ctx, nil, func(p Migration) { moved = p }); err != nil {
		t.Fatal(err)
	}
	if moved.Files != 2 {
		t.Fatalf("resume moved %+v, want two remaining entries", moved)
	}
	for _, sha := range digests {
		read(sha)
		if _, err := os.Stat(blobPath(local, sha)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("verified source still exists: %v", err)
		}
	}
	if err := s.Migrate(ctx, nil, func(Migration) { t.Error("completed copy moved again") }); err != nil {
		t.Fatal(err)
	}
}

func TestMigrationKeepsAcknowledgedUploadPrefix(t *testing.T) {
	ctx := context.Background()
	local := t.TempDir()
	old, err := OpenStore(local, 0)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("this upload spans two storage volumes")
	ref := refOf(data)
	oldRoot, err := old.pin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer oldRoot.Close()
	if err := old.createUpload(ctx, oldRoot, ref); err != nil {
		t.Fatal(err)
	}
	st, err := readUpload(oldRoot, ref.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	prefix := data[:14]
	st, err = old.appendUpload(ctx, oldRoot, st, bytes.NewReader(prefix))
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(old.uploadPath(ref.SHA256), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString("a tail that was not acknowledged"); err != nil {
		t.Fatal(err)
	}
	f.Close()

	s, err := OpenStore(t.TempDir(), 0, WithStoreLocation(local, ""))
	if err != nil {
		t.Fatal(err)
	}
	var progress Migration
	if err := s.Migrate(ctx, nil, func(p Migration) { progress = p }); err != nil {
		t.Fatal(err)
	}
	if progress != (Migration{Files: 1, Bytes: int64(len(prefix))}) {
		t.Fatalf("moved %+v, want one settled prefix", progress)
	}
	next, err := s.lookupUpload(ref.SHA256)
	if err != nil || next.Offset != st.Offset {
		t.Fatalf("resumed offset %d, want %d (%v)", next.Offset, st.Offset, err)
	}
	newRoot, err := s.pin(true)
	if err != nil {
		t.Fatal(err)
	}
	defer newRoot.Close()
	if next, err = s.appendUpload(ctx, newRoot, next, bytes.NewReader(data[next.Offset:])); err != nil {
		t.Fatal(err)
	}
	if err := s.finishUpload(ctx, newRoot, next); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Stat(ctx, ref); !ok || err != nil {
		t.Fatalf("resumed upload missing: %t %v", ok, err)
	}
	for _, p := range []string{old.uploadPath(ref.SHA256), old.statePath(ref.SHA256)} {
		if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("verified upload source still exists: %v", err)
		}
	}
}

func TestMigrationUsesDestinationFloorAndMovesWhatFits(t *testing.T) {
	ctx := context.Background()
	source := t.TempDir()
	legacy, err := OpenStore(source, 0)
	if err != nil {
		t.Fatal(err)
	}
	large := pattern(4 * mib)
	small := []byte("small")
	big, little := refOf(large), refOf(small)
	for _, data := range [][]byte{large, small} {
		if err := legacy.Put(ctx, bytes.NewReader(data), refOf(data)); err != nil {
			t.Fatal(err)
		}
	}
	dest := t.TempDir()
	s, err := OpenStore(dest, 2*mib, WithStoreLocation(source, ""))
	if err != nil {
		t.Fatal(err)
	}
	s.disk = func(path string) (uint64, uint64, error) {
		if path != dest {
			t.Fatalf("admission probed %s, want primary store on %s", path, dest)
		}
		return 3 * mib, 10 * mib, nil
	}
	if err := s.Migrate(ctx, nil, nil); !atFloor(err) {
		t.Fatalf("migration crossed destination floor: %v", err)
	}
	if _, err := os.Stat(blobPath(source, big.SHA256)); err != nil {
		t.Fatalf("large source was removed: %v", err)
	}
	if _, err := os.Stat(blobPath(dest, little.SHA256)); err != nil {
		t.Fatalf("small source that fits was skipped: %v", err)
	}
	if ok, err := s.Stat(ctx, big); !ok || err != nil {
		t.Fatalf("headroom hold made the legacy file unavailable: %t %v", ok, err)
	}
}
