package files

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// On Dec 14 input staging left gigabytes dirty behind a write cap, and every
// fsync on the volume, the queue's included, waited for it.
func TestStagedCopyKeepsItsDirtyBacklogBounded(t *testing.T) {
	data := bytes.Repeat([]byte("x"), 5*drainWindow+123)
	var handed []int64
	var backlog int64
	writeback = func(f *os.File, off, n int64) error {
		info, err := f.Stat()
		if err != nil {
			return err
		}
		backlog = max(backlog, info.Size()-off)
		handed = append(handed, off)
		return writebackRange(f, off, n)
	}
	t.Cleanup(func() { writeback = writebackRange })
	dest := filepath.Join(t.TempDir(), "input")
	if err := copyVerified(bytes.NewReader(data), dest, refOf(data)); err != nil {
		t.Fatal(err)
	}
	if len(handed) != 5 {
		t.Fatalf("handed %d windows to writeback while copying, want 5", len(handed))
	}
	for i, off := range handed {
		if off != int64(i)*drainWindow {
			t.Fatalf("window %d starts at %d, want %d", i, off, int64(i)*drainWindow)
		}
	}
	if backlog > 2*drainWindow {
		t.Fatalf("up to %d bytes waited for writeback, want at most %d", backlog, 2*drainWindow)
	}
}

// Copies of several gigabytes from the NAS once went on for minutes after their
// jobs were stopped, and kept asking for the room they had already filled, so
// production found none.
func TestStagedCopyStopsWhenCancelledAndCountsWhatItWrote(t *testing.T) {
	const windows = 200
	data := bytes.Repeat([]byte("x"), windows*drainWindow)
	nas := t.TempDir()
	writeFile(t, filepath.Join(nas, "clips", "take.mov"), data)
	ref := refOf(data)
	for name, in := range map[string]contract.SharedInput{
		"file": {NAS: "clips/take.mov", SHA256: ref.SHA256, SizeBytes: ref.SizeBytes},
		"tree": {NAS: "clips", Manifest: contract.FileManifest{"take.mov": ref}},
	} {
		t.Run(name, func(t *testing.T) {
			cache := t.TempDir()
			sweep := NewSweeper(0)
			SetDisk(sweep, func(string) (uint64, uint64, error) { return 100 * gib, 1000 * gib, nil })
			id, err := localfs.Volume(cache)
			if err != nil {
				t.Fatal(err)
			}
			pending := func() []contract.PendingWrite {
				return SampleWrites(sweep, []contract.DiskVolume{{ID: id, Roots: []string{cache}}})[0].Writes
			}
			ctx, cancel := context.WithCancel(t.Context())
			var written int
			writeback = func(*os.File, int64, int64) error {
				if written++; written == windows/2 {
					if got := pending(); len(got) != 1 || got[0].Remaining > got[0].Peak*6/10 {
						t.Errorf("halfway through, the copy still asks for %+v", got)
					}
					cancel()
				}
				return nil
			}
			t.Cleanup(func() { writeback = writebackRange })
			_, err = NewStager(cache, nas, nil, sweep).Stage(ctx, contract.Launch{SharedInputs: map[string]contract.SharedInput{"clip": in}}, t.TempDir())
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("a cancelled copy ended with %v", err)
			}
			if written > windows/2+1 {
				t.Errorf("the copy wrote %d MiB more after it was cancelled", written-windows/2)
			}
			if got := pending(); len(got) != 0 {
				t.Errorf("a cancelled copy kept %+v", got)
			}
		})
	}
}
