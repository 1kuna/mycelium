//go:build !race

// Measure the 1 GiB export and its heap bound in the non-race release
// suite, like the queue load tests.

package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// completePiece stores a successful child's manifest once. The parent's
// ordered output index and retained change both own immutable references.
func (t *PagedTx) completePiece(child Job, ordinal uint64, size int64, manifest io.Reader, project string, finished int64) error {
	if child.State != contract.StateSucceeded || child.Parent == "" || child.Piece == "" || child.ID == child.Parent || child.ID == "" || len(child.Outputs) != 0 || ordinal >= 256 {
		return t.fail(paged.ErrBase)
	}
	parent, err := findRow(t.b.View(), Jobs, "id", child.Parent)
	if err != nil {
		return t.fail(err)
	}
	raw, err := json.Marshal(child)
	if err != nil {
		return t.fail(err)
	}
	if err := t.Put(Jobs, child.ID, int64(len(raw)), bytes.NewReader(raw), project, int64(0), finished); err != nil {
		return err
	}
	row, err := findRow(t.b.View(), Jobs, "id", child.ID)
	if err != nil {
		return t.fail(err)
	}
	key := paged.Key{Space: paged.Piece, Owner: uint64(row) ^ signBit}
	if err := t.b.Put(key, 0, size, manifest); err != nil {
		return t.fail(err)
	}
	link := paged.Key{Space: paged.Piece, Owner: uint64(parent) ^ signBit, Seq: ordinal + 1}
	if err := t.b.Link(link, row, key); err != nil {
		return t.fail(err)
	}
	return t.fail(t.b.Link(paged.Key{Space: paged.History, Owner: uint64(parent) ^ signBit, Seq: uint64(t.seq), Ordinal: uint64(t.ordinal - 1)}, row, key))
}

func TestBridgeFanout(t *testing.T) {
	ctx := t.Context()
	d := batchDB(t, filepath.Join(t.TempDir(), "source.db"), time.Unix(1000, 0))
	parent := Job{ID: "parent", State: contract.StateSucceeded, Revision: 1}
	for i := range 256 {
		parent.Children = append(parent.Children, fmt.Sprintf("piece-%03d", i))
	}
	if _, err := d.Write(func(tx *Tx) error {
		if err := tx.Put(Jobs, parent.ID, parent, "project", 0, 1); err != nil {
			return err
		}
		if _, err := tx.Append(Logs, "old", parent.ID, 1); err != nil {
			return err
		}
		_, err := tx.Exec(Logs, "n=1")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	j := startJournal(t, d)
	_, path := backupSeed(t, j)
	seed, err := OpenSeed(path)
	if err != nil {
		t.Fatal(err)
	}
	defer seed.Close()
	limits := paged.Limits{DiskBytes: 5 << 30, SnapshotBytes: 1200 << 20, PinnedBytes: 8 << 30, Lifetime: 20 * time.Minute}
	src := projection(t, t.TempDir(), limits)
	if err := seed.ConvertSeed(ctx, src); err != nil {
		t.Fatal(err)
	}
	const size = 4 << 20
	var expected [256][32]byte
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	before, peak := m.HeapAlloc, m.HeapAlloc
	if err := updatePaged(ctx, src, 2, func(tx *PagedTx) error {
		for i, id := range parent.Children {
			child := Job{ID: id, Parent: parent.ID, Piece: id, State: contract.StateSucceeded}
			data := outputManifest(i)
			if len(data) != size || i == 0 && !json.Valid(data) {
				t.Fatal("invalid output manifest")
			}
			expected[i] = sha256.Sum256(data)
			if err := tx.completePiece(child, uint64(i), size, bytes.NewReader(data), "project", 2); err != nil {
				return err
			}
			if i%16 == 0 {
				runtime.ReadMemStats(&m)
				peak = max(peak, m.HeapAlloc)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Logf("256 distinct manifests staged, sampled heap=%d baseline=%d", peak, before)
	if peak > before+64<<20 {
		t.Fatal("aggregate outputs materialized")
	}
	root := src.Current()
	dir := t.TempDir()
	if err := exportStandalone(ctx, src, dir, limits, root, paged.Format+1); !errors.Is(err, paged.ErrBase) {
		t.Fatalf("incompatible writer sealed: %v", err)
	}
	if err := exportStandalone(ctx, src, dir, limits, root, paged.Format); err != nil {
		t.Fatal(err)
	}
	t.Log("export verified")
	if old, err := Open(filepath.Join(dir, "projection.db"), contract.NewFakeClock(time.Now())); err == nil {
		old.Close()
		t.Fatal("legacy opener bypassed fence")
	}
	w, err := OpenPagedStandalone(ctx, dir, limits, root, paged.Format)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	verify := func(v *paged.View) error {
		row, err := findRow(v, Jobs, "id", parent.ID)
		if err != nil {
			return err
		}
		var data bytes.Buffer
		if err := CopyColumn(v, Jobs, row, "data", &data); err != nil {
			return err
		}
		var got Job
		if err := json.Unmarshal(data.Bytes(), &got); err != nil || got.Revision != parent.Revision || len(got.Children) != 256 {
			t.Fatalf("parent revision %d: %v", got.Revision, err)
		}
		for i, sum := range expected {
			h := sha256.New()
			key := paged.Key{Space: paged.Piece, Owner: uint64(row) ^ signBit, Seq: uint64(i) + 1}
			if err := v.Copy(key, h); err != nil {
				return err
			}
			if sum != [32]byte(h.Sum(nil)) {
				t.Fatalf("wrong piece %d", i)
			}
		}
		return nil
	}
	if err := w.data.Read(ctx, verify); err != nil {
		t.Fatal(err)
	}
	parent.Revision++
	raw, err := json.Marshal(parent)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(ctx, 3, func(tx *PagedTx) error {
		if err := tx.Put(Jobs, parent.ID, int64(len(raw)), bytes.NewReader(raw), "project", int64(0), int64(1)); err != nil {
			return err
		}
		if err := tx.Put("receipts", "receipt", 4, strings.NewReader("true")); err != nil {
			return err
		}
		n, err := tx.Append(Logs, 4, strings.NewReader("true"), parent.ID, int64(3))
		if err != nil || n != 2 {
			t.Fatalf("next log ID %d: %v", n, err)
		}
		n, err = tx.Append(Ledger, 4, strings.NewReader("true"), parent.ID)
		if err != nil || n != 1 {
			t.Fatalf("next ledger ID %d: %v", n, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	tail := w.data.Current()
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	w, err = OpenPagedStandalone(ctx, dir, limits, root, paged.Format)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if w.data.Current() != tail {
		t.Fatal("lost standalone mutation")
	}
	if err := w.Write(ctx, 4, func(tx *PagedTx) error {
		n, err := tx.Append(Logs, 4, strings.NewReader("true"), parent.ID, int64(4))
		if err != nil || n != 3 {
			t.Fatalf("restarted next ID %d: %v", n, err)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	reseed := t.TempDir()
	tail = w.data.Current()
	if err := CopyPagedSeed(ctx, w.data, reseed, limits, tail); err != nil {
		t.Fatal(err)
	}
	replica := projection(t, reseed, limits)
	if replica.Current() != tail {
		t.Fatal("reseed root differs")
	}
	if err := replica.Read(ctx, verify); err != nil {
		t.Fatal(err)
	}
	if err := replica.Read(ctx, func(v *paged.View) error {
		if _, err := findRow(v, "receipts", "id", "receipt"); err != nil {
			return err
		}
		var data bytes.Buffer
		if err := CopyColumn(v, Ledger, 1, "data", &data); err != nil {
			return err
		}
		if data.String() != "true" {
			t.Fatal("reseed lost history")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	t.Logf("verified %d piece bytes after restart and reseed", 256*size)
}
