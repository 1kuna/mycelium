package paged

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"testing"
)

func TestReadMeterCountsPrivateManifestReads(t *testing.T) {
	s := open(t, t.TempDir())
	key := Key{Space: Manifest, Owner: 1, Ordinal: 1}
	fact := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error {
		if err := put(b, fact, "control"); err != nil {
			return err
		}
		return put(b, key, "input reference")
	})
	if err := s.PrepareIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
	meter := ReadMeter{Space: Manifest}
	ctx := meter.Context(t.Context())
	binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("inspect manifest"))}
	_, done, err := s.AdvanceIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
		v := b.View()
		start := Key{Space: Manifest, Owner: 1}
		for _, lookup := range []struct {
			find func(Key) (Record, error)
			from Key
			want Key
		}{{v.Seek, start, key}, {v.Next, start, key}, {v.Predecessor, key, key}, {v.Seek, fact, fact}} {
			r, err := lookup.find(lookup.from)
			if err != nil || r.Key != lookup.want {
				return false, fmt.Errorf("read directory record: got %v, want %v, error %v", r.Key, lookup.want, err)
			}
		}
		return true, v.Copy(key, io.Discard)
	})
	if err != nil || !done {
		t.Fatalf("private step: done %t, error %v", done, err)
	}
	if records, pages, public := meter.SpaceRecords.Load(), meter.SpacePages.Load(), meter.Pages.Load(); records != 3 || pages != 1 || public != 0 {
		t.Fatalf("counted %d manifest records, %d manifest pages, and %d public pages", records, pages, public)
	}
	if records := meter.Records.Load(); records != 4 {
		t.Fatalf("counted %d directory records, want four", records)
	}
}

func TestIndexedGenerations(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := open(t, dir)
	key := func(n int) Key { return Key{Space: Fact, Seq: uint64(n + 1)} }
	const indexBatch = 2048
	// Fill several radix branches. Preserve aliases across page splits
	// and the removal of a prefix that includes their original keys.
	update(t, s, func(b *Batch) error {
		for i := range indexBatch + leafCapacity + 1 {
			if i < 5 {
				if err := put(b, key(i), fmt.Sprint(i)); err != nil {
					return err
				}
			} else if err := b.Link(key(i), 0, key(i%5)); err != nil {
				return err
			}
		}
		return nil
	})
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	base := s.Current()
	binding := Binding{Base: base, Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("edits"))}
	edit := func(b *Batch, c *Cursor) (bool, error) {
		i := int(c.Ordinal)
		c.Ordinal++
		if i < leafCapacity {
			return false, b.Delete(key(i))
		}
		if i == leafCapacity {
			return false, put(b, key(0), "new")
		}
		return true, b.Link(key(indexBatch+leafCapacity+1), 0, key(0))
	}
	var seal Seal
	// Interrupt the first group after it has made real private edits. The
	// next attempt must start at the original cursor and see all old keys.
	_, _, err := s.AdvanceIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) {
		if c.Ordinal == 4 {
			return false, ErrBusy
		}
		return edit(b, c)
	})
	if !errors.Is(err, ErrBusy) || s.Current() != base {
		t.Fatalf("interrupted checkpoint: %v", err)
	}
	for step := 0; ; step++ {
		advance := s.StepIndexed
		if step > leafCapacity/2 {
			advance = s.AdvanceIndexed
		}
		next, done, err := advance(ctx, binding, 0, edit)
		if err != nil {
			t.Fatalf("step %d: %v", step, err)
		}
		if step == leafCapacity/2 {
			// A single decision can rewrite the same leaf thousands of
			// times before collection is possible.
			before := scalar(t, s, "SELECT count(*) FROM index_pages")
			if err := s.markIndex(ctx); err != nil {
				t.Fatal(err)
			}
			if after := scalar(t, s, "SELECT count(*) FROM index_pages"); before != after {
				t.Fatalf("%d unreferenced private pages before collection", before-after)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = open(t, dir)
			if err := s.Collect(ctx); err != nil {
				t.Fatal(err)
			}
		}
		if done {
			seal = next
			break
		}
	}
	if err := s.Confirm(ctx, binding, seal); err != nil {
		t.Fatal(err)
	}
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if got, err := s.RecoverConfirmed(ctx, binding); err != nil || got != seal {
		t.Fatal("lost sealed pages", err)
	}
	if err := s.Read(ctx, func(v *View) error {
		if err := s.Publish(ctx, binding, seal); err != nil {
			return err
		}
		if err := s.Collect(ctx); err != nil {
			return err
		}
		var old bytes.Buffer
		if err := v.Copy(key(0), &old); err != nil {
			return err
		}
		if old.String() != "0" {
			t.Fatal("changed pinned base")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key(0), "new")
	checkValue(t, s, key(indexBatch+leafCapacity+1), "new")
	checkValue(t, s, key(leafCapacity), fmt.Sprint(leafCapacity%5))
	if err := s.Read(ctx, func(v *View) error {
		first, err := v.Seek(key(1))
		if err != nil || first.Key != key(leafCapacity) {
			t.Fatal("wrong successor", first, err)
		}
		last, err := v.Predecessor(key(leafCapacity - 1))
		if err != nil || last.Key != key(0) {
			t.Fatal("wrong predecessor", last, err)
		}
		lo, hi := key(leafCapacity+9), key(indexBatch-17)
		var expected frontier
		var expectedUsage Usage
		for i := leafCapacity + 9; i <= indexBatch-17; i++ {
			r, err := v.Seek(key(i))
			if err != nil {
				return err
			}
			expected.record(r)
			expectedUsage.Add(Usage{Keys: 1, ValueBytes: r.Size})
		}
		digest, ok, err := v.RangeDigest(lo, hi)
		if err != nil || !ok || digest != expected.sum() {
			t.Fatalf("range differs from record walk: %x %v %v", digest, ok, err)
		}
		usage, err := v.RangeUsage(lo, hi)
		if err != nil || usage != expectedUsage {
			t.Fatalf("range usage: got %+v, want %+v, error %v", usage, expectedUsage, err)
		}
		all, err := v.PrefixUsage(Fact, 0, ^uint64(0))
		if err != nil || all.Keys != v.Root().Count || all.ValueBytes != v.Root().Bytes {
			t.Fatalf("whole range usage differs from root: %+v, %v", all, err)
		}
		unique, err := v.UniquePayloadBytes()
		if err != nil || unique != 8 {
			t.Fatalf("unique bytes=%d, want five original bytes plus three new bytes; error %v", unique, err)
		}
		size, allocated, free, err := v.PageUsage()
		if err != nil || size <= 0 || allocated <= free || free < 0 {
			t.Fatalf("invalid page usage: size=%d allocated=%d free=%d error=%v", size, allocated, free, err)
		}
		return v.Verify()
	}); err != nil {
		t.Fatal(err)
	}
	update(t, s, func(b *Batch) error { return b.Delete(key(0)) })
	checkValue(t, s, key(indexBatch+leafCapacity+1), "new")
}

// Every voter must finish the same tiny edit in a fixed number of durable
// steps, even when the installation retains many years of old references.
func TestIndexedEditCost(t *testing.T) {
	ctx := t.Context()
	var steps uint64
	for _, count := range []int{1, leafCapacity + 1, 2049} {
		s := open(t, t.TempDir())
		first := Key{Space: Fact, Owner: 1}
		update(t, s, func(b *Batch) error {
			if err := put(b, first, "old"); err != nil {
				return err
			}
			for i := 1; i < count; i++ {
				if err := b.Link(Key{Space: Fact, Owner: uint64(i + 1)}, 0, first); err != nil {
					return err
				}
			}
			return nil
		})
		if err := s.PrepareIndex(ctx); err != nil {
			t.Fatal(err)
		}
		binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("constant"))}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, steps, func(b *Batch, _ *Cursor) (bool, error) {
				return true, put(b, Key{Space: Configuration, Owner: 1}, "x")
			})
			if err != nil {
				t.Fatalf("%d references: %v", count, err)
			}
			if !done {
				continue
			}
			steps = seal.Steps
			if err := s.Publish(ctx, binding, seal); err != nil {
				t.Fatal(err)
			}
			break
		}
		if err := s.Read(ctx, func(v *View) error { return v.Verify() }); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Readers share decoded directory pages. A decision that replaces a row in
// a cached leaf must not change what a view pinned before it reads.
func TestSharedPagesKeepPinnedBytes(t *testing.T) {
	ctx := t.Context()
	s := open(t, t.TempDir())
	key := Key{Space: Fact, Seq: 1}
	update(t, s, func(b *Batch) error { return put(b, key, "seed") })
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	decide := func(n uint64, value string) {
		binding := Binding{Base: s.Current(), Next: Position{n, 1, n}, Command: sha256.Sum256([]byte(value))}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
				return true, put(b, key, value)
			})
			if err != nil {
				t.Fatal(err)
			}
			if done {
				if err := s.Publish(ctx, binding, seal); err != nil {
					t.Fatal(err)
				}
				return
			}
		}
	}
	decide(2, "old") // the base is now a packed directory
	checkValue(t, s, key, "old")
	if err := s.Read(ctx, func(v *View) error {
		decide(3, "new")
		var old bytes.Buffer
		if err := v.Copy(key, &old); err != nil {
			return err
		}
		if old.String() != "old" {
			t.Fatalf("pinned view read %q", old.String())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key, "new")
}
