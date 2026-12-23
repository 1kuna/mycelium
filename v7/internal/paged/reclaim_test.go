package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"
)

func TestCompactProjectionTrimsReusablePages(t *testing.T) {
	ctx := t.Context()
	s, err := OpenCompact(t.TempDir(), cluster, limits)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	}()
	keep := Key{Space: Fact, Owner: 1}
	discard := Key{Space: Fact, Owner: 2}
	update(t, s, func(b *Batch) error {
		if err := put(b, keep, "live"); err != nil {
			return err
		}
		data := make([]byte, 2*walReserve)
		return b.Put(discard, 0, int64(len(data)), bytes.NewReader(data))
	})
	update(t, s, func(b *Batch) error { return b.Delete(discard) })
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	before := scalar(t, s, "PRAGMA page_count")
	if err := s.CollectCycle(ctx); err != nil {
		t.Fatal(err)
	}
	after := scalar(t, s, "PRAGMA page_count")
	free := scalar(t, s, "PRAGMA freelist_count")
	t.Logf("incremental vacuum allocated pages %d -> %d, reusable pages %d", before, after, free)
	if after >= before || free > walReserve/4096 {
		t.Fatal("compacted projection retained surplus free pages")
	}
	checkValue(t, s, keep, "live")
}

// A serving store publishes a generation per decision. Nothing removed the
// superseded ones, so the projection grew until it hit its page limit and
// every write failed.
func TestReclaimKeepsServingStoreBounded(t *testing.T) {
	ctx := t.Context()
	s := open(t, t.TempDir())
	const keys = 1500
	key := func(i int) Key { return Key{Space: Fact, Owner: uint64(i % keys), Seq: 1} }
	update(t, s, func(b *Batch) error {
		for i := range keys {
			if err := put(b, key(i), fmt.Sprintf("seed %d", i)); err != nil {
				return err
			}
		}
		return nil
	})
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	decide := func(n int) {
		position := uint64(n + 2)
		value := fmt.Sprintf("value %d", n)
		binding := Binding{Base: s.Current(), Next: Position{position, 1, position}, Command: sha256.Sum256([]byte(value))}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
				return true, put(b, key(n), value)
			})
			if err != nil {
				t.Fatal(err)
			}
			if !done {
				continue
			}
			if err := s.Publish(ctx, binding, seal); err != nil {
				t.Fatal(err)
			}
			return
		}
	}
	const decisions = 600
	drain := func() {
		for {
			select {
			case <-s.dirty:
				if err := s.CollectCycle(ctx); err != nil {
					t.Fatal(err)
				}
			default:
				return
			}
		}
	}
	for n := range 50 {
		decide(n)
	}
	drain()
	settled := [3]int64{scalar(t, s, "SELECT count(*) FROM generations"), scalar(t, s, "SELECT count(*) FROM index_pages"), scalar(t, s, "SELECT count(*) FROM objects")}
	// A reader keeps the generation it began on through every later cycle.
	err := s.Read(ctx, func(v *View) error {
		// Hold the only cold reader while fresh publications run. The
		// writer must have a separate connection through publication.
		if err := s.reclaimPiece(ctx); err != nil {
			return err
		}
		if s.reclaim.phase != markReachable {
			return fmt.Errorf("missing mark boundary")
		}
		cold, err := s.cold.Conn(ctx)
		if err != nil {
			return err
		}
		defer cold.Close()
		finished := make(chan error, 1)
		go func() { finished <- s.CollectCycle(ctx) }()
		for n := 50; n < 100; n++ {
			decide(n)
		}
		if err := cold.Close(); err != nil {
			return err
		}
		for n := 100; n < decisions; n++ {
			decide(n)
		}
		if err := <-finished; err != nil {
			return err
		}
		drain()
		var old bytes.Buffer
		if err := v.Copy(key(49), &old); err != nil {
			return err
		}
		if old.String() != "value 49" {
			return fmt.Errorf("pinned view read %q", old.String())
		}
		return v.Verify()
	})
	if err != nil {
		t.Fatal(err)
	}
	drain()
	// Twelve times the decisions must not leave twelve times the rows.
	grown := [3]int64{scalar(t, s, "SELECT count(*) FROM generations"), scalar(t, s, "SELECT count(*) FROM index_pages"), scalar(t, s, "SELECT count(*) FROM objects")}
	t.Logf("generations, index pages, objects: %v after 50 decisions, %v after %d", settled, grown, decisions)
	if grown[0] > decisions/10 {
		t.Errorf("kept %d generations", grown[0])
	}
	for i, name := range []string{"index pages", "objects"} {
		if grown[i+1] > 2*settled[i+1] {
			t.Errorf("%s grew from %d to %d", name, settled[i+1], grown[i+1])
		}
	}
	for n := decisions - keys; n < decisions; n++ {
		want := fmt.Sprintf("seed %d", (n+keys)%keys)
		if n >= 0 {
			want = fmt.Sprintf("value %d", n)
		}
		checkValue(t, s, key(n+keys), want)
	}
	if err := s.Read(ctx, func(v *View) error { return v.Verify() }); err != nil {
		t.Fatal(err)
	}
	if n := scalar(t, s, "SELECT count(*) FROM pages WHERE object NOT IN (SELECT id FROM objects)"); n != 0 {
		t.Errorf("%d value pages outlived their value", n)
	}
	checkReleased(t, s)
	// Steps and pieces commit unsynced; every other commit must still sync.
	if mode := scalar(t, s, "PRAGMA synchronous"); mode != 2 {
		t.Errorf("synchronous = %d after decisions, want FULL (2)", mode)
	}
}

// Run collection only while a private command exists. Its first edit
// is on the collector's traversal stack when the second replaces it.
func TestReclaimBetweenPrivateSteps(t *testing.T) {
	ctx := t.Context()
	s := open(t, t.TempDir())
	key := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return put(b, key, "seed") })
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	for n := range 120 {
		value := fmt.Sprint(n)
		next := uint64(n + 2)
		binding := Binding{Base: s.Current(), Next: Position{next, 1, next}, Command: sha256.Sum256([]byte(value))}
		edits := 0
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) {
				edits++
				c.Ordinal++
				if edits == 1 {
					return false, put(b, key, "temporary-"+value)
				}
				return true, put(b, key, value)
			})
			if err != nil {
				t.Fatal(err)
			}
			if edits == 1 {
				if err := s.reclaimPiece(ctx); err != nil {
					t.Fatal(err)
				}
				if s.reclaim.phase != markReachable {
					t.Fatal("collection waited for an idle gap")
				}
			}
			if done {
				if err := s.CollectCycle(ctx); err != nil {
					t.Fatal(err)
				}
				if err := s.Publish(ctx, binding, seal); err != nil {
					t.Fatal(err)
				}
				break
			}
		}
		checkValue(t, s, key, value)
	}
	if objects := scalar(t, s, "SELECT count(*) FROM objects"); objects > 5 {
		t.Fatalf("kept %d objects", objects)
	}
	if err := s.Read(ctx, func(v *View) error { return v.Verify() }); err != nil {
		t.Fatal(err)
	}
}

// A decision selects values under private Work keys, then links the lasting
// keys to them and drops the Work keys. Marking that begins in between must
// not cost the published record its value.
func TestReclaimKeepsValuesLinkedFromPrivateWork(t *testing.T) {
	ctx := t.Context()
	s := open(t, t.TempDir())
	update(t, s, func(b *Batch) error { return put(b, Key{Space: Fact, Owner: 1}, "seed") })
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	work, lasting := Key{Space: Work, Owner: 1}, Key{Space: Dependency, Owner: 1}
	binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("link"))}
	for done, marking := false, false; !done; {
		var seal Seal
		var err error
		seal, done, err = s.StepIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) {
			c.Ordinal++
			if c.Ordinal == 1 {
				return false, put(b, work, "selected")
			}
			if err := b.Link(lasting, 0, work); err != nil {
				return false, err
			}
			return true, b.Delete(work)
		})
		if err != nil {
			t.Fatal(err)
		}
		if !marking && scalar(t, s, "SELECT count(*) FROM facts WHERE gen<0") == 1 {
			if err := s.reclaimPiece(ctx); err != nil {
				t.Fatal(err)
			}
			if marking = s.reclaim.phase == markReachable; !marking {
				t.Fatal("marking did not begin")
			}
		}
		if done {
			if !marking {
				t.Fatal("marking never saw the private row")
			}
			if err := s.Publish(ctx, binding, seal); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := s.CollectCycle(ctx); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, lasting, "selected")
}

type waitingColdScan struct {
	context.Context
	waiting chan struct{}
}

func (c waitingColdScan) Done() <-chan struct{} {
	select {
	case c.waiting <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

// The device can stall while a sweep searches its cold candidate range.
// The foreground writer must publish before that read is allowed to finish.
func TestColdSweepReadReleasesWriter(t *testing.T) {
	s := open(t, t.TempDir())
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.PrepareIndex(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.reclaimPiece(ctx); err != nil {
		t.Fatal(err)
	}
	for s.reclaim.phase == markReachable {
		if err := s.reclaimPiece(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if s.reclaim.phase != sweepPages {
		t.Fatal("collector did not reach the page sweep")
	}
	cold, err := s.cold.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cold.Close()
	waiting, result := make(chan struct{}, 1), make(chan error, 1)
	go func() { result <- s.reclaimPiece(waitingColdScan{ctx, waiting}) }()
	defer func() {
		cold.Close()
		if err := <-result; err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-waiting:
	case <-ctx.Done():
		t.Fatal("collector did not start its cold scan")
	}

	key := Key{Space: Fact, Owner: 1}
	base := s.Current()
	next := Position{base.Index + 1, 1, base.Sequence + 1}
	binding := Binding{Base: base, Next: next, Command: sha256.Sum256([]byte("foreground"))}
	seal, done, err := s.AdvanceIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
		return true, put(b, key, "live")
	})
	if err != nil || !done {
		t.Fatalf("private step during blocked sweep: done=%v, %v", done, err)
	}
	if err := s.Publish(ctx, binding, seal); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key, "live")
}
