package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

var cluster = [16]byte{1, 2, 3}
var limits = Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 4 << 30, Lifetime: 8 * time.Minute}

func open(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir, cluster, limits)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func update(t *testing.T, s *Store, fn func(*Batch) error) {
	t.Helper()
	base := s.Current()
	if err := s.Update(t.Context(), base, Position{base.Index + 1, 1, base.Sequence + 1}, fn); err != nil {
		t.Fatal(err)
	}
}

func prepareIndex(t *testing.T, s *Store) {
	t.Helper()
	if err := s.PrepareIndex(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func put(b *Batch, k Key, text string) error {
	return b.Put(k, 0, int64(len(text)), strings.NewReader(text))
}

func scalar(t *testing.T, s *Store, query string) int64 {
	t.Helper()
	var n int64
	if err := s.db.QueryRow(query).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func checkValue(t *testing.T, s *Store, k Key, want string) {
	t.Helper()
	var out bytes.Buffer
	if err := s.Read(t.Context(), func(v *View) error { return v.Copy(k, &out) }); err != nil || out.String() != want {
		t.Fatalf("wrong value for %+v: length %d, want %d, error %v", k, out.Len(), len(want), err)
	}
}

func TestPagedCollision(t *testing.T) {
	s := open(t, t.TempDir())
	s.bucket = func([32]byte) [32]byte { return [32]byte{} }
	first := Key{Space: Fact, Owner: 1}
	second := Key{Space: Fact, Owner: 2}
	old := Key{Space: History, Seq: 1}
	receipt := Key{Space: Receipt, Seq: 1}
	prefix := strings.Repeat("a", PageSize)
	update(t, s, func(b *Batch) error {
		if err := put(b, first, prefix+"a"); err != nil {
			return err
		}
		if err := put(b, second, prefix+"b"); err != nil {
			return err
		}
		if err := put(b, receipt, prefix+"b"); err != nil {
			return err
		}
		return b.Link(old, 0, first)
	})
	if err := s.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := scalar(t, s, "SELECT count(*) FROM objects"); n != 2 {
		t.Fatalf("distinct objects: %d", n)
	}
	checkValue(t, s, second, prefix+"b")
	checkValue(t, s, receipt, prefix+"b")
	update(t, s, func(b *Batch) error {
		if err := b.Delete(second); err != nil {
			return err
		}
		return put(b, first, "")
	})
	if err := s.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, old, prefix+"a")
	checkValue(t, s, receipt, prefix+"b")
	checkValue(t, s, first, "")
	update(t, s, func(b *Batch) error { return errors.Join(b.Delete(old), b.Delete(receipt)) })
	if err := s.Collect(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := scalar(t, s, "SELECT count(*) FROM pages"); n != 0 {
		t.Fatalf("stale pages: %d", n)
	}
}

type pattern byte

type measuredWriter struct {
	io.Writer
	pages int
	peak  uint64
}

func (w *measuredWriter) Write(p []byte) (int, error) {
	if len(p) > PageSize {
		return 0, ErrCorrupt
	}
	if w.pages%32 == 0 {
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		w.peak = max(w.peak, m.HeapAlloc)
	}
	w.pages++
	return w.Writer.Write(p)
}

func (p pattern) Read(data []byte) (int, error) {
	if len(data) > PageSize {
		return 0, ErrCorrupt
	}
	for i := range data {
		data[i] = byte(p)
	}
	return len(data), nil
}

func TestPagedConcurrentPins(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := open(t, t.TempDir())
	const length = poolSize + PageSize + 7
	s.limits.PinnedBytes = 151*length + PageSize
	key := Key{Space: Fact, Owner: 42}
	update(t, s, func(b *Batch) error {
		if err := b.Put(key, 0, length, pattern('x')); err != nil {
			return err
		}
		for i := range 150 {
			if err := b.Link(Key{Space: Event, Seq: 1, Ordinal: uint64(i)}, 0, key); err != nil {
				return err
			}
		}
		return nil
	})
	// One large value with many logical references still fits the disk.
	if n := scalar(t, s, "SELECT max(length(data)) FROM pages"); n != PageSize {
		t.Fatalf("page width: %d", n)
	}
	h := sha256.New()
	if _, err := io.CopyN(h, pattern('x'), length); err != nil {
		t.Fatal(err)
	}
	expected := [32]byte(h.Sum(nil))
	runtime.GC()
	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)
	peaks := make(chan uint64, 4)
	ready := make(chan struct{}, 4)
	release := make(chan struct{})
	done := make(chan error, 4)
	for range 4 {
		go func() {
			cursor, err := s.Subscribe(ctx, Key{Space: Event}, func(ctx context.Context, v *View, row Record) (bool, error) {
				if row.Key == (Key{Space: Event, Seq: 1}) {
					ready <- struct{}{}
					select {
					case <-ctx.Done():
						return false, ctx.Err()
					case <-release:
						return true, nil
					}
				}
				h := sha256.New()
				measured := &measuredWriter{Writer: h}
				if err := v.Copy(row.Key, measured); err != nil {
					return false, err
				}
				peaks <- measured.peak
				if [32]byte(h.Sum(nil)) != expected {
					return false, ErrCorrupt
				}
				return false, nil
			})
			if err == nil && cursor != (Key{Space: Event, Seq: 1, Ordinal: 1}) {
				err = ErrCorrupt
			}
			done <- err
		}()
	}
	for range 4 {
		select {
		case <-ready:
		case err := <-done:
			t.Fatalf("early subscriber exit: %v", err)
		}
	}
	old := s.Current()
	update(t, s, func(b *Batch) error {
		for i := range 150 {
			if err := b.Delete(Key{Space: Event, Seq: 1, Ordinal: uint64(i)}); err != nil {
				return err
			}
		}
		return put(b, key, "new")
	})
	// The old root's readers hold the disk. A reader of the new head adds none.
	if err := s.Read(ctx, func(*View) error { return nil }); err != nil {
		t.Fatalf("head reader refused beside old pins: %v", err)
	}
	if err := s.Update(ctx, old, Position{3, 1, 3}, func(*Batch) error { return nil }); !errors.Is(err, ErrBase) {
		t.Fatalf("stale writer: %v", err)
	}
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	var busy, frames, checkpointed int
	if err := s.db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &checkpointed); err != nil || busy != 0 || frames != 0 {
		t.Fatalf("reader pins WAL: %d %d %v", busy, frames, err)
	}
	close(release)
	var peak uint64
	for range 4 {
		if err := <-done; err != nil {
			t.Fatalf("pinned subscriber: %v", err)
		}
		peak = max(peak, <-peaks)
	}
	t.Logf("four concurrent subscribers: sampled heap peak=%d baseline=%d", peak, baseline.HeapAlloc)
	if peak > baseline.HeapAlloc+poolSize {
		t.Fatal("subscriber working set exceeds response pool")
	}
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if n := scalar(t, s, "SELECT count(*) FROM pages"); n != 1 {
		t.Fatalf("pages after release: %d", n)
	}
	checkValue(t, s, key, "new")
	stats := s.Stats()
	if stats.PeakReaders != 5 || stats.PeakPinnedBytes != old.Bytes+int64(len("new")) {
		t.Fatalf("pin accounting: %+v", stats)
	}
	checkReleased(t, s)
}

// Slow readers that each started on a different head share almost every
// page. Charging each its whole root once refused every read, control reads
// included, with a tenth of the budget in use.
func TestPagedReadersOnDistinctHeads(t *testing.T) {
	s := open(t, t.TempDir())
	ctx := t.Context()
	const length = 4 * PageSize
	big := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return b.Put(big, 0, length, pattern('x')) })
	s.limits.PinnedBytes = 2 * length
	const readers = 12
	var nest func(int) error
	nest = func(n int) error {
		if n == 0 {
			if err := s.ReadControl(ctx, func(*View) error { return nil }); err != nil {
				return fmt.Errorf("control read: %w", err)
			}
			if stats := s.Stats(); stats.Readers != readers || stats.PinnedBytes > length+readers {
				return fmt.Errorf("pin accounting: %+v", stats)
			}
			return nil
		}
		return s.Read(ctx, func(v *View) error {
			update(t, s, func(b *Batch) error { return put(b, Key{Space: Fact, Owner: 2}, "x") })
			if err := nest(n - 1); err != nil {
				return err
			}
			return v.Copy(big, io.Discard)
		})
	}
	if err := nest(readers); err != nil {
		t.Fatal(err)
	}
	checkReleased(t, s)
}

// The reader left behind is the one that gives way: its generation and
// what was written since no longer fit together.
func TestPagedDropsReaderBehindWrites(t *testing.T) {
	s := open(t, t.TempDir())
	ctx := t.Context()
	const length = 4 * PageSize
	key := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return b.Put(key, 0, length, pattern('x')) })
	s.limits.PinnedBytes = 2 * length
	replyCtx, reply := WithReplyRead(ctx, false)
	defer reply.Close()
	s.CaptureReply(replyCtx)
	err := s.Read(ctx, func(v *View) error {
		for i := range 2 {
			update(t, s, func(b *Batch) error { return b.Put(key, 0, length, pattern('y'+byte(i))) })
			if i == 1 {
				if cause := context.Cause(v.Context()); !errors.Is(cause, ErrBusy) {
					t.Errorf("publication left stale reader context usable: %v", cause)
				}
				if stats := s.Stats(); stats.PinnedBytes != 0 || stats.Current[response] != streamBytes {
					t.Errorf("drop must release the pin and retain the active read buffer: %+v", stats)
				}
			}
			if err := s.Read(ctx, func(v *View) error { return v.Copy(key, io.Discard) }); err != nil {
				return fmt.Errorf("head reader %d: %w", i, err)
			}
		}
		if err := reply.Read(ctx, func(*View) error {
			t.Error("dropped reply entered its read callback")
			return nil
		}); !errors.Is(err, ErrBusy) {
			t.Errorf("read started after its pin was dropped: %v", err)
		}
		return v.Copy(key, io.Discard)
	})
	if !errors.Is(err, ErrBusy) || strings.Contains(err.Error(), "head reader") {
		t.Fatalf("stale reader kept its pin: %v", err)
	}
	checkReleased(t, s)
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key, strings.Repeat("z", length))
}

// Only what a published generation added can sit beside a pinned one.
// Writes that never published, and a copy the store already had, must not
// push a reader out.
func TestPagedUnpublishedWritesKeepReaders(t *testing.T) {
	s := open(t, t.TempDir())
	ctx := t.Context()
	const length = 4 * PageSize
	key := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return b.Put(key, 0, length, pattern('x')) })
	s.limits.PinnedBytes = 5 * length
	failed := errors.New("abandoned")
	err := s.Read(ctx, func(v *View) error {
		for range 3 {
			base := s.Current()
			err := s.Update(ctx, base, Position{base.Index + 1, 1, base.Sequence + 1}, func(b *Batch) error {
				if err := b.Put(Key{Space: Fact, Owner: 2}, 0, length, pattern('y')); err != nil {
					return err
				}
				return failed
			})
			if !errors.Is(err, failed) {
				return fmt.Errorf("abandoned update: %w", err)
			}
		}
		for i := range 3 {
			update(t, s, func(b *Batch) error { return b.Put(Key{Space: Fact, Owner: 3 + uint64(i)}, 0, length, pattern('x')) })
		}
		if stats := s.Stats(); stats.PinnedBytes != length {
			return fmt.Errorf("pin accounting: %+v", stats)
		}
		return v.Copy(key, io.Discard)
	})
	if err != nil {
		t.Fatal(err)
	}
	checkReleased(t, s)
}

func TestPagedSubscription(t *testing.T) {
	s := open(t, t.TempDir())
	first := Key{Space: Event, Seq: 1}
	second := Key{Space: Event, Seq: 2}
	update(t, s, func(b *Batch) error { return put(b, first, "old") })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// Publish while the old view is still delivering its final record.
	cursor, err := s.Subscribe(ctx, Key{Space: Event}, func(_ context.Context, v *View, row Record) (bool, error) {
		if row.Key == first {
			update(t, s, func(b *Batch) error { return put(b, second, "new") })
			return true, nil
		}
		return false, io.ErrShortWrite
	})
	if !errors.Is(err, io.ErrShortWrite) || cursor != first {
		t.Fatalf("partial cursor: %+v %v", cursor, err)
	}
	var data bytes.Buffer
	cursor, err = s.Subscribe(ctx, cursor, func(_ context.Context, v *View, row Record) (bool, error) { return false, v.Copy(row.Key, &data) })
	if err != nil || cursor != second || data.String() != "new" {
		t.Fatalf("resumed event: %+v %v", cursor, err)
	}
	checkReleased(t, s)
}

func TestPagedSubscriptionResumesWithinCommit(t *testing.T) {
	cfg := limits
	cfg.Lifetime = 100 * time.Millisecond
	s, err := Open(t.TempDir(), cluster, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	first := Key{Space: Event, Seq: 1, Ordinal: 0}
	second := Key{Space: Event, Seq: 1, Ordinal: 1}
	update(t, s, func(b *Batch) error {
		if err := put(b, first, "first"); err != nil {
			return err
		}
		return put(b, second, "second")
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var firstCount, secondCount int
	cursor, err := s.Subscribe(ctx, Key{Space: Event}, func(readCtx context.Context, _ *View, row Record) (bool, error) {
		switch row.Key {
		case first:
			firstCount++
			return true, nil
		case second:
			secondCount++
			if secondCount == 1 {
				<-readCtx.Done()
				return false, readCtx.Err()
			}
			return false, nil
		default:
			return false, ErrCorrupt
		}
	})
	if err != nil || cursor != second || firstCount != 1 || secondCount != 2 {
		t.Fatalf("cursor %+v, first %d, second %d, error %v", cursor, firstCount, secondCount, err)
	}
	checkReleased(t, s)
}

func checkReleased(t *testing.T, s *Store) {
	t.Helper()
	stats := s.Stats()
	t.Logf("working set %+v", stats)
	if stats.Current != [pools]int64{} || stats.PinnedBytes != 0 || stats.Readers != 0 {
		t.Fatalf("leaked stream or pin: %+v", stats)
	}
	for _, peak := range stats.Peak {
		if peak > poolSize {
			t.Fatalf("pool overflow: %d", peak)
		}
	}
}

func TestPagedAdmission(t *testing.T) {
	s := open(t, t.TempDir())
	ctx := t.Context()
	var read func(int) error
	read = func(n int) error {
		if n > 0 {
			return s.Read(ctx, func(*View) error { return read(n - 1) })
		}
		// A bulk reader past the quota waits for a slot instead of being
		// refused; control reads still pass.
		waiting, stop := context.WithTimeout(ctx, 20*time.Millisecond)
		defer stop()
		if err := s.Read(waiting, func(*View) error { return nil }); errors.Is(err, ErrBusy) || !errors.Is(err, context.DeadlineExceeded) {
			return fmt.Errorf("bulk quota: %v", err)
		}
		return s.ReadControl(ctx, func(*View) error { return nil })
	}
	if err := read((poolSize - controlReserve) / streamBytes); err != nil {
		t.Fatal(err)
	}
	checkReleased(t, s)

	// A waiting reader runs as soon as a slot frees.
	slots := (poolSize - controlReserve) / streamBytes
	hold, held := make(chan struct{}), make(chan struct{}, slots)
	done := make(chan error, slots)
	for range slots {
		go func() {
			done <- s.Read(ctx, func(*View) error { held <- struct{}{}; <-hold; return nil })
		}()
	}
	for range slots {
		<-held
	}
	queued := make(chan error, 1)
	go func() { queued <- s.Read(ctx, func(*View) error { return nil }) }()
	select {
	case err := <-queued:
		t.Fatalf("read ran past a full pool: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(hold)
	if err := <-queued; err != nil {
		t.Fatalf("waiting reader: %v", err)
	}
	for range slots {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	checkReleased(t, s)
	base := s.Current()
	err := s.Update(ctx, base, Position{1, 1, 1}, func(b *Batch) error {
		_ = b.Put(Key{Space: Fact}, 0, 5, strings.NewReader("123"))
		return nil
	})
	if !errors.Is(err, io.ErrUnexpectedEOF) || s.Current() != base {
		t.Fatalf("short staging published: %v", err)
	}
	for _, budget := range []*int64{&s.limits.PinnedBytes, &s.limits.SnapshotBytes} {
		saved := *budget
		*budget = PageSize
		err = s.Update(ctx, base, Position{1, 1, 1}, func(b *Batch) error { return b.Put(Key{Space: Fact}, 0, PageSize+1, pattern('z')) })
		*budget = saved
		if !errors.Is(err, ErrBusy) || s.Current() != base {
			t.Fatalf("unreadable root admitted: %v", err)
		}
		if err := s.Collect(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec("VACUUM"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec("PRAGMA max_page_count=64"); err != nil {
		t.Fatal(err)
	}
	err = s.Update(ctx, base, Position{1, 1, 1}, func(b *Batch) error { return b.Put(Key{Space: Fact}, 0, 1<<20, pattern('y')) })
	if err == nil || s.Current() != base {
		t.Fatalf("capacity failure published: %v", err)
	}
	checkReleased(t, s)
}

func TestCancelledInputTransaction(t *testing.T) {
	s := open(t, t.TempDir())
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := s.InputStep(ctx, s.Current(), func(v *View) error {
		v.readPool().SetMaxOpenConns(1)
		cancel()
		// Getting the only connection back proves database/sql has already
		// rolled the step back before its next statement.
		conn, err := v.readPool().Conn(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		var n int
		err = v.step.Tx.QueryRow("SELECT 1").Scan(&n)
		if !errors.Is(err, sql.ErrTxDone) {
			t.Fatalf("rollback: %v", err)
		}
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("input error: %v", err)
	}
	checkReleased(t, s)
}

func TestPagedPrivateStep(t *testing.T) {
	t.Run("read-only command input", func(t *testing.T) {
		s := open(t, t.TempDir())
		ctx := t.Context()
		key := Key{Space: Fact, Owner: 1}
		old := s.Current()
		update(t, s, func(b *Batch) error { return put(b, key, "original") })
		base := s.Current()
		if err := s.InputStep(ctx, old, func(*View) error { return nil }); !errors.Is(err, ErrBase) {
			t.Fatalf("admitted stale command base: %v", err)
		}
		var extra bytes.Buffer
		err := s.InputStep(ctx, base, func(v *View) error {
			for range StepPages {
				if err := v.Copy(key, io.Discard); err != nil {
					t.Fatal(err)
				}
			}
			return v.Copy(key, &extra)
		})
		if !errors.Is(err, ErrBusy) || extra.Len() != 0 || s.Stats().StepReads != StepPages || s.Current() != base {
			t.Fatalf("input overrun: %v, bytes=%d, stats=%+v", err, extra.Len(), s.Stats())
		}
		checkReleased(t, s)
	})
	t.Run("stream reservation before I/O", func(t *testing.T) {
		s := open(t, t.TempDir())
		ctx := t.Context()
		key := Key{Space: Fact, Owner: 1}
		update(t, s, func(b *Batch) error { return put(b, key, "original") })
		prepareIndex(t, s)
		binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("stream"))}
		src := io.NewSectionReader(strings.NewReader("payload"), 0, 7)
		run := func(b *Batch, c *Cursor) (bool, error) {
			for range StepPages - 1 {
				if err := b.View().Copy(key, io.Discard); err != nil {
					return false, err
				}
			}
			return true, b.Put(key, 0, 7, src)
		}
		if _, _, err := s.StepIndexed(ctx, binding, 0, run); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.StepIndexed(ctx, binding, 0, run); !errors.Is(err, ErrBusy) || s.Current() != binding.Base {
			t.Fatalf("unreserved input: %v", err)
		}
		if n, err := src.Seek(0, io.SeekCurrent); err != nil || n != 0 {
			t.Fatalf("read %d bytes without a reservation: %v", n, err)
		}
	})
	t.Run("aggregate read and write budget", func(t *testing.T) {
		s := open(t, t.TempDir())
		ctx := t.Context()
		key := Key{Space: Fact, Owner: 1}
		update(t, s, func(b *Batch) error { return put(b, key, "one") })
		prepareIndex(t, s)
		binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("mixed"))}
		run := func(extra bool) func(*Batch, *Cursor) (bool, error) {
			return func(b *Batch, c *Cursor) (bool, error) {
				for i := range StepPages / 2 {
					if err := b.View().Copy(key, io.Discard); err != nil {
						return false, err
					}
					if err := put(b, Key{Space: Fact, Owner: uint64(i + 2)}, "two"); err != nil {
						return false, err
					}
				}
				if extra {
					var dst bytes.Buffer
					err := b.View().Copy(key, &dst)
					if !errors.Is(err, ErrBusy) || dst.Len() != 0 {
						t.Fatalf("unreserved read: %v (%d bytes)", err, dst.Len())
					}
					src := strings.NewReader("x")
					err = b.Put(key, 0, 1, src)
					if !errors.Is(err, ErrBusy) || src.Len() != 1 {
						t.Fatalf("unreserved write: %v (%d bytes left)", err, src.Len())
					}
					return false, err
				}
				return true, nil
			}
		}
		if _, _, err := s.StepIndexed(ctx, binding, 0, run(true)); err != nil {
			t.Fatal(err)
		}
		if _, _, err := s.StepIndexed(ctx, binding, 0, run(true)); !errors.Is(err, ErrBusy) || s.Current() != binding.Base {
			t.Fatalf("over-budget step published: %v", err)
		}
		if seal, _, err := s.StepIndexed(ctx, binding, 0, run(false)); err != nil || seal.Steps != 2 {
			t.Fatalf("retry: %+v %v", seal, err)
		}
		if stats := s.Stats(); stats.StepReads != 32 || stats.StepWrites != 32 {
			t.Fatalf("page counts: %+v", stats)
		}
	})
	t.Run("fixed continuation", func(t *testing.T) {
		var cursor Cursor
		for _, state := range []any{struct{ Names []string }{}, struct{ Next string }{}, [1025]byte{}} {
			if err := cursor.SaveProgram(state); !errors.Is(err, ErrBase) {
				t.Fatalf("accepted %T: %v", state, err)
			}
		}
		s := open(t, t.TempDir())
		src, work := Key{Space: Column}, Key{Space: Work}
		long := strings.Repeat("x", PageSize+1)
		update(t, s, func(b *Batch) error { return put(b, src, long) })
		base := s.Current()
		for _, write := range []func(*Batch) error{
			func(b *Batch) error { return put(b, work, long) },
			func(b *Batch) error { return b.Link(work, 0, src) },
		} {
			err := s.Update(t.Context(), base, Position{2, 1, 2}, write)
			if !errors.Is(err, ErrCorrupt) || s.Current() != base {
				t.Fatalf("oversized private fact: %v", err)
			}
		}
	})
	t.Run("derived value across collection", func(t *testing.T) {
		dir := t.TempDir()
		s := open(t, dir)
		ctx := t.Context()
		src, out := Key{Space: Column, Owner: 1}, Key{Space: Fragment, Owner: 2}
		value := strings.Repeat("x", 65*PageSize+17)
		update(t, s, func(b *Batch) error { return put(b, src, value) })
		prepareIndex(t, s)
		binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("compose"))}
		run := func(b *Batch, c *Cursor) (bool, error) {
			return b.Compose(c, out, Part{Text: "prefix"}, Part{Key: src}, Part{Text: "suffix"})
		}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, run)
			if err != nil {
				t.Fatal(err)
			}
			if done {
				if err := s.Publish(ctx, binding, seal); err != nil {
					t.Fatal(err)
				}
				break
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = open(t, dir)
			if err := s.Collect(ctx); err != nil {
				t.Fatal(err)
			}
		}
		checkValue(t, s, out, "prefix"+value+"suffix")
	})
	t.Run("rebound reducer", func(t *testing.T) {
		s := open(t, t.TempDir())
		key := Key{Space: Column, Owner: 1}
		other := Key{Space: Column, Owner: 2}
		prefix := `{"payload":"` + strings.Repeat("a", 32*PageSize)
		update(t, s, func(b *Batch) error {
			if err := put(b, key, prefix+`","name":"before"}`); err != nil {
				return err
			}
			return put(b, other, prefix+`","name":"after!"}`)
		})
		prepareIndex(t, s)
		binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("rebind"))}
		run := func(b *Batch, c *Cursor) (bool, error) {
			if c.Scan.Offset != 0 {
				if err := b.Link(key, 0, other); err != nil {
					return false, err
				}
			}
			_, done, err := b.View().MatchStrings(key, &c.Scan, [2]string{"name", "after!"})
			return done, err
		}
		for step := range 3 {
			_, _, err := s.StepIndexed(t.Context(), binding, 0, run)
			if step < 2 && err != nil || step == 2 && !errors.Is(err, ErrCorrupt) {
				t.Fatalf("step %d: %v", step, err)
			}
		}
	})
	t.Run("resumable reads", func(t *testing.T) {
		dir := t.TempDir()
		s := open(t, dir)
		ctx := t.Context()
		key := Key{Space: Column, Owner: 1}
		data := `{"large":"` + strings.Repeat("x", 65*PageSize) + `","name":"match"}`
		update(t, s, func(b *Batch) error { return put(b, key, data) })
		prepareIndex(t, s)
		binding := Binding{Base: s.Current(), Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("scan"))}
		var offset int64
		run := func(b *Batch, c *Cursor) (bool, error) {
			v := b.View()
			var out bytes.Buffer
			if err := v.Copy(key, &out); !errors.Is(err, ErrBase) || out.Len() != 0 {
				t.Fatalf("atomic read consumed %d bytes: %v", out.Len(), err)
			}
			if _, err := io.Copy(&out, v.Reader(key)); !errors.Is(err, ErrBase) || out.Len() != 0 {
				t.Fatalf("pull reader consumed %d bytes: %v", out.Len(), err)
			}
			if !errors.Is(v.Verify(), ErrBase) || b.step.pages != 64 || c.Scan.Offset != offset {
				t.Fatal("uncheckpointed read or lost continuation")
			}
			mask, done, err := v.MatchStrings(key, &c.Scan, [2]string{"name", "match"})
			if err != nil {
				return false, err
			}
			if !done {
				if mask != 0 || c.Scan.Offset <= offset || c.Scan.Offset-offset > 32*PageSize {
					t.Fatalf("offset %d to %d, mask %d", offset, c.Scan.Offset, mask)
				}
				offset = c.Scan.Offset
				return false, nil
			}
			if mask != 1 || offset != 64*PageSize || c.Scan != (StringScan{}) {
				t.Fatalf("final match %d after %d bytes", mask, offset)
			}
			// Sealing resumes partway through the first new object.
			// The next digest must start with a clean hash state.
			if err := b.Put(Key{Space: Fact, Owner: 1}, 0, 40*PageSize, bytes.NewReader(make([]byte, 40*PageSize))); err != nil {
				return false, err
			}
			return true, put(b, key, "matched")
		}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, run)
			if err != nil || s.Current() != binding.Base {
				t.Fatalf("private scan: %v", err)
			}
			if done {
				if err := s.Publish(ctx, binding, seal); err != nil {
					t.Fatal(err)
				}
				break
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			s = open(t, dir)
		}
		checkValue(t, s, key, "matched")
	})

	dir := t.TempDir()
	s := open(t, dir)
	key := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return put(b, key, "original") })
	prepareIndex(t, s)
	base := s.Current()
	binding := Binding{Base: base, Next: Position{2, 1, 2}, Command: sha256.Sum256([]byte("request"))}
	advance := func(b *Batch, c *Cursor) (bool, error) {
		c.Ordinal++
		return true, put(b, key, "replaced")
	}
	ctx := t.Context()
	if seal, done, err := s.StepIndexed(ctx, binding, 0, advance); err != nil || done || seal.Steps != 1 {
		t.Fatalf("clone: %+v %v", seal, err)
	}
	interrupted := errors.New("interrupted")
	if _, _, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) {
		if _, err := advance(b, c); err != nil {
			return false, err
		}
		return false, interrupted
	}); !errors.Is(err, interrupted) {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, dir)
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) {
		return false, b.Put(key, 0, 64*PageSize+1, pattern(0))
	}); !errors.Is(err, ErrBusy) {
		t.Fatalf("over-budget step: %v", err)
	}
	partial, done, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) {
		var got bytes.Buffer
		if err := b.View().Copy(key, &got); err != nil {
			return false, err
		}
		if got.String() != "original" || c.Ordinal != 0 {
			t.Fatal("torn checkpoint")
		}
		return advance(b, c)
	})
	if err != nil || done || partial.Steps != 2 {
		t.Fatalf("resume: %+v %v", partial, err)
	}
	if err := s.Publish(ctx, binding, partial); err == nil {
		t.Fatal("published unfinished work")
	}
	digest := sha256.Sum256([]byte("replaced"))
	res, err := s.db.Exec("UPDATE pages SET data=? WHERE object=(SELECT id FROM objects WHERE digest=?)", []byte("corrupt!"), digest[:])
	if err != nil {
		t.Fatal(err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("corrupted %d private pages: %v", n, err)
	}
	if _, _, err := s.StepIndexed(ctx, binding, 0, advance); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("accepted corrupt private value: %v", err)
	}
	if _, err := s.db.Exec("UPDATE private_work SET state=zeroblob(length(state))"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.StepIndexed(ctx, binding, 0, advance); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("accepted corrupt checkpoint: %v", err)
	}
	checkValue(t, s, key, "original")
	if s.Current() != base {
		t.Fatal("damaged private state became visible")
	}
}
func TestBarrierResolvesInterruptedPreparation(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := open(t, dir)
	update(t, s, func(*Batch) error { return nil })
	prepareIndex(t, s)
	key := Key{Space: Fact, Owner: 1}
	prepare := func(term uint64, value string) (Binding, Seal) {
		t.Helper()
		base := s.Current()
		binding := Binding{Base: base, Next: Position{base.Index + 1, term, base.Sequence + 1}, Command: sha256.Sum256([]byte(value))}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, _ *Cursor) (bool, error) {
				return true, put(b, key, value)
			})
			if err != nil {
				t.Fatal(err)
			}
			if done {
				return binding, seal
			}
		}
	}
	committed, seal := prepare(2, "committed")
	if err := s.Publish(ctx, committed, seal); err != nil {
		t.Fatal(err)
	}
	abandoned, seal := prepare(2, "abandoned")
	if err := s.Confirm(ctx, abandoned, seal); err != nil {
		t.Fatal(err)
	}
	base := abandoned.Base
	unfinished := Binding{Base: base, Next: Position{base.Index + 1, 2, base.Sequence + 1}, Command: sha256.Sum256([]byte("unfinished"))}
	if _, done, err := s.StepIndexed(ctx, unfinished, 0, func(*Batch, *Cursor) (bool, error) { return true, nil }); err != nil || done {
		t.Fatalf("initial step %v %v", done, err)
	}
	gen := scalar(t, s, "SELECT gen FROM active")
	want := base
	want.Position = Position{base.Index + 1, 3, base.Sequence}
	if err := s.ApplyBarrier(ctx, base, want.Position); err != nil {
		t.Fatal(err)
	}
	if s.Current() != want || gen >= 0 || scalar(t, s, "SELECT gen FROM active") != gen {
		t.Fatal("barrier changed the indexed generation or published the wrong root")
	}
	if scalar(t, s, "SELECT count(*) FROM private_work") != 0 || scalar(t, s, "SELECT count(*) FROM confirmations") != 0 {
		t.Fatal("barrier retained private work or confirmations for the previous position")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, dir)
	if s.Current() != want {
		t.Fatal("barrier root did not survive reopen")
	}
	checkValue(t, s, key, "committed")
	successor, seal := prepare(3, "successor")
	if err := s.Publish(ctx, successor, seal); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key, "successor")
}

func TestConfirmedRecovery(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	s := open(t, dir)
	key := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return put(b, key, "old") })
	prepareIndex(t, s)
	base := s.Current()
	stage := func(term uint64, value string) (Binding, Seal) {
		t.Helper()
		binding := Binding{Base: base, Next: Position{2, term, 2}, Command: sha256.Sum256([]byte(value))}
		for {
			seal, done, err := s.StepIndexed(ctx, binding, 0, func(b *Batch, c *Cursor) (bool, error) { return true, put(b, key, value) })
			if err != nil {
				t.Fatal(err)
			}
			if done {
				return binding, seal
			}
		}
	}
	binding, want := stage(2, "new")
	for range 2 {
		if err := s.Confirm(ctx, binding, want); err != nil {
			t.Fatal(err)
		}
	}
	other, seal := stage(2, "conflict")
	if err := s.Confirm(ctx, other, seal); !errors.Is(err, ErrBase) {
		t.Fatal(err)
	}
	later, next := stage(3, "successor")
	if err := s.Confirm(ctx, later, next); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, dir)
	if err := s.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key, "old")
	got, err := s.RecoverConfirmed(ctx, binding)
	if err != nil || got != want {
		t.Fatalf("recovery: %+v %v", got, err)
	}
	if err := s.Publish(ctx, binding, got); err != nil {
		t.Fatal(err)
	}
	checkValue(t, s, key, "new")
	if scalar(t, s, "SELECT count(*) FROM confirmations") != 0 {
		t.Fatal("unresolved pin after commit")
	}
}

// A writer whose request is cancelled mid-statement must not leave the
// store unable to write (12-14 stall: every write SQLITE_BUSY until restart).
func TestPagedCancelledWritersKeepStoreWritable(t *testing.T) {
	s := open(t, t.TempDir())
	deadline := time.Now().Add(3 * time.Second)
	for i := 0; time.Now().Before(deadline); i++ {
		ctx, cancel := context.WithTimeout(t.Context(), time.Duration(i%3000)*time.Microsecond)
		base := s.Current()
		_ = s.Update(ctx, base, Position{base.Index + 1, 1, base.Sequence + 1}, func(b *Batch) error {
			for j := range 40 {
				if err := put(b, Key{Space: Fact, Owner: uint64(i), Seq: uint64(j)}, strings.Repeat("x", 3000)); err != nil {
					return err
				}
			}
			return nil
		})
		cancel()
	}
	update(t, s, func(b *Batch) error { return put(b, Key{Space: Fact, Owner: 1 << 40}, "final") })
}

func TestPagedBulkReaderPool(t *testing.T) {
	s := open(t, t.TempDir())
	k := Key{Space: Fact, Owner: 1}
	update(t, s, func(b *Batch) error { return put(b, k, "committed") })
	// Occupy the writer and one read connection. Both direct and bounded
	// reads must still complete against the committed generation.
	ctx, cancel := context.WithTimeout(t.Context(), limits.Lifetime)
	defer cancel()
	writer, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err := s.Save(ctx, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if err := s.Read(ctx, (*View).Verify); err != nil {
		t.Fatal(err)
	}
	first, err := s.readers.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	read := func(v *View) error {
		var got bytes.Buffer
		if err := v.Copy(k, &got); err != nil {
			return err
		}
		if got.String() != "committed" {
			return ErrCorrupt
		}
		return nil
	}
	if err := s.InputStep(ctx, s.Current(), read); err != nil {
		t.Fatal(err)
	}
	if err := s.ReadControl(ctx, read); err != nil {
		t.Fatal(err)
	}
	if err := s.Read(ctx, func(v *View) error {
		if err := read(v); err != nil {
			return err
		}
		return v.ReadStep(read)
	}); err != nil {
		t.Fatal(err)
	}
}
func TestReadBackupExcludesWriter(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir)
	var busy, frames, done int
	if err := s.db.QueryRow("PRAGMA wal_checkpoint(TRUNCATE)").Scan(&busy, &frames, &done); err != nil || busy != 0 || frames != 0 {
		t.Fatal("checkpoint", busy, frames, err)
	}
	err := ReadBackup(t.Context(), dir, func(*View) error {
		t.Fatal("read a live projection with empty WAL")
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "stopped projection") {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	err = ReadBackup(t.Context(), dir, func(*View) error {
		if writer, err := Open(dir, cluster, limits); err == nil {
			writer.Close()
			t.Fatal("writer entered during rehearsal")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	open(t, dir)
}

// Retention's file cleanup may be inside a read when the queue stops. Close
// used to refuse at once and leave the database open.
func TestCloseWaitsForARunningRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := Open(t.TempDir(), cluster, limits)
		if err != nil {
			t.Fatal(err)
		}
		update(t, s, func(*Batch) error { return nil })
		read := func() (end chan struct{}) {
			end = make(chan struct{})
			go s.ReadControl(t.Context(), func(*View) error { <-end; return nil })
			synctest.Wait()
			return end
		}
		end := read()
		if err := s.Close(); !errors.Is(err, ErrBusy) {
			t.Fatalf("closed under a read that never ends: %v", err)
		}
		closed := make(chan error, 1)
		go func() { closed <- s.Close() }()
		synctest.Wait()
		select {
		case err := <-closed:
			t.Fatalf("did not wait for the read: %v", err)
		default:
		}
		close(end)
		if err := <-closed; err != nil {
			t.Fatal(err)
		}
	})
}
