package core

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func (v *voters) fileSeen(ref contract.FileRef, at time.Time) {
	v.t.Helper()
	for _, d := range v.drivers[1:] {
		if err := d.LocalSnapshot(func(tx *store.Tx) error {
			var row store.File
			ok, err := tx.Get(store.Files, ref.SHA256, &row)
			if err == nil && (!ok || row.FileRef != ref || !row.Seen.Equal(at)) {
				v.t.Errorf("wrong file on voter: %+v, want %+v at %v", row, ref, at)
			}
			return err
		}); err != nil {
			v.t.Fatal(err)
		}
	}
}

func TestLeaderFileReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		file := ref(1)
		e.blobs.add(file)
		l.q.named = map[string]bool{}
		l.q.condemned[file.SHA256] = true
		base := l.applied
		stored := WithOperationID(t.Context(), "upload")
		ctx, cancel := context.WithCancel(stored)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- l.FileStored(ctx, file) }()
		v.holdProposal()
		if l.applied != base || l.q.named[file.SHA256] || len(done) != 0 {
			t.Fatal("upload published before commit")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		v.drain()
		if l.applied != base+1 || !l.q.named[file.SHA256] || !l.q.condemned[file.SHA256] {
			t.Fatal("upload lost the sweep fence or failed to publish after cancellation")
		}
		v.fileSeen(file, t0)
		reuse := WithOperationID(t.Context(), "reuse")
		if ok, err := drive(v, func() (bool, error) { return l.FileReused(reuse, file) }); ok || code(err) != contract.CodeFileStoreBusy {
			t.Fatalf("renewed condemned file: %t %v", ok, err)
		}
		delete(l.q.condemned, file.SHA256)
		e.clock.Advance(time.Minute)
		if ok, err := drive(v, func() (bool, error) { return l.FileReused(reuse, file) }); !ok || err != nil {
			t.Fatalf("renewal: %t %v", ok, err)
		}
		renewed := e.clock.Now()
		v.fileSeen(file, renewed)
		stats := e.blobs.stats
		l = v.failover(e.cfg)
		e.clock.Advance(time.Minute)
		if _, err := drive(v, func() (bool, error) { return false, l.FileStored(stored, file) }); err != nil {
			t.Fatal(err)
		}
		if ok, err := drive(v, func() (bool, error) { return l.FileReused(reuse, file) }); !ok || err != nil || e.blobs.stats != stats || l.applied != base+2 {
			t.Fatalf("receipt replay repeated storage work: %t %v", ok, err)
		}
		v.fileSeen(file, renewed)
		for _, tc := range []struct {
			ctx context.Context
			ref contract.FileRef
		}{{stored, file}, {reuse, ref(2)}} {
			if ok, err := drive(v, func() (bool, error) { return l.FileReused(tc.ctx, tc.ref) }); ok || !errors.Is(err, store.ErrOperationConflict) {
				t.Fatalf("reused receipt with changed method or file: %t %v", ok, err)
			}
		}
	})
}

func TestLeaderReuseDuringSweep(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		ctx := t.Context()
		file := ref(1)
		if ok, err := drive(v, func() (bool, error) { return l.FileReused(ctx, file) }); ok || err != nil {
			t.Fatalf("missing bytes: %t %v", ok, err)
		}
		e.blobs.add(file)
		resume, entered := make(chan struct{}), make(chan struct{})
		e.blobs.block, e.blobs.statEntered = resume, entered
		var ok bool
		var err error
		go func() { ok, err = l.FileReused(ctx, file) }()
		v.drain()
		select {
		case <-entered:
		default:
			t.Fatalf("stat never started: %v", err)
		}
		if !l.q.mu.TryLock() {
			close(resume)
			v.drain()
			t.Fatal("stat held the queue lock")
		}
		// A complete condemnation and release can leave condemned empty.
		l.q.epoch++
		l.q.fence[file.SHA256] = l.q.epoch
		l.q.mu.Unlock()
		v.checkin(l, workerRound(1), false)
		before := l.applied
		close(resume)
		v.drain()
		if ok || code(err) != contract.CodeFileStoreBusy || l.applied != before {
			t.Fatalf("renewed across a changed fence: %t %v", ok, err)
		}
		if found, err := drive(v, func() (bool, error) {
			_, found, err := l.IndexedFile(file.SHA256)
			return found, err
		}); found || err != nil {
			t.Fatalf("refused reuse indexed bytes: %v", err)
		}
	})
}

type failingStat struct {
	contract.Blobs
	err error
}

func (s failingStat) Stat(context.Context, contract.FileRef) (bool, error) {
	return false, s.err
}

func TestLeaderReuseUnavailable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		failure := errors.New("cannot stat file")
		e.cfg.Blobs = failingStat{e.blobs, failure}
		l := v.open(e.cfg)
		base := l.applied
		if ok, err := drive(v, func() (bool, error) {
			return l.FileReused(t.Context(), ref(1))
		}); ok || !errors.Is(err, failure) || l.applied != base {
			t.Fatalf("storage error became a hit or miss: %t %v", ok, err)
		}

		e.cfg.Blobs = e.blobs
		l = v.open(e.cfg)
		e.blobs.add(ref(1))
		resume, entered := make(chan struct{}), make(chan struct{})
		e.blobs.block, e.blobs.statEntered = resume, entered
		var ok bool
		var err error
		go func() { ok, err = l.FileReused(t.Context(), ref(1)) }()
		v.drain()
		select {
		case <-entered:
		default:
			t.Fatal("verification did not start")
		}
		next := v.failover(e.cfg)
		close(resume)
		v.drain()
		if ok || !errors.Is(err, shared.ErrUnavailable) || next.applied != base {
			t.Fatalf("old term renewed bytes after election: %t %v", ok, err)
		}
	})
}

func TestLeaderStoreCallbacks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		v := newVoters(t, e)
		l := v.open(e.cfg)
		ctx := t.Context()
		file := ref(1)
		e.blobs.add(file)
		// Exercise the callbacks with the contexts the store supplies.
		if _, err := drive(v, func() (bool, error) { return false, l.FileStored(ctx, file) }); err != nil {
			t.Fatal(err)
		}
		v.fileSeen(file, t0)
		for range 2 {
			e.clock.Advance(time.Minute)
			if ok, err := drive(v, func() (bool, error) { return l.FileReused(ctx, file) }); !ok || err != nil {
				t.Fatalf("fresh reuse: %t %v", ok, err)
			}
			v.fileSeen(file, e.clock.Now())
			if err := e.q.RecordStoreRefusal("queue", "upload", "free", 123); err != nil {
				t.Fatal(err)
			}
			if _, err := drive(v, func() (bool, error) {
				return false, l.RecordStoreRefusal("queue", "upload", "free", 123)
			}); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := drive(v, func() (bool, error) {
			return false, l.FileStored(WithOperationID(ctx, fileCallbackID), file)
		}); code(err) != contract.CodeRequestInvalid {
			t.Fatalf("caller could take callback receipt: %v", err)
		}
		for _, d := range v.drivers[1:] {
			if err := d.LocalSnapshot(func(tx *store.Tx) error {
				if n, err := tx.Count("receipts", ""); err != nil || n != 1 {
					t.Fatalf("callback receipts grew: %d %v", n, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
		next := v.failover(e.cfg)
		want, err := e.q.CapacityHistory(t0, e.clock.Now())
		if err != nil {
			t.Fatal(err)
		}
		got, err := drive(v, func() ([]contract.CapacityMiss, error) { return next.CapacityHistory(t0, e.clock.Now()) })
		if err != nil || len(got) != 2 || !reflect.DeepEqual(got, want) {
			t.Fatalf("refusals after election differ from standalone: %+v, want %+v, err %v", got, want, err)
		}
		stats := e.blobs.stats
		if ok, err := l.FileReused(ctx, file); ok || !errors.Is(err, shared.ErrUnavailable) || e.blobs.stats != stats {
			t.Fatalf("former leader checked bytes: %t %v", ok, err)
		}
	})
}
