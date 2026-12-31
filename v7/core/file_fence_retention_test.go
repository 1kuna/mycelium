package core

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestDemoteIfIdleRechecksTheQueue(t *testing.T) {
	e := newEnv(t)
	const idle = 30 * time.Minute
	held, uploaded, idleRef := ref(1), ref(2), ref(3)
	e.blobs.add(held, uploaded, idleRef)
	for _, r := range []contract.FileRef{held, uploaded, idleRef} {
		must(t, e.q.FileStored(e.ctx, r))
	}
	e.clock.Advance(idle)
	cutoff := e.clock.Now().Add(-idle)
	candidates, err := e.q.IdleFiles(cutoff)
	must(t, err)
	if len(candidates) != 3 {
		t.Fatalf("eligible uploads: %v", candidates)
	}
	e.clock.Advance(time.Second)
	s := spec("consumer")
	s.Files = contract.FileManifest{"input": held}
	e.submit(s)
	must(t, e.q.FileStored(e.ctx, uploaded))
	e.reopen()
	for _, r := range candidates {
		want := r == idleRef
		called := false
		ok, err := e.q.DemoteIfIdle(r.SHA256, cutoff, func() error {
			called = true
			return nil
		})
		must(t, err)
		if called != want || ok != want {
			t.Fatalf("demotion returned %v and unlinked %v for %s, want %v", ok, called, r.SHA256, want)
		}
	}
}

func TestFileFencePruning(t *testing.T) {
	e := newEnv(t)
	begin := func() uint64 {
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		return e.q.beginFileCheck()
	}
	sweep := func(files ...contract.FileRef) {
		t.Helper()
		for _, f := range files {
			must(t, e.q.FileStored(e.ctx, f))
		}
		e.clock.Advance(DefaultFileRetention + time.Hour)
		removed, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
		must(t, err)
		if len(removed) != len(files) {
			t.Fatalf("swept %v, want %v", removed, files)
		}
		for _, f := range files {
			if !slices.Contains(removed, f) {
				t.Fatalf("swept %v, missing %v", removed, f)
			}
		}
		must(t, e.q.FinishFileSweep(e.ctx, removed))
	}

	for i := 1; i <= 3; i++ {
		sweep(ref(i))
	}
	if n := len(e.q.fence); n != 0 {
		t.Fatalf("three sweeps with no in-flight file checks left %d digest fences", n)
	}

	oldOnly, sweptAgain := ref(4), ref(5)
	first := begin()
	sweep(oldOnly, sweptAgain)
	second := begin()
	sweep(sweptAgain)
	if !e.q.fileFenced(oldOnly, first) || e.q.fileFenced(oldOnly, second) {
		t.Fatal("first sweep should fence only the older check")
	}
	e.q.endFileCheck(first)
	sweep()
	if _, kept := e.q.fence[oldOnly.SHA256]; kept {
		t.Fatal("obsolete digest fence was kept")
	}
	if !e.q.fileFenced(sweptAgain, second) {
		t.Fatal("pruning the first sweep removed a newer fence for the active check")
	}
	e.q.endFileCheck(second)
	sweep()
	if n := len(e.q.fence); n != 0 {
		t.Fatalf("no checks remain, but %d digest fences were kept", n)
	}
}
