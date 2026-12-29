package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestFinishedFileSweepsReleaseUnusedFences(t *testing.T) {
	e := newEnv(t)
	for i := 1; i <= 3; i++ {
		file := ref(i)
		must(t, e.q.FileStored(e.ctx, file))
		e.clock.Advance(DefaultFileRetention + time.Hour)
		files, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
		must(t, err)
		if len(files) != 1 || files[0] != file {
			t.Fatalf("sweep %d: %v", i, files)
		}
		must(t, e.q.FinishFileSweep(e.ctx, files))
	}
	if n := len(e.q.fence); n != 0 {
		t.Fatalf("three sweeps with no in-flight file checks left %d digest fences", n)
	}
}

func TestFileFencePruningKeepsFencesForActiveChecks(t *testing.T) {
	e := newEnv(t)
	oldOnly, sweptAgain := ref(1), ref(2)
	begin := func() uint64 {
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		return e.q.beginFileCheck()
	}
	sweep := func(want int, files ...contract.FileRef) {
		t.Helper()
		for _, f := range files {
			must(t, e.q.FileStored(e.ctx, f))
		}
		e.clock.Advance(DefaultFileRetention + time.Hour)
		removed, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
		must(t, err)
		if len(removed) != want {
			t.Fatalf("swept %d files, want %d", len(removed), want)
		}
		must(t, e.q.FinishFileSweep(e.ctx, removed))
	}

	first := begin()
	sweep(2, oldOnly, sweptAgain)
	second := begin()
	sweep(1, sweptAgain)
	if !e.q.fileFenced(oldOnly, first) || e.q.fileFenced(oldOnly, second) {
		t.Fatal("first sweep should fence only the older check")
	}
	e.q.endFileCheck(first)
	sweep(0)
	if _, kept := e.q.fence[oldOnly.SHA256]; kept {
		t.Fatal("obsolete digest fence was kept")
	}
	if !e.q.fileFenced(sweptAgain, second) {
		t.Fatal("pruning the first sweep removed a newer fence for the active check")
	}
	e.q.endFileCheck(second)
	sweep(0)
	if n := len(e.q.fence); n != 0 {
		t.Fatalf("no checks remain, but %d digest fences were kept", n)
	}
}
