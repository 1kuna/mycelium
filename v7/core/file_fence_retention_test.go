package core

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestCanceledReuseDoesNotRenewRetention(t *testing.T) {
	e := newEnv(t)
	file := ref(1)
	e.blobs.add(file)
	must(t, e.q.FileStored(e.ctx, file))
	before, _, err := e.q.FileLastUse(file.SHA256)
	must(t, err)
	e.clock.Advance(time.Second)

	checking, continueCheck := make(chan struct{}), make(chan struct{})
	e.blobs.mu.Lock()
	e.blobs.statEntered, e.blobs.block = checking, continueCheck
	e.blobs.mu.Unlock()
	ctx, cancel := context.WithCancel(e.ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := e.q.FileReused(ctx, file)
		result <- err
	}()
	<-checking
	e.q.mu.Lock()
	close(continueCheck)
	cancel()
	e.q.mu.Unlock()
	if err := <-result; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled HEAD returned %v", err)
	}
	after, _, err := e.q.FileLastUse(file.SHA256)
	must(t, err)
	if !after.Equal(before) {
		t.Fatal("canceled HEAD renewed retention")
	}
}

func TestFileIdleRechecksTheQueue(t *testing.T) {
	e := newEnv(t)
	const idle = 30 * time.Minute
	held, uploaded, idleRef := ref(1), ref(2), ref(3)
	e.blobs.add(held, uploaded, idleRef)
	for _, r := range []contract.FileRef{held, uploaded, idleRef} {
		must(t, e.q.FileStored(e.ctx, r))
	}
	e.clock.Advance(idle)
	cutoff := e.clock.Now().Add(-idle)
	for _, r := range []contract.FileRef{held, uploaded, idleRef} {
		seen, found, err := e.q.FileLastUse(r.SHA256)
		must(t, err)
		if !found || seen.After(cutoff) {
			t.Fatalf("upload %s not eligible: seen %s, found %v", r.SHA256, seen, found)
		}
	}
	e.clock.Advance(time.Second)
	s := spec("consumer")
	s.Files = contract.FileManifest{"input": held}
	e.submit(s)
	must(t, e.q.FileStored(e.ctx, uploaded))
	e.reopen()
	for _, r := range []contract.FileRef{held, uploaded, idleRef} {
		want := r == idleRef
		ok, err := e.q.FileIdle(r.SHA256, cutoff)
		must(t, err)
		if ok != want {
			t.Fatalf("file %s idle = %v, want %v", r.SHA256, ok, want)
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

func TestBatchReuseRenewsOnlyStoredFilesAcrossRestart(t *testing.T) {
	e := newEnv(t)
	files := []contract.FileRef{ref(1), ref(2), ref(3)}
	for _, r := range files[:2] {
		e.blobs.add(r)
		must(t, e.q.FileStored(e.ctx, r))
	}
	e.clock.Advance(DefaultFileRetention + time.Second)
	reused, err := e.q.ReuseFiles(e.ctx, files, e.blobs.Stat)
	must(t, err)
	if !slices.Equal(reused, files[:2]) {
		t.Fatalf("confirmed %v, want %v", reused, files[:2])
	}
	e.reopen()
	dropped, err := e.q.CondemnFiles(e.ctx, e.clock.Now())
	must(t, err)
	if len(dropped) != 0 {
		t.Fatalf("sweep after restart condemned %v", dropped)
	}
}

func TestBatchReuseChecksTheFenceAfterLookingUpBytes(t *testing.T) {
	e := newEnv(t)
	older, recent := ref(1), ref(2)
	e.blobs.add(older, recent)
	must(t, e.q.FileStored(e.ctx, older))
	e.clock.Advance(DefaultFileRetention + time.Second)
	must(t, e.q.FileStored(e.ctx, recent))
	recentBefore, _, err := e.q.FileLastUse(recent.SHA256)
	must(t, err)
	e.clock.Advance(time.Second)
	reused, err := e.q.ReuseFiles(e.ctx, []contract.FileRef{older, recent}, func(ctx context.Context, r contract.FileRef) (bool, error) {
		if r == recent {
			// Condemnation can run here because lookup owns no decision turn.
			got, err := e.q.CondemnFiles(ctx, e.clock.Now())
			must(t, err)
			if !slices.Equal(got, []contract.FileRef{older}) {
				t.Fatalf("condemned %v", got)
			}
		}
		return e.blobs.Stat(ctx, r)
	})
	if len(reused) != 0 || code(err) != contract.CodeFileStoreBusy {
		t.Fatalf("acknowledged batch crossing a sweep: %v, %v", reused, err)
	}
	recentAfter, _, err := e.q.FileLastUse(recent.SHA256)
	must(t, err)
	if !recentAfter.Equal(recentBefore) {
		t.Fatal("a refused batch advanced retention for another file")
	}
}
