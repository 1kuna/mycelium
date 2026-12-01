package myce

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type workerTestRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
	state  string
}

// testWaitTimeout bounds real I/O and goroutine synchronization, not scheduler time.
// Passing tests return as soon as their condition is true, even on a quiet laptop.
const testWaitTimeout = 60 * time.Second

func await(t testing.TB, f func() bool) {
	t.Helper()
	timeout := time.After(testWaitTimeout)
	for {
		if f() {
			return
		}
		select {
		case <-timeout:
			t.Fatalf("%s: worker condition not met within %s", t.Name(), testWaitTimeout)
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// workerWithPreparedCheckpoint synchronizes real filesystem setup for tests of
// process behavior. A single start may legitimately defer preparation after its
// I/O budget; Worker.Run retries it, but these tests call start directly.
// Force that path, then consume the completed operation on the caller's start.
// Scheduling and production I/O budgets remain unchanged.
func workerWithPreparedCheckpoint(t *testing.T, w Worker, store *workerStore, payload Job) Worker {
	t.Helper()
	if !needsCheckpoint(&payload) {
		return w
	}
	release := make(chan struct{})
	w.checkpointPrepare = func(value Job) (string, error) {
		<-release
		return prepareCheckpoint(value)
	}
	// This fixture forces a timeout; use a short injected budget, then restore policy.
	budget := store.nasPrepare.timeout
	store.nasPrepare.timeout = time.Millisecond
	var process *process
	var err error
	await(t, func() bool {
		process, err = w.start(store, payload)
		return !errors.Is(err, errWorkerCheckpoint) || !strings.Contains(err.Error(), "input copy pending")
	})
	store.nasPrepare.timeout = budget
	close(release)
	if process != nil || !errors.Is(err, errWorkerCheckpoint) || store.checkpointUnavailable {
		t.Fatalf("blocked preparation must defer startup: process=%v err=%v unavailable=%v", process, err, store.checkpointUnavailable)
	}
	pending := store.nasPrepare.pending
	if pending == nil {
		t.Fatal("timed-out preparation lost its pending filesystem operation")
	}
	select {
	case <-pending.done:
	case <-time.After(testWaitTimeout):
		t.Fatal("released checkpoint preparation did not finish")
	}
	w.checkpointPrepare = func(Job) (string, error) {
		return "", errors.New("completed checkpoint preparation was repeated")
	}
	return w
}

// Direct-start fixtures must join asynchronous inputs just as the attempt actor
// retries them. Only input-pending is consumed: checkpoint faults and every
// other launch result still reach the caller's original assertions unchanged.
func startAfterFixtureInputs(t *testing.T, w Worker, store *workerStore, job Job) (*process, error) {
	t.Helper()
	return startAfterFixtureInputsContext(t, context.Background(), w, store, job)
}

func startAfterFixtureInputsContext(t *testing.T, ctx context.Context, w Worker, store *workerStore, job Job) (*process, error) {
	t.Helper()
	for {
		p, err := w.startContext(ctx, store, job)
		if !errors.Is(err, errWorkerCheckpoint) || !strings.Contains(err.Error(), "input copy pending") {
			return p, err
		}
		if p != nil {
			t.Fatal("input preparation returned a process before joining")
		}
		store.extensionFiles.mu.Lock()
		pending := store.extensionFiles.pending
		store.extensionFiles.mu.Unlock()
		if pending == nil {
			t.Fatal("input preparation lost its pending operation")
		}
		select {
		case <-pending.done:
		case <-time.After(testWaitTimeout):
			t.Fatal("fixture input preparation did not finish")
		}
	}
}

func (w Worker) start(s *workerStore, j Job) (*process, error) {
	return w.startContext(context.Background(), s, j)
}
