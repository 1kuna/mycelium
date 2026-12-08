package myce

import (
	"context"
	"errors"
	"net/http/httptest"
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
		p, err := w.startContext(ctx, store, fixtureOffer(w, job))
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
	return w.startContext(context.Background(), s, fixtureOffer(w, j))
}

// fixtureOffer gives a hand-built job the memory pools a queue offer carries,
// sized from its declared needs.
func fixtureOffer(w Worker, j Job) Job {
	if j.Memory != nil {
		return j
	}
	m := localJobMachine(w, j)
	n := j.Spec.Needs
	host := hostNeed(&m, n.MemoryGB, n.HostMemoryGB)
	pools := MemoryPools{RAM: memoryPoolEstimate{TypicalGB: host, ChargeGB: host}, KeepGB: w.HostMemoryReserveGB}
	if j.Spec.MemoryLimitGB != nil {
		pools.LimitGB = *j.Spec.MemoryLimitGB
	}
	if !n.cpuOnly() && !m.UnifiedMemory {
		perCard := n.MemoryGB / float64(max(1, len(j.AllocatedDevices)))
		pools.Card = &memoryPoolEstimate{TypicalGB: perCard, ChargeGB: perCard}
	}
	j.Memory = &pools
	return j
}

// Storage journeys explicitly pass prepareCheckpoint; lifecycle fixtures use
// the shared synthetic default installed by TestMain.
func workerFixture(t *testing.T, q *Queue, prepare ...func(Job) (string, error)) *workerTestRun {
	t.Helper()
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	ctx, cancel := context.WithCancel(context.Background())
	run := &workerTestRun{cancel: cancel, done: make(chan struct{}), state: t.TempDir()}
	// Stop events carry absolute queue deadlines. Use the queue's clock so a
	// fake deadline cannot appear already expired to the worker.
	w := Worker{EnvironmentLimit: 1 << 20, StateDir: run.state, Clock: q.clock, Client: Client{URL: server.URL, Token: "test"}, Machine: machine("worker", "fake", "fixture-worker-host"), Interval: 5 * time.Millisecond}
	if len(prepare) > 0 {
		w.checkpointPrepare = prepare[0]
	}
	go func() { run.err = w.Run(ctx); close(run.done) }()
	t.Cleanup(func() {
		defer server.Close()
		cancel()
		s, _ := q.Snapshot()
		for _, j := range s.Jobs {
			_ = q.Cancel(j.ID)
		}
		await(t, func() bool {
			if clock, ok := q.clock.(*workerFakeClock); ok {
				clock.Advance(time.Millisecond)
			}
			select {
			case <-run.done:
				return true
			default:
				return false
			}
		})
		if run.err != nil {
			t.Error(run.err)
		}
	})
	return run
}
