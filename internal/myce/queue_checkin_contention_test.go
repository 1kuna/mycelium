package myce

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCheckinWALSyncContention(t *testing.T) {
	const child = "MYCE_TEST_CHECKIN_WAL_SYNC"
	if os.Getenv(child) != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCheckinWALSyncContention$", "-test.v", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), child+"=1", "GORACE=atexit_sleep_ms=0")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("WAL sync child: %v\n%s", err, out)
		}
		t.Logf("%s", out)
		return
	}

	dir := t.TempDir()
	var armed atomic.Bool
	var syncs atomic.Int64
	firstSync := make(chan struct{})
	installQueueRootSyncHook(t, func(syncFile func() int32) int32 {
		if armed.Load() {
			if syncs.Add(1) == 1 {
				close(firstSync)
			}
			// Inject device queueing at the real WAL xSync boundary. The laptop
			// alone cannot reliably generate a multi-hundred-ms device tail.
			time.Sleep(400 * time.Millisecond)
		}
		return syncFile()
	})
	clock := &fakeClock{now: time.Date(2026, 11, 28, 16, 44, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(dir, "queue.db"), dir, clock, WithCheckpointAvailability(func() bool { return true }))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	input := submitVerificationInput(t, q)
	var checkins [2]Checkin
	for i := range checkins {
		m := machine(fmt.Sprintf("checkin-worker-%d", i), "fake")
		check(t, q, m, nil)
		checkins[i] = Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
	}
	if err := q.update(func() error {
		for i := range checkins {
			c := &checkins[i]
			m := c.Machine
			for j := range 8 {
				id := fmt.Sprintf("running-%d-%d", i, j)
				q.touchJob(id)
				q.s.Jobs[id] = &Job{ID: id, Spec: input, State: "running", FileTransport: true, Attempt: 1, Machine: m.ID, Session: m.Session}
				c.Attempts = append(c.Attempts, AttemptReport{Execution: Execution{ID: id, Attempt: 1}, Session: m.Session})
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	drainAdmissionWait(t, q)
	var synchronous int
	if err := q.db.QueryRow("PRAGMA synchronous").Scan(&synchronous); err != nil || synchronous != 2 {
		t.Fatalf("writer synchronous=%d: %v", synchronous, err)
	}

	// Bounded, real same-filesystem writes run during the HTTP load. Reuse
	// one buffer and file so the workload does not grow shared scratch.
	pressure, err := os.Create(filepath.Join(dir, "device-load"))
	if err != nil {
		t.Fatal(err)
	}
	defer pressure.Close()
	block := make([]byte, 1<<20)
	for i := range block {
		block[i] = byte(i % 251)
	}
	stop := make(chan struct{})
	writes := make(chan int, 1)
	writeErr := make(chan error, 1)
	go func() {
		count := 0
		defer func() { writes <- count }()
		for i := range 256 {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := pressure.WriteAt(block, int64(i%8)*int64(len(block))); err != nil {
				writeErr <- err
				return
			}
			if err := pressure.Sync(); err != nil {
				writeErr <- err
				return
			}
			count++
			// Pace the writer so it overlaps the whole short request burst.
			time.Sleep(20 * time.Millisecond)
		}
	}()
	stopWrites := sync.OnceFunc(func() { close(stop) })
	defer stopWrites()

	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	client := (Client{URL: server.URL, Token: "test"}).WithoutRetries()
	clock.Advance(time.Second)
	armed.Store(true)
	background := make(chan error, 1)
	go func() { background <- q.update(func() error { q.s.Front++; return nil }) }()
	awaitQueueWrite(t, firstSync)
	writesDone := make(chan error, 12)
	for i := range cap(writesDone) {
		go func() {
			if i%2 == 0 {
				s := input
				s.SubmissionKey = fmt.Sprintf("contended-submit-%d", i)
				writesDone <- client.Call(t.Context(), "POST", "/api/jobs", s, nil)
			} else {
				ref := FileRef{SHA256: fmt.Sprintf("%064x", i), SizeBytes: 1}
				writesDone <- client.Call(t.Context(), "POST", "/api/files/input-claims", map[string]any{"project": input.Project, "file": ref}, nil)
			}
		}()
	}
	finished := make(chan time.Duration, len(checkins))
	checkinErr := make(chan error, len(checkins))
	for _, c := range checkins {
		go func() {
			started := time.Now()
			err := client.Call(t.Context(), "POST", "/api/workers/checkin", c, nil)
			checkinErr <- err
			finished <- time.Since(started)
		}()
	}
	var durations []time.Duration
	for range checkins {
		if err := <-checkinErr; err != nil {
			t.Error(err)
		}
		durations = append(durations, <-finished)
	}
	for range cap(writesDone) {
		if err := <-writesDone; err != nil {
			t.Error(err)
		}
	}
	if err := <-background; err != nil {
		t.Error(err)
	}
	armed.Store(false)
	stopWrites()
	written := <-writes
	select {
	case err := <-writeErr:
		t.Fatal(err)
	default:
	}
	var saved state
	data, err := readQueueState(q.db, normalizedQueueMarker)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	for _, c := range checkins {
		m := c.Machine
		if contact := saved.ContactEvidence[m.ID]; contact.Session != m.Session || !contact.Seen.Equal(clock.Now()) {
			t.Fatalf("accepted worker contact missing from SQLite: %+v", contact)
		}
	}
	slices.Sort(durations)
	p99 := durations[len(durations)-1] // Nearest rank for this short burst.
	t.Logf("check-ins=%v p99=%s FULL WAL syncs=%d concurrent device writes=%d MiB", durations, p99, syncs.Load(), written)
	if written == 0 || syncs.Load() < 3 || p99 >= 2*time.Second {
		t.Fatal("check-in burst missed the under-2s p99 with concurrent durable write load")
	}
}
