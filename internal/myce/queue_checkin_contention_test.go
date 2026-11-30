package myce

import (
	"bytes"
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
	if !checkinWALSyncChild(t) {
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

// A mixed writer backlog with retained jobs, claims and live work. An
// in-flight FULL commit cannot be preempted, but later heartbeats should
// advance ahead of queued ordinary work. Measure every lock acquisition
// through the HTTP handler, including work after the durable commit.
func TestCheckinWALSyncBacklog(t *testing.T) {
	const syncDelay = 250 * time.Millisecond
	if !checkinWALSyncChild(t) {
		return
	}
	firstSync, releaseSync := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseSync) })
	var armed atomic.Bool
	var syncs atomic.Int64
	installQueueRootSyncHook(t, func(syncFile func() int32) int32 {
		if armed.Load() {
			if syncs.Add(1) == 1 {
				close(firstSync)
				<-releaseSync
			}
			// Model ~250ms contending writer turns (r6.68 p95 241ms),
			// with the delay at the real durable write boundary.
			time.Sleep(syncDelay)
		}
		return syncFile()
	})
	q, workers := productionCheckinFixture(t)
	defer release()
	attempts := make([]Execution, 0, 10200)
	if err := q.update(func() error {
		seedRetainedInputClaims(q, 11112)
		for id, j := range q.s.Jobs {
			if !terminal(j.State) {
				continue
			}
			// The worker sweeps only its own folders. Include released failed
			// executions whose dependencies still need a custody check.
			if j.Machine == workers[0].ID {
				j = q.touchJob(id)
				j.State = "failed"
				q.touchSubmission(submissionDigest(j.Spec.Project, j.Spec.SubmissionKey)).Job = j
				attempts = append(attempts, Execution{ID: id, Attempt: j.Attempt})
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	drainAdmissionWait(t, q)
	asynchronousAdmissionWait(t, q)

	type checkinTiming struct{ duration, wait time.Duration }
	checkinTimings := make(chan checkinTiming, len(workers))
	const writers, observations = 8, 2
	batchHolds := make(chan time.Duration, observations)
	q.observeRequest = func(route string, duration, wait, hold, _ time.Duration) {
		switch route {
		case "POST /api/workers/checkin":
			checkinTimings <- checkinTiming{duration, wait}
		case "POST /api/workers/attempt-files/batch":
			batchHolds <- hold
		}
	}
	h := API{Queue: q, Token: "test"}.Handler()
	post := func(path string, data []byte) error {
		r := httptest.NewRequest("POST", path, bytes.NewReader(data)).WithContext(t.Context())
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("X-Myce-Start-Gate", startGateProtocol)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != 200 {
			return fmt.Errorf("%s: status %d: %s", path, w.Code, w.Body)
		}
		return nil
	}
	marshal := func(value any) []byte {
		data, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	batch := marshal(AttemptFilesBatchRequest{Machine: workers[0].ID, Attempts: attempts})
	checkins := make([][]byte, len(workers))
	for i, m := range workers {
		checkins[i] = marshal(backlogCheckin(i, m))
	}

	results := make(chan error, 1+writers+observations+len(workers))
	write := func(queued bool) {
		results <- q.update(func() error {
			if queued {
				for _, m := range workers {
					if contact := q.s.ContactEvidence[m.ID]; !contact.Seen.Equal(q.clock.Now()) {
						return fmt.Errorf("queued writer ran before worker %s published its contact", m.ID)
					}
				}
			}
			q.s.Front++
			return nil
		})
	}
	clock := q.clock.(*fakeClock)
	clock.Advance(time.Second)
	armed.Store(true)
	go write(false)
	awaitQueueWrite(t, firstSync)
	for range writers {
		go write(true)
	}
	for range observations {
		go func() { results <- post("/api/workers/attempt-files/batch", batch) }()
	}
	awaitContendingWriters(t, q, writers+observations)
	for _, body := range checkins {
		go func() { results <- post("/api/workers/checkin", body) }()
	}
	awaitContendingWriters(t, q, writers+observations+len(workers))
	release()
	for range cap(results) {
		if err := awaitQueueWrite(t, results); err != nil {
			t.Error(err)
		}
	}
	armed.Store(false)
	drainAdmissionWait(t, q)
	var maxWait, maxDuration, maxBatchHold time.Duration
	for range workers {
		timing := awaitQueueWrite(t, checkinTimings)
		maxWait, maxDuration = max(maxWait, timing.wait), max(maxDuration, timing.duration)
	}
	for range observations {
		maxBatchHold = max(maxBatchHold, awaitQueueWrite(t, batchHolds))
	}
	t.Logf("%d retained jobs, %d folders per batch, %d check-ins, %d FULL WAL syncs, max check-in wait %s, max request duration %s, max batch hold %s",
		10200, len(attempts), len(workers), syncs.Load(), maxWait, maxDuration, maxBatchHold)
	if got, want := syncs.Load(), int64(1+writers+len(workers)); got < want {
		t.Errorf("exercised %d WAL syncs, want at least %d", got, want)
	}
	// Keep the 2s operational target in the reported timings. The gate
	// measures mutex waits around real WAL I/O under the race detector, so
	// allow a second of host overhead above the target. This still catches
	// sustained stalls; the writer assertions above check priority directly.
	const backlogCeiling = 3 * time.Second
	if maxWait >= backlogCeiling {
		t.Errorf("check-in wait %s reached the %s gate ceiling (2s operational target)", maxWait, backlogCeiling)
	}
	if maxBatchHold >= syncDelay {
		t.Errorf("attempt-files batch held the mutex for %s, want under %s", maxBatchHold, syncDelay)
	}
	var saved state
	if err := json.Unmarshal(durableQueueRecord(t, q.db, "state"), &saved); err != nil {
		t.Fatal(err)
	}
	for _, m := range workers {
		if contact := saved.ContactEvidence[m.ID]; contact.Session != m.Session || !contact.Seen.Equal(clock.Now()) {
			t.Fatalf("accepted worker contact missing from SQLite: %+v", contact)
		}
	}
}

func checkinWALSyncChild(t *testing.T) bool {
	t.Helper()
	const child = "MYCE_TEST_CHECKIN_WAL_SYNC"
	if os.Getenv(child) == t.Name() {
		return true
	}
	cmd := exec.Command(os.Args[0], "-test.run=^"+t.Name()+"$", "-test.v", "-test.timeout=60s")
	cmd.Env = append(os.Environ(), child+"="+t.Name(), "GORACE=atexit_sleep_ms=0")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("WAL sync child: %v\n%s", err, out)
	}
	t.Logf("%s", out)
	return false
}

func awaitContendingWriters(t *testing.T, q *Queue, want int) {
	t.Helper()
	timeout := time.NewTimer(5 * time.Second)
	defer timeout.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for got := q.mu.progress().Waiting; got < int64(want); got = q.mu.progress().Waiting {
		select {
		case <-timeout.C:
			t.Fatalf("%d queued lock acquisitions, want %d", got, want)
		case <-ticker.C:
		}
	}
}
