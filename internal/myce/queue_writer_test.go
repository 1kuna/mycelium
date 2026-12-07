package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Hold the writer inside one commit, queue more requests, and release it.
// Everything that waited commits as one group: one root write, one answer each.
func TestWriteGroupCommitsWaitingRequestsTogether(t *testing.T) {
	q, _ := fixture(t)
	entered, resume := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	held, roots := false, 0
	q.observeQueueRow = func(query string, args []any) {
		if query != upsertQueueState || args[0] != "state" {
			return
		}
		mu.Lock()
		roots++
		first := !held
		held = true
		mu.Unlock()
		if first {
			close(entered)
			<-resume
		}
	}
	first := make(chan error, 1)
	go func() { first <- q.update(func() error { q.s.Front++; return nil }) }()
	awaitQueueWrite(t, entered)
	const waiting = 6
	results := make(chan error, waiting)
	for range waiting {
		go func() { results <- q.update(func() error { q.s.Front++; return nil }) }()
	}
	await(t, func() bool { return q.mu.progress().Waiting >= waiting })
	close(resume)
	if err := awaitQueueWrite(t, first); err != nil {
		t.Fatal(err)
	}
	for range waiting {
		if err := awaitQueueWrite(t, results); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if roots != 2 {
		t.Fatalf("%d root writes for one held commit and one waiting group, want 2", roots)
	}
	if q.s.Front != 1+waiting {
		t.Fatalf("front %d, want %d", q.s.Front, 1+waiting)
	}
}

// A failing request in a group is undone alone; its neighbours commit.
func TestWriteGroupUndoesOnlyTheFailedRequest(t *testing.T) {
	q, clock := fixture(t)
	j := submit(t, q, spec("experiment"))
	refused := errors.New("refused")
	errs := enqueueTogether(t, q,
		func() error { return q.update(func() error { q.touchJob(j.ID).Reason = "kept"; return nil }) },
		func() error {
			return q.update(func() error {
				q.touchJob(j.ID).Reason = "undone"
				q.s.Front += 100
				return refused
			})
		},
		func() error { return q.update(func() error { q.s.Front++; return nil }) },
	)
	if errs[0] != nil || !errors.Is(errs[1], refused) || errs[2] != nil || q.s.Front != 2 || q.s.Jobs[j.ID].Reason != "kept" {
		t.Fatalf("errors=%v front=%d reason=%q", errs, q.s.Front, q.s.Jobs[j.ID].Reason)
	}
	q = reopenQueue(t, q, clock)
	if q.s.Front != 2 || q.s.Jobs[j.ID].Reason != "kept" {
		t.Fatalf("reopened front=%d reason=%q", q.s.Front, q.s.Jobs[j.ID].Reason)
	}
}

// A failed commit answers every member with the error and publishes nothing.
func TestWriteGroupFailedCommitPublishesNothing(t *testing.T) {
	q, _ := fixture(t)
	j := submit(t, q, spec("experiment"))
	before := q.s.Front
	if _, err := q.db.Exec(`CREATE TRIGGER reject_group BEFORE UPDATE ON queue_state BEGIN SELECT RAISE(ABORT,'test write failure'); END`); err != nil {
		t.Fatal(err)
	}
	err := q.update(func() error {
		q.touchJob(j.ID).Reason = "lost"
		q.s.Front++
		return nil
	})
	if err == nil {
		t.Fatal("write succeeded through a failing commit")
	}
	if q.s.Front != before || q.s.Jobs[j.ID].Reason == "lost" {
		t.Fatalf("failed commit left front=%d reason=%q", q.s.Front, q.s.Jobs[j.ID].Reason)
	}
	if got, _, err := q.jobSnapshotRead(j.ID); err != nil || got.Reason == "lost" {
		t.Fatalf("failed commit was published: %+v %v", got, err)
	}
}

// Hold the writer inside one commit, queue ops in order, then release them
// together so they form one group.
func enqueueTogether(t *testing.T, q *Queue, ops ...func() error) []error {
	t.Helper()
	entered, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()
	block := sync.OnceFunc(func() { close(entered); <-resume })
	q.observeQueueRow = func(query string, args []any) {
		if query == upsertQueueState && args[0] == "state" {
			block()
		}
	}
	hold := make(chan error, 1)
	go func() { hold <- q.update(func() error { q.s.Front++; return nil }) }()
	awaitQueueWrite(t, entered)
	replies := make([]chan error, len(ops))
	for i, op := range ops {
		replies[i] = make(chan error, 1)
		go func() { replies[i] <- op() }()
		awaitContendingWriters(t, q, i+1)
	}
	release()
	if err := awaitQueueWrite(t, hold); err != nil {
		t.Fatal(err)
	}
	result := make([]error, len(ops))
	for i, ch := range replies {
		result[i] = awaitQueueWrite(t, ch)
	}
	return result
}

// A later member checks its own deadline at its own clock reading; an
// earlier member's maintenance pass is not its fence. Another job's deadline
// comes due at the next group, whatever request it carries.
func TestWriteGroupMemberChecksItsOwnStartDeadline(t *testing.T) {
	q, clock := fixture(t)
	m := machine("worker", "xpu")
	s := spec("production")
	deadline := clock.Now().Add(time.Second)
	s.StartBy = &deadline
	j := submit(t, q, s)
	assigned := check(t, q, m, nil).Job
	if assigned == nil || assigned.ID != j.ID {
		t.Fatal("no offer for the deadline fixture")
	}
	errs := enqueueTogether(t, q,
		func() error {
			return q.update(func() error {
				q.maintain()
				clock.Advance(time.Second)
				return nil
			})
		},
		func() error { return q.Started(result(assigned, true)) },
	)
	if errs[0] != nil {
		t.Fatal(errs[0])
	}
	q.mu.RLock()
	started := q.s.Jobs[j.ID].StartedAt
	q.mu.RUnlock()
	if !errors.Is(errs[1], ErrStale) || started != nil {
		t.Fatalf("late Started = %v, persisted start=%v, cutoff=%v", errs[1], started, deadline)
	}
	waiting := spec("experiment")
	giveUp := clock.Now().Add(time.Second)
	waiting.GiveUpAt = &giveUp
	w := submit(t, q, waiting)
	clock.Advance(time.Second)
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	q.mu.RLock()
	state, reason := q.s.Jobs[w.ID].State, q.s.Jobs[w.ID].Reason
	q.mu.RUnlock()
	if state != "failed" || reason != "give-up time reached" {
		t.Fatalf("give-up did not apply at the next request: %s %q", state, reason)
	}
	// A fully dispatched parent's absolute window can't fail it while its
	// children run, so it is not due: no request re-plans for it (review #2800).
	parent := &Job{ID: "parent", State: "queued", Spec: s, Queued: clock.Now(), StartByExplicit: new(bool)}
	*parent.StartByExplicit = true
	parent.Spec.FanOut = &FanOut{Pieces: []FanOutPiece{{Key: "a"}}, MaxConcurrency: 1}
	parent.FanOut = &FanOutProgress{Next: 1, Children: []string{"child"}}
	child := &Job{ID: "child", State: "queued", Spec: spec("experiment"), Queued: clock.Now(), Batch: &BatchWork{Parent: "parent", Pieces: parent.Spec.FanOut.Pieces, Concurrency: 1}}
	clock.Advance(2 * time.Second)
	if err := q.update(func() error { q.putJob(parent.ID, parent); q.putJob(child.ID, child); return nil }); err != nil {
		t.Fatal(err)
	}
	if due := q.records.timers.scheduled[parent.ID]; !due.IsZero() {
		t.Fatalf("fully dispatched parent stays due at %v", due)
	}
}

// A failed member's claim edit never reaches an earlier member's copy.
func TestWriteGroupFailedMemberKeepsInputClaims(t *testing.T) {
	q, clock := fixture(t)
	refused := errors.New("member refused")
	claim := FileInputClaim{ID: "first", Project: "test", At: clock.Now()}
	errs := enqueueTogether(t, q,
		func() error {
			return q.update(func() error { q.editInputClaims(claim.ID)[claim.ID] = claim; return nil })
		},
		func() error {
			return q.update(func() error {
				changed := claim
				changed.Allocated = true
				q.editInputClaims(claim.ID)[claim.ID] = changed
				return refused
			})
		},
		func() error { return q.update(func() error { q.s.Front++; return nil }) },
	)
	if errs[0] != nil || !errors.Is(errs[1], refused) || errs[2] != nil {
		t.Fatal(errs)
	}
	q = reopenQueue(t, q, clock)
	if got := q.s.FileInputClaims[claim.ID]; got.ID == "" || got.Allocated {
		t.Fatalf("reopened claim = %+v after failed edit", got)
	}
}

// Two members edit one job; a failed commit restores the pre-group row.
func TestWriteGroupFailedCommitRestoresFirstTouch(t *testing.T) {
	q, _ := fixture(t)
	j := submit(t, q, spec("experiment"))
	before := q.s.Jobs[j.ID].Reason
	if _, err := q.db.Exec(`CREATE TRIGGER reject_group_first_touch BEFORE UPDATE ON queue_state WHEN NEW.key LIKE 'jobs/%' BEGIN SELECT RAISE(ABORT,'test write failure'); END`); err != nil {
		t.Fatal(err)
	}
	requests := []*writeRequest{
		{ctx: context.Background(), fn: func() error { q.touchJob(j.ID).Reason = "first"; return nil }},
		{ctx: context.Background(), fn: func() error { q.touchJob(j.ID).Reason = "second"; return nil }},
	}
	q.mu.waiting.Add(int64(len(requests)))
	q.applyWriteGroup(requests)
	if requests[0].err == nil || requests[1].err == nil || q.s.Jobs[j.ID].Reason != before {
		t.Fatalf("group errors = [%v, %v], restored reason = %q, want %q", requests[0].err, requests[1].err, q.s.Jobs[j.ID].Reason, before)
	}
}

// A group is one shared-queue change, and a follower replays it exactly.
func TestWriteGroupIsOneSharedChange(t *testing.T) {
	pg := startProofPostgres(t)
	a := pg.authority(t)
	ctx := t.Context()
	turn, err := a.acquire(ctx, "group-review", "", time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	bind := func(path string) {
		db, err := openQueueSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		if err := (&sharedQueueMember{replica: db, authority: a}).bindReplica(ctx); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "queue.db")
	if err := PrepareStateRoots(filepath.Dir(path), path+".uploads"); err != nil {
		t.Fatal(err)
	}
	bind(path)
	w := &sharedQueueWriter{authority: a, turn: turn, timeout: 5 * time.Second}
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	q, err := openQueue(path, t.TempDir(), clock, w, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	before := w.sequence
	ops := []func() error{
		func() error { return q.update(func() error { q.s.Front += 2; return nil }) },
		func() error { return q.update(func() error { q.s.Front += 3; return nil }) },
	}
	for _, err := range enqueueTogether(t, q, ops...) {
		if err != nil {
			t.Fatal(err)
		}
	}
	// One sequence for the held write and one for the two waiting requests.
	if w.sequence != before+2 {
		t.Fatalf("sequence %d, expected %d", w.sequence, before+2)
	}
	followerPath := filepath.Join(t.TempDir(), "queue.db")
	bind(followerPath)
	follower, err := openQueueSQLite(followerPath)
	if err != nil {
		t.Fatal(err)
	}
	defer follower.Close()
	if err := a.changes(ctx, 0, w.sequence, func(c sharedQueueChange) error {
		return replaySharedQueueChange(ctx, follower, c)
	}); err != nil {
		t.Fatal(err)
	}
	leaderState := durableQueueRecord(t, q.db, "state")
	if copy := durableQueueRecord(t, follower, "state"); string(copy) != string(leaderState) {
		t.Fatalf("follower root differs from the leader")
	}
}

// Evidence maintenance planned before a group must not overwrite a sample an
// earlier member of that group committed.
func TestWriteGroupEvidenceExpiryKeepsEarlierCheckin(t *testing.T) {
	q, clock := fixture(t)
	q.evidenceMaintenance.capacity = func(context.Context) (RetentionCapacity, error) {
		return RetentionCapacity{MemoryAvailableBytes: 1 << 40, DiskAvailableBytes: 1 << 40}, nil
	}
	m := machine("worker", "xpu")
	m.MemoryObservation = &HostMemoryObservation{TotalGB: 16, UsedGB: 4}
	if _, err := q.CheckinKeyed(keyedFixtureCheckin(Checkin{Machine: m, period: time.Second})); err != nil {
		t.Fatal(err)
	}
	drainEvidence(t, q)
	clock.Advance(8 * 24 * time.Hour)
	now := clock.Now()
	planned, apply := make(chan struct{}), make(chan struct{})
	applyPlan := sync.OnceFunc(func() { close(apply) })
	defer applyPlan()
	pause := sync.OnceFunc(func() { close(planned); <-apply })
	observeEvidenceApply = func(key string) {
		if key == "external_memory/"+m.ID {
			pause()
		}
	}
	defer func() { observeEvidenceApply = nil }()
	evidence := make(chan error, 1)
	go func() { evidence <- q.maintainEvidence(t.Context()) }()
	awaitQueueWrite(t, planned)

	entered, release := make(chan struct{}), make(chan struct{})
	releaseWriter := sync.OnceFunc(func() { close(release) })
	defer releaseWriter()
	held := make(chan error, 1)
	intentional := errors.New("hold ends without advancing the revision")
	go func() {
		held <- q.update(func() error {
			return q.withoutQueueMutex(func() error {
				close(entered)
				<-release
				return intentional
			})
		})
	}()
	awaitQueueWrite(t, entered)
	contacted := make(chan error, 1)
	go func() {
		_, err := q.CheckinKeyed(keyedFixtureCheckin(Checkin{Machine: m, period: time.Second}))
		contacted <- err
	}()
	hasPending := func(want int) bool {
		q.writer.mu.Lock()
		defer q.writer.mu.Unlock()
		return len(q.writer.pending) == want
	}
	await(t, func() bool { return hasPending(1) })
	applyPlan()
	await(t, func() bool { return hasPending(2) })
	releaseWriter()
	if err := awaitQueueWrite(t, held); !errors.Is(err, intentional) {
		t.Fatal(err)
	}
	if err := awaitQueueWrite(t, contacted); err != nil {
		t.Fatal(err)
	}
	if err := awaitQueueWrite(t, evidence); err != nil {
		t.Fatal(err)
	}
	q = reopenQueue(t, q, clock)
	contact := q.s.ContactEvidence[m.ID]
	ring := q.s.ExternalMemory[m.ID]
	if !contact.Seen.Equal(now) || ring == nil || !ring.LastAt.Equal(now) || len(ring.Buckets) == 0 {
		t.Fatalf("reopened contact %v, ring %+v, want sample at %v", contact.Seen, ring, now)
	}
}

// While a status projection is stalled and a direct holder owns the writer
// turn, cached status and job reads still answer from committed state.
func TestWriteGroupReadsProgressUnderProjectionPressure(t *testing.T) {
	q, clock := fixture(t)
	for i := range 300 {
		id := fmt.Sprintf("retained-%08d", i)
		q.s.Jobs[id] = &Job{ID: id, State: "succeeded", ReleaseConfirmed: true, Queued: clock.Now(), Spec: spec("experiment")}
	}
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	budgetHost(q, 256<<20, 3)
	pressureClock := &fakeClock{now: clock.Now()}
	handler := (API{Queue: q, Token: "test"}).handler("", pressureClock)
	paths := []string{"/api/status", "/api/jobs/retained-00000000"}
	request := func(path string) int {
		r := httptest.NewRequest("GET", path, nil)
		r.Header.Set("Authorization", "Bearer test")
		ctx, cancel := context.WithTimeout(r.Context(), testWaitTimeout)
		defer cancel()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r.WithContext(ctx))
		return w.Code
	}
	for _, path := range paths {
		if code := request(path); code != 200 {
			t.Fatalf("warm %s: %d", path, code)
		}
	}
	entered, release, projected := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var blocked atomic.Bool
	q.observeRead = func(kind string) {
		if kind == "status" && blocked.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	go func() { defer close(projected); request("/api/status?sections=jobs") }()
	<-entered
	recoverPressure := observationPressure(newObservationLimit(pressureClock, q), pressureClock, time.Nanosecond)
	q.mu.Lock()
	defer func() {
		q.mu.Unlock()
		recoverPressure()
		close(release)
		<-projected
	}()
	codes := make(chan int, 8*len(paths))
	var readers sync.WaitGroup
	for range 8 {
		for _, path := range paths {
			readers.Go(func() { codes <- request(path) })
		}
	}
	readers.Wait()
	close(codes)
	for code := range codes {
		if code != 200 {
			t.Fatalf("a cheap read answered %d under projection pressure", code)
		}
	}
}

// Concurrent check-ins and job reads over a large retained history keep every
// running attempt: same attempt, still running, no loss charged.
func TestWriteGroupKeepsRunningAttemptsUnderHistoryContention(t *testing.T) {
	q, workers := candidateCostFixture(t)
	for i := 160; i < 1200; i++ {
		source := q.s.Jobs[fmt.Sprintf("retained-%03d", i%160)]
		j := *source
		j.ID = fmt.Sprintf("retained-%04d", i)
		q.s.Jobs[j.ID] = &j
	}
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	clock := q.clock.(*fakeClock)
	for range 5 {
		clock.Advance(time.Second)
		var traffic sync.WaitGroup
		for i, worker := range workers {
			traffic.Go(func() {
				report := AttemptReport{Execution: Execution{ID: fmt.Sprintf("running-%d", i), Attempt: 1}, Session: worker.Session, Started: true}
				if _, err := q.CheckinContext(t.Context(), Checkin{Machine: worker, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{report}}); err != nil {
					t.Error(err)
				}
			})
		}
		for i := range 30 {
			traffic.Go(func() {
				if _, _, err := q.jobSnapshotRead(fmt.Sprintf("queued-%03d", i)); err != nil {
					t.Error(err)
				}
			})
		}
		traffic.Wait()
	}
	for i := range workers {
		j := q.s.Jobs[fmt.Sprintf("running-%d", i)]
		if j.State != "running" || j.Attempt != 1 || j.Losses != 0 {
			t.Fatalf("contention interrupted %s: %s attempt=%d losses=%d", j.ID, j.State, j.Attempt, j.Losses)
		}
	}
}

// A history sweep cancelled behind a writer returns promptly and writes
// nothing; the next sweep leaves the summary and removes the record.
func TestWriteGroupCancelledHistorySweepWritesNothing(t *testing.T) {
	q, clock := fixture(t)
	if err := q.ConfigureLogRetention(0); err != nil {
		t.Fatal(err)
	}
	j := submit(t, q, spec("experiment"))
	if err := q.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	clock.Advance(jobRecordRetention + time.Second)
	check(t, q, machine("worker", "fake"), nil)
	summaries := func() (n int) {
		if err := q.db.QueryRow("SELECT count(*) FROM job_summaries WHERE id=?", j.ID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	ctx, cancel := context.WithCancel(t.Context())
	q.mu.Lock()
	sweep := make(chan error, 1)
	go func() { sweep <- q.pruneJobHistory(ctx) }()
	await(t, func() bool { return q.mu.progress().Waiting > 0 })
	cancel()
	err := awaitQueueWrite(t, sweep)
	q.mu.Unlock()
	if !errors.Is(err, context.Canceled) || summaries() != 0 || q.s.Jobs[j.ID] == nil {
		t.Fatalf("cancelled sweep: err=%v summaries=%d", err, summaries())
	}
	if err := q.pruneJobHistory(t.Context()); err != nil {
		t.Fatal(err)
	}
	if summaries() != 1 || q.s.Jobs[j.ID] != nil {
		t.Fatalf("sweep after cancellation: summaries=%d retained=%t", summaries(), q.s.Jobs[j.ID] != nil)
	}
}

// A later member reads the record indexes as committed: a child an earlier
// member added keeps its after: parent from expiring.
func TestWriteGroupMemberSeesEarlierDependents(t *testing.T) {
	q, clock := fixture(t)
	if err := q.ConfigureLogRetention(0); err != nil {
		t.Fatal(err)
	}
	parent := submit(t, q, spec("experiment"))
	if err := q.Cancel(parent.ID); err != nil {
		t.Fatal(err)
	}
	clock.Advance(jobRecordRetention + time.Second)
	check(t, q, machine("worker", "fake"), nil)
	if q.expiryBlocked(parent.ID, q.s.Jobs[parent.ID], clock.Now()) {
		t.Fatal("fixture parent is not yet expirable")
	}
	child := spec("experiment")
	child.After = &PieceDependency{Job: parent.ID}
	var blocked bool
	errs := enqueueTogether(t, q,
		func() error {
			return q.update(func() error {
				q.putJob("child", &Job{ID: "child", State: "queued", Queued: clock.Now(), Spec: child})
				return nil
			})
		},
		func() error {
			return q.update(func() error {
				blocked = q.expiryBlocked(parent.ID, q.s.Jobs[parent.ID], q.clock.Now())
				return nil
			})
		},
	)
	if errs[0] != nil || errs[1] != nil || !blocked {
		t.Fatalf("errors = %v, parent kept for its child = %t", errs, blocked)
	}
}

// A control commit and a check-in reply progress during a cold job decode,
// even when the check-in's plan needs that record.
func TestWriteGroupControlCommitProgressesDuringColdDecode(t *testing.T) {
	q, clock := fixture(t)
	disableIdleCaptureForReadTest(q)
	s := spec("experiment")
	s.Resumable = false
	job := submit(t, q, s)
	checkin := Checkin{Machine: machine("control", "fake"), period: time.Second}
	q.s.Jobs["retained-000"] = &Job{ID: "retained-000", State: "paused", Queued: clock.Now(), Spec: spec("experiment")}
	if err := q.update(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	record := readGet(q.readRoot, "jobs/retained-000")
	if record.decoded.Load() {
		t.Fatal("fixture needs a lazy job publication")
	}
	decoding, resume := make(chan struct{}), make(chan struct{})
	go record.once.Do(func() { close(decoding); <-resume; record.value, _ = decodeReadJob(record.data) })
	<-decoding
	captured := make(chan struct{})
	observed := sync.OnceFunc(func() { close(captured) })
	q.observeRead = func(string) { observed() }
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	readDone := make(chan error, 1)
	go func() { _, _, err := q.statusSource(ctx, "retained-000", nil, false, false); readDone <- err }()
	<-captured
	writeDone := make(chan error, 1)
	go func() {
		request, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		reply, err := q.CheckinContext(request, checkin)
		if err != nil || request.Err() != nil || !reply.OwnerFreeze || len(reply.Attempts) != 0 {
			writeDone <- fmt.Errorf("check-in during cold decode: first-turn reply = %t, directives = %d, request = %v, error = %v", reply.OwnerFreeze, len(reply.Attempts), request.Err(), err)
			return
		}
		writeDone <- q.update(func() error { q.touchJob("retained-000").Spec.Name = "committed"; return nil })
	}()
	select {
	case err := <-writeDone:
		if err != nil {
			t.Error(err)
		}
	case <-ctx.Done():
		t.Error("a cold record decode blocked a control commit")
	}
	close(resume)
	if err := <-readDone; err != nil {
		t.Fatal(err)
	}
	q.observeRead = nil
	if got, _, err := q.jobSnapshotRead("retained-000"); err != nil || got.Spec.Name != "committed" {
		t.Fatal("the new root did not expose the commit", got, err)
	}
	if reply, err := q.CheckinContext(ctx, checkin); err != nil || reply.Job == nil || reply.Job.ID != job.ID {
		t.Fatalf("next check-in did not offer %s: %v, %v", job.ID, reply.Job, err)
	}
}

// Offer hydration runs off the writer; an environment offer whose files are
// missing is dropped rather than sent undeliverable.
func TestHydrateReplyDropsUnhydratableEnvironmentOffer(t *testing.T) {
	q, _ := fixture(t)
	reply := Reply{EnvironmentPlan: []EnvironmentRecipe{{Key: "missing", FilesRef: &FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 1}, Launch: &HostLaunch{Attempt: "missing"}}}}
	if err := q.hydrateReply(&reply); err != nil {
		t.Fatal(err)
	}
	if len(reply.EnvironmentPlan) != 0 {
		t.Fatalf("undeliverable environment offer kept: %+v", reply.EnvironmentPlan)
	}
}
