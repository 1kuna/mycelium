//go:build !race

// Timing bounds are measured without the race detector, which slows SQLite
// decoding several-fold.

package core

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"modernc.org/sqlite"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func seed(t *testing.T, path string, finished, live int) {
	t.Helper()
	db, err := store.Open(path, contract.NewFakeClock(t0))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := spec("python", "train.py", "--epochs", "10")
	s.Class, s.Priority = "experiment", "experiment"
	s.Outputs = map[string]string{"model.pt": "model.pt"}
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range finished + live {
			j := &store.Job{ID: fmt.Sprintf("job%06d", i), Spec: s, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
			if i < finished {
				j.State, j.FinishedAt, j.Attempt = contract.StateSucceeded, tptr(t0.Add(-time.Hour)), 1
				j.Outputs = contract.FileManifest{"model.pt": ref(i + 1)}
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLoadMemberReads(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	// An unscoped scan still visits more jobs than any read budget below.
	const jobsPerState = 128
	const liveID = "work000001"
	pendingID := fmt.Sprintf("work%06d", jobsPerState)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := range 2 * jobsPerState {
			j := &store.Job{ID: fmt.Sprintf("work%06d", i), Spec: spec("work"), State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
			if i >= jobsPerState {
				j.Notify = "finished"
				j.State = contract.StateSucceeded
				j.FinishedAt = tptr(t0)
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
			if i > jobsPerState {
				if err := tx.RecordCompletion(j.ID, contract.WebhookOutcome{Delivered: true}); err != nil {
					return err
				}
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	must(t, e.prime(t.Context(), env.clock))
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	m := readMember(t, env, e)
	var full paged.ReadMeter
	must(t, e.data.Read(full.Context(t.Context()), func(v *paged.View) error {
		r := contract.WaitRequest{IDs: []string{liveID, pendingID, liveID}}
		q, _, err := m.projection(v, false)
		if err != nil {
			return err
		}
		want, moved, err := q.waitStates(r.IDs, r.After)
		if err != nil {
			return err
		}
		got, changed, err := m.waitAt(v, r)
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(got, want.WaitReply) || moved != changed {
			t.Fatalf("scoped wait %+v, full view %+v", got, want)
		}
		return nil
	}))
	if pages := full.Pages.Load(); pages <= 64 {
		t.Fatalf("full projection reads only %d pages, fixture cannot detect an unscoped read", pages)
	}
	e.waitPlan = waitPlanCache{}
	for round := range 3 {
		var wait, delivery paged.ReadMeter
		start := time.Now()
		reply, err := m.Wait(wait.Context(t.Context()), contract.WaitRequest{IDs: []string{liveID}})
		must(t, err)
		elapsed := time.Since(start)
		if len(reply.Jobs) != 1 || reply.Jobs[0].ID != liveID {
			t.Fatalf("reply: %+v", reply)
		}
		start = time.Now()
		heads, _, err := m.CompletionHeads(delivery.Context(t.Context()), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].Payload.JobID != pendingID {
			t.Fatalf("heads: %+v", heads)
		}
		t.Logf("round %d wait %d pages %d bytes %v delivery %d pages %d bytes %v", round, wait.Pages.Load(), wait.Bytes.Load(), elapsed, delivery.Pages.Load(), delivery.Bytes.Load(), time.Since(start))
		if round > 0 && (wait.Pages.Load() > 20 || delivery.Pages.Load() > 30) {
			t.Fatal("unrelated rows read on a warm pass")
		}
		checkinCommand(t, e, workerRound(uint64(round+1)), 2)
		if round == 2 {
			outcome := heads[0].Outcome
			outcome.Delivered = true
			must(t, m.RecordCompletionDelivery(t.Context(), heads[0].Payload.JobID, outcome))
			var ack paged.ReadMeter
			remaining, _, err := m.CompletionHeads(ack.Context(t.Context()), t0)
			must(t, err)
			if len(remaining) != 0 || ack.Pages.Load() > 64 {
				t.Fatalf("ack returned %d heads after %d pages", len(remaining), ack.Pages.Load())
			}
		}
	}
}

// Check-in updates the control image before retention enters the writer.
func TestLoadExpiryTurn(t *testing.T) {
	t.Parallel()
	e, event := checkDetachedSharedInput(t, false)
	must(t, e.primePlanner(t.Context(), 2))
	must(t, e.ensureRetention(t.Context()))
	in, err := event.Input()
	must(t, err)
	checkinCommand(t, e, workerRound(1), 2)
	f := workerChoices(e, 2)
	ctx := t.Context()
	var meter paged.ReadMeter
	owner := terminalOwner{clock: contract.SystemClock{}, ctx: ctx, term: 2, exec: e}
	candidate, _, err := owner.Decide(meter.Context(ctx), 2, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, true, nil)
	must(t, err)
	t.Logf("expiry writer prepare %v, publish %v, read %d bytes", candidate.Timing.Prepare, candidate.Timing.Apply, meter.Bytes.Load())
	if meter.Bytes.Load() >= 1<<20 {
		t.Fatal("expiry read the unrelated live family's payload")
	}
}

func TestLoadOpensRetainedQueueQuickly(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	seed(t, e.cfg.DB, 15000, 60)
	start := time.Now()
	q, err := Open(e.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("open took %s with 15,000 retained and 60 live jobs", d)
	}
	if len(q.jobs) != 60 {
		t.Fatalf("loaded %d live jobs", len(q.jobs))
	}
}

func TestLoadCheckinLatency(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	seed(t, e.cfg.DB, 0, 500)
	e.open()
	var lat []time.Duration
	held := map[string][]contract.AttemptReport{}
	for round := range 100 {
		for m := range 10 {
			id := fmt.Sprintf("m%02d", m)
			start := time.Now()
			r := e.checkin(id, "s", held[id]...)
			lat = append(lat, time.Since(start))
			for _, d := range r.Directives {
				if d.Action == contract.ActStart {
					held[id] = append(held[id], running(d.Ref))
				}
			}
		}
		if round%10 == 0 {
			e.tick()
		}
		e.clock.Advance(time.Second)
	}
	slices.Sort(lat)
	if p99 := lat[len(lat)*99/100]; p99 > 50*time.Millisecond {
		t.Fatalf("check-in p99 %s with 10 machines and 500 queued jobs", p99)
	}
}

// After downtime the retention backlog is large: expired file-index rows,
// finished jobs' logs and change-log entries. Finding and deleting it is disk
// work done beside the queue lock, in short transactions. A check-in that
// writes nothing never waits for it, and one that does waits for one batch.
// SQLite stops at the rows themselves here, so no result depends on speed.
func TestLoadRetentionBacklogLeavesCheckinsFree(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.db")
	seed(t, path, 60, 0)
	db, err := store.Open(path, contract.NewFakeClock(t0))
	must(t, err)
	const expired = 10 * pruneBatch
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range expired {
			f := store.File{FileRef: ref(10000 + i), Seen: t0}
			if err := tx.Put(store.Files, f.SHA256, f, t0.UnixNano()); err != nil {
				return err
			}
			id := fmt.Sprintf("job%06d", i%60)
			if _, err := tx.Append(store.Logs, store.LogRow{Job: id, Attempt: 1, At: t0, Text: "line\n"}, id, t0.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, errors.Join(err, db.Close()))
	path, err = filepath.EvalSymlinks(path) // the store opens the real file
	must(t, err)
	var row atomic.Pointer[func(deleted bool)] // called at each row retention reads or deletes
	var finished chan struct{}
	var checkpoint atomic.Bool
	name := "retention_row_" + newID()
	sqlite.MustRegisterScalarFunction(name, 1, func(_ *sqlite.FunctionContext, args []driver.Value) (driver.Value, error) {
		if fn := row.Load(); fn != nil {
			(*fn)(args[0] == int64(1))
		}
		return int64(1), nil
	})
	sqlite.RegisterConnectionHook(func(conn sqlite.ExecQuerierContext, dsn string) error {
		if !strings.Contains(dsn, filepath.ToSlash(path)+"?") {
			return nil
		}
		if strings.Contains(dsn, "?mode=rw&") {
			// The WAL's copy to the database locks a mutex that a stopped
			// transaction holds, and synctest never settles on a mutex.
			checkpoint.Store(true)
			<-finished
			return nil
		}
		hook := "PRAGMA query_only=OFF; CREATE TEMP VIEW files AS SELECT rowid AS rowid,* FROM main.files WHERE " + name + "(0); PRAGMA query_only=ON"
		if !strings.Contains(dsn, "mode=ro") {
			hook = ""
			for _, table := range []string{"files", "logs", "jobs", "changes"} {
				hook += "CREATE TEMP TRIGGER gone_" + table + " BEFORE DELETE ON main." + table + " BEGIN SELECT " + name + "(1); END;"
			}
		}
		_, err := conn.ExecContext(context.Background(), hook, nil)
		return err
	})
	synctest.Test(t, func(t *testing.T) {
		finished = make(chan struct{})
		defer close(finished)
		e := envFromDB(t, path)
		q := e.q
		q.mu.Lock()
		q.planning = true // no plan of its own beside the check-ins
		q.mu.Unlock()
		e.clock.Advance(100 * time.Hour)
		e.checkin("m0", "s")
		synctest.Wait()

		// Retention stops at every hundredth row it reads, and at a deleted row
		// each time one more than a batch has gone, until resume.
		var read, left atomic.Int64
		var deleting atomic.Bool
		left.Store(1)
		resume := make(chan struct{})
		at := func(deleted bool) {
			if deleted && left.Add(-1) == 0 || !deleted && read.Add(1)%100 == 0 {
				deleting.Store(deleted)
				<-resume
			}
		}
		row.Store(&at)
		defer row.Store(nil)
		beat := func() (answered bool) {
			t.Helper()
			go func() {
				if r, err := q.Checkin(e.ctx, contract.Checkin{Machine: "m0", Session: "s"}); err != nil || r.Period == 0 {
					t.Errorf("check-in %+v: %v", r, err)
				}
				answered = true
			}()
			synctest.Wait()
			return answered
		}
		// during runs work and, at each row where it stops, joins a machine,
		// which takes a commit. The machine has its answer by the next stop.
		during := func(what string, work func() error) {
			t.Helper()
			var done bool
			var failed error
			fail := func(problem string) {
				t.Helper()
				close(resume)
				t.Fatalf("%s: %s", what, problem)
			}
			left.Store(1)
			go func() { failed = work(); done = true }()
			stops, joined := 0, true
			for synctest.Wait(); !done; synctest.Wait() {
				if !joined {
					fail("a joining machine waits for more than one batch")
				}
				free := q.mu.state.TryLock()
				if free {
					q.mu.state.Unlock()
				}
				if !free || !beat() {
					fail("a check-in that writes nothing waits for retention")
				}
				stops++
				joined = false
				go func() {
					_, err := q.Checkin(e.ctx, contract.Checkin{Machine: fmt.Sprintf("%s-%d", what, stops), Session: "s", Inventory: &inventory})
					if err != nil {
						t.Error(err)
					}
					joined = true
				}()
				synctest.Wait()
				if !joined && !deleting.Load() {
					fail("a joining machine waits for retention's read")
				}
				if deleting.Load() {
					left.Store(pruneBatch + 1)
				}
				resume <- struct{}{}
			}
			must(t, failed)
			if !joined || stops < 10 {
				t.Errorf("%s: joined %v after %d stops", what, joined, stops)
			}
			t.Logf("%s: stopped at %d rows", what, stops)
		}
		if !checkpoint.Load() {
			t.Fatal("the WAL's checkpoint is not held back: this test would hang")
		}
		during("condemn", func() error {
			got, err := q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour))
			if err == nil && len(got) < expired {
				err = fmt.Errorf("condemned %d", len(got))
			}
			if err != nil {
				return err
			}
			return q.FinishFileSweep(e.ctx, got)
		})
		e.clock.Advance(RecordRetention) // the jobs expire too
		during("prune", func() error { return q.PruneRecords(e.ctx) })
	})
}

// Status and delivery project every live fan-out, and every piece's finish
// settles its parent. Its finished pieces have left memory; neither reads
// rows for them under the queue lock, so many partly finished fan-outs never
// hold check-ins up (#2853 blocker 7).
func TestLoadPartlyFinishedFanOutsLeaveCheckinsFree(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.q.Close()
	db, err := store.Open(e.cfg.DB, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	const parents, pieces, finished = 3, 256, 240
	s := spec("python", "piece.py")
	// Keep the pieces queued while the worker checks in.
	s.Needs.Tools = []string{"fixture-tool"}
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range parents {
			p := &store.Job{ID: fmt.Sprintf("fan%03d", i), Spec: s, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
			for k := range pieces {
				c := &store.Job{ID: fmt.Sprintf("fan%03d-%03d", i, k), Spec: s, State: contract.StateQueued, Queued: t0, WaitingSince: t0,
					Revision: 1, Parent: p.ID, Piece: fmt.Sprintf("p%03d", k)}
				if k < finished {
					c.State, c.Attempt, c.FinishedAt = contract.StateSucceeded, 1, tptr(t0.Add(-100*time.Hour))
				}
				p.Children = append(p.Children, c.ID)
				if err := tx.PutJob(c); err != nil {
					return err
				}
			}
			if err := tx.PutJob(p); err != nil {
				return err
			}
		}
		return nil
	})
	db.Close()
	if err != nil {
		t.Fatal(err)
	}
	e.open()
	q := e.q
	// Check-ins should exercise custody without publishing a background
	// plan that can replace the view's advice hook.
	q.mu.Lock()
	q.planning = true
	q.mu.Unlock()
	// Projection and cancellation staging run under the writer lock. Remove
	// the history reader while exercising them so any row lookup fails.
	withoutHistory := func(work func()) {
		q.mu.Lock()
		defer q.mu.Unlock()
		db := q.db
		q.db = nil
		defer func() { q.db = db }()
		work()
	}
	checkView := func(t *testing.T, v contract.View) {
		t.Helper()
		want := fmt.Sprintf("%d/%d pieces accepted, %d queued", finished, pieces, pieces-finished)
		i := slices.IndexFunc(v.Jobs, func(j contract.Job) bool { return j.ID == "fan000" })
		if i < 0 {
			t.Error("fan-out missing from view")
		} else if got := v.Jobs[i].Reason; got != want {
			t.Errorf("fan-out reason %q, want %q", got, want)
		}
	}
	withoutHistory(func() {
		v, _ := q.liveView(e.clock.Now(), 0)
		checkView(t, v)
	})
	t.Run("check-in during view", func(t *testing.T) {
		e.checkin("m0", "s")
		// Stop the view in advisory work, between live projection and
		// the retained read. A check-in must already have the queue free.
		entered, resume := make(chan struct{}), make(chan struct{})
		q.mu.Lock()
		q.portAdvice = func(id string, advice []string) []string {
			if id == "fan000" {
				close(entered)
				<-resume
			}
			return advice
		}
		q.mu.Unlock()
		done := make(chan struct{})
		go func() {
			defer close(done)
			v, err := q.View(e.ctx)
			if err != nil {
				t.Error(err)
				return
			}
			checkView(t, v)
		}()
		defer func() {
			close(resume)
			<-done
			q.mu.Lock()
			q.portAdvice = nil
			q.mu.Unlock()
		}()
		select {
		case <-entered:
		case <-done:
			t.Fatal("view did not reach fan-out advice")
		}
		if !q.mu.TryLock() {
			t.Fatal("view held the queue lock during fan-out advice")
		}
		q.mu.Unlock()
		reply, err := q.Checkin(e.ctx, contract.Checkin{Machine: "m0", Session: "s"})
		if err != nil || reply.Period == 0 {
			t.Fatalf("check-in during fan-out view: %+v, %v", reply, err)
		}
	})
	wantFailure := fmt.Sprintf("%d/%d pieces failed: p%03d,", pieces-finished, pieces, finished)
	for i := range parents {
		for k := finished; k < pieces; k++ {
			id := fmt.Sprintf("fan%03d-%03d", i, k)
			if i == 0 && k == pieces-1 {
				withoutHistory(func() {
					w, err := q.stage(func(w *txn) error {
						q.cancel(w, w.job(id), cancelRequested)
						return nil
					})
					must(t, err)
					if w == nil {
						t.Fatal("cancel staged no work")
					}
					j := w.jobs["fan000"]
					if j == nil || j.State != contract.StateFailed || !strings.HasPrefix(j.Reason, wantFailure) {
						t.Fatalf("staged fan-out settlement: %+v", j)
					}
				})
			}
			_, err := q.Cancel(e.ctx, id)
			must(t, err)
		}
	}
	j, err := q.Job(e.ctx, "fan000")
	if err != nil || j.State != contract.StateFailed || !strings.HasPrefix(j.Reason, wantFailure) {
		t.Fatalf("settled fan-out %+v: %v", j, err)
	}
}

// An unrelated status request used to reconstruct every observation's
// memory recipe, walking each historical file list on the writer connection.
func TestLoadConcurrentStatus(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := range 9 {
			id := fmt.Sprintf("history%d", i)
			s := spec("work")
			s.ExcludedMachines = []string{"worker"}
			if i > 0 {
				s.Files = contract.FileManifest{}
				for k := range 128 {
					s.Files[fmt.Sprint(k)] = ref(k + 1)
				}
			}
			j := &store.Job{ID: id, Spec: s, State: contract.StateSucceeded, Queued: t0, FinishedAt: tptr(t0), Revision: 1}
			if err := tx.PutJob(j); err != nil {
				return err
			}
			if i > 0 {
				o := contract.Observation{Job: id, At: t0, Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 1234, Clean: i == 1}}}
				if _, err := tx.Append(store.Observations, o, t0.UnixNano()); err != nil {
					return err
				}
			}
		}
		return nil
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	checkinCommand(t, e, workerRound(1), 2)
	m := readMember(t, env, e)
	m.cluster = "test"
	var reads, beats []time.Duration
	var meter paged.ReadMeter
	const concurrency = 20
	for pass := range 2 {
		start := make(chan struct{})
		var group sync.WaitGroup
		timings := make([]time.Duration, concurrency)
		for i := range concurrency {
			group.Go(func() {
				<-start
				begin := time.Now()
				job, err := m.Job(meter.Context(t.Context()), "history0")
				timings[i] = time.Since(begin)
				if err != nil || job.ID != "history0" || job.Portability == nil || job.Portability.HostPeak < 1234 {
					t.Errorf("job=%s portability=%+v err=%v", job.ID, job.Portability, err)
				}
			})
		}
		close(start)
		for i := range 10 {
			begin := time.Now()
			_, err := m.Checkin(t.Context(), workerRound(uint64(2+pass*10+i)))
			beats = append(beats, time.Since(begin))
			if err != nil {
				t.Error(err)
			}
		}
		group.Wait()
		reads = append(reads, timings...)
	}
	slices.Sort(reads)
	slices.Sort(beats)
	t.Logf("status p50=%s p99=%s checkin p50=%s p99=%s total status pages=%d", reads[len(reads)/2], reads[len(reads)-1], beats[len(beats)/2], beats[len(beats)-1], meter.Pages.Load())
	if meter.Pages.Load() > int64(40*len(reads)) {
		t.Fatal("status reconstructed unrelated observations")
	}
}
