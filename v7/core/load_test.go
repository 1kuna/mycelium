//go:build !race

// Timing bounds are measured without the race detector, which slows SQLite
// decoding several-fold.

package core

import (
	"bytes"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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

func TestActivationRate(t *testing.T) {
	for _, n := range []int{128, 512} {
		for _, finished := range []int{0, n} {
			t.Run(fmt.Sprintf("%d/%d", n, finished), func(t *testing.T) {
				env := newEnv(t)
				env.q.Close()
				seed(t, env.cfg.DB, finished, n-finished)
				env.open()
				_, err := env.q.db.Write(func(tx *store.Tx) error {
					for i := range finished {
						ref := contract.AttemptRef{Job: fmt.Sprintf("job%06d", i), Attempt: 1}
						if err := tx.PutAttempt(&store.Attempt{Ref: ref, EndedAt: tptr(t0), Released: true}); err != nil {
							return err
						}
					}
					return nil
				})
				must(t, err)
				e, _, _ := migrateCommands(t, env)
				legacyProjection(t, e)
				measureActivation(t, e)
			})
		}
	}
}

func TestLoadStalePlan(t *testing.T) {
	for _, n := range []int{25, 250, 1000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			env := newEnv(t)
			env.q.Close()
			seed(t, env.cfg.DB, 0, n)
			env.open()
			e, _, _ := migrateCommands(t, env)
			in, err := (command.Event{Op: command.Plan}).Input()
			must(t, err)
			var prepare, wait, check []time.Duration
			reused := 0
			for i := range 21 {
				f := workerChoices(e, 2)
				ctx, err := e.propose(t.Context(), in, f, 2)
				must(t, err)
				checkinCommand(t, e, diskHeartbeat(uint64(2*i+1)), 2)
				now := time.Now()
				admitted := workerChoices(e, 2)
				admitted.Clock, admitted.Seed = f.Clock, f.Seed
				x, _, err := e.begin(ctx, in, bytes.NewReader(nil), admitted, false)
				must(t, err)
				redo := time.Since(now)
				if ctx.Value(proposalKey{}).(proposal).plan == x.request.planning {
					reused++
				}
				final, err := x.finishPrivate(ctx)
				must(t, err)
				must(t, x.publish(ctx, in, final))
				queued := time.Since(now)
				checkinCommand(t, e, diskHeartbeat(uint64(2*i+2)), 2)
				if i > 0 {
					prepare = append(prepare, redo)
					wait = append(wait, queued)
					check = append(check, time.Since(now))
				}
			}
			for _, v := range [][]time.Duration{prepare, wait, check} {
				slices.Sort(v)
			}
			if reused != 20 {
				t.Fatalf("validated %d of 20 equivalent heartbeat plans", reused)
			}
			t.Logf("reused %d of 20 plans after equivalent disk refreshes (plus initial registration)", reused)
			t.Logf("admission p50/p99 %v/%v, queued %v/%v, check-in %v/%v", prepare[9], prepare[19], wait[9], wait[19], check[9], check[19])
		})
	}
}

func TestLoadMemberReads(t *testing.T) {
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := range 2000 {
			j := &store.Job{ID: fmt.Sprintf("work%06d", i), Spec: spec("work"), State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
			if i >= 1000 {
				j.Notify = "finished"
				j.State = contract.StateSucceeded
				j.FinishedAt = tptr(t0)
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
			if i > 1000 {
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
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		r := contract.WaitRequest{IDs: []string{"work000001", "work001000", "work000001"}}
		q, err := m.projection(v)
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
		if !reflect.DeepEqual(got, want) || moved != changed {
			t.Fatalf("scoped wait %+v, full view %+v", got, want)
		}
		return nil
	}))
	e.waitPlan = waitPlanCache{}
	for round := range 3 {
		var wait, delivery paged.ReadMeter
		start := time.Now()
		reply, err := m.Wait(wait.Context(t.Context()), contract.WaitRequest{IDs: []string{"work000001"}})
		must(t, err)
		elapsed := time.Since(start)
		if len(reply.Jobs) != 1 || reply.Jobs[0].ID != "work000001" {
			t.Fatalf("reply: %+v", reply)
		}
		start = time.Now()
		heads, _, err := m.CompletionHeads(delivery.Context(t.Context()), t0)
		must(t, err)
		if len(heads) != 1 || heads[0].Payload.JobID != "work001000" {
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

// Invalidate a prepared expiry with a real check-in. The returned
// writer must redo its reference scan under the lock, even when the
// unrelated live family shares a 5 MB input dictionary.
func TestLoadExpiryTurn(t *testing.T) {
	e, event := checkDetachedSharedInput(t, false)
	in, err := event.Input()
	must(t, err)
	f := workerChoices(e, 2)
	ctx, err := e.propose(t.Context(), in, f, 2)
	must(t, err)
	before := e.data.Current()
	checkinCommand(t, e, workerRound(1), 2)
	if e.data.Current() == before {
		t.Fatal("check-in did not invalidate the expiry proposal")
	}
	owner := terminalOwner{clock: contract.SystemClock{}, ctx: t.Context(), term: 2, exec: e}
	candidate, _, err := owner.Decide(ctx, 2, in, io.NewSectionReader(bytes.NewReader(nil), 0, 0), f, true, nil)
	must(t, err)
	elapsed := candidate.Timing.Prepare + candidate.Timing.Apply
	t.Logf("stale expiry under writer lock: prepare %v, publish %v", candidate.Timing.Prepare, candidate.Timing.Apply)
	if elapsed > 100*time.Millisecond {
		t.Fatalf("expiry held the writer for %v", elapsed)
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
// finished jobs' logs and change-log entries. Condemning and pruning it is
// disk work done beside the queue lock, in short transactions, so machines'
// check-ins never wait for the whole backlog.
func TestLoadRetentionBacklogLeavesCheckinsFree(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	seed(t, e.cfg.DB, 2000, 0)
	db, err := store.Open(e.cfg.DB, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range 50000 {
			f := store.File{FileRef: ref(10000 + i), Seen: t0}
			if err := tx.Put(store.Files, f.SHA256, f, t0.UnixNano()); err != nil {
				return err
			}
			id := fmt.Sprintf("job%06d", i%2000)
			if _, err := tx.Append(store.Logs, store.LogRow{Job: id, Attempt: 1, At: t0, Text: "line\n"}, id, t0.UnixNano()); err != nil {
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
	e.clock.Advance(100 * time.Hour)
	checkinsDuring(e, "condemn", func() error {
		got, err := e.q.CondemnFiles(e.ctx, e.clock.Now().Add(-72*time.Hour))
		if err == nil && len(got) < 50000 {
			err = fmt.Errorf("condemned %d", len(got))
		}
		if err != nil {
			return err
		}
		return e.q.FinishFileSweep(e.ctx, got)
	})
	checkinsDuring(e, "prune", e.q.prune)
}

// checkinsDuring checks machines in while work runs and fails when any
// check-in waited more than 100 ms for the queue lock.
func checkinsDuring(e *env, what string, work func() error) {
	e.t.Helper()
	done := make(chan error, 1)
	go func() { done <- work() }()
	var slowest time.Duration
	for n := 0; ; n++ {
		select {
		case err := <-done:
			if err != nil {
				e.t.Fatalf("%s: %v", what, err)
			}
			if testing.Verbose() {
				e.t.Logf("%s: slowest check-in %s", what, slowest)
			}
			if slowest > 100*time.Millisecond {
				e.t.Fatalf("%s: a check-in waited %s", what, slowest)
			}
			return
		default:
		}
		start := time.Now()
		e.checkin(fmt.Sprintf("m%d", n%4), "s")
		slowest = max(slowest, time.Since(start))
		e.clock.Advance(time.Millisecond)
	}
}

// Status and delivery project every live fan-out, and every piece's finish
// settles its parent. Its finished pieces have left memory; neither reads
// rows for them under the queue lock, so many partly finished fan-outs never
// hold check-ins up (#2853 blocker 7).
func TestLoadPartlyFinishedFanOutsLeaveCheckinsFree(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	db, err := store.Open(e.cfg.DB, e.clock)
	if err != nil {
		t.Fatal(err)
	}
	const parents, pieces, finished = 80, 256, 240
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
		q.portAdvice = func(id string, advice []string) []string {
			if id == "fan000" {
				close(entered)
				<-resume
			}
			return advice
		}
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
			q.portAdvice = nil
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
