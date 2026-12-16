//go:build !race

// Timing bounds are measured without the race detector, which slows SQLite
// decoding several-fold.

package core

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"strings"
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
	indexJobLinks(t, e)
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
		if len(heads) != 1 || heads[0].Job.ID != "work001000" {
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
			must(t, m.RecordCompletionDelivery(t.Context(), heads[0].Job.ID, outcome))
			var ack paged.ReadMeter
			remaining, _, err := m.CompletionHeads(ack.Context(t.Context()), t0)
			must(t, err)
			if len(remaining) != 0 || ack.Pages.Load() > 64 {
				t.Fatalf("ack returned %d heads after %d pages", len(remaining), ack.Pages.Load())
			}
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
				checkinCommand(t, e, workerRound(uint64(2*i+1)), 2)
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
				checkinCommand(t, e, workerRound(uint64(2*i+2)), 2)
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
			t.Logf("validated %d of 21 passes", reused)
			t.Logf("admission p50/p99 %v/%v, queued %v/%v, check-in %v/%v", prepare[9], prepare[19], wait[9], wait[19], check[9], check[19])
		})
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
				e, _, _ := migrateCommands(t, env)
				measureActivation(t, e)
			})
		}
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
	// Keep the pieces queued while the synthetic workers check in. The test
	// measures projecting and settling a partly finished fan-out under load.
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
	checkinsDuring(e, "view", func() error {
		v, err := e.q.View(e.ctx)
		for _, j := range v.Jobs {
			if j.ID == "fan000" && j.Reason != fmt.Sprintf("%d/%d pieces accepted, %d queued", finished, pieces, pieces-finished) {
				return fmt.Errorf("fan-out reason %q", j.Reason)
			}
		}
		return err
	})
	checkinsDuring(e, "piece finish", func() error {
		for i := range parents {
			for k := finished; k < pieces; k++ {
				if _, err := e.q.Cancel(e.ctx, fmt.Sprintf("fan%03d-%03d", i, k)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	j, err := e.q.Job(e.ctx, "fan000")
	if err != nil || j.State != contract.StateFailed || !strings.HasPrefix(j.Reason, fmt.Sprintf("%d/%d pieces failed: p%03d,", pieces-finished, pieces, finished)) {
		t.Fatalf("settled fan-out %+v: %v", j, err)
	}
}
