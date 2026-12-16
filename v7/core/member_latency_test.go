package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

func latencyMember(t *testing.T, setup ...func(*env)) *Member {
	t.Helper()
	env := newEnv(t)
	const finished, live = 2000, 64
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := range finished + live {
			s := spec("python", "train.py", "--epochs", "10")
			s.Files = contract.FileManifest{"data.csv": ref(i + 1)}
			s.Needs.Tools = []string{"fixture-tool"}
			j := &store.Job{ID: fmt.Sprintf("work%06d", i), Spec: s, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
			if i < finished {
				j.State, j.FinishedAt, j.Attempt = contract.StateSucceeded, tptr(t0), 1
				at := t0
				if i == 0 {
					at = at.Add(-8 * 24 * time.Hour)
					j.FinishedAt = &at
				}
				if err := tx.Observe(contract.Observation{Job: j.ID, At: at, Run: time.Minute,
					Outcome: contract.OutcomeAccepted, Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 2 << 30, Clean: true}}}); err != nil {
					return err
				}
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	for _, prepare := range setup {
		prepare(env)
	}
	e, _, _ := migrateCommands(t, env)
	must(t, e.data.PrepareIndex(t.Context()))
	must(t, e.prime(t.Context(), env.clock))
	m := readMember(t, env, e)
	m.cluster = "test"
	m.memberOwner.(*terminalOwner).clock = contract.SystemClock{}
	m.contact = queueImage(Config{Clock: env.clock})
	_, err = m.Checkin(t.Context(), workerRound(1))
	must(t, err)
	return m
}

type interveningCheckin struct {
	memberOwner
	beforePlan func(context.Context) error
	planTime   time.Duration
	planPages  int64
}

func (o *interveningCheckin) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op != command.Plan {
		return o.memberOwner.Decide(ctx, term, in, src, f, background, fence)
	}
	if err := o.beforePlan(ctx); err != nil {
		return shared.Candidate{}, paged.Root{}, err
	}
	var meter paged.ReadMeter
	owner := o.memberOwner.(*terminalOwner)
	clock := &turnReadClock{owner: owner, meter: &meter}
	owner.clock = clock
	defer func() { owner.clock = contract.SystemClock{} }()
	c, root, err := owner.Decide(meter.Context(ctx), term, in, src, f, background, fence)
	o.planTime = c.Timing.Prepare + c.Timing.Apply
	o.planPages = clock.pages
	return c, root, err
}

// Count payload reads only between admission and release, regardless of
// machine speed or how often an obsolete proposal is rebuilt off-lock.
type turnReadClock struct {
	contract.SystemClock
	owner *terminalOwner
	meter *paged.ReadMeter
	first int64
	pages int64
	held  bool
}

func (c *turnReadClock) Now() time.Time {
	if c.owner.mu.TryLock() {
		c.owner.mu.Unlock()
		c.held = false
	} else if pages := c.meter.Pages.Load(); !c.held {
		c.first, c.held = pages, true
	} else {
		c.pages = pages - c.first
	}
	return c.SystemClock.Now()
}

func TestMemberTickSupersededPlanLeavesWriterFree(t *testing.T) {
	m := latencyMember(t)
	timing := &interveningCheckin{memberOwner: m.memberOwner, beforePlan: func(ctx context.Context) error {
		// The first inventory adds a placement candidate, invalidating a
		// plan that was prepared before it arrived.
		report := workerRound(1)
		report.Machine = "worker-2"
		if _, err := m.Checkin(ctx, report); err != nil {
			return err
		}
		// The admitted plan must use the updated learning state without
		// rereading every retained observation.
		return m.orderEvent(ctx, 2, command.Event{Op: command.Prune, Phase: pruneObservations, Cutoff: t0.Add(-7 * 24 * time.Hour).UnixNano()}, nil)
	}}
	m.memberOwner = timing
	start := time.Now()
	must(t, m.Tick(t.Context()))
	t.Logf("tick %v, plan writer turn %v, %d payload pages read inside turn", time.Since(start), timing.planTime, timing.planPages)
	if timing.planTime <= 0 || timing.planPages > 64 {
		t.Fatal("planning rebuilt the image inside the writer turn")
	}
	must(t, m.exec.data.Read(t.Context(), func(v *paged.View) error {
		h, err := readPlan(v, 2)
		if err == nil && (h.Observations != 2000 || h.Plan.At.IsZero()) {
			t.Fatalf("incomplete plan after superseded proposal: %d observations at %v", h.Observations, h.Plan.At)
		}
		return err
	}))
}

// Each time the plan approaches the writer lock, let a worker finish
// another burst of check-ins. Every burst changes the sample a fresh
// grant must use. Retrying the proposal leaves the driver in this loop.
type checkinBurstClock struct {
	contract.SystemClock
	owner *terminalOwner
	armed atomic.Bool
	burst func()
}

func (c *checkinBurstClock) Now() time.Time {
	if c.armed.CompareAndSwap(true, false) {
		if c.owner.mu.TryLock() {
			c.owner.mu.Unlock()
			c.burst()
		}
		c.armed.Store(true)
	}
	return c.SystemClock.Now()
}

type planAdmission struct {
	memberOwner
	clock *checkinBurstClock
}

func (o planAdmission) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op == command.Plan {
		o.clock.armed.Store(true)
		defer o.clock.armed.Store(false)
	}
	return o.memberOwner.Decide(ctx, term, in, src, f, background, fence)
}

func TestMemberTickGrantsDuringSustainedCheckins(t *testing.T) {
	m := latencyMember(t)
	owner := m.memberOwner.(*terminalOwner)
	ctx := t.Context()
	ready := func(round uint64) contract.Checkin {
		report := diskHeartbeat(round)
		report.Sample.At, report.Sample.DiskAt = t0, t0
		report.Sample.Sequence = round
		report.Sample.Disk[0].LentBytes = 60 << 30
		report.Sample.Disk[0].RoomBytes = 10 << 30
		report.Sample.FreeCPUs -= float64(round % 2)
		report.Inventory.Tools = []string{"fixture-tool"}
		report.Inventory.ToolsAsked = report.Inventory.Tools
		return report
	}
	_, err := m.Checkin(ctx, ready(2))
	must(t, err)

	const perBurst = 8
	bursts, checked := make(chan struct{}), make(chan error)
	defer close(bursts)
	go func() {
		round := uint64(2)
		for range bursts {
			var err error
			for range perBurst {
				round++
				if _, err = m.Checkin(ctx, ready(round)); err != nil {
					break
				}
			}
			checked <- err
		}
	}()
	count := 0
	var checkinErr error
	clock := &checkinBurstClock{owner: owner, burst: func() {
		count++
		if count <= 2 {
			bursts <- struct{}{}
			checkinErr = errors.Join(checkinErr, <-checked)
		}
	}}
	owner.clock = clock
	m.memberOwner = planAdmission{owner, clock}
	start := time.Now()
	must(t, m.Tick(ctx))
	must(t, checkinErr)
	if count != 1 {
		t.Fatalf("plan needed %d writer admissions under check-in traffic", count)
	}
	must(t, m.exec.data.Read(ctx, func(v *paged.View) error {
		h, err := readPlan(v, 2)
		if err != nil {
			return err
		}
		if len(h.Plan.Starts) == 0 {
			t.Fatalf("no grants after %d concurrent check-ins, first job blocked by %+v", perBurst, h.Plan.Reasons["work002000"])
		}
		for _, start := range h.Plan.Starts {
			a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: start.Job, Attempt: 1})
			if err != nil {
				return err
			}
			if !ok || a.PlannedOn.Sequence != 2+perBurst {
				t.Fatalf("grant %s did not use latest sample: %+v", start.Job, a)
			}
		}
		t.Logf("tick granted %d jobs in %v with %d concurrent check-ins", len(h.Plan.Starts), time.Since(start), perBurst)
		return nil
	}))
}

func TestMemberTickAdmitsPlanAfterFanOutSubmission(t *testing.T) {
	var specFiles contract.FileManifest
	m := latencyMember(t, func(e *env) {
		specFiles = contract.FileManifest{}
		for i := range 900 {
			file := ref(i + 1)
			e.blobs.add(file)
			specFiles[fmt.Sprintf("inputs/%04d.csv", i)] = file
		}
	})
	report := diskHeartbeat(2)
	report.Sample.At, report.Sample.DiskAt = t0, t0
	report.Sample.Disk[0].LentBytes, report.Sample.Disk[0].RoomBytes = 60<<30, 10<<30
	report.Inventory.Tools, report.Inventory.ToolsAsked = []string{"fixture-tool"}, []string{"fixture-tool"}
	_, err := m.Checkin(t.Context(), report)
	must(t, err)
	var submissions int
	timing := &interveningCheckin{memberOwner: m.memberOwner, beforePlan: func(ctx context.Context) error {
		submissions++
		if submissions != 1 {
			return errors.New("newly submitted fan-out superseded a prepared grant")
		}
		s := spec("python", "new.py")
		s.Files = specFiles
		s.FanOut = &contract.FanOut{}
		for i := range 12 {
			s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("piece-%02d", i)})
		}
		_, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		return err
	}}
	m.memberOwner = timing
	must(t, m.Tick(t.Context()))
	t.Logf("plan admitted after fan-out: %v, %d payload pages", timing.planTime, timing.planPages)
	if timing.planPages > 96 {
		t.Fatalf("admitted plan read %d payload pages", timing.planPages)
	}
	must(t, m.exec.data.ReadTick(t.Context(), func(v *paged.View) error {
		h, err := readPlan(v, 2)
		if err == nil && (len(h.Plan.Starts) == 0 || h.Plan.Starts[0].Job != "work002000") {
			t.Fatalf("prepared grant was displaced by a newcomer: %+v", h.Plan.Starts)
		}
		return err
	}))
}

func TestMemberTickRechecksContactAtAdmission(t *testing.T) {
	e := newEnv(t)
	j := e.submit(spec("python", "run.py"))
	x, _, _ := migrateCommands(t, e)
	m := readMember(t, e, x)
	m.cluster = "test"
	m.contact = queueImage(Config{Clock: e.clock})
	report := diskHeartbeat(1)
	report.Sample.At, report.Sample.DiskAt = t0, t0
	report.Sample.Disk[0].LentBytes, report.Sample.Disk[0].RoomBytes = 60<<30, 10<<30
	_, err := m.Checkin(t.Context(), report)
	must(t, err)
	var admissions int
	m.memberOwner = &interveningCheckin{memberOwner: m.memberOwner, beforePlan: func(context.Context) error {
		admissions++
		if admissions == 1 {
			e.clock.Advance(machineLossGrace)
		}
		return nil
	}}
	must(t, m.Tick(t.Context()))
	if admissions != 2 {
		t.Fatalf("expired contact took %d admissions, want an off-turn replacement", admissions)
	}
	got, err := m.Job(t.Context(), j.ID)
	must(t, err)
	if got.State != contract.StateQueued {
		t.Fatalf("expired contact received a grant: %s", got.State)
	}
}

func TestMemberCheckinWithOpenReaderSnapshots(t *testing.T) {
	m := latencyMember(t)
	t.Run("external WAL snapshot", func(t *testing.T) {
		dsn := url.URL{Scheme: "file", Path: filepath.Join(m.exec.scratch, "projection.db"), RawQuery: "mode=ro"}
		db, err := sql.Open("sqlite", dsn.String())
		must(t, err)
		defer db.Close()
		tx, err := db.BeginTx(t.Context(), &sql.TxOptions{ReadOnly: true})
		must(t, err)
		defer tx.Rollback()
		var before, after int64
		must(t, tx.QueryRow("SELECT gen FROM active").Scan(&before))
		checkinWithReader(t, m, 2)
		must(t, tx.QueryRow("SELECT gen FROM active").Scan(&after))
		if before != after {
			t.Fatal("the reader lost its original snapshot")
		}
	})
	t.Run("all bulk read connections pinned", func(t *testing.T) {
		const readers = 4 // occupy every connection in the bulk pool
		entered, done, release := make(chan struct{}, readers), make(chan error, readers), make(chan struct{})
		for range readers {
			go func() {
				done <- m.exec.data.Read(t.Context(), func(v *paged.View) error {
					return v.ReadStep(func(step *paged.View) error {
						if _, err := step.Next(paged.Key{}); err != nil {
							return err
						}
						entered <- struct{}{}
						<-release
						return nil
					})
				})
			}()
		}
		defer func() {
			close(release)
			for range readers {
				if err := <-done; err != nil {
					t.Error(err)
				}
			}
		}()
		readyBy := time.After(5 * time.Second)
		for range readers {
			select {
			case <-entered:
			case <-readyBy:
				t.Fatal("bulk readers did not establish snapshots")
			}
		}
		checkinWithReader(t, m, 3)
	})
}

func TestMemberTickAndCustodyWithResponsePoolsHeld(t *testing.T) {
	var runningRef contract.AttemptRef
	var sibling string
	var clock *contract.FakeClock
	m := latencyMember(t, func(e *env) {
		clock = e.clock
		s := spec("python", "train.py")
		s.Files = contract.FileManifest{}
		for i := range 900 {
			file := ref(i + 1)
			e.blobs.add(file)
			s.Files[fmt.Sprintf("inputs/%04d.csv", i)] = file
		}
		s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a"}, {Key: "b"}}, MaxConcurrency: 1}
		j := e.submit(s)
		runningRef = e.start("producer", "execution")
		for _, child := range j.FanOut.Children {
			if child != runningRef.Job {
				sibling = child
			}
		}
		if sibling == "" || e.job(sibling).State != contract.StateQueued {
			t.Fatalf("expected one queued sibling after starting %s", runningRef.Job)
		}
	})
	must(t, m.exec.data.Read(t.Context(), m.exec.primeImportedRecipes))

	const peak = 2 << 30
	var completedAt time.Time
	timing := &interveningCheckin{memberOwner: m.memberOwner, beforePlan: func(ctx context.Context) error {
		if !completedAt.IsZero() {
			return nil
		}
		clock.Advance(time.Millisecond)
		completedAt = clock.Now()
		// Keep the planner clock behind the committed observation even
		// on the replacement proposal.
		defer clock.Advance(-time.Millisecond)
		code := 0
		return m.Complete(ctx, contract.AttemptResult{
			Ref: runningRef, Machine: "producer", Session: "execution", ExitCode: &code,
			Outcome: contract.OutcomeAccepted, Success: true, Released: true, Run: time.Minute,
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: peak, Clean: true}},
		})
	}}
	m.memberOwner = timing
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Consume all bulk and reply admissions and every connection in
	// both pools before starting any of the worker or tick operations.
	var hold func(int) error
	hold = func(remaining int) error {
		if remaining > 0 {
			read := m.exec.data.Read
			if remaining <= 4 {
				read = m.exec.data.ReadControl
			}
			return read(ctx, func(v *paged.View) error {
				if remaining > 8 {
					return hold(remaining - 1)
				}
				return v.ReadStep(func(step *paged.View) error {
					if _, err := step.Next(paged.Key{}); err != nil {
						return err
					}
					return hold(remaining - 1)
				})
			})
		}

		report := diskHeartbeat(2)
		report.Sample.At, report.Sample.DiskAt = t0, t0
		report.Sample.Disk[0].LentBytes = 60 << 30
		report.Sample.Disk[0].RoomBytes = 10 << 30
		for i := range 520 {
			report.Attempts = append(report.Attempts, contract.AttemptReport{
				Ref:   contract.AttemptRef{Job: fmt.Sprintf("released-job-%012d", i), Attempt: 1},
				Phase: contract.PhaseReleased,
			})
		}
		start := time.Now()
		reply, err := m.Checkin(ctx, report)
		if err != nil {
			return fmt.Errorf("large check-in: %w", err)
		}
		if len(reply.ReleaseAcks) != len(report.Attempts) {
			t.Fatalf("received %d of %d release acknowledgements", len(reply.ReleaseAcks), len(report.Attempts))
		}
		checkinTime := time.Since(start)
		if err := m.exec.data.ReadWorker(ctx, func(v *paged.View) error {
			row, err := v.Seek(workerKey(workerReceipt, checkinPrefix+report.Machine))
			if err == nil && row.Size <= paged.PageSize/4 {
				t.Fatalf("check-in receipt had only %d bytes", row.Size)
			}
			return err
		}); err != nil {
			return err
		}
		start = time.Now()
		if err := m.Tick(ctx); err != nil {
			return fmt.Errorf("tick with a superseding completion: %w", err)
		}
		t.Logf("held bulk and reply pools: check-in %v, tick %v, plan writer %v and %d payload pages", checkinTime, time.Since(start), timing.planTime, timing.planPages)
		if timing.planPages > 96 {
			t.Fatalf("plan read %d payload pages while admitted", timing.planPages)
		}
		return m.exec.data.ReadTick(ctx, func(v *paged.View) error {
			h, err := readPlan(v, 2)
			if err != nil {
				return err
			}
			if !completedAt.After(h.Plan.At) {
				t.Fatalf("completion %v must postdate proposal clock %v", completedAt, h.Plan.At)
			}
			for _, start := range h.Plan.Starts {
				if start.Job == sibling && start.Expected["ram"] == peak {
					return nil
				}
			}
			return fmt.Errorf("sibling %s did not use the admitted observation: %v, reason %+v", sibling, h.Plan.Starts, h.Plan.Reasons[sibling])
		})
	}
	must(t, hold(32))
}

func checkinWithReader(t *testing.T, m *Member, round uint64) {
	t.Helper()
	before := m.exec.data.Current()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	start := time.Now()
	_, err := m.Checkin(ctx, workerRound(round))
	t.Logf("check-in with snapshot still open: %v (%v)", time.Since(start), err)
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("check-in waited for the reader to release its connection")
	}
	must(t, err)
	if m.exec.data.Current().Index != before.Index+1 {
		t.Fatal("check-in did not commit")
	}
}
