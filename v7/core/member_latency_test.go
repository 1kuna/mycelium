package core

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Both work budgets sit below the cost of walking this retained history.
const latencyRetainedJobs = 256

func latencyMember(t *testing.T, finished, wideRetainedJobs int, setup ...func(*env)) *Member {
	t.Helper()
	env := newEnv(t)
	const live, manifestFiles = 64, 512
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		for i := range finished + live {
			s := spec("python", "train.py", "--epochs", "10")
			s.Files = contract.FileManifest{"data.csv": ref(i + 1)}
			if i < wideRetainedJobs {
				for file := range manifestFiles {
					name := fmt.Sprintf("dataset/%06d/partition-%04d.csv", i, file)
					s.Files[name] = ref(finished + live + 1 + i*manifestFiles + file)
				}
			}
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
	ctx := t.Context()
	start := time.Now()
	must(t, e.data.PrepareIndex(ctx))
	must(t, e.prime(ctx, env.clock))
	must(t, e.data.ReadDecision(ctx, e.primeImportedRecipes))
	build := time.Now()
	must(t, e.primePlanner(ctx, 2))
	ready := time.Now()
	state := e.planner()
	t.Logf("startup priming %v after seed conversion, including %v for the control image (%d live job rows, %d observations)", ready.Sub(start), ready.Sub(build), len(state.jobs), len(state.obs))
	m := readMember(t, env, e)
	m.cluster = "test"
	m.contact = queueImage(Config{Clock: env.clock})
	_, err = m.Checkin(ctx, workerRound(1))
	must(t, err)
	return m
}

type observedWorkerRead struct {
	pages, workerPages int64
	steps              uint64
	hold               time.Duration
}

type observedDecisions struct {
	memberOwner
	beforePlan      func(context.Context) error
	beforeCheckin   func()
	plans           []shared.DecisionTiming
	workerWait      []time.Duration
	workerReads     []observedWorkerRead
	planPages       int64
	planManifests   int64
	planRecords     int64
	manifestRecords int64
	completion      shared.Candidate
	renewPages      int64
	timerSteps      uint64
}

func writerHold(t shared.DecisionTiming) time.Duration { return t.Prepare + t.Apply }

func (o *observedDecisions) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (shared.Candidate, paged.Root, error) {
	if in.Op == command.Plan && o.beforePlan != nil {
		if err := o.beforePlan(ctx); err != nil {
			return shared.Candidate{}, paged.Root{}, err
		}
	}
	if in.Op == command.Checkin && o.beforeCheckin != nil {
		o.beforeCheckin()
	}
	meter := paged.ReadMeter{Space: paged.Manifest}
	if in.Op == command.Checkin {
		meter.Space = paged.Worker
	}
	c, root, err := o.memberOwner.Decide(meter.Context(ctx), term, in, src, f, background, fence)
	switch in.Op {
	case command.Plan:
		o.plans = append(o.plans, c.Timing)
		o.planPages = max(o.planPages, meter.Pages.Load())
		o.planManifests = max(o.planManifests, meter.SpacePages.Load())
		o.planRecords = max(o.planRecords, meter.Records.Load())
		o.manifestRecords = max(o.manifestRecords, meter.SpaceRecords.Load())
	case command.Tick:
		o.timerSteps = c.Facts.Steps
	case command.Checkin:
		o.workerWait = append(o.workerWait, c.Timing.Wait)
		o.workerReads = append(o.workerReads, observedWorkerRead{meter.Pages.Load(), meter.SpacePages.Load(), c.Facts.Steps, writerHold(c.Timing)})
	case command.Complete:
		o.completion = c
		o.renewPages = meter.SpacePages.Load()
	}
	return c, root, err
}

type admissionClock struct {
	contract.Clock
	onAdmit func()
}

func (c admissionClock) Now() time.Time {
	if c.onAdmit != nil {
		c.onAdmit()
	}
	return c.Clock.Now()
}

func TestMemberTickControlTurnLatency(t *testing.T) {
	// The migrated observations lack recipe keys, so priming has to read
	// these individual retained manifests to reconstruct those keys.
	m := latencyMember(t, latencyRetainedJobs, 24, func(e *env) {
		s := spec("python", "fanout.py")
		s.Files = contract.FileManifest{}
		for i := range 900 {
			f := ref(i + 1)
			e.blobs.add(f)
			s.Files[fmt.Sprintf("inputs/%04d.csv", i)] = f
		}
		s.FanOut = &contract.FanOut{MaxConcurrency: 1}
		for i := range 12 {
			s.FanOut.Pieces = append(s.FanOut.Pieces, contract.FanOutPiece{Key: fmt.Sprintf("piece-%02d", i)})
		}
		e.submit(s)
		e.q.cfg.Register, e.q.cfg.Variants = environment.Register, environment.Variants
		for i := 1; i <= 3; i++ {
			_, err := e.q.AddExtension(e.ctx, demandBundle(i))
			must(t, err)
			build := spec()
			build.Extension = fmt.Sprintf("shared@%d", i)
			e.submit(build)
		}
	})
	m.exec.returned = true
	ctx := t.Context()
	owner := m.memberOwner.(*terminalOwner)
	timing := &observedDecisions{memberOwner: owner}
	m.memberOwner = timing
	report := diskHeartbeat(2)
	report.Sample.At, report.Sample.DiskAt = t0, t0
	report.Sample.Disk[0].LentBytes, report.Sample.Disk[0].RoomBytes = 60<<30, 10<<30
	report.Inventory.Tools, report.Inventory.ToolsAsked = []string{"fixture-tool"}, []string{"fixture-tool"}
	keys := m.exec.planner().keys
	if len(keys) < 3 {
		t.Fatalf("expected several active staging keys, got %v", keys)
	}
	sizes := make(map[string]uint64, 300+len(keys))
	for i := range 300 {
		sizes[fmt.Sprintf("old-recipe-%d", i)] = uint64(i+1) << 20
	}
	for i, key := range keys {
		sizes[key] = uint64(i+1) << 20
	}
	root, err := contract.PublishStaging(sizes, func(raw []byte) (contract.WorkerVersion, error) {
		return m.PublishEvidence(ctx, raw)
	})
	must(t, err)
	bulk := report.DetachEvidence()
	bulk.StagingRoot = &root
	raw, err := json.Marshal(bulk)
	must(t, err)
	evidence, err := m.PublishEvidence(ctx, raw)
	must(t, err)
	report.Evidence = &evidence
	_, err = m.Checkin(ctx, report)
	must(t, err)
	const turns = 301
	hold := func() error {
		for i := range turns {
			at := t0.Add(time.Duration(i) * time.Millisecond)
			m.clock.(*contract.FakeClock).Advance(at.Sub(m.clock.Now()))
			m.planned = time.Time{}
			if i == 100 {
				start, done := make(chan struct{}), make(chan error, 1)
				arrived := make(chan struct{})
				timing.beforeCheckin = func() { close(arrived) }
				var once sync.Once
				owner.clock = admissionClock{Clock: m.clock, onAdmit: func() {
					once.Do(func() {
						close(start)
						<-arrived
						runtime.Gosched()
					})
				}}
				go func() {
					<-start
					next := report
					next.Round, next.Sample.Sequence = 3, 3
					next.Sample.At, next.Sample.FreeCPUs = at, report.Sample.FreeCPUs-0.125
					_, err := m.Checkin(ctx, next)
					done <- err
				}()
				must(t, m.Tick(ctx))
				must(t, <-done)
				owner.clock = m.clock
				timing.beforeCheckin = nil
			} else if err := m.Tick(ctx); err != nil {
				return err
			}
		}
		return nil
	}
	must(t, holdResponsePools(ctx, m, false, hold))
	if len(timing.plans) != turns {
		t.Fatalf("ran %d of %d plan turns", len(timing.plans), turns)
	}
	slices.SortFunc(timing.plans, func(a, b shared.DecisionTiming) int {
		return cmp.Compare(writerHold(a), writerHold(b))
	})
	n := len(timing.plans)
	tail := timing.plans[(n*99+99)/100-1]
	p99 := writerHold(tail)
	wait := timing.workerWait[len(timing.workerWait)-1]
	t.Logf("%d plan writer turns p50 %v p99 %v (prepare %v, apply %v, sync %v) max %v, overlapping check-in waited %v, max plan read %d payload pages", n, writerHold(timing.plans[n/2]), p99, tail.Prepare, tail.Apply, tail.Sync, writerHold(timing.plans[n-1]), wait, timing.planPages)
	t.Logf("max plan read %d directory records, including %d manifest records, and %d manifest pages", timing.planRecords, timing.manifestRecords, timing.planManifests)
	for i, read := range timing.workerReads {
		t.Logf("%d staging keys, evidence check-in %d: %d public pages, %d Worker pages including private, %d steps, %v writer hold",
			len(keys), i+1, read.pages, read.workerPages, read.steps, read.hold)
	}
	if timing.planPages > 2 {
		t.Fatalf("plan read %d payload pages, expected at most two for control state", timing.planPages)
	}
	if timing.planRecords >= latencyRetainedJobs {
		t.Fatalf("plan read %d directory records with %d retained jobs", timing.planRecords, latencyRetainedJobs)
	}
	if timing.planManifests != 0 || timing.manifestRecords != 0 {
		t.Fatalf("plan read %d input manifest pages and %d manifest directory records", timing.planManifests, timing.manifestRecords)
	}
}

func TestMemberDueTimerAfterPlanUsesFinishedIndex(t *testing.T) {
	t.Parallel()
	var id string
	giveUp := t0.Add(time.Millisecond)
	m := latencyMember(t, latencyRetainedJobs, 0, func(e *env) {
		s := spec("python", "expire.py")
		s.Needs.Tools = []string{"absent-tool"}
		s.GiveUpAt = &giveUp
		id = e.submit(s).ID
	})
	ctx := t.Context()
	timing := &observedDecisions{memberOwner: m.memberOwner}
	m.memberOwner = timing
	term := m.LeaderTerm()
	must(t, m.orderEvent(ctx, term, command.Event{Op: command.Plan}, nil))
	m.clock.(*contract.FakeClock).Advance(time.Millisecond)
	must(t, m.Tick(ctx))
	job, err := m.Job(ctx, id)
	must(t, err)
	if job.State != contract.StateFailed || job.DiagnosticCode != "give_up_at_reached" {
		t.Fatalf("timer left job in %s with diagnostic %q", job.State, job.DiagnosticCode)
	}
	// The full row walk spends at least one logical step per retained job.
	if timing.timerSteps == 0 || timing.timerSteps >= latencyRetainedJobs {
		t.Fatalf("timer used %d steps with %d retained jobs", timing.timerSteps, latencyRetainedJobs)
	}
	t.Logf("due timer used %d steps with %d retained jobs", timing.timerSteps, latencyRetainedJobs)
}

func TestMemberPublishesMountedManifestsFromDecision(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	producer := spec("produce")
	producer.Outputs = map[string]string{}
	outputs, inputs, checkpoint := contract.FileManifest{}, contract.FileManifest{}, contract.FileManifest{}
	mapping := map[string]string{}
	for i := range 128 {
		out, in, part := fmt.Sprintf("out-%03d", i), fmt.Sprintf("in-%03d", i), fmt.Sprintf("part-%03d", i)
		producer.Outputs[out] = out
		mapping[in] = out
		outputs[out], inputs[in], checkpoint[part] = ref(i+1), ref(i+1), ref(1000+i)
		e.blobs.add(outputs[out], checkpoint[part])
	}
	marker := ref(2000)
	e.blobs.add(marker)
	job := e.submit(producer)
	consumer := spec("consume")
	consumer.After = &contract.PieceDependency{Job: job.ID, Outputs: mapping}
	dependent := e.submit(consumer)
	attempt := e.start("worker", "first")
	if attempt.Job != job.ID {
		t.Fatalf("started %s, expected %s", attempt.Job, job.ID)
	}
	x, _, _ := migrateCommands(t, e)
	must(t, x.data.PrepareIndex(ctx))
	must(t, x.prime(ctx, e.clock))
	must(t, x.data.ReadDecision(ctx, x.primeImportedRecipes))
	must(t, x.primePlanner(ctx, 2))
	m := readMember(t, e, x)
	m.cluster = "test"
	m.contact = queueImage(Config{Clock: e.clock})
	report := workerRound(1)
	report.Attempts = []contract.AttemptReport{running(attempt)}
	_, err := m.Checkin(ctx, report)
	must(t, err)
	var save, complete paged.ReadMeter
	ack, err := m.PublishCheckpoint(save.Context(ctx), contract.CheckpointPublication{
		Ref: attempt, Machine: "worker", Session: "first", Marker: marker,
		Checkpoint: contract.FileCheckpoint{Generation: 1, Files: checkpoint},
	})
	must(t, err)
	entry := x.planner().byID[job.ID]
	if !ack.Accepted || entry == nil || entry.job.Checkpoint == nil || !maps.Equal(entry.job.Checkpoint.Files, checkpoint) {
		t.Fatal("control image lost the accepted checkpoint files")
	}
	code := 0
	must(t, m.Complete(complete.Context(ctx), contract.AttemptResult{
		Ref: attempt, Machine: "worker", Session: "first", ExitCode: &code,
		Outcome: contract.OutcomeAccepted, Success: true, Released: true, Outputs: outputs,
	}))
	entry = x.planner().byID[dependent.ID]
	if entry == nil || entry.job.Dependency == nil || !maps.Equal(entry.job.Dependency.Files, inputs) {
		t.Fatal("control image lost the resolved dependency files")
	}
	late, err := m.Submit(ctx, contract.SubmitRequest{Spec: consumer})
	must(t, err)
	entry = x.planner().byID[late.ID]
	if entry == nil || entry.job.Dependency == nil || !maps.Equal(entry.job.Dependency.Files, inputs) {
		t.Fatal("control image lost the dependency files for a late submission")
	}
	for op, meter := range map[string]*paged.ReadMeter{"checkpoint": &save, "completion": &complete} {
		pages := meter.Pages.Load()
		t.Logf("%s read %d payload pages outside private execution", op, pages)
		if pages >= int64(len(inputs)) {
			t.Fatalf("%s read %d payload pages, enough to re-read the entire manifest", op, pages)
		}
	}
}

func TestMemberTickRanksResumedJobAtAdmission(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	resumedSpec := spec("python", "urgent.py")
	resumedSpec.JobPriority = "urgent"
	urgent := e.submit(resumedSpec)
	e.submit(spec("python", "normal.py"))
	pause, err := e.q.Pause(t.Context(), urgent.ID, contract.PauseJobRequest{Reason: "fixture pause"})
	must(t, err)
	x, _, _ := migrateCommands(t, e)
	m := readMember(t, e, x)
	m.cluster = "test"
	m.contact = queueImage(Config{Clock: e.clock})
	must(t, x.primePlanner(t.Context(), 2))
	report := diskHeartbeat(1)
	report.Sample.At, report.Sample.DiskAt = t0, t0
	report.Sample.Disk[0].LentBytes, report.Sample.Disk[0].RoomBytes = 60<<30, 10<<30
	_, err = m.Checkin(t.Context(), report)
	must(t, err)
	m.memberOwner = &observedDecisions{memberOwner: m.memberOwner, beforePlan: func(ctx context.Context) error {
		_, err := m.Resume(ctx, urgent.ID, contract.ResumeJobRequest{IfRevision: pause.PauseRevision})
		return err
	}}
	must(t, m.Tick(t.Context()))
	must(t, m.exec.data.ReadTick(t.Context(), func(v *paged.View) error {
		h, err := readPlan(v, 2)
		if err == nil && (len(h.Plan.Starts) == 0 || h.Plan.Starts[0].Job != urgent.ID) {
			t.Fatalf("resumed urgent job missed admission: %+v", h.Plan.Starts)
		}
		return err
	}))
}

func TestMemberTickRechecksContactAtAdmission(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("python", "run.py"))
	x, _, _ := migrateCommands(t, e)
	m := readMember(t, e, x)
	m.cluster = "test"
	m.contact = queueImage(Config{Clock: e.clock})
	must(t, x.primePlanner(t.Context(), 2))
	report := diskHeartbeat(1)
	report.Sample.At, report.Sample.DiskAt = t0, t0
	report.Sample.Disk[0].LentBytes, report.Sample.Disk[0].RoomBytes = 60<<30, 10<<30
	_, err := m.Checkin(t.Context(), report)
	must(t, err)
	var admissions int
	m.memberOwner = &observedDecisions{memberOwner: m.memberOwner, beforePlan: func(context.Context) error {
		admissions++
		if admissions == 1 {
			e.clock.Advance(machineLossGrace)
		}
		return nil
	}}
	must(t, m.Tick(t.Context()))
	if admissions != 1 {
		t.Fatalf("expired contact took %d admissions, want one", admissions)
	}
	got, err := m.Job(t.Context(), j.ID)
	must(t, err)
	if got.State != contract.StateQueued {
		t.Fatalf("expired contact received a grant: %s", got.State)
	}
}

func TestMemberCheckinWithOpenReaderSnapshots(t *testing.T) {
	t.Parallel()
	// The snapshots contend with the check-in regardless of job history.
	m := latencyMember(t, 0, 0)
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
	t.Parallel()
	var steps uint64
	for _, inputs := range []int{9, 900} {
		t.Run(fmt.Sprintf("%d inputs", inputs), func(t *testing.T) {
			got := completionWithResponsePoolsHeld(t, inputs)
			if steps != 0 && got != steps {
				t.Fatalf("writer steps grew from %d to %d with manifest size", steps, got)
			}
			steps = got
		})
	}
}

func completionWithResponsePoolsHeld(t *testing.T, inputs int) uint64 {
	t.Helper()
	var runningRef contract.AttemptRef
	var sibling string
	var clock *contract.FakeClock
	// Keep old and recent observations to compete with the new completion.
	m := latencyMember(t, 2, 0, func(e *env) {
		clock = e.clock
		s := spec("python", "train.py")
		s.Files = contract.FileManifest{}
		for i := range inputs {
			file := ref(i + 1)
			e.blobs.add(file)
			s.Files[fmt.Sprintf("inputs/%04d.csv", i)] = file
		}
		for i, piece := range []string{"a", "b"} {
			file := ref(901 + i)
			e.blobs.add(file)
			s.Files[piecePrefix+piece+"/inputs/0000.csv"] = file
		}
		archive := ref(903)
		e.blobs.add(archive)
		s.SharedInputs = map[string]contract.SharedInput{"archive": {SHA256: archive.SHA256, SizeBytes: archive.SizeBytes}}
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
	piece := m.exec.planner().byID[runningRef.Job].job.Spec.Files["inputs/0000.csv"]
	const peak = 2 << 30
	var completedAt time.Time
	timing := &observedDecisions{memberOwner: m.memberOwner, beforePlan: func(ctx context.Context) error {
		if !completedAt.IsZero() {
			return nil
		}
		clock.Advance(time.Millisecond)
		completedAt = clock.Now()
		// Move the clock back after committing to verify the plan sees
		// the latest observation even if its timestamp is in the future.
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

	must(t, holdResponsePools(ctx, m, true, func() error {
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
			return fmt.Errorf("tick with a completion before admission: %w", err)
		}
		t.Logf("held bulk and reply pools: check-in %v, tick %v, plan writer %v and %d payload pages", checkinTime, time.Since(start), writerHold(timing.plans[len(timing.plans)-1]), timing.planPages)
		t.Logf("completion held the writer %v across %d steps and read %d input manifest pages", writerHold(timing.completion.Timing), timing.completion.Facts.Steps, timing.renewPages)
		if timing.renewPages != 0 {
			t.Fatalf("completion reread %d input manifest pages", timing.renewPages)
		}
		if timing.planPages > 96 {
			t.Fatalf("plan read %d payload pages while admitted", timing.planPages)
		}
		return m.exec.data.ReadTick(ctx, func(v *paged.View) error {
			key, err := firstFileRenewal(v)
			if err != nil || key == (paged.Key{}) {
				return fmt.Errorf("completion published no durable file renewal: %v", err)
			}
			var file store.File
			found, err := pagedRow(v, store.Files, ref(2).SHA256, &file)
			if err != nil || !found || !file.Seen.Equal(t0) {
				return fmt.Errorf("completion changed the input index before maintenance: %+v, %v", file, err)
			}
			h, err := readPlan(v, 2)
			if err != nil {
				return err
			}
			if !completedAt.After(h.Plan.At) {
				t.Fatalf("completion %v must postdate the plan clock %v", completedAt, h.Plan.At)
			}
			for _, start := range h.Plan.Starts {
				if start.Job == sibling && start.Expected["ram"] == peak {
					return nil
				}
			}
			return fmt.Errorf("sibling %s did not use the admitted observation: %v, reason %+v", sibling, h.Plan.Starts, h.Plan.Reasons[sibling])
		})
	}))
	must(t, m.renewFileRetention(t.Context()))
	must(t, m.exec.data.ReadTick(t.Context(), func(v *paged.View) error {
		if err := requireRenewedFiles(v); err != nil {
			return err
		}
		for _, want := range []struct {
			ref  contract.FileRef
			seen time.Time
		}{{ref(1), t0}, {ref(2), completedAt}, {ref(inputs), completedAt}, {piece, completedAt}, {ref(903), completedAt}} {
			var file store.File
			found, err := pagedRow(v, store.Files, want.ref.SHA256, &file)
			if err != nil || !found || !file.Seen.Equal(want.seen) {
				return fmt.Errorf("input %s seen at %v, want %v (found %t, error %v)", want.ref.SHA256, file.Seen, want.seen, found, err)
			}
		}
		return nil
	}))
	return timing.completion.Facts.Steps

}

func holdResponsePools(ctx context.Context, m *Member, connections bool, action func() error) error {
	// Consume every bulk and reply admission. The custody regression
	// also keeps SQLite transactions open on every public connection.
	var hold func(int) error
	hold = func(remaining int) error {
		if remaining > 0 {
			read := m.exec.data.Read
			if remaining <= 4 {
				read = m.exec.data.ReadControl
			}
			return read(ctx, func(v *paged.View) error {
				if !connections || remaining > 8 {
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

		return action()
	}
	return hold(32)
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
