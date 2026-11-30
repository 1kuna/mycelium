package myce

import (
	"context"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestProductionNonresumableRequeueNoLoss(t *testing.T) {
	q, c := fixture(t)
	s := cpuSpec(1, 1)
	s.Resumable = false
	j := submit(t, q, s)
	m := cpuMachine("one", "one", "fake", 1, 8)
	r := check(t, q, m, nil).Job
	prod := submit(t, q, spec("production"))
	stop := check(t, q, m, r)
	if !stop.Stop || !stop.Kill {
		t.Fatal("production did not immediately kill")
	}
	ack := result(r, false)
	ack.Interrupted = true
	if err := q.Complete(ack); err != nil {
		t.Fatal(err)
	}
	requeued := job(t, q, j.ID)
	if requeued.State != "queued" || requeued.Losses != 0 {
		t.Fatal("preemption consumed retry")
	}
	c.Advance(time.Second)
	p := check(t, q, m, nil).Job
	if p != nil {
		if e := q.Started(result(p, true)); e != nil {
			t.Fatal(e)
		}
		p = job(t, q, p.ID)
	}
	if p == nil || p.ID != prod.ID || p.StartLatencySeconds != 1 {
		t.Fatal("production latency", p)
	}
	finish(t, q, p, true)
	again := check(t, q, m, nil).Job
	if again == nil || again.ID != j.ID || again.Attempt != 2 || again.Losses != 0 {
		t.Fatal("experiment not restarted", again)
	}
	if e := q.Complete(result(r, true)); e != ErrStale {
		t.Fatal("stale result accepted", e)
	}
}
func TestProductionUsesMeasuredSaveTime(t *testing.T) {
	q, c := fixture(t)
	submit(t, q, spec("experiment"))
	m := machine("one", "fake")
	r := check(t, q, m, nil).Job
	recordSaveTimeForTest(t, q, r, 4)
	submit(t, q, spec("production"))
	d := check(t, q, m, r).Attempts[0]
	if d.GraceSeconds != 4 || d.MoveReason != movePreemption {
		t.Fatalf("measured priority move: %+v", d)
	}
	c.Advance(3 * time.Second)
	if check(t, q, m, r).Kill {
		t.Fatal("early kill")
	}
	c.Advance(time.Second)
	if !check(t, q, m, r).Kill {
		t.Fatal("missing grace kill")
	}
}
func TestImmediateStopNotification(t *testing.T) {
	q, _ := fixture(t)
	m := machine("one", "fake")
	submit(t, q, spec("experiment"))
	r := check(t, q, m, nil).Job
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan WorkerEvent, 1)
	go (Worker{Machine: m, Client: Client{URL: server.URL, Token: "test"}}).watchStops(ctx, events)
	recordSaveTimeForTest(t, q, r, 10)
	submit(t, q, spec("production"))
	select {
	case e := <-events:
		if e.ID != r.ID || e.Attempt != r.Attempt || e.GraceSeconds != 10 {
			t.Fatal(e)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("stop waited for heartbeat")
	}
}

// StartDev is the implementation behind myce dev: real HTTP and subprocesses,
// fake GPU only. The experiment ignores TERM to exercise the full 10s grace.
// The test proves preemption starts production and records its latency; the
// 15s target is BenchmarkDevProductionStart, because the fixed 10s grace left
// 5s of slack that shared-host load under -race consumed.
func TestDevProductionStartsUnder15SecondsRealTime(t *testing.T) {
	if testing.Short() {
		t.Skip("real-time production start measurement (HTTP, subprocesses, 10s grace)")
	}
	devProductionStart(t)
}

// Release latency acceptance: -run '^$' -bench DevProductionStart -benchtime 1x.
func BenchmarkDevProductionStart(b *testing.B) {
	for range b.N {
		elapsed := devProductionStart(b)
		b.ReportMetric(elapsed.Seconds(), "submit-to-start-s")
		if elapsed >= 15*time.Second {
			b.Errorf("production latency %s exceeds 15s target", elapsed)
		}
	}
}

func devProductionStart(t testing.TB) time.Duration {
	t.Helper()
	dir := t.TempDir()
	d, e := startTestDev(t, DevConfig{EnvironmentCacheLimit: 1 << 30, Address: "127.0.0.1:0", Database: filepath.Join(dir, "queue.db"), Checkpoints: filepath.Join(dir, "nas"), Token: "test", Workers: 1, MemoryGB: 8, Interval: time.Second})
	if e != nil {
		t.Fatal(e)
	}
	defer d.Close()
	// Immediate delivery independently has a long-poll notification test.
	s := spec("experiment")
	s.Run.Command = []string{"sh", "-c", `if [ "$MYCE_ATTEMPT" != 1 ]; then exit 0; fi; trap '' TERM; echo ready; while :; do sleep 1; done`}
	j, e := d.Queue.Submit(s)
	if e != nil {
		t.Fatal(e)
	}
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	await(t, func() bool {
		logs, e := d.Queue.Logs(j.ID, 0, ctx)
		if e != nil {
			t.Fatal(e)
		}
		if got := storedTestJob(t, d.Queue, j.ID); terminal(got.State) {
			t.Fatalf("experiment exited before preemption: %s: %s", got.State, got.Reason)
		}
		return len(logs) > 0
	})
	p, e := d.Queue.Submit(spec("production"))
	if e != nil {
		t.Fatal(e)
	}
	waitCtx, cancelWait := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancelWait()
	if _, err := d.Client().WaitSubmitted(waitCtx, p); err != nil {
		got := storedTestJob(t, d.Queue, p.ID)
		t.Fatalf("production completion: %v, state=%s reason=%s", err, got.State, got.Reason)
	}
	got := storedTestJob(t, d.Queue, p.ID)
	if got.State != "succeeded" || got.StartedAt == nil {
		t.Fatalf("production did not start and complete: %s: %s; cause=%+v", got.State, got.Reason, got.ExecutionCause)
	}
	logs, err := d.Queue.Logs(p.ID, 0, waitCtx)
	if err != nil || len(logs) == 0 {
		t.Fatalf("production logs missing: %v", err)
	}
	elapsed := got.StartedAt.Sub(got.Queued)
	t.Logf("queue-measured production submitted-to-start %.3fs (no model load)", elapsed.Seconds())
	if got.StartLatencySeconds != elapsed.Seconds() {
		t.Fatal("recorded start latency disagrees with queue timestamps", got)
	}
	return elapsed
}

func TestProductionShorteningPreservesCancellation(t *testing.T) {
	q, c := fixture(t)
	j := submit(t, q, spec("experiment"))
	m := machine("one", "fake")
	r := check(t, q, m, nil).Job
	if e := q.Cancel(j.ID); e != nil {
		t.Fatal(e)
	}
	recordSaveTimeForTest(t, q, r, 10)
	submit(t, q, spec("production"))
	if check(t, q, m, r).GraceSeconds != 10 {
		t.Fatal("cancel grace not shortened")
	}
	c.Advance(10 * time.Second)
	check(t, q, m, r)
	requireState(t, q, j.ID, "cancelled")
}

// Logic-level target: OS scheduling and log delivery cannot affect the queue's
// own measurement. The real-time counterpart above is skipped only with -short.
func TestProductionStartLatencyFakeClock(t *testing.T) {
	q, c := fixture(t)
	submit(t, q, spec("experiment"))
	m := machine("one", "fake")
	run := check(t, q, m, nil).Job
	recordSaveTimeForTest(t, q, run, 10)
	prod := submit(t, q, spec("production"))
	if reply := check(t, q, m, run); !reply.Stop || reply.GraceSeconds != 10 {
		t.Fatal("production grace", reply)
	}
	c.Advance(9 * time.Second)
	if check(t, q, m, run).Kill {
		t.Fatal("killed before production grace")
	}
	c.Advance(time.Second)
	if !check(t, q, m, run).Kill {
		t.Fatal("did not kill at production grace")
	}
	// The keyed worker explicitly acknowledges the stopped execution; an
	// empty heartbeat alone cannot discharge its process custody.
	released := result(run, false)
	released.ReleaseOnly = true
	if err := q.Complete(released); err != nil {
		t.Fatal(err)
	}
	assigned := check(t, q, m, nil).Job
	if assigned == nil || assigned.ID != prod.ID {
		t.Fatal("production not assigned first", assigned)
	}
	c.Advance(time.Second) // command startup, after assignment
	if err := q.Started(result(assigned, true)); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, prod.ID)
	if got.StartedAt == nil || got.StartLatencySeconds != 11 || got.StartLatencySeconds != got.StartedAt.Sub(got.Queued).Seconds() || got.StartLatencySeconds >= 15 {
		t.Fatalf("incorrect queue-measured production latency: %+v", got)
	}
	c.Advance(time.Hour) // slow observer must not change the measured start
	got = job(t, q, prod.ID)
	if got.StartLatencySeconds != 11 {
		t.Fatal("observation changed start measurement", got)
	}
}

// Completion arrives before the worker's next memory report.
func TestProductionPreemptionAcknowledgementDoesNotStopSecondCard(t *testing.T) {
	q, c := fixture(t)
	a, b := machine("a", "fake"), machine("b", "fake")
	submit(t, q, spec("experiment"))
	first := check(t, q, a, nil).Job
	submit(t, q, spec("experiment"))
	second := check(t, q, b, nil).Job
	prod := submit(t, q, spec("production"))
	if !check(t, q, a, first).Stop || check(t, q, b, second).Stop {
		t.Fatal("one production job must stop exactly one experiment")
	}
	c.Advance(time.Second)
	finishInterrupted(t, q, first)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	if check(t, q, b, second).Stop {
		t.Fatal("acknowledged release must count while its memory report is pending")
	}
	assigned := check(t, q, a, nil).Job
	if assigned == nil || assigned.ID != prod.ID {
		t.Fatal("production must start on the first free report", assigned)
	}
	if err := q.Started(result(assigned, true)); err != nil {
		t.Fatal(err)
	}
	if got := job(t, q, prod.ID); got.StartLatencySeconds != 1 {
		t.Fatal("production was delayed", got.StartLatencySeconds)
	}
	requireState(t, q, second.ID, "running")
}

func TestProductionPreemptionTwoJobsStopTwoCards(t *testing.T) {
	for _, newcomerFirst := range []bool{false, true} {
		t.Run(map[bool]string{false: "selected demand first", true: "new demand first"}[newcomerFirst], func(t *testing.T) {
			q, c := fixture(t)
			a, b := machine("a", "fake"), machine("b", "fake")
			submit(t, q, spec("experiment"))
			first := check(t, q, a, nil).Job
			submit(t, q, spec("experiment"))
			second := check(t, q, b, nil).Job
			p1 := submit(t, q, spec("production"))
			c.Advance(time.Second)
			s := spec("production")
			if newcomerFirst {
				// A same-tier newcomer would normally win through its deadline. It
				// must not borrow the release already committed to the first demand.
				due := c.Now().Add(time.Hour)
				s.Deadline = &due
			}
			p2 := submit(t, q, s)
			if !check(t, q, a, first).Stop || !check(t, q, b, second).Stop {
				t.Fatal("two production jobs need two experiment releases")
			}
			if a, b := job(t, q, p1.ID).PreemptionPlacement, job(t, q, p2.ID).PreemptionPlacement; a == nil || b == nil || a.Machine == b.Machine {
				t.Fatal("production demands must retain separate targets", a, b)
			}
			finishInterrupted(t, q, first)
			finishInterrupted(t, q, second)
			one, two := check(t, q, a, nil).Job, check(t, q, b, nil).Job
			if one == nil || two == nil || one.ID == two.ID ||
				(one.ID != p1.ID && one.ID != p2.ID) || (two.ID != p1.ID && two.ID != p2.ID) {
				t.Fatal("both production jobs must start on free reports", one, two)
			}
			if one.ID != p1.ID || two.ID != p2.ID {
				t.Fatal("production demands did not use their selected targets", one.ID, two.ID)
			}
		})
	}
}

func TestProductionPreemptionReleaseGrace(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		name := "stop never completes"
		if acknowledged {
			name = "completion without free memory report"
		}
		t.Run(name, func(t *testing.T) {
			q, c := fixture(t)
			a, b := machine("a", "fake"), machine("b", "fake")
			submit(t, q, spec("experiment"))
			first := check(t, q, a, nil).Job
			submit(t, q, spec("experiment"))
			second := check(t, q, b, nil).Job
			productionSpec := spec("production")
			productionSpec.Needs.MinDeviceMemoryGB = 8
			prod := submit(t, q, productionSpec)
			if !check(t, q, a, first).Stop {
				t.Fatal("first card must stop")
			}
			if acknowledged {
				c.Advance(time.Second)
				finishInterrupted(t, q, first)
				c.Advance(8 * time.Second)
			} else {
				c.Advance(9 * time.Second)
				if check(t, q, a, first).Kill {
					t.Fatal("killed before grace")
				}
			}
			if check(t, q, b, second).Stop {
				t.Fatal("second card stopped before release grace")
			}
			c.Advance(time.Second)
			if err := q.Tick(); err != nil {
				t.Fatal(err)
			}
			production := job(t, q, prod.ID)
			q.mu.Lock()
			plan := q.roomPlan(production, q.s.Machines[a.ID], true)
			q.mu.Unlock()
			if plan != nil {
				t.Fatal("expired release credit still supplies a placement plan")
			}
			// #662 retains the selected host even when planning credit expires.
			// Grace authorizes killing the selected victim, never another stop
			// on a host this demand will not use, nor admission without release.
			if check(t, q, b, second).Stop {
				t.Fatal("release grace redirected demand to an unrelated card")
			}
			if !acknowledged {
				reply := check(t, q, a, first)
				if !reply.Kill || reply.Job != nil {
					t.Fatal("expired grace must kill without admitting replacement", reply)
				}
				requireState(t, q, prod.ID, "queued")
				finishInterrupted(t, q, first)
			}
			a.FreeMemoryGB = 0
			if next := check(t, q, a, nil).Job; next != nil {
				t.Fatal("exact release without free memory admitted work", next)
			}
			requireState(t, q, prod.ID, "queued")
			a.FreeMemoryGB = 8
			next := check(t, q, a, nil).Job
			if next == nil || next.ID != prod.ID || next.Machine != first.Machine {
				t.Fatal("production did not start on its selected released host", next)
			}
			if err := q.Started(result(next, false)); err != nil {
				t.Fatal(err)
			}
			requireState(t, q, second.ID, "running")
		})
	}
}

func TestProductionPreemptionFullReportSupersedesReleaseCredit(t *testing.T) {
	q, c := fixture(t)
	a, b := machine("a", "fake"), machine("b", "fake")
	submit(t, q, spec("experiment"))
	first := check(t, q, a, nil).Job
	submit(t, q, spec("experiment"))
	second := check(t, q, b, nil).Job
	productionSpec := spec("production")
	productionSpec.Needs.MinDeviceMemoryGB = 8
	prod := submit(t, q, productionSpec)
	c.Advance(time.Second)
	finishInterrupted(t, q, first)
	a.FreeMemoryGB = 0 // The command exited, but the memory remains unavailable.
	if check(t, q, a, nil).Job != nil {
		t.Fatal("release credit cannot admit work")
	}
	drainAdmissionWait(t, q)
	if q.roomPlan(job(t, q, prod.ID), q.s.Machines[a.ID], true) != nil {
		t.Fatal("full memory report retained speculative release credit")
	}
	// #662 forbids redirecting the demand after it caused this release.
	// A full report supersedes credit, but cannot authorize an unrelated stop.
	if check(t, q, b, second).Stop {
		t.Fatal("unavailable-memory report redirected demand to another victim")
	}
	requireState(t, q, prod.ID, "queued")
	a.FreeMemoryGB = 8
	next := check(t, q, a, nil).Job
	if next == nil || next.ID != prod.ID || next.Machine != first.Machine {
		t.Fatal("production did not use its selected host after memory recovered", next)
	}
	if err := q.Started(result(next, false)); err != nil {
		t.Fatal(err)
	}
	requireState(t, q, second.ID, "running")
}
