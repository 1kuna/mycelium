package myce

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"
	"time"
)

func adaptiveLossFixture(t *testing.T, priority string) (*Queue, *fakeClock, Machine, Machine, *Job) {
	t.Helper()
	q, clock := fixture(t)
	if err := q.SetLossTimeouts(0, 0, 0); err != nil {
		t.Fatal(err)
	}
	worker, peer := machine("worker", "fake"), machine("peer", "fake")
	s := spec(priority)
	s.AllowedMachines = []string{worker.ID}
	s.RequirementReasons = map[string]string{"host": "architecture: exercise the selected physical test target"}
	submit(t, q, s)
	job := check(t, q, worker, nil).Job
	if job == nil {
		t.Fatal("no assignment")
	}
	if err := q.Started(result(job, true)); err != nil {
		t.Fatal(err)
	}
	check(t, q, peer, nil)
	for range 4 {
		clock.Advance(time.Second)
		check(t, q, worker, job)
		check(t, q, peer, nil)
	}
	return q, clock, worker, peer, job
}

// Keep the survivor reporting at the fixture's advertised interval. One jump
// with both workers silent would reproduce a fleet outage, not an isolated loss.
func advanceReportingPeer(t *testing.T, q *Queue, clock *fakeClock, peer Machine, elapsed time.Duration) {
	t.Helper()
	for elapsed > 0 {
		step := min(time.Second, elapsed)
		clock.Advance(step)
		check(t, q, peer, nil)
		elapsed -= step
	}
}

// The incident's new 31-second queue tail must be safe even when all preceding
// measurements were fast. No percentile pretraining or class exception is used.
func TestControlClockSlowQueuePreservesAttempts(t *testing.T) {
	for _, priority := range []string{"production", "deadline", "experiment"} {
		t.Run(priority, func(t *testing.T) {
			q, clock, worker, peer, job := adaptiveLossFixture(t, priority)
			for _, delay := range []time.Duration{31 * time.Second, 90 * time.Second} {
				q.mu.Lock()
				clock.Advance(delay)
				q.maintain() // A tick gets its turn before queued check-ins.
				gone := q.s.Machines[worker.ID].Gone
				q.mu.Unlock()
				if gone {
					t.Fatal("queue service time became worker silence")
				}
				got := testJob(q, job.ID)
				if got.State != "running" || got.Losses != 0 || got.InfrastructureRetries != 0 || got.Attempt != job.Attempt {
					t.Fatalf("false interruption: %+v", got)
				}
				status, err := q.HostMaintenanceStatus(hostID(&worker))
				if err != nil || len(status.Workers) != 1 || status.Workers[0].Fresh || !status.Workers[0].Machine.Suspect {
					t.Fatalf("maintenance freshness disagrees: %+v %v", status.Workers, err)
				}
				view, _, err := q.statusSource(t.Context(), "", nil, false, false)
				if err != nil || view.workerFresh(view.s.Machines[worker.ID], view.clock.Now()) || !view.workerSuspect(view.s.Machines[worker.ID], view.clock.Now()) {
					t.Fatal("detached status lost the service-time fence", err)
				}
				check(t, q, peer, nil)
				check(t, q, worker, job)
			}
		})
	}
}

func TestControlClockDeadWorkerDetection(t *testing.T) {
	for _, overloaded := range []bool{false, true} {
		t.Run(map[bool]string{false: "normal", true: "overloaded"}[overloaded], func(t *testing.T) {
			q, clock, worker, peer, job := adaptiveLossFixture(t, "production")
			allowance := q.machineLossTimeout(worker.ID)
			if overloaded {
				q.mu.Lock()
				clock.Advance(31 * time.Second)
				q.mu.Unlock()
			}
			advanceReportingPeer(t, q, clock, peer, allowance-time.Nanosecond)
			if q.s.Machines[worker.ID].Gone {
				t.Fatal("lost before the measured opportunity allowance")
			}
			clock.Advance(time.Nanosecond)
			check(t, q, peer, nil)
			got := testJob(q, job.ID)
			if !q.s.Machines[worker.ID].Gone || got.State != "queued" || got.Losses != 1 || got.InfrastructureRetries != 1 || got.ReleaseConfirmed {
				t.Fatalf("dead worker not fenced with exact retry/custody: %+v", got)
			}
		})
	}
}

// #1450: a worker's check-in loop can stall on local work (a slow fsync under
// host load) while the process is alive. Its stop-event poll runs separately;
// while that connection is open, the worker's running work and model streams
// are not charged a loss. Suspicion still withholds new work. A dropped
// connection restores the measured allowance, and a wedged loop is still
// confirmed lost once check-in silence passes the bounded stall.
func TestControlClockLiveEventPollIsNotWorkerLoss(t *testing.T) {
	for _, end := range []string{"dropped connection", "wedged loop"} {
		t.Run(end, func(t *testing.T) {
			q, clock, worker, peer, job := adaptiveLossFixture(t, "production")
			server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
			defer server.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			polled := make(chan struct{})
			go func() {
				defer close(polled)
				// Re-poll as the worker's watchStops does after each bounded wait.
				client := Client{URL: server.URL, Token: "test"}
				for ctx.Err() == nil {
					var event WorkerEvent
					_ = client.Call(ctx, "GET", "/api/workers/"+worker.ID+"/events?session="+worker.Session, nil, &event)
				}
			}()
			polling := func() bool {
				q.contactMu.Lock()
				defer q.contactMu.Unlock()
				p := q.workerPolls[worker.ID][worker.Session]
				return p != nil && p.open > 0
			}
			state := func() (bool, bool, Job) {
				q.mu.Lock()
				defer q.mu.Unlock()
				m := q.s.Machines[worker.ID]
				return m.Gone, q.workerSuspect(m, clock.Now()), *testJob(q, job.ID)
			}
			await(t, polling)
			q.mu.Lock()
			allowance := q.machineLossTimeout(worker.ID)
			q.contactMu.Lock()
			bound := q.checkinStallBound(q.s.Machines[worker.ID])
			q.contactMu.Unlock()
			q.mu.Unlock()
			stalled := 3 * allowance
			advanceReportingPeer(t, q, clock, peer, stalled)
			gone, suspect, got := state()
			if gone || got.State != "running" || got.Losses != 0 || got.InfrastructureRetries != 0 || got.Attempt != job.Attempt {
				t.Fatalf("live worker with stalled check-ins charged a loss: gone=%v state=%s losses=%d retries=%d attempt=%d", gone, got.State, got.Losses, got.InfrastructureRetries, got.Attempt)
			}
			if !suspect {
				t.Fatal("stalled check-ins must still withhold new work")
			}
			if end == "dropped connection" {
				cancel()
				<-polled
				await(t, func() bool { return !polling() })
				advanceReportingPeer(t, q, clock, peer, allowance)
			} else {
				advanceReportingPeer(t, q, clock, peer, allowance+bound-2*time.Second-stalled)
				if gone, _, got = state(); gone || got.Losses != 0 {
					t.Fatalf("lost before the stall bound %v: gone=%v losses=%d", bound, gone, got.Losses)
				}
				advanceReportingPeer(t, q, clock, peer, 3*time.Second)
				if !polling() {
					t.Fatal("poll closed; the wedged case needs it open")
				}
			}
			gone, _, got = state()
			if !gone || got.Losses != 1 {
				t.Fatalf("%s not confirmed lost: gone=%v losses=%d", end, gone, got.Losses)
			}
		})
	}
}

func TestControlClockCancelledQueueWaitDoesNotChargeRetry(t *testing.T) {
	q, clock, worker, peer, job := adaptiveLossFixture(t, "production")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	q.mu.Lock()
	done := make(chan error, 1)
	go func() {
		_, err := q.CheckinContext(ctx, Checkin{Machine: worker, Running: &Execution{ID: job.ID, Attempt: job.Attempt}})
		done <- err
	}()
	await(t, func() bool {
		q.contactMu.Lock()
		defer q.contactMu.Unlock()
		return len(q.contacts[worker.ID].pending) != 0
	})
	clock.Advance(90 * time.Second)
	cancel()
	q.maintain()
	q.mu.Unlock()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	clock.Advance(time.Second) // The worker's first actual reconnect interval.
	check(t, q, peer, nil)
	check(t, q, worker, job)
	got := testJob(q, job.ID)
	if got.State != "running" || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("cancelled queue wait charged a retry: %+v", got)
	}
}

func TestRestartGraceExpiryRetainsExactHandover(t *testing.T) {
	q, clock, worker, peer, attempt := adaptiveLossFixture(t, "production")
	if err := q.update(func() error {
		q.s.WorkerHandovers = map[string]workerHandover{worker.ID: {
			Session: worker.Session, Attempts: []Execution{{ID: attempt.ID, Attempt: attempt.Attempt}},
		}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	q = reopenQueue(t, q, clock)
	q.mu.control.begin()
	defer q.mu.control.end(func() {})
	check(t, q, peer, nil)
	clock.Advance(RestartGrace)
	check(t, q, peer, nil)
	if got := testJob(q, attempt.ID); q.inRestartGrace(clock.Now()) || q.s.Machines[worker.ID].Gone ||
		got.State != "running" || got.Attempt != attempt.Attempt || got.Losses != 0 || got.InfrastructureRetries != 0 {
		t.Fatalf("an exact handover lost protection at restart grace expiry: %+v", got)
	}
}

func TestControlClockFailedSessionReplacementRestoresLossDetection(t *testing.T) {
	q, clock, worker, peer, job := adaptiveLossFixture(t, "production")
	allowance := q.machineLossTimeout(worker.ID)
	if _, err := q.db.Exec(`CREATE TRIGGER contact_fail BEFORE UPDATE ON queue_state BEGIN SELECT RAISE(ABORT,'contact failure'); END`); err != nil {
		t.Fatal(err)
	}
	replacement := worker
	replacement.Session = "replacement-session"
	if _, err := q.Checkin(Checkin{Machine: replacement, Fresh: true, PreviousSession: worker.Session, period: time.Second}); err == nil {
		t.Fatal("failed commit accepted replacement")
	}
	if q.s.Machines[worker.ID].Session != worker.Session || q.machineLossTimeout(worker.ID) != allowance {
		t.Fatal("failed replacement disabled the restored session's loss detector")
	}
	if _, err := q.db.Exec(`DROP TRIGGER contact_fail`); err != nil {
		t.Fatal(err)
	}
	advanceReportingPeer(t, q, clock, peer, allowance)
	got := testJob(q, job.ID)
	if !q.s.Machines[worker.ID].Gone || got.Losses != 1 || got.InfrastructureRetries != 1 || got.State != "queued" {
		t.Fatalf("restored dead session stranded its attempt: %+v", got)
	}
}

func TestControlClockNetworkRecoveryExcludesQueueStall(t *testing.T) {
	for _, delay := range []time.Duration{31 * time.Second, 90 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			q, clock, worker, peer, job := adaptiveLossFixture(t, "production")
			lastSeen := q.s.Machines[worker.ID].LastSeen
			clock.Advance(time.Hour)
			if err := q.Tick(); err != nil {
				t.Fatal(err)
			}
			check(t, q, peer, nil)
			if q.s.NetworkRecoveryAt.IsZero() {
				t.Fatal("reconnect missed the recovery epoch")
			}
			q.mu.Lock()
			clock.Advance(delay)
			q.maintain()
			q.mu.Unlock()
			got := testJob(q, job.ID)
			if q.s.Machines[worker.ID].Gone || got.State != "running" || got.Losses != 0 || got.InfrastructureRetries != 0 || !q.s.Machines[worker.ID].LastSeen.Equal(lastSeen) {
				t.Fatalf("blocked recovery charged false loss or invented a heartbeat: %+v", got)
			}
			if !q.workerSuspect(q.s.Machines[worker.ID], clock.Now()) {
				t.Fatal("recovery fabricated healthy status")
			}
			advanceReportingPeer(t, q, clock, peer, q.machineLossTimeout(worker.ID))
			got = testJob(q, job.ID)
			if !q.s.Machines[worker.ID].Gone || got.Losses != 1 || got.InfrastructureRetries != 1 {
				t.Fatalf("recovery hid real loss after service resumed: %+v", got)
			}
		})
	}
}
