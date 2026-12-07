package myce

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPriorityPreemptionRevokesUnstartedOffer(t *testing.T) {
	q, _ := fixture(t)
	work := spec("experiment")
	work.Needs.MinDeviceMemoryGB = 8
	submitted := submit(t, q, work)
	m := machine("one", "fake")
	m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 32
	offer := check(t, q, m, nil).Job
	if offer == nil || offer.ID != submitted.ID {
		t.Fatal("missing attempt offer")
	}
	work.Priority = "production"
	submit(t, q, work)
	if got := job(t, q, offer.ID); got.State != "stopping" && got.State != "queued" {
		t.Fatalf("unstarted offer still owns the turn: %s", got.State)
	}
}

func preemptionPolicy(t *testing.T, q *Queue) {
	t.Helper()
	if _, err := q.SetPriorityPolicy(0, PriorityPolicy{Version: 1, Tiers: []PriorityTier{{Name: "urgent", Selectors: []string{"urgent/*"}}, {Name: "other", Selectors: []string{"*/*"}}}}); err != nil {
		t.Fatal(err)
	}
	if err := q.SetLossTimeouts(time.Hour, time.Hour, time.Hour); err != nil {
		t.Fatal(err)
	}
}

func TestPriorityPreemptionOutcomePrecedence(t *testing.T) {
	// Victim tier does not reach outcome classification; experiment victims
	// added no product path beyond these production rows (#1086).
	for _, priority := range []string{"production"} {
		for _, outcome := range []string{"complete", "interrupted", "independent-exit", "oom", "cancel"} {
			t.Run(priority+"/"+outcome, func(t *testing.T) {
				q, clock := fixture(t)
				preemptionPolicy(t, q)
				victim := submit(t, q, spec(priority))
				m := machine("one", "fake")
				batch := check(t, q, m, nil).Job
				d := spec("experiment")
				d.Project = "urgent"
				submit(t, q, d)
				stop := priorityStop(testJob(q, victim.ID))
				if stop == nil {
					t.Fatal("no planned stop")
				}
				facts := attemptCause{PriorityStop: stop, memberOutcome: memberOutcome{Exit: &memberExit{Status: 143, ObservedAt: clock.Now().Add(time.Second)}}}
				if outcome == "interrupted" || outcome == "cancel" {
					facts.Signals = []deliveredSignal{{Signal: "TERM", At: clock.Now()}}
				}
				if outcome == "oom" {
					facts.OutOfMemory = true
				}
				r := result(batch, outcome == "complete")
				if r.Success {
					facts.Exit.Status = 0
				}
				if outcome == "cancel" {
					if err := q.Cancel(victim.ID); err != nil {
						t.Fatal(err)
					}
					facts.Cancelled = true
				}
				r = classifyAttemptOutcome(r, facts)
				if (r.PriorityStop != nil) != (outcome == "interrupted") {
					t.Fatal("intent manufactured interruption or lost provenance", r)
				}
				// The deadline authorizes kill, never retries ahead of the member's result.
				clock.Advance(10 * time.Second)
				check(t, q, m, batch)
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
				want := map[string]string{"complete": "succeeded", "interrupted": "queued", "independent-exit": "failed", "oom": "failed", "cancel": "cancelled"}[outcome]
				got := job(t, q, victim.ID)
				if got.State != want || got.InfrastructureRetries != 0 || got.Losses != 0 {
					t.Fatal("precedence", got)
				}
			})
		}
	}
}

func TestPriorityPreemptionCheckpointQueueRestart(t *testing.T) {
	q, clock := fixture(t)
	preemptionPolicy(t, q)
	s := spec("production")
	s.SubmissionKey = "priority-resume"
	victim := submit(t, q, s)
	m := machine("one", "fake")
	batch := check(t, q, m, nil).Job
	if err := q.Started(result(batch, false)); err != nil {
		t.Fatal(err)
	}
	checkpoint := attemptCheckpoint(*batch)
	if err := os.MkdirAll(checkpoint, 0700); err != nil {
		t.Fatal(err)
	}
	durable := []byte(`{"myce_checkpoint":{"generation":7},"value":42}`)
	if err := os.WriteFile(filepath.Join(checkpoint, "checkpoint.json"), durable, 0600); err != nil {
		t.Fatal(err)
	}
	d := spec("experiment")
	d.Project = "urgent"
	demand := submit(t, q, d)
	stopping := job(t, q, victim.ID)
	if stopping.StopAt == nil {
		t.Fatalf("no planned stop: %s; demand: %s", stopping.State, job(t, q, demand.ID).Reason)
	}
	deadline := *stopping.StopAt
	var path string
	if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	root := q.root
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	var err error
	q, err = Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if err = q.SetLossTimeouts(time.Hour, time.Hour, time.Hour); err != nil {
		t.Fatal(err)
	}
	fakeCheckpointAvailability(t, q, true)
	got := job(t, q, victim.ID)
	if got.StopAt == nil || !got.StopAt.Equal(deadline) || priorityStop(got) == nil || priorityStop(got).Demand != demand.ID {
		t.Fatal("restart lost stop provenance", got)
	}
	check(t, q, m, batch)
	r := result(batch, false)
	r.Interrupted = true
	if err = q.Complete(r); err != nil {
		t.Fatal(err)
	}
	clock.Advance(10 * time.Second)
	high := check(t, q, m, nil).Job
	if high == nil || high.ID != demand.ID {
		t.Fatal("no high assignment", high)
	}
	finish(t, q, high, true)
	resumed := check(t, q, m, nil).Job
	if resumed == nil || resumed.ID != victim.ID || resumed.Attempt != 2 || resumed.Spec.SubmissionKey != s.SubmissionKey || resumed.InfrastructureRetries != 0 {
		t.Fatal("logical identity lost", resumed)
	}
	dest, err := prepareCheckpoint(*resumed)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dest, "checkpoint.json"))
	if err != nil || string(data) != string(durable) {
		t.Fatal("checkpoint not resumed", string(data), err)
	}
	if priorityStop(resumed) != nil {
		t.Fatal("stop cause transferred to new attempt")
	}
	if err = q.Complete(result(batch, true)); err != ErrStale {
		t.Fatal("stale preempted completion accepted", err)
	}
}
