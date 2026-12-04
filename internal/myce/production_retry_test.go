package myce

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestProductionInfrastructureRetryLimit(t *testing.T) {
	for _, mode := range []string{"interrupted", "lost", "worker-restart", "queue-restart", "leave", "operator", "polite"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("one", "fake")
			m.HostID = "host"
			s := spec("production")
			s.SubmissionKey = "same-stage"
			s.Resumable = false
			submitted := submit(t, q, s)
			for attempt := 1; attempt <= 3; attempt++ {
				running := check(t, q, m, nil).Job
				if running == nil || running.ID != submitted.ID || running.Attempt != attempt || running.Spec.SubmissionKey != s.SubmissionKey {
					t.Fatalf("attempt %d: %+v", attempt, running)
				}
				if err := q.Started(result(running, false)); err != nil {
					t.Fatal(err)
				}
				clock.Advance(time.Second)
				switch mode {
				case "lost":
					clock.Advance(ProductionLossAfter)
					check(t, q, observer(), nil)
				case "queue-restart":
					// Reopen the real persisted queue, then expire the unreported attempt.
					path, root := "", q.root
					if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
						t.Fatal(err)
					}
					if err := q.Close(); err != nil {
						t.Fatal(err)
					}
					var err error
					q, err = Open(path, root, clock)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { q.Close() })
					fakeCheckpointAvailability(t, q, true)
					q.SetRestartGrace(time.Second)
					clock.Advance(time.Second)
					if err := q.Tick(); err != nil {
						t.Fatal(err)
					}
				case "worker-restart":
					old := m.Session
					m.Session = fmt.Sprintf("session-%d", attempt)
					if _, err := q.Checkin(Checkin{Machine: m, Fresh: true, PreviousSession: old, Running: &Execution{ID: running.ID, Attempt: running.Attempt}}); err != nil {
						t.Fatal(err)
					}
				default:
					if mode == "leave" {
						if err := q.Leave(m.ID, true); err != nil {
							t.Fatal(err)
						}
					}
					r := result(running, false)
					r.Interrupted, r.OperatorStop, r.PoliteStop = true, mode == "operator", mode == "polite"
					if err := q.Complete(r); err != nil {
						t.Fatal(err)
					}
					// A leaving worker is replaced by a new session before its next pull.
					if mode == "leave" {
						m.ID, m.Session = fmt.Sprintf("leave-%d", attempt), fmt.Sprintf("leave-%d", attempt)
					}
				}
				got := job(t, q, submitted.ID)
				want := "queued"
				if attempt == 3 {
					want = "failed"
				}
				retries := min(attempt, 2)
				if mode == "leave" {
					// A queue-ordered leave spends no retry. Bare worker
					// operator and polite receipts keep their legacy policy.
					want, retries = "queued", 0
				}
				if got.InfrastructureRetries != retries || got.State != want || want == "failed" && got.Reason != "infrastructure_retries_exhausted" {
					t.Fatalf("after interruption %d: state=%s retries=%d reason=%s, want %s with %d retries", attempt, got.State, got.InfrastructureRetries, got.Reason, want, retries)
				}
				if want == "failed" && (got.FinishedAt == nil || !got.FinishedAt.Equal(clock.Now())) {
					t.Fatal("missing terminal time", got)
				}
				if want == "queued" {
					if err := q.Complete(result(running, true)); !errors.Is(err, ErrStale) {
						t.Fatal("late result accepted", err)
					}
				}
				replay := submit(t, q, s)
				if replay.ID != submitted.ID || replay.Attempt != got.Attempt || replay.State != got.State {
					t.Fatal("key replay changed job", replay)
				}
			}
			got := check(t, q, m, nil).Job
			if mode == "leave" {
				if got == nil || got.Attempt != 4 || got.ID != submitted.ID {
					t.Fatal("planned leave exhausted the retry budget", got)
				}
				finish(t, q, got, true)
			} else if got != nil {
				t.Fatal("fourth attempt assigned", got)
			}
		})
	}
}

func TestProductionRetryRejectsOldProgressAndCompletesOnce(t *testing.T) {
	q, clock := fixture(t)
	m := machine("one", "fake")
	s := spec("production")
	s.SubmissionKey = "stable-stage"
	submit(t, q, s)
	old := check(t, q, m, nil).Job
	if err := q.Started(result(old, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(ProductionLossAfter)
	check(t, q, observer(), nil)
	// Unlike experiment recovery, a superseded production execution cannot win
	// back ownership by returning before reassignment or with newer progress.
	if reply := check(t, q, m, old); !reply.Kill {
		t.Fatal("old attempt recovered ownership", reply)
	}
	// The rejected old report does not release its original GPU slot.
	current := check(t, q, machine("retry", "fake"), nil).Job
	if current == nil || current.ID != old.ID || current.Attempt != 2 {
		t.Fatal(current)
	}
	if err := q.Started(result(current, false)); err != nil {
		t.Fatal(err)
	}
	if err := q.Complete(result(old, true)); !errors.Is(err, ErrStale) {
		t.Fatal("late old result", err)
	}
	finish(t, q, current, true)
	finish(t, q, current, true) // delivery retry is idempotent
	if next := check(t, q, m, nil).Job; next != nil {
		t.Fatal("completed job ran again", next)
	}
	got := job(t, q, current.ID)
	if got.State != "succeeded" || got.Attempt != 2 || got.InfrastructureRetries != 1 || submit(t, q, s).ID != got.ID {
		t.Fatal(got)
	}
}
