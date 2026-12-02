package myce

import (
	"errors"
	"testing"
	"time"
)

func maintenanceMachines() (Machine, Machine) {
	a, b := machine("gpu0", "fake"), machine("gpu1", "fake")
	for _, m := range []*Machine{&a, &b} {
		m.HostID = "host"
		m.Device = m.ID
		m.HostMemoryMeasured = true
		m.HostAvailableMemoryGB = 32
	}
	return a, b
}

// Host off never stops started work, so a planned stop of the started attempt
// comes from a critical upgrade's deadline on the host's obligations.
func maintenanceChange(t *testing.T, q *Queue, action string, stop bool) HostMaintenanceStatus {
	t.Helper()
	status, err := q.ChangeHostMaintenance("host", HostMaintenanceRequest{Action: action})
	if err != nil {
		t.Fatal(err)
	}
	if stop {
		if err := q.update(func() error {
			deadline := q.clock.Now().Add(StopGrace)
			for _, p := range q.hostObligations("host") {
				q.maintainHostObligationFor(p, &deadline, causeUpgrade)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return status
}
func maintenanceAssign(t *testing.T, q *Queue, m Machine, priority string) *Job {
	t.Helper()
	s := spec(priority)
	s.AllowedMachines = []string{m.ID}
	s.Needs.HostMemoryGB = 2
	submit(t, q, s)
	j := check(t, q, m, nil).Job
	if j == nil {
		t.Fatal("no assignment", m.ID)
	}
	return j
}

func TestMaintenancePlannedStopsDoNotConsumeRetries(t *testing.T) {
	for _, mode := range []string{"complete", "lost", "restart", "timeout", "pending"} {
		t.Run(mode, func(t *testing.T) {
			q, c := fixture(t)
			a, b := maintenanceMachines()
			if mode == "timeout" {
				if err := q.SetLossTimeouts(time.Hour, time.Hour, time.Hour); err != nil {
					t.Fatal(err)
				}
			}
			check(t, q, b, nil)
			for iteration := 0; iteration < 1; iteration++ {
				j := maintenanceAssign(t, q, a, "production")
				// Keep one job for each sequence; each undergoes repeated planned stops.
				for attempt := 0; attempt < 4; attempt++ {
					if err := q.Started(result(j, false)); err != nil {
						t.Fatal(err)
					}
					maintenanceChange(t, q, "disable", true)
					switch mode {
					case "lost":
						c.Advance(ProductionLossAfter)
						check(t, q, b, nil)
					case "restart":
						old := a.Session
						a.Session = ID()
						if _, err := q.Checkin(Checkin{Machine: a, Fresh: true, PreviousSession: old}); err != nil {
							t.Fatal(err)
						}
					case "timeout":
						c.Advance(job(t, q, j.ID).StopAt.Sub(c.Now()))
						check(t, q, b, nil)
						if got := job(t, q, j.ID); got.State != "stopping" || got.ReleaseConfirmed {
							t.Fatalf("elapsed save grace released a live move: %s released=%t", got.State, got.ReleaseConfirmed)
						}
						r := result(j, false)
						r.ReleaseOnly = true
						if err := q.Complete(r); err != nil {
							t.Fatal(err)
						}
					default:
						r := result(j, false)
						r.Interrupted = true
						if mode == "pending" {
							r.ReleasePending = true
						}
						if err := q.Complete(r); err != nil {
							t.Fatal(err)
						}
						if mode == "pending" {
							r.ReleasePending = false
							r.ReleaseOnly = true
							if err := q.Complete(r); err != nil {
								t.Fatal(err)
							}
						}
					}
					got := job(t, q, j.ID)
					if got.InfrastructureRetries != 0 || got.Losses != 0 || got.State != "queued" {
						t.Fatal("planned stop spent a retry", got)
					}
					// Exact cleanup precedes reuse; lateness never publishes a stale result.
					r := result(j, true)
					r.ReleaseOnly = true
					if err := q.Complete(r); err != nil {
						t.Fatal(err)
					}
					if err := q.Complete(result(j, true)); !errors.Is(err, ErrStale) {
						t.Fatal("old result accepted", err)
					}
					maintenanceChange(t, q, "resume", false)
					j = check(t, q, a, nil).Job
					if j == nil {
						t.Fatal("no retry")
					}
				}
				finish(t, q, j, true)
			}
		})
	}
}
