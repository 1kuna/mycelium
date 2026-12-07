package myce

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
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

func maintenanceChange(t *testing.T, q *Queue, action string, stop bool) HostMaintenanceStatus {
	t.Helper()
	status, err := q.ChangeHostMaintenance("host", HostMaintenanceRequest{Action: action, Stop: stop})
	if err != nil {
		t.Fatal(err)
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

func TestHostStatusBusyHost(t *testing.T) {
	q, _ := fixture(t)
	m, sibling := maintenanceMachines()
	check(t, q, sibling, nil)
	j := maintenanceAssign(t, q, m, "production")
	if err := q.Started(result(j, false)); err != nil {
		t.Fatal(err)
	}
	maintenanceChange(t, q, "drain", false)
	// The incident response was about 430 KB. Keep that much retained driver
	// evidence alongside a real running attempt in the committed generation.
	release := &RunningRelease{Version: "fixture-release", Commit: "fixture-commit"}
	if err := q.update(func() error {
		q.touchMachine(m.ID)
		q.s.Machines[m.ID].Release = release
		q.s.Machines[m.ID].Devices = []MachineDevice{{ID: "0", Platform: "fake", Identity: "card", FreeMemoryGB: 4,
			FaultEvidence: []*FaultEvidence{{Event: "retained-driver-event", Host: map[string]string{"detail": strings.Repeat("x", 430_000)}}}}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "fixture-token"}.Handler())
	defer server.Close()
	c := Client{URL: server.URL, Token: "fixture-token", HTTP: server.Client()}
	compact := func(ctx context.Context) (*HostMaintenanceStatus, error) {
		var got HostMaintenanceStatus
		return &got, c.Call(ctx, "GET", "/api/hosts/host/maintenance?view=compact", nil, &got)
	}
	t.Run("payload", func(t *testing.T) {
		got, err := compact(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("default response: %d bytes", len(data))
		if len(data) > 4<<10 || strings.Contains(string(data), "retained-driver-event") {
			t.Errorf("default included retained driver evidence (%d bytes)", len(data))
		}
		var view struct{ Hold *Hold }
		if err := json.Unmarshal(data, &view); err != nil {
			t.Fatal(err)
		}
		if !got.Healthy || got.Quiescent || got.Policy.Mode != "drained" || view.Hold == nil || view.Hold.Kind != "host_disabled" || len(got.Attempts) != 1 || got.Attempts[0].ID != j.ID || !got.Attempts[0].Started {
			t.Fatal("default lost current health, hold or running execution")
		}
		if len(got.Workers) != 2 || got.Workers[0].Machine.Release == nil || got.Workers[0].Machine.Release.Version != release.Version || got.Workers[0].Machine.FreeHostMemoryGB <= 0 {
			t.Fatal("default lost running release or available room")
		}
	})
	t.Run("writer_busy", func(t *testing.T) {
		// Keep the writer turn occupied until the observer returns. One second
		// leaves four of the CLI's five seconds for transport and process overhead.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		q.mu.Lock()
		started := time.Now()
		got, err := compact(ctx)
		q.mu.Unlock()
		t.Logf("default response with queue writer occupied: %s", time.Since(started))
		if err != nil {
			t.Fatal(err)
		}
		if !got.Healthy || got.Quiescent || len(got.Attempts) != 1 || got.Attempts[0].ID != j.ID {
			t.Fatal("busy read lost committed health or custody")
		}
	})
	t.Run("history", func(t *testing.T) {
		var got HostMaintenanceStatus
		if err := c.Call(t.Context(), "GET", "/api/hosts/host/maintenance", nil, &got); err != nil {
			t.Fatal(err)
		}
		evidence := got.Workers[0].Machine.Devices[0].FaultEvidence
		if len(evidence) != 1 || evidence[0].Event != "retained-driver-event" || len(evidence[0].Host["detail"]) != 430_000 {
			t.Fatal("history lost retained device evidence")
		}
	})
	t.Run("after_release", func(t *testing.T) {
		finish(t, q, j, true)
		got, err := compact(t.Context())
		if err != nil || !got.Quiescent || len(got.Attempts) != 0 {
			t.Fatalf("report lost the drained host's release: %v, %+v", err, got)
		}
	})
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
