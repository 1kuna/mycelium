package myce

import (
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestPermanentWorkerLeave(t *testing.T) {
	for _, mode := range []string{"wait", "now"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			m := m3Machine()
			s := spec("experiment")
			s.Resumable = false
			submitted := submit(t, q, s)
			attempt := assignedJob(machineCheck(t, q, m))
			if attempt == nil || attempt.ID != submitted.ID {
				t.Fatal("worker did not take job")
			}
			remove := func(req workerRemovalRequest, wantReady bool) {
				t.Helper()
				ready, err := q.removeWorker(t.Context(), m.ID, req)
				if err != nil || ready != wantReady {
					t.Fatalf("uninstall readiness %v, want %v: %v", ready, wantReady, err)
				}
			}
			req := workerRemovalRequest{Host: hostID(&m), Session: m.Session, Now: mode == "now"}
			remove(req, false)
			wantState := "running"
			if req.Now {
				wantState = "stopping"
			}
			wantMove := MoveReason("")
			if req.Now {
				wantMove = moveLeave
			}
			if got := job(t, q, attempt.ID); got.State != wantState || attemptMove(got) != wantMove {
				t.Fatalf("after %s job is %s move %q, want %s move %q", mode, got.State, attemptMove(got), wantState, wantMove)
			}
			if reply := machineCheck(t, q, m, attempt); !reply.Leave {
				t.Fatal("worker did not enter leave")
			}
			clock.Advance(StopGrace + time.Second)
			machineCheck(t, q, m) // An omitted report does not prove release.
			final := req
			final.Stopped = true
			if ready, err := q.removeWorker(t.Context(), m.ID, final); err == nil || ready {
				t.Fatal("removed an unconfirmed copy", ready, err)
			}
			if req.Now {
				finishInterrupted(t, q, attempt)
				if state := job(t, q, attempt.ID).State; state != "queued" {
					t.Fatal("stopped job did not requeue", state)
				}
			} else {
				finish(t, q, attempt, true)
				if state := job(t, q, attempt.ID).State; state != "succeeded" {
					t.Fatal("non-resumable job did not finish in place", state)
				}
			}
			machineCheck(t, q, m)
			remove(req, true)
			remove(final, true)
			remove(final, true) // The first response can be lost.
			if _, err := q.Checkin(Checkin{Machine: m, Fresh: true}); err == nil {
				t.Fatal("retired worker resurrected its status row")
			}
			snapshot, err := q.Snapshot()
			if err != nil || slices.ContainsFunc(snapshot.Machines, func(v *Machine) bool { return v.ID == m.ID }) || snapshot.HostStates[req.Host] != "" {
				t.Fatalf("status retained the departed worker or host: machines=%v hosts=%v err=%v", snapshot.Machines, snapshot.HostStates, err)
			}
			if req.Now {
				replacement := m
				replacement.ID, replacement.HostID, replacement.Session = "second", "second-host", "another-session"
				next := assignedJob(machineCheck(t, q, replacement))
				if next == nil || next.ID != attempt.ID || next.Attempt != attempt.Attempt+1 {
					t.Fatal("requeued work did not move to the second worker", next)
				}
			}
		})
	}
}

func TestWorkerRetirementSurvivesQueueRestart(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	db, root := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	open := func() *Queue {
		t.Helper()
		q, err := Open(db, root, clock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { q.Close() })
		fakeCheckpointAvailability(t, q, true)
		return q
	}
	q := open()
	m := machine("departing", "fake", "departing-host")
	check(t, q, m, nil)
	req := workerRemovalRequest{Host: hostID(&m), Session: m.Session}
	if ready, err := q.removeWorker(t.Context(), m.ID, req); err != nil || ready {
		t.Fatal("expected live worker to acknowledge leave first", ready, err)
	}
	check(t, q, m, nil)
	before, err := q.cachedPublicSnapshot()
	if err != nil || before.HostStates[req.Host] == "" {
		t.Fatal("status cache fixture did not include departing host", err)
	}
	req.Stopped = true
	if ready, err := q.removeWorker(t.Context(), m.ID, req); err != nil || !ready {
		t.Fatal("retire worker", ready, err)
	}
	after, err := q.cachedPublicSnapshot()
	if err != nil || after.HostStates[req.Host] != "" {
		t.Fatal("status cache served the retired host", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q = open()
	if _, err := q.Checkin(Checkin{Machine: m, Fresh: true}); err == nil {
		t.Fatal("restarted queue accepted retired session")
	}
	if ready, err := q.removeWorker(t.Context(), m.ID, req); err != nil || !ready {
		t.Fatal("restarted queue lost committed removal receipt", ready, err)
	}
	m.Session = "new-install-session"
	if _, err := q.Checkin(Checkin{Machine: m, Fresh: true}); err != nil {
		t.Fatal("new installation could not join", err)
	}
	if _, err := q.removeWorker(t.Context(), m.ID, req); err == nil {
		t.Fatal("old receipt removed a replacement")
	}
}
