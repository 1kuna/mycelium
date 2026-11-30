package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"mycelium/internal/myce"
)

type waitClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *waitClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *waitClock) advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.now = c.now.Add(d) }

func waitQueue(t *testing.T) (*myce.Queue, *waitClock, string, string) {
	t.Helper()
	clock := &waitClock{now: time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)}
	db, checkpoints := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	return waitOpenQueue(t, db, checkpoints, clock), clock, db, checkpoints
}

func waitOpenQueue(t *testing.T, db, checkpoints string, clock *waitClock) *myce.Queue {
	t.Helper()
	// These fixtures exercise CLI protocols, not storage. Storage tests keep
	// the real availability default by calling myce.Open directly.
	q, err := myce.Open(db, checkpoints, clock, myce.WithCheckpointAvailability(func() bool { return true }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	return q
}

// Headerless direct fixtures establish cadence before assignment.
func currentCLICheckin(q *myce.Queue, clock *waitClock, report myce.Checkin) (myce.Reply, error) {
	reply, err := fixtureQueueCheckin(q, report)
	if err != nil {
		return reply, err
	}
	snapshot, err := q.Snapshot()
	if err != nil {
		return reply, err
	}
	for _, m := range snapshot.Machines {
		if m.ID == report.Machine.ID && m.Session == report.Machine.Session && m.Suspect && reply.Job == nil && len(reply.Attempts) == 0 {
			clock.advance(time.Second)
			return fixtureQueueCheckin(q, report)
		}
	}
	return reply, nil
}

// Read the status API without running another mutation/probe that could hide
// the availability observed by the failed check-in.
func waitAssignmentDiagnostics(q *myce.Queue) string {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/api/status", nil)
	request.Header.Set("Authorization", "Bearer diagnostic-fixture")
	myce.API{Queue: q, Token: "diagnostic-fixture"}.Handler().ServeHTTP(recorder, request)
	var status myce.Snapshot
	if err := json.Unmarshal(recorder.Body.Bytes(), &status); err != nil || recorder.Code != http.StatusOK {
		return fmt.Sprintf("status_code=%d status_error=%v", recorder.Code, err)
	}
	var waiting, workers []string
	for _, j := range status.Jobs {
		waiting = append(waiting, fmt.Sprintf("id=%s state=%s reason=%q", j.ID, j.State, j.Reason))
	}
	for _, m := range status.Machines {
		workers = append(workers, fmt.Sprintf("id=%s admission=%q checkpoint_unavailable=%t", m.ID, m.AdmissionReason, m.CheckpointUnavailable))
	}
	return fmt.Sprintf("waiting=%v nas_status=%q workers=%v", waiting, status.Warning, workers)
}

func fixtureQueueCheckin(q *myce.Queue, c myce.Checkin) (myce.Reply, error) {
	keyed := c.AttemptProtocol != ""
	c.AttemptProtocol = "keyed-attempt-v1"
	if c.Running != nil {
		c.Attempts = []myce.AttemptReport{{Execution: *c.Running, Session: c.Machine.Session, Started: c.Started}}
	}
	c.Running, c.Started = nil, false
	r, err := q.CheckinKeyed(c)
	if !keyed {
		for _, a := range r.Attempts {
			if a.Job != nil {
				r.Job = a.Job
			}
			if len(c.Attempts) == 1 && c.Attempts[0].ID == a.ID && c.Attempts[0].Attempt == a.Attempt && c.Attempts[0].Session == a.Session {
				r.Stop, r.Kill, r.Hold = a.Stop, a.Kill, a.Hold
				r.GraceSeconds, r.PriorityStop, r.UserCancel = a.GraceSeconds, a.PriorityStop, a.UserCancel
			}
		}
	}
	return r, err
}

func waitSubmit(t *testing.T, q *myce.Queue) *myce.Job {
	t.Helper()
	s := myce.Spec{Name: "wait-test", Project: "test", Priority: "experiment"}
	s.Run.Command = []string{"echo", "done"}
	s.Needs.MemoryGB = 1
	s.Needs.Platform.Any = true
	j, err := q.Submit(s)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// A fake worker uses the real queue assignment/result protocol, without processes/GPU.
func waitFinish(t *testing.T, q *myce.Queue, clock *waitClock, success bool) {
	t.Helper()
	defer func() {
		if t.Failed() {
			t.Log(waitAssignmentDiagnostics(q))
		}
	}()
	// Observe assignment before completing it, just as a real worker does.
	// Advance only the old worker's first measured send interval; later
	// assignment retries keep the scheduling clock fixed.
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	var reply myce.Reply
	wait(t, ctx, func() bool {
		var err error
		reply, err = currentCLICheckin(q, clock, myce.Checkin{Machine: waitWorker()})
		if err != nil {
			t.Fatal(err)
		}
		return reply.Job != nil
	})
	if reply.Job == nil {
		t.Fatal("no assignment")
	}
	j := reply.Job
	err := q.Complete(myce.Result{Machine: j.Machine, Session: j.Session, Execution: myce.Execution{ID: j.ID, Attempt: j.Attempt}, Success: success, Error: "bad\ncommand"})
	if err != nil {
		t.Fatal(err)
	}
}

func waitWorker() myce.Machine {
	return myce.Machine{
		ID: "fake", Session: "session", GPU: "fake", FreeMemoryGB: 8, TotalMemoryGB: 8,
		HostMemoryMeasured: true, HostAvailableMemoryGB: 64,
		Capabilities:      []string{"native_isolation_landlock"},
		CapabilityProfile: &myce.CapabilityProfile{OS: "linux", Arch: "amd64", LogicalCPUs: 64, MemoryLayout: "separate", SystemMemoryBytes: 64 << 30, Accelerators: []myce.AcceleratorProfile{{Type: "fake", MemoryBytes: 8 << 30}}},
	}
}
