package myce

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// Logging may outlive the control call that triggered admission capture.
// Readers and resets must share a lock with writes, not just log.Logger's
// writer lock. Keep the buffer private so snapshots cannot alias live bytes.
type testLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *testLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *testLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *testLogBuffer) Len() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Len()
}

func (b *testLogBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func testLogEvent(t testing.TB, output, event string) string {
	t.Helper()
	var found string
	for _, line := range strings.Split(output, "\n") {
		if strings.Contains(" "+line+" ", " event="+event+" ") {
			if found != "" {
				t.Fatalf("duplicate %s event: %s", event, output)
			}
			found = line
		}
	}
	if found == "" {
		t.Fatalf("missing %s event: %s", event, output)
	}
	return found
}

// The writer checks the production logging boundary, not just the log text.
type launchLogWriter struct {
	q *Queue
	t *testing.T
	testLogBuffer
}

func (w *launchLogWriter) Write(b []byte) (int, error) {
	line := string(b)
	if strings.Contains(line, "event=slow_launch_authorization") || strings.Contains(line, "event=slow_queue_mutex_hold") || strings.Contains(line, "event=launch_rejected") {
		if !w.q.mu.TryLock() {
			w.t.Error("launch logging held the queue lock")
		} else {
			w.q.mu.Unlock()
		}
	}
	return w.testLogBuffer.Write(b)
}

func TestHostLaunchSlowAuthorizationTelemetry(t *testing.T) {
	q, _ := fixture(t)
	m := machine("private-machine", "fake")
	submit(t, q, spec("experiment"))
	a := check(t, q, m, nil).Job
	logs := &launchLogWriter{q: q, t: t}
	old := log.Writer()
	log.SetOutput(logs)
	defer log.SetOutput(old)
	queueHoldTelemetry.Store("launch", &telemetryBudget{})
	holdTelemetry("launch").admit(time.Millisecond)
	entered := make(chan struct{})
	q.checkpointProbe = func() bool { close(entered); return true }
	q.mu.Lock()
	done := make(chan error, 1)
	go func() {
		done <- q.AuthorizeLaunch(HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: a.ID, Attempt: "1"})
	}()
	<-entered
	// Telemetry measures wall time; this is lock contention, not scheduling time.
	<-time.After(750 * time.Millisecond)
	q.mu.Unlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	q.checkpointProbe = func() bool { return true }
	line := logs.String()
	if strings.Count(line, "event=slow_launch_authorization") != 1 || strings.Contains(line, "private") {
		t.Fatal("missing, duplicated or unsafe slow request log", line)
	}
	line = testLogEvent(t, line, "slow_launch_authorization")
	fields := map[string]float64{}
	for _, word := range strings.Fields(line) {
		key, value, ok := strings.Cut(word, "=")
		if ok {
			var number float64
			if _, err := fmt.Sscan(value, &number); err == nil {
				fields[key] = number
			}
		}
	}
	for _, key := range []string{"duration_ms", "mutex_wait_ms", "sqlite_commit_ms"} {
		if _, ok := fields[key]; !ok {
			t.Errorf("missing %s in %s", key, line)
		}
	}
	if fields["duration_ms"] < 500 || fields["mutex_wait_ms"] < 500 || fields["sqlite_commit_ms"] <= 0 || !strings.Contains(line, "ok=true") {
		t.Error("timing lost the blocked mutex or real commit", line)
	}
	logs.Reset()
	if err := q.AuthorizeLaunch(HostLaunch{Machine: m.ID, Session: m.Session, Kind: "batch", Key: a.ID, Attempt: "1"}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String(), "event=slow_launch_authorization") {
		t.Fatal("fast authorization logged as slow", logs.String())
	}
}

func TestCheckinBodyPhaseTelemetry(t *testing.T) {
	q, clock := fixture(t)
	m := machine("private-machine", "fake")
	if _, err := q.Checkin(Checkin{Machine: m, period: time.Second}); err != nil {
		t.Fatal(err)
	}
	decisionTime := clock.Now()
	observational := &fakeClock{now: clock.Now()}
	q.holdClock = observational
	// Advance only telemetry time, leaving every scheduling decision unchanged.
	// Inclusive helpers finish before these advances; their enclosing phases
	// must attribute the delay, including the deferred reply plans and tail.
	q.observeBodyPhase = func(name string, _ time.Duration) {
		switch name {
		case "maintain":
			observational.Advance(300 * time.Millisecond)
		case "environment_plan":
			observational.Advance(200 * time.Millisecond)
		case "health":
			observational.Advance(100 * time.Millisecond)
		}
	}
	var measured queueHoldPhases
	q.observePersistenceHold = func(p queueHoldPhases) {
		if p.checkinBody {
			measured = p
		}
	}
	if _, err := q.Checkin(Checkin{Machine: m, period: time.Second}); err != nil {
		t.Fatal(err)
	}
	if q.activeHold != nil || !clock.Now().Equal(decisionTime) {
		t.Fatal("telemetry leaked transaction state or changed the decision clock")
	}
	logs := &launchLogWriter{q: q, t: t}
	old := log.Writer()
	log.SetOutput(logs)
	defer log.SetOutput(old)
	const operation = "checkin_phase_test"
	queueHoldTelemetry.Store(operation, &telemetryBudget{})
	holdTelemetry(operation).admit(time.Millisecond)
	logQueueHold(measured.last.Sub(measured.started), operation, nil, &measured)
	line := logs.String()
	for _, field := range []string{
		"duration_ms=600.000", "mutex_hold_ms=300.000", "off_lock_prepare_ms=300.000",
		"fn_body_ms=300.000", "body_checkin_inventory_ms=0.000",
		"body_checkin_memory_ms=0.000", "body_checkin_reconcile_ms=0.000",
		"body_checkin_maintain_ms=300.000", "body_checkin_attempts_ms=0.000",
		"body_checkin_plans_ms=200.000", "body_transaction_tail_ms=100.000",
		"body_environment_plan_ms=0.000", "body_model_plan_ms=0.000",
		"body_copy_plan_ms=0.000", "body_health_ms=0.000",
	} {
		if !strings.Contains(line, field) {
			t.Errorf("missing %s in %s", field, line)
		}
	}
	if strings.Contains(line, "private-machine") {
		t.Fatal("check-in telemetry disclosed request data", line)
	}
	// A failed callback still ends its last phase and clears the timer.
	m.Session = "other-session"
	if _, err := q.Checkin(Checkin{Machine: m}); err == nil || q.activeHold != nil {
		t.Fatal("failed check-in lost its error or retained an active hold", err)
	}
}

// #2017 was diagnosed from this line. Every writer waits through an off-lock
// SQLite write, so a slow write after a short physical hold must still log.
func TestSlowOffLockWriteLogsWriterTurn(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		t.Run(fmt.Sprint("rollback=", rollback), func(t *testing.T) {
			q, clock := fixture(t)
			q.inLockCommit = rollback
			check(t, q, machine("writer", "fake"), nil)
			observational := &fakeClock{now: clock.Now()}
			q.holdClock = observational
			var stalled, locked bool
			q.observeQueueRow = func(string, []any) {
				if !stalled {
					stalled = true
					locked = !q.mu.mu.TryLock()
					if !locked {
						q.mu.mu.Unlock()
					}
					observational.Advance(900 * time.Millisecond)
				}
			}
			fn := func() error {
				q.s.LastWorkerContact = q.clock.Now().Add(time.Second)
				return nil
			}
			operation := runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
			queueHoldTelemetry.Store(operation, &telemetryBudget{})
			holdTelemetry(operation).admit(time.Millisecond)
			logs := &launchLogWriter{q: q, t: t}
			old := log.Writer()
			log.SetOutput(logs)
			defer log.SetOutput(old)
			span := &requestSpan{}
			ctx := context.WithValue(t.Context(), requestSpanKey{}, span)
			if err := q.updateRequest(ctx, fn, nil); err != nil {
				t.Fatal(err)
			}
			log.SetOutput(old)
			if !stalled || locked != rollback {
				t.Fatalf("fixture wrote=%t under lock=%t, want under lock=%t", stalled, locked, rollback)
			}
			line := testLogEvent(t, logs.String(), "slow_queue_mutex_hold")
			turn, hold := "duration_ms=900.000", "mutex_hold_ms=0.000 off_lock_write_ms=900.000"
			wantHold, wantOffLock := time.Duration(0), 900*time.Millisecond
			if rollback {
				hold = "mutex_hold_ms=900.000 off_lock_write_ms=0.000"
				wantHold, wantOffLock = wantOffLock, wantHold
			}
			if !strings.Contains(line, turn) || !strings.Contains(line, hold) || !strings.Contains(line, "operation="+operation) {
				t.Fatalf("slow write logged without its writer turn: %s", line)
			}
			if span.hold != wantHold || span.offLock != wantOffLock {
				t.Fatalf("request attributed SQLite write to hold=%s off-lock=%s, want %s/%s", span.hold, span.offLock, wantHold, wantOffLock)
			}
		})
	}
}
