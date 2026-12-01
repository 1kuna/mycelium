package myce

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestAttemptStallLearnedDurationAndProgress(t *testing.T) {
	for _, channel := range []string{"quiet", "cpu", "io", "work_dir", "application", "logs"} {
		t.Run(channel, func(t *testing.T) {
			q, clock, m, spec := observationFixture(t)
			// Finish the faster sample last so a last-duration-only bound
			// would flag the quiet fixture before the observed slow run.
			for _, d := range []time.Duration{60 * time.Second, 30 * time.Second} {
				j := startObservation(t, q, m, spec)
				clock.Advance(d)
				finish(t, q, &j, true)
			}
			j := startObservation(t, q, m, spec)
			wait := q.waitIndex()
			readWait := func() WaitState {
				t.Helper()
				r, err := wait.waitFor(context.Background(), WaitRequest{IDs: []string{j.ID}}, 0)
				if err != nil || len(r.Jobs) != 1 {
					t.Fatalf("wait: %+v, %v", r, err)
				}
				return r.Jobs[0]
			}
			before := readWait()
			r := AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true}
			var cpu, dir livenessCounter
			var signals LivenessReport
			for i := 0; i <= 24; i++ {
				if i > 0 {
					clock.Advance(5 * time.Second)
				}
				value := func(name string) float64 {
					if channel == name {
						return float64(i/3 + 1)
					}
					return 1
				}
				signals.CPU = cpu.observe(value("cpu"), nil, clock.Now(), signals.CPU)
				signals.WorkDir = dir.observe(value("work_dir"), nil, clock.Now(), signals.WorkDir)
				r.Liveness = signals.aged(clock.Now())
				readBytes := uint64(value("io"))
				r.Resources = &AttemptResources{SampledAt: clock.Now(), IO: AttemptIO{ReadBytes: &readBytes}}
				r.ApplicationProgress = progressReport(value("application"), 100, "records")
				r.ApplicationProgress.UpdatedAt = clock.Now() // Rewrites alone cannot advance.
				if channel == "logs" && i%3 == 0 {
					if err := q.AppendLog(LogChunk{Result: Result{Execution: r.Execution, Machine: m.ID, Session: j.Session}, Offset: int64(i + 1), Text: "output"}); err != nil {
						t.Fatal(err)
					}
				}
				reply, err := q.Checkin(Checkin{Machine: m, period: 5 * time.Second, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{r}})
				if err != nil || len(reply.Attempts) != 1 || reply.Attempts[0].Stop || reply.Attempts[0].Kill {
					t.Fatalf("attempt interrupted: %+v, %v", reply.Attempts, err)
				}
				got := readWait()
				wantStall := channel == "quiet" && i >= 18
				if got.State != "running" || (got.Stall != nil) != wantStall {
					t.Fatalf("observation %d: %+v", i, got)
				}
			}
			if err := q.Tick(); err != nil {
				t.Fatal(err)
			}
			alerts := alertsOf(q, "stalled")
			if channel != "quiet" {
				if len(alerts) != 0 {
					t.Fatal(alerts)
				}
				return
			}
			got := readWait()
			stall := got.Stall
			if got.Revision <= before.Revision || stall.Basis != "learned_duration" || stall.BoundSeconds != 90 || stall.DurationSamples != 2 || stall.CPU != "unchanged" || stall.IO != "unchanged" || stall.WorkDir != "unchanged" || stall.ApplicationProgress != "no advance observed" {
				t.Fatalf("learned verdict: %+v", stall)
			}
			status, err := q.cachedCompactStatusJSON()
			if err != nil {
				t.Fatal(err)
			}
			var compact CompactStatus
			if err := json.Unmarshal([]byte(status), &compact); err != nil {
				t.Fatal(err)
			}
			if len(compact.Jobs) != 1 || !reflect.DeepEqual(compact.Jobs[0].Stall, stall) ||
				!slices.ContainsFunc(compact.Alerts, func(g StatusAlertGroup) bool { return g.Kind == "stalled" && g.Count == 1 }) ||
				!reflect.DeepEqual(runtimeJob(t, q, j.ID).Stall, stall) ||
				len(alerts) != 1 || alerts[0].State != "open" || !reflect.DeepEqual(alerts[0].Stall, stall) {
				t.Fatalf("status and health disagree with wait: %+v, %+v", compact.Jobs, alerts)
			}
			if receipt, err := q.jobSnapshot(j.ID); err != nil || !reflect.DeepEqual(receipt.Stall, stall) {
				t.Fatalf("job status: %+v, %v", receipt, err)
			}
			clock.Advance(5 * time.Second)
			r.ApplicationProgress = progressReport(2, 100, "records")
			r.ApplicationProgress.UpdatedAt = clock.Now()
			if _, err := q.Checkin(Checkin{Machine: m, period: 5 * time.Second, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{r}}); err != nil {
				t.Fatal(err)
			}
			if err := q.Tick(); err != nil {
				t.Fatal(err)
			}
			if recovered := readWait(); recovered.Stall != nil || recovered.Revision <= got.Revision || alertsOf(q, "stalled")[0].State != "closed" {
				t.Fatalf("progress did not close stall: %+v", recovered)
			}
		})
	}
}

func TestAttemptStallFallbackUsesCheckinCadence(t *testing.T) {
	for _, cadence := range []time.Duration{5 * time.Second, 15 * time.Second} {
		t.Run(cadence.String(), func(t *testing.T) {
			q, clock, m, spec := observationFixture(t)
			j := startObservation(t, q, m, spec)
			r := AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true}
			send := func() *AttemptStall {
				t.Helper()
				if _, err := q.Checkin(Checkin{Machine: m, period: cadence, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{r}}); err != nil {
					t.Fatal(err)
				}
				return runtimeJob(t, q, j.ID).Stall
			}
			if stall := send(); stall != nil {
				t.Fatal(stall)
			}
			clock.Advance(attemptLivenessMaxAge)
			if stall := runtimeJob(t, q, j.ID).Stall; stall != nil {
				t.Fatal("missing check-ins counted as quiet reports", stall)
			}
			// Return with a gap beyond the established arrival window. The
			// fallback starts a new window without spending the silent time.
			clock.Advance(cadence)
			if stall := send(); stall != nil {
				t.Fatal(stall)
			}
			n := int(attemptLivenessMaxAge / cadence)
			for i := 1; i <= n; i++ {
				clock.Advance(cadence)
				stall := send()
				if i < n && stall != nil || i == n && (stall == nil || stall.Kind != "stalled" || stall.Basis != "checkin_cadence" || stall.DurationSamples != 0 || stall.CPU != "unavailable") {
					t.Fatalf("check-in %d of %d: %+v", i, n, stall)
				}
			}
		})
	}
}

func TestAttemptLivenessAdvancingIdleUnknownAndFencing(t *testing.T) {
	q, clock, m, spec := observationFixture(t)
	j := startObservation(t, q, m, spec)
	report := AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true}
	send := func() {
		t.Helper()
		if _, err := q.Checkin(Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{report}}); err != nil {
			t.Fatal(err)
		}
	}
	read := func(state string) *Job {
		t.Helper()
		got := runtimeJob(t, q, j.ID)
		if got.Liveness == nil || got.Liveness.State != state {
			t.Fatalf("want %s: %+v", state, got.Liveness)
		}
		receipt, err := q.jobSnapshot(j.ID)
		if err != nil || receipt.Liveness == nil || receipt.Liveness.State != state {
			t.Fatalf("receipt: %v %+v", err, receipt)
		}
		if len(got.Copies) == 0 || got.Copies[len(got.Copies)-1].Liveness.State != state {
			t.Fatalf("copy: %+v", got.Copies)
		}
		return got
	}
	// Legacy workers supply no liveness. No application progress/log/checkpoint is needed.
	send()
	read("unknown")
	var cpu, dir livenessCounter
	var r LivenessReport
	sample := func(c, d float64, cpuErr, dirErr error) {
		r.CPU = cpu.observe(c, cpuErr, clock.Now(), r.CPU)
		r.WorkDir = dir.observe(d, dirErr, clock.Now(), r.WorkDir)
		report.Liveness = r.aged(clock.Now())
		send()
	}
	sample(1, 100, nil, nil)
	read("unknown") // A baseline is not idle.
	clock.Advance(5 * time.Second)
	sample(2, 100, nil, nil)
	got := read("advancing")
	if !strings.Contains(JobTiming(got), "alive and advancing") || got.Progress != 0 || got.ApplicationProgress != nil {
		t.Fatal("not independent/advisory", got)
	}
	clock.Advance(5 * time.Second)
	sample(2, 200, nil, nil)
	read("advancing") // Disk-only advance with a live process tree.
	for i := 0; i < 24; i++ {
		clock.Advance(5 * time.Second)
		sample(2, 200, nil, nil)
	}
	got = read("idle")
	if got.Liveness.IdleSeconds == nil || *got.Liveness.IdleSeconds != 120 || !strings.Contains(JobTiming(got), "idle for 2.0 min") {
		t.Fatal("idle duration", got.Liveness)
	}
	clock.Advance(31 * time.Second)
	got = read("unknown")
	if got.Liveness.CPU.AgeSeconds != 31 || got.Liveness.WorkDir.AgeSeconds != 31 {
		t.Fatal("ages", got.Liveness)
	}
	// A repeated cached worker snapshot is aged before sending, never refreshed.
	report.Liveness = r.aged(clock.Now())
	send()
	read("unknown")
	sample(2, 200, nil, nil)
	read("unknown") // Observation gap breaks idle continuity.
	clock.Advance(5 * time.Second)
	sample(2, 200, nil, errors.New("scan incomplete"))
	read("unknown")
	clock.Advance(5 * time.Second)
	sample(3, 200, nil, errors.New("scan incomplete"))
	read("advancing")
	// Missing CPU cannot establish that the payload is alive, even if files grow.
	clock.Advance(5 * time.Second)
	sample(3, 300, errors.New("process unavailable"), nil)
	read("unknown")
	clock.Advance(5 * time.Second)
	sample(3, 300, nil, nil)
	read("unknown")
	clock.Advance(5 * time.Second)
	sample(3, 300, nil, nil)
	read("idle")
	// New execution resets evidence; the old heartbeat and result cannot change it.
	if err := q.Complete(Result{Execution: report.Execution, Machine: m.ID, Session: j.Session, Interrupted: true}); err != nil {
		t.Fatal(err)
	}
	next := check(t, q, m, nil).Job
	if next == nil || next.Attempt == j.Attempt {
		t.Fatal("not retried", next)
	}
	send()
	if err := q.Complete(Result{Execution: report.Execution, Machine: m.ID, Session: j.Session, Success: true}); err == nil {
		t.Fatal("stale result accepted")
	}
	got = runtimeJob(t, q, j.ID)
	if got.Attempt != next.Attempt || got.Liveness != nil {
		t.Fatal("stale evidence survived", got.Liveness)
	}
}
