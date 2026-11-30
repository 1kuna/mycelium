package myce

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// Synthetic old-release observations replay custody/hysteresis incidents.
const sharedWakeHighMS = 20.0
const sharedWakeLowMS = 0.0
const sharedPSIHigh = 1.0
const sharedPSILow = 0.0

func sharedRunning(t *testing.T, resumable bool) (*Queue, *fakeClock, Machine, *Job) {
	t.Helper()
	q, clock := fixture(t)
	m := sharedHostFixture(t, q)
	m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	check(t, q, m, nil)
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	s := cpuSpec(1, 1)
	s.Resumable = resumable
	s.SubmissionKey = "owner-pressure-logical-job"
	j := submit(t, q, s)
	run := check(t, q, m, nil).Job
	if run == nil || run.ID != j.ID {
		t.Fatal("missing assignment", run)
	}
	if err := q.Started(result(run, false)); err != nil {
		t.Fatal(err)
	}
	return q, clock, m, run
}

func TestSharedHostPressureYieldHysteresisAndExactRelease(t *testing.T) {
	for _, sensor := range []string{"darwin memory", "linux PSI", "owner latency"} {
		t.Run(sensor, func(t *testing.T) {
			q, clock, m, run := sharedRunning(t, true)
			recordSaveTimeForTest(t, q, run, 10)
			p := SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1}
			switch sensor {
			case "darwin memory":
				p.MemoryLevel = 2
			case "linux PSI":
				p.MemoryPSI = sharedPSIHigh
			default:
				p.WakeDelayMS = sharedWakeHighMS
			}
			m.SharedHostPressure = &p
			clock.Advance(time.Second)
			r := check(t, q, m, run)
			j := job(t, q, run.ID)
			if j.State != "stopping" || priorityStop(j) == nil || priorityStop(j).Cause != sharedHostPressureCause || attemptMove(j) != moveSharedPressure || r.Attempts[0].MoveReason != moveSharedPressure || !r.Stop || r.Kill || r.GraceSeconds != q.preemptionGrace().Seconds() {
				t.Fatalf("missing planned grace: %+v %+v", j, r)
			}
			stopAt := *j.StopAt
			// A middling sample does not clear the latch or renew stop grace.
			p.MemoryLevel = 1
			p.MemoryPSI = (sharedPSIHigh + sharedPSILow) / 2
			p.WakeDelayMS = (sharedWakeHighMS + sharedWakeLowMS) / 2
			clock.Advance(time.Second)
			check(t, q, m, run)
			if j = job(t, q, run.ID); j.StopAt == nil || !j.StopAt.Equal(stopAt) || q.s.Machines[m.ID].SharedHostYieldReason == "" {
				t.Fatal("flapped or renewed grace")
			}
			clock.Advance(q.preemptionGrace())
			r = check(t, q, m, run)
			if !r.Kill || job(t, q, run.ID).State != "stopping" || q.s.Machines[m.ID].CPUInUseCores != 1 {
				t.Fatal("elapsed grace released custody", r)
			}
			finishInterrupted(t, q, run)
			j = job(t, q, run.ID)
			if j.State != "queued" || j.InfrastructureRetries != 0 || j.Losses != 0 || j.Spec.SubmissionKey != "owner-pressure-logical-job" {
				t.Fatal("yield changed logical work/accounting", j)
			}
			if next := check(t, q, m, nil).Job; next != nil {
				t.Fatal("readmitted before recovery")
			}
			p.MemoryPSI = sharedPSILow
			p.WakeDelayMS = sharedWakeLowMS
			r = check(t, q, m, nil)
			if sensor == "owner latency" {
				// The first latency interruption now requires affirmative quiet
				// observations covering this attempt's measured interference span.
				if r.Job != nil {
					t.Fatal("latency cooldown skipped")
				}
				for i := 0; i < 16; i++ {
					clock.Advance(time.Second)
					r = check(t, q, m, nil)
					if r.Job != nil {
						break
					}
				}
			}
			if r.Job == nil || r.Job.ID != run.ID || r.Job.Attempt <= run.Attempt {
				t.Fatal("fresh recovery did not requeue same job", r)
			}
			if err := q.Complete(result(run, true)); !errors.Is(err, ErrStale) {
				t.Fatal("stale attempt accepted", err)
			}
		})
	}
}

func TestSharedHostPressureUnknownAndStale(t *testing.T) {
	q, clock, m, run := sharedRunning(t, false)
	for _, p := range []*SharedHostPressure{nil, {}, {MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, AgeSeconds: signalMaxAge.Seconds()}, {MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, MemoryPSI: -1}} {
		m.SharedHostPressure = p
		check(t, q, m, run)
		if job(t, q, run.ID).State != "running" || q.s.Machines[m.ID].SharedHostReason == "" {
			t.Fatal("unknown became pressure or admitted work")
		}
	}
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1}
	check(t, q, m, run)
	clock.Advance(signalMaxAge)
	q.mu.Lock()
	q.refreshHostMemory()
	reason := q.s.Machines[m.ID].SharedHostReason
	q.mu.Unlock()
	if reason == "" {
		t.Fatal("cached sample did not expire with injected clock")
	}
	// Queue-owned times and latches cannot be supplied by a worker.
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, ReceivedAt: clock.Now().Add(time.Hour)}
	m.SharedHostYieldReason = "forged pressure"
	check(t, q, m, run)
	if q.s.Machines[m.ID].SharedHostYieldReason != "" || !q.s.Machines[m.ID].SharedHostPressure.ReceivedAt.Equal(clock.Now()) {
		t.Fatal("trusted worker timestamp/latch")
	}
	// Stale evidence must not clear a real pressure latch.
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 4}
	check(t, q, m, run)
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, AgeSeconds: signalMaxAge.Seconds()}
	check(t, q, m, run)
	if q.s.Machines[m.ID].SharedHostYieldReason == "" {
		t.Fatal("stale recovery cleared latch")
	}
}

func TestSharedHostPressureFailureAndCancellationPrecedence(t *testing.T) {
	for _, ending := range []string{"independent failure", "cancellation", "completed before signal"} {
		t.Run(ending, func(t *testing.T) {
			q, _, m, run := sharedRunning(t, false)
			m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 2}
			r := check(t, q, m, run)
			if !r.Kill || r.GraceSeconds != 0 {
				t.Fatal("nonresumable work got checkpoint delay")
			}
			out := result(run, false)
			want := "failed"
			if ending == "cancellation" {
				if err := q.Cancel(run.ID); err != nil {
					t.Fatal(err)
				}
				out.Interrupted = true
				want = "cancelled"
			} else if ending == "completed before signal" {
				out.Success = true
				want = "succeeded"
			}
			if err := q.Complete(out); err != nil {
				t.Fatal(err)
			}
			requireState(t, q, run.ID, want)
		})
	}
}

func TestSharedHostPressurePSIParsing(t *testing.T) {
	for _, value := range []string{"", "some avg10=NaN", "some avg10=101", "full avg10=1.00"} {
		if _, err := sharedMemoryPSI([]byte(value)); err == nil {
			t.Error("unknown PSI accepted", value)
		}
	}
	if n, err := sharedMemoryPSI([]byte("some avg10=1.25 avg60=0.50 total=123\nfull avg10=0.1\n")); err != nil || n != 1.25 {
		t.Fatal(n, err)
	}
}

// Owner pressure is temporary occupancy: a pinned require_target job queues and
// waits for hysteresis instead of being refused as unqualified (#605).
func TestSharedHostPressureQueuesRequireTarget(t *testing.T) {
	q, clock := fixture(t)
	m := sharedHostFixture(t, q)
	m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	check(t, q, m, nil)
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 2}
	check(t, q, m, nil)
	s := cpuSpec(2, 2)
	s.AllowedMachines, s.RequireTarget = []string{m.ID}, true
	j := submit(t, q, s)
	if r := check(t, q, m, nil); r.Job != nil {
		t.Fatal("assigned under owner pressure", r.Job)
	}
	if got := job(t, q, j.ID); got.State != "queued" {
		t.Fatal("pressure did not leave job queued", got.State)
	}
	if reason := job(t, q, j.ID).Reason; !strings.Contains(reason, "shared host temporarily unavailable: shared host memory pressure") {
		t.Fatal("pressure wait is not visible", reason)
	}
	resolved, err := q.Resolve(ResolveRequest{Spec: s})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(resolved.Targets, func(target ResolveTarget) bool {
		return target.Machine == m.ID && target.Eligible
	}) {
		t.Fatal("pressure made resolve unqualified", resolved.Targets)
	}
	report, err := q.Portability(PortabilityRequest{Spec: &s})
	if err != nil {
		t.Fatal(err)
	}
	admissions := []string{}
	for _, target := range report.Targets {
		for _, h := range target.Hosts {
			admissions = append(admissions, h.Admission)
		}
	}
	if !slices.ContainsFunc(admissions, func(a string) bool {
		return strings.HasPrefix(a, "temporarily unavailable: shared host memory pressure")
	}) {
		t.Fatal("portability did not call pressure temporary", admissions)
	}
	var httpErr *HTTPError
	tooLarge := s
	// An impossible hard minimum stays invalid even when a first-run hint
	// can be reduced to fit the target (#2392).
	tooLarge.Needs.MinHostMemoryGB = 1000
	if _, err := q.Submit(tooLarge); !errors.As(err, &httpErr) || httpErr.Code != "no_qualified_target" {
		t.Fatal("impossible shared-host capacity accepted under pressure", err)
	}
	clock.Advance(time.Second)
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, WakeDelayMS: (sharedWakeHighMS + sharedWakeLowMS) / 2}
	if r := check(t, q, m, nil); r.Job != nil {
		t.Fatal("assigned before pressure hysteresis cleared", r.Job)
	}
	m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1}
	if r := check(t, q, m, nil); r.Job == nil || r.Job.ID != j.ID {
		t.Fatal("not assigned after pressure cleared", r.Job)
	}
}

// #684: queue contention is contact, not a failed pressure probe. Both health
// APIs must preserve the same contact evidence in their observation snapshot.
func TestSharedHostPressureSlowCheckinHealthViews(t *testing.T) {
	q, clock, m, _ := sharedRunning(t, false)
	clock.Advance(time.Second)
	settle := q.beginWorkerCheckin(m.ID, m.Session, time.Second, true)
	defer settle(false)
	clock.Advance(20 * time.Second)
	q.mu.Lock()
	q.refreshHostMemory()
	reason := q.s.Machines[m.ID].SharedHostReason
	q.mu.Unlock()
	if reason != "" {
		t.Fatalf("slow check-in expired valid pressure: %s", reason)
	}
	assertSharedPressureHealth(t, q, m.ID, "healthy")
	// The same pending request must not hide missing evidence indefinitely.
	clock.Advance(legacyPressureDeliveryAllowance)
	q.mu.Lock()
	reason = q.sharedPressureReason(q.s.Machines[m.ID])
	q.mu.Unlock()
	if reason == "" {
		t.Fatal("abandoned check-in renewed pressure indefinitely")
	}
	assertSharedPressureHealth(t, q, m.ID, "unhealthy")
}

func assertSharedPressureHealth(t *testing.T, q *Queue, host, want string) {
	t.Helper()
	direct, err := q.HostMaintenanceStatus(host)
	if err != nil {
		t.Fatal(err)
	}
	fleet, err := q.statusSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	if direct.State != want || direct.Healthy != (want == "healthy") || fleet.HostStates[host] != want {
		t.Fatalf("health disagreement: host=%s healthy=%t fleet=%s want=%s", direct.State, direct.Healthy, fleet.HostStates[host], want)
	}
}

func TestSharedHostPressureUsesLearnedCheckinCadence(t *testing.T) {
	q, clock := fixture(t)
	m := sharedHostFixture(t, q)
	m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
	for range 8 {
		clock.Advance(4 * time.Second)
		check(t, q, m, nil)
	}
	if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
		t.Fatal(err)
	}
	m.SharedHostPressure = &SharedHostPressure{
		MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, AgeSeconds: 1, CadenceSeconds: 600,
		Probe: &ProbeObservation{PeriodSeconds: 1, CostSeconds: .1, ValidSeconds: 3},
	}
	check(t, q, m, nil)
	if cadence := q.s.Machines[m.ID].SharedHostPressure.CadenceSeconds; cadence != 8 {
		t.Fatalf("pressure cadence = %g s, want the queue's learned 8 s allowance", cadence)
	}
	clock.Advance(4 * time.Second)
	assertSharedPressureHealth(t, q, m.ID, "healthy")
	queued := submit(t, q, cpuSpec(1, 1))

	// The sample was fresh when it arrived. A queue wait makes it two
	// seconds older than probe validity, within the learned arrival window.
	delayed := m
	delayed.HostHealth = &HostHealth{
		Probe:   &ProbeObservation{PeriodSeconds: 1, CostSeconds: .1, ValidSeconds: 8},
		History: []HostHealthSample{{At: clock.Now()}},
	}
	type outcome struct {
		reply Reply
		err   error
	}
	done := make(chan outcome, 1)
	func() {
		q.mu.Lock()
		defer q.mu.Unlock()
		go func() {
			reply, err := q.Checkin(Checkin{Machine: delayed, period: time.Second})
			done <- outcome{reply, err}
		}()
		await(t, func() bool {
			q.contactMu.Lock()
			defer q.contactMu.Unlock()
			return len(q.healthPreparing[m.ID]) > 0
		})
		clock.Advance(4 * time.Second)
	}()
	got := <-done
	if got.err != nil || got.reply.Job == nil || got.reply.Job.ID != queued.ID {
		t.Fatalf("delivery within learned cadence failed to admit work: %+v, %v", got.reply, got.err)
	}
	assertSharedPressureHealth(t, q, m.ID, "healthy")
	if err := q.Started(result(got.reply.Job, false)); err != nil {
		t.Fatal(err)
	}
	if err := q.Complete(result(got.reply.Job, true)); err != nil {
		t.Fatal(err)
	}

	// A stopped sensor cannot borrow delivery slack for a sample that was
	// already stale when sent, even while check-ins keep arriving.
	m.SharedHostPressure.AgeSeconds = m.SharedHostPressure.Probe.ValidSeconds
	next := submit(t, q, cpuSpec(1, 1))
	if reply := check(t, q, m, nil); reply.Job != nil {
		t.Fatal("stale sensor admitted work", reply.Job)
	}
	requireState(t, q, next.ID, "queued")
	assertSharedPressureHealth(t, q, m.ID, "unhealthy")
}

// #684 live storm: a fresh measured observation expired between check-ins
// whenever the next report reached the queue later than its frozen validity,
// because validity predicts the worker's next send, not that report's
// delivery. Every queue transaction then raised a host alert that the next
// check-in cleared. Reported samples, missing samples and a silent worker
// must still alert and withhold new work.
func TestSharedHostPressureNextReportDeliveryDoesNotAlert(t *testing.T) {
	q, clock, m, run := sharedRunning(t, false)
	other := machine("other", "fake")
	check(t, q, other, nil)
	// Three completed check-ins of this session each took one second from
	// arrival to completion: a delivery prediction of about 2.1 s.
	for range 3 {
		settle := q.beginWorkerCheckin(m.ID, m.Session, time.Second, true)
		clock.Advance(time.Second)
		settle(true)
		check(t, q, m, run)
	}
	probe := &ProbeObservation{PeriodSeconds: 1, CostSeconds: .01, ValidSeconds: 6.5}
	report := func(age float64) {
		m.SharedHostPressure = &SharedHostPressure{MemoryKnown: true, WakeKnown: true, MemoryLevel: 1, AgeSeconds: age, Probe: probe}
		check(t, q, m, run)
	}
	withheld := func() bool {
		q.mu.Lock()
		defer q.mu.Unlock()
		return q.sharedPressureReason(q.s.Machines[m.ID]) != ""
	}
	report(1.5)
	before := firings(q, "host_unhealthy_or_stale")
	// Live shape: a 1.5 s old sample, then a 6 s gap until the next report.
	// Another worker's check-in evaluates health inside that gap.
	clock.Advance(5500 * time.Millisecond)
	check(t, q, other, nil)
	if got := firings(q, "host_unhealthy_or_stale"); got != before {
		t.Fatalf("pending next report raised %d host alerts", got-before)
	}
	if withheld() {
		t.Fatal("pending next report withheld new work as unknown pressure")
	}
	assertSharedPressureHealth(t, q, m.ID, "healthy")
	clock.Advance(500 * time.Millisecond)
	report(.5)

	// A silent worker's pressure expires once the next report is overdue.
	clock.Advance(6500*time.Millisecond + 2200*time.Millisecond)
	check(t, q, other, nil)
	if !withheld() || firings(q, "host_unhealthy_or_stale") != before {
		t.Fatal("overdue pressure report did not withhold at once, or alerted before its evidence window")
	}
	clock.Advance(hostDegradedSustain(q.s.Machines[m.ID]))
	check(t, q, other, nil)
	if !withheld() || firings(q, "host_unhealthy_or_stale") != before+1 {
		t.Fatal("overdue pressure report did not alert and withhold")
	}
	assertSharedPressureHealth(t, q, m.ID, "unhealthy")
	report(.5)
	assertSharedPressureHealth(t, q, m.ID, "healthy")

	// A stopped sensor fails at the report whose sample reached validity, and
	// a failed probe sends none; both withhold immediately and alert once the
	// fault outlasts the host's evidence window.
	for i, age := range []float64{6.5, -1} {
		fault := func() {
			if age < 0 {
				m.SharedHostPressure = nil
				check(t, q, m, run)
			} else {
				report(age)
			}
		}
		fault()
		if !withheld() || firings(q, "host_unhealthy_or_stale") != before+1+i {
			t.Fatalf("pressure fault %d did not withhold at once, or alerted early", i)
		}
		clock.Advance(hostDegradedSustain(q.s.Machines[m.ID]))
		fault()
		if !withheld() || firings(q, "host_unhealthy_or_stale") != before+2+i {
			t.Fatalf("pressure fault %d did not alert and withhold", i)
		}
		assertSharedPressureHealth(t, q, m.ID, "unhealthy")
		report(.5)
	}
}
