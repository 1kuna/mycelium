package myce

import (
	"errors"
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
			if r.Job != nil {
				t.Fatal("fresh probe bypassed the timer")
			}
			advanceHostCooldown(t, q, clock, run.ID, &m)
			r = check(t, q, m, nil)
			if r.Job == nil || r.Job.ID != run.ID || r.Job.Attempt <= run.Attempt {
				t.Fatal("fresh recovery did not requeue same job", r)
			}
			if err := q.Complete(result(run, true)); !errors.Is(err, ErrStale) {
				t.Fatal("stale attempt accepted", err)
			}
		})
	}
}
