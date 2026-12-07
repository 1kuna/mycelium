package myce

import (
	"errors"
	"testing"
	"time"
)

const sharedWakeHighMS = 20.0
const sharedWakeLowMS = 0.0
const sharedPSIHigh = 1.0
const sharedPSILow = 0.0

func TestSharedHostPressureYieldHysteresisAndExactRelease(t *testing.T) {
	for _, sensor := range []string{"darwin memory", "linux PSI", "owner latency", "owner latency before baseline"} {
		t.Run(sensor, func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedHostFixture(t, q)
			m.SharedHost = &SharedHostProfile{InteractiveReserveGB: 4}
			cores := 1
			beforeBaseline := sensor == "owner latency before baseline"
			ownerLatency := sensor == "owner latency" || beforeBaseline
			if ownerLatency {
				cores = 4
				m.CPUBudgetCores = cores
				m.CapabilityProfile.OS = "darwin"
				if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "budget", CPUBudgetCores: &cores}); err != nil {
					t.Fatal(err)
				}
			}
			p := *m.SharedHostPressure
			if beforeBaseline {
				m.SharedHostPressure = nil
			}
			check(t, q, m, nil)
			if _, err := q.ChangeHostMaintenance(m.ID, HostMaintenanceRequest{Action: "resume"}); err != nil {
				t.Fatal(err)
			}
			if sensor == "owner latency" {
				// Replay the learned 00:35:41 band and later clear 00:37:48 sample from #2786.
				q.s.Machines[m.ID].SharedHostPressure.Learning.Wake = probeEstimate{Mean: 0.082199, Deviation: 0.009827}
				p.WakeDelayMS = 0.176465
				clock.Advance(time.Second)
			}
			m.SharedHostPressure = &p
			s := cpuSpec(cores, 1)
			s.Resumable, s.SubmissionKey = true, "owner-pressure-logical-job"
			submitted := submit(t, q, s)
			if beforeBaseline {
				for _, reading := range []struct {
					wakeMS float64
					reason string
				}{{20, sharedOwnerLatencyReason}, {10, sharedOwnerLatencyReason}, {5, ""}} {
					clock.Advance(time.Second)
					p.WakeDelayMS = reading.wakeMS
					offer := check(t, q, m, nil).Job
					reason := q.s.Machines[m.ID].SharedHostYieldReason
					if reason != reading.reason || (offer != nil) != (reading.reason == "") || offer != nil && offer.ID != submitted.ID {
						t.Fatalf("at %.0f ms: reason=%q offered=%t", reading.wakeMS, reason, offer != nil)
					}
				}
				return
			}
			run := check(t, q, m, nil).Job
			if run == nil || run.ID != submitted.ID {
				t.Fatalf("missing %d-core assignment at %.6f ms wake lateness", cores, p.WakeDelayMS)
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			recordSaveTimeForTest(t, q, run, 10)
			switch sensor {
			case "darwin memory":
				p.MemoryLevel = 2
			case "linux PSI":
				p.MemoryPSI = sharedPSIHigh
			default:
				p.WakeDelayMS = sharedWakeHighMS
			}
			clock.Advance(time.Second)
			r := check(t, q, m, run)
			j := job(t, q, run.ID)
			if ownerLatency && q.s.Machines[m.ID].SharedHostYieldReason != sharedOwnerLatencyReason {
				t.Fatal("wake spike did not yield for owner latency")
			}
			if j.State != "stopping" || priorityStop(j) == nil || priorityStop(j).Cause != sharedHostPressureCause || attemptMove(j) != moveSharedPressure || r.Attempts[0].MoveReason != moveSharedPressure || !r.Stop || r.Kill || r.GraceSeconds != q.preemptionGrace().Seconds() {
				t.Fatalf("missing planned grace: %+v %+v", j, r)
			}
			stopAt := *j.StopAt
			// A middling sample does not clear the latch or renew stop grace.
			p.MemoryLevel = 1
			if !ownerLatency {
				p.MemoryPSI = (sharedPSIHigh + sharedPSILow) / 2
			}
			p.WakeDelayMS = (sharedWakeHighMS + sharedWakeLowMS) / 2
			clock.Advance(time.Second)
			check(t, q, m, run)
			if j = job(t, q, run.ID); j.StopAt == nil || !j.StopAt.Equal(stopAt) || q.s.Machines[m.ID].SharedHostYieldReason == "" {
				t.Fatal("flapped or renewed grace")
			}
			clock.Advance(q.preemptionGrace())
			r = check(t, q, m, run)
			if !r.Kill || job(t, q, run.ID).State != "stopping" || q.s.Machines[m.ID].CPUInUseCores != cores {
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
			if ownerLatency {
				if len(j.HostAvoidance) != 0 {
					t.Fatal("owner latency created a job cooldown", j.HostAvoidance)
				}
				// A queued job brought forward from the affected release still has its old cooldown.
				testJob(q, run.ID).HostAvoidance = map[string][]HostAvoidance{hostID(&m): {{
					Cause: sharedOwnerLatencyReason, Until: clock.Now().Add(48 * time.Hour), Repeated: true,
				}}}
				p.WakeDelayMS = 0.176465
				clock.Advance(time.Second)
			} else {
				if r = check(t, q, m, nil); r.Job != nil {
					t.Fatal("fresh probe bypassed the timer")
				}
				advanceHostCooldown(t, q, clock, run.ID, &m)
			}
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
