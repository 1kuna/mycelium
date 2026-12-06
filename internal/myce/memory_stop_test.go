package myce

import (
	"testing"
	"time"
)

func TestXPUForecastRequiresMeasuredOverage(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		estimate, used, free, growth float64
		floor, prior                 float64
		ram, cold                    bool
		adjacentWorker               bool
		want                         string
	}{
		{name: "cold card charge", estimate: minimumHostMemoryGB, used: 13, free: 19, growth: 2, cold: true},
		{name: "adjacent worker reports cold charge", estimate: minimumHostMemoryGB, used: 13, free: 19, growth: 2, cold: true, adjacentWorker: true},
		{name: "cold card with declared floor", estimate: minimumHostMemoryGB, used: 13, free: 7, growth: 2, cold: true, floor: 19},
		{name: "cold card with retained peak", estimate: minimumHostMemoryGB, used: 13, free: 4, growth: 2, cold: true, prior: 19},
		{name: "within card expectation", estimate: 25, used: 9, free: 7, growth: 2},
		{name: "card overage inside reserve", estimate: 10, used: 13, free: 7, growth: 2},
		{name: "card overage beyond reserve", estimate: 10, used: 18, free: 7, growth: 2, want: "attempt_forecast"},
		{name: "card already below reserve", estimate: 25, used: 9, free: -1, want: "below_reserve"},
		{name: "cold RAM and unrelated owner growth", estimate: minimumHostMemoryGB, used: 13, free: 39, ram: true},
		{name: "RAM within expectation and unrelated owner growth", estimate: 27, used: 13, free: 37, ram: true},
		{name: "RAM over expectation and unrelated owner growth", estimate: 5, used: 13, free: 37, ram: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := sharedDiscreteMachine("xpu")
			m.Devices[0].TotalMemoryGB, m.Devices[0].BudgetGB, m.Devices[0].FreeMemoryGB = 32, 32, 32
			s := sharedSpec("experiment", 1)
			s.Needs.Platform = Platform{Required: []string{"xpu"}}
			queued := submit(t, q, s)
			j := r5Start(t, q, machineCheck(t, q, m), queued.ID)
			evidence := memoryEstimateEvidence{Level: "exact", Runs: 1}
			if tc.cold {
				evidence = memoryEstimateEvidence{Level: "unknown"}
			}
			j.Memory = &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: tc.estimate},
				Card: &memoryPoolEstimate{Learned: true, ChargeGB: tc.estimate, TypicalGB: tc.estimate,
					PriorPeakGB: tc.prior, Evidence: evidence}}
			j.Spec.Needs.MinDeviceMemoryGB = tc.floor

			const keep = 6
			var shadow workerMemoryShadow
			w := Worker{Machine: m, Clock: clock, Interval: time.Second}
			m.Devices[0].ReserveMemoryGB = keep
			m.Devices[0].rawFreeGB = shadowGB(tc.free + keep)
			reading := shadowMemoryReading{At: clock.Now(), GB: tc.used, PeakGB: tc.used, Rate: tc.growth}
			observation := AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true,
				memoryShadow: &shadowAttemptReading{Card: reading}}
			pool := shadow.sample(w, &m, 32, []Job{*j}, []AttemptReport{observation}, clock.Now()).Pools[1]
			if tc.adjacentWorker {
				pool.Attempts[0].ExpectedGB = minimumHostMemoryGB
			}
			if tc.ram {
				pool = MemoryShadowPool{Name: "ram", CapacityGB: 96, KeepGB: keep, FreeGB: shadowGB(tc.free),
					OwnersGB: 10, Attempts: []MemoryShadowAttempt{{ID: j.ID, Attempt: j.Attempt,
						ExpectedGB: tc.estimate, FootprintGB: shadowGB(tc.used), HighWaterGB: tc.used}}}
				pool.sum()
			}
			prior := pool
			prior.OwnersGB = 1
			pool.forecast(&prior, 1, 11, true)
			clock.Advance(time.Second)
			m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{pool}, ReactionSeconds: 11, stopForecast: true}
			reply, err := q.Checkin(Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
				Attempts: []AttemptReport{observation}})
			if err != nil {
				t.Fatal(err)
			}
			got := job(t, q, j.ID)
			if tc.want == "" {
				if got.State != "running" {
					t.Fatalf("forecast stopped a running attempt: %s, expectation %g GiB", got.Reason, pool.Attempts[0].ExpectedGB)
				}
			} else {
				stop := priorityStop(got)
				if got.State != "stopping" || stop == nil || stop.DevicePool == nil || stop.DevicePool.Trigger != tc.want ||
					got.Reason != memoryPressureCause || attemptMove(got) != movePoolPressure || len(q.s.Preemptions) != 0 {
					t.Fatalf("expected %s memory stop, got %s %s, stop=%+v, preemptions=%+v",
						tc.want, got.State, got.Reason, stop, q.s.Preemptions)
				}
				if len(reply.Attempts) != 1 || !reply.Attempts[0].Stop || reply.Attempts[0].MoveReason != movePoolPressure {
					t.Fatalf("expected memory stop directive, got %+v", reply.Attempts)
				}
				// Replay a retained stopping row with the historical generic label.
				if err := q.update(func() error {
					q.touchJob(j.ID).Reason = priorityPreemptionCause
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				detail, _, _, err := q.jobSnapshotReceipt(j.ID)
				if err != nil {
					t.Fatal(err)
				}
				compact, err := q.statusSnapshotOptions(&statusOptions{jobs: "active"})
				if err != nil {
					t.Fatal(err)
				}
				if detail.Reason != memoryPressureCause || len(compact.Jobs) != 1 || compact.Jobs[0].Reason != memoryPressureCause {
					t.Fatalf("expected memory pressure in detail and compact status: detail=%q, compact=%+v", detail.Reason, compact.Jobs)
				}
			}
			if tc.cold && !tc.adjacentWorker && pool.Attempts[0].ExpectedGB != max(tc.floor, tc.prior) {
				t.Fatalf("cold card expectation = %g GiB, want %g", pool.Attempts[0].ExpectedGB, max(tc.floor, tc.prior))
			}
		})
	}
}

func TestUnifiedCUDAForecastSeparatesUnpairedOwnerGrowth(t *testing.T) {
	for _, tc := range []struct {
		name                         string
		free, forecast, ownersGrowth float64
		want                         string
	}{
		{name: "unattributed host drop", free: 92, forecast: -79, ownersGrowth: 171},
		{name: "measured attempt growth", free: 6, forecast: -8, ownersGrowth: 1, want: "attempt_forecast"},
		{name: "already below reserve", free: -1, forecast: -172, ownersGrowth: 171, want: "below_reserve"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := unifiedCUDAAdmissionMachine()
			s := spec("experiment")
			s.Needs.Platform = Platform{Required: []string{"cuda"}}
			queued := submit(t, q, s)
			j := r5Start(t, q, machineCheck(t, q, m), queued.ID)
			observation := AttemptReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Started: true}
			clock.Advance(time.Second)
			pool := MemoryShadowPool{Name: "ram", CapacityGB: 116, KeepGB: 5, FreeGB: &tc.free, ForecastFreeGB: &tc.forecast,
				OwnersGB: 24, OwnersForecastGB: 24 + tc.ownersGrowth,
				Attempts: []MemoryShadowAttempt{{ID: j.ID, Attempt: j.Attempt, ExpectedGB: 21, FootprintGB: shadowGB(0.5), HighWaterGB: 0.5}}}
			if tc.name == "measured attempt growth" {
				pool.Attempts[0].FootprintGB, pool.Attempts[0].HighWaterGB = shadowGB(22), 22
				pool.Attempts[0].Growth = 13.0 / 11
			}
			m.MemoryShadow = &MemoryShadowReport{Pools: []MemoryShadowPool{pool}, ReactionSeconds: 11, stopForecast: true}
			if _, err := q.Checkin(Checkin{Machine: m, period: time.Second, AttemptProtocol: keyedAttemptProtocol,
				Attempts: []AttemptReport{observation}}); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, j.ID)
			stop := priorityStop(got)
			if tc.want == "" {
				if got.State != "running" || stop != nil {
					t.Fatalf("unpaired host drop stopped the attempt: %+v", stop)
				}
			} else if stop == nil || stop.MemoryPool == nil || stop.MemoryPool.Trigger != tc.want || stop.MemorySample.OwnersPeakGB != pool.OwnersGB {
				t.Fatalf("expected %s with only observed owner memory, got %+v", tc.want, stop)
			}
		})
	}
}
