package scenario

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"
)

// unifiedCUDA is a unified-memory CUDA host: 119 GiB of RAM shared with its
// GPU, a 4 GiB owner reserve and 19 GiB in use by its owner.
const unifiedCUDA fleetRole = "unified-cuda"

const (
	unifiedTotalGB   = 119
	unifiedBudgetGB  = 115
	unifiedReserveGB = 4
	unifiedIdleFree  = 96
)

func (f *scenarioFleet) joinUnifiedCUDA() { f.joinUnifiedCUDAAs(unifiedCUDA) }

// joinUnifiedCUDAAs joins another host of the same kind under role.
func (f *scenarioFleet) joinUnifiedCUDAAs(role fleetRole) {
	f.t.Helper()
	id := string(role)
	m := Machine{
		ID: id, HostID: id, Session: "session-" + id, GPU: "cuda", CPUIsolation: "select-none",
		Capabilities: []string{"native_isolation_landlock", localFilesProtocol, saveAndExitCapability,
			"pooled_memory_v1", "sampled_memory_pool_v1"},
		FreeMemoryGB: 8, HostMemoryMeasured: true, HostAvailableMemoryGB: unifiedIdleFree, FreeHostMemoryGB: 64,
		HostMemoryBudgetGB: unifiedBudgetGB,
		CapabilityProfile: &CapabilityProfile{OS: "linux", Arch: "arm64", MemoryLayout: "unified", LogicalCPUs: 16,
			SystemMemoryBytes: unifiedTotalGB << 30, Accelerators: []AcceleratorProfile{{Type: "cuda", MemoryBytes: 64 << 30}}},
		Devices: []Device{{ID: "0", Platform: "cuda", Identity: "synthetic-unified", Selector: "0", MemoryMode: "unified",
			ReserveGB: unifiedReserveGB, TotalMemoryGB: 56, BudgetGB: 40, FreeMemoryGB: 40, Unified: true, Measured: true}},
	}
	f.workers[role] = m
	f.memory(role, unifiedIdleFree, 0)
}

func gib(v float64) *float64 { return &v }

// running is an attempt the worker reports, with its sampled footprint.
// A nil footprint is an attempt that has started but not yet been sampled.
type running struct {
	job       *Job
	footprint *float64
	expected  float64
	device    float64 // The CUDA part of a split cgroup and device reading.
}

func run(j *Job, footprint float64) running { return running{job: j, footprint: &footprint} }
func unsampled(j *Job) running              { return running{job: j} }

// memory reports the unified host with free RAM above its reserve, a
// forecast (0 for none) and each running attempt's footprint.
func (f *scenarioFleet) memory(role fleetRole, free, forecast float64, attempts ...running) Reply {
	return f.memoryAged(role, free, forecast, 0, attempts...)
}

func (f *scenarioFleet) memoryAged(role fleetRole, free, forecast float64, age time.Duration, attempts ...running) Reply {
	f.t.Helper()
	return f.memoryReport(role, hostReport{free: free, forecast: forecast, age: age}, attempts...)
}

// hostReport is one unified-host check-in: the scalar free reading, and the
// sampled pool, which a worker may send late or from an older sample.
type hostReport struct {
	free, forecast float64
	poolFree       *float64 // The pool's own free reading when it disagrees.
	age            time.Duration
}

func (f *scenarioFleet) memoryReport(role fleetRole, r hostReport, attempts ...running) Reply {
	f.t.Helper()
	free := r.free
	m := f.workers[role]
	m.HostAvailableMemoryGB = free
	m.MemoryObservation = &MemoryObservation{TotalGB: unifiedTotalGB, UsedGB: unifiedTotalGB - free - unifiedReserveGB, ReserveGB: unifiedReserveGB}
	pool := MemoryPool{Name: "ram", CapacityGB: unifiedBudgetGB, FreeGB: gib(free - unifiedReserveGB), KeepGB: unifiedReserveGB}
	if free == unifiedIdleFree && len(attempts) == 0 {
		// The idle fixture reports the whole free reading, as a worker does
		// before it has sampled its reserve.
		pool.FreeGB, pool.KeepGB = gib(free), 0
	}
	if r.poolFree != nil {
		pool.FreeGB = gib(*r.poolFree - unifiedReserveGB)
	}
	if r.forecast != 0 {
		pool.ForecastFreeGB = gib(r.forecast)
	}
	age := r.age
	c := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
	complete := true
	for i, a := range attempts {
		pool.Attempts = append(pool.Attempts, MemoryAttempt{ID: a.job.ID, Attempt: a.job.Attempt, ExpectedGB: a.expected})
		report := AttemptReport{Execution: Execution{ID: a.job.ID, Attempt: a.job.Attempt}, Session: a.job.Session, Started: true}
		if a.footprint == nil {
			complete = false
		} else {
			fp := *a.footprint
			commitment := max(a.expected, fp)
			hold := commitment - fp
			pa := &pool.Attempts[i]
			pa.FootprintGB, pa.HighWaterGB, pa.HoldGB, pa.CommitmentGB = gib(fp), fp, &hold, &commitment
			pool.FootprintGB += fp
			pool.HeldGB += hold
			pool.CommitmentGB += commitment
			report.Memory = &CurrentHostMemory{SampleID: f.now().UnixNano(), NonreclaimableGB: fp, FootprintGB: gib(fp)}
			if a.device > 0 {
				report.Memory.NonreclaimableGB, report.Memory.DeviceGB = fp-a.device, gib(a.device)
			}
		}
		c.Attempts = append(c.Attempts, report)
	}
	if complete && pool.FreeGB != nil {
		pool.SlackGB = gib(*pool.FreeGB - pool.HeldGB)
	}
	c.Machine.MemoryShadow = &MemorySample{Pools: []MemoryPool{pool}, ReactionSeconds: 11, Age: age}
	var reply Reply
	f.call("/api/workers/checkin", c, &reply)
	return reply
}

// offered returns the new assignments in a reply.
func offered(reply Reply) []*Job {
	var jobs []*Job
	for _, d := range reply.Attempts {
		if d.Job != nil {
			jobs = append(jobs, d.Job)
		}
	}
	return jobs
}

// launchOffer starts an offered job as the worker would.
func (f *scenarioFleet) launchOffer(role fleetRole, id string, reply Reply) *Job {
	f.t.Helper()
	for _, j := range offered(reply) {
		if j.ID == id {
			return f.launch(role, j)
		}
	}
	j, _ := f.client.GetJobForStatus(f.ctx, id)
	f.t.Fatalf("%s was not offered %s: %+v; job %s reason %q hold %+v", role, id, reply.Attempts, j.State, j.Reason, j.Hold)
	return nil
}

func (f *scenarioFleet) noOffers(reply Reply, why string) {
	f.t.Helper()
	if jobs := offered(reply); len(jobs) != 0 {
		f.t.Fatalf("%s: offered %s with memory %s", why, jobs[0].ID, jobs[0].Memory)
	}
}

func (f *scenarioFleet) directive(reply Reply, j *Job) *AttemptDirective {
	for i, d := range reply.Attempts {
		if d.ID == j.ID && d.Job == nil {
			return &reply.Attempts[i]
		}
	}
	return nil
}

// memoryStop is the stop directive for j and its memory evidence. It fails
// unless j got a cooperative memory-pool stop.
func (f *scenarioFleet) memoryStop(reply Reply, j *Job) (AttemptDirective, MemoryStop) {
	f.t.Helper()
	d := f.directive(reply, j)
	var stop MemoryStop
	if d == nil || !d.Stop || d.MoveReason != "memory_pool_pressure" || d.PriorityStop == nil {
		f.t.Fatalf("no memory-pool stop for %s: %+v", j.ID, reply.Attempts)
	}
	if err := json.Unmarshal(*d.PriorityStop, &stop); err != nil || stop.Cause != "memory_pressure" || stop.Victim != j.ID {
		f.t.Fatalf("memory stop evidence for %s: %s (%v)", j.ID, *d.PriorityStop, err)
	}
	return *d, stop
}

func (f *scenarioFleet) noStop(reply Reply, why string) {
	f.t.Helper()
	for _, d := range reply.Attempts {
		if d.Job == nil && (d.Stop || d.Kill || d.SaveAndExit || d.PriorityStop != nil) {
			f.t.Fatalf("%s: stop for %s %+v", why, d.ID, d)
		}
	}
}

// memoryJob is portable accelerator work with a hard RAM floor.
func memoryJob(name string, floor float64, resumable bool) Spec {
	s := scenarioAccelerator()
	s.Name = name
	s.Needs.MinHostMemoryGB = floor
	if resumable {
		s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	}
	return s
}

// cpuMemoryJob is one-core CPU work with a hard RAM floor.
func cpuMemoryJob(name string, floor float64) Spec {
	s := scenarioJob()
	s.Name = name
	s.Needs.CPUCores = 1
	s.Needs.MinHostMemoryGB = floor
	return s
}

func productionJob(s Spec) Spec {
	s.Class = "production"
	return s
}

// learn runs spec once alone on role and completes it with a measured RAM
// peak, so later comparable jobs are sized from a measurement.
func (f *scenarioFleet) learn(role fleetRole, s Spec, peak float64, took time.Duration) {
	f.t.Helper()
	f.learned(f.launchOffer(role, f.submit(s).ID, f.memory(role, unifiedIdleFree, 0)), role, peak, took)
}

// learnOn is learn for a role that checks in without sampled pools.
func (f *scenarioFleet) learnOn(role fleetRole, s Spec, peak float64, took time.Duration) {
	f.t.Helper()
	f.learned(f.start(role, f.submit(s).ID), role, peak, took)
}

func (f *scenarioFleet) learned(j *Job, role fleetRole, peak float64, took time.Duration) {
	f.t.Helper()
	f.advance(took)
	result := scenarioResult(j)
	result.Success = true
	result.OutputRefs = FileManifest{"result.txt": f.upload("result\n")}
	result.MemoryPeak = &MemoryPeak{HostGB: peak, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: peak, Complete: true}}}
	f.call("/api/workers/complete", result, nil)
	f.expect(j.ID, "succeeded", role)
}

func (suite suite) admission(t *testing.T) {
	unified := func(t *testing.T) *scenarioFleet {
		f := suite.newScenarioFleet(t)
		f.joinUnifiedCUDA()
		return f
	}

	t.Run("a cold first run holds the unified host alone", func(t *testing.T) {
		f := unified(t)
		a := f.submit(memoryJob("cold-a", 5, true))
		f.advance(time.Second)
		b := f.submit(memoryJob("cold-b", 5, true))
		reply := f.memory(unifiedCUDA, unifiedIdleFree, 0)
		if jobs := offered(reply); len(jobs) != 1 || jobs[0].ID != a.ID {
			t.Fatalf("cold work did not start one at a time, oldest first: %d offers", len(jobs))
		}
		holder := f.launchOffer(unifiedCUDA, a.ID, reply)
		f.noOffers(f.memory(unifiedCUDA, unifiedIdleFree, 0, unsampled(holder)), "second cold run beside an unsampled one")
		f.noOffers(f.memory(unifiedCUDA, 80, 0, run(holder, 12)), "second cold run beside a sampled cold one")
		f.succeed(holder, unifiedCUDA)
		f.launchOffer(unifiedCUDA, b.ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
	})

	t.Run("an unsampled holder fences a cold CPU joiner", func(t *testing.T) {
		f := unified(t)
		holder := f.launchOffer(unifiedCUDA, f.submit(productionJob(memoryJob("protected", 5, false))).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.submit(cpuMemoryJob("only-stoppable-joiner", 5))
		f.noOffers(f.memory(unifiedCUDA, unifiedIdleFree, 0, unsampled(holder)), "CPU joiner beside an unsampled holder")
	})

	t.Run("measured work co-runs on the unified host", func(t *testing.T) {
		f := unified(t)
		first, second := memoryJob("first", 5, true), memoryJob("second", 5, true)
		f.learn(unifiedCUDA, first, 5, time.Minute)
		f.learn(unifiedCUDA, second, 5, time.Minute)
		a := f.submit(first)
		f.advance(time.Second)
		b := f.submit(second)
		reply := f.memory(unifiedCUDA, unifiedIdleFree, 0)
		if jobs := offered(reply); len(jobs) != 2 || jobs[0].ID != a.ID || jobs[1].ID != b.ID {
			t.Fatalf("measured work: want both offers, oldest first, in one check-in; got %d", len(jobs))
		}
		holder := f.launchOffer(unifiedCUDA, a.ID, reply)
		joiner := f.launchOffer(unifiedCUDA, b.ID, reply)
		f.succeed(holder, unifiedCUDA)
		f.succeed(joiner, unifiedCUDA)
	})

	t.Run("a measured large job admits only a joiner that fits beside its expectation", func(t *testing.T) {
		f := unified(t)
		large, medium, small := memoryJob("large", 70, true), memoryJob("medium", 40, true), memoryJob("small", 15, true)
		f.learn(unifiedCUDA, large, 70, time.Minute)
		f.learn(unifiedCUDA, medium, 40, time.Minute)
		f.learn(unifiedCUDA, small, 15, time.Minute)
		holder := f.launchOffer(unifiedCUDA, f.submit(large).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		joiner := f.submit(medium)
		// 45 GiB resident of a 70 GiB expectation leaves 25 GiB to grow.
		f.noOffers(f.memory(unifiedCUDA, 55, 0, running{job: holder, footprint: gib(45), expected: 70}), "40 GiB joiner beside a 70 GiB holder")
		f.advance(time.Second)
		fits := f.submit(small)
		f.launchOffer(unifiedCUDA, fits.ID, f.memory(unifiedCUDA, 55, 0, running{job: holder, footprint: gib(45), expected: 70}))
		f.succeed(holder, unifiedCUDA)
		f.launchOffer(unifiedCUDA, joiner.ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
	})

	t.Run("a fresh report below the reserve does not stop co-admitted production", func(t *testing.T) {
		f := unified(t)
		first, second := productionJob(memoryJob("first", 5, false)), productionJob(memoryJob("second", 5, false))
		f.learn(unifiedCUDA, first, 5, time.Minute)
		f.learn(unifiedCUDA, second, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(first).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		bJob := f.submit(second)
		b := f.launchOffer(unifiedCUDA, bJob.ID, f.memory(unifiedCUDA, 91, 0, run(a, 5)))
		f.advance(time.Second)
		f.noStop(f.memory(unifiedCUDA, 3, 0, run(a, 60), run(b, 36)), "below-reserve report")
		f.expect(a.ID, "running", unifiedCUDA)
		f.expect(b.ID, "running", unifiedCUDA)
	})

	t.Run("a joiner growing past the forecast stops with grace", func(t *testing.T) {
		f := unified(t)
		first, second := memoryJob("first", 5, true), memoryJob("second", 5, true)
		f.learn(unifiedCUDA, first, 5, time.Minute)
		f.learn(unifiedCUDA, second, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(first).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		b := f.launchOffer(unifiedCUDA, f.submit(second).ID, f.memory(unifiedCUDA, 91, 0, run(a, 5)))
		f.advance(time.Second)
		reply := f.memory(unifiedCUDA, 40, 36-8.06*11, running{job: a, footprint: gib(5), expected: 5}, running{job: b, footprint: gib(50), expected: 5})
		d := f.directive(reply, b)
		if d == nil || !d.Stop || d.Kill || d.GraceSeconds <= 40/8.06 {
			t.Fatalf("the growing joiner did not get a graceful stop: %+v", reply.Attempts)
		}
		if d := f.directive(reply, a); d != nil && (d.Stop || d.Kill) {
			t.Fatal("the holder within its expectation was stopped")
		}
		f.expect(b.ID, "stopping", unifiedCUDA)
	})

	t.Run("a lone attempt within its expectation is not killed", func(t *testing.T) {
		f := unified(t)
		a := f.launchOffer(unifiedCUDA, f.submit(memoryJob("lone-70g", 70, true)).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		reply := f.memory(unifiedCUDA, 35, -1, running{job: a, footprint: gib(65), expected: 70})
		// Today's outcome: a saving stop with the 10 s grace, never a kill.
		d, stop := f.memoryStop(reply, a)
		if d.Kill || !d.SaveAndExit || d.GraceSeconds != 10 || stop.MemoryPool == nil || stop.MemoryPool.Trigger != "attempt_forecast" ||
			stop.MemorySample == nil || stop.MemorySample.ExpectedGB != 70 || stop.MemorySample.PeakGB != 65 {
			t.Fatalf("lone attempt inside its expectation: %+v %s", d, *d.PriorityStop)
		}
	})

	t.Run("a stale pool forecast does not stop what a fresh one would", func(t *testing.T) {
		f := unified(t)
		a := f.launchOffer(unifiedCUDA, f.submit(memoryJob("lone-70g", 70, true)).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(5 * time.Second)
		lone := running{job: a, footprint: gib(65), expected: 70}
		// Check-ins are 1 s apart, so a 3 s old sample is stale.
		f.noStop(f.memoryAged(unifiedCUDA, 35, -1, 3*time.Second, lone), "stale pool forecast")
		f.expect(a.ID, "running", unifiedCUDA)
		f.advance(time.Second)
		f.memoryStop(f.memory(unifiedCUDA, 35, -1, lone), a)
	})

	t.Run("on the unified host the newest attempt stops first, before tier and overage", func(t *testing.T) {
		f := unified(t)
		older, newer := memoryJob("older", 5, true), memoryJob("newer", 5, true)
		newer.Project = "urgent"
		f.learn(unifiedCUDA, older, 5, time.Minute)
		f.learn(unifiedCUDA, newer, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(older).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		c := f.launchOffer(unifiedCUDA, f.submit(newer).ID, f.memory(unifiedCUDA, 91, 0, run(a, 5)))
		// Rank the newer attempt's project above the older one's while both run.
		f.setPolicy(map[string]any{"version": 1, "tiers": []map[string]any{
			{"name": "first", "selectors": []string{"urgent/*"}}, {"name": "second", "selectors": []string{"*/*"}}}})
		f.advance(time.Second)
		// The older, lower-tier attempt has the larger overage. Tier and
		// overage would both pick it.
		reply := f.memory(unifiedCUDA, 30, -20, running{job: a, footprint: gib(40), expected: 5}, running{job: c, footprint: gib(7), expected: 5})
		f.memoryStop(reply, c)
		if d := f.directive(reply, a); d != nil && d.Stop {
			t.Fatalf("stopped the older attempt too: %+v", reply.Attempts)
		}
	})

	t.Run("the highest-ranked waiter keeps its RAM turn on an idle host", func(t *testing.T) {
		f := unified(t)
		head := f.submit(memoryJob("head-105g", 105, false))
		f.advance(time.Second)
		f.submit(cpuMemoryJob("fits-now", 5))
		f.noOffers(f.memory(unifiedCUDA, unifiedIdleFree, 0), "backfill ahead of an older head")
		f.expect(head.ID, "queued", "")
	})

	// The 48 GiB backfill fits the 56 GiB reading but not beside the head's
	// 70 GiB, so only its learned duration can admit it.
	timedBackfill := func(t *testing.T, took time.Duration) (*scenarioFleet, *Job, *Job, Reply) {
		f := unified(t)
		holder, head, backfill := memoryJob("holder", 40, false), memoryJob("head-70g", 70, false), cpuMemoryJob("timed-backfill", 48)
		f.learn(unifiedCUDA, holder, 40, time.Minute)
		f.learn(unifiedCUDA, head, 70, time.Minute)
		f.learn(unifiedCUDA, backfill, 48, took)
		h := f.launchOffer(unifiedCUDA, f.submit(holder).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.submit(head)
		f.advance(time.Second)
		b := f.submit(backfill)
		return f, h, b, f.memory(unifiedCUDA, 56, 0, run(h, 40))
	}
	t.Run("a short backfill that ends before the holder starts now", func(t *testing.T) {
		_, _, b, reply := timedBackfill(t, 2*time.Second)
		if jobs := offered(reply); len(jobs) != 1 || jobs[0].ID != b.ID {
			t.Fatalf("2 s backfill inside a 58 s window: %d offers", len(jobs))
		}
	})
	t.Run("a backfill that would outlast the holder waits", func(t *testing.T) {
		f, _, _, reply := timedBackfill(t, 70*time.Second)
		f.noOffers(reply, "70 s backfill in a 58 s window")
	})

	// backfillHost runs a 40 GiB holder for a minute behind a waiting 70 GiB
	// head, after learning each extra spec's size and duration.
	type learned struct {
		spec Spec
		gb   float64
		took time.Duration
	}
	backfillHost := func(t *testing.T, extra ...learned) (*scenarioFleet, *Job) {
		f := unified(t)
		holder, head := memoryJob("holder", 40, false), memoryJob("head-70g", 70, false)
		f.learn(unifiedCUDA, holder, 40, time.Minute)
		f.learn(unifiedCUDA, head, 70, time.Minute)
		for _, e := range extra {
			f.learn(unifiedCUDA, e.spec, e.gb, e.took)
		}
		h := f.launchOffer(unifiedCUDA, f.submit(holder).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.submit(head)
		f.advance(time.Second)
		return f, h
	}

	t.Run("a backfill admitted after the head does not extend its window", func(t *testing.T) {
		long, timed := cpuMemoryJob("long-backfill", 30), cpuMemoryJob("timed-backfill", 20)
		f, h := backfillHost(t, learned{long, 30, 300 * time.Second}, learned{timed, 20, 100 * time.Second})
		if suite.planner {
			// MY-71: the planner judges a backfill by the room at the head's
			// start, not by the allowance. 30 GiB would leave the 70 GiB head
			// 66 of the 96 GiB the holder's release frees, so it waits (MY-70);
			// 20 GiB leaves 76, room for both, so it starts.
			f.submit(long)
			f.noOffers(f.memory(unifiedCUDA, 56, 0, run(h, 40)), "a 30 GiB backfill that would delay the head")
			f.advance(time.Second)
			next := f.submit(timed)
			f.launchOffer(unifiedCUDA, next.ID, f.memory(unifiedCUDA, 56, 0, run(h, 40)))
			return
		}
		first := f.launchOffer(unifiedCUDA, f.submit(long).ID, f.memory(unifiedCUDA, 56, 0, run(h, 40)))
		f.advance(time.Second)
		// 20 GiB beside the head's 70 GiB and the 30 GiB backfill exceeds the
		// allowance, and 100 s outlasts the holder. Crediting the 300 s
		// backfill's release would stretch the head's window to admit it.
		f.submit(timed)
		f.noOffers(f.memory(unifiedCUDA, 26, 0, run(h, 40), run(first, 30)), "a 100 s backfill in the holder's 58 s window")
	})

	t.Run("an oversized timed backfill leaves later backfill the head's surplus", func(t *testing.T) {
		timed, small := cpuMemoryJob("timed-48g", 48), cpuMemoryJob("small-long", 5)
		f, h := backfillHost(t, learned{timed, 48, 2 * time.Second}, learned{small, 5, 300 * time.Second})
		first := f.launchOffer(unifiedCUDA, f.submit(timed).ID, f.memory(unifiedCUDA, 56, 0, run(h, 40)))
		f.advance(time.Second)
		// The 48 GiB backfill exceeds the head's 45 GiB surplus, so it must
		// release before the head anyway; 5 GiB fits beside the head.
		second := f.submit(small)
		f.launchOffer(unifiedCUDA, second.ID, f.memory(unifiedCUDA, 8, 0, run(h, 40), run(first, 48)))
	})

	t.Run("a backfill growing past the head's surplus earns no budget for the next", func(t *testing.T) {
		grower, small := cpuMemoryJob("grower", 20), cpuMemoryJob("one-gib", 1)
		for _, tc := range []struct {
			footprint float64
			offered   bool
		}{{44, true}, {46, false}} {
			t.Run(fmt.Sprintf("at %g GiB", tc.footprint), func(t *testing.T) {
				f, h := backfillHost(t, learned{grower, 20, 300 * time.Second}, learned{small, 1, 300 * time.Second})
				first := f.launchOffer(unifiedCUDA, f.submit(grower).ID, f.memory(unifiedCUDA, 56, 0, run(h, 40)))
				f.advance(time.Second)
				f.memory(unifiedCUDA, 56-tc.footprint, 0, run(h, 40), run(first, tc.footprint))
				f.advance(time.Second)
				next := f.submit(small)
				reply := f.memory(unifiedCUDA, 56-tc.footprint, 0, run(h, 40), run(first, tc.footprint))
				// MY-71: past the head's surplus the grower already keeps the
				// head waiting until it ends; 1 GiB beside it then leaves the
				// head its 70 GiB, so the planner starts it (MY-70: room for
				// both).
				if !tc.offered && !suite.planner {
					f.noOffers(reply, "1 GiB beside a backfill grown past the 45 GiB surplus")
					return
				}
				f.launchOffer(unifiedCUDA, next.ID, reply)
			})
		}
	})

	t.Run("a timed CUDA backfill shares the head's card only inside the window", func(t *testing.T) {
		for _, tc := range []struct {
			took    time.Duration
			offered bool
		}{{2 * time.Second, true}, {70 * time.Second, false}} {
			t.Run(tc.took.String(), func(t *testing.T) {
				backfill := memoryJob("cuda-backfill", 48, false)
				f, h := backfillHost(t, learned{backfill, 48, tc.took})
				b := f.submit(backfill)
				reply := f.memory(unifiedCUDA, 56, 0, run(h, 40))
				if !tc.offered {
					f.noOffers(reply, "a 70 s CUDA backfill in a 58 s window")
					return
				}
				f.launchOffer(unifiedCUDA, b.ID, reply)
			})
		}
	})

	t.Run("a head that fits an idle peer does not fence this host", func(t *testing.T) {
		const peer fleetRole = "peer-unified"
		long := cpuMemoryJob("long-backfill", 48)
		f := unified(t)
		holder, head := memoryJob("holder", 40, false), memoryJob("head-70g", 70, false)
		f.learn(unifiedCUDA, holder, 40, time.Minute)
		f.learn(unifiedCUDA, head, 70, time.Minute)
		f.learn(unifiedCUDA, long, 48, 70*time.Second)
		h := f.launchOffer(unifiedCUDA, f.submit(holder).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.joinUnifiedCUDAAs(peer)
		waiting, b := f.submit(head), f.submit(long)
		f.launchOffer(unifiedCUDA, b.ID, f.memory(unifiedCUDA, 56, 0, run(h, 40)))
		f.launchOffer(peer, waiting.ID, f.memory(peer, unifiedIdleFree, 0))
	})

	t.Run("a head that can never fit does not fence the host", func(t *testing.T) {
		f := unified(t)
		head := f.submit(memoryJob("head-130g", 130, false))
		f.advance(time.Second)
		fits := f.submit(cpuMemoryJob("fits-now", 5))
		f.launchOffer(unifiedCUDA, fits.ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		if j := f.expect(head.ID, "queued", ""); j.Hold == nil || j.Hold.Kind != "needs_you" ||
			j.Reason != "needs you: RAM needs 130.000 GiB (typical 130.000 GiB); host allowance 115.000 GiB" {
			t.Fatalf("a head above the host allowance: %q %+v", j.Reason, j.Hold)
		}
	})

	t.Run("a same-tier backfill does not take the head's release", func(t *testing.T) {
		f := unified(t)
		older, large := memoryJob("older-holder", 40, true), memoryJob("old-large-head", 70, true)
		f.learn(unifiedCUDA, older, 40, time.Minute)
		f.learn(unifiedCUDA, large, 70, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(older).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		head := f.submit(large)
		f.noOffers(f.memory(unifiedCUDA, 56, 0, run(a, 40)), "70 GiB head beside a 40 GiB holder")
		f.advance(time.Second)
		f.submit(cpuMemoryJob("low-one", 5))
		f.noOffers(f.memory(unifiedCUDA, 56, 0, run(a, 40)), "same-tier backfill behind a waiting head")
		f.succeed(a, unifiedCUDA)
		f.advance(time.Second)
		f.launchOffer(unifiedCUDA, head.ID, f.memory(unifiedCUDA, 91, 0))
	})

	// The review fixture's cold joiner was refused for being cold; a measured
	// joiner shows what a stale pool sample changes: nothing, while the host's
	// own reading is fresh.
	t.Run("a stale pool sample defers to the fresh host reading", func(t *testing.T) {
		f := unified(t)
		holder, joiner := memoryJob("holder", 5, true), memoryJob("joiner", 5, true)
		f.learn(unifiedCUDA, holder, 5, time.Minute)
		f.learn(unifiedCUDA, joiner, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(holder).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		b := f.submit(joiner)
		// The 3 s old pool (1 s check-ins) says 2 GiB free; the host's own
		// reading says 87 GiB. The unified route admits from the host reading.
		f.launchOffer(unifiedCUDA, b.ID, f.memoryReport(unifiedCUDA, hostReport{free: 91, poolFree: gib(6), age: 3 * time.Second}, run(a, 5)))
	})

	t.Run("a retained high-water survives a queue restart", func(t *testing.T) {
		f := unified(t)
		small, contender := memoryJob("retained-peak", 5, false), memoryJob("after-restart", 70, false)
		f.learn(unifiedCUDA, small, 5, time.Minute)
		f.learn(unifiedCUDA, contender, 70, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(small).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.memory(unifiedCUDA, 66, 0, run(a, 35))
		f.restart()
		f.submit(contender)
		f.advance(time.Second)
		f.noOffers(f.memory(unifiedCUDA, 95, 0, running{job: a, expected: 5}), "70 GiB joiner beside a 35 GiB high-water before its next sample")
		f.advance(time.Second)
		f.noOffers(f.memory(unifiedCUDA, 91, 0, run(a, 5)), "70 GiB joiner beside a 35 GiB high-water at a 5 GiB sample")
	})

	// The 40 GiB holder reports the #2625 split reading: 1 GiB in its cgroup
	// and 20 GiB on the CUDA device. With 55 GiB physically free, 51 GiB is
	// allocatable above the 4 GiB reserve, and the cold CPU job is charged
	// that less the holder's remaining growth: 25 or 19 GiB.
	const allocatable = 51
	for _, holder := range []struct {
		expected, footprint, device, charge float64
	}{{70, 45, 0, 26}, {40, 21, 20, 32}} {
		t.Run(fmt.Sprintf("one cold CPU job at a time beside a %g GiB protected holder", holder.expected), func(t *testing.T) {
			f := unified(t)
			protected := productionJob(memoryJob("protected-measured", holder.expected, false))
			f.learn(unifiedCUDA, protected, holder.expected, time.Minute)
			a := f.launchOffer(unifiedCUDA, f.submit(protected).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
			f.advance(time.Second)
			resident := running{job: a, footprint: gib(holder.footprint), device: holder.device}
			first := f.submit(cpuMemoryJob("first-cold", 0))
			b := f.launchOffer(unifiedCUDA, first.ID, f.memory(unifiedCUDA, allocatable, 0, resident))
			var memory struct {
				RAM struct {
					ChargeGB float64 `json:"charge_gb"`
				} `json:"ram"`
			}
			if err := json.Unmarshal(b.Memory, &memory); err != nil || memory.RAM.ChargeGB != holder.charge {
				t.Fatalf("cold CPU beside the holder: charge %s, want %g GiB", b.Memory, holder.charge)
			}
			f.advance(time.Second)
			second := f.submit(cpuMemoryJob("second-cold", 0))
			f.noOffers(f.memory(unifiedCUDA, allocatable, 0, resident, unsampled(b)), "second cold CPU on the same reading, before the first has a footprint")
			f.advance(time.Second)
			// The fence is the first one's charge, not its missing footprint: a
			// reading with room for the second admits it before that footprint.
			// 60 GiB allocatable beside the 45 GiB holder fills 109 of 119 GiB.
			f.launchOffer(unifiedCUDA, second.ID, f.memory(unifiedCUDA, 60, 0, resident, unsampled(b)))
		})
	}

	t.Run("a cold job waits for a measured holder to release the unified host", func(t *testing.T) {
		f := unified(t)
		measured := memoryJob("measured", 5, true)
		f.learn(unifiedCUDA, measured, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(measured).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		cold := f.submit(memoryJob("cold", 5, true))
		f.noOffers(f.memory(unifiedCUDA, 91, 0, run(a, 5)), "cold job beside a measured 5 GiB holder")
		want := "waiting for memory: memory pool custody: this job's sizing requires its memory pool alone; waiting for job " + a.ID + " attempt 1 to release it"
		if j := f.expect(cold.ID, "queued", ""); j.Reason != want || j.Hold == nil || j.Hold.Kind != "memory_wait" {
			t.Fatalf("cold waiter explanation: %q %+v", j.Reason, j.Hold)
		}
		f.succeed(a, unifiedCUDA)
		f.advance(time.Second)
		f.launchOffer(unifiedCUDA, cold.ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
	})

	t.Run("a measured job names the cold holder that has the unified host alone", func(t *testing.T) {
		f := unified(t)
		measured := memoryJob("measured", 5, true)
		f.learn(unifiedCUDA, measured, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(memoryJob("cold", 5, true)).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		waiting := f.submit(measured)
		f.noOffers(f.memory(unifiedCUDA, 80, 0, run(a, 12)), "measured job beside a cold holder")
		want := "waiting for memory: memory pool custody: waiting for job " + a.ID + " attempt 1 (holds the pool alone)"
		if j := f.expect(waiting.ID, "queued", ""); j.Reason != want {
			t.Fatalf("measured waiter explanation: %q %+v", j.Reason, j.Hold)
		}
	})

	t.Run("an invalid or retired size declaration is refused at submit", func(t *testing.T) {
		f := unified(t)
		s := cpuMemoryJob("negative", 0)
		s.Needs.HostMemoryGB = -1
		_, err := f.requestSubmit(s)
		f.expectRefusal(err, http.StatusBadRequest)
		s = memoryJob("legacy", 5, true)
		s.SizeHint = &SizeHint{HostMemoryGB: 900, MemoryGB: 1000}
		_, err = f.requestSubmit(s)
		f.expectRefusal(err, http.StatusBadRequest)
	})

	t.Run("co-running measured work survives a membership change without new pressure", func(t *testing.T) {
		f := unified(t)
		holder, joiner := memoryJob("holder", 40, true), memoryJob("joiner", 5, true)
		f.learn(unifiedCUDA, holder, 40, time.Minute)
		f.learn(unifiedCUDA, joiner, 5, time.Minute)
		a := f.launchOffer(unifiedCUDA, f.submit(holder).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		b := f.launchOffer(unifiedCUDA, f.submit(joiner).ID, f.memory(unifiedCUDA, 56, 0, run(a, 40)))
		f.advance(time.Second)
		f.noStop(f.memory(unifiedCUDA, 47, 0, run(a, 40), run(b, 5)), "47 GiB free with both inside their expectations")
		f.expect(a.ID, "running", unifiedCUDA)
		f.expect(b.ID, "running", unifiedCUDA)
	})

	t.Run("a lost attempt's measured peak sizes its retry", func(t *testing.T) {
		f := unified(t)
		a := f.launchOffer(unifiedCUDA, f.submit(memoryJob("lost", 5, true)).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.memory(unifiedCUDA, 70, 0, run(a, 26))
		f.advance(10 * time.Minute)
		f.restart()
		// The worker comes back as a fresh process without the attempt.
		m := f.workers[unifiedCUDA]
		previous := m.Session
		m.Session = "session-after-loss"
		f.workers[unifiedCUDA] = m
		f.call("/api/workers/checkin", Checkin{Machine: m, Fresh: true, PreviousSession: previous, AttemptProtocol: keyedAttemptProtocol}, nil)
		f.expect(a.ID, "queued", "")
		retry := f.launchOffer(unifiedCUDA, a.ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		var memory struct {
			RAM struct {
				ChargeGB    float64 `json:"charge_gb"`
				PriorPeakGB float64 `json:"prior_peak_gb"`
			} `json:"ram"`
		}
		if err := json.Unmarshal(retry.Memory, &memory); err != nil || retry.Attempt != a.Attempt+1 || memory.RAM.PriorPeakGB != 26 || memory.RAM.ChargeGB < 26 {
			t.Fatalf("the retry forgot the lost attempt's 26 GiB peak: attempt %d, %s", retry.Attempt, retry.Memory)
		}
	})

	// A cold retry is charged the live room, so only the fit boundary shows
	// whether the lost attempt's peak still sizes it.
	t.Run("a lost attempt's peak is the retry's fit boundary", func(t *testing.T) {
		f := unified(t)
		a := f.launchOffer(unifiedCUDA, f.submit(memoryJob("lost", 5, true)).ID, f.memory(unifiedCUDA, unifiedIdleFree, 0))
		f.advance(time.Second)
		f.memory(unifiedCUDA, 70, 0, run(a, 26))
		f.advance(10 * time.Minute)
		f.restart()
		m := f.workers[unifiedCUDA]
		previous := m.Session
		m.Session = "session-after-loss"
		f.workers[unifiedCUDA] = m
		f.call("/api/workers/checkin", Checkin{Machine: m, Fresh: true, PreviousSession: previous, AttemptProtocol: keyedAttemptProtocol}, nil)
		f.expect(a.ID, "queued", "")
		// Today a cold retry is charged the raw free reading, floored at the peak.
		f.noOffers(f.memory(unifiedCUDA, 25, 0), "26 GiB retry with 25 GiB free")
		f.advance(time.Second)
		f.launchOffer(unifiedCUDA, a.ID, f.memory(unifiedCUDA, 27, 0))
	})
}
