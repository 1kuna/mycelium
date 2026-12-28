package plan

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestMeasuredCoresHoldRoom(t *testing.T) {
	m := node("host", 10, 32)
	busy := cpuJob("busy", 1, 1)
	run(&m, &busy, t0.Add(-time.Minute))
	m.Running[0].Threads = 8
	m.Sample.Attempts[0].Cores = 10
	m.Sample.Attempts[0].CPUSeconds = 600
	next := cpuJob("next", 1, 1)
	s := snapshot([]contract.MachineView{m}, busy, next)
	if p := planChecked(t, s); len(p.Starts) != 0 {
		t.Fatalf("started beside work using all cores: %+v", p.Starts)
	}
	m.Sample.Attempts[0].Cores = 2
	if p := planChecked(t, s); len(p.Starts) != 1 {
		t.Fatalf("small job did not use available room: %+v", p.Reasons)
	}
}

func TestVerifiedShardCost(t *testing.T) {
	m := node("one", 8, 32, card{"a", "cuda", 16}, card{"b", "cuda", 16}, card{"c", "cuda", 16}, card{"d", "cuda", 16})
	job := cardJob("compare", "cuda", 1, 1, 2, 24)
	job.Variants[0].Shardable = true
	job.VerifiedOnly = true
	known(&job, m.ID, 0, 5*time.Second, 0, 1)
	key := contract.RouteKey{Machine: m.ID}
	e := job.Estimates[key]
	e.Comparisons = contract.Comparisons{
		{Fingerprint: "fp", Devices: []string{"a", "b"}, Matched: true, Timing: &contract.RunTiming{Duration: 9 * time.Second}},
		{Fingerprint: "fp", Devices: []string{"c", "d"}, Matched: true, Timing: &contract.RunTiming{Duration: time.Second}},
	}
	job.Estimates[key] = e
	for _, want := range [][]string{{"c", "d"}, {"a", "b"}} {
		p := planChecked(t, snapshot([]contract.MachineView{m}, job))
		if len(p.Starts) != 1 || !slices.Equal(p.Starts[0].Devices, want) {
			t.Fatalf("wanted %v, got %+v, reasons %+v", want, p.Starts, p.Reasons)
		}
		m.DevicesOff = map[string]string{"d": "maintenance"}
	}
}

func TestReferenceRoutes(t *testing.T) {
	m := node("one", 8, 32, card{"a", "cuda", 16}, card{"b", "cuda", 24}, card{"c", "cuda", 24})
	for _, devices := range [][]string{{"b"}, {"a", "c"}} {
		job := cardJob("compare", "cuda", 1, 1, 2, 8)
		job.VerifiedOnly = true
		if len(devices) == 2 {
			job.Variants[0].FirstRunDevice = 30 * gb
			job.Variants[0].Shardable = true
		}
		known(&job, m.ID, 0, time.Second, 0, 1)
		key := contract.RouteKey{Machine: m.ID}
		e := job.Estimates[key]
		e.Comparisons = contract.Comparisons{{Fingerprint: "fp", Devices: devices, Matched: true}}
		job.Estimates[key] = e
		p := planChecked(t, snapshot([]contract.MachineView{m}, job))
		if len(p.Starts) != 1 || !slices.Equal(p.Starts[0].Devices, devices) {
			t.Fatalf("wanted only %v, got %+v, reasons %+v", devices, p.Starts, p.Reasons)
		}
		unavailable := m
		unavailable.DevicesOff = map[string]string{devices[0]: "maintenance"}
		if p := planChecked(t, snapshot([]contract.MachineView{unavailable}, job)); len(p.Starts) != 0 {
			t.Fatalf("proof for %v transferred to %+v", devices, p.Starts)
		}
	}
	interactive := node("shared", 8, 32)
	interactive.Role = "interactive"
	job := cpuJob("compute", 1, 1)
	key := contract.RouteKey{Machine: interactive.ID}
	known(&job, interactive.ID, 0, time.Second, 0, 1)
	e := job.Estimates[key]
	e.Comparisons = contract.Comparisons{{Fingerprint: "fp", Matched: true}}
	job.Estimates[key] = e
	p := planChecked(t, snapshot([]contract.MachineView{interactive, m}, job))
	if len(p.Starts) != 1 || p.Starts[0].Machine != m.ID {
		t.Fatalf("reference preference took interactive reserve: %+v", p.Starts)
	}

	// The same command has passed its reference on CPU and CUDA. Include
	// builds that must finish before the worker gets a card reservation.
	for _, tc := range []struct {
		name, want string
		setup      time.Duration
	}{
		{"warm", "cuda", 0},
		{"cold", "cpu", 6 * time.Second},
		{"unavailable", "cpu", 0},
		{"build", "prepare", 2 * time.Second},
		{"slow build", "cpu", 6 * time.Second},
		{"unknown build", "cpu", contract.Unknown},
		{"registry wait", "cpu", time.Second},
		{"past estimate", "cpu", time.Second},
		{"backlog", "cpu", 3 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := node("mixed", 8, 32, card{"a", "cuda", 16})
			j := cpuJob("portable", 1, 1)
			j.VerifiedOnly = true
			j.Variants = append(j.Variants, cardJob(j.ID, "cuda", 1, 1, 2, 8).Variants[0])
			switch tc.name {
			case "unavailable":
				host.DevicesOff = map[string]string{"a": "maintenance"}
			case "warm", "cold":
			default:
				host.Prewarm = true
				j.Variants[1].Environment = &contract.EnvironmentRecipe{Key: "recipe"}
				if tc.name == "registry wait" || tc.name == "past estimate" {
					report := contract.EnvironmentPreparation{State: contract.EnvironmentBuilding, RegistryWait: tc.name == "registry wait"}
					if tc.name == "past estimate" {
						elapsed := 2 * time.Second
						report.BuildElapsed = &elapsed
					}
					host.Environments = map[string]contract.EnvironmentPreparation{"recipe": report}
				}
			}
			known(&j, host.ID, 0, 5*time.Second, time.Millisecond, 1)
			known(&j, host.ID, 1, time.Second, time.Millisecond, 1)
			for key, e := range j.Estimates {
				proof := contract.Comparison{Fingerprint: "fp", Matched: true}
				if key.Variant == 1 {
					proof.Devices, e.Setup = []string{"a"}, tc.setup
				}
				e.Comparisons = contract.Comparisons{proof}
				j.Estimates[key] = e
			}
			jobs := []contract.JobView{j}
			if tc.name == "backlog" {
				next := j
				next.ID = "second"
				jobs = append(jobs, next)
			}
			p := planChecked(t, snapshot([]contract.MachineView{host}, jobs...))
			start := startOf(p, j.ID)
			if tc.want == "prepare" {
				if start != nil || buildOn(p, host.ID) == nil || p.Reasons[j.ID].Code != contract.ReasonPreparing {
					t.Fatalf("3s including preparation beats 5s: %+v, reasons %+v", p.Starts, p.Reasons)
				}
			} else if start == nil || (len(start.Devices) == 1) != (tc.want == "cuda") {
				t.Fatalf("want %s, got %+v, reasons %+v", tc.want, p.Starts, p.Reasons)
			}
		})
	}
}

func TestVerifiedFirstTrials(t *testing.T) {
	// A single trial's spread equals its duration. Both implementations
	// use the same host, but only one needs its sole accelerator.
	m := node("mixed", 8, 32, card{"a", "metal", 16})
	for _, tc := range []struct {
		name                  string
		cpuMS, gpuMS, setupMS int
		wantGPU               bool
	}{
		{"cpu faster", 177, 514, 0, false},
		{"gpu faster", 514, 177, 0, true},
		{"only gpu for next job", 514, 177, 0, false},
		{"gpu setup", 514, 177, 400, false},
		{"equal", 177, 177, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			j := cpuJob("portable", 1, 1)
			j.VerifiedOnly = true
			j.Variants = append(j.Variants, cardJob(j.ID, "metal", 1, 1, 2, 8).Variants[0])
			for i, ms := range []int{tc.cpuMS, tc.gpuMS} {
				d := time.Duration(ms) * time.Millisecond
				known(&j, m.ID, i, d, d, 1)
				k := contract.RouteKey{Machine: m.ID, Variant: i}
				e := j.Estimates[k]
				e.Samples = 1
				e.Comparisons = contract.Comparisons{{Fingerprint: "fp", Matched: true}}
				if i == 1 {
					e.Comparisons[0].Devices = []string{"a"}
					e.Setup = time.Duration(tc.setupMS) * time.Millisecond
				}
				j.Estimates[k] = e
			}
			jobs := []contract.JobView{j}
			if tc.name == "only gpu for next job" {
				jobs[0].Priority = "urgent"
				jobs = append(jobs, cardJob("next", "metal", 1, 1, 2, 16))
			}
			p := planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
			if len(p.Starts) != len(jobs) {
				t.Fatalf("started %d/%d: %+v", len(p.Starts), len(jobs), p.Reasons)
			}
			if got := startOf(p, j.ID); got == nil || (len(got.Devices) != 0) != tc.wantGPU {
				t.Fatalf("want GPU %t, got %+v, reasons %+v", tc.wantGPU, got, p.Reasons)
			}
		})
	}
}

func TestVerifiedContentionTie(t *testing.T) {
	// The busy card beats both idle cards on time within the spread.
	// Breaking ties by peers only on its own host makes the winner
	// depend on which host the planner visits first.
	for _, id := range []string{"a", "z"} {
		m := node("mixed", 8, 32, card{"one", "cuda", 16}, card{"two", "cuda", 16})
		other := node(id, 8, 32, card{"one", "cuda", 16})
		held := cardJob("held", "cuda", 1, 1, 2, 4)
		run(&m, &held, t0, "two")
		j := cardJob("verified", "cuda", 1, 1, 2, 4)
		j.VerifiedOnly = true
		for host, d := range map[string]time.Duration{m.ID: 100 * time.Millisecond, other.ID: 50 * time.Millisecond} {
			known(&j, host, 0, d, d, 1)
			k := contract.RouteKey{Machine: host}
			e := j.Estimates[k]
			e.Comparisons = contract.Comparisons{{Fingerprint: "fp", Matched: true, Devices: []string{"one"}}}
			if host == m.ID {
				busy := contract.DeviceTiming{Solo: time.Millisecond, Shared: 2 * time.Millisecond}
				e.Comparisons = append(e.Comparisons, contract.Comparison{Fingerprint: "fp", Matched: true,
					Devices: []string{"two"}, Timing: &contract.RunTiming{DeviceTiming: busy}})
			}
			j.Estimates[k] = e
		}
		p := planChecked(t, snapshot([]contract.MachineView{m, other}, held, j))
		if got := startOf(p, j.ID); got == nil || got.Machine != id {
			t.Fatalf("want cheaper idle card on %s, got %+v", id, got)
		}
	}
}

func TestColdHardRAMLimitEvidence(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*contract.Inventory, *contract.Variant, *contract.Estimate)
		want uint64
	}{
		{"contained", func(*contract.Inventory, *contract.Variant, *contract.Estimate) {}, 6 * gb},
		{"unified", func(i *contract.Inventory, _ *contract.Variant, _ *contract.Estimate) {
			i.Kind.MemoryLayout = "unified"
		}, 16 * gb},
		{"unsandboxed", func(_ *contract.Inventory, v *contract.Variant, _ *contract.Estimate) { v.Isolation = "unsandboxed" }, 16 * gb},
		{"minimum", func(_ *contract.Inventory, v *contract.Variant, _ *contract.Estimate) { v.MinHostBytes = 8 * gb }, 16 * gb},
		{"sibling", func(_ *contract.Inventory, _ *contract.Variant, e *contract.Estimate) {
			e.HostSource = contract.MemorySibling
		}, 16 * gb},
		{"median", func(_ *contract.Inventory, _ *contract.Variant, e *contract.Estimate) {
			e.HostSource = contract.MemoryMedian
		}, 16 * gb},
		{"prior overshoot", func(_ *contract.Inventory, _ *contract.Variant, e *contract.Estimate) {
			e.HostSource = contract.MemoryDoubled
		}, 16 * gb},
		{"preparation", func(_ *contract.Inventory, v *contract.Variant, _ *contract.Estimate) {
			v.Environment = &contract.EnvironmentRecipe{Key: "prep"}
		}, 16 * gb},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := node("worker", 8, 16)
			m.Inventory.Containment, m.Inventory.Sandbox = "cgroup-v2", []string{"bwrap"}
			j := cpuJob("job", 2, 0)
			j.RAMLimit, j.Variants[0].Isolation = 6*gb, "sandboxed"
			e := contract.Estimate{PeakHost: 16 * gb, HostSource: contract.MemoryCapacity, Cores: 2, Success: 1}
			tc.edit(&m.Inventory, &j.Variants[0], &e)
			j.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: m.ID}: e}
			p := planChecked(t, snapshot([]contract.MachineView{m}, j))
			if s := startOf(p, j.ID); s == nil || s.Expected["ram"] != tc.want {
				t.Fatalf("got %+v, want RAM charge %d", s, tc.want)
			}
		})
	}
}

// #2829: a job that failed on one machine runs on another, and with no
// timer reruns on the same machine when it is the only one.
func TestFailedRouteRunsElsewhereThenReturns(t *testing.T) {
	j := cpuJob("j", 2, 4)
	known(&j, "a", 0, contract.Unknown, contract.Unknown, 0.5) // one host fault on a, no accepted run
	p := planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32), node("b", 8, 32)}, j))
	if s := startOf(p, "j"); s == nil || s.Machine != "b" {
		t.Fatalf("start %+v, want b", s)
	}
	p = planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32)}, j))
	if s := startOf(p, "j"); s == nil || s.Machine != "a" {
		t.Fatalf("start %+v, want a again with no timer", s)
	}
	j.Estimates = nil
	j.Refusals = contract.Refusals{}.Once("a", t0)
	p = planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32), node("b", 8, 32)}, j))
	if s := startOf(p, "j"); s == nil || s.Machine != "b" {
		t.Fatalf("start %+v, want b with only a refusal in history", s)
	}
}

// #2843: a 71 GB build with 150 GB free above the floor is not refused.
func TestLargeBuildIsNotRefused(t *testing.T) {
	m := node("a", 8, 64)
	m.Sample.Disk[0].RoomBytes = 150 * gb
	j := cpuJob("j", 2, 4)
	j.Variants[0].MinScratch = 71 * gb
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env-1"}
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if s := startOf(p, "j"); s == nil || !s.Prepare {
		t.Fatalf("start %+v, want a preparing start", s)
	}
	if r := p.Reasons["j"]; r.Code != contract.ReasonPreparing {
		t.Fatalf("reason %+v", r)
	}
}

func TestPrivateDiskRoutesAndRunningCharges(t *testing.T) {
	m := node("a", 8, 32)
	m.Inventory.StorageRole = contract.NoRetainedData
	m.Inventory.IsolatedEnvironmentBuilds = "ready"
	m.Prewarm = true
	m.Sample.Disk[0].RoomBytes = 10 * gb
	j := cpuJob("job", 1, 1)
	j.PrivateDisk = contract.DiskNeeds{InputBytes: 2 * gb, OutputBytes: gb, ScratchBytes: gb, CheckpointBytes: gb}
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "plain", ImageKey: "isolated"}
	j.Variants[0].SidecarEnvironments = []contract.EnvironmentRecipe{{Key: "sidecar"}}
	m.BuildStaging = map[string]uint64{"isolated": 2 * gb, "sidecar": gb}
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if len(p.Starts) != 1 || len(p.Builds) != 0 {
		t.Fatalf("exact fit must start without prewarm: %+v", p)
	}
	m.Sample.Disk[0].RoomBytes--
	p = planChecked(t, snapshot([]contract.MachineView{m}, j))
	if len(p.Starts) != 0 || p.DiskNeed[m.ID] != 10*gb {
		t.Fatalf("missing private disk charge: %+v", p)
	}
	p = planChecked(t, snapshot([]contract.MachineView{m, node("b", 8, 32)}, j))
	if st := startOf(p, j.ID); st == nil || st.Machine != "b" {
		t.Fatalf("oversized job did not move: %+v", p)
	}
	j.State = contract.StateRunning
	j.Running = &contract.RunningAttempt{Machine: m.ID, Ref: contract.AttemptRef{Job: j.ID, Attempt: 1}, Expected: map[string]uint64{"ram": gb}, Cores: 1}
	m.Running = []contract.RunningAttempt{*j.Running}
	other := cpuJob("other", 1, 1)
	other.PrivateDisk.InputBytes = 7 * gb
	if p := planChecked(t, snapshot([]contract.MachineView{m}, j, other)); len(p.Starts) != 0 {
		t.Fatalf("spent the running job's write allowance: %+v", p)
	}
	m.Sample.Disk[0].RoomBytes++
	if p := planChecked(t, snapshot([]contract.MachineView{m}, j, other)); len(p.Starts) != 1 {
		t.Fatalf("already staged inputs charged twice: %+v", p)
	}
}

func TestGPUBuildBesideSiblingWork(t *testing.T) {
	m := node("a", 16, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	m.Prewarm = true
	sib := cardJob("sib", "cuda", 1, 4, 16, 20)
	run(&m, &sib, t0.Add(-time.Minute), "cuda:0")
	j := cardJob("j", "cuda", 1, 4, 16, 20)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env-cuda"}
	ready := cardJob("ready", "cuda", 1, 4, 16, 20)
	p := planChecked(t, snapshot([]contract.MachineView{m}, sib, j, ready))
	if st := startOf(p, "j"); st != nil || len(p.Fences) != 0 || len(p.Stops) != 0 || buildOn(p, "a") != j.Variants[0].Environment {
		t.Fatalf("build must prepare without taking device room: %+v", p)
	}
	if st := startOf(p, ready.ID); st == nil || !slices.Equal(st.Devices, []string{"cuda:1"}) {
		t.Fatalf("ready work could not start on the free GPU during preparation: %+v", p)
	}
}

func TestSetupPermitsIncludeOffers(t *testing.T) {
	m := node("a", 16, 64, card{"cuda:0", "cuda", 24})
	m.Prewarm = true
	cold := cardJob("cold", "cuda", 1, 1, 1, 1)
	cold.Class = "production"
	cold.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "image"}
	jobs := []contract.JobView{cold}
	for _, id := range []string{"a", "b", "c", "d", "e", "f"} {
		jobs = append(jobs, cpuJob(id, 1, 1))
	}
	p := planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if buildOn(p, m.ID) == nil || len(p.Starts) != 2 {
		t.Fatalf("default should allow two starts beside a build: %+v", p)
	}
	m.SetupPermits = 0
	m.Sample.Pools[0].FreeBytes = gb
	p = planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if buildOn(p, m.ID) == nil || len(p.Starts) != 0 {
		t.Fatalf("last GiB taken from production builder: %+v", p)
	}
	peer := node("peer", 8, 8)
	p = planChecked(t, snapshot([]contract.MachineView{m, peer}, jobs...))
	if buildOn(p, m.ID) == nil || len(p.Starts) != 2 || p.Starts[0].Machine != peer.ID || p.Starts[1].Machine != peer.ID {
		t.Fatalf("peer capacity lost beside preparation: %+v", p)
	}
	m.Sample.Pools[0].FreeBytes = 64 * gb
	m.SetupPermits = 1
	offered := cpuJob("offered", 1, 1)
	run(&m, &offered, t0)
	jobs = append(jobs, offered)
	m.Running[0].Launching = true
	p = planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if len(p.Starts)+len(p.Builds) != 0 {
		t.Fatalf("outstanding grant lost its permit: %+v", p)
	}
	m.Running[0].Launching = false
	p = planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if len(p.Starts) != 1 || buildOn(p, m.ID) == nil {
		t.Fatalf("running job held setup: %+v", p)
	}
	m.Preparing = map[string]uint64{"offered": 0}
	p = planChecked(t, snapshot([]contract.MachineView{m}, jobs[1:]...))
	if len(p.Starts) != 1 {
		t.Fatalf("an offered build took a ready job's permit: %+v", p.Starts)
	}
}

func TestReplicaKeepsOpeningDuringPreparation(t *testing.T) {
	m := node("a", 16, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	m.Prewarm = true
	replica := cardJob("replica", "cuda", 1, 4, 16, 20)
	replica.Class, replica.Replica, replica.Group = "interactive", true, "pool"
	replica.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "new-engine"}
	second := replica
	second.ID = "second"
	batch := cardJob("batch", "cuda", 1, 4, 16, 20)
	batch.Variants[0].Exclusive = true
	p := planChecked(t, snapshot([]contract.MachineView{m}, batch, replica, second, cpuJob("other", 2, 2)))
	if buildOn(p, m.ID) == nil || startOf(p, batch.ID) != nil || startOf(p, "other") == nil {
		t.Fatalf("lost the device or blocked disjoint work: %+v", p)
	}
	a := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	b := node("b", 16, 128, card{"cuda:0", "cuda", 24})
	a.Prewarm, b.Prewarm = true, true
	batch.Queued = t0.Add(-2 * time.Hour)
	p = planChecked(t, snapshot([]contract.MachineView{a, b}, batch, replica, second))
	if len(jobsOn(p, a.ID)) != 1 || len(jobsOn(p, b.ID)) != 1 || startOf(p, batch.ID) != nil {
		t.Fatalf("replicas shared a full worker's build: %+v, starts %+v", p.Builds, p.Starts)
	}
	a.Ready = []string{"new-engine"}
	p = planChecked(t, snapshot([]contract.MachineView{a, b}, batch, replica, second))
	if len(jobsOn(p, b.ID)) != 1 || len(p.Starts) != 1 || startOf(p, batch.ID) != nil {
		t.Fatalf("a warm but occupied worker stranded a cold copy: %+v", p)
	}
}

func TestInteractiveRestartPermission(t *testing.T) {
	for _, model := range []bool{false, true} {
		for _, allowed := range []bool{false, true} {
			m := node("worker", 8, 64)
			batch := cpuJob("batch", 8, 4)
			batch.Preemptible = allowed
			run(&m, &batch, t0.Add(-time.Hour))
			request := cpuJob("request", 1, 4)
			request.Class = "interactive"
			if model {
				request.Replica, request.Group, request.ReplicaDrain = true, "model", 30*time.Minute
			}
			p := planChecked(t, snapshot([]contract.MachineView{m}, batch, request))
			if len(p.Stops) != 0 && !allowed || allowed && (len(p.Stops) != 1 || p.Stops[0].Cause != contract.StopPreempt) {
				t.Fatalf("model=%t preemptible=%t stops=%+v", model, allowed, p.Stops)
			}
		}
	}
}

func TestReplicaWaitProtectsOneShotRelease(t *testing.T) {
	m := node("a", 10, 64)
	holder := cpuJob("holder", 6, 4)
	run(&m, &holder, t0.Add(-time.Minute))
	replica := cpuJob("replica", 10, 4)
	replica.Class, replica.Replica, replica.Group = "interactive", true, "pool"
	batch := cpuJob("batch", 4, 4)
	batch.Preemptible = true
	for _, age := range []time.Duration{time.Hour, 30 * 24 * time.Hour} {
		replica.Queued, batch.Queued = t0.Add(-age), t0.Add(-age)
		p := planChecked(t, snapshot([]contract.MachineView{m}, holder, batch, replica))
		if len(p.Stops) != 0 || p.Openings[replica.ID] == nil || startOf(p, batch.ID) != nil {
			t.Fatalf("lost one-shot opening after %v: %+v", age, p)
		}
	}
	for _, remaining := range []time.Duration{15*time.Minute + time.Second, 15 * time.Minute, -time.Second} {
		holder.WallTime = time.Minute + remaining
		p := planChecked(t, snapshot([]contract.MachineView{m}, holder, batch, replica))
		if len(p.Stops) != 0 || p.Openings[replica.ID] == nil || startOf(p, batch.ID) != nil {
			t.Fatalf("holder has %v left: %+v", remaining, p)
		}
	}
	// The grant is ten minutes old, but the wall timer starts after launch.
	holder.WallTime = 15 * time.Minute
	holder.Running.StartedAt = t0.Add(-10 * time.Minute)
	holder.Running.Launching = true
	m.Running[0] = *holder.Running
	p := planChecked(t, snapshot([]contract.MachineView{m}, holder, batch, replica))
	if len(p.Stops) != 0 || p.Openings[replica.ID] == nil || startOf(p, batch.ID) != nil {
		t.Fatalf("lost launching holder: %+v", p)
	}
}

func TestSharedPreparationDoesNotSpendRetryOnFailedHost(t *testing.T) {
	a := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	b := node("b", 16, 128, card{"cuda:0", "cuda", 24})
	a.Prewarm, b.Prewarm = true, true
	first := cardJob("first", "cuda", 1, 4, 16, 20)
	first.Class, first.Allowed = "production", []string{a.ID}
	first.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "shared"}
	retry := cardJob("retry", "cuda", 1, 4, 16, 20)
	retry.Variants[0].Environment = first.Variants[0].Environment
	retry.Refusals = contract.Refusals{}.Once(a.ID, t0)
	p := planChecked(t, snapshot([]contract.MachineView{a, b}, first, retry))
	if !slices.Equal(jobsOn(p, a.ID), []string{first.ID}) || !slices.Equal(jobsOn(p, b.ID), []string{retry.ID}) {
		t.Fatalf("shared build overrode retry routing: %+v", p.Builds)
	}
}

func TestPreparationRoutesAroundRAMRefusalBeforeYieldingBuilder(t *testing.T) {
	a := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	b := node("b", 16, 128, card{"cuda:0", "cuda", 24})
	a.Prewarm, b.Prewarm = true, true
	a.SetupPermits = 1 // no room beside the active build
	a.Sample.At = t0.Add(time.Second)
	a.Environments = map[string]contract.EnvironmentPreparation{
		"other": {State: contract.EnvironmentBuilding},
	}
	j := cardJob("queued", "cuda", 1, 4, 16, 20)
	j.Class = "production"
	j.Refusals = contract.Refusals{}.Once(b.ID, t0)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "wanted"}
	s := snapshot([]contract.MachineView{a, b}, j)
	s.Now = a.Sample.At
	s.BuildTiers = map[string]int{"other": contract.JobTier("experiment", "normal")}
	if p := planChecked(t, s); buildOn(p, a.ID) == nil {
		t.Fatalf("expected the preferred route to be able to yield its builder: %+v", p.Builds)
	}
	a.Environments["wanted"] = contract.EnvironmentPreparation{State: contract.EnvironmentFailed,
		RetryRAM: &contract.BuildRAMWait{At: t0, Room: a.Sample.OutOfRAM("").Room["ram"]}}
	if p := planChecked(t, s); buildOn(p, a.ID) != nil || buildOn(p, b.ID) == nil {
		t.Fatalf("expected the healthy cold peer to prepare: %+v", p.Builds)
	}
}

func TestPreparationRetryUsesNewCacheVolumeRoom(t *testing.T) {
	const gib = 1 << 30
	m := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	m.Prewarm = true
	m.Sample.DiskAt = t0
	m.Sample.Disk = []contract.DiskVolume{{
		ID: "cache", CacheRoot: true, RoomBytes: 8 * gib, LentBytes: 20 * gib,
		Writes: []contract.PendingWrite{{ID: 1, Peak: gib, Remaining: gib}},
	}, {ID: "state", StateRoot: true, RoomBytes: 8 * gib, LentBytes: 20 * gib}}
	failedOn := m.Sample.BuildDiskReading()
	m.Environments = map[string]contract.EnvironmentPreparation{"shared": {
		State: contract.EnvironmentFailed, RetryDisk: &failedOn, Detail: "waiting for more space on the environment cache volume",
	}}
	j := cardJob("queued", "cuda", 1, 4, 16, 20)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "shared"}
	s := snapshot([]contract.MachineView{m}, j)
	s.Now = t0.Add(time.Hour)
	if p := planChecked(t, s); buildOn(p, m.ID) != nil || p.Environments[j.ID].Detail != m.Environments["shared"].Detail {
		t.Fatalf("unchanged evidence should keep the build waiting: %+v", p)
	}
	s.Now = t0.Add(time.Second)
	s.Machines[0].Sample.DiskAt = s.Now
	s.Machines[0].Sample.Disk[1].RoomBytes += gib
	if p := planChecked(t, s); buildOn(p, m.ID) != nil {
		t.Fatalf("room on the state volume did not clear the cache refusal: %+v", p)
	}
	s.Machines[0].Sample.Disk[0].Writes = nil
	if p := planChecked(t, s); buildOn(p, m.ID) == nil {
		t.Fatalf("fresh cache room should allow a build immediately: %+v", p)
	}
}

func TestFailedWarmGPURoutePreparesHealthyPeer(t *testing.T) {
	warm := node("warm", 16, 128, card{"cuda:0", "cuda", 24})
	cold := node("cold", 16, 128, card{"cuda:0", "cuda", 24})
	warm.Ready, cold.Prewarm = []string{"recipe"}, true
	j := cardJob("j", "cuda", 1, 4, 16, 20)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe"}

	p := planChecked(t, snapshot([]contract.MachineView{warm, cold}, j))
	if st := startOf(p, j.ID); st == nil || st.Machine != warm.ID {
		t.Fatalf("unused warm route did not start: %+v", p)
	}
	private := j
	private.Ephemeral = true
	p = planChecked(t, snapshot([]contract.MachineView{warm}, private))
	if st := startOf(p, j.ID); st == nil || !st.Prepare {
		t.Fatalf("a private install cannot attach the retained job's recipe: %+v", st)
	}
	j.Refusals = contract.Refusals{}.Once(warm.ID, t0)
	p = planChecked(t, snapshot([]contract.MachineView{warm, cold}, j))
	if st := startOf(p, j.ID); st != nil || buildOn(p, cold.ID) != j.Variants[0].Environment {
		t.Fatalf("failed warm route prevented preparing the healthy peer: %+v", p)
	}
	cold.Sample.FreeCPUs = 0
	p = planChecked(t, snapshot([]contract.MachineView{warm, cold}, j))
	if st := startOf(p, j.ID); st == nil || st.Machine != warm.ID {
		t.Fatalf("warm retry did not run when the cold peer lacked build room: %+v", p)
	}
	cold.Sample.FreeCPUs = 4
	cold.SetupPermits = 1
	cold.Environments = map[string]contract.EnvironmentPreparation{
		"other": {State: contract.EnvironmentBuilding},
	}
	p = planChecked(t, snapshot([]contract.MachineView{warm, cold}, j))
	if st := startOf(p, j.ID); st == nil || st.Machine != warm.ID || buildOn(p, cold.ID) != nil {
		t.Fatalf("warm retry did not run while the cold peer had no permit beside another build: %+v", p)
	}
	cold.SetupPermits = 0
	cold.Environments = map[string]contract.EnvironmentPreparation{
		"recipe": {State: contract.EnvironmentBuilding},
	}
	p = planChecked(t, snapshot([]contract.MachineView{warm, cold}, j))
	if st := startOf(p, j.ID); st != nil || p.Environments[j.ID].State != contract.EnvironmentBuilding {
		t.Fatalf("job did not wait for its own recipe already building: %+v", p)
	}
	cold.Environments = nil
	cold.Sample.Disk[0].RoomBytes = 0
	p = planChecked(t, snapshot([]contract.MachineView{warm, cold}, j))
	if st := startOf(p, j.ID); st == nil || st.Machine != warm.ID || buildOn(p, cold.ID) != nil {
		t.Fatalf("warm retry did not run when the cold peer's disk was at its floor: %+v", p)
	}
}

func TestPlacementRequiresReportedTools(t *testing.T) {
	j := cpuJob("j", 1, 1)
	j.Variants[0].Tools = []string{"tar"}
	m := node("a", 8, 32)
	for _, checked := range [][]string{nil, {"tar"}} {
		m.Inventory.ToolsAsked = checked
		p := planChecked(t, snapshot([]contract.MachineView{m}, j))
		if startOf(p, j.ID) != nil {
			t.Fatalf("started without a reported tool (checked %v): %+v", checked, p)
		}
		want := contract.ReasonPreparing
		if len(checked) != 0 {
			want = contract.ReasonCantRunAnywhere
		}
		if reason := p.Reasons[j.ID]; reason.Code != want || !strings.Contains(reason.Detail, "tar") {
			t.Fatalf("checked %v: want %s for tar, got %+v", checked, want, reason)
		}
	}
	lane := m.Inventory.ExecutionLanes()[0]
	lane.ToolProbeFailed = true
	lane.ToolsAsked = nil
	m.Inventory.Lanes = []contract.ExecutionLane{lane}
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	reason := p.Reasons[j.ID]
	if len(p.Starts) != 0 || reason.Owner != contract.OwnerOperator || !strings.Contains(reason.Detail, "PATH check for tar") || !strings.Contains(reason.Next, "guest service") {
		t.Fatalf("unanswered lane probe: %+v", p)
	}
	m.Inventory.Lanes[0].ToolProbeFailed = false
	m.Inventory.Lanes[0].Tools = []string{"tar"}
	if p := planChecked(t, snapshot([]contract.MachineView{m}, j)); startOf(p, j.ID) == nil {
		t.Fatalf("recovered lane did not start queued job: %+v", p)
	}
	m.Inventory.Lanes = nil
	j.Variants[0].Tools = []string{"zip", "tar"}
	if p := planChecked(t, snapshot([]contract.MachineView{m}, j)); p.Reasons[j.ID].Code != contract.ReasonCantRunAnywhere {
		t.Fatalf("unchecked zip hid a confirmed missing tar: %+v", p)
	}
	m.Inventory.Tools = []string{"tar", "zip"}
	if p := planChecked(t, snapshot([]contract.MachineView{m}, j)); startOf(p, j.ID) == nil {
		t.Fatalf("did not start with the tool reported: %+v", p)
	}
}

func TestWheelImageProofPendingKeepsRouteEligible(t *testing.T) {
	m := node("a", 8, 32)
	m.Prewarm = true
	m.Inventory.WheelImageProbePending = true
	j := cpuJob("wheel job", 1, 1)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "wheel image", LockFile: "pylock.toml"}
	if why, _ := j.Never(&j.Variants[0], &m, true); why != "" {
		t.Fatalf("pending proof failed admission: %s", why)
	}
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if len(p.Starts) != 0 || len(p.Builds) != 0 || p.Reasons[j.ID].Code != contract.ReasonPreparing {
		t.Fatalf("pending proof should hold the route: %+v", p)
	}
	m.Inventory.WheelImageProbePending = false
	m.Inventory.WheelImages = true
	p = planChecked(t, snapshot([]contract.MachineView{m}, j))
	if buildOn(p, m.ID) != j.Variants[0].Environment {
		t.Fatalf("the verified route should prepare the image: %+v", p)
	}
}

func TestProjectNPMPlacementRequiresReadOnlyCache(t *testing.T) {
	j := cpuJob("j", 2, 4)
	j.Variants[0].Target.OS = ""
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "env", Backend: "npm", LockFile: "package-lock.json"}
	m := node("a", 8, 32)
	for _, tc := range []struct {
		os, sandbox string
		supported   bool
	}{
		{os: "linux", sandbox: "landlock"},
		{os: "windows", sandbox: "appcontainer"},
		{os: "darwin", sandbox: "seatbelt", supported: true},
		{os: "linux", sandbox: "bwrap", supported: true},
	} {
		m.Inventory.Kind.OS, m.Inventory.Sandbox = tc.os, []string{tc.sandbox}
		p := planChecked(t, snapshot([]contract.MachineView{m}, j))
		if (startOf(p, j.ID) != nil) != tc.supported {
			t.Errorf("project npm placement on %s/%s: %+v", tc.os, tc.sandbox, p.Reasons)
		}
	}
}

// An unmeasured discrete-card first run with no declared size takes one
// card's live reach (leaving room for the driver's 40 MiB overhead) without
// setting device_exclusive. Once peaks are measured, jobs pack one card.
func TestFirstRunTakesAnIdleDiscreteCard(t *testing.T) {
	m := node("a", 16, 64, card{"xpu:0", "xpu", 32}, card{"xpu:1", "xpu", 32})
	m.SetupPermits = 3 // Exercise device packing with all three setups admitted.
	for i := range m.Sample.Pools {
		if m.Sample.Pools[i].Name != "ram" {
			m.Sample.Pools[i].FreeBytes -= 40 << 20
		}
	}
	jobs := []contract.JobView{cardJob("j1", "xpu", 1, 2, 4, 0), cardJob("j2", "xpu", 1, 2, 4, 0), cardJob("j3", "xpu", 1, 2, 4, 0)}
	p := planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	s1, s2 := startOf(p, "j1"), startOf(p, "j2")
	if s1 == nil || s2 == nil || startOf(p, "j3") != nil || s1.Devices[0] == s2.Devices[0] {
		t.Fatalf("starts %+v, reasons %+v", p.Starts, p.Reasons)
	}
	wantReach := 32*gb - (40 << 20)
	for _, s := range []*contract.Start{s1, s2} {
		if s.Whole {
			t.Fatalf("cold first run set Whole=true: %+v", s)
		}
		if got := s.Expected[s.Devices[0]]; got != wantReach {
			t.Fatalf("cold first-run card expectation %d; want live reach %d", got, wantReach)
		}
	}
	// The two measured peaks fit beside the driver's 40 MiB use and pack one
	// card, leaving the second card for the unmeasured third job.
	for i, bytes := range []uint64{1735 * gb / 100, 145 * gb / 10} {
		known(&jobs[i], "a", 0, time.Minute, time.Second, 1)
		e := jobs[i].Estimates[contract.RouteKey{Variant: 0, Machine: "a"}]
		e.PeakCard = bytes
		jobs[i].Estimates[contract.RouteKey{Variant: 0, Machine: "a"}] = e
	}
	p = planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	s1, s2, s3 := startOf(p, "j1"), startOf(p, "j2"), startOf(p, "j3")
	if s1 == nil || s2 == nil || s3 == nil || s1.Devices[0] != s2.Devices[0] || s1.Devices[0] == s3.Devices[0] {
		t.Fatalf("learned jobs did not pack one card: starts %+v, reasons %+v", p.Starts, p.Reasons)
	}
	m.Sample.Pools = m.Sample.Pools[:1] // driver readings failed, so neither card offers room
	p = planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if r := p.Reasons["j1"]; len(p.Starts) > 0 || r.Code != contract.ReasonMemoryReading || !strings.Contains(r.Next, "memory reading") {
		t.Fatalf("missing card readings must wait for a sample: starts=%+v reason=%+v", p.Starts, r)
	}
}

// An idle card starts the next job before two share one. Pairing still
// wins when it leaves the idle card for whole-card work that is ready now.
func TestIdleCardBeforeSharing(t *testing.T) {
	setup := func() (contract.MachineView, []contract.JobView) {
		m := node("a", 16, 64, card{"xpu:0", "xpu", 32}, card{"xpu:1", "xpu", 32})
		m.SetupPermits = 4
		jobs := []contract.JobView{cardJob("held", "xpu", 1, 2, 4, 9), cardJob("next", "xpu", 1, 2, 4, 8)}
		jobs[0].Variants[0].MinDeviceBytes, jobs[1].Variants[0].MinDeviceBytes = 11*gb, 16*gb
		known(&jobs[1], "a", 0, time.Minute, 30*time.Second, 1)
		return m, jobs
	}
	for _, busy := range []string{"xpu:0", "xpu:1"} {
		m, jobs := setup()
		run(&m, &jobs[0], t0.Add(-time.Minute), busy)
		if s := startOf(planChecked(t, snapshot([]contract.MachineView{m}, jobs...)), "next"); s == nil || s.Devices[0] == busy {
			t.Fatalf("held on %s: want the idle card, got %+v", busy, s)
		}
		for _, before := range []bool{true, false} {
			m, jobs := setup()
			run(&m, &jobs[0], t0.Add(-time.Minute), busy)
			whole := cardJob("whole", "xpu", 1, 2, 4, 16)
			whole.Variants[0].Exclusive = true
			whole.Queued = jobs[1].Queued.Add(time.Minute)
			if before {
				whole.Queued = jobs[1].Queued.Add(-time.Minute)
			}
			p := planChecked(t, snapshot([]contract.MachineView{m}, append(jobs, whole)...))
			next, w := startOf(p, "next"), startOf(p, "whole")
			if next == nil || w == nil || next.Devices[0] != busy || w.Devices[0] == busy {
				t.Fatalf("held on %s, whole first %t: want both started, got %+v, reasons %+v", busy, before, p.Starts, p.Reasons)
			}
		}
	}
	// Both arrive together, then a third shares because no card is idle.
	m, jobs := setup()
	third := cardJob("third", "xpu", 1, 2, 4, 9)
	third.Queued = t0
	p := planChecked(t, snapshot([]contract.MachineView{m}, append(jobs, third)...))
	a, b := startOf(p, "held"), startOf(p, "next")
	if a == nil || b == nil || a.Devices[0] == b.Devices[0] || startOf(p, "third") == nil {
		t.Fatalf("want two cards in use and the third sharing: %+v, reasons %+v", p.Starts, p.Reasons)
	}
}

func TestExitedCardHolderNeedsFreshRoomAndKeepsItsSlot(t *testing.T) {
	m := node("a", 8, 32, card{"cuda:0", "cuda", 24})
	first := cardJob("first", "cuda", 1, 1, 4, 18)
	run(&m, &first, t0.Add(-time.Minute), "cuda:0")
	first.Running.Exited, m.Running[0].Exited = true, true
	next := cardJob("next", "cuda", 1, 1, 4, 10)
	check := func(wantStart bool) {
		t.Helper()
		s := snapshot([]contract.MachineView{m}, first, next)
		if p := planChecked(t, s); (startOf(p, next.ID) != nil) != wantStart {
			t.Fatalf("start=%v, want %v. Reasons %+v", p.Starts, wantStart, p.Reasons)
		}
	}
	check(false) // the prior sample still includes the tree
	m.Sample.Attempts = nil
	m.Sample.FreeCPUs = 8
	m.Sample.Pools[0].FreeBytes = 32 * gb
	m.Sample.Pools[1].FreeBytes = 24*gb - (40 << 20)
	m.Sample.MemoryStale = true
	check(false)
	m.Sample.MemoryStale = false
	first.Running.Inactive, m.Running[0].Inactive = true, true
	check(false) // an ended attempt with outstanding release custody still holds room
	first.Running.Inactive, m.Running[0].Inactive = false, false
	check(true)
	s := snapshot([]contract.MachineView{m}, first, next)
	s.Policy.Limits = map[string]int{"p": 1}
	p := planChecked(t, s)
	if startOf(p, next.ID) != nil || p.Reasons[next.ID].Code != contract.ReasonProjectLimit || p.Openings[next.ID] == nil {
		t.Fatalf("pending result lost its project slot or its protected release: %+v", p)
	}
}

// "Can't run anywhere" is never scoped to one machine, and only when every
// machine rules the job out.
func TestCantRunAnywhereOnlyWhenEveryMachineRulesItOut(t *testing.T) {
	j := cardJob("j", "metal", 1, 2, 4, 8)
	p := planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32), node("b", 8, 32, card{"cuda:0", "cuda", 24})}, j))
	if r := p.Reasons["j"]; r.Code != contract.ReasonCantRunAnywhere || r.Machine != "" {
		t.Fatalf("reason %+v", r)
	}
	off := node("b", 8, 32, card{"cuda:0", "cuda", 24})
	off.Off = "driver upgrade"
	j = cardJob("j", "cuda", 1, 2, 4, 8)
	p = planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32), off}, j))
	if r := p.Reasons["j"]; r.Code != contract.ReasonMachineOff || r.Machine != "b" {
		t.Fatalf("reason %+v, want machine_off on b", r)
	}
	silent := node("b", 8, 32, card{"cuda:0", "cuda", 24})
	silent.Fresh, silent.Silent = false, true
	p = planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32), silent}, j))
	if r := p.Reasons["j"]; r.Code != contract.ReasonMachineSilent || r.Machine != "b" {
		t.Fatalf("reason %+v, want machine_silent on b", r)
	}
}

func TestTailRuleAdvisesAnEarlierGPUShape(t *testing.T) {
	for _, shardStartsSooner := range []bool{false, true} {
		single := node("single", 8, 64, card{"cuda:0", "cuda", 48})
		dual := node("dual", 8, 64, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
		waiting, earlier := &dual, &single
		want := "one cuda card"
		if shardStartsSooner {
			waiting, earlier = &single, &dual
			want = "2 cuda cards sharded"
		}
		busy := cardJob("busy", "cuda", 1, 2, 4, 20)
		known(&busy, waiting.ID, 0, 20*time.Minute, time.Minute, 1)
		run(waiting, &busy, t0.Add(-15*time.Minute), "cuda:0")

		j := cardJob("head", "cuda", 1, 2, 4, 40)
		j.Variants[0].Shardable = true
		known(&j, waiting.ID, 0, 10*time.Minute, time.Minute, 1)
		known(&j, earlier.ID, 0, 60*time.Minute, time.Minute, 1)

		p := planChecked(t, snapshot([]contract.MachineView{single, dual}, busy, j))
		if r := p.Reasons[j.ID]; r.Code != contract.ReasonFasterElsewhere || r.Machine != waiting.ID ||
			!slices.ContainsFunc(r.VariantAdvice, func(s string) bool { return strings.Contains(s, "start now") && strings.Contains(s, want) }) {
			t.Fatalf("expected %q as the earlier route: %+v", want, r)
		}
	}
}

// The tail rule: a slower free machine takes the job unless the faster one
// is clearly expected to finish it, and the comparable backlog behind it,
// first; then the job waits as faster_elsewhere bounded by that start.
func TestTailRule(t *testing.T) {
	fast, slow := node("fast", 4, 32), node("slow", 4, 32)
	busy := cpuJob("busy", 4, 4)
	known(&busy, "fast", 0, 20*time.Minute, time.Minute, 1)
	run(&fast, &busy, t0.Add(-15*time.Minute))
	work := func(id string) contract.JobView {
		j := cpuJob(id, 4, 4)
		j.Work = "same"
		known(&j, "fast", 0, 10*time.Minute, time.Minute, 1)
		known(&j, "slow", 0, 60*time.Minute, 5*time.Minute, 1)
		return j
	}
	t.Run("command ran before first report", func(t *testing.T) {
		host := node("fast", 4, 32)
		holder := cpuJob("delayed", 4, 4)
		known(&holder, host.ID, 0, 20*time.Minute, time.Minute, 1)
		run(&host, &holder, t0)
		holder.Running.RunBeforeReport = 15 * time.Minute
		host.Running[0] = *holder.Running
		dependent := cpuJob("dependent", 1, 1)
		dependent.Ready, dependent.Upstream = false, holder.ID
		p := planChecked(t, snapshot([]contract.MachineView{host, slow}, holder, dependent, work("j")))
		for _, id := range []string{"j", dependent.ID} {
			if r := p.Reasons[id]; r.By == nil || !r.By.Equal(t0.Add(5*time.Minute)) {
				t.Errorf("%s: want opening in five minutes, got %+v", id, r)
			}
		}
	})
	t.Run("setup still in progress", func(t *testing.T) {
		holder := cpuJob("launching", 4, 4)
		host := node("fast", 4, 32)
		run(&host, &holder, t0.Add(-time.Minute))
		holder.Running.Launching = true
		host.Running[0] = *holder.Running
		known(&holder, host.ID, 0, 10*time.Minute, time.Minute, 1)
		dependent := cpuJob("dependent", 1, 1)
		dependent.Ready, dependent.Upstream = false, holder.ID
		plan := func(setup time.Duration) contract.Plan {
			// Current inventory is warm. Use only the setup priced at grant.
			holder.Running.ForecastStart = time.Time{}
			if setup != contract.Unknown {
				holder.Running.ForecastStart = holder.Running.StartedAt.Add(setup)
			}
			host.Running[0] = *holder.Running
			return planChecked(t, snapshot([]contract.MachineView{host, slow}, holder, dependent, work("j")))
		}
		// The grant is one minute old. Nine more minutes of setup and ten
		// of execution remain before either the host or the output is ready.
		p := plan(10 * time.Minute)
		for _, id := range []string{"j", dependent.ID} {
			if r := p.Reasons[id]; r.By == nil || !r.By.Equal(t0.Add(19*time.Minute)) {
				t.Errorf("%s: wrong opening during setup: %+v", id, r)
			}
		}
		for _, setup := range []time.Duration{time.Hour, contract.Unknown, 30 * time.Second} {
			p = plan(setup)
			if start := startOf(p, "j"); start == nil || start.Machine != slow.ID {
				t.Errorf("setup %v: left free peer idle: %+v", setup, p.Reasons["j"])
			}
		}
	})
	p := planChecked(t, snapshot([]contract.MachineView{fast, slow}, busy, work("j")))
	r := p.Reasons["j"]
	if r.Code != contract.ReasonFasterElsewhere || r.Machine != "fast" || !r.By.Equal(t0.Add(5*time.Minute)) {
		t.Fatalf("reason %+v, want faster_elsewhere on fast by +5m", r)
	}
	if startOf(p, "j") != nil || len(p.Fences) == 0 {
		t.Fatalf("starts %+v fences %+v", p.Starts, p.Fences)
	}
	// The fast machine is still occupied at the predicted end. Waiting
	// for it again would leave the slow machine idle indefinitely.
	for _, elapsed := range []time.Duration{5 * time.Minute, time.Hour} {
		s := snapshot([]contract.MachineView{fast, slow}, busy, work("j"))
		s.Now = t0.Add(elapsed)
		p = planChecked(t, s)
		if st := startOf(p, "j"); st == nil || st.Machine != "slow" || len(p.Fences) != 0 {
			t.Fatalf("after %v: starts %+v, fences %+v, reason %+v", elapsed, p.Starts, p.Fences, p.Reasons["j"])
		}
	}
	jobs := []contract.JobView{busy, work("j")}
	for i := range 10 {
		b := work("k" + string(rune('a'+i)))
		b.Queued = t0.Add(time.Duration(i) * time.Second)
		jobs = append(jobs, b)
	}
	p = planChecked(t, snapshot([]contract.MachineView{fast, slow}, jobs...))
	if s := startOf(p, "j"); s == nil || s.Machine != "slow" {
		t.Fatalf("with a backlog, start %+v, want slow", s)
	}
}

// A forecast alone cannot promise a timely release before the head.
func TestOpeningRejectsForecastOnlyBackfill(t *testing.T) {
	m := node("a", 10, 64)
	holder := cpuJob("holder", 6, 4)
	known(&holder, "a", 0, time.Hour, time.Minute, 1)
	run(&m, &holder, t0.Add(-30*time.Minute))
	head := cpuJob("head", 10, 4)
	head.Queued = t0.Add(-4 * time.Hour)
	short := cpuJob("short", 2, 4)
	short.Queued = t0.Add(-3 * time.Hour)
	known(&short, "a", 0, 10*time.Minute, 2*time.Minute, 1)
	short.WallTime = 10 * time.Minute
	long := cpuJob("long", 2, 4)
	long.Queued = t0.Add(-2 * time.Hour)
	known(&long, "a", 0, time.Hour, time.Minute, 1)
	unknown := cpuJob("unknown", 2, 4)
	p := planChecked(t, snapshot([]contract.MachineView{m}, holder, head, short, long, unknown))
	if r := p.Reasons["head"]; r.Code != contract.ReasonWaitingForRoom || p.Openings[head.ID] == nil || !r.By.Equal(t0.Add(m.Allowance)) {
		t.Fatalf("head %+v", r)
	}
	for _, id := range []string{"short", "long", "unknown"} {
		if r := p.Reasons[id]; r.Code != contract.ReasonBehindHigher || startOf(p, id) != nil {
			t.Fatalf("%s: %+v", id, r)
		}
	}
}

func TestPriorityAcrossProjectsAndDevices(t *testing.T) {
	m := node("node", 12, 64, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16})
	m.Allowance = 12 * time.Second
	low := cardJob("low", "cuda", 1, 4, 4, 16)
	low.Project, low.Priority, low.Preemptible = "a", "low", true
	run(&m, &low, t0, "cuda:0")
	side := cardJob("side", "cuda", 1, 4, 4, 16)
	side.Priority, side.Resumable = "low", true
	run(&m, &side, t0, "cuda:1")
	test := cardJob("test", "cuda", 1, 4, 4, 16)
	test.Class, test.Priority, test.Project, test.PinDevice, test.Queued = "test", "urgent", "z", "cuda:0", t0
	s := snapshot([]contract.MachineView{m}, low, side, test)
	s.Usage = map[string]float64{"z": 1000000}
	p := planChecked(t, s)
	if len(p.Starts) != 0 || len(p.Stops) != 1 || p.Stops[0].Ref.Job != low.ID || p.Stops[0].Save {
		t.Fatalf("expected just the conflicting restart: %+v", p)
	}
	s.Jobs[0].Priority = "urgent"
	if p := planChecked(t, s); len(p.Stops) != 0 {
		t.Fatalf("fairness interrupted an equal: %+v", p.Stops)
	}
	s.Jobs[0].Class = "interactive"
	s.Jobs[0].Priority = "low"
	s.Jobs[0].ReplicaDrain = time.Minute
	s.Machines[0].Running[0].Class = "interactive"
	p = planChecked(t, s)
	if len(p.Stops) != 0 || len(p.Starts) != 0 {
		t.Fatalf("ordinary work interrupted interactive: %+v", p)
	}
	if detail := p.Reasons[test.ID].Detail; !strings.Contains(detail, "held by interactive low") ||
		!strings.Contains(detail, "needs capacity on pinned device cuda:0") {
		t.Fatalf("missing pinned device constraint: %q", detail)
	}
	s.Jobs[2].Class = "production"
	if p := planChecked(t, s); len(p.Stops) != 1 || p.Stops[0].Grace != time.Minute+m.Allowance {
		t.Fatalf("lost interactive grace: %+v", p.Stops)
	}
	s.Jobs[0].ReplicaDrain = 0
	s.Jobs[0].Resumable = true
	s.Machines[0].Running[0].Resumable = true
	if p := planChecked(t, s); len(p.Stops) != 1 || !p.Stops[0].Save || p.Stops[0].Grace != 15*time.Minute {
		t.Fatalf("first-save preemption lost its legacy grace: %+v", p.Stops)
	}
}

// Enumerate every two-job assignment independently of route scoring.
// Each device holds exactly one job. A portable head must leave the sole
// compatible device for the second job, in either machine order.
func TestRankPreservingSwaps(t *testing.T) {
	a := node("a", 4, 32, card{"cuda:0", "cuda", 16})
	b := node("b", 4, 32, card{"xpu:0", "xpu", 16})
	for first := 1; first <= 3; first++ {
		for second := 1; second <= 3; second++ {
			jobs := []contract.JobView{cpuJob("urgent", 4, 1), cpuJob("low", 4, 1)}
			jobs[0].Priority = "urgent"
			jobs[1].Priority, jobs[1].Preemptible = "low", true
			for i, mask := range []int{first, second} {
				jobs[i].Variants = nil
				for device, platform := range []string{"cuda", "xpu"} {
					if mask&(1<<device) != 0 {
						jobs[i].Variants = append(jobs[i].Variants, cardJob("v", platform, 1, 4, 1, 16).Variants[0])
					}
				}
			}
			want := 1
			for x := 0; x < 2; x++ {
				if first&(1<<x) != 0 && second&(1<<(1-x)) != 0 {
					want = 2
				}
			}
			for _, machines := range [][]contract.MachineView{{a, b}, {b, a}} {
				p := planChecked(t, snapshot(machines, jobs...))
				if len(p.Starts) != want || p.Starts[0].Job != "urgent" {
					t.Fatalf("variants %d/%d: starts %+v, want %d", first, second, p.Starts, want)
				}
			}
		}
	}
}

func TestPriorityNeverReclaimsProduction(t *testing.T) {
	for _, ran := range []time.Duration{time.Second, time.Hour} {
		m := node("gpu", 8, 96, card{"cuda:0", "cuda", 96})
		lower := cardJob("lower", "cuda", 1, 2, 64, 8)
		lower.Project, lower.Class, lower.Resumable, lower.Preemptible = "other", "production", true, true
		run(&m, &lower, t0.Add(-ran), "cuda:0")
		higher := cardJob("higher", "cuda", 1, 2, 64, 8)
		higher.Project, higher.Class, higher.Queued = "first", "production", t0
		s := snapshot([]contract.MachineView{m}, lower, higher)
		s.Jobs[1].Priority = "urgent"
		p := planChecked(t, s)
		if len(p.Stops) != 0 || len(p.Starts) != 0 || p.Reasons[higher.ID].Code != contract.ReasonWaitingForRoom {
			t.Fatalf("lower ran %v: stops %+v, starts %+v, reason %+v", ran, p.Stops, p.Starts, p.Reasons[higher.ID])
		}
	}
}

func TestProductionAdmissionPrecedesUrgentLowerClasses(t *testing.T) {
	m := node("gpu", 8, 96, card{"cuda:0", "cuda", 96})
	prod := cardJob("prod", "cuda", 1, 2, 64, 8)
	prod.Project, prod.Class, prod.Priority = "p", "production", "low"
	for _, class := range []string{"interactive", "test"} {
		urgent := cardJob("urgent", "cuda", 1, 2, 64, 8)
		urgent.Project, urgent.Class, urgent.Priority = "other", class, "urgent"
		urgent.Queued = t0.Add(-time.Hour)
		s := snapshot([]contract.MachineView{m}, urgent, prod)
		s.Usage = map[string]float64{"p": 1000000}
		p := planChecked(t, s)
		if len(p.Starts) != 1 || p.Starts[0].Job != prod.ID || len(p.Stops) != 0 {
			t.Fatalf("urgent %s took production room: starts %+v, stops %+v", class, p.Starts, p.Stops)
		}
	}
}

// Scarce-host yield: portable saving work leaves the one machine that can
// run a waiting job.
func TestScarceHostYield(t *testing.T) {
	gpu, cpu := node("gpu", 8, 64, card{"cuda:0", "cuda", 24}), node("cpu", 8, 64)
	portable := cpuJob("portable", 8, 8)
	portable.Resumable = true
	portable.Queued = t0.Add(-2 * time.Hour)
	run(&gpu, &portable, t0.Add(-time.Hour))
	gpu.Running[0].LastSave = t0.Add(-time.Minute)
	other := cpuJob("other", 8, 8) // keeps the cpu machine busy so portable can't simply be preferred there
	run(&cpu, &other, t0.Add(-time.Hour))
	j := cardJob("j", "cuda", 1, 4, 8, 8)
	p := planChecked(t, snapshot([]contract.MachineView{gpu, cpu}, portable, other, j))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != "portable" || p.Stops[0].Cause != contract.StopYield || !p.Stops[0].Save {
		t.Fatalf("stops %+v", p.Stops)
	}
	if r := p.Reasons["j"]; r.Code != contract.ReasonReleasing || r.Machine != "gpu" {
		t.Fatalf("reason %+v", r)
	}

	// After exact release the older job still ranks first. Starting it
	// back on the same machine would order another yield next pass.
	requeued := portable
	requeued.State, requeued.Running = contract.StateQueued, nil
	requeued.YieldTo = p.Stops[0].For
	free := node("gpu", 8, 64, card{"cuda:0", "cuda", 24})
	p = planChecked(t, snapshot([]contract.MachineView{free, cpu}, requeued, other, j))
	if work := startOf(p, j.ID); work == nil || work.Machine != free.ID || startOf(p, portable.ID) != nil {
		t.Errorf("the older job took back the host it yielded: %+v", p.Starts)
	}
	unrelated := requeued
	unrelated.YieldTo = "another-job"
	p = planChecked(t, snapshot([]contract.MachineView{free, cpu}, unrelated, other, j))
	if st := startOf(p, portable.ID); st == nil || st.Machine != free.ID {
		t.Errorf("an unrelated stop changed the rank order: %+v", p.Starts)
	}
	// A fresh reading can leave enough room for both, or the waiter
	// can be blocked independently. In either case use the free cores.
	roomy := node("gpu", 12, 64, card{"cuda:0", "cuda", 24})
	p = planChecked(t, snapshot([]contract.MachineView{roomy, cpu}, requeued, other, j))
	if len(p.Starts) != 2 {
		t.Errorf("yield prevented concurrent starts: %+v", p.Starts)
	}
	blocked := j
	blocked.Refusals = contract.Refusals{outOfRAM(free)}
	p = planChecked(t, snapshot([]contract.MachineView{free, cpu}, requeued, other, blocked))
	if st := startOf(p, portable.ID); st == nil || st.Machine != free.ID {
		t.Errorf("a retry held usable room: %+v", p.Starts)
	}

	// The peer supports the backend, but its card cannot hold j. It can
	// take the portable CPU work, so the large card is still scarce.
	small := node("small", 8, 64, card{"cuda:0", "cuda", 4})
	p = planChecked(t, snapshot([]contract.MachineView{gpu, small}, portable, j))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != portable.ID || p.Stops[0].Cause != contract.StopYield {
		t.Errorf("the only large card stayed blocked: stops %+v, reason %+v", p.Stops, p.Reasons[j.ID])
	}
	j.Refusals = contract.Refusals{outOfRAM(small)}
	p = planChecked(t, snapshot([]contract.MachineView{gpu, small}, portable, j))
	if len(p.Stops) != 1 || p.Stops[0].Cause != contract.StopYield {
		t.Errorf("a retry made the undersized card look capable: %+v", p.Reasons[j.ID])
	}
	p = planChecked(t, snapshot([]contract.MachineView{free, small}, requeued, j))
	work, moved := startOf(p, j.ID), startOf(p, portable.ID)
	if work == nil || work.Machine != free.ID || moved == nil || moved.Machine != small.ID {
		t.Errorf("expected both machines to run after release: %+v", p.Starts)
	}

	// A matching platform alone is not a destination for the displaced job.
	for _, peer := range []contract.MachineView{node("few-cores", 4, 64), node("little-ram", 8, 4)} {
		p = planChecked(t, snapshot([]contract.MachineView{gpu, peer}, portable, j))
		if len(p.Stops) != 0 || p.Reasons[j.ID].Code != contract.ReasonWaitingForRoom {
			t.Errorf("moved work that cannot fit on %s: stops %+v, reason %+v", peer.ID, p.Stops, p.Reasons[j.ID])
		}
	}
}

// A disposable job on the only GPU host was stopped nine times in 22 minutes.
// Its peers were full, so it returned to that host each time and started over.
func TestScarceHostYieldPricesARestart(t *testing.T) {
	for _, c := range []struct {
		name           string
		ran, left      time.Duration
		peerBusy, move bool
	}{
		{"room elsewhere", time.Minute, 10 * time.Minute, false, true},
		{"no room elsewhere", time.Minute, 10 * time.Minute, true, false},
		{"more work lost than waiting saved", 10 * time.Minute, 5 * time.Minute, false, false},
	} {
		gpu, peer := node("gpu", 8, 64, card{"cuda:0", "cuda", 24}), node("peer", 8, 64)
		portable, busy := cpuJob("portable", 8, 8), cpuJob("busy", 8, 8)
		portable.Preemptible = true
		known(&portable, gpu.ID, 0, c.ran+c.left, 0, 1)
		known(&busy, peer.ID, 0, time.Hour, 0, 1)
		run(&gpu, &portable, t0.Add(-c.ran))
		jobs := []contract.JobView{portable}
		if c.peerBusy {
			run(&peer, &busy, t0.Add(-time.Minute))
			jobs = append(jobs, busy)
		}
		waiter := cardJob("waiter", "cuda", 1, 4, 8, 8)
		waiter.Queued = t0.Add(-time.Hour)
		p := planChecked(t, snapshot([]contract.MachineView{gpu, peer}, append(jobs, waiter)...))
		if moved := len(p.Stops) == 1 && p.Stops[0].Cause == contract.StopYield; moved != c.move || len(p.Stops) > 1 {
			t.Errorf("%s: stops %+v", c.name, p.Stops)
		}
	}
}

func TestScarceHostYieldLeavesSpareCardUsable(t *testing.T) {
	a := node("scarce", 16, 64, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	peer := node("peer", 16, 64, card{"cuda:0", "cuda", 24})
	older := cardJob("older", "cuda", 1, 2, 4, 8)
	older.Queued, older.Resumable = t0.Add(-3*time.Hour), true
	other := cardJob("other", "cuda", 1, 2, 4, 8)
	other.Queued, other.Resumable = t0.Add(-2*time.Hour), true
	waiter := cardJob("waiter", "cuda", 1, 2, 4, 20)
	waiter.PinDevice, waiter.Allowed = "cuda:0", []string{a.ID}
	busy := cardJob("busy", "cuda", 1, 2, 4, 24)
	other.Project, busy.Project = "other", "other"
	known(&older, a.ID, 0, contract.Unknown, contract.Unknown, 1)

	run(&a, &older, t0.Add(-time.Hour), "cuda:0")
	run(&a, &other, t0.Add(-time.Hour), "cuda:0")
	for i := range a.Running {
		a.Running[i].LastSave = t0.Add(-time.Minute)
	}
	run(&peer, &busy, t0.Add(-time.Hour), "cuda:0")
	before := snapshot([]contract.MachineView{a, peer}, older, other, busy, waiter)
	before.Policy.Limits = map[string]int{waiter.Project: 2}
	p := planChecked(t, before)
	if len(p.Stops) != 2 {
		t.Fatalf("expected a yield for each holder of the pinned card: %+v", p)
	}
	for _, stop := range p.Stops {
		if stop.Cause != contract.StopYield || stop.For != waiter.ID {
			t.Fatalf("want scarce yield for %s, got %+v", waiter.ID, stop)
		}
	}

	// Only one holder has released. Packing would put it back on the
	// occupied card, but the waiter needs that card once the other exits.
	a = node(a.ID, 16, 64, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	older.State, older.Running = contract.StateQueued, nil
	older.YieldTo = waiter.ID
	run(&a, &other, t0.Add(-time.Hour), "cuda:0")
	other.State, other.Running.Stopping, other.Running.ReleaseBy = contract.StateStopping, true, t0.Add(time.Minute)
	a.Running[0] = *other.Running
	after := snapshot([]contract.MachineView{a, peer}, older, other, busy, waiter)
	after.Policy = before.Policy
	p = planChecked(t, after)
	start := startOf(p, older.ID)
	if start == nil || start.Machine != a.ID || len(start.Devices) != 1 || start.Devices[0] != "cuda:1" {
		t.Fatalf("idle sibling card should run the yielded job during the other stop: starts %+v, reasons %+v", p.Starts, p.Reasons)
	}
	if !slices.ContainsFunc(p.Fences, func(f contract.Fence) bool {
		return f.Head == waiter.ID && f.Pool == waiter.PinDevice
	}) {
		t.Fatalf("waiter lost its pinned card: %+v", p.Fences)
	}

	// With a bystander using one project slot, even the sibling card
	// would take the waiter's last slot while the other holder exits.
	bystander := cpuJob("bystander", 1, 2)
	run(&peer, &bystander, t0.Add(-time.Second))
	after.Machines[1] = peer
	after.Jobs = append(after.Jobs, bystander)
	p = planChecked(t, after)
	if start := startOf(p, older.ID); start != nil || p.Reasons[waiter.ID].Code != contract.ReasonReleasing {
		t.Fatalf("returning job took the waiter's project slot: start=%+v waiter=%+v", start, p.Reasons[waiter.ID])
	}
}

func TestYieldPreservesSharedSlotsAcrossMachines(t *testing.T) {
	gpu := node("gpu", 8, 64, card{"cuda:0", "cuda", 24})
	peer := node("peer", 8, 64)
	waiter := cardJob("waiter", "cuda", 1, 4, 8, 8)
	older := cpuJob("older", 8, 8)
	older.Queued, older.YieldTo = t0.Add(-2*time.Hour), waiter.ID
	older.Group, waiter.Group = "pieces", "pieces"
	older.GroupLimit, waiter.GroupLimit = 1, 1
	p := planChecked(t, snapshot([]contract.MachineView{gpu, peer}, older, waiter))
	if startOf(p, older.ID) != nil || startOf(p, waiter.ID) == nil {
		t.Fatalf("returning job took the waiter's group slot on a peer: %+v", p.Starts)
	}
}

// Production room-making (memory v2 R2): release lower tiers on one host
// only when releasing them makes production fit; otherwise wait for
// production and stop nothing.
func TestProductionMakesRoom(t *testing.T) {
	m := node("a", 32, 64)
	a, b := cpuJob("a", 4, 30), cpuJob("b", 4, 30)
	run(&m, &a, t0.Add(-2*time.Hour))
	run(&m, &b, t0.Add(-time.Hour))
	prod := cpuJob("prod", 4, 50)
	prod.Class = "production"
	p := planChecked(t, snapshot([]contract.MachineView{m}, a, b, prod))
	if len(p.Stops) != 2 || p.Stops[0].Ref.Job != "b" || p.Stops[0].Cause != contract.StopPreempt {
		t.Fatalf("stops %+v, want b then a", p.Stops)
	}
	if r := p.Reasons["prod"]; r.Code != contract.ReasonReleasing {
		t.Fatalf("reason %+v", r)
	}
	m = node("a", 32, 64)
	other, low := cpuJob("other", 4, 40), cpuJob("low", 4, 20)
	other.Class = "production"
	run(&m, &other, t0.Add(-time.Hour))
	run(&m, &low, t0.Add(-time.Hour))
	p = planChecked(t, snapshot([]contract.MachineView{m}, other, low, prod))
	if len(p.Stops) != 0 || p.Reasons["prod"].Code != contract.ReasonWaitingForRoom {
		t.Fatalf("stops %+v reason %+v", p.Stops, p.Reasons["prod"])
	}
}

// Rank is a hard order: a lower-ranked job never takes room a higher-ranked
// one can use, and the idle ledger names the code that leaves a slot
// idle.
func TestRankOrderAndIdleLedger(t *testing.T) {
	m := node("a", 4, 32)
	low, high := cpuJob("low", 4, 4), cpuJob("high", 4, 4)
	high.Priority = "urgent"
	low.Queued = t0.Add(-48 * time.Hour)
	p := planChecked(t, snapshot([]contract.MachineView{m}, low, high))
	if p.Ranked[0] != "high" || startOf(p, "high") == nil || startOf(p, "low") != nil {
		t.Fatalf("ranked %v starts %+v", p.Ranked, p.Starts)
	}
	limited := cpuJob("limited", 2, 4)
	limited.Project = "q"
	s := snapshot([]contract.MachineView{node("a", 4, 32)}, limited)
	s.Policy.Limits = map[string]int{"q": 0}
	p = planChecked(t, s)
	if r := p.Reasons["limited"]; r.Code != contract.ReasonProjectLimit || r.Owner != contract.OwnerOperator {
		t.Fatalf("reason %+v", r)
	}
	if len(p.Idle) != 1 || p.Idle[0].Code != contract.ReasonProjectLimit || !p.Idle[0].Legitimate {
		t.Fatalf("idle %+v", p.Idle)
	}
}

// CPU work keeps off card machines when nothing else decides, and
// a personal machine lends only while its owner's switch is on.
func TestTieOrderAndLending(t *testing.T) {
	j := cpuJob("j", 2, 4)
	p := planChecked(t, snapshot([]contract.MachineView{node("a", 8, 32, card{"cuda:0", "cuda", 24}), node("b", 8, 32)}, j))
	if s := startOf(p, "j"); s == nil || s.Machine != "b" || s.Why != "tie: least scarce machine" {
		t.Fatalf("start %+v", s)
	}
	laptop := node("a", 8, 32)
	laptop.Inventory.Chassis, laptop.Lending = "laptop", false
	p = planChecked(t, snapshot([]contract.MachineView{laptop}, j))
	if r := p.Reasons["j"]; r.Code != contract.ReasonOwnerBusy || r.Owner != contract.OwnerOperator {
		t.Fatalf("reason %+v", r)
	}
}

// R4 moves one attempt on short RAM, lowest tier first.
func TestMemoryStopTakesLowestTier(t *testing.T) {
	m := node("a", 16, 64)
	prod, exp := cpuJob("prod", 4, 32), cpuJob("exp", 4, 32)
	prod.Class = "production"
	run(&m, &prod, t0.Add(-time.Hour))
	run(&m, &exp, t0.Add(-2*time.Hour))
	m.Sample.Pools[0].FreeBytes, m.Sample.Pools[0].ReserveBytes = 4*gb, 4*gb
	p := planChecked(t, snapshot([]contract.MachineView{m}, prod, exp))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != "exp" || p.Stops[0].Cause != contract.StopMemory {
		t.Fatalf("stops %+v", p.Stops)
	}
	next := cpuJob("next", 1, 1)
	m.Sample.MemoryStale = true
	p = planChecked(t, snapshot([]contract.MachineView{m}, prod, exp, next))
	if r := p.Reasons["next"]; len(p.Starts) != 0 || len(p.Stops) != 0 || len(p.Idle) != 0 ||
		r.Code != contract.ReasonMemoryReading || !strings.Contains(r.Next, "memory reading") {
		t.Fatalf("stale RAM must wait for a sample without acting on it: %+v", p)
	}
	m.Sample.MemoryStale = false
	m.Running[0].Stopping = true
	if p := planChecked(t, snapshot([]contract.MachineView{m}, prod, exp)); len(p.Stops) != 0 {
		t.Fatalf("queue moved another attempt while an existing stop was draining: %+v", p.Stops)
	}
	m.Running[0].Stopping = false
	m.Sample.Pools[0].FreeBytes, m.Sample.Pools[0].Pressure = 20*gb, true
	if p := planChecked(t, snapshot([]contract.MachineView{m}, prod, exp)); len(p.Stops) != 0 {
		t.Fatalf("OS pressure above the reserve stopped an attempt: %+v", p.Stops)
	}
	m.Sample.Pools[0].FreeBytes = 4 * gb
	m.Running[1].Launching = true
	if p := planChecked(t, snapshot([]contract.MachineView{m}, prod, exp, next)); len(p.Starts) != 0 ||
		len(p.Stops) != 1 || p.Stops[0].Ref.Job != "prod" || p.Reasons["next"].Code != contract.ReasonWaitingForRoom {
		t.Fatalf("short RAM must wait to start work and move only a started attempt: %+v", p)
	}
	full := node("b", 16, 64, card{"cuda:0", "cuda", 24})
	whole := cardJob("whole", "cuda", 1, 4, 8, 24)
	run(&full, &whole, t0.Add(-time.Hour), "cuda:0") // the card reads 0 free
	if p := planChecked(t, snapshot([]contract.MachineView{full}, whole)); len(p.Stops) != 0 {
		t.Fatalf("a full card was stopped: %+v", p.Stops)
	}
}

// Check is not vacuous: each broken invariant in a hand-made plan is caught.
func TestCheckCatchesBrokenPlans(t *testing.T) {
	m := node("a", 8, 32)
	exp := cpuJob("exp", 4, 8)
	run(&m, &exp, t0.Add(-time.Hour))
	prodRun := cpuJob("prodrun", 2, 4)
	prodRun.Class = "production"
	run(&m, &prodRun, t0.Add(-time.Hour))
	high, low := cpuJob("high", 2, 4), cpuJob("low", 2, 4)
	high.Queued = t0.Add(-2 * time.Hour)
	open := snapshot([]contract.MachineView{m}, exp, prodRun, high, low)
	limited := snapshot([]contract.MachineView{m}, exp, prodRun, high, low)
	limited.Policy.Limits = map[string]int{"p": 0} // jobs wait while a slot has room
	for _, c := range []struct {
		name   string
		s      contract.Snapshot
		mutate func(*contract.Plan)
	}{
		{"nothing", open, func(*contract.Plan) {}},
		{"missing reason", open, func(p *contract.Plan) { delete(p.Reasons, "low") }},
		{"scoped cant_run", open, func(p *contract.Plan) {
			p.Reasons["low"] = contract.Reason{Code: contract.ReasonCantRunAnywhere, Owner: contract.OwnerYou, Clears: "x", Next: "y", Machine: "a"}
		}},
		{"overcommit", open, func(p *contract.Plan) {
			p.Starts = append(p.Starts, contract.Start{Job: "low", Machine: "a", Expected: map[string]uint64{"ram": 31 * gb}, Cores: 1})
		}},
		{"lower rank first", open, func(p *contract.Plan) {
			p.Starts = []contract.Start{{Job: "low", Machine: "a", Expected: map[string]uint64{"ram": 4 * gb}, Cores: 2}}
			p.Reasons["high"] = p.Reasons["low"]
		}},
		{"production stopped for experiment", open, func(p *contract.Plan) {
			p.Stops = append(p.Stops, contract.Stop{Ref: contract.AttemptRef{Job: "prodrun", Attempt: 1}, Cause: contract.StopRank, For: "low"})
		}},
		{"idle slot dropped", limited, func(p *contract.Plan) { p.Idle = nil }},
		{"unknown job started", limited, func(p *contract.Plan) {
			p.Starts = append(p.Starts, contract.Start{Job: "unknown", Machine: "a", Expected: map[string]uint64{"ram": gb}, Cores: 1})
		}},
		{"running job started", limited, func(p *contract.Plan) {
			p.Starts = append(p.Starts, contract.Start{Job: "exp", Machine: "a", Expected: map[string]uint64{"ram": gb}, Cores: 1})
		}},
	} {
		p := New().Plan(c.s)
		c.mutate(&p)
		if errs := Check(c.s, p); (len(errs) == 0) != (c.name == "nothing") {
			t.Errorf("%s: %v", c.name, errs)
		}
	}
}

func TestUnsharedParentPlacement(t *testing.T) {
	ordinary := node("a", 8, 32)
	ordinary.Sample.Pools[0].ReserveBytes = 4 * gb
	ordinary.Sample.Pools[0].FreeBytes = 20 * gb
	active := cpuJob("active", 2, 8)
	run(&ordinary, &active, t0.Add(-time.Minute))
	gpu := node("b", 12, 64, card{"cuda:0", "cuda", 24})
	gpu.Prewarm = true
	gpu.SetupPermits = 3 // Compare the original RAM decision with setup room available.
	cold := cardJob("cold", "cuda", 1, 2, 8, 12)
	cold.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "image"}
	s := snapshot([]contract.MachineView{ordinary, gpu}, active, cold, cpuJob("fits", 2, 8), cpuJob("larger", 4, 12), cpuJob("waiting", 8, 48))
	p := planChecked(t, s)
	if len(p.Starts) != 2 || p.Starts[0].Job != "fits" || p.Starts[0].Machine != ordinary.ID || p.Starts[0].AfterPrewarm != "" ||
		p.Starts[1].Job != "larger" || p.Starts[1].Machine != gpu.ID || p.Starts[1].AfterPrewarm != "image" ||
		p.Reasons["waiting"].Code != contract.ReasonWaitingForRoom || p.Openings["waiting"] != nil {
		t.Fatalf("starts %v, waiting %v, openings %v", p.Starts, p.Reasons["waiting"], p.Openings)
	}
}

func TestInteractiveRAMReserve(t *testing.T) {
	m := node("shared", 16, 64)
	m.Role, m.Inventory.Role, m.Inventory.SliceCores = "interactive", "interactive", 3
	ram := &m.Sample.Pools[0]
	ram.ReserveBytes, ram.InteractiveReserveBytes, ram.SliceBytes = gb, 8*gb, 4*gb
	large := cpuJob("large", 1, 5)
	if p := planChecked(t, snapshot([]contract.MachineView{m}, large)); len(p.Starts) != 0 || p.Reasons[large.ID].Code != contract.ReasonCantRunAnywhere {
		t.Fatalf("oversized job on a shared host: %+v", p)
	}
	m.BuildRAM = 4 * gb
	if p := planChecked(t, snapshot([]contract.MachineView{m}, cpuJob("waiting", 1, 1))); len(p.Starts) != 0 {
		t.Fatalf("reserved the builder's RAM twice: %+v", p)
	}
	m.BuildRAM = 0
	resident := cpuJob("resident", 1, 2)
	run(&m, &resident, t0.Add(-time.Minute))
	ram.FreeBytes = 7 * gb
	m.Sample.Attempts[0].HighWater = map[string]uint64{"ram": 3 * gb}
	if p := planChecked(t, snapshot([]contract.MachineView{m}, resident, cpuJob("waiting", 1, 1))); len(p.Starts)+len(p.Stops) != 0 {
		t.Fatalf("owner burst should only block admission: %+v", p)
	}
}

// A shared interactive host lends at most its CPU slice, however many cores
// it has idle (r6.77's measured allowance, carried at cutover).
func TestInteractiveHostLendsOnlyItsSlice(t *testing.T) {
	m := node("shared", 16, 64)
	m.Role, m.Inventory.Role, m.Inventory.SliceCores = "interactive", "interactive", 3
	big := cpuJob("big", 4, 2)
	p := planChecked(t, snapshot([]contract.MachineView{m}, big))
	if r := p.Reasons[big.ID]; len(p.Starts) != 0 || r.Code != contract.ReasonCantRunAnywhere || !strings.Contains(r.Detail, "cores") {
		t.Fatalf("a 4-core job cannot fit a 3-core slice: %+v", p)
	}
	if s := startOf(planChecked(t, snapshot([]contract.MachineView{m}, cpuJob("small", 2, 2))), "small"); s == nil {
		t.Fatal("a job within the slice did not start")
	}
	busy := cpuJob("busy", 1, 2)
	run(&m, &busy, t0.Add(-time.Minute))
	within := cpuJob("within", 3, 2)
	p = planChecked(t, snapshot([]contract.MachineView{m}, busy, within))
	if r := p.Reasons[within.ID]; len(p.Starts) != 0 || r.Code != contract.ReasonWaitingForRoom {
		t.Fatalf("a job that fits the full slice should wait for release: %+v", p)
	}
	// An admitted job can outgrow the slice as its actual use is learned.
	within.Estimates = map[contract.RouteKey]contract.Estimate{
		{Machine: m.ID}: {Cores: 3.5, PeakHost: 2 * gb},
	}
	p = planChecked(t, snapshot([]contract.MachineView{m}, busy, within))
	if r := p.Reasons[within.ID]; r.Code != contract.ReasonCantRunAnywhere {
		t.Fatalf("releasing the busy core cannot supply 3.5 cores: %+v", r)
	}
}

func mac(id string, cpus int, ramGiB uint64) contract.MachineView {
	m := node(id, cpus, ramGiB)
	m.Inventory.Kind = contract.MachineKind{OS: "darwin", Arch: "arm64", Platforms: []string{"cpu", "metal"}, MemoryLayout: "unified"}
	m.Inventory.Devices = []contract.Device{{ID: "metal:0", Platform: "metal", Unified: true}}
	return m
}

func metalJob(id string, cores int, ramGiB uint64) contract.JobView {
	j := cardJob(id, "metal", 1, cores, ramGiB, 0)
	j.Variants[0].Target.OS, j.Variants[0].Target.Arch = "darwin", "arm64"
	return j
}

// On a unified machine: a production head due to take the Metal
// device whole when its same-tier holder ends keeps that device. Ordinary
// Metal work of unknown duration with RAM and cores to spare does not start
// beside the holder on it.
func TestHeadKeepsTheUnifiedDeviceItIsDueToGet(t *testing.T) {
	m := mac("mac", 16, 64)
	holder := metalJob("holder", 2, 8)
	holder.Class = "production"
	known(&holder, "mac", 0, time.Hour, time.Minute, 1)
	run(&m, &holder, t0.Add(-50*time.Minute), "metal:0")
	head := metalJob("head", 2, 8)
	head.Class = "production"
	head.Variants[0].Exclusive = true
	known(&head, "mac", 0, time.Hour, time.Minute, 1)
	low := metalJob("low", 2, 8)
	p := planChecked(t, snapshot([]contract.MachineView{m}, holder, head, low))
	if r := p.Reasons["head"]; r.Code != contract.ReasonWaitingForRoom || p.Openings[head.ID] == nil || !r.By.Equal(t0.Add(m.Allowance)) {
		t.Fatalf("head %+v", r)
	}
	if s := startOf(p, "low"); s != nil {
		t.Fatalf("low started on the device the head is due to get: %+v", s)
	}
	if r := p.Reasons["low"]; r.Code != contract.ReasonBehindHigher {
		t.Fatalf("low %+v", r)
	}
	// CPU work that leaves the head its device, RAM and cores still starts.
	cpu := cpuJob("cpu", 2, 8)
	cpu.Variants[0].Target.OS, cpu.Variants[0].Target.Arch = "darwin", "arm64"
	if s := startOf(planChecked(t, snapshot([]contract.MachineView{m}, holder, head, cpu)), "cpu"); s == nil {
		t.Fatal("CPU work beside the head's device did not start")
	}
}

// Lower-ranked work picks the card the waiting head can't use: a head
// pinned to a shared cuda:0 keeps its room there, and the lower job starts
// on cuda:1 rather than waiting behind it.
func TestLowerWorkLeavesAPinnedHeadItsCard(t *testing.T) {
	m := node("a", 32, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	busy := cardJob("busy", "cuda", 1, 2, 8, 10)
	busy.Class = "deadline"
	known(&busy, "a", 0, time.Hour, time.Minute, 1)
	run(&m, &busy, t0.Add(-50*time.Minute), "cuda:0")
	head := cardJob("head", "cuda", 1, 2, 8, 20)
	head.Class, head.PinDevice = "deadline", "cuda:0"
	known(&head, "a", 0, time.Hour, time.Minute, 1)
	low := cardJob("low", "cuda", 1, 2, 8, 8)
	known(&low, "a", 0, contract.Unknown, contract.Unknown, 1) // measured card peak, unknown duration
	p := planChecked(t, snapshot([]contract.MachineView{m}, busy, head, low))
	if r := p.Reasons["head"]; r.Code != contract.ReasonWaitingForRoom {
		t.Fatalf("head %+v", r)
	}
	if s := startOf(p, "low"); s == nil || s.Devices[0] != "cuda:1" {
		t.Fatalf("low %+v, want a start on cuda:1 (%+v)", s, p.Reasons["low"])
	}
}

// Making room on one card stops only work on that card. Production
// that can use only cuda:0 stops the lower-tier job there and leaves the
// newer one on cuda:1, which stop order would otherwise take first.
func TestMakingRoomStopsOnlyWorkTheBeneficiaryCanUse(t *testing.T) {
	m := node("a", 32, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	on0, on1 := cardJob("on0", "cuda", 1, 2, 8, 20), cardJob("on1", "cuda", 1, 2, 8, 20)
	run(&m, &on0, t0.Add(-2*time.Hour), "cuda:0")
	run(&m, &on1, t0.Add(-time.Hour), "cuda:1")
	prod := cardJob("prod", "cuda", 1, 2, 8, 20)
	prod.Class, prod.PinDevice = "production", "cuda:0"
	p := planChecked(t, snapshot([]contract.MachineView{m}, on0, on1, prod))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != "on0" || p.Stops[0].Cause != contract.StopPreempt {
		t.Fatalf("stops %+v, want only on0", p.Stops)
	}
	if r := p.Reasons["prod"]; r.Code != contract.ReasonReleasing {
		t.Fatalf("reason %+v", r)
	}
}

func TestUnconfirmedCustodyKeepsItsCardWithoutFencingRelease(t *testing.T) {
	m := node("a", 32, 128, card{"xpu:0", "xpu", 32}, card{"xpu:1", "xpu", 32})
	m.Allowance = 15 * time.Second
	m.Running = append(m.Running, contract.RunningAttempt{
		Ref: contract.AttemptRef{Job: "previous", Attempt: 2}, Machine: m.ID,
		Devices: []string{"xpu:0"}, Whole: true, Expected: map[string]uint64{"ram": 4 * gb},
		Stopping: true, Inactive: true, UnconfirmedCustody: true,
	})
	other := cardJob("other", "xpu", 1, 2, 8, 20)
	run(&m, &other, t0.Add(-time.Hour), "xpu:1")
	head := cardJob("head", "xpu", 1, 2, 8, 20)
	head.Class, head.PinDevice = "production", "xpu:0"
	s := snapshot([]contract.MachineView{m}, other, head)
	for _, age := range []time.Duration{0, 30 * time.Minute} {
		s.Now = t0.Add(age)
		p := planChecked(t, s)
		r := p.Reasons[head.ID]
		if r.Code != contract.ReasonCustodyUnconfirmed || r.Owner != contract.OwnerOperator || r.By != nil ||
			r.Machine != m.ID || !strings.Contains(r.Detail, "previous/2") ||
			len(p.Fences) != 0 || len(p.Starts) != 0 || len(p.Stops) != 0 {
			t.Fatalf("after %s: reason %+v, starts %+v, stops %+v, fences %+v", age, r, p.Starts, p.Stops, p.Fences)
		}
	}
	head.PinDevice = ""
	p := planChecked(t, snapshot([]contract.MachineView{m}, other, head))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != other.ID || p.Stops[0].For != head.ID ||
		p.Reasons[head.ID].Code != contract.ReasonReleasing || len(p.Starts) != 0 {
		t.Fatalf("production should reclaim the other card: stops %+v, reasons %+v, starts %+v", p.Stops, p.Reasons, p.Starts)
	}
	m.Running = m.Running[1:]
	head.PinDevice = "xpu:0"
	p = planChecked(t, snapshot([]contract.MachineView{m}, other, head))
	if st := startOf(p, head.ID); st == nil || !slices.Equal(st.Devices, []string{"xpu:0"}) || len(p.Stops) != 0 {
		t.Fatalf("start after exact release: %+v, stops %+v", st, p.Stops)
	}
}

func TestProductionPlansAroundOverdueXPUStop(t *testing.T) {
	m := node("a", 32, 128, card{"xpu:0", "xpu", 32}, card{"xpu:1", "xpu", 32})
	m.Allowance = 15 * time.Second
	hung := cardJob("hung", "xpu", 1, 2, 8, 20)
	run(&m, &hung, t0.Add(-time.Hour), "xpu:0")
	hung.State = contract.StateStopping
	hung.Running.Stopping, hung.Running.ReleaseBy = true, t0.Add(2*m.Allowance)
	m.Running[0] = *hung.Running
	other := cardJob("other", "xpu", 1, 2, 8, 20)
	run(&m, &other, t0.Add(-time.Hour), "xpu:1")
	prod := cardJob("prod", "xpu", 1, 2, 8, 20)
	prod.Class = "production"
	s := snapshot([]contract.MachineView{m}, hung, other, prod)
	releaseBy := t0.Add(2 * m.Allowance)

	s.Now = releaseBy.Add(-time.Nanosecond)
	p := planChecked(t, s)
	if r := p.Reasons[prod.ID]; r.Code != contract.ReasonReleasing || r.By == nil || !r.By.Equal(releaseBy) || len(p.Stops) != 0 || len(p.Starts) != 0 {
		t.Fatalf("before the forecast: reason %+v, starts %+v, stops %+v", r, p.Starts, p.Stops)
	}

	s.Now = releaseBy
	p = planChecked(t, s)
	if len(p.Starts) != 0 || len(p.Stops) != 1 || p.Stops[0].Ref != other.Running.Ref ||
		p.Stops[0].Cause != contract.StopPreempt || p.Stops[0].For != prod.ID {
		t.Fatalf("at forecast expiry: starts %+v, stops %+v, reason %+v", p.Starts, p.Stops, p.Reasons[prod.ID])
	}
	if !slices.ContainsFunc(p.Fences, func(f contract.Fence) bool { return f.Head == prod.ID && f.Pool == "xpu:1" }) {
		t.Fatalf("production should fence the other card: %+v", p.Fences)
	}
}

func TestProductionTakesIdleRouteDespiteOverdueXPUStop(t *testing.T) {
	fast := node("fast", 32, 128, card{"xpu:0", "xpu", 32})
	fast.Allowance = 15 * time.Second
	idle := node("idle", 32, 128, card{"xpu:0", "xpu", 32})
	hung := cardJob("hung", "xpu", 1, 2, 8, 20)
	known(&hung, fast.ID, 0, time.Hour, time.Minute, 1)
	run(&fast, &hung, t0.Add(-time.Hour), "xpu:0")
	hung.State = contract.StateStopping
	hung.Running.Stopping, hung.Running.ReleaseBy = true, t0.Add(2*fast.Allowance)
	fast.Running[0] = *hung.Running
	prod := cardJob("prod", "xpu", 1, 2, 8, 20)
	prod.Class = "production"
	known(&prod, fast.ID, 0, time.Minute, time.Second, 1)
	known(&prod, idle.ID, 0, time.Hour, time.Minute, 1)
	s := snapshot([]contract.MachineView{fast, idle}, hung, prod)
	s.Now = t0.Add(16 * time.Minute)
	p := planChecked(t, s)
	if st := startOf(p, prod.ID); st == nil || st.Machine != idle.ID || len(p.Stops) != 0 {
		t.Fatalf("want start on idle route: start %+v, stops %+v, reason %+v", st, p.Stops, p.Reasons[prod.ID])
	}
}

func TestProductionReplacesOneHolderAtATimeForShardedRoute(t *testing.T) {
	m := node("a", 32, 128, card{"xpu:0", "xpu", 24}, card{"xpu:1", "xpu", 24}, card{"xpu:2", "xpu", 24}, card{"xpu:3", "xpu", 24})
	m.Allowance = 3 * time.Second
	stalled := cardJob("stalled", "xpu", 2, 2, 8, 20)
	stalled.Variants[0].Shardable = true
	run(&m, &stalled, t0.Add(-time.Hour), "xpu:0", "xpu:1")
	stalled.State = contract.StateStopping
	stalled.Running.Stopping, stalled.Running.ReleaseBy = true, t0.Add(-time.Minute)
	m.Running[0] = *stalled.Running
	a, b := cardJob("a", "xpu", 1, 2, 8, 20), cardJob("b", "xpu", 1, 2, 8, 20)
	run(&m, &a, t0.Add(-time.Hour), "xpu:2")
	run(&m, &b, t0.Add(-time.Hour), "xpu:3")
	prod := cardJob("prod", "xpu", 2, 2, 8, 40)
	prod.Class, prod.Variants[0].Shardable = "production", true
	s := snapshot([]contract.MachineView{m}, stalled, a, b, prod)
	p := planChecked(t, s)
	if len(p.Stops) != 1 || !p.Stops[0].Replacement || p.Stops[0].For != prod.ID || len(p.Starts) != 0 {
		t.Fatalf("sharded replacement should begin with one stop: stops %+v, starts %+v", p.Stops, p.Starts)
	}
}

func TestProductionReplacesOverdueInteractiveStopOnAnotherHost(t *testing.T) {
	original := node("a", 32, 128, card{"xpu:0", "xpu", 24})
	other := node("b", 32, 128, card{"xpu:0", "xpu", 24})
	original.Allowance, other.Allowance = 3*time.Second, 3*time.Second
	server := cardJob("server", "xpu", 1, 2, 8, 20)
	server.Class = "interactive"
	run(&original, &server, t0.Add(-time.Hour), "xpu:0")
	server.State = contract.StateStopping
	server.Running.Stopping, server.Running.ReleaseBy = true, t0.Add(-time.Minute)
	original.Running[0] = *server.Running
	batch := cardJob("batch", "xpu", 1, 2, 8, 20)
	run(&other, &batch, t0.Add(-time.Hour), "xpu:0")
	prod := cardJob("prod", "xpu", 1, 2, 8, 20)
	prod.Class = "production"
	p := planChecked(t, snapshot([]contract.MachineView{original, other}, server, batch, prod))
	if len(p.Stops) != 1 || p.Stops[0].Ref != batch.Running.Ref || !p.Stops[0].Replacement {
		t.Fatalf("another host should supply a replacement for the overdue stop: %+v", p.Stops)
	}
}

// Making room picks the fewest stops across every card the
// beneficiary can use. Two measured 8 GiB holders share cuda:0 and one
// measured 16 GiB holder is on cuda:1; a 20 GiB production job can use
// either card. Stop order takes the newer cuda:0 pair first, but stopping
// the one cuda:1 holder is enough.
func TestMakingRoomStopsTheFewestAcrossCards(t *testing.T) {
	m := node("a", 32, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	a0, b0, c1 := cardJob("a0", "cuda", 1, 2, 8, 8), cardJob("b0", "cuda", 1, 2, 8, 8), cardJob("c1", "cuda", 1, 2, 8, 16)
	for _, j := range []*contract.JobView{&a0, &b0, &c1} {
		known(j, "a", 0, time.Hour, time.Minute, 1)
	}
	run(&m, &c1, t0.Add(-2*time.Hour), "cuda:1")
	run(&m, &a0, t0.Add(-time.Hour), "cuda:0")
	run(&m, &b0, t0.Add(-time.Hour+time.Minute), "cuda:0")
	prod := cardJob("prod", "cuda", 1, 2, 8, 20)
	prod.Class = "production"
	known(&prod, "a", 0, time.Hour, time.Minute, 1)
	p := planChecked(t, snapshot([]contract.MachineView{m}, a0, b0, c1, prod))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != "c1" || p.Stops[0].Cause != contract.StopPreempt {
		t.Fatalf("stops %+v, want only c1", p.Stops)
	}
	if r := p.Reasons["prod"]; r.Code != contract.ReasonReleasing {
		t.Fatalf("reason %+v", r)
	}
}

// The fewest stops within one card too. On one 24 GiB
// card, experiment holders use 4, 4 and 12 GiB, and a 12 GiB production job
// needs 8 GiB freed. Stop order takes the newer 4 GiB pair first, but
// stopping the 12 GiB holder alone is enough.
func TestMakingRoomStopsTheFewestOnOneCard(t *testing.T) {
	m := node("a", 32, 128, card{"cuda:0", "cuda", 24})
	a, b, c := cardJob("a", "cuda", 1, 2, 8, 4), cardJob("b", "cuda", 1, 2, 8, 4), cardJob("c", "cuda", 1, 2, 8, 12)
	for _, j := range []*contract.JobView{&a, &b, &c} {
		known(j, "a", 0, time.Hour, time.Minute, 1)
	}
	run(&m, &c, t0.Add(-2*time.Hour), "cuda:0")
	run(&m, &a, t0.Add(-time.Hour), "cuda:0")
	run(&m, &b, t0.Add(-time.Hour+time.Minute), "cuda:0")
	prod := cardJob("prod", "cuda", 1, 2, 8, 12)
	prod.Class = "production"
	known(&prod, "a", 0, time.Hour, time.Minute, 1)
	p := planChecked(t, snapshot([]contract.MachineView{m}, a, b, c, prod))
	if len(p.Stops) != 1 || p.Stops[0].Ref.Job != "c" || p.Stops[0].Cause != contract.StopPreempt {
		t.Fatalf("stops %+v, want only c", p.Stops)
	}
	if r := p.Reasons["prod"]; r.Code != contract.ReasonReleasing {
		t.Fatalf("reason %+v", r)
	}
}

// Protect a higher tier even if a cheaper move is available.
func TestMakingRoomAcrossMachines(t *testing.T) {
	for _, tc := range []struct {
		name, priority, want string
		age, setup           time.Duration
		launching            bool
	}{
		{"protect higher priority", "normal", "second", time.Second, time.Minute, false},
		{"protect longer unsaved run", "low", "second", time.Hour, 0, false},
		{"reverse ages", "low", "first", time.Second, 0, false},
		{"prefer cheaper move", "low", "first", time.Hour, time.Minute, false},
		{"staging is not execution", "low", "first", time.Hour, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := node("a", 8, 64), node("b", 8, 64)
			first, second, head := cpuJob("first", 8, 4), cpuJob("second", 8, 4), cpuJob("head", 8, 4)
			first.Priority, second.Priority, head.Priority = tc.priority, "low", "urgent"
			first.Preemptible, second.Preemptible = true, true
			second.Estimates = map[contract.RouteKey]contract.Estimate{{Machine: a.ID}: {Setup: tc.setup}}
			run(&a, &first, t0.Add(-tc.age))
			run(&b, &second, t0.Add(-time.Minute))
			a.Running[0].Launching, first.Running.Launching = tc.launching, tc.launching
			p := planChecked(t, snapshot([]contract.MachineView{a, b}, first, second, head))
			if len(p.Starts) != 0 || len(p.Stops) != 1 || p.Stops[0].Ref.Job != tc.want || p.Stops[0].Cause != contract.StopRank {
				t.Fatalf("wanted only %s to yield, stops %+v starts %+v", tc.want, p.Stops, p.Starts)
			}
		})
	}
}

func TestReclaimDuringWorkerResample(t *testing.T) {
	gpu := card{"xpu:0", "xpu", 24}
	a, b := node("a", 8, 64, gpu), node("b", 8, 64, gpu)
	a.Allowance, b.Allowance = 3*time.Second, 3*time.Second
	job := func(id string) contract.JobView { return cardJob(id, "xpu", 1, 2, 4, 16) }
	first, other, head := job("first"), job("other"), job("head")
	first.Priority, head.Priority = "low", "urgent"
	first.Preemptible, other.Preemptible = true, true
	run(&a, &first, t0.Add(-time.Minute), "xpu:0")
	run(&b, &other, t0.Add(-time.Hour), "xpu:0")
	first.State = contract.StateStopping
	first.Running.Stopping, first.Running.StopFor = true, head.ID
	first.Running.ReleaseBy = t0.Add(2 * a.Allowance)
	a.Running[0] = *first.Running
	a.Sample.MemoryStale = true
	s := snapshot([]contract.MachineView{a, b}, first, other, head)
	if p := planChecked(t, s); len(p.Stops)+len(p.Starts) != 0 || p.Reasons[head.ID].Code != contract.ReasonMemoryReading {
		t.Fatalf("one stale report interrupted a second host: %+v %+v", p.Stops, p.Reasons)
	}
	disk := s
	disk.Machines = slices.Clone(s.Machines)
	disk.Machines[0].Sample.MemoryStale, disk.Machines[0].Sample.DiskStale = false, true
	if p := planChecked(t, disk); len(p.Stops)+len(p.Starts) != 0 || p.Reasons[head.ID].Machine != a.ID {
		t.Fatalf("one stale disk report interrupted a second host: %+v %+v", p.Stops, p.Reasons)
	}
	idle := s
	idle.Machines = append(slices.Clone(s.Machines), node("idle", 8, 64, gpu))
	if p := planChecked(t, idle); len(p.Stops) != 0 || len(p.Starts) != 1 || p.Starts[0].Machine != "idle" {
		t.Fatalf("idle room lost: %+v", p)
	}
	for _, change := range []func(*contract.Snapshot){
		func(s *contract.Snapshot) { s.Now = first.Running.ReleaseBy },
		func(s *contract.Snapshot) { s.Machines[0].Running[0].StopFor = "someone-else" },
		func(s *contract.Snapshot) { s.Machines[0].Off = "maintenance" },
		func(s *contract.Snapshot) { s.Machines[0].DevicesOff = map[string]string{"xpu:0": "maintenance"} },
		func(s *contract.Snapshot) { s.Jobs[2].StartBy = &first.Running.ReleaseBy },
	} {
		next := s
		next.Jobs = slices.Clone(s.Jobs)
		next.Machines = slices.Clone(s.Machines)
		next.Machines[0].Running = slices.Clone(a.Running)
		change(&next)
		if p := planChecked(t, next); len(p.Stops) != 1 || p.Stops[0].Ref.Job != other.ID {
			t.Fatalf("unavailable route delayed the head: %+v", p)
		}
	}
}

// Either card would fit after release. Keep the urgent job running.
func TestMakingRoomKeepsTierOrderAcrossCards(t *testing.T) {
	m := node("a", 32, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	a0, b0, d1 := cardJob("a0", "cuda", 1, 2, 8, 8), cardJob("b0", "cuda", 1, 2, 8, 8), cardJob("d1", "cuda", 1, 2, 8, 16)
	d1.Priority = "urgent"
	for _, j := range []*contract.JobView{&a0, &b0, &d1} {
		known(j, "a", 0, time.Hour, time.Minute, 1)
	}
	run(&m, &a0, t0.Add(-2*time.Hour), "cuda:0")
	run(&m, &b0, t0.Add(-2*time.Hour+time.Minute), "cuda:0")
	run(&m, &d1, t0.Add(-time.Hour), "cuda:1")
	prod := cardJob("prod", "cuda", 1, 2, 8, 20)
	prod.Class = "production"
	known(&prod, "a", 0, time.Hour, time.Minute, 1)
	p := planChecked(t, snapshot([]contract.MachineView{m}, a0, b0, d1, prod))
	stopped := map[string]bool{}
	for _, s := range p.Stops {
		stopped[s.Ref.Job] = true
	}
	if len(p.Stops) != 2 || !stopped["a0"] || !stopped["b0"] {
		t.Fatalf("stops %+v, want a0 and b0", p.Stops)
	}
	if r := p.Reasons["prod"]; r.Code != contract.ReasonReleasing {
		t.Fatalf("reason %+v", r)
	}
}

// Production shares a card a lower-tier attempt uses with
// room to spare, and the grant is one the worker launches. Neither attempt
// asks for exclusive device access, so SharesDevice admits it beside the
// holder. A holder that explicitly holds the card whole (exclusive: device)
// is stopped instead of shared.
func TestSharedCardGrantIsOneTheWorkerLaunches(t *testing.T) {
	for _, holderWhole := range []bool{false, true} {
		m := node("a", 32, 128, card{"cuda:0", "cuda", 24})
		low := cardJob("low", "cuda", 1, 2, 8, 8)
		if holderWhole {
			low.Variants[0].Exclusive = true
		} else {
			known(&low, "a", 0, time.Hour, time.Minute, 1)
		}
		run(&m, &low, t0.Add(-10*time.Minute), "cuda:0")
		if m.Running[0].Whole != holderWhole {
			t.Fatalf("holder whole %v, want %v", m.Running[0].Whole, holderWhole)
		}
		prod := cardJob("prod", "cuda", 1, 2, 8, 8)
		prod.Class = "production"
		known(&prod, "a", 0, time.Hour, time.Minute, 1)
		p := planChecked(t, snapshot([]contract.MachineView{m}, low, prod))
		s := startOf(p, "prod")
		if holderWhole {
			if s != nil || len(p.Stops) != 1 || p.Stops[0].Ref.Job != "low" {
				t.Fatalf("beside a whole-card holder: start %+v, stops %+v", s, p.Stops)
			}
			continue
		}
		if s == nil || len(s.Devices) != 1 || s.Devices[0] != "cuda:0" || s.Whole || len(p.Stops) != 0 {
			t.Fatalf("start %+v, stops %+v, reason %+v", s, p.Stops, p.Reasons["prod"])
		}
		if !contract.SharesDevice(m.Running[0].Whole, s.Whole) {
			t.Fatal("the worker's rule refuses the planner's grant")
		}
	}
}

// Round-7 non-blocking 1: backfill tries every card before it waits.
// Both cards have 5 GiB free and both are candidates for the production
// head. On cuda:0 a production holder due to end frees the 8 GiB the head
// needs; the rest of cuda:1 is used outside Mycelium, so the head can never
// use it. A 4 GiB lower-ranked job of unknown duration starts on cuda:1 at
// once, and the head keeps cuda:0.
func TestBackfillTriesEveryCardBeforeWaiting(t *testing.T) {
	m := node("a", 32, 128, card{"cuda:0", "cuda", 24}, card{"cuda:1", "cuda", 24})
	for i, pl := range m.Sample.Pools {
		switch pl.Name {
		case "cuda:0":
			m.Sample.Pools[i].FreeBytes -= 14 * gb
		case "cuda:1":
			m.Sample.Pools[i].FreeBytes -= 19 * gb
		}
	}
	holder := cardJob("holder", "cuda", 1, 2, 4, 5)
	holder.Class = "production"
	known(&holder, "a", 0, time.Hour, time.Minute, 1)
	run(&m, &holder, t0.Add(-50*time.Minute), "cuda:0")
	head := cardJob("head", "cuda", 1, 2, 4, 8)
	head.Class = "production"
	known(&head, "a", 0, time.Hour, time.Minute, 1)
	low := cardJob("low", "cuda", 1, 2, 4, 4)
	known(&low, "a", 0, contract.Unknown, contract.Unknown, 1)
	p := planChecked(t, snapshot([]contract.MachineView{m}, holder, head, low))
	if r := p.Reasons["head"]; r.Code != contract.ReasonWaitingForRoom {
		t.Fatalf("head %+v", r)
	}
	if s := startOf(p, "low"); s == nil || len(s.Devices) != 1 || s.Devices[0] != "cuda:1" || len(p.Stops) != 0 {
		t.Fatalf("low %+v (%+v), stops %+v", s, p.Reasons["low"], p.Stops)
	}
}

// A head behind a fence on one host must still reserve the room it is
// waiting for on another. Backfill may use only the surplus there.
func TestFenceLeavesOtherRouteAvailableToNextHead(t *testing.T) {
	a, b := node("a", 8, 32), node("b", 8, 32)
	busyA, busyB := cpuJob("busy-a", 6, 4), cpuJob("busy-b", 6, 4)
	run(&a, &busyA, t0.Add(-time.Minute))
	run(&b, &busyB, t0.Add(-time.Minute))
	first := cpuJob("first", 8, 4)
	first.Allowed = []string{"a"}
	first.Queued = t0.Add(-3 * time.Hour)
	second := cpuJob("second", 7, 4)
	second.Queued = t0.Add(-2 * time.Hour)
	backfill := cpuJob("backfill", 1, 4)
	backfill.Allowed = []string{"b"}
	excess := cpuJob("excess", 1, 4)
	excess.Allowed = []string{"b"}
	excess.Queued = t0
	p := planChecked(t, snapshot([]contract.MachineView{a, b}, busyA, busyB, first, second, backfill, excess))
	if r := p.Reasons["second"]; r.Code != contract.ReasonWaitingForRoom || r.Machine != "b" {
		t.Errorf("second reason = %+v, want its own fence on b", r)
	}
	if s := startOf(p, "backfill"); s == nil || s.Machine != "b" {
		t.Errorf("surplus backfill = %+v, want a start on b", s)
	}
	if s := startOf(p, "excess"); s != nil {
		t.Errorf("backfill borrowed the second head's room: %+v", s)
	}
}

func TestIdleVariantAdviceUsesOnlyAvailableCompatibleRoom(t *testing.T) {
	a := node("cuda", 8, 64, card{"cuda:0", "cuda", 32})
	b := node("xpu", 8, 32, card{"xpu:0", "xpu", 16}, card{"xpu:1", "xpu", 16})
	offline := node("offline", 8, 32, card{"xpu:0", "xpu", 16})
	offline.Fresh = false
	busy := cardJob("busy", "cuda", 1, 1, 4, 28)
	run(&a, &busy, t0.Add(-time.Minute), "cuda:0")
	j := cardJob("j", "cuda", 1, 1, 4, 8)
	p := planChecked(t, snapshot([]contract.MachineView{a, b, offline}, busy, j))
	r := p.Reasons[j.ID]
	if r.Code != contract.ReasonWaitingForRoom || !slices.Contains(r.VariantAdvice, "1 machine has 2 idle xpu cards. Add and test a variant targeting xpu.") {
		t.Fatalf("wait with alternate backend: %+v", r)
	}
	var cards []string
	for _, slot := range p.Idle {
		if slot.Opportunity && !slot.Legitimate && slot.Code == missingVariant && slot.Slot != "cpu" {
			if slot.Machine != "xpu" {
				t.Fatalf("opportunity on unavailable machine: %+v", slot)
			}
			cards = append(cards, slot.Slot)
		}
	}
	if !slices.Equal(cards, []string{"xpu:0", "xpu:1"}) {
		t.Fatalf("idle XPU cards = %v", cards)
	}
	b.Sample.Disk[0].RoomBytes = 0
	j.Variants[0].MinScratch = gb
	p = planChecked(t, snapshot([]contract.MachineView{a, b, offline}, busy, j))
	if got := p.Reasons[j.ID].VariantAdvice; !slices.Contains(got, "1 machine has 2 idle xpu cards. Add and test a variant targeting xpu once its storage reservation has room.") {
		t.Fatalf("disk-floor advice: %v", got)
	}
	if slices.ContainsFunc(p.Idle, func(slot contract.IdleSlot) bool { return slot.Machine == b.ID && slot.Opportunity }) {
		t.Fatalf("unavailable disk-floor opportunity in idle ledger: %+v", p.Idle)
	}
	j.ResumeTargets = []contract.ExecutionTarget{j.Variants[0].Target}
	p = planChecked(t, snapshot([]contract.MachineView{a, b, offline}, busy, j))
	if got := p.Reasons[j.ID].VariantAdvice; len(got) != 0 {
		t.Fatalf("checkpoint vetoed the advertised routes: %v", got)
	}
}

func TestIdleAdviceDistinguishesJobPinAndMemoryFromPolicyAndLearning(t *testing.T) {
	a, b := node("a", 4, 32), node("b", 4, 16)
	a.Off = "maintenance"
	pinned := cpuJob("pinned", 2, 4)
	pinned.Allowed = []string{"a"}
	large := cpuJob("large", 2, 20)
	s := snapshot([]contract.MachineView{a, b}, pinned, large)
	p := planChecked(t, s)
	for id, code := range map[string]string{"pinned": restrictivePin, "large": declaredMemory} {
		if len(p.Reasons[id].VariantAdvice) != 1 {
			t.Errorf("%s lacks %s advice: %+v", id, code, p.Reasons[id])
		}
	}
	s.Policy.Allow = map[string][]string{"p": {"a"}}
	p = planChecked(t, s)
	if got := p.Reasons[pinned.ID].VariantAdvice; len(got) != 0 {
		t.Fatalf("relaxing job pin would not bypass policy: %v", got)
	}
	s.Policy.Allow = nil
	known(&large, "b", 0, time.Minute, time.Second, 1)
	e := large.Estimates[contract.RouteKey{Machine: "b"}]
	e.PeakHost = 20 * gb // even a learned peak equal to the declaration is learned
	large.Estimates[contract.RouteKey{Machine: "b"}] = e
	s.Jobs[1] = large
	p = planChecked(t, s)
	if got := p.Reasons[large.ID].VariantAdvice; len(got) != 0 {
		t.Fatalf("changing a declaration cannot shrink a learned peak: %v", got)
	}
}

func TestWindowsAndWSLSharePhysicalLimits(t *testing.T) {
	const dev = "cuda:GPU-test"
	m := node("dual", 8, 24, card{dev, "cuda", 16})
	m.Inventory.Devices[0].Guest = true
	guest := m.Inventory.Kind
	native := contract.MachineKind{OS: "windows", Arch: "amd64", Platforms: []string{"cpu"}, MemoryLayout: "discrete"}
	m.Inventory.Kind = native
	m.Inventory.Lanes = []contract.ExecutionLane{
		{Kind: guest, RAMPool: "wsl-ram", ExclusiveGPU: true, PlainCommands: true},
		{Kind: native, PlainCommands: true},
	}
	m.Sample.Pools = append(m.Sample.Pools, contract.Pool{Name: "wsl-ram", CapacityBytes: 12 * gb, FreeBytes: 12 * gb})
	win := cpuJob("a-native", 4, 13)
	win.Variants[0].Target.OS = "windows"
	linux := cardJob("b-linux", "cuda", 1, 2, 8, 4)
	nextGPU := cardJob("c-next-gpu", "cuda", 1, 1, 1, 1)
	for _, j := range []*contract.JobView{&linux, &nextGPU} {
		known(j, m.ID, 0, time.Minute, time.Second, 1)
	}
	p := planChecked(t, snapshot([]contract.MachineView{m}, win, linux, nextGPU))
	if a, b := startOf(p, win.ID), startOf(p, linux.ID); a == nil || b == nil || !b.Whole ||
		a.Expected["wsl-ram"] != 0 || b.Expected["wsl-ram"] != 8*gb || b.Expected[dev] != 16*gb ||
		startOf(p, nextGPU.ID) != nil {
		t.Fatalf("wanted native and one exclusive WSL GPU job: %+v", p.Starts)
	}
	delivery := NewDelivery(t0, contract.Policy{}, m, []contract.JobView{win, linux, nextGPU})
	for _, st := range p.Starts {
		if deficit, _ := delivery.Check(st); deficit != "" {
			t.Fatalf("delivery refused %s: %s", st.Job, deficit)
		}
	}
	m.Sample.Pools[2].FreeBytes = 8*gb - 1
	delivery = NewDelivery(t0, contract.Policy{}, m, []contract.JobView{linux})
	if deficit, _ := delivery.Check(*startOf(p, linux.ID)); !strings.HasPrefix(deficit, "guest memory:") {
		t.Fatalf("guest deficit: %q", deficit)
	}
	m.Sample.Pools[2].FreeBytes = 12 * gb
	wslCPU := cpuJob("d-wsl-cpu", 1, 8)
	p = planChecked(t, snapshot([]contract.MachineView{m}, win, linux, wslCPU))
	if a := startOf(p, wslCPU.ID); a != nil {
		t.Fatalf("WSL job overcommitted physical or guest RAM: %+v", a)
	}
	m.Sample.Pools[0].CapacityBytes, m.Sample.Pools[0].FreeBytes = 40*gb, 40*gb
	p = planChecked(t, snapshot([]contract.MachineView{m}, win, linux, wslCPU))
	if a := startOf(p, wslCPU.ID); a != nil {
		t.Fatalf("WSL job overcommitted guest RAM: %+v", a)
	}
	unsupported := cardJob("win-gpu", "cuda", 1, 1, 1, 1)
	unsupported.Variants[0].Target.OS = "windows"
	p = planChecked(t, snapshot([]contract.MachineView{m}, unsupported))
	if a := startOf(p, unsupported.ID); a != nil {
		t.Fatalf("advertised CUDA on the native lane: %+v", a)
	}
}

func TestScratchHoldRequestsWorkerReclamation(t *testing.T) {
	m := node("a", 8, 64)
	m.Sample.Disk[0].RoomBytes = 0
	j := cpuJob("j", 2, 4)
	j.Variants[0].MinScratch = 2 * gb
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if startOf(p, j.ID) != nil || p.DiskNeed[m.ID] != 2*gb {
		t.Fatalf("below the floor: starts %v, disk demand %v", p.Starts, p.DiskNeed)
	}

	m.Sample.Disk[0].RoomBytes = 2 * gb
	p = planChecked(t, snapshot([]contract.MachineView{m}, j))
	if startOf(p, j.ID) == nil || len(p.DiskNeed) != 0 {
		t.Fatalf("after reclamation: starts %v, disk demand %v", p.Starts, p.DiskNeed)
	}
}

func TestDarwinJobSlotsAreSharedByPlainAttemptsOnly(t *testing.T) {
	m := node("mac", 8, 32)
	m.Inventory.Kind.OS = "darwin"
	m.Inventory.Sandbox = []string{"seatbelt"}
	m.Inventory.DarwinJobSlots = 1

	a, b, sandboxed := cpuJob("a", 1, 1), cpuJob("b", 1, 1), cpuJob("sandboxed", 1, 1)
	for _, j := range []*contract.JobView{&a, &b, &sandboxed} {
		j.Variants[0].Target.OS = "darwin"
	}
	sandboxed.Variants[0].Isolation = "sandboxed"
	p := planChecked(t, snapshot([]contract.MachineView{m}, a, b, sandboxed))
	if startOf(p, a.ID) == nil || startOf(p, b.ID) != nil || startOf(p, sandboxed.ID) == nil {
		t.Fatalf("the fixed account pool should admit one plain job and the sandboxed job: %+v", p.Starts)
	}
	if reason := p.Reasons[b.ID]; !strings.Contains(reason.Detail, "job accounts are in use") ||
		reason.Owner != contract.OwnerMycelium || reason.By == nil {
		t.Fatalf("waiting job has wrong reason: %+v", reason)
	}
	if len(p.Capacity) != 0 {
		t.Fatalf("an occupied account needs no repair: %+v", p.Capacity)
	}

	run(&m, &a, t0.Add(-time.Minute))
	p = planChecked(t, snapshot([]contract.MachineView{m}, a, b, sandboxed))
	if startOf(p, b.ID) != nil || startOf(p, sandboxed.ID) == nil {
		t.Fatalf("the running attempt did not reserve its account: %+v", p.Starts)
	}
	m.Inventory.DarwinJobSlots = 2
	m.Sample.DarwinJobsUnavailable = []contract.AttemptRef{{}}
	p = planChecked(t, snapshot([]contract.MachineView{m}, a, b, sandboxed))
	if startOf(p, b.ID) != nil {
		t.Fatalf("a holder and a separately quarantined account should fill the pool: %+v", p.Starts)
	}
	m.Sample.DarwinJobsUnavailable = []contract.AttemptRef{m.Running[0].Ref}
	p = planChecked(t, snapshot([]contract.MachineView{m}, a, b, sandboxed))
	if startOf(p, b.ID) == nil || startOf(p, sandboxed.ID) == nil {
		t.Fatalf("a retiring holder should be counted once, leaving its sibling slot free: %+v", p.Starts)
	}

	m = node("mac", 8, 32)
	m.Inventory.Kind.OS = "darwin"
	m.Inventory.Sandbox = []string{"seatbelt"}
	m.Inventory.DarwinJobSlots, m.Sample.DarwinJobsUnavailable = 1, []contract.AttemptRef{{}}
	p = planChecked(t, snapshot([]contract.MachineView{m}, b, sandboxed))
	if startOf(p, b.ID) != nil || startOf(p, sandboxed.ID) == nil {
		t.Fatalf("a quarantined account should hold only the plain job: %+v", p.Starts)
	}
	if reason := p.Reasons[b.ID]; reason.Owner != contract.OwnerMycelium || !reason.By.Equal(t0.Add(m.Allowance)) || len(p.Capacity) != 0 {
		t.Fatalf("withheld without evidence: %+v, %+v", reason, p.Capacity)
	}
	retry := t0.Add(37 * time.Minute)
	m.Sample.DarwinRepair = contract.DarwinRepair{Operation: "delete", RetryAt: retry}
	p = planChecked(t, snapshot([]contract.MachineView{m}, b))
	if r := p.Reasons[b.ID]; r.Owner != contract.OwnerMycelium || !r.By.Equal(retry) || len(p.Capacity) != 0 {
		t.Fatalf("first failed repair: %+v, %+v", r, p.Capacity)
	}
	m.Sample.DarwinRepair.Repeated = true
	m.Sample.FreeCPUs = 0
	p = planChecked(t, snapshot([]contract.MachineView{m}, b))
	if len(p.Capacity) != 0 {
		t.Fatalf("repair alone cannot free CPU: %+v", p.Capacity)
	}
	m.Sample.FreeCPUs = 8
	p = planChecked(t, snapshot([]contract.MachineView{m}, b))
	if !strings.Contains(p.Reasons[b.ID].Detail, "account deletion failed") || !strings.Contains(p.Reasons[b.ID].Next, "privacy") ||
		p.Reasons[b.ID].Owner != contract.OwnerOperator || p.Reasons[b.ID].By != nil || len(p.Capacity) != 1 || p.Capacity[0].Action != p.Reasons[b.ID].Next {
		t.Fatalf("lost the retirement failure: %+v, %+v", p.Reasons[b.ID], p.Capacity)
	}
	m.Inventory.IsolatedEnvironmentBuilds, m.Prewarm = "ready", true
	b.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "ordinary", ImageKey: "isolated"}
	p = planChecked(t, snapshot([]contract.MachineView{m}, b))
	if buildOn(p, m.ID) == nil || p.Reasons[b.ID].Code != contract.ReasonDarwinJobCleanup {
		t.Fatalf("repair must allow preparation and keep the operator hold: %+v", p.Reasons[b.ID])
	}
	m.Ready = []string{"isolated"}
	m.Sample.DarwinRepair = contract.DarwinRepair{}
	m.Sample.DarwinJobsUnavailable = nil
	p = planChecked(t, snapshot([]contract.MachineView{m}, b, sandboxed))
	if startOf(p, b.ID) == nil {
		t.Fatalf("a repaired account should allow the waiting plain job: %+v", p.Starts)
	}
}

func TestExtensionPrewarmsBothNamedImagesBeforeGrant(t *testing.T) {
	m := node("worker", 8, 32)
	m.Prewarm = true
	m.Inventory.IsolatedEnvironmentBuilds = "ready"
	j := cpuJob("extension", 2, 4)
	j.Ephemeral = true
	v := &j.Variants[0]
	v.Extension = "extension-digest"
	v.Environment = &contract.EnvironmentRecipe{Key: "main-ordinary", ImageKey: "main-isolated"}
	v.SidecarEnvironments = []contract.EnvironmentRecipe{{Key: "sidecar-ordinary", ImageKey: "sidecar-isolated"}}
	// Legacy Ready entries must not satisfy the isolated environment.
	m.Ready = []string{"main-ordinary", "sidecar-ordinary"}
	for _, key := range []string{"main-isolated", "sidecar-isolated"} {
		p := planChecked(t, snapshot([]contract.MachineView{m}, j))
		if st, prep := startOf(p, j.ID), buildOn(p, m.ID); st != nil || prep == nil || prep.Key != key {
			t.Fatalf("want prewarm %q before grant, start=%+v prewarm=%+v", key, st, prep)
		}
		m.Ready = append(m.Ready, key)
	}
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if st := startOf(p, j.ID); st == nil || buildOn(p, m.ID) != nil {
		t.Fatalf("want a grant only after both images are ready, start=%+v prewarm=%+v", st, p.Builds)
	}
	m.Ready = slices.Delete(m.Ready, len(m.Ready)-1, len(m.Ready))
	p = planChecked(t, snapshot([]contract.MachineView{m}, j))
	if st, prep := startOf(p, j.ID), buildOn(p, m.ID); st != nil || prep == nil || prep.Key != "sidecar-isolated" {
		t.Fatalf("eviction must withdraw the grant, start=%+v prewarm=%+v", st, prep)
	}
}

func TestSourceRecipePrefersColdIsolatedWorker(t *testing.T) {
	legacy := node("legacy", 8, 32)
	capable := node("capable", 8, 32)
	capable.Inventory.IsolatedEnvironmentBuilds, capable.Prewarm = "ready", true
	j := cpuJob("source recipe", 2, 4)
	j.Ephemeral = true
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "ordinary", ImageKey: "isolated"}
	p := planChecked(t, snapshot([]contract.MachineView{legacy, capable}, j))
	if st, prep := startOf(p, j.ID), buildOn(p, capable.ID); st != nil || prep == nil || prep.Key != "isolated" {
		t.Fatalf("must request the isolated image first: start=%+v preparation=%+v", st, prep)
	}
	capable.Ready = []string{"isolated"}
	if st := startOf(planChecked(t, snapshot([]contract.MachineView{legacy, capable}, j)), j.ID); st == nil || st.Machine != capable.ID {
		t.Fatalf("must use the prepared image: %+v", st)
	}
	if st := startOf(planChecked(t, snapshot([]contract.MachineView{legacy}, j)), j.ID); st == nil || st.Machine != legacy.ID {
		t.Fatalf("standalone older worker should retain its ordinary route: %+v", st)
	}
	j.Variants[0].MinScratch = 2 * gb
	capable.Sample.Disk[0].RoomBytes = gb
	p = planChecked(t, snapshot([]contract.MachineView{legacy, capable}, j))
	if st := startOf(p, j.ID); st != nil || p.DiskNeed[capable.ID] != 2*gb {
		t.Fatalf("expected disk reclamation for the ready isolated image, start=%+v disk=%v", st, p.DiskNeed)
	}
}

// Replay the same paired reports against the fixed grant and the planner.
// The listed holder has materialized only part of its high-water charge.
func TestDeviceFloorAcrossGrantUpgrade(t *testing.T) {
	for _, layout := range []string{"unified", "discrete"} {
		t.Run(layout, func(t *testing.T) {
			m := node("a", 4, 32, card{"cuda:0", "cuda", 32})
			if layout == "unified" {
				m.Inventory.Kind.MemoryLayout = layout
				m.Inventory.Devices[0].Unified = true
				m.Sample.Pools = m.Sample.Pools[:1]
			}
			j := cardJob("next", "cuda", 1, 1, 1, 1)
			j.Variants[0].Exclusive = true
			known(&j, m.ID, 0, time.Minute, 0, 1)
			plan := func() *contract.Start {
				return startOf(planChecked(t, snapshot([]contract.MachineView{m}, j)), j.ID)
			}
			old := plan()
			if old == nil {
				t.Fatal("missing earlier grant")
			}
			j.Variants[0].MinDeviceBytes = 16 * gb
			deliver := func(st *contract.Start) string {
				why, _ := NewDelivery(t0, contract.Policy{}, m, []contract.JobView{j}).Check(*st)
				return why
			}
			if deliver(old) == "" {
				t.Errorf("underfunded first offer delivered: %+v", old)
			}
			next := plan()
			if next == nil || deliver(next) != "" || layout == "unified" && next.Expected["ram"] != 16*gb ||
				layout == "discrete" && next.WholePeaks["cuda:0"] != 16*gb {
				t.Errorf("minimum lost after replanning: %+v", next)
			}
		})
	}
}

func TestDeliveryDeficits(t *testing.T) {
	m := node("a", 4, 32, card{"cuda:0", "cuda", 16})
	busy := cardJob("busy", "cuda", 1, 2, 4, 4)
	run(&m, &busy, t0, "cuda:0")
	m.Sample.Attempts[0].HighWater = map[string]uint64{"ram": 6 * gb, "cuda:0": 6 * gb}
	m.Inventory.DarwinJobSlots = 2
	m.BuildRAM = gb
	j := cardJob("next", "cuda", 1, 2, 8, 8)
	j.Variants[0].MinScratch = gb
	s := snapshot([]contract.MachineView{m}, busy, j)
	st := startOf(planChecked(t, s), j.ID)
	if st == nil {
		t.Fatal("missing baseline start")
	}
	// A grant saved by an older queue may have reserved less than a
	// job-level minimum. The hardware can fit it, but the grant cannot.
	for _, floor := range []contract.Variant{{MinCPUCores: 3}, {MinHostBytes: 9 * gb}, {MinDeviceBytes: 9 * gb}} {
		updated := j
		updated.Variants = slices.Clone(j.Variants)
		v := &updated.Variants[0]
		v.MinCPUCores, v.MinHostBytes, v.MinDeviceBytes = floor.MinCPUCores, floor.MinHostBytes, floor.MinDeviceBytes
		if got, _ := NewDelivery(s.Now, s.Policy, m, []contract.JobView{busy, updated}).Check(*st); got == "" {
			t.Errorf("unfunded first offer for %+v", floor)
		}
	}
	for _, tc := range []struct {
		name   string
		change func(*contract.MachineView)
		want   string
	}{
		{"exact", func(m *contract.MachineView) {
			m.Sample.Pools[0].FreeBytes = 11 * gb
			m.Sample.Pools[1].FreeBytes = 10 * gb
		}, ""},
		{"builder", func(m *contract.MachineView) { m.Sample.Pools[0].FreeBytes = 11*gb - 1 }, "memory:"},
		{"card", func(m *contract.MachineView) { m.Sample.Pools[1].FreeBytes = 10*gb - 1 }, "needs capacity on 1 cuda card"},
		{"cores", func(m *contract.MachineView) { m.Sample.FreeCPUs = 1 }, "cores:"},
		{"slot", func(m *contract.MachineView) { m.Sample.DarwinJobsUnavailable = []contract.AttemptRef{{}} }, "plain macOS"},
		{"volume", func(m *contract.MachineView) {
			m.Sample.Disk = append(m.Sample.Disk, contract.DiskVolume{ID: "work", TotalBytes: 100 * gb, FreeBytes: 2*gb - 1, RoomBytes: gb - 1, LentBytes: 99 * gb})
		}, "room in the storage reservation"},
		{"exclusive", func(m *contract.MachineView) { m.Running[0].Whole = true }, "needs capacity on 1 cuda card"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report := m
			report.Sample.Pools = slices.Clone(m.Sample.Pools)
			report.Running = slices.Clone(m.Running)
			tc.change(&report)
			recorded := snapshot([]contract.MachineView{report}, busy, j)
			p := newPass(&recorded)
			r := p.routeNow(p.jobs[j.ID], 0, p.byID[m.ID])
			var want string
			switch {
			case r.block != nil:
				want = r.block.Detail
			case !r.fits:
				want = short(r)
			}
			got, _ := NewDelivery(recorded.Now, recorded.Policy, report, recorded.Jobs).Check(*st)
			if got != want || (got == "") != (tc.want == "") || !strings.HasPrefix(got, tc.want) {
				t.Fatalf("placement %q, delivery %q, want %q", want, got, tc.want)
			}
		})
	}
}

func TestTiePreservesLastFit(t *testing.T) {
	a := node("a", 4, 32)
	b := node("b", 4, 32, card{"cuda:0", "cuda", 16})
	flex := cpuJob("first", 2, 1)
	big := cpuJob("second", 4, 1)
	big.PinHost = "a"
	gpu := cardJob("third", "cuda", 1, 1, 1, 4)
	// Both hosts are someone's only opening. On b the card and a
	// core remain usable, while a would lose the four-core job.
	s := snapshot([]contract.MachineView{a, b}, flex, big, gpu)
	p := planChecked(t, s)
	if st := startOf(p, flex.ID); st == nil || st.Machine != "b" || len(p.Starts) != 3 {
		t.Fatalf("starts = %+v", p.Starts)
	}
	// Earlier charges can turn a previously flexible piece into a
	// sole fit. Duplicating a variant must not multiply its weight.

	big.PinHost = ""
	big.Variants = append(big.Variants, big.Variants[0])
	prior := cpuJob("before", 1, 1)
	prior.PinHost = "b"
	b.SetupPermits = 3
	s = snapshot([]contract.MachineView{a, b}, prior, flex, big, gpu)
	p = planChecked(t, s)
	if st := startOf(p, flex.ID); st == nil || st.Machine != "b" || len(p.Starts) != 4 {
		t.Fatalf("remaining routes = %+v", p.Starts)
	}
}

func TestPortAdviceReranksSharedSlots(t *testing.T) {
	m := node("peer", 4, 32, card{"xpu:0", "xpu", 16})
	m.SetupPermits = 1
	first := cardJob("piece-1", "cuda", 1, 1, 2, 8)
	first.Group, first.Entry, first.Resumable = "batch", "train", true
	second := first
	second.ID = "piece-2"
	s := snapshot([]contract.MachineView{m}, first, second)
	base := planChecked(t, s)
	advice := ComparePorts(s, New(), base)
	if advice == nil {
		t.Fatal("missing port comparison")
	}
	lines := advice("batch", nil)
	want := "linux/amd64/xpu via needs.platform could move the fleet from 0 to 1 jobs starting together"
	if strings.Count(strings.Join(lines, " "), want) != 1 || !strings.Contains(strings.Join(lines, " "), "restore compatibility") || !slices.Equal(lines, advice(first.ID, nil)) {
		t.Fatalf("shared port advice: %v", lines)
	}
	if len(s.Jobs[0].Variants) != 1 || len(planChecked(t, s).Starts) != 0 {
		t.Fatal("port changed live eligibility")
	}
	// An earlier port can displace work, even when the total is unchanged.
	first.Class = "production"
	peer := cardJob("peer", "xpu", 1, 1, 2, 8)
	s = snapshot([]contract.MachineView{m}, first, peer)
	got := strings.Join(ComparePorts(s, New(), planChecked(t, s))(first.ID, nil), " ")
	for _, want := range []string{"1 to 1 jobs starting together", "adds 1, displaces 0", "adds 0, displaces 1", "production parity"} {
		if !strings.Contains(got, want) {
			t.Fatalf("missing %s in %s", want, got)
		}
	}
	s.Policy.Allow = map[string][]string{"p": {"elsewhere"}}
	if got := strings.Join(ComparePorts(s, New(), planChecked(t, s))(first.ID, nil), " "); got != "" {
		t.Fatal(got)
	}
}

func TestRegistryWaitKeepsReceiptAndAllowsReadyPeer(t *testing.T) {
	m := node("first", 16, 128, card{"cuda:0", "cuda", 24})
	m.Prewarm = true
	m.Environments = map[string]contract.EnvironmentPreparation{
		"recipe": {State: contract.EnvironmentBuilding, PrepareID: "waiting", RegistryWait: true,
			Detail: "waiting for the package registry to recover"},
	}
	j := cardJob("j", "cuda", 1, 4, 16, 20)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe"}
	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	if buildOn(p, m.ID) == nil || p.Environments[j.ID].PrepareID != "waiting" ||
		!strings.Contains(p.Reasons[j.ID].Detail, "package registry") {
		t.Fatalf("registry wait dropped its live receipt or detail: %+v", p)
	}

	peer := node("healthy", 16, 128, card{"cuda:0", "cuda", 24})
	peer.Prewarm = true
	peer.Ready = []string{"recipe"}
	p = planChecked(t, snapshot([]contract.MachineView{m, peer}, j))
	if start := startOf(p, j.ID); buildOn(p, m.ID) != nil || start == nil || start.Machine != peer.ID {
		t.Fatalf("the registry wait blocked a ready peer: %+v", p)
	}
}

func TestOpaquePreparationFailureWaitsForWorkerRepair(t *testing.T) {
	m := node("broken", 16, 128, card{"cuda:0", "cuda", 24})
	m.Prewarm = true
	m.Environments = map[string]contract.EnvironmentPreparation{
		"recipe": {State: contract.EnvironmentFailed, PrepareID: "failed",
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
				DetailCode: contract.BuildDiagnosticInstaller, Reason: "the installer exited unsuccessfully"}},
	}
	j := cardJob("j", "cuda", 1, 4, 16, 20)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe"}

	p := planChecked(t, snapshot([]contract.MachineView{m}, j))
	reason := p.Reasons[j.ID]
	if buildOn(p, m.ID) != nil || reason.Code != contract.ReasonLaunchFailure || reason.Owner != contract.OwnerOperator ||
		!strings.Contains(reason.Detail, "Last completed step: started the installer") {
		t.Fatalf("expected the last successful step without another offer: %+v", p)
	}

	peer := node("healthy", 16, 128, card{"cuda:0", "cuda", 24})
	peer.Prewarm = true
	p = planChecked(t, snapshot([]contract.MachineView{m, peer}, j))
	if buildOn(p, m.ID) != nil || buildOn(p, peer.ID) != j.Variants[0].Environment {
		t.Fatalf("the failed host blocked the healthy peer: %+v", p.Builds)
	}

	m.Environments = nil // a fresh worker session has no failed preparation
	p = planChecked(t, snapshot([]contract.MachineView{m}, j))
	if buildOn(p, m.ID) != j.Variants[0].Environment {
		t.Fatalf("the new session did not make the recipe eligible: %+v", p.Builds)
	}
}

func TestProductionParityOnConcreteKind(t *testing.T) {
	m := node("a", 8, 32, card{"cuda:0", "cuda", 16})
	j := cardJob("render", "cuda", 1, 1, 1, 4)
	j.Class = "production"
	j.Variants[0].Target.Arch = ""
	s := snapshot([]contract.MachineView{m}, j)
	s.Jobs[0].ParityKinds = []string{"linux,x86,cuda"}
	st := startOf(planChecked(t, s), j.ID)
	if st == nil {
		t.Fatal("approved execution kind did not start")
	}
	for _, kinds := range [][]string{{}, {"linux/arm64/cuda", "cpu"}} {
		s.Jobs[0].ParityKinds = kinds
		p := planChecked(t, s)
		r := p.Reasons[j.ID]
		if len(p.Starts) != 0 || r.Code != contract.ReasonParityRequired || r.Owner != contract.OwnerYou ||
			!strings.Contains(r.Detail, "linux/amd64/cuda") || !strings.Contains(r.Next, "myce parity add") {
			t.Fatalf("missing production approval: %+v", r)
		}
		if why, _ := NewDelivery(t0, s.Policy, m, s.Jobs).Check(*st); why != contract.ReasonParityRequired {
			t.Fatalf("withdrawn approval before first delivery: %q", why)
		}
	}
	peer := node("b", 8, 32, card{"cuda:0", "cuda", 16})
	peer.Inventory.Kind.Arch = "arm64"
	peer.Off = "maintenance"
	s.Machines = append(s.Machines, peer)
	if r := planChecked(t, s).Reasons[j.ID]; r.Code != contract.ReasonMachineOff || r.Machine != peer.ID {
		t.Fatalf("approval request hid maintenance on approved machine: %+v", r)
	}
	s.Machines[1].Off = ""
	if st := startOf(planChecked(t, s), j.ID); st == nil || st.Machine != peer.ID {
		t.Fatalf("expected start on approved peer, got %+v", st)
	}
}

func TestCardMaintenanceRecovery(t *testing.T) {
	m := node("worker", 8, 32, card{"cuda:0", "cuda", 16})
	j := cardJob("render", "cuda", 1, 1, 1, 4)
	s := snapshot([]contract.MachineView{m}, j)
	host := &s.Machines[0]
	host.DevicesOff = map[string]string{"cuda:0": "maintenance"}
	r := planChecked(t, s).Reasons[j.ID]
	if r.Code != contract.ReasonMachineOff || r.Next != "myce host on worker cuda:0" {
		t.Errorf("card maintenance recovery: %+v", r)
	}
	host.Off = "" // What whole-host on clears.
	if st := startOf(planChecked(t, s), j.ID); st != nil {
		t.Fatal("whole-host on unexpectedly cleared card maintenance")
	}
	delete(host.DevicesOff, "cuda:0") // What device on clears.
	if st := startOf(planChecked(t, s), j.ID); st == nil {
		t.Fatal("job did not start after clearing device maintenance")
	}

	host.Inventory.Devices[0].Fault = "driver_unavailable"
	r = planChecked(t, s).Reasons[j.ID]
	if !strings.Contains(r.Next, "repair") || strings.Contains(r.Next, "myce host on") {
		t.Errorf("worker quarantine recovery: %+v", r)
	}
	host.Inventory.Devices[0].Fault = ""
	if st := startOf(planChecked(t, s), j.ID); st == nil {
		t.Fatal("job did not start after a healthy inventory report")
	}
}

func TestFailedQualificationOnShardSet(t *testing.T) {
	m := node("a", 8, 32, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16}, card{"cuda:2", "cuda", 16})
	j := cardJob("shards", "cuda", 1, 1, 1, 24)
	j.Variants[0].Extension = strings.Repeat("a", 64)
	j.Variants[0].Shardable = true
	s := snapshot([]contract.MachineView{m}, j)
	first := startOf(planChecked(t, s), j.ID)
	if first == nil || !slices.Equal(first.Devices, []string{"cuda:0", "cuda:1"}) {
		t.Fatalf("baseline: %+v", first)
	}
	checked := j.Variants[0]
	checked.Cards = 2
	key := contract.FailedKey(checked) + "/"
	s.Machines[0].Ready = []string{key + `["cuda:0","cuda:1"]`}
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*first); why != contract.CauseQualificationFailed {
		t.Fatalf("stale offer: %q", why)
	}
	s.Machines[0].Ready = append(s.Machines[0].Ready, key+`["cuda:0","cuda:2"]`)
	if st := startOf(planChecked(t, s), j.ID); st == nil || !slices.Equal(st.Devices, []string{"cuda:1", "cuda:2"}) {
		t.Fatalf("remaining pair: %+v", st)
	}
	s.Machines[0].Ready = append(s.Machines[0].Ready, key+`["cuda:1","cuda:2"]`)
	if got := planChecked(t, s).Reasons[j.ID]; got.Code != contract.ReasonCantRunAnywhere || !strings.Contains(got.Detail, "qualification") {
		t.Fatalf("all pairs failed: %+v", got)
	}
	s.Jobs[0].Recheck = true
	if st := startOf(planChecked(t, s), j.ID); st == nil {
		t.Fatal("explicit recheck blocked")
	}
}

func TestExtensionDeviceHold(t *testing.T) {
	m := node("a", 8, 32, card{"cuda:0", "cuda", 16}, card{"cuda:1", "cuda", 16})
	t.Run("resident requires an identifiable card", func(t *testing.T) {
		host := m
		host.Inventory.ResidentStages = true
		host.Inventory.Devices = slices.Clone(m.Inventory.Devices)
		host.Inventory.Devices[0].Identity = ""
		host.Inventory.Devices[1].Identity = "right"
		for i := range host.Inventory.Devices {
			host.Inventory.Devices[i].Fingerprint = "model"
		}
		job := cardJob("resident", "cuda", 1, 1, 1, 4)
		job.ResidentStage = true
		job.PinDevice = "cuda:0"
		s := snapshot([]contract.MachineView{host}, job)
		if st := startOf(planChecked(t, s), job.ID); st != nil {
			t.Fatalf("offered unidentified device: %+v", st)
		}
		s.Jobs[0].PinDevice = ""
		if st := startOf(planChecked(t, s), job.ID); st == nil || !slices.Equal(st.Devices, []string{"cuda:1"}) {
			t.Fatalf("missed identified sibling: %+v", st)
		}
	})
	m.Inventory.Devices[0].Identity = "left"
	m.Inventory.Devices[1].Identity = "right"
	digest := strings.Repeat("a", 64)
	j := cardJob("retry", "cuda", 1, 1, 1, 4)
	j.Variants[0].Extension = digest
	j.PinDevice = "cuda:0"
	s := snapshot([]contract.MachineView{m}, j)
	st := startOf(planChecked(t, s), j.ID)
	if st == nil {
		t.Fatal("missing baseline start")
	}
	s.Machines[0].Ready = []string{contract.FailedKey(j.Variants[0]) + "/cuda:0"}
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*st); why != contract.CauseQualificationFailed {
		t.Fatalf("failed check after planning: %q", why)
	}
	s.Jobs[0].PinDevice = ""
	if next := startOf(planChecked(t, s), j.ID); next == nil || !slices.Equal(next.Devices, []string{"cuda:1"}) {
		t.Fatalf("failed check blocked healthy sibling: %+v", next)
	}
	s.Machines[0].Ready = nil
	s.Jobs[0].PinDevice = "cuda:0"
	s.Policy.ExtensionDeviceHolds = []contract.ExtensionDeviceHold{{Machine: m.ID, Identity: "left", Digest: digest}}
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*st); why != contract.ReasonExtensionDeviceHold {
		t.Fatalf("stale first offer: %q", why)
	}
	if r := planChecked(t, s).Reasons[j.ID]; r.Code != contract.ReasonExtensionDeviceHold || !strings.Contains(r.Next, "policy") {
		t.Fatalf("pinned retry: %+v", r)
	}
	s.Jobs[0].PinDevice = ""
	if next := startOf(planChecked(t, s), j.ID); next == nil || !slices.Equal(next.Devices, []string{"cuda:1"}) {
		t.Fatalf("sibling: %+v", next)
	}
	busy := cardJob("active", "cuda", 1, 1, 1, 4)
	busy.Variants[0].Extension = digest
	run(&m, &busy, t0, "cuda:0")
	other := cardJob("other", "cuda", 1, 1, 1, 4)
	other.Variants[0].Extension = strings.Repeat("b", 64)
	other.PinDevice = "cuda:0"
	mixed := snapshot([]contract.MachineView{m}, busy, other)
	mixed.Policy = s.Policy
	pl := planChecked(t, mixed)
	if len(pl.Stops) != 0 || startOf(pl, other.ID) == nil {
		t.Fatalf("unrelated digest or active custody affected: %+v", pl)
	}
	window := &s.Policy.ExtensionDeviceHolds[0]
	window.QualificationOnly = true
	s.Jobs[0].PinDevice = "cuda:0"
	s.Jobs[0].Variants[0].Exclusive = true
	if st := startOf(planChecked(t, s), j.ID); st != nil {
		t.Fatalf("ordinary exclusive job entered qualification window: %+v", st)
	}
	s.Jobs[0].Recheck = true
	st = startOf(planChecked(t, s), j.ID)
	if st == nil || !st.Whole || !slices.Equal(st.Devices, []string{"cuda:0"}) {
		t.Fatalf("reserved check: %+v", st)
	}
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*st); why != "" {
		t.Fatalf("reserved check refused: %s", why)
	}
	s.Machines[0].Holds = contract.HostHolds{{ID: "reserved", Until: t0.Add(time.Hour), Reason: "release"}}
	if p := planChecked(t, s); len(p.Starts) != 0 || p.Reasons[j.ID].Code != contract.ReasonMachineOff {
		t.Fatalf("extension check crossed host hold: %+v", p)
	}
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*st); why != contract.ReasonMachineOff {
		t.Fatal(why)
	}
	s.Machines[0].Holds = nil
	s.Jobs[0].CheckIdentity = "left"
	s.Machines[0].Inventory.Devices[0].Identity = "replacement"
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*st); why != contract.ReasonExtensionDeviceHold {
		t.Fatalf("remapped delivery: %s", why)
	}
	if next := startOf(planChecked(t, s), j.ID); next != nil {
		t.Fatalf("retry qualified a replacement: %+v", next)
	}
	s.Machines[0].Inventory.Devices[0].Identity = "left"
	s.Jobs[0].CheckIdentity = ""
	window.Digest = other.Variants[0].Extension
	if why, _ := NewDelivery(t0, s.Policy, s.Machines[0], s.Jobs).Check(*st); why != contract.ReasonExtensionDeviceHold {
		t.Fatalf("stale check admitted: %s", why)
	}
	window.Digest, window.QualificationOnly = digest, false
	s.Jobs[0].Recheck, s.Jobs[0].PinDevice = false, ""
	s.Jobs[0].Variants[0].Exclusive = false
	s.Machines[0].Inventory.Devices[0].Identity = "right"
	s.Machines[0].Inventory.Devices[1].Identity = "left"
	if next := startOf(planChecked(t, s), j.ID); next == nil || !slices.Equal(next.Devices, []string{"cuda:0"}) {
		t.Fatalf("renumbered: %+v", next)
	}
}

// Different environments are set up at once while each has a permit, a core
// and its disk. Two jobs that need the same one share its build.
func TestEnvironmentsBuildBesideEachOther(t *testing.T) {
	m := node("a", 8, 64, card{"cuda:0", "cuda", 24})
	m.Prewarm, m.SetupPermits = true, 8
	var jobs []contract.JobView
	for i, key := range []string{"one", "two", "two", "three"} {
		j := cardJob(fmt.Sprint("job-", i), "cuda", 1, 4, 16, 20)
		j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: key, StagingEstimate: 4 * gb}
		jobs = append(jobs, j)
	}
	m.Sample.Disk = []contract.DiskVolume{{ID: "v", StateRoot: true, CacheRoot: true, RoomBytes: 100 * gb, LentBytes: 100 * gb}}
	keys := func() (keys []string) {
		for _, b := range planChecked(t, snapshot([]contract.MachineView{m}, jobs...)).Builds[m.ID] {
			keys = append(keys, fmt.Sprint(b.Recipe.Key, len(b.Jobs)))
		}
		return keys
	}
	if got := keys(); !slices.Equal(got, []string{"one1", "two2", "three1"}) {
		t.Fatalf("builds %v", got)
	}
	m.Sample.Disk[0].RoomBytes = 9 * gb // two of the three
	if got := keys(); !slices.Equal(got, []string{"one1", "two2"}) {
		t.Fatalf("builds in 9 GB of disk: %v", got)
	}
	m.Sample.Disk[0].RoomBytes, m.Sample.FreeCPUs = 100*gb, 2
	if got := keys(); !slices.Equal(got, []string{"one1", "two2"}) {
		t.Fatalf("builds on two free cores: %v", got)
	}
	// Builds take the permits starts leave, never one a ready job needs.
	m.Sample.FreeCPUs, m.SetupPermits = 8, 2
	m.Environments = map[string]contract.EnvironmentPreparation{"one": {State: contract.EnvironmentBuilding}, "two": {State: contract.EnvironmentBuilding}}
	jobs = append(jobs, cpuJob("ready-1", 1, 1), cpuJob("ready-2", 1, 1))
	p := planChecked(t, snapshot([]contract.MachineView{m}, jobs...))
	if startOf(p, "ready-1") == nil || startOf(p, "ready-2") == nil || p.Build(m.ID, "three") != nil {
		t.Fatalf("starts %+v and builds %v in 2 permits", p.Starts, p.Builds[m.ID])
	}
}

// A waiting copy's environment was built twice: when the build on the machine
// with the open card stopped for a while, a second one began on a machine with
// no room for the copy (#3923).
func TestCopyWaitsForTheMachineWithRoomToBuild(t *testing.T) {
	open := node("open", 8, 64, card{"cuda:0", "cuda", 24})
	full := node("full", 8, 64, card{"cuda:0", "cuda", 24})
	open.Prewarm, full.Prewarm = true, true
	full.Running = []contract.RunningAttempt{{Ref: contract.AttemptRef{Job: "other", Attempt: 1}, Expected: map[string]uint64{"ram": 60 * gb}}}
	j := cardJob("copy", "cuda", 1, 4, 16, 20)
	j.Replica = true
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "image"}
	stopped := contract.EnvironmentPreparation{State: contract.EnvironmentFailed, Detail: "why it stopped",
		RetryRAM: &contract.BuildRAMWait{At: open.Sample.At, Room: 1 << 40}}
	open.Environments = map[string]contract.EnvironmentPreparation{"image": stopped}
	p := planChecked(t, snapshot([]contract.MachineView{open, full}, j))
	if e := p.Environments[j.ID]; len(p.Builds) != 0 || e.Machine != open.ID || e.Detail != stopped.Detail {
		t.Fatalf("while the build waits: %+v, %+v", e, p.Builds)
	}
	// Nor is a late report a reason to begin again elsewhere.
	open.Environments = map[string]contract.EnvironmentPreparation{"image": {State: contract.EnvironmentBuilding}}
	open.Sample.MemoryStale = true
	p = planChecked(t, snapshot([]contract.MachineView{open, full}, j))
	if e := p.Environments[j.ID]; len(p.Builds) != 0 || e.Machine != open.ID || e.State != contract.EnvironmentBuilding {
		t.Fatalf("while a report is due: %+v, %+v", e, p.Builds)
	}
	// Its owner taking it back is: nobody knows when that ends.
	lent := open
	lent.Lending, lent.Inventory.Chassis, lent.Sample.MemoryStale = false, "laptop", false
	other := node("other", 8, 64, card{"cuda:0", "cuda", 24})
	other.Prewarm = true
	if p := planChecked(t, snapshot([]contract.MachineView{lent, other}, j)); buildOn(p, other.ID) == nil {
		t.Fatalf("waited for a machine that is not lent: %+v", p.Environments[j.ID])
	}
	open.Environments, open.Sample.MemoryStale = nil, false
	if p := planChecked(t, snapshot([]contract.MachineView{open, full}, j)); buildOn(p, open.ID) == nil || buildOn(p, full.ID) != nil {
		t.Fatalf("the build did not resume where the copy fits: %+v", p.Builds)
	}
}

func outOfRAM(m contract.MachineView) contract.Refusal {
	r := m.Sample.OutOfRAM("allocation refused")
	r.Machine = m.ID
	return r
}
