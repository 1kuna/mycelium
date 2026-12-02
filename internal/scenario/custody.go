package scenario

import (
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"
)

// cardHost is a discrete-accelerator host whose cards report measured free memory.
const cardHost fleetRole = "card-host"

const cardGB = 8

func (f *scenarioFleet) joinCards(platform string, cards int) {
	f.joinCardsSized(platform, cards, cardGB)
}

func (f *scenarioFleet) joinCardsSized(platform string, cards int, cardGB float64) {
	f.t.Helper()
	id := string(cardHost)
	m := Machine{
		ID: id, HostID: id, Session: "session-" + id, GPU: platform, CPUIsolation: "select-none",
		Capabilities: []string{"native_isolation_landlock", localFilesProtocol, saveAndExitCapability,
			"pooled_memory_v1", "sampled_memory_pool_v1"},
		FreeMemoryGB: cardGB, HostMemoryMeasured: true, HostAvailableMemoryGB: 64, FreeHostMemoryGB: 64,
		CapabilityProfile: &CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 8,
			SystemMemoryBytes: 64 << 30, Accelerators: []AcceleratorProfile{{Type: platform, MemoryBytes: uint64(cardGB) << 30}}},
	}
	for i := range cards {
		n := strconv.Itoa(i)
		m.Devices = append(m.Devices, Device{ID: n, Platform: platform, Identity: "card-" + n, Fingerprint: "fixture", Selector: n,
			MemoryMode: "measured", TotalMemoryGB: cardGB, BudgetGB: cardGB, FreeMemoryGB: cardGB, Measured: true})
	}
	f.workers[cardHost] = m
	f.cards()
}

// cardUse is a running attempt and the card memory it holds on each of its cards.
type cardUse struct {
	job *Job
	gb  float64
}

// cards reports the card host with each running attempt's card and RAM use.
func (f *scenarioFleet) cards(uses ...cardUse) Reply { return f.cardsWith(nil, uses...) }

// cardsWith also reports a sampled card pool.
func (f *scenarioFleet) cardsWith(card *MemoryPool, uses ...cardUse) Reply {
	f.t.Helper()
	m := f.workers[cardHost]
	m.Devices = slices.Clone(m.Devices)
	c := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
	pool := MemoryPool{Name: "ram", CapacityGB: 64, FreeGB: gib(64 - float64(len(uses)))}
	for _, u := range uses {
		gb := u.gb
		for i := range c.Machine.Devices {
			if slices.Contains(u.job.AllocatedDevices, c.Machine.Devices[i].ID) {
				c.Machine.Devices[i].FreeMemoryGB = max(0, c.Machine.Devices[i].FreeMemoryGB-gb)
			}
		}
		c.Attempts = append(c.Attempts, AttemptReport{Execution: Execution{ID: u.job.ID, Attempt: u.job.Attempt}, Session: u.job.Session, Started: true,
			Memory: &CurrentHostMemory{SampleID: f.now().UnixNano(), NonreclaimableGB: 1, FootprintGB: gib(1), DeviceGB: &gb}})
		commitment, hold := 1.0, 0.0
		pool.Attempts = append(pool.Attempts, MemoryAttempt{ID: u.job.ID, Attempt: u.job.Attempt, FootprintGB: gib(1), HighWaterGB: 1, HoldGB: &hold, CommitmentGB: &commitment})
		pool.FootprintGB++
		pool.CommitmentGB++
	}
	pool.SlackGB = pool.FreeGB
	c.Machine.MemoryShadow = &MemoryReport{Pools: []MemoryPool{pool}, ReactionSeconds: 11}
	if card != nil {
		c.Machine.MemoryShadow.Pools = append(c.Machine.MemoryShadow.Pools, *card)
	}
	var reply Reply
	f.call("/api/workers/checkin", c, &reply)
	return reply
}

func cardJob(platform string, gb float64) Spec {
	s := scenarioAccelerator()
	s.Needs.Platform.Any = false
	s.Needs.Platform.Required = []string{platform}
	s.Needs.MemoryGB = gb
	return s
}

func (f *scenarioFleet) setPolicy(policy map[string]any) {
	f.t.Helper()
	var current struct {
		Revision uint64 `json:"revision"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		f.t.Fatal(err)
	}
	if err := f.client.Call(f.ctx, http.MethodPut, "/api/policy", map[string]any{"expected_revision": current.Revision, "policy": policy}, nil); err != nil {
		f.t.Fatal(err)
	}
}

func defaultTiers() []map[string]any {
	return []map[string]any{
		{"name": "production", "selectors": []string{"*/production"}},
		{"name": "other", "selectors": []string{"*/*"}},
	}
}

func (suite suite) custody(t *testing.T) {
	for _, platform := range []string{"cuda", "xpu"} {
		t.Run("a cold job holds its "+platform+" card until it is measured", func(t *testing.T) {
			f := suite.newScenarioFleet(t)
			f.joinCards(platform, 1)
			a := f.submit(cardJob(platform, 0))
			f.advance(time.Second)
			b := f.submit(cardJob(platform, 0))
			reply := f.cards()
			if jobs := offered(reply); len(jobs) != 1 || jobs[0].ID != a.ID {
				t.Fatalf("cold work did not take the card one at a time: %d offers", len(jobs))
			}
			holder := f.launchOffer(cardHost, a.ID, reply)
			f.noOffers(f.cards(cardUse{holder, 0.5}), "second cold job on a held card")
			f.succeed(holder, cardHost)
			f.launchOffer(cardHost, b.ID, f.cards())
		})
	}

	t.Run("a job on two cards keeps both from a single-card joiner", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		holderID := f.submit(cardJob("xpu", 1.5*cardGB)).ID
		holder := f.launchOffer(cardHost, holderID, f.cards())
		if len(holder.AllocatedDevices) != 2 {
			t.Fatalf("a job larger than one card got %v", holder.AllocatedDevices)
		}
		f.advance(time.Second)
		joiner := f.submit(cardJob("xpu", cardGB/2))
		f.noOffers(f.cards(cardUse{holder, cardGB / 2}), "single-card joiner beside a two-card holder")
		f.succeed(holder, cardHost)
		f.launchOffer(cardHost, joiner.ID, f.cards())
	})

	t.Run("a quarantined card takes no work", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		m := f.workers[cardHost]
		m.Devices[0].Reason, m.Devices[0].FreeMemoryGB = "device_fault_xe", 0
		f.workers[cardHost] = m
		id := f.submit(cardJob("xpu", 0)).ID
		j := f.launchOffer(cardHost, id, f.cards())
		if !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("work was placed on %v beside a quarantined card", j.AllocatedDevices)
		}
		f.advance(time.Second)
		f.submit(cardJob("xpu", 1.5*cardGB))
		f.noOffers(f.cards(cardUse{j, 1}), "a two-card job with one card quarantined")
	})

	for _, tc := range []struct {
		name       string
		used, free float64
		stop       bool
	}{
		{name: "a measured card attempt inside its expectation keeps running", used: 9, free: 7},
		{name: "a card below its reserve stops its attempt", used: 9, free: -1, stop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := suite.newScenarioFleet(t)
			f.joinCardsSized("xpu", 1, 32)
			s := cardJob("xpu", 0)
			first := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
			f.advance(time.Minute)
			done := scenarioResult(first)
			done.Success, done.OutputRefs = true, FileManifest{"result.txt": f.upload("result\n")}
			done.MemoryPeak = &MemoryPeak{HostGB: 1, Learned: &LearnedPeak{RAM: PoolPeak{PeakGB: 1, Complete: true}, Card: PoolPeak{PeakGB: 25, Complete: true}}}
			f.call("/api/workers/complete", done, nil)
			j := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
			f.advance(time.Second)
			const keep = 6
			commitment, hold := max(25, tc.used), max(25, tc.used)-tc.used
			card := MemoryPool{Name: "card/0", CapacityGB: 32, KeepGB: keep, FreeGB: gib(tc.free), FootprintGB: tc.used, HeldGB: hold, CommitmentGB: commitment,
				Attempts: []MemoryAttempt{{ID: j.ID, Attempt: j.Attempt, ExpectedGB: 25, FootprintGB: gib(tc.used), HighWaterGB: tc.used, HoldGB: &hold, CommitmentGB: &commitment}}}
			reply := f.cardsWith(&card, cardUse{j, tc.used})
			if d := f.directive(reply, j); tc.stop != (d != nil && d.Stop) {
				t.Fatalf("stop = %v, want %v: %+v", d != nil && d.Stop, tc.stop, reply.Attempts)
			}
			want := "running"
			if tc.stop {
				want = "stopping"
			}
			f.expect(j.ID, want, cardHost)
		})
	}

	// A declared card size is a hint: with one card left, the job takes it.
	t.Run("a disabled card takes no work until enabled", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		path := "/api/hosts/" + string(cardHost) + "/devices/maintenance"
		revision := uint64(0)
		f.call(path, map[string]any{"action": "disable", "platform": "xpu", "identity": "card-0", "reason": "fixture", "if_revision": &revision}, nil)
		wide := f.submit(cardJob("xpu", 1.5*cardGB))
		r := f.cards()
		j := f.launchOffer(cardHost, wide.ID, r)
		if !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("work was placed on %v beside a disabled card", j.AllocatedDevices)
		}
		f.succeed(j, cardHost)
		revision = 1
		f.call(path, map[string]any{"action": "enable", "platform": "xpu", "identity": "card-0", "if_revision": &revision}, nil)
		f.advance(time.Second)
		wide = f.submit(cardJob("xpu", 1.5*cardGB))
		if j := f.launchOffer(cardHost, wide.ID, f.cards()); len(j.AllocatedDevices) != 2 {
			t.Fatalf("the enabled card did not return: %v", j.AllocatedDevices)
		}
	})

	t.Run("cold production preparation stops lower-tier work for its turn", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		builder := f.workers[cpuNode]
		builder.MaxJobs = 0
		builder.EnvironmentBuilder = true
		builder.CapabilityProfile.LogicalCPUs = 2
		f.workers[cpuNode] = builder
		f.setPolicy(map[string]any{"version": 1, "tiers": defaultTiers(),
			"hosts": map[string]any{string(cpuNode): map[string]any{"production_hold": true, "production_hold_scope": "device"}}})
		low := scenarioJob()
		low.Needs.CPUCores = 2
		holder := f.start(cpuNode, f.submit(low).ID)
		demand := scenarioJob()
		demand.Name, demand.Class = "cold production", "production"
		demand.Needs.CPUCores = 1
		demand.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
			Files: map[string][]byte{"requirements.txt": []byte("fixture-production==1.0.0\n")}}
		d := f.submit(demand)
		reply := f.noOffer(cpuNode, holder)
		stop := f.directive(reply, holder)
		if stop == nil || !stop.Stop || stop.PriorityStop == nil || len(reply.EnvironmentPlan) != 0 {
			w, _ := f.client.GetJobForStatus(f.ctx, d.ID)
			t.Fatalf("expected a priority stop and no preparation before release: %+v %+v; demand %s %q %+v", reply.Attempts, reply.EnvironmentPlan, w.State, w.Reason, w.Hold)
		}
		f.advance(time.Minute)
		if reply := f.noOffer(cpuNode); len(reply.EnvironmentPlan) != 0 {
			t.Fatal("preparation started without the exact release")
		}
		release := scenarioResult(holder)
		release.Interrupted = true
		f.call("/api/workers/complete", release, nil)
		if requeued := f.expect(holder.ID, "queued", ""); requeued.Losses != 0 || requeued.InfrastructureRetries != 0 {
			t.Fatalf("the yield was charged to the holder: %+v", requeued)
		}
		reply = f.noOffer(cpuNode)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != d.ID {
			t.Fatalf("the production preparation did not get the next turn: %+v", reply.EnvironmentPlan)
		}
		builder.Environments = []string{reply.EnvironmentPlan[0].Key}
		f.workers[cpuNode] = builder
		f.succeed(f.start(cpuNode, d.ID), cpuNode)
	})

	t.Run("an owner pause holds queued work and leaves running work alone", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		running := f.start(cpuNode, f.submit(scenarioJob()).ID)
		err := f.client.Call(f.ctx, http.MethodPost, "/api/jobs/"+running.ID+"/pause", PauseJobRequest{Reason: "owner request"}, nil)
		f.expectRefusal(err, http.StatusConflict)
		f.noStop(f.noOffer(cpuNode, running), "a refused pause")
		queued := f.submit(scenarioJob())
		f.control(queued.ID, "pause", PauseJobRequest{Reason: "owner request"})
		paused := f.expect(queued.ID, "paused", "")
		f.advance(time.Hour)
		f.noOffer(peerCPU)
		f.control(queued.ID, "resume", ResumeJobRequest{IfRevision: paused.PauseRevision})
		f.succeed(f.start(peerCPU, queued.ID), peerCPU)
		f.succeed(running, cpuNode)
	})

	t.Run("work needing disk waits until the volume clears the floor", func(t *testing.T) {
		f := suite.newScenarioFleet(t, largeGPU)
		const total, need = uint64(1 << 40), uint64(6 << 30)
		floor := min(uint64(40<<30), total/4)
		volume := func(free uint64) {
			m := f.workers[largeGPU]
			m.DiskVolumes = []DiskVolume{{ID: "data-volume", Roots: []string{"data"}, TotalBytes: total, FreeBytes: free,
				PayloadFloorBytes: floor, SampledAt: f.now()}}
			f.workers[largeGPU] = m
		}
		volume(floor + need - 512<<20)
		s := cardJob("xpu", 0)
		s.Class = "production"
		s.Advanced = &Advanced{Disk: &DiskNeeds{MinScratchBytes: need}}
		j := f.submit(s)
		f.noOffer(largeGPU)
		f.advance(time.Second)
		volume(floor + need + 512<<20)
		f.succeed(f.start(largeGPU, j.ID), largeGPU)
	})

	pinned := func(p Pin) Spec {
		s := scenarioJob()
		p.Reason = "data_residency: the recordings stay on this machine"
		s.Advanced = &Advanced{Pin: &p}
		return s
	}
	t.Run("a host pin runs only on its host", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		j := f.submit(pinned(Pin{Host: string(peerCPU)}))
		f.noOffer(cpuNode)
		f.succeed(f.start(peerCPU, j.ID), peerCPU)
	})
	t.Run("a target pin runs only on that kind of machine", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, unifiedGPU)
		j := f.submit(pinned(Pin{Target: "darwin/arm64"}))
		f.noOffer(cpuNode)
		f.succeed(f.start(unifiedGPU, j.ID), unifiedGPU)
	})
	t.Run("a device pin runs only on that card", func(t *testing.T) {
		f := suite.newScenarioFleet(t)
		f.joinCards("xpu", 2)
		s := pinned(Pin{Device: "1"})
		s.Needs.Platform.Required = []string{"xpu"}
		j := f.launchOffer(cardHost, f.submit(s).ID, f.cards())
		if !slices.Equal(j.AllocatedDevices, []string{"1"}) {
			t.Fatalf("a job pinned to card 1 got %v", j.AllocatedDevices)
		}
	})
	t.Run("a pin without a hard reason is refused", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		s := pinned(Pin{Host: string(cpuNode)})
		s.Advanced.Pin.Reason = "waiting: it was free last time"
		_, err := f.requestSubmit(s)
		f.expectRefusal(err, http.StatusBadRequest)
	})

	t.Run("a heavier project's work starts first at equal use", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		f.setPolicy(map[string]any{"version": 1, "tiers": defaultTiers(),
			"projects": map[string]any{"heavy": map[string]any{"weight": 4}, "light": map[string]any{"weight": 1}}})
		job := func(project string) Spec {
			s := scenarioJob()
			s.Project = project
			return s
		}
		for _, project := range []string{"heavy", "light"} {
			j := f.start(cpuNode, f.submit(job(project)).ID)
			f.advance(time.Minute)
			f.succeed(j, cpuNode)
		}
		light := f.submit(job("light"))
		f.advance(time.Second)
		heavy := f.submit(job("heavy"))
		f.succeed(f.start(cpuNode, heavy.ID), cpuNode)
		f.succeed(f.start(cpuNode, light.ID), cpuNode)
	})
	t.Run("lower-ranked work uses room higher-ranked work cannot", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode)
		high := scenarioAccelerator()
		high.Class = "production"
		waiting := f.submit(high)
		f.advance(time.Second)
		low := f.submit(scenarioJob())
		f.succeed(f.start(cpuNode, low.ID), cpuNode)
		f.expect(waiting.ID, "queued", "")
	})
	t.Run("a project at its concurrency limit leaves room for others", func(t *testing.T) {
		f := suite.newScenarioFleet(t, cpuNode, peerCPU)
		f.setPolicy(map[string]any{"version": 1, "tiers": defaultTiers(),
			"projects": map[string]any{"limited": map[string]any{"weight": 1, "max_concurrent": 1}}})
		job := func(project string) Spec {
			s := scenarioJob()
			s.Project = project
			return s
		}
		first := f.start(cpuNode, f.submit(job("limited")).ID)
		f.advance(time.Second)
		second := f.submit(job("limited"))
		f.advance(time.Second)
		other := f.submit(job("other"))
		f.succeed(f.start(peerCPU, other.ID), peerCPU)
		f.expect(second.ID, "queued", "")
		f.succeed(first, cpuNode)
		f.succeed(f.start(cpuNode, second.ID), cpuNode)
	})
}
