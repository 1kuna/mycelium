package scenario

import (
	"encoding/json"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"testing"
	"time"
)

// Start order and concurrency (MY-70): any work that can run concurrently
// does, and a lower-ranked job never starts ahead of a higher-ranked one
// unless there is spare room no higher-ranked waiter can use. Within a tier,
// rank is the project's policy weight (MY-68). Every case runs unchanged on
// each kind of host below, through the HTTP API only, so a placement rewrite
// can run the same file.

const (
	rankHigh = "ranked-high" // policy weight 4
	rankLow  = "ranked-low"  // policy weight 1
)

// rankHost is a host with a known number of slots for its unit job.
type rankHost struct {
	name  string
	role  fleetRole
	slots int
	// machine is the worker as it checks in; setup runs after its first
	// check-in (for example to disable a card).
	machine func() Machine
	setup   func(f *scenarioFleet)
	// unit fills one slot. wide fits only an empty host. never needs more
	// than this host can ever offer.
	unit, wide, never func(project string) Spec
	// peakGB, when set, is a unit's measured peak. These hosts share memory
	// only with work sized by a comparable measurement, so each project runs
	// one unit first.
	peakGB float64
	// holdsRoom pins current behaviour while a wide higher-ranked job waits
	// for a running holder: true leaves the freed room idle for it; false
	// starts lower-ranked work there. The hosts disagree today.
	holdsRoom bool
}

func rankDevice(platform, id string, gb float64) Device {
	return Device{ID: id, Platform: platform, Identity: "fixture-" + platform + "-" + id, Fingerprint: "fixture-runtime",
		Selector: id, MemoryMode: "fixed", TotalMemoryGB: gb, BudgetGB: gb, FreeMemoryGB: gb}
}

func rankBase(role fleetRole, platform string, ramGB float64, profile CapabilityProfile, capabilities ...string) Machine {
	id := string(role)
	profile.SystemMemoryBytes = uint64(ramGB) << 30
	return Machine{
		ID: id, HostID: id, Session: "session-" + id, GPU: platform, Devices: []Device{},
		CPUIsolation: "select-none", Capabilities: append([]string{"native_isolation_landlock", localFilesProtocol, saveAndExitCapability}, capabilities...),
		HostMemoryMeasured: true, HostAvailableMemoryGB: ramGB, FreeHostMemoryGB: ramGB, CapabilityProfile: &profile,
	}
}

// rankCardHost has discrete 8 GiB cards.
func rankCardHost(role fleetRole, platform string, cards int) Machine {
	const card = 8.0
	m := rankBase(role, platform, 64, CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 64})
	m.FreeMemoryGB, m.TotalMemoryGB, m.MemoryMeasured = card, card, true
	for i := range cards {
		m.Devices = append(m.Devices, rankDevice(platform, strconv.Itoa(i), card))
		m.CapabilityProfile.Accelerators = append(m.CapabilityProfile.Accelerators, AcceleratorProfile{Type: platform, MemoryBytes: uint64(card) << 30})
	}
	return m
}

// rankUnifiedHost shares 64 GiB of RAM with its accelerator and reports a
// current memory sample on each check-in.
func rankUnifiedHost(role fleetRole, platform, osName string, capabilities ...string) Machine {
	const ram = 64.0
	m := rankBase(role, platform, ram, CapabilityProfile{OS: osName, Arch: "arm64", MemoryLayout: "unified", LogicalCPUs: 16,
		Accelerators: []AcceleratorProfile{{Type: platform, MemoryBytes: uint64(ram) << 30}}}, capabilities...)
	free := ram
	m.FreeMemoryGB, m.TotalMemoryGB, m.MemoryMeasured, m.UnifiedMemory = ram, ram, true, true
	m.MemoryObservation = &MemoryObservation{TotalGB: ram}
	m.MemoryShadow = &MemorySample{Pools: []MemoryPool{{Name: "ram", CapacityGB: ram, FreeGB: &free, SlackGB: &free}}}
	m.Devices = []Device{{ID: "0", Platform: platform, Identity: "fixture-" + platform + "-0", Fingerprint: "fixture-runtime", Selector: "0",
		MemoryMode: "unified", TotalMemoryGB: ram, BudgetGB: ram, FreeMemoryGB: ram, Measured: true, Unified: true}}
	return m
}

func rankAccelerator(gb, minDevice, minHost float64) func(string) Spec {
	return func(project string) Spec {
		s := scenarioAccelerator()
		s.Project = project
		s.Needs.MemoryGB, s.Needs.MinDeviceMemoryGB, s.Needs.MinHostMemoryGB = gb, minDevice, minHost
		return s
	}
}

func rankCPU(cores int) func(string) Spec {
	return func(project string) Spec {
		s := scenarioJob()
		s.Project = project
		s.Needs.CPUCores, s.Needs.MemoryGB = cores, 4
		return s
	}
}

func rankHosts() []rankHost {
	return []rankHost{
		{
			name: "discrete CUDA", role: "rank-cuda", slots: 2,
			machine: func() Machine { return rankCardHost("rank-cuda", "cuda", 2) },
			unit:    rankAccelerator(6, 0, 0), wide: rankAccelerator(12, 12, 0), never: rankAccelerator(24, 24, 0),
		},
		{
			name: "XPU with one of two cards disabled", role: "rank-xpu", slots: 1,
			machine: func() Machine { return rankCardHost("rank-xpu", "xpu", 2) },
			setup: func(f *scenarioFleet) {
				revision := uint64(0)
				f.call("/api/hosts/rank-xpu/devices/maintenance", map[string]any{
					"action": "disable", "platform": "xpu", "identity": "fixture-xpu-1", "if_revision": &revision,
				}, nil)
			},
			// Two cards would hold it; one of them is disabled.
			unit: rankAccelerator(6, 0, 0), never: rankAccelerator(12, 12, 0),
		},
		{
			name: "CPU only", role: "rank-cpu", slots: 2,
			machine: func() Machine {
				m := rankBase("rank-cpu", "cpu", 64, CapabilityProfile{OS: "linux", Arch: "amd64", MemoryLayout: "separate", LogicalCPUs: 8})
				m.FreeMemoryGB, m.TotalMemoryGB = 64, 64
				return m
			},
			unit: rankCPU(4), wide: rankCPU(8), never: rankCPU(16), holdsRoom: true,
		},
		{
			name: "Mac with measured memory", role: "rank-mac", slots: 2,
			machine: func() Machine { return rankUnifiedHost("rank-mac", "metal", "darwin", "measured_darwin_memory_v1") },
			unit:    rankAccelerator(20, 0, 0), wide: rankAccelerator(40, 0, 40), never: rankAccelerator(128, 0, 128),
			peakGB: 20, holdsRoom: true,
		},
		{
			name: "unified-memory CUDA", role: "rank-unified-cuda", slots: 2,
			machine: func() Machine { return rankUnifiedHost("rank-unified-cuda", "cuda", "linux") },
			unit:    rankAccelerator(24, 0, 0), wide: rankAccelerator(48, 0, 48), never: rankAccelerator(128, 0, 128),
			peakGB: 24, holdsRoom: true,
		},
	}
}

func (f *scenarioFleet) setWeights(weights map[string]float64) {
	f.t.Helper()
	var current struct {
		Revision uint64 `json:"revision"`
		Policy   struct {
			Version int             `json:"version"`
			Tiers   json.RawMessage `json:"tiers"`
		} `json:"policy"`
	}
	if err := f.client.Call(f.ctx, http.MethodGet, "/api/policy", nil, &current); err != nil {
		f.t.Fatal(err)
	}
	projects := map[string]map[string]float64{}
	for name, w := range weights {
		projects[name] = map[string]float64{"weight": w}
	}
	body := map[string]any{"expected_revision": current.Revision, "policy": map[string]any{
		"version": current.Policy.Version, "tiers": current.Policy.Tiers, "projects": projects,
	}}
	if err := f.client.Call(f.ctx, http.MethodPut, "/api/policy", body, nil); err != nil {
		f.t.Fatal(err)
	}
}

func (f *scenarioFleet) rankFleet(h rankHost) {
	f.t.Helper()
	f.workers[h.role] = h.machine()
	f.check(h.role)
	if h.setup != nil {
		h.setup(f)
	}
	f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
	if h.peakGB == 0 {
		return
	}
	for _, project := range []string{rankHigh, rankLow} {
		j := f.rankJob(h.unit(project), "measure-"+project)
		running := f.fill(h.role)
		f.expectRunning(h.role, running, j)
		result := scenarioResult(running[0])
		result.Success = true
		result.OutputRefs = FileManifest{"result.txt": f.upload("result\n")}
		result.MemoryPeak = &MemoryPeak{HostGB: h.peakGB, Learned: &LearnedPeaks{RAM: LearnedPeak{PeakGB: h.peakGB, Complete: true}}}
		f.call("/api/workers/complete", result, nil)
		f.expect(j.ID, "succeeded", h.role)
	}
}

// rankJob submits a job and remembers a readable label for failures.
func (f *scenarioFleet) rankJob(spec Spec, label string) *Job {
	f.t.Helper()
	j := f.submit(spec)
	if f.labels == nil {
		f.labels = map[string]string{}
	}
	f.labels[j.ID] = label
	return j
}

func (f *scenarioFleet) rankJobs(spec func(string) Spec, project, label string, n int) []*Job {
	f.t.Helper()
	var out []*Job
	for i := range n {
		out = append(out, f.rankJob(spec(project), label+strconv.Itoa(i)))
		f.advance(time.Millisecond) // Equal ranks start oldest first.
	}
	return out
}

// fill checks in until the host takes no more work and returns everything
// running there, launched.
func (f *scenarioFleet) fill(role fleetRole, active ...*Job) []*Job {
	f.t.Helper()
	running := slices.Clone(active)
	for range 8 {
		var offered []*Job
		for _, d := range f.check(role, running...).Attempts {
			if d.Job != nil && !slices.ContainsFunc(running, func(j *Job) bool { return j.ID == d.ID }) {
				offered = append(offered, d.Job)
			}
		}
		if len(offered) == 0 {
			return running
		}
		for _, j := range offered {
			running = append(running, f.launch(role, j))
		}
	}
	f.t.Fatal("host kept taking work")
	return nil
}

// heartbeat advances the clock in check-in sized steps so running work stays live.
func (f *scenarioFleet) heartbeat(role fleetRole, d time.Duration, running ...*Job) {
	f.t.Helper()
	for elapsed := time.Duration(0); elapsed < d; elapsed += time.Second {
		f.advance(time.Second)
		f.check(role, running...)
	}
}

func (f *scenarioFleet) rankLabels(jobs []*Job) []string {
	out := make([]string, len(jobs))
	for i, j := range jobs {
		out[i] = f.labels[j.ID]
	}
	sort.Strings(out)
	return out
}

func (f *scenarioFleet) expectRunning(role fleetRole, got []*Job, want ...*Job) {
	f.t.Helper()
	if a, b := f.rankLabels(got), f.rankLabels(want); !slices.Equal(a, b) {
		var waiting []string
		for id, label := range f.labels {
			if j, err := f.client.GetJobForStatus(f.ctx, id); err == nil && j.State == "queued" {
				waiting = append(waiting, label+": "+j.Reason)
			}
		}
		sort.Strings(waiting)
		f.t.Fatalf("%s runs %v, want %v; waiting: %q", role, a, b, waiting)
	}
}

func (f *scenarioFleet) finishAll(role fleetRole, jobs []*Job) {
	f.t.Helper()
	for _, j := range jobs {
		f.succeed(j, role)
	}
}

func (suite suite) rankOrder(t *testing.T) {
	for _, h := range rankHosts() {
		t.Run(h.name, func(t *testing.T) {
			t.Run("higher rank takes every slot though queued later", func(t *testing.T) {
				f := suite.newScenarioFleet(t)
				f.rankFleet(h)
				low := f.rankJobs(h.unit, rankLow, "low", h.slots)
				high := f.rankJobs(h.unit, rankHigh, "high", h.slots)
				running := f.fill(h.role)
				f.expectRunning(h.role, running, high...)
				f.finishAll(h.role, running)
				f.expectRunning(h.role, f.fill(h.role), low...)
			})
			t.Run("higher rank with more recent use still starts first", func(t *testing.T) {
				f := suite.newScenarioFleet(t)
				f.rankFleet(h)
				earlier := f.rankJobs(h.unit, rankHigh, "earlier", h.slots)
				running := f.fill(h.role)
				f.expectRunning(h.role, running, earlier...)
				f.heartbeat(h.role, 3*time.Second, running...)
				f.finishAll(h.role, running)
				// The higher-ranked project is now further above its weighted share.
				low := f.rankJobs(h.unit, rankLow, "low", 1)
				high := f.rankJobs(h.unit, rankHigh, "high", h.slots)
				f.expectRunning(h.role, f.fill(h.role), high...)
				f.expect(low[0].ID, "queued", "")
			})
			t.Run("every slot fills while fitting work waits", func(t *testing.T) {
				f := suite.newScenarioFleet(t)
				f.rankFleet(h)
				high := f.rankJobs(h.unit, rankHigh, "high", 1)
				low := f.rankJobs(h.unit, rankLow, "low", h.slots)
				f.expectRunning(h.role, f.fill(h.role), append(high, low[:h.slots-1]...)...)
			})
			t.Run("higher rank that can never fit here leaves the room to lower rank", func(t *testing.T) {
				f := suite.newScenarioFleet(t)
				f.rankFleet(h)
				never := f.rankJobs(h.never, rankHigh, "never-high", 1)
				low := f.rankJobs(h.unit, rankLow, "low", h.slots)
				f.expectRunning(h.role, f.fill(h.role), low...)
				f.expect(never[0].ID, "queued", "")
			})
			if h.slots < 2 {
				return
			}
			t.Run("higher rank that does not fit yet", func(t *testing.T) {
				f := suite.newScenarioFleet(t)
				f.rankFleet(h)
				holder := f.rankJobs(h.unit, rankLow, "holder", 1)
				running := f.fill(h.role)
				f.expectRunning(h.role, running, holder...)
				wide := f.rankJobs(h.wide, rankHigh, "wide-high", 1)
				low := f.rankJobs(h.unit, rankLow, "low", h.slots)
				if !h.holdsRoom {
					// The free slot goes to lower-ranked work and the wide job keeps waiting.
					f.expectRunning(h.role, f.fill(h.role, running...), append(holder, low[0])...)
					f.expect(wide[0].ID, "queued", "")
					return
				}
				f.expectRunning(h.role, f.fill(h.role, running...), holder...)
				f.finishAll(h.role, running)
				running = f.fill(h.role)
				f.expectRunning(h.role, running, wide...)
				f.finishAll(h.role, running)
				f.expectRunning(h.role, f.fill(h.role), low...)
			})
		})
	}
}

func rankHostNamed(name string) rankHost {
	for _, h := range rankHosts() {
		if h.name == name {
			return h
		}
	}
	panic("no rank host " + name)
}

// rankPaths covers placement paths outside the planner's offer order that
// must still follow rank: host backfill heads, preparation turns and resumes
// after Mycelium's own maintenance.
func (suite suite) rankPaths(t *testing.T) {
	t.Run("accelerator backfill preference does not outrank a higher-ranked CPU job", func(t *testing.T) {
		// On a unified-memory CUDA host, accelerator work goes first only
		// between equal ranks. A lower-ranked CUDA job taking one core would
		// keep a ready higher-ranked job that needs every core waiting.
		h := rankHostNamed("unified-memory CUDA")
		f := suite.newScenarioFleet(t)
		f.rankFleet(h)
		low := f.rankJobs(h.unit, rankLow, "cuda-low", 1)
		high := f.rankJobs(rankCPU(16), rankHigh, "all-cores-high", 1)
		running := f.fill(h.role)
		f.expectRunning(h.role, running, high...)
		f.finishAll(h.role, running)
		f.expectRunning(h.role, f.fill(h.role), low...)
	})
	t.Run("preparation follows rank across a worker's targets", func(t *testing.T) {
		// A worker has one build turn shared by its CPU and card views. It
		// goes to the higher-ranked demand whichever view that demand needs.
		h := rankHostNamed("discrete CUDA")
		f := suite.newScenarioFleet(t)
		builder := h.machine()
		builder.EnvironmentBuilder = true
		f.workers[h.role] = builder
		f.check(h.role)
		f.setWeights(map[string]float64{rankHigh: 4, rankLow: 1})
		cold := func(spec Spec, label, pin string) *Job {
			spec.Environment = &Environment{Backend: "uv", LockFile: "requirements.txt", Python: "3.12",
				Files: map[string][]byte{"requirements.txt": []byte(pin + "\n")}}
			return f.rankJob(spec, label)
		}
		low := cold(rankCPU(4)(rankLow), "cpu-low", "fixture-low==1.0.0")
		f.advance(time.Second)
		high := cold(h.unit(rankHigh), "card-high", "fixture-high==1.0.0")
		reply := f.check(h.role)
		if len(reply.EnvironmentPlan) != 1 || reply.EnvironmentPlan[0].Launch.Demand != high.ID {
			t.Fatalf("expected the higher-ranked demand's preparation, got %+v (low %s, high %s)", reply.EnvironmentPlan, low.ID, high.ID)
		}
	})
	t.Run("a maintenance resume does not outrank higher-ranked work", func(t *testing.T) {
		// Work Mycelium stopped for its own maintenance keeps its place
		// among equal ranks, not ahead of a higher-ranked waiting job.
		h := rankHostNamed("CPU only")
		f := suite.newScenarioFleet(t)
		f.rankFleet(h)
		resumed := f.rankJobs(h.wide, rankLow, "resumed-low", 1)
		running := f.fill(h.role)
		f.expectRunning(h.role, running, resumed...)
		path := "/api/hosts/" + string(h.role) + "/maintenance"
		f.call(path, map[string]any{"action": "disable", "stop": true}, nil)
		f.stop(running[0], h.role)
		f.call("/api/workers/complete", scenarioResult(running[0]), nil)
		f.expect(resumed[0].ID, "queued", "")
		high := f.rankJobs(h.wide, rankHigh, "high", 1)
		f.call(path, map[string]any{"action": "resume"}, nil)
		running = f.fill(h.role)
		f.expectRunning(h.role, running, high...)
		f.finishAll(h.role, running)
		f.expectRunning(h.role, f.fill(h.role), resumed...)
	})
}
