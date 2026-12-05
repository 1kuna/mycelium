package placement

import (
	"math/rand/v2"
	"reflect"
	"testing"
	"time"
)

const amdCPU = "linux/amd64/cpu/host"

func cpuHolder(id, project string, cores int, start time.Time) Job {
	return Job{ID: id, Project: project, Resumable: true, History: []Run{{Platform: amdCPU, RAM: 1, Took: time.Hour}},
		Needs:    Needs{Cores: cores},
		Attempts: []Attempt{{Number: 1, Machine: "b", Session: "s-b", Platform: amdCPU, Cores: cores, RAM: 1, Started: start, Live: true}}}
}

// Orchestrator decision 2: production preparation releases only what the
// preparation needs (MY-56), and leaves unrelated work eligible (MY-30, MY-50).
func TestProductionPreparationReleasesOnlyItsNeeds(t *testing.T) {
	builder := func(cores int) Machine {
		return Machine{ID: "b", Session: "s-b", OS: "linux", Arch: "amd64", Cores: cores, Builder: true, RAM: Pool{Free: 60, Capacity: 64}}
	}
	prod := Job{ID: "prod", Class: "production", Project: "p", Environment: "recipe", Needs: Needs{Cores: 4}, History: []Run{{Platform: amdCPU, RAM: 1}}}
	t.Run("a CPU build stops one core's worth, not the command's four", func(t *testing.T) {
		// One victim is enough: the least excess wins, then job order (the
		// queue's hostReleases).
		got := place([]Machine{builder(4)}, cpuHolder("x", "q", 1, t0), cpuHolder("y", "q", 1, t0.Add(time.Second)), cpuHolder("w", "q", 2, t0), prod)
		if len(got.Stops) != 1 || got.Stops[0].Cause != "priority" || got.Stops[0].Job != "x" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a build takes one core and lower-tier work keeps the rest", func(t *testing.T) {
		got := place([]Machine{builder(6)}, cpuHolder("x", "q", 1, t0), cpuHolder("y", "q", 1, t0), cpuHolder("w", "q", 2, t0), prod,
			Job{ID: "z", Project: "q", QueuedAt: t0.Add(time.Minute), History: []Run{{Platform: amdCPU, RAM: 1}}})
		if len(got.Prepares) != 1 || got.Prepares[0].Cores != 1 || len(got.Stops) != 0 || len(got.Starts) != 1 || got.Starts[0].Job != "z" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a card demand stops card work, not newer CPU work (MY-50)", func(t *testing.T) {
		m := builder(8)
		m.Builder = false
		m.Cards = []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 0, Capacity: 8, Usage: map[AttemptKey]Usage{{"card", 1}: use(8)}}}}
		onCard := cpuHolder("card", "q", 1, t0)
		onCard.Needs.Backends = []string{"cuda"}
		onCard.History = []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 8, Took: time.Hour}}
		onCard.Attempts[0].Platform, onCard.Attempts[0].Devices, onCard.Attempts[0].Card = "linux/amd64/cuda/discrete", []string{"0"}, 8
		demand := Job{ID: "prod", Class: "production", Project: "p", Needs: Needs{Backends: []string{"cuda"}}, History: []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 4}}}
		got := place([]Machine{m}, onCard, cpuHolder("cpu", "q", 1, t0.Add(time.Minute)), demand)
		if len(got.Stops) != 1 || got.Stops[0].Job != "card" {
			t.Fatalf("%+v", got)
		}
	})
	t.Run("a device setup needs its card and doesn't stop sibling-card work", func(t *testing.T) {
		m := builder(8)
		m.Cards = []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 8, Capacity: 8}}, {ID: "1", Backend: "cuda", Pool: Pool{Free: 0, Capacity: 8}}}
		card := func(id, device string) Job {
			j := cpuHolder(id, "q", 1, t0)
			j.Needs.Backends = []string{"cuda"}
			j.History = []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 8}}
			j.Attempts[0].Platform, j.Attempts[0].Devices, j.Attempts[0].Card = "linux/amd64/cuda/discrete", []string{device}, 8
			return j
		}
		setup := prod
		setup.SetupOnDevice, setup.Needs.Backends, setup.Needs.Pin = true, []string{"cuda"}, Pin{Device: "0"}
		setup.History = []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 1}}
		m.Cards[0].Free = 0
		if got := place([]Machine{m}, card("on0", "0"), card("on1", "1"), setup); len(got.Stops) != 0 || len(got.Prepares) != 0 {
			t.Fatalf("stopped work for a setup that runs alone: %+v", got)
		}
		m.Cards[1].Free = 8
		if got := place([]Machine{m}, card("on0", "0"), setup); len(got.Stops) != 1 || got.Stops[0].Job != "on0" {
			t.Fatalf("target card: %+v", got)
		}
	})
}

// Orchestrator decision 3: within equal weight, recent service by tier and
// resource family decides; unequal weights are strict rank (MY-70).
func TestFairShareByRecentService(t *testing.T) {
	m := Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 4, Slots: 1, RAM: Pool{Free: 60, Capacity: 64}}
	h := []Run{{Platform: amdCPU, RAM: 1}}
	older := Job{ID: "older", Project: "a", QueuedAt: t0, History: h}
	newer := Job{ID: "newer", Project: "b", QueuedAt: t0.Add(time.Second), History: h}
	served := []Service{{Tier: "default", Family: "cpu", Project: "a", Seconds: 600, At: t0}}
	s := Snapshot{Machines: []Machine{m}, Jobs: []Job{older, newer}, Service: served}
	if got := Place(s, at); len(got.Starts) != 1 || got.Starts[0].Job != "newer" {
		t.Fatalf("the project with recent service won: %+v", got.Starts)
	}
	// Accelerator service doesn't count against a CPU turn.
	s.Service[0].Family = "accelerator"
	if got := Place(s, at); len(got.Starts) != 1 || got.Starts[0].Job != "older" {
		t.Fatalf("accelerator service counted: %+v", got.Starts)
	}
	// Service decays by its half-life.
	s.Service = []Service{{Tier: "default", Family: "cpu", Project: "a", Seconds: 2, At: t0, HalfLife: time.Second},
		{Tier: "default", Family: "cpu", Project: "b", Seconds: 1, At: t0.Add(50 * time.Second)}}
	if got := Place(s, at); len(got.Starts) != 1 || got.Starts[0].Job != "older" {
		t.Fatalf("decayed service: %+v", got.Starts)
	}
	// A heavier project goes first however much it has used.
	s.Service = []Service{{Tier: "default", Family: "cpu", Project: "a", Seconds: 1e6, At: at.Now()}}
	s.Policy.Projects = map[string]Project{"a": {Weight: 2}}
	if got := Place(s, at); len(got.Starts) != 1 || got.Starts[0].Job != "older" {
		t.Fatalf("rank: %+v", got.Starts)
	}
}

// MY-26 moves need hard scarcity, a verified checkpoint proven on the
// destination, and destinations that hold every mover at once.
func TestMovesNeedScarcityCheckpointsAndJointDestinations(t *testing.T) {
	gpu := Machine{ID: "gpu", OS: "linux", Arch: "amd64", Cores: 8, Slots: 2, RAM: Pool{Free: 40, Capacity: 64},
		Cards: []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 8, Capacity: 8}}}}
	peer := func(id string, slots int) Machine {
		return Machine{ID: id, OS: "linux", Arch: "amd64", Cores: 8, Slots: slots, RAM: Pool{Free: 64, Capacity: 64}}
	}
	saver := func(id string) Job {
		j := cpuHolder(id, "p", 4, t0)
		j.Saved, j.Resume = true, []string{"linux/amd64/cpu"}
		j.Attempts[0].Machine = "gpu"
		return j
	}
	demand := Job{ID: "demand", Project: "p", QueuedAt: t0.Add(time.Second),
		Needs:   Needs{Backends: []string{"cuda"}, Cores: 8, Reasons: map[string]string{"backend:cuda": "the kernels are CUDA-only"}},
		History: []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 1, Took: time.Minute}}}
	run := func(machines []Machine, jobs ...Job) Plan { return place(machines, append(jobs, demand)...) }
	// The demand needs all eight cores: both savers move or neither does.
	if got := run([]Machine{gpu, peer("peer", 1)}, saver("s1"), saver("s2")); len(got.Stops) != 0 {
		t.Fatalf("two movers counted one destination twice: %+v", got.Stops)
	}
	got := run([]Machine{gpu, peer("p1", 1), peer("p2", 1)}, saver("s1"), saver("s2"))
	if len(got.Stops) != 2 || got.Stops[0].Destination == got.Stops[1].Destination || got.Stops[0].Cause != "move" {
		t.Fatalf("joint destinations: %+v", got.Stops)
	}
	unsaved := saver("s1")
	unsaved.Saved = false
	if got := run([]Machine{gpu, peer("p1", 2)}, unsaved, saver("s2")); len(got.Stops) != 0 {
		t.Fatalf("moved without a verified checkpoint: %+v", got.Stops)
	}
	building := peer("p1", 2)
	building.Builder = true
	needsBuild := saver("s1")
	needsBuild.Environment = "env"
	other := saver("s2")
	other.Environment = "env"
	if got := run([]Machine{gpu, building}, needsBuild, other); len(got.Stops) != 0 {
		t.Fatalf("a destination that needs preparation: %+v", got.Stops)
	}
	soft := demand
	soft.Needs.Backends, soft.Needs.Reasons = []string{"any"}, nil
	if got := place([]Machine{gpu, peer("p1", 2)}, saver("s1"), saver("s2"), soft); len(got.Stops) != 0 {
		t.Fatalf("moved for a demand without a hard requirement: %+v", got.Stops)
	}
	// A CUDA requirement with no recorded hard reason proves no scarcity.
	unreasoned := demand
	unreasoned.Needs.Reasons = nil
	if got := place([]Machine{gpu, peer("p1", 2)}, saver("s1"), saver("s2"), unreasoned); len(got.Stops) != 0 {
		t.Fatalf("moved for a requirement with no recorded reason: %+v", got.Stops)
	}
}

// Place is a function of the facts, not their order, and every action
// carries the fence the adapter rechecks before applying it.
func TestPlanIsDeterministicAndFenced(t *testing.T) {
	m := unified(-1, map[AttemptKey]Usage{{"a", 1}: use(10), {"b", 1}: use(10)})
	m.Session = "s-u"
	peer := Machine{ID: "v", Session: "s-v", OS: "linux", Arch: "arm64", Cores: 4, Slots: 1, RAM: Pool{Free: 60, Capacity: 64}}
	jobs := []Job{live("a", "experiment", 5, t0), live("b", "experiment", 5, t0)}
	for i := range jobs {
		jobs[i].History = []Run{{Platform: unifiedCUDA, RAM: 5}}
		jobs[i].Attempts[0].Session = "s-u"
	}
	for _, id := range []string{"c", "d", "e", "f"} {
		jobs = append(jobs, Job{ID: id, Project: id, QueuedAt: t0, History: []Run{{Platform: armCPU, RAM: 1}}})
	}
	want := Place(Snapshot{Machines: []Machine{m, peer}, Jobs: jobs, Revision: 7}, at)
	for i := range 20 {
		r := rand.New(rand.NewPCG(uint64(i), 1))
		shuffled := append([]Job(nil), jobs...)
		r.Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
		if got := Place(Snapshot{Machines: []Machine{peer, m}, Jobs: shuffled, Revision: 7}, at); !reflect.DeepEqual(got, want) {
			t.Fatalf("order %d changed the plan:\n%+v\n%+v", i, got, want)
		}
	}
	if len(want.Stops) != 1 || !want.Stops[0].Fence.Holds(7, "s-u", 1) || want.Stops[0].Fence.Holds(8, "s-u", 1) || want.Stops[0].Fence.Holds(7, "s-u", 2) {
		t.Fatalf("stop fence: %+v", want.Stops)
	}
	if len(want.Starts) != 1 || !want.Starts[0].Fence.Holds(7, "s-v", 0) || want.Starts[0].Fence.Holds(7, "restarted", 0) {
		t.Fatalf("start fence: %+v", want.Starts)
	}
}
