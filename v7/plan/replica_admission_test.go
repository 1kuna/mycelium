package plan

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestReplicaPlacementCost(t *testing.T) {
	m := node("a", 16, 64, card{"cuda:0", "cuda", 48}, card{"cuda:1", "cuda", 48})
	for i := range m.Inventory.Devices {
		m.Inventory.Devices[i].Fingerprint = "gpu"
	}
	price := func(card string, hostPeers, devicePeers int, seconds int64) contract.PlacementTime {
		return contract.PlacementTime{Machine: m.ID, Inventory: "fp", Device: card, Fingerprint: "gpu",
			HostPeers: hostPeers, DevicePeers: devicePeers, LowUS: seconds * 1e6, HighUS: seconds * 1e6}
	}
	a := cardJob("a", "cuda", 1, 1, 2, 16)
	a.Replica, a.Class, a.Group = true, "interactive", "set"
	a.PlacementCost = &contract.PlacementCost{Version: 1, Rows: []contract.PlacementTime{
		price("cuda:0", 0, 0, 400), price("cuda:1", 0, 0, 512),
		price("cuda:0", 1, 1, 1024), price("cuda:1", 1, 0, 512),
	}}
	b := a
	b.ID = "b"
	s := snapshot([]contract.MachineView{m}, a, b)
	s.AdmitReplicas = "set"
	pl := planChecked(t, s)
	if len(pl.Starts) != 2 || pl.Starts[0].Devices[0] != "cuda:0" || pl.Starts[1].Devices[0] != "cuda:1" {
		t.Fatalf("second replica ignored the first grant in the same pass: %+v", pl.Starts)
	}
	// The service price cannot supply a release forecast. A remapped
	// selector must lose the old evidence, including the cheaper row.
	m.Inventory.Devices[0].Fingerprint = "replacement"
	p := newPass(&s)
	for _, r := range p.routes(p.jobs[a.ID]) {
		want := 512 * time.Second
		if r.devices[0] == "cuda:0" {
			want = contract.Unknown
		}
		if got := p.cost(r).t; got != want || r.est.Duration != contract.Unknown {
			t.Fatalf("card %v: cost %v, want %v, engine duration %v", r.devices, got, want, r.est.Duration)
		}
	}
	if start := startOf(planChecked(t, s), a.ID); start == nil || start.Devices[0] != "cuda:1" {
		t.Fatalf("used stale evidence: %+v", start)
	}
}

func TestQualifiedHostSharing(t *testing.T) {
	m := node("a", 16, 64, card{"cuda:0", "cuda", 48})
	m.SetupPermits = 4
	m.Inventory.Devices[0].Fingerprint = "gpu"
	a := cardJob("model", "cuda", 1, 1, 2, 16)
	a.Replica, a.Class, a.Group, a.PinDevice = true, "interactive", "set", "cuda:0"
	a.Variants[0].Exclusive = true
	row := contract.PlacementTime{Machine: m.ID, Inventory: "fp", Device: "cuda:0", Fingerprint: "gpu",
		LowUS: 1000, HighUS: 2000}
	busy := row
	busy.HostPeers, busy.HighUS = 1, 4000
	a.PlacementCost = &contract.PlacementCost{Version: 2, Rows: []contract.PlacementTime{row, busy}}
	b, c := cpuJob("b", 1, 1), cpuJob("c", 1, 1)
	s := snapshot([]contract.MachineView{m}, a, b, c)
	pl := planChecked(t, s)
	if len(pl.Starts) != 2 || startOf(pl, a.ID) == nil {
		t.Fatalf("want one model and one peer in the same pass, got %v", pl.Starts)
	}
	// The first-offer replay uses the same limit, including other unsent starts.
	room := NewDelivery(t0, s.Policy, m, s.Jobs)
	for _, start := range pl.Starts {
		if why, _ := room.Check(start); why != "" {
			t.Fatalf("lost a qualified start: %s", why)
		}
	}
	if why, _ := room.Check(contract.Start{Job: c.ID, Machine: m.ID, Cores: 1}); why != "qualified host sharing limit" {
		t.Fatalf("offered an extra CPU job: %q", why)
	}
	run(&m, &b, t0)
	s = snapshot([]contract.MachineView{m}, b, a)
	s.AdmitReplicas = "set"
	if quote := PreviewReplicas(s, 1)[0]; !quote.Ready || quote.Service == nil || *quote.Service != busy {
		t.Fatalf("did not price the measured peer: %+v", quote)
	}
	run(&m, &c, t0)
	s = snapshot([]contract.MachineView{m}, b, c, a)
	if p := planChecked(t, s); len(p.Starts) > 0 {
		t.Fatal("loaded a new model above its measured limit")
	}
	// A replacement with the same selector cannot borrow the old proof.
	m.Inventory.Devices[0].Fingerprint = "other"
	m.Running, m.Sample.Attempts = nil, nil
	if p := planChecked(t, snapshot([]contract.MachineView{m}, a)); len(p.Starts) != 0 {
		t.Fatal("started a qualified replica on a replacement card")
	}
}

func TestReplicaLeavesOnlyProductionDevice(t *testing.T) {
	for _, phase := range []string{"preparing", "queued", "draining", "active", "released", "legacy", "registry"} {
		fast := node("fast", 16, 64, card{"cuda:0", "cuda", 48})
		spare := node("spare", 16, 64, card{"xpu:0", "xpu", 32})
		fast.Inventory.Devices[0].Fingerprint, spare.Inventory.Devices[0].Fingerprint = "gpu", "peer"
		head := cardJob("only", "cuda", 1, 2, 6, 37)
		head.Class, head.Variants[0].Exclusive = "production", true
		var jobs []contract.JobView
		switch phase {
		case "preparing", "legacy", "registry":
			fast.Prewarm = true
			head.LegacyPlan = phase == "legacy"
			head.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "build"}
			if phase == "registry" {
				fast.Environments = map[string]contract.EnvironmentPreparation{"build": {RegistryWait: true}}
			}
			// Environment preparation still permits ordinary backfill.
			work := cardJob("work", "cuda", 1, 1, 2, 26)
			if p := planChecked(t, snapshot([]contract.MachineView{fast}, head, work)); startOf(p, work.ID) == nil {
				t.Fatalf("%s blocked an ordinary job: %+v", phase, p.Reasons)
			}
		case "draining":
			old := cardJob("resident", "cuda", 1, 1, 2, 26)
			old.Replica, old.Class, old.Preemptible, old.ReplicaDrain = true, "interactive", true, time.Minute
			old.Variants[0].Exclusive = true
			run(&fast, &old, t0, "cuda:0")
			jobs = append(jobs, old)
		case "active":
			run(&fast, &head, t0, "cuda:0")
		}
		if phase != "released" {
			jobs = append(jobs, head)
		}
		// The gateway quotes each qualified, device-bound recipe separately.
		for _, m := range []contract.MachineView{fast, spare} {
			d := m.Inventory.Devices[0]
			j := cardJob("model", d.Platform, 1, 1, 2, 26)
			j.Replica, j.Class, j.Group, j.PinDevice = true, "interactive", "set", d.ID
			j.Variants[0].Exclusive = true
			j.PlacementCost = &contract.PlacementCost{Version: 2, Rows: []contract.PlacementTime{{
				Machine: m.ID, Inventory: "fp", Device: d.ID, Fingerprint: d.Fingerprint, LowUS: 1000, HighUS: 2000,
			}}}
			s := snapshot([]contract.MachineView{fast, spare}, append(jobs, j)...)
			s.AdmitReplicas = j.Group
			q, p := PreviewReplicas(s, 1)[0], planChecked(t, s)
			want := m.ID == spare.ID || phase == "released" || phase == "legacy" || phase == "registry"
			if q.Ready != want || (startOf(p, j.ID) != nil) != want || want && (q.Machine != m.ID || q.Service == nil) {
				t.Fatalf("%s on %s: quote %+v, starts %+v", phase, m.ID, q, p.Starts)
			}
			if phase == "draining" && (len(p.Stops) != 1 || p.Stops[0].Ref.Job != "resident" || startOf(p, head.ID) != nil) {
				t.Fatalf("lost physical handback: stops %+v, starts %+v", p.Stops, p.Starts)
			}
		}
	}
}

func TestReplicaPricesPreparationBeforeStarting(t *testing.T) {
	gpu := card{"cuda:0", "cuda", 24}
	warm, cold := node("ready", 8, 16, gpu), node("build", 8, 16, gpu)
	warm.Inventory.Devices[0].Fingerprint, cold.Inventory.Devices[0].Fingerprint = "gpu", "gpu"
	warm.Prewarm, cold.Prewarm = true, true
	warm.Ready = []string{"recipe"}
	j := cardJob("model", "cuda", 1, 1, 1, 8)
	j.Replica, j.Class, j.Group = true, "interactive", "pool"
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "recipe"}
	j.PlacementCost = &contract.PlacementCost{Version: 1, Rows: []contract.PlacementTime{
		{Machine: warm.ID, Inventory: "fp", Device: gpu.id, Fingerprint: "gpu", LowUS: 100e6, HighUS: 100e6},
		{Machine: cold.ID, Inventory: "fp", Device: gpu.id, Fingerprint: "gpu", LowUS: 10e6, HighUS: 10e6},
	}}
	known(&j, cold.ID, 0, contract.Unknown, contract.Unknown, 1)
	key := contract.RouteKey{Machine: cold.ID}
	for _, setup := range []time.Duration{5 * time.Second, 90 * time.Second, contract.Unknown} {
		e := j.Estimates[key]
		e.Setup = setup
		j.Estimates[key] = e
		s := snapshot([]contract.MachineView{warm, cold}, j)
		q := PreviewReplicas(s, 1)[0]
		pl := planChecked(t, s)
		if setup == 5*time.Second {
			if q.Ready || q.Machine != cold.ID || q.SetupUS == nil || *q.SetupUS != 5e6 ||
				len(pl.Starts) != 0 || pl.Prewarm[cold.ID] == nil {
				t.Fatalf("15s with preparation beats 100s: %+v, starts %+v", q, pl.Starts)
			}
		} else if !q.Ready || q.Machine != warm.ID || len(pl.Starts) != 1 || len(pl.Prewarm) != 0 {
			t.Fatalf("waited without evidence at setup %v: %+v", setup, q)
		}
	}
}

// An immediate start occupies a permit. A copy waiting for a checkpoint
// needs its compute reserved in the preview but has no setup in flight.
func TestReplicaAdmissionPermits(t *testing.T) {
	check := func(t *testing.T, holders, resumable, free, copies, permits, limit int) {
		t.Helper()
		m := node("worker", holders+free, 64)
		m.SetupPermits = permits
		var jobs []contract.JobView
		for i := range holders {
			h := cpuJob(fmt.Sprintf("holder%d", i), 1, 1)
			h.Resumable = i < resumable
			run(&m, &h, t0)
			jobs = append(jobs, h)
		}
		for i := range copies {
			j := cpuJob(fmt.Sprintf("copy%02d", i), 1, 1)
			j.Replica, j.Class, j.Group, j.GroupLimit = true, "interactive", "set", limit
			jobs = append(jobs, j)
		}
		s := snapshot([]contract.MachineView{m}, jobs...)
		s.AdmitReplicas = "set"
		p := New().Plan(s)
		// Main admits immediate starts up to the setup or group limit.
		// Once all permits are busy it waits for the next report. With
		// a permit left, each resumable holder can free one more core.
		available := min(copies, limit)
		setup := contract.SetupLimit(permits)
		starts := min(available, free, setup)
		releasing := 0
		if starts < setup {
			releasing = min(available-starts, resumable)
		}
		for i, j := range jobs[holders:] {
			start := startOf(p, j.ID) != nil
			wait := p.Reasons[j.ID].Code == contract.ReasonReleasing
			if start != (i < starts) || wait != (i >= starts && i < starts+releasing) || len(p.Stops) != releasing {
				t.Fatalf("holders=%d resumable=%d free=%d copies=%d permits=%d limit=%d: want %d immediate and %d after release, got %d starts, %d stops and %s for %s",
					holders, resumable, free, copies, permits, limit, starts, releasing, len(p.Starts), len(p.Stops), p.Reasons[j.ID].Code, j.ID)
			}
		}
	}
	t.Run("three checkpoint releases with default permits", func(t *testing.T) {
		check(t, 3, 3, 0, 3, 0, 3)
	})
	t.Run("generated sets", func(t *testing.T) {
		rng := rand.New(rand.NewPCG(3295, 70))
		for range 256 {
			holders := 1 + rng.IntN(8)
			check(t, holders, rng.IntN(holders+1), rng.IntN(5), 1+rng.IntN(12), rng.IntN(6), 1+rng.IntN(12))
		}
	})
}
