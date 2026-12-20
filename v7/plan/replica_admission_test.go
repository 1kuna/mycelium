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
