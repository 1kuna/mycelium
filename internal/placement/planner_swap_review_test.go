package placement

import (
	"slices"
	"testing"
	"time"
)

func TestReviewGroupUsesItsLearnedHostRAM(t *testing.T) {
	m := Machine{ID: "node", OS: "linux", Arch: "amd64", Cores: 8,
		RAM: Pool{Free: 16, Capacity: 64, Declared: true},
		Cards: []Card{
			{ID: "0", Backend: "cuda", Pool: Pool{Free: 16, Capacity: 16}},
			{ID: "1", Backend: "cuda", Pool: Pool{Free: 16, Capacity: 16}},
		}}
	wide := Job{ID: "wide", Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 24, CardHint: 24},
		History: []Run{{Platform: "linux/amd64/cuda/discrete", Cards: 2, RAM: 24, Card: 12}}}
	p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{wide}}, fixed(t0))
	if len(p.Starts) != 0 {
		t.Errorf("16 GiB of host RAM offered a group learned at 24 GiB: %+v", p.Starts)
	}
	m.RAM.Free = 32
	p = Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{wide}}, fixed(t0))
	if len(p.Starts) != 1 || p.Starts[0].RAM != 24 {
		t.Errorf("32 GiB of room should admit exactly 24 GiB of host RAM: %+v", p.Starts)
	}
}

func TestReviewGroupUsesTwoEligibleCards(t *testing.T) {
	m := Machine{ID: "node", OS: "linux", Arch: "amd64", Cores: 8,
		RAM: Pool{Free: 64, Capacity: 64, Declared: true},
		Cards: []Card{
			{ID: "0", Backend: "cuda", Pool: Pool{Free: 16, Capacity: 16}},
			{ID: "1", Backend: "cuda", Pool: Pool{Free: 14, Capacity: 16}},
			{ID: "2", Backend: "cuda", Pool: Pool{Free: 14, Capacity: 16}},
		}}
	holder := Job{ID: "holder", Needs: Needs{Exclusive: "device", Backends: []string{"cuda"}},
		Attempts: []Attempt{{Machine: m.ID, Number: 1, Live: true, Started: t0,
			Platform: "linux/amd64/cuda/discrete", Cores: 1, RAM: 1, Card: 1, Devices: []string{"0"}}}}
	wide := Job{ID: "wide", Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 24, CardHint: 24}}
	p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, wide}}, fixed(t0))
	if len(p.Starts) != 1 || !slices.Equal(p.Starts[0].Devices, []string{"1", "2"}) {
		t.Fatalf("cards 1 and 2 each have 14 GiB, need 12 per card: starts=%+v reasons=%+v", p.Starts, p.Waiting)
	}
}

func TestReviewWaitingHeadFencesFeasibleCardCount(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 16, Capacity: 16}, Pool{Free: 16, Capacity: 16})
	m.ID, m.Cores = "node", 4
	m.RAM = Pool{Free: 16, Capacity: 64, Declared: true}
	holder := Job{ID: "holder", Class: "production", History: []Run{{Platform: amdCPU, RAM: 8, Took: time.Minute}},
		Attempts: []Attempt{{Machine: m.ID, Number: 1, Live: true, Started: t0, Platform: amdCPU, Cores: 1, RAM: 8}}}
	head := Job{ID: "head", Class: "production", Needs: Needs{Backends: []string{"cuda"}, CardHint: 24, MinCard: 8},
		History: []Run{{Platform: cudaCard, Cards: 1, RAM: 40, Card: 8}, {Platform: cudaCard, Cards: 2, RAM: 12, Card: 12}}}
	backfill := Job{ID: "backfill", Needs: Needs{HostRAM: 6}}
	afterRelease := place([]Machine{m}, head)
	if len(afterRelease.Starts) != 1 || len(afterRelease.Starts[0].Devices) != 2 || afterRelease.Starts[0].RAM != 12 {
		t.Fatalf("fixture needs a two-card route after release: %+v", afterRelease)
	}
	p := place([]Machine{m}, holder, head, backfill)
	if len(p.Starts) != 0 || p.Waiting[head.ID].Need != 12 {
		t.Fatalf("waiting head must keep the feasible route's 12 GiB: %+v", p)
	}
}

func TestReviewGroupBackfillsAroundPinnedHead(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 16, Capacity: 16}, Pool{Free: 14, Capacity: 16}, Pool{Free: 14, Capacity: 16})
	m.ID, m.Cores = "node", 4
	m.RAM = Pool{Free: 64, Capacity: 64, Declared: true}
	holder := Job{ID: "holder", Class: "production", History: []Run{{Platform: amdCPU, RAM: 2, Took: time.Minute}},
		Attempts: []Attempt{{Machine: m.ID, Number: 1, Live: true, Started: t0, Platform: amdCPU, Cores: 2, RAM: 2}}}
	head := Job{ID: "head", Class: "production", Needs: Needs{Backends: []string{"cuda"}, Pin: Pin{Device: "0"}, Cores: 3, HostRAM: 2, MinCard: 12}}
	wide := Job{ID: "wide", Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 24, CardHint: 24},
		History: []Run{{Platform: cudaCard, Cards: 2, RAM: 2, Card: 12}}}
	p := place([]Machine{m}, holder, head, wide)
	if len(p.Starts) != 1 || p.Starts[0].Job != wide.ID || !slices.Equal(p.Starts[0].Devices, []string{"1", "2"}) {
		t.Fatalf("wide job fits beside the pinned head on cards 1 and 2: %+v", p)
	}
}

func TestReviewCPUStartsBesideStoppingAcceleratorBuild(t *testing.T) {
	m := cardMachine("cuda", Pool{Free: 16, Capacity: 16})
	m.ID, m.Cores = "node", 4
	m.RAM = Pool{Free: 64, Capacity: 64, Declared: true}
	m.Preparing = []Preparation{{Job: "build", Launch: "launch", Environment: "recipe", Device: "0", Cores: 1, Started: t0}}
	gpu := Job{ID: "gpu", Class: "production", QueuedAt: t0, Needs: Needs{Backends: []string{"cuda"}, HostRAM: 2, MinCard: 8}}
	cpu := Job{ID: "cpu", Class: "production", QueuedAt: t0.Add(time.Second), Needs: Needs{HostRAM: 2}}
	p := place([]Machine{m}, gpu, cpu)
	if len(p.Stops) != 1 || p.Stops[0].Preparation != "launch" || p.Stops[0].For != gpu.ID || len(p.Starts) != 1 || p.Starts[0].Job != cpu.ID {
		t.Fatalf("stop the build for the GPU job and use the independent CPU room: %+v", p)
	}
}
