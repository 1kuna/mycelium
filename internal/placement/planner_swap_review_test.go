package placement

import (
	"slices"
	"testing"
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
