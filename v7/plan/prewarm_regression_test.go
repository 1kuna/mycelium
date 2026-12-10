package plan

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestForegroundGrantSuppressesSameRecipePrewarm(t *testing.T) {
	m := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	m.Prewarm = true
	recipe := &contract.EnvironmentRecipe{Key: "shared"}
	first := cardJob("first", "cuda", 1, 4, 16, 20)
	second := cardJob("second", "cuda", 1, 4, 16, 20)
	second.Queued = first.Queued.Add(time.Minute)
	for _, j := range []*contract.JobView{&first, &second} {
		j.Variants[0].Environment = recipe
		j.Variants[0].Exclusive = true
	}
	p := planChecked(t, snapshot([]contract.MachineView{m}, first, second))
	if st := startOf(p, first.ID); st == nil || !st.Prepare {
		t.Fatalf("first job did not get a foreground build: %+v", p)
	}
	if p.Prewarm[m.ID] != nil {
		t.Fatalf("second job requested a conflicting prewarm: %+v", p)
	}
}

func TestUnboundedPrewarmReportDoesNotGatePlacement(t *testing.T) {
	m := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	m.Prewarm = true
	m.Environments = map[string]contract.EnvironmentPreparation{"shared": {State: contract.EnvironmentBuilding}}
	j := cardJob("job", "cuda", 1, 4, 16, 20)
	j.Variants[0].Environment = &contract.EnvironmentRecipe{Key: "shared"}
	for _, elapsed := range []time.Duration{0, 24 * time.Hour} {
		s := snapshot([]contract.MachineView{m}, j)
		s.Now = s.Now.Add(elapsed)
		s.Machines[0].Sample.At = s.Now
		p := planChecked(t, s)
		if startOf(p, j.ID) == nil {
			t.Fatalf("unbounded report blocked placement after %v: %+v", elapsed, p)
		}
	}
	m.Fresh, m.Silent = false, true
	other := node("b", 16, 128, card{"cuda:0", "cuda", 24})
	p := planChecked(t, snapshot([]contract.MachineView{m, other}, j))
	if st := startOf(p, j.ID); st == nil || st.Machine != other.ID {
		t.Fatalf("silent worker's last active report blocked the healthy route: %+v", p)
	}
}

func TestLaterForegroundGrantDropsEarlierPrewarmOnAnotherWorker(t *testing.T) {
	a := node("a", 16, 128, card{"cuda:0", "cuda", 24})
	b := node("b", 16, 128, card{"cuda:0", "cuda", 24})
	a.Prewarm, b.Prewarm = true, true
	holder := cardJob("holder", "cuda", 1, 4, 16, 20)
	holder.Variants[0].Exclusive = true
	run(&a, &holder, t0.Add(-time.Minute), "cuda:0")
	recipe := &contract.EnvironmentRecipe{Key: "shared"}
	waiting := cardJob("waiting", "cuda", 1, 4, 16, 20)
	waiting.PinHost, waiting.Variants[0].Environment = a.ID, recipe
	starting := cardJob("starting", "cuda", 1, 4, 16, 20)
	starting.PinHost, starting.Variants[0].Environment = b.ID, recipe
	starting.Queued = waiting.Queued.Add(time.Minute)

	ms := []contract.MachineView{a, b}
	p := planChecked(t, snapshot(ms, holder, waiting))
	if p.Prewarm[a.ID] == nil {
		t.Fatal("fixture did not request a prewarm for the waiting job")
	}
	p = planChecked(t, snapshot(ms, holder, waiting, starting))
	if st := startOf(p, starting.ID); st == nil || st.Machine != b.ID || !st.Prepare {
		t.Fatalf("expected a foreground build on the second worker: %+v", p.Starts)
	}
	if p.Prewarm[a.ID] != nil || p.Environments[waiting.ID].State == contract.EnvironmentPending {
		t.Fatalf("plan retained the prewarm superseded by the grant: %+v", p)
	}
}
