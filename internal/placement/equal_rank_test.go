package placement_test

import (
	"strconv"
	"strings"
	"testing"

	"mycelium/internal/scenario"
)

// wideBehindSingles is Sol's equal-rank stress fixture: two 8 GiB XPU cards
// kept busy by four-second device-exclusive single-card jobs submitted every
// two seconds, so one card frees at a time, and at second 1 a job whose 12
// GiB card floor needs both cards, all of equal rank. A warm-up runs each
// work once first, so both are sized from a run. It returns the script and
// the step where the stress begins.
func wideBehindSingles() (scenario.Script, int) {
	s := scenario.Script{Seed: 0, Machines: []scenario.ScriptMachine{{ID: "m1", Kind: "xpu", Cores: 16, RAM: 64, Sampled: true,
		Cards: []scenario.ScriptCard{{Backend: "xpu", GB: 8}, {Backend: "xpu", GB: 8}}}}}
	single := scenario.ScriptJob{Work: "single", Project: "p1", Backend: "xpu", Cores: 1, PeakRAM: 1, PeakCard: 4, ExclusiveDevice: true, Seconds: 4}
	wide := scenario.ScriptJob{Work: "wide", Project: "p1", Backend: "xpu", Cores: 1, PeakRAM: 1, PeakCard: 6, MinCardGB: 12, Seconds: 4}
	submit := func(w scenario.ScriptJob, label string) {
		s.Steps = append(s.Steps, scenario.ScriptStep{Op: "submit", Label: label, Job: &w})
	}
	beats := func(n int) {
		for range n {
			s.Steps = append(s.Steps, scenario.ScriptStep{Op: "beat"})
		}
	}
	submit(single, "warm-single")
	beats(6)
	submit(wide, "warm-wide")
	beats(6)
	stress := len(s.Steps)
	n := 0
	for second := range 30 {
		if second%2 == 0 {
			n++
			submit(single, "s"+strconv.Itoa(n))
		}
		if second == 1 {
			submit(wide, "wide")
		}
		beats(1)
	}
	return s, stress
}

// TestEqualRankWideJobProgresses: equal ranks may pass a waiting wide job
// only for one stop grace; it still starts while singles keep arriving
// (second 5 with no guard, 15 with it, never with an unbounded bypass).
func TestEqualRankWideJobProgresses(t *testing.T) {
	script, stress := wideBehindSingles()
	o, _, cand, err := runSeed(t, script, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range o.violations {
		t.Errorf("planner: %s", v)
	}
	second := 0
	for i, step := range script.Steps[stress:] {
		i += stress
		if step.Op == "beat" {
			second++
		}
		for _, e := range cand.Steps[i].Events {
			if strings.HasPrefix(e, "offer wide#") {
				t.Logf("the wide job started at second %d; fill %+v", second, o.planner)
				// Queued at second 1, it is kept after one 10 s stop grace,
				// then waits out at most two four-second singles.
				if second > 1+10+8 {
					t.Errorf("the wide job waited past one stop grace and its blockers' runs")
				}
				return
			}
		}
	}
	t.Fatalf("the wide job never started in %d seconds; fill %+v", second, o.planner)
}
