package scenario

import "testing"

// The fill counter counts a unit idle only when queued work has a legal
// route there (Sol's first MY-71 review, finding 2 of the counter).
func TestFillCountsLegalRoutes(t *testing.T) {
	xpu := func(running ...*simAttempt) *simMachine {
		return &simMachine{ScriptMachine: ScriptMachine{ID: "m", Kind: "xpu", Cores: 8, RAM: 64,
			Cards: []ScriptCard{{Backend: "xpu", GB: 8}, {Backend: "xpu", GB: 8}}}, checked: true, running: running}
	}
	measure := func(m *simMachine, w ScriptJob, learned ...string) Fill {
		r := &replay{machines: []*simMachine{m}, works: map[string]ScriptJob{"q": w}, states: map[string]string{"q": "queued"},
			ids: map[string]string{}, measured: map[string]bool{}}
		for _, pool := range learned {
			r.measured[m.sizing(w, []string{"0"}, pool)] = true
		}
		r.measure()
		return r.fill
	}
	group := ScriptJob{Work: "g", Project: "p", Backend: "xpu", Cores: 1, PeakRAM: 1, PeakCard: 6, MinCardGB: 12}
	if got := measure(xpu(), group); got.Idle != 2 {
		t.Errorf("two idle cards beside a 12 GiB group: idle %d, want 2", got.Idle)
	}
	holder := func(class string, exclusive bool) *simAttempt {
		return &simAttempt{job: &Job{AllocatedDevices: []string{"0"}}, work: ScriptJob{Class: class, Backend: "xpu", Cores: 1, PeakRAM: 1, PeakCard: 1,
			ExclusiveDevice: exclusive}, whole: exclusive}
	}
	exp := ScriptJob{Work: "e", Project: "p", Backend: "xpu", PinDevice: "0", Cores: 1, PeakRAM: 1, PeakCard: 1}
	for _, h := range []*simAttempt{holder("production", true), holder("production", false)} {
		if got := measure(xpu(h), exp, "ram", "card"); got.Idle != 0 {
			t.Errorf("a card production holds (exclusive %t) counts idle for an experiment: %d", h.whole, got.Idle)
		}
	}
	// A first run takes its card whole; a measured one shares it.
	if got := measure(xpu(holder("", false)), exp); got.Idle != 0 {
		t.Errorf("a first run counted beside a holder: idle %d", got.Idle)
	}
	if got := measure(xpu(holder("", false)), exp, "ram", "card"); got.Idle != 1 {
		t.Errorf("a shared same-tier card with room: idle %d, want 1", got.Idle)
	}
}
