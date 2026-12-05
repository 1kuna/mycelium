package placement

// Direct checks of rules the HTTP scenarios do not yet pin: the review
// ledger cases for #2668 and the MY-26 move.

import (
	"testing"
	"time"
)

type fixed time.Time

func (f fixed) Now() time.Time { return time.Time(f) }

var t0 = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func f64(v float64) *float64 { return &v }

func xpuMachine(free float64, forecast *float64, stale bool, use Usage) Machine {
	key := AttemptKey{"a", 1}
	return Machine{ID: "x", OS: "linux", Arch: "amd64", Cores: 8,
		RAM:   Pool{Free: 60, Capacity: 64, Usage: map[AttemptKey]Usage{}},
		Cards: []Card{{ID: "0", Backend: "xpu", Pool: Pool{Free: free, Keep: 6, Capacity: 32, Forecast: forecast, Stale: stale, Usage: map[AttemptKey]Usage{key: use}}}}}
}

func running(id string, e, card float64, started time.Time, platform string, devices ...string) Job {
	return Job{ID: id, Project: "p", Class: "experiment", Resumable: true, Needs: Needs{Backends: []string{"xpu"}},
		Attempts: []Attempt{{Number: 1, Machine: "x", Platform: platform, Devices: devices, Cores: 1, RAM: e, Card: card, Started: started, Live: true}}}
}

func TestForecastStopsOnlyWorkOverItsSize(t *testing.T) {
	for _, tc := range []struct {
		e, use float64
		stop   bool
	}{{25, 9, false}, {10, 18, true}} {
		s := Snapshot{Machines: []Machine{xpuMachine(7, f64(-2), false, Usage{Footprint: tc.use, HighWater: tc.use, Sampled: true})},
			Jobs: []Job{running("a", 1, tc.e, t0, "linux/amd64/xpu/discrete", "0")}}
		p := Place(s, fixed(t0.Add(time.Second)))
		if (len(p.Stops) == 1) != tc.stop {
			t.Errorf("E=%g use=%g: stops %+v", tc.e, tc.use, p.Stops)
		}
		s.Machines[0].Cards[0].Stale = true
		if p := Place(s, fixed(t0.Add(time.Second))); len(p.Stops) != 0 {
			t.Errorf("stale sample stopped: %+v", p.Stops)
		}
	}
}

func TestBackfillEndsBeforeTheHead(t *testing.T) {
	plat := "linux/arm64/cuda/unified"
	cpu := "linux/arm64/cpu/host"
	for _, tc := range []struct {
		took  time.Duration
		offer bool
	}{{2 * time.Second, true}, {70 * time.Second, false}} {
		m := Machine{ID: "u", OS: "linux", Arch: "arm64", Cores: 16, RAM: Pool{Free: 52, Capacity: 115, Usage: map[AttemptKey]Usage{{"h", 1}: {Footprint: 40, HighWater: 40, Sampled: true}}},
			Cards: []Card{{ID: "0", Backend: "cuda", Unified: true}}}
		holder := Job{ID: "h", Project: "p", Needs: Needs{Backends: []string{"any"}}, History: []Run{{Platform: plat, RAM: 40, Took: 70 * time.Second}},
			Attempts: []Attempt{{Number: 1, Machine: "u", Platform: plat, Devices: []string{"0"}, Cores: 1, RAM: 40, Started: t0, Live: true}}}
		head := Job{ID: "head", Project: "p", QueuedAt: t0.Add(time.Second), Needs: Needs{Backends: []string{"any"}}, History: []Run{{Platform: plat, RAM: 70, Took: time.Minute}}}
		back := Job{ID: "back", Project: "p", QueuedAt: t0.Add(2 * time.Second), History: []Run{{Platform: cpu, RAM: 48, Took: tc.took}}}
		p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{holder, head, back}}, fixed(t0.Add(2*time.Second)))
		if (len(p.Starts) == 1 && p.Starts[0].Job == "back") != tc.offer {
			t.Errorf("took %s: starts %+v waiting %+v", tc.took, p.Starts, p.Waiting)
		}
	}
}

func TestRankThenStagesOrderStarts(t *testing.T) {
	m := Machine{ID: "c", OS: "linux", Arch: "amd64", Cores: 4, Slots: 2, RAM: Pool{Free: 60, Capacity: 64, Usage: map[AttemptKey]Usage{}}}
	cpu := "linux/amd64/cpu/host"
	h := []Run{{Platform: cpu, RAM: 1, Took: time.Minute}}
	busy := Job{ID: "busy", Project: "heavy", History: h, Attempts: []Attempt{{Number: 1, Machine: "c", Platform: cpu, Cores: 1, RAM: 1, Started: t0, Live: true}}}
	root := Job{ID: "root", Project: "light", QueuedAt: t0, History: h}
	consumer := Job{ID: "consumer", Project: "light", QueuedAt: t0.Add(time.Second), Continuation: true, History: h}
	heavy := Job{ID: "heavy", Project: "heavy", QueuedAt: t0.Add(2 * time.Second), History: h}
	pol := Policy{Projects: map[string]Project{"heavy": {Weight: 4}}}
	p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{busy, root, consumer, heavy}, Policy: pol}, fixed(t0.Add(3*time.Second)))
	if len(p.Starts) != 1 || p.Starts[0].Job != "heavy" {
		t.Errorf("rank: %+v", p.Starts)
	}
	pol.Projects = nil
	p = Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{busy, root, consumer}, Policy: pol}, fixed(t0.Add(3*time.Second)))
	if len(p.Starts) != 1 || p.Starts[0].Job != "consumer" {
		t.Errorf("continuation: %+v", p.Starts)
	}
	consumer.Continuation = false
	consumer.Front = 1
	p = Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{busy, root, consumer}}, fixed(t0.Add(3*time.Second)))
	if len(p.Starts) != 1 || p.Starts[0].Job != "consumer" {
		t.Errorf("front: %+v", p.Starts)
	}
	root.Deadline = t0.Add(time.Hour)
	consumer.Deadline = t0.Add(2 * time.Hour)
	p = Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{busy, root, consumer}}, fixed(t0.Add(3*time.Second)))
	if len(p.Starts) != 1 || p.Starts[0].Job != "root" {
		t.Errorf("deadline: %+v", p.Starts)
	}
}

func TestRetryIsSizedByItsLostPeak(t *testing.T) {
	plat := "linux/arm64/cuda/unified"
	m := Machine{ID: "u", OS: "linux", Arch: "arm64", Cores: 16, RAM: Pool{Free: 25, Capacity: 115, Usage: map[AttemptKey]Usage{}},
		Cards: []Card{{ID: "0", Backend: "cuda", Unified: true}}}
	j := Job{ID: "r", Project: "p", Needs: Needs{Backends: []string{"any"}}, History: []Run{{Platform: plat, RAM: 5, Took: time.Minute}},
		Attempts: []Attempt{{Number: 1, Machine: "u", Platform: plat, RAM: 5, HighWaterRAM: 26, Ended: "lost"}}}
	if p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{j}}, fixed(t0)); len(p.Starts) != 0 {
		t.Errorf("25 free admitted a 26 GiB retry: %+v", p.Starts)
	}
	m.RAM.Free = 26
	if p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{j}}, fixed(t0)); len(p.Starts) != 1 || p.Starts[0].RAM != 26 || p.Starts[0].PriorPeak != 26 {
		t.Errorf("retry at 26: %+v", p.Starts)
	}
}

func TestMemoryStopTakesTheNewestOvershooter(t *testing.T) {
	plat := "linux/arm64/cuda/unified"
	m := Machine{ID: "u", OS: "linux", Arch: "arm64", Cores: 16, RAM: Pool{Free: 10, Forecast: f64(-5), Capacity: 115, Usage: map[AttemptKey]Usage{
		{"old", 1}: {Footprint: 20, HighWater: 20, Sampled: true}, {"new", 1}: {Footprint: 20, HighWater: 20, Sampled: true}}},
		Cards: []Card{{ID: "0", Backend: "cuda", Unified: true}}}
	mk := func(id string, at time.Time) Job {
		return Job{ID: id, Project: "p", Resumable: true, Needs: Needs{Backends: []string{"any"}},
			Attempts: []Attempt{{Number: 1, Machine: "u", Platform: plat, Devices: []string{"0"}, Cores: 1, RAM: 5, Started: at, Live: true}}}
	}
	p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{mk("old", t0), mk("new", t0.Add(time.Second))}}, fixed(t0.Add(time.Minute)))
	if len(p.Stops) != 1 || p.Stops[0].Job != "new" {
		t.Errorf("stops %+v", p.Stops)
	}
}

func TestYieldMovesPortableWorkOffTheOnlyMachine(t *testing.T) {
	cpu := "linux/amd64/cpu/host"
	gpu := Machine{ID: "gpu", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 40, Capacity: 64, Usage: map[AttemptKey]Usage{}},
		Cards: []Card{{ID: "0", Backend: "cuda", Pool: Pool{Free: 8, Capacity: 8, Usage: map[AttemptKey]Usage{}}}}}
	peer := Machine{ID: "peer", OS: "linux", Arch: "amd64", Cores: 8, RAM: Pool{Free: 64, Capacity: 64, Usage: map[AttemptKey]Usage{}}}
	h := []Run{{Platform: cpu, RAM: 1, Took: time.Hour}}
	saver := Job{ID: "saver", Project: "p", Resumable: true, Saved: true, Resume: []string{"linux/amd64/cpu"}, Needs: Needs{Cores: 8}, History: h,
		Attempts: []Attempt{{Number: 1, Machine: "gpu", Platform: cpu, Cores: 8, RAM: 1, Started: t0, Live: true}}}
	demand := Job{ID: "demand", Project: "p", QueuedAt: t0.Add(time.Second),
		Needs:   Needs{Backends: []string{"cuda"}, Reasons: map[string]string{"backend:cuda": "the kernels are CUDA-only"}},
		History: []Run{{Platform: "linux/amd64/cuda/discrete", RAM: 1, Card: 1, Took: time.Minute}}}
	p := Place(Snapshot{Machines: []Machine{gpu}, Jobs: []Job{saver, demand}}, fixed(t0.Add(time.Minute)))
	if len(p.Stops) != 0 {
		t.Fatalf("moved with nowhere to go: %+v", p.Stops)
	}
	p = Place(Snapshot{Machines: []Machine{gpu, peer}, Jobs: []Job{saver, demand}}, fixed(t0.Add(time.Minute)))
	if len(p.Stops) != 1 || p.Stops[0].Job != "saver" || p.Stops[0].Cause != "move" || !p.Stops[0].Save || p.Waiting["demand"].Code != "move" {
		t.Fatalf("stops %+v waiting %+v", p.Stops, p.Waiting)
	}
	saver.Resumable = false
	if p := Place(Snapshot{Machines: []Machine{gpu, peer}, Jobs: []Job{saver, demand}}, fixed(t0.Add(time.Minute))); len(p.Stops) != 0 {
		t.Fatalf("moved work that can't save: %+v", p.Stops)
	}
}
