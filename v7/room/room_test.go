package room

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"mycelium/v7/contract"
)

const gb = 1 << 30

var now = time.Unix(1e9, 0)

func job(id, class string, granted uint64) contract.RunningAttempt {
	return contract.RunningAttempt{Ref: contract.AttemptRef{Job: id, Attempt: 1}, Class: class, StartedAt: now.Add(-time.Minute), Expected: map[string]uint64{"ram": granted * gb}}
}

func reading(id string, foot, peak uint64, growth float64) contract.AttemptReading {
	return contract.AttemptReading{Ref: contract.AttemptRef{Job: id, Attempt: 1}, Footprint: map[string]uint64{"ram": foot * gb}, HighWater: map[string]uint64{"ram": peak * gb},
		Growth: map[string]float64{"ram": growth * gb}}
}

// box has free GiB left of size, 2 of which it never lends.
func box(size, free uint64, running ...contract.RunningAttempt) *contract.MachineView {
	return &contract.MachineView{Running: running, Sample: contract.Sample{At: now, Relieves: true,
		Pools: []contract.Pool{{Name: "ram", CapacityBytes: size * gb, FreeBytes: free * gb, ReserveBytes: 2 * gb}}}}
}

func TestWhatAJobCountsFor(t *testing.T) {
	known := func(a contract.RunningAttempt, n uint64) contract.RunningAttempt {
		a.Known = map[string]uint64{"ram": n * gb}
		return a
	}
	guess := func(class string) contract.RunningAttempt {
		a := job("a", class, 16)
		a.Guessed = true
		return a
	}
	stated, launching := guess("test"), guess("test")
	stated.Stated, launching.Launching = []string{"ram"}, true
	none, small, level := contract.AttemptReading{}, reading("a", 1, 1, 0), reading("a", 4, 6, 0)
	for _, c := range []struct {
		name       string
		a          contract.RunningAttempt
		rd         *contract.AttemptReading
		need, full int64
	}{
		{"it has just been granted", guess("test"), nil, 16, 16},
		{"it has taken nothing yet", guess("test"), &contract.AttemptReading{Growth: map[string]float64{"ram": 0}}, 16, 16},
		{"nobody can say how it grows", guess("test"), &contract.AttemptReading{Footprint: small.Footprint}, 16, 16},
		{"it stays level", guess("test"), &small, 1, 16},
		{"it had more before", guess("test"), &level, 6, 16},
		{"it grows a little", guess("test"), ptr(reading("a", 4, 4, 1.0/60)), 5, 16},
		{"it climbs", guess("test"), ptr(reading("a", 4, 4, 1)), 16, 16},
		{"its size was no guess", job("a", "test", 16), &small, 16, 16},
		{"its author stated it", stated, &small, 16, 16},
		{"its command has not begun", launching, &small, 16, 16},
		{"it has turned out to need less", known(guess("test"), 3), nil, 3, 16},
		{"it has turned out to need more", known(guess("test"), 20), nil, 20, 20},
		{"it has passed its grant", job("a", "test", 16), ptr(reading("a", 18, 19, 0)), 19, 19},
		{"production", guess("production"), &small, 16, 16},
		{"production has turned out to need less", known(guess("production"), 3), &small, 16, 16},
		{"production has passed its grant", guess("production"), ptr(reading("a", 18, 19, 0)), 19, 19},
	} {
		n := Of(&c.a, c.rd, now)
		if n.Need["ram"] != c.need*gb || n.Full["ram"] != c.full*gb {
			t.Errorf("%s: needs %.1f GiB, in full %.1f, want %d and %d", c.name, float64(n.Need["ram"])/gb, float64(n.Full["ram"])/gb, c.need, c.full)
		}
	}
	gone := job("a", "test", 16)
	gone.Exited = true
	if n := Of(&gone, nil, now); len(n.Need)+len(n.Full) != 0 {
		t.Errorf("one that has gone still counts for %+v", n)
	}
	if n := Of(&gone, &none, now); n.Need["ram"] != 16*gb {
		t.Errorf("one whose processes are still read counts for %+v", n)
	}
}

func ptr[T any](v T) *T { return &v }

// What several launches need together is what has to be there, however little
// each lacks by itself.
func TestLaunchesShareTheRoom(t *testing.T) {
	for _, c := range []struct {
		free uint64
		n    int
		ok   bool
	}{{30, 1, true}, {30, 2, true}, {29, 2, false}, {17, 2, false}, {16, 1, true}, {15, 1, false}} {
		var line []contract.RunningAttempt
		for i := range c.n {
			line = append(line, job(fmt.Sprint(i), "test", 14))
		}
		why, short := Refuses(box(32, c.free, line...), "", nil, now)
		if (why == "") != c.ok {
			t.Errorf("%d launches of 14 GiB with %d free, 2 of it the reserve: %q", c.n, c.free, why)
		}
		if want := uint64(max(0, 2+14*c.n-int(c.free))) * gb; short != want {
			t.Errorf("%d launches with %d GiB free: short %d bytes, want %d", c.n, c.free, short, want)
		}
	}
}

// A guess leaves room for others as long as someone can take it back, and
// never beside production.
func TestGuessesCountInFullBesideProduction(t *testing.T) {
	guess := job("guess", "test", 15)
	guess.Guessed = true
	for _, c := range []struct {
		name     string
		relieves bool
		beside   string
		want     uint64
	}{{"alone", true, "", 29}, {"its worker can't make room", false, "", 15}, {"beside a test", true, "test", 25}, {"beside production", true, "production", 11}} {
		m := box(32, 31, guess)
		m.Sample.Relieves, m.Sample.Attempts = c.relieves, []contract.AttemptReading{reading("guess", 1, 1, 0)}
		if c.beside != "" {
			m.Running = append(m.Running, job("other", c.beside, 4))
		}
		if got := RAM(m, now); got != c.want*gb {
			t.Errorf("%s: %.1f GiB left, want %d", c.name, float64(got)/gb, c.want)
		}
	}
}

// Whatever is there and however it is read: while production runs, all that was
// granted fits beside what other programs hold, if it did when each launched.
func TestGrantsFitBesideProduction(t *testing.T) {
	r := rand.New(rand.NewPCG(25, 12))
	seen := 0
	for range 20000 {
		size := 8 + r.Uint64N(120)
		others := r.Uint64N(size / 2)
		m := box(size, size-others)
		sum := others + 2
		var last string
		for i := range 1 + r.IntN(6) {
			a := job(fmt.Sprint(i), []string{"production", "test", "experiment"}[r.IntN(3)], 1+r.Uint64N(size/2))
			if a.Guessed = r.IntN(2) == 0; r.IntN(3) == 0 {
				a.Known = map[string]uint64{"ram": (1 + r.Uint64N(a.Expected["ram"]/gb)) * gb}
			}
			m.Running, last = append(m.Running, a), a.Ref.Job
			sum += a.Expected["ram"] / gb
			if r.IntN(4) > 0 && i > 0 {
				foot := r.Uint64N(m.Running[i-1].Expected["ram"]/gb + 1)
				m.Sample.Attempts = append(m.Sample.Attempts, reading(m.Running[i-1].Ref.Job, foot, foot, r.Float64()/60))
				m.Sample.Pools[0].FreeBytes -= min(m.Sample.Pools[0].FreeBytes, foot*gb)
			}
		}
		if why, _ := Refuses(m, "", nil, now); why != "" || !InFull(m) {
			continue
		}
		if seen++; sum > size {
			t.Fatalf("%s launches where %d GiB were granted or held of %d: %+v", last, sum, size, m.Running)
		}
	}
	if seen < 1000 {
		t.Fatalf("only %d launches beside production", seen)
	}
}

// A CUDA launch beside others on a unified machine can't use file cache that
// its worker can't free. One by itself can.
func TestASharedCardNeedsItsRAMAtOnce(t *testing.T) {
	for _, c := range []struct {
		devices []string
		cache   uint64
		short   uint64
	}{{[]string{"cuda:0"}, 30, 0}, {[]string{"cuda:0"}, 60, 12}, {nil, 60, 0}} {
		m := box(120, 100, job("a", "test", 20), job("b", "test", 30))
		m.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
		m.Sample.Pools[0].ReclaimableBytes = c.cache * gb
		m.Running[0].Devices, m.Running[1].Devices = []string{"cuda:0"}, c.devices
		if got := Short(m, c.devices, now); got != c.short*gb {
			t.Errorf("%v with %d GiB of cache: %.1f GiB short, want %d", c.devices, c.cache, float64(got)/gb, c.short)
		}
		if why, hostShort := Refuses(m, "", c.devices, now); (why == "") != (c.short == 0) || hostShort != 0 {
			t.Errorf("%v with %d GiB of cache: %q", c.devices, c.cache, why)
		}
	}
}
