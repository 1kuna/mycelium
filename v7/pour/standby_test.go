package pour

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// placed puts j on m, as if it had run there for a while.
func (w *world) placed(j *truth, m string) *truth {
	w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))] = [2]uint64{j.ram, 0}
	for _, b := range w.machines {
		w.seen[w.key(j, 0, b.ID)] = contract.Estimate{Duration: j.run[0], Spread: time.Minute, Success: 1, Samples: 9, Cores: j.cores, SaveTime: contract.Unknown}
	}
	w.submit(j)
	j.on = &contract.RunningAttempt{Ref: contract.AttemptRef{Job: j.v.ID, Attempt: 1}, Machine: m, Cores: j.cores, Expected: map[string]uint64{"ram": j.ram},
		StartedAt: t0.Add(-10 * time.Minute), Class: j.v.Class}
	return j
}

func (w *world) copied(j *truth, missing map[string]int64) *truth {
	j.on.CanMove, j.on.Resumable = contract.MoveProgram, true
	j.v.Copy = &contract.JobCopy{Missing: missing, Takeover: 30 * time.Second}
	return j
}

// The machine named is the one a copied job really goes on at when its own is
// lost: it has room, or lower-ranked work there leaves in time.
func TestACopiedJobGoesOnWhereItIsSaid(t *testing.T) {
	t.Parallel()
	for name, c := range map[string]struct {
		missing map[string]int64
		beside  map[string]string // machine -> priority of what fills it
		ram     uint64            // what that work takes, and so how long it takes to leave
		want    string
	}{
		"room at both, and c lacks less":             {map[string]int64{"b": 9, "c": 1}, nil, 0, "c"},
		"c lacks less, but its equals fill it":       {map[string]int64{"b": 9, "c": 1}, map[string]string{"c": "normal"}, 12, "b"},
		"c lacks less, but low work would be in it":  {map[string]int64{"b": 9, "c": 1}, map[string]string{"c": "low"}, 6, "b"},
		"only low work is in the way":                {map[string]int64{"b": 9, "c": 1}, map[string]string{"b": "normal", "c": "low"}, 6, "c"},
		"low work that needs longer than the notice": {map[string]int64{"b": 9, "c": 1}, map[string]string{"b": "normal", "c": "low"}, 12, ""},
		"b has room, but only for the equal on c":    {map[string]int64{"c": 1}, map[string]string{"c": "normal"}, 6, ""},
	} {
		w := newWorld(box("a", 8, 16, "linux"), box("b", 8, 16, "linux"), box("c", 8, 16, "linux"))
		j := w.copied(w.placed(work("job", 5*time.Hour, 4, 10, "linux"), "a"), c.missing)
		if c.ram > 7 { // the rest of the machine is kept by something that stays
			j.ram = 5 * gb
			w.peaks[fmt.Sprint(j.v.Work, "/", contract.VariantKey(j.v.Variants[0]))], j.on.Expected["ram"] = [2]uint64{5 * gb, 0}, 5*gb
		}
		for m, priority := range c.beside {
			o := w.placed(work("on "+m, 5*time.Hour, 8, max(7, c.ram), "linux"), m)
			o.v.Priority, o.on.CanMove, o.on.Resumable = priority, contract.MoveProgram, true
		}
		s := w.snapshot()
		if got := New().Plan(s).Standby["job"]; got != c.want {
			t.Errorf("%s: it would go on at %q, want %q", name, got, c.want)
			continue
		}
		if c.want == "" {
			// The equal could move to b. Even after losing a, the copy
			// must wait for c rather than demand that move.
			if c.beside["c"] == "normal" {
				j.on, j.v.Copy, j.v.CutOff, j.v.Frozen = nil, nil, true, true
				j.v.Allowed = []string{"c"}
				s = w.snapshot()
				s.Machines = s.Machines[1:]
				s.Machines[1].Inventory.Sandbox = []string{contract.SandboxMoves}
				if stops := New().Plan(s).Stops; len(stops) > 0 {
					t.Errorf("%s: stopped an equal: %v", name, stops)
				}
			}
			continue
		}
		j.on, j.v.Copy, j.v.CarryTo, j.v.CutOff = nil, nil, c.want, true
		s = w.snapshot()
		s.Machines = s.Machines[1:]
		pl := New().Plan(s)
		starts := slices.ContainsFunc(pl.Starts, func(st contract.Start) bool { return st.Job == "job" && st.Machine == c.want })
		clears := slices.ContainsFunc(pl.Stops, func(st contract.Stop) bool { return st.Ref.Job == "on "+c.want })
		if !starts && !clears {
			t.Errorf("%s: once a was lost it neither started at %s nor had room made there: %+v", name, c.want, pl.Reasons["job"])
		}
	}
}

// The jobs of one machine come together, so they are not all sent to the same
// room. Those of two machines may be.
func TestCopiedJobsShareTheRoom(t *testing.T) {
	t.Parallel()
	w := newWorld(box("a", 16, 32, "linux"), box("b", 8, 16, "linux"), box("c", 8, 16, "linux"), box("d", 8, 16, "linux"))
	on := func(id, m string) {
		missing := map[string]int64{"b": 1, "c": 2}
		w.copied(w.placed(work(id, 5*time.Hour, 4, 10, "linux"), m), missing)
	}
	on("one", "a")
	on("two", "a")
	on("three", "a")
	on("other", "d")
	if got, want := New().Plan(w.snapshot()).Standby, map[string]string{"one": "b", "three": "c", "other": "b"}; !maps.Equal(got, want) {
		t.Errorf("%v, want %v", got, want)
	}
}

// Naming a machine changes nothing else: no start, stop or claim differs.
func TestStandingByCostsNothing(t *testing.T) {
	t.Parallel()
	named := 0
	for seed := range uint64(60) {
		r := rand.New(rand.NewPCG(seed, 24))
		w := randomWorld(r)
		for step := range 25 {
			w.submit(randomJob(r, fmt.Sprintf("j%02d", step)))
			s := w.snapshot()
			for i := range s.Jobs {
				s.Jobs[i].Copy = nil
			}
			want := New().Plan(s)
			for i := range s.Jobs {
				if v := &s.Jobs[i]; v.Running != nil && r.IntN(2) == 0 {
					v.Copy = &contract.JobCopy{Missing: map[string]int64{}, Takeover: time.Minute}
					for _, m := range s.Machines {
						if m.ID != v.Running.Machine {
							v.Copy.Missing[m.ID] = int64(r.IntN(3))
						}
					}
				}
			}
			got := New().Plan(s)
			named += len(got.Standby)
			for id, m := range got.Standby {
				if m == w.jobs[id].on.Machine {
					t.Fatalf("seed %d: %s stands by for itself", seed, id)
				}
			}
			if got.Standby = nil; !reflect.DeepEqual(got, want) {
				t.Fatalf("seed %d, step %d: the plan differs", seed, step)
			}
			w.step(t, time.Duration(1+r.IntN(60))*time.Second)
		}
	}
	if named < 100 {
		t.Fatalf("only %d named, so this proves little", named)
	}
}

func TestCopyDestinationNeedsRoomToLaunch(t *testing.T) {
	for _, kind := range []string{"cores", "card", "disk", "setups", "policy", "pin"} {
		t.Run(kind, func(t *testing.T) {
			card := gpu("one", "cuda", 16)
			w := newWorld(box("a", 8, 32, "linux", card), box("b", 2, 64, "linux"), box("c", 8, 16, "linux", card))
			j := work("job", time.Hour, 4, 3, "linux")
			b := &w.machines[1]
			switch kind {
			case "cores":
				j.v.Variants[0].MinCPUCores = 4
			case "card":
				onGPU(j, "cuda", 4)
				j.v.Variants[0].FirstRunDevice = 4 * gb
			case "disk":
				j.v.PrivateDisk.ScratchBytes = 4 * gb
				b.Sample.Disk[0].RoomBytes = gb
			case "setups":
				b.SetupPermits = 1
				b.BuildRAM = gb
			case "policy":
				j.v.Allowed = []string{"a", "c"}
			case "pin":
				j.v.PinHost = "c"
			}
			w.copied(w.placed(j, "a"), map[string]int64{"b": 0, "c": 1})
			if kind == "card" {
				j.on.Devices = []string{"one"}
				j.on.Expected["one"] = 4 * gb
			}
			if got := New().Plan(w.snapshot()).Standby["job"]; got != "c" {
				t.Fatalf("named %q, want c", got)
			}
		})
	}
}

func TestCopyDestinationSpendsDiskOncePerLoss(t *testing.T) {
	w := newWorld(box("a", 16, 64, "linux"), box("b", 16, 64, "linux"), box("c", 16, 64, "linux"))
	w.machines[1].Sample.Disk[0].RoomBytes = 10 * gb
	for _, id := range []string{"one", "two", "three"} {
		j := work(id, time.Hour, 1, 2, "linux")
		j.v.PrivateDisk.ScratchBytes = 3 * gb
		j.v.SetupDisk = &contract.SetupDisk{Cache: map[string]uint64{"shared": 3 * gb}}
		w.copied(w.placed(j, "a"), map[string]int64{"b": 1, "c": 2})
	}
	if got, want := New().Plan(w.snapshot()).Standby, map[string]string{"one": "b", "three": "b", "two": "c"}; !maps.Equal(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
