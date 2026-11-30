package planner

import "testing"

func TestPlaceDecidesFromFacts(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Machine, *Job)
		wait Wait
	}{
		{"learned peak overrides hint", func(_ *Machine, j *Job) { j.Variants[0].RAM.Hint = 1000 }, ""},
		{"first estimate limited to reach", func(_ *Machine, j *Job) { j.Variants[0].RAM = Size{Hint: 1000} }, ""},
		{"combined margin is maximum", func(m *Machine, j *Job) {
			m.RAM.OwnerReserve, m.RAM.IdleBurst, m.RAM.StopMargin = 20, 15, 10
			j.Variants[0].RAM.Peak = 60
		}, ""},
		{"reserve", func(m *Machine, j *Job) { m.RAM.OwnerReserve, j.Variants[0].RAM.Peak = 20, 61 }, WaitingForMemory},
		{"no sample", func(m *Machine, _ *Job) { m.RAM.Measured = false }, WaitingForMemory},
		{"retry does not fit above its last failed estimate", func(m *Machine, j *Job) {
			m.RAM.Free = 50
			j.Variants[0].RAM = Size{Peak: 45, Raised: 100, RetryFloor: 50}
		}, WaitingForMemory},
		{"physical", func(_ *Machine, j *Job) { j.Variants[0].RAM.Peak = 101 }, CannotRun},
		{"declared minimum exceeds physical RAM", func(_ *Machine, j *Job) { j.Variants[0].RAM.Minimum = 101 }, CannotRun},
		{"declared minimum exceeds free RAM", func(_ *Machine, j *Job) { j.Variants[0].RAM.Minimum = 81 }, WaitingForMemory},
		{"disk floor after planned writes", func(_ *Machine, j *Job) { j.Variants[0].DiskBytes = map[string]int64{"work": 61} }, NeedsOwner},
		{"no disk sample", func(m *Machine, _ *Job) { m.Disks = nil }, NeedsOwner},
		{"slice size", func(m *Machine, _ *Job) { m.Slice = &Slice{Memory: 9} }, CannotRun},
		{"slice tier", func(m *Machine, _ *Job) { m.Slice = &Slice{Memory: 60, Tiers: []Tier{Test}} }, CannotRun},
		{"departed", func(m *Machine, _ *Job) { m.Departed = true }, CannotRun},
		{"off limits", func(m *Machine, _ *Job) { m.OffLimits = true }, CannotRun},
		{"owner", func(m *Machine, _ *Job) { m.OwnerUnavailable = true }, NeedsOwner},
		{"preparing", func(_ *Machine, j *Job) { j.Variants[0].Preparing = true }, Preparing},
		{"isolation", func(_ *Machine, j *Job) { j.Isolation = []string{"sandbox"} }, CannotRun},
		{"os", func(_ *Machine, j *Job) { j.Variants[0].OS = "darwin" }, CannotRun},
		{"architecture", func(_ *Machine, j *Job) { j.Variants[0].Arch = "amd64" }, CannotRun},
		{"backend", func(_ *Machine, j *Job) { j.Variants[0].Backend = "accelerator" }, CannotRun},
		{"reasoned hard requirement", func(_ *Machine, j *Job) {
			j.Requirement = Requirement{Category: "data_residency", Explanation: "locally held inputs", Machines: []string{"other"}}
		}, CannotRun},
		{"unreasoned pin", func(_ *Machine, j *Job) {
			j.Requirement = Requirement{Category: "data_residency", Machines: []string{"other"}}
		}, ""},
		{"cores", func(m *Machine, _ *Job) { m.Cores = 0 }, StartingSoon},
		{"explicit pause", func(_ *Machine, j *Job) { j.Wait = PausedByYou }, PausedByYou},
		{"upstream", func(_ *Machine, j *Job) { j.Wait = WaitingUpstream }, WaitingUpstream},
		{"job owner", func(_ *Machine, j *Job) { j.Wait = NeedsYou }, NeedsYou},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, j := testHost("worker"), testJob("work", 10)
			tc.edit(&m, &j)
			p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{j}}, &testClock{})
			if tc.wait == "" {
				if len(p.Starts) != 1 || len(p.Waiting) != 0 {
					t.Fatalf("expected one start: %+v", p)
				}
			} else if len(p.Starts) != 0 || len(p.Waiting) != 1 || p.Waiting[j.ID].Kind != tc.wait {
				t.Fatalf("expected one %q: %+v", tc.wait, p)
			}
		})
	}
}
