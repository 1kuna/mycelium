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

func TestFitRechecksExactStartAndLocalReservations(t *testing.T) {
	m, j := testHost("worker"), testJob("work", 40)
	m.Host = "physical"
	sibling := testHost("sibling")
	sibling.Host = m.Host
	m.Devices = []Device{
		{ID: "0", Backend: "gpu", Memory: Memory{Total: 16, Free: 16, Fixed: true}},
		{ID: "1", Backend: "gpu", Memory: Memory{Total: 16, Free: 16, Fixed: true}},
	}
	j.Variants[0].Backend = "gpu"
	j.Variants[0].DeviceRAM = Size{Peak: 8}
	j.Variants[0].DiskBytes = map[string]int64{"work": 20}
	s := Snapshot{Machines: []Machine{m, sibling}, Jobs: []Job{j}}
	plan := Place(s, &testClock{})
	if len(plan.Starts) != 1 {
		t.Fatalf("expected a start: %+v", plan)
	}
	start := plan.Starts[0]
	if wait := Fit(s, start); wait.Kind != "" {
		t.Fatalf("unchanged facts refused: %+v", wait)
	}
	device := &s.Machines[0].Devices[0]
	if device.ID != start.Devices[0] {
		t.Fatalf("expected stable device tie: %+v", start)
	}
	device.Memory.Free = 2
	if wait := Fit(s, start); wait.Kind != WaitingForMemory || wait.Pool != "0" {
		t.Fatalf("selected card shortage lost: %+v", wait)
	}
	device.Memory.Free = 16
	s.Reserved = []Start{{Machine: sibling.ID, Cores: 1, RAM: 60}}
	if wait := Fit(s, start); wait.Kind != WaitingForMemory || wait.Pool != "ram" {
		t.Fatalf("sibling reservation not charged: %+v", wait)
	}
	s.Reserved = []Start{{Machine: m.ID, Cores: 1, DiskBytes: map[string]int64{"work": 50}}}
	if wait := Fit(s, start); wait.Kind != NeedsOwner || wait.Pool != "disk" {
		t.Fatalf("reserved output bytes not charged: %+v", wait)
	}
}
