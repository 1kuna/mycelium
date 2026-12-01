package planner

import (
	"reflect"
	"testing"
	"time"
)

type testClock struct {
	at    time.Time
	reads int
}

func (c *testClock) Now() time.Time {
	c.reads++
	return c.at
}

func testHost(id string) Machine {
	return Machine{ID: id, OS: "linux", Arch: "arm64", Cores: 4,
		RAM:   Memory{Total: 100, Free: 80, Measured: true},
		Disks: []Disk{{ID: "work", Free: 100, Floor: 40, Measured: true}}}
}

func testJob(id string, bytes int64) Job {
	return Job{ID: id, Project: "fixture", Tier: Normal,
		Variants: []Variant{{ID: "native", Backend: "cpu", Cores: 1, RAM: Size{Peak: bytes}}}}
}

func testDevice(id string, total int64) Device {
	return Device{ID: id, Backend: "accelerator", Memory: Memory{Total: total, Free: total, Measured: true}}
}

func TestPlaceKeepsConstrainedCapacityAndOrdersWork(t *testing.T) {
	a, b := testHost("a"), testHost("b")
	a.Cores, b.Cores = 2, 1
	a.Devices = []Device{testDevice("card-a", 8), testDevice("card-b", 12)}
	high, gpu, pinned, extra := testJob("priority", 10), testJob("gpu", 10), testJob("pinned", 10), testJob("extra", 10)
	high.Tier = Production
	gpu.Variants[0].Backend, gpu.Variants[0].DeviceRAM.Peak = "accelerator", 8
	pinned.Variants = []Variant{gpu.Variants[0]}
	pinned.Variants[0].DeviceIDs = []string{"card-a"}
	extra.Project = "other"
	gpu.Continuation = true
	extra.QueuedAt = time.Unix(1, 0)
	p := Place(Snapshot{Machines: []Machine{a, b}, Jobs: []Job{pinned, high, extra, gpu}}, &testClock{})
	want := []Start{
		{Job: high.ID, Machine: b.ID, Variant: "native", Cores: 1, RAM: 10},
		{Job: gpu.ID, Machine: a.ID, Variant: "native", Cores: 1, RAM: 10, Devices: []string{"card-b"}, DeviceRAM: []int64{8}},
		{Job: extra.ID, Machine: a.ID, Variant: "native", Cores: 1, RAM: 10},
	}
	if !reflect.DeepEqual(p.Starts, want) || p.Waiting[pinned.ID].Kind != StartingSoon {
		t.Fatalf("unexpected priority, scarcity or fair-share decision: %+v", p)
	}
	s := Snapshot{Machines: []Machine{a, b}, Jobs: []Job{pinned, high, gpu}}
	p = Place(s, &testClock{})
	if len(p.Starts) != 3 || p.Starts[2].Devices[0] != "card-a" {
		t.Fatalf("constrained card was avoidably idle: %+v", p)
	}
}

func TestPlaceDebitsAReservedYieldDestination(t *testing.T) {
	host := testHost("worker")
	job := testJob("waiting", 10)
	s := Snapshot{Machines: []Machine{host}, Jobs: []Job{job},
		Reserved: []Start{{Machine: host.ID, RAM: 75}}}
	got := Place(s, &testClock{})
	if len(got.Starts) != 0 || got.Waiting[job.ID].Kind != WaitingForMemory {
		t.Fatalf("used room promised to a destination: %+v", got)
	}
}

func TestPlaceAvoidanceOrdersAndExpires(t *testing.T) {
	a, b := testHost("a"), testHost("b")
	j := testJob("job", 1)
	at := time.Unix(10, 0)
	j.AvoidUntil = map[string]time.Time{a.ID: at.Add(time.Second)}
	j.Estimates = map[string]Estimate{a.ID: {Runtime: time.Second, Cached: true}, b.ID: {Runtime: time.Minute}}
	for _, tc := range []struct {
		machines []Machine
		now      time.Time
		want     string
	}{
		{[]Machine{a, b}, at, b.ID},
		{[]Machine{b, a}, at.Add(time.Second), a.ID},
		{[]Machine{a}, at, a.ID},
	} {
		p := Place(Snapshot{Machines: tc.machines, Jobs: []Job{j}}, &testClock{at: tc.now})
		if len(p.Starts) != 1 || p.Starts[0].Machine != tc.want {
			t.Errorf("want machine %s: %+v", tc.want, p)
		}
	}
}

func TestPlacePreferredDeviceAndFallback(t *testing.T) {
	m := testHost("worker")
	m.Devices = []Device{testDevice("card-a", 8), testDevice("card-b", 8)}
	j := testJob("preferred", 1)
	j.Variants = []Variant{
		{ID: "a", Backend: "accelerator", DeviceIDs: []string{"card-a"}, DeviceRAM: Size{Peak: 1}, RAM: Size{Peak: 1}, PreferenceMisses: 1, HintsFit: true},
		{ID: "b", Backend: "accelerator", DeviceIDs: []string{"card-b"}, DeviceRAM: Size{Peak: 1}, RAM: Size{Peak: 1}},
	}
	for _, want := range []string{"card-b", "card-a"} {
		p := Place(Snapshot{Machines: []Machine{m}, Jobs: []Job{j}}, &testClock{})
		if len(p.Starts) != 1 || !reflect.DeepEqual(p.Starts[0].Devices, []string{want}) {
			t.Fatalf("want offer on %s, got %+v", want, p)
		}
		m.Devices[1].OffLimits = true
	}
}

func TestPlaceSharesRAMAcrossWorkerViews(t *testing.T) {
	a, b := testHost("a"), testHost("b")
	a.Host, b.Host = "shared", "shared"
	a.SingleBatch, b.SingleBatch = true, true
	one, two := testJob("one", 50), testJob("two", 50)
	one.Variants[0].Machine, two.Variants[0].Machine = a.ID, b.ID
	p := Place(Snapshot{Machines: []Machine{a, b}, Jobs: []Job{one, two}}, &testClock{})
	if len(p.Starts) != 1 || p.Starts[0].Job != one.ID || p.Waiting[two.ID].Kind != WaitingForMemory {
		t.Fatalf("the second worker spent the same host RAM: %+v", p)
	}
}

func TestPlaceRehomesAnOfferToFillAFreeSlot(t *testing.T) {
	a, b, c := testHost("a"), testHost("b"), testHost("c")
	a.Cores, b.Cores, c.Cores = 1, 1, 1
	one, two, three := testJob("one", 1), testJob("two", 1), testJob("three", 1)
	setHosts := func(j *Job, first, second string) {
		v := j.Variants[0]
		j.Variants = []Variant{v, v}
		j.Variants[0].Machine, j.Variants[1].Machine = first, second
	}
	setHosts(&one, a.ID, b.ID)
	setHosts(&two, b.ID, c.ID)
	setHosts(&three, a.ID, b.ID)
	one.QueuedAt, two.QueuedAt, three.QueuedAt = time.Unix(1, 0), time.Unix(2, 0), time.Unix(3, 0)
	p := Place(Snapshot{Machines: []Machine{a, b, c}, Jobs: []Job{one, two, three}}, &testClock{})
	if len(p.Starts) != 3 || len(p.Waiting) != 0 || p.Starts[1].Machine != c.ID || p.Starts[2].Machine != b.ID {
		t.Fatalf("an offer could move into spare capacity: %+v", p)
	}
}

func TestPlaceRehomesSeveralOffersToFillAFreeSlot(t *testing.T) {
	machines := []Machine{testHost("a"), testHost("b"), testHost("c"), testHost("d")}
	for i := range machines {
		machines[i].Cores = 1
	}
	jobs := []Job{testJob("one", 1), testJob("two", 1), testJob("three", 1), testJob("four", 1)}
	hosts := [][2]string{{"a", "c"}, {"c", "d"}, {"a", "b"}, {"a", "b"}}
	for i := range jobs {
		jobs[i].QueuedAt = time.Unix(int64(i+1), 0)
		v := jobs[i].Variants[0]
		jobs[i].Variants = []Variant{v, v}
		jobs[i].Variants[0].Machine, jobs[i].Variants[1].Machine = hosts[i][0], hosts[i][1]
	}
	p := Place(Snapshot{Machines: machines, Jobs: jobs}, &testClock{})
	if len(p.Starts) != 4 || len(p.Waiting) != 0 {
		t.Fatalf("two offers can move to fill all slots: %+v", p)
	}
	for i, want := range []string{"c", "d", "b", "a"} {
		if p.Starts[i].Machine != want {
			t.Fatalf("start %d: want machine %s, got %+v", i, want, p.Starts[i])
		}
	}
}

func TestPlaceUsesOptedInFallbackOnlyWithoutAnAcceleratorRoute(t *testing.T) {
	a, b := testHost("a"), testHost("b")
	b.Devices = []Device{testDevice("card", 10)}
	j := testJob("work", 1)
	gpu := j.Variants[0]
	gpu.Backend, gpu.DeviceRAM.Peak = "accelerator", 1
	j.Variants[0].Fallback = true
	j.Variants = append(j.Variants, gpu)
	s := Snapshot{Machines: []Machine{a, b}, Jobs: []Job{j}}
	p := Place(s, &testClock{})
	if len(p.Starts) != 1 || p.Starts[0].Machine != b.ID {
		t.Fatalf("expected the accelerator over CPU fallback: %+v", p)
	}
	s.Machines[1].Departed = true
	p = Place(s, &testClock{})
	if len(p.Starts) != 1 || p.Starts[0].Machine != a.ID {
		t.Fatalf("expected opted-in CPU fallback: %+v", p)
	}
}
