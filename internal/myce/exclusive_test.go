package myce

import (
	"strings"
	"testing"
	"time"
)

// exclusiveDeviceTrace runs one card-sharing scenario on a single measured
// 32 GiB CUDA card and names the job each check-in offers ("-" for none). mark sets
// the exclusive request on one job.
func exclusiveDeviceTrace(t *testing.T, mark func(*Spec)) string {
	t.Helper()
	q, clock := fixture(t)
	m := sharedDiscreteMachine("cuda")
	m.Devices[0].TotalMemoryGB, m.Devices[0].BudgetGB, m.Devices[0].FreeMemoryGB = 32, 32, 32
	m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
	m.HostMemoryBudgetGB = 64
	named := func(name string, exclusive bool) Spec {
		s := sharedSpec("experiment", 1)
		s.SubmissionKey = name // One name keeps one memory-evidence identity.
		s.Needs.Platform = Platform{Required: []string{"cuda"}}
		if exclusive {
			mark(&s)
		}
		return s
	}
	var trace []string
	var running []*Job
	offer := func() {
		clock.Advance(time.Second)
		j := assignedJob(r5Check(t, q, m, r5RAM(64, 64), running...))
		if j == nil {
			trace = append(trace, "-")
			return
		}
		trace = append(trace, j.Spec.SubmissionKey)
		if err := q.Started(result(j, false)); err != nil {
			t.Fatal(err)
		}
		running = append(running, job(t, q, j.ID))
	}
	finishAll := func() {
		clock.Advance(time.Second)
		for _, j := range running {
			r5Clean(t, q, j, memoryRunPool{PeakGB: 1, Complete: true}, memoryRunPool{PeakGB: 2, Complete: true})
		}
		running = nil
	}
	// One complete run measures the card so later attempts may share it.
	submit(t, q, named("calibration", false))
	offer()
	finishAll()
	submit(t, q, named("holder", false))
	offer()
	clock.Advance(time.Second)
	submit(t, q, named("exclusive", true))
	clock.Advance(time.Second)
	submit(t, q, named("sharer", false))
	offer() // The exclusive job cannot join the held card.
	offer()
	finishAll()
	offer()
	clock.Advance(time.Second)
	submit(t, q, named("late", false))
	offer() // Nothing joins an exclusive job's card.
	finishAll()
	offer()
	return strings.Join(trace, " ")
}

// Main's placement, recorded by running this scenario on main eac74e85d with
// the wire and advanced exclusive_device spellings. The control marks
// nothing, so the jobs share the card.
const (
	mainExclusiveDeviceTrace = "calibration holder sharer - exclusive - late"
	mainSharedTrace          = "calibration holder exclusive sharer - late -"
)

func TestExclusiveDevicePlacementMatchesMain(t *testing.T) {
	if got := exclusiveDeviceTrace(t, func(*Spec) {}); got != mainSharedTrace {
		t.Errorf("control: offers %q, main offers %q", got, mainSharedTrace)
	}
	for name, mark := range map[string]func(*Spec){
		"wire exclusive_device":     func(s *Spec) { s.ExclusiveDevice = true },
		"advanced exclusive_device": func(s *Spec) { s.Advanced = &Advanced{ExclusiveDevice: true} },
		"advanced exclusive device": func(s *Spec) { s.Advanced = &Advanced{Exclusive: "device"} },
	} {
		if got := exclusiveDeviceTrace(t, mark); got != mainExclusiveDeviceTrace {
			t.Errorf("%s: offers %q, main offers %q", name, got, mainExclusiveDeviceTrace)
		}
	}
}

// hostTrace drives measured single-card jobs on one or more one-card CUDA
// hosts and records each offer as "host:key" ("host:-" for none).
type hostTrace struct {
	t        *testing.T
	q        *Queue
	clock    *fakeClock
	machines map[string]Machine
	running  map[string][]*Job
	trace    []string
}

func newHostTrace(t *testing.T, ids ...string) *hostTrace {
	q, clock := fixture(t)
	h := &hostTrace{t: t, q: q, clock: clock, machines: map[string]Machine{}, running: map[string][]*Job{}}
	for _, id := range ids {
		m := sharedDiscreteMachine("cuda")
		m.ID, m.HostID, m.Session = id, id, "session-"+id
		m.Devices[0].Identity = "card-" + id
		m.Devices[0].TotalMemoryGB, m.Devices[0].BudgetGB, m.Devices[0].FreeMemoryGB = 32, 32, 32
		m.Capabilities = append(m.Capabilities, pooledMemoryCapability, sampledMemoryCapability)
		m.HostMemoryBudgetGB = 64
		h.machines[id] = m
		r5Check(t, q, m, r5RAM(64, 64)) // Every host is known before work arrives.
	}
	// One complete measured run lets later attempts share a card.
	h.submit("calibration", false, ids[0])
	h.offer(ids[0])
	h.finish(ids[0])
	h.trace = nil
	return h
}

func (h *hostTrace) submit(key string, whole bool, pin string) {
	h.t.Helper()
	h.clock.Advance(time.Second)
	s := sharedSpec("experiment", 1)
	s.SubmissionKey = key // One name keeps one memory-evidence identity.
	s.Needs.Platform = Platform{Required: []string{"cuda"}}
	if whole || pin != "" {
		s.Advanced = &Advanced{}
		if whole {
			s.Advanced.Exclusive = "host"
		}
		if pin != "" {
			s.Advanced.Pin = &Pin{Host: pin, Reason: "architecture: qualify this machine alone"}
		}
	}
	submit(h.t, h.q, s)
}

func (h *hostTrace) offer(id string) {
	h.t.Helper()
	h.clock.Advance(time.Second)
	j := assignedJob(r5Check(h.t, h.q, h.machines[id], r5RAM(64, 64), h.running[id]...))
	if j == nil {
		h.trace = append(h.trace, id+":-")
		return
	}
	h.trace = append(h.trace, id+":"+j.Spec.SubmissionKey)
	if err := h.q.Started(result(j, false)); err != nil {
		h.t.Fatal(err)
	}
	h.running[id] = append(h.running[id], job(h.t, h.q, j.ID))
}

func (h *hostTrace) finish(id string) {
	h.t.Helper()
	h.clock.Advance(time.Second)
	for _, j := range h.running[id] {
		r5Clean(h.t, h.q, j, memoryRunPool{PeakGB: 1, Complete: true}, memoryRunPool{PeakGB: 2, Complete: true})
	}
	h.running[id] = nil
}

func (h *hostTrace) String() string { return strings.Join(h.trace, " ") }

// A whole-host job waits for its one host to empty, nothing new starts there
// meanwhile, and nothing is admitted beside it. Without the field the same
// jobs share the host.
func TestExclusiveHostHoldsItsOnlyHost(t *testing.T) {
	for _, tc := range []struct {
		whole bool
		want  string
	}{
		{false, "a:holder a:whole a:small a:late"},
		{true, "a:holder a:- a:whole a:- a:small a:late"},
	} {
		h := newHostTrace(t, "a")
		h.submit("holder", false, "")
		h.offer("a")
		h.submit("whole", tc.whole, "")
		h.submit("small", false, "")
		h.offer("a")
		if tc.whole {
			h.finish("a")
			h.offer("a")
			// CPU work and queue-owned qualification are kept off the host too.
			m := h.machines["a"]
			if h.q.exclusiveHostAllows(&Job{ID: "cpu", Spec: cpuSpec(1, 1)}, cpuMachineView(&m)) || h.q.exclusiveHostAllows(nil, &m) {
				t.Error("work admitted beside a whole-host job")
			}
			h.submit("late", false, "")
			h.offer("a")
			h.finish("a")
		} else {
			h.submit("late", false, "")
		}
		h.offer("a")
		h.offer("a")
		if got := h.String(); got != tc.want {
			t.Errorf("whole=%t: offers %q, want %q", tc.whole, got, tc.want)
		}
	}
}

// With several eligible hosts a whole-host job holds none while it waits and
// takes the first empty one; a pinned one holds its host.
func TestExclusiveHostAcrossHosts(t *testing.T) {
	h := newHostTrace(t, "a", "b")
	h.submit("holder", false, "")
	h.offer("a")
	h.submit("whole", true, "")
	h.submit("small", false, "")
	h.offer("a") // whole needs an empty host, so small joins the holder.
	h.offer("b")
	h.submit("beside", false, "")
	h.offer("b") // Nothing beside the whole-host job.
	h.finish("b")
	h.submit("pinned", true, "a")
	h.submit("blocked", false, "")
	h.offer("a") // The pinned job holds a while holder and small drain.
	h.offer("b") // b is free for other work.
	h.finish("a")
	h.offer("a")
	if got, want := h.String(), "a:holder a:small b:whole b:- a:- b:beside a:pinned"; got != want {
		t.Errorf("offers %q, want %q", got, want)
	}
}

// Two whole-host jobs pinned to one host take it in submission order.
func TestExclusiveHostWaitersTakeTurns(t *testing.T) {
	h := newHostTrace(t, "a", "b")
	h.submit("holder", false, "a")
	h.offer("a")
	h.submit("first", true, "a")
	h.submit("second", true, "a")
	h.offer("a")
	h.finish("a")
	h.offer("a")
	h.offer("a")
	h.finish("a")
	h.offer("a")
	if got, want := h.String(), "a:holder a:- a:first a:- a:second"; got != want {
		t.Errorf("offers %q, want %q", got, want)
	}
}

func TestExclusiveFoldsToOneReleaseWireForm(t *testing.T) {
	for _, tc := range []struct {
		advanced Advanced
		device   bool
		value    string
		refused  bool
	}{
		{advanced: Advanced{Exclusive: "device"}, device: true},
		{advanced: Advanced{ExclusiveDevice: true}, device: true},
		{advanced: Advanced{Exclusive: "host"}, value: "host"},
		{advanced: Advanced{Exclusive: "host", ExclusiveDevice: true}, refused: true},
		{advanced: Advanced{Exclusive: "rack"}, refused: true},
	} {
		s := cpuSpec(1, 1)
		a := tc.advanced
		s.Advanced = &a
		if tc.refused {
			q, _ := fixture(t)
			if _, err := q.Submit(s); httpCode(err) != "job_spec_invalid" {
				t.Errorf("%+v: err %v, want job_spec_invalid", tc.advanced, err)
			}
			continue
		}
		_, err := s.FoldAdvanced()
		if err != nil || s.ExclusiveDevice != tc.device || s.Exclusive != tc.value {
			t.Errorf("%+v: folded to exclusive_device=%t exclusive=%q, err %v", tc.advanced, s.ExclusiveDevice, s.Exclusive, err)
		}
	}
}
