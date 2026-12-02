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

// advanced.exclusive: device is stored as exclusive_device, the form every
// release reads; host waits for the placement rewrite and is refused by name.
func TestExclusiveFoldsToExclusiveDevice(t *testing.T) {
	for _, tc := range []struct {
		advanced Advanced
		refused  bool
	}{
		{advanced: Advanced{Exclusive: "device"}},
		{advanced: Advanced{ExclusiveDevice: true}},
		{advanced: Advanced{Exclusive: "device", ExclusiveDevice: true}},
		{advanced: Advanced{Exclusive: "host"}, refused: true},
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
		if _, err := s.FoldAdvanced(); err != nil || !s.ExclusiveDevice {
			t.Errorf("%+v: folded to exclusive_device=%t, err %v", tc.advanced, s.ExclusiveDevice, err)
		}
	}
}
