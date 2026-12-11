package scenario

import (
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func ordinaryXPU(name string, gb float64, device string) contract.Spec {
	spec := sized(gpu(name, gb), 4)
	spec.Needs.Platform.Required = []string{"xpu"}
	spec.ExclusiveDevice = true
	if device != "" {
		spec.Needs.GPU = &contract.GPUSelection{Devices: []string{device}}
		spec.RequirementReasons = map[string]string{"device": "exercise this card's memory pool"}
	}
	return spec
}

func localMemoryStop(a *held, started time.Time) {
	a.phase, a.local, a.stopAt = contract.PhaseSaving, true, started
	a.stop = &contract.Directive{Ref: a.ref, Action: contract.ActStop, Cause: contract.StopMemory,
		Grace: 6 * time.Second, StopWindow: 6 * time.Second}
}

func TestOrdinaryStopPlacement(t *testing.T) {
	for _, tc := range []struct {
		name               string
		cancelBeforeReport bool
		explicitDeadline   bool
		legacy             bool
	}{
		{name: "3035 overdue local memory stop with restart"},
		{name: "cancel before the first report keeps the local deadline", cancelBeforeReport: true},
		{name: "absolute deadline bypasses a longer forecast", explicitDeadline: true},
		{name: "unknown legacy stop gives no credit", legacy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFleet(t, xpuHost)
			m := f.machine("xpu-a")
			local := f.submit(ordinaryXPU("local", 12, "xpu:0"))
			other := f.submit(ordinaryXPU("alternate", 12, "xpu:1"))
			f.until("both ordinary holders run", func() bool { return m.runs(local.ID) && m.runs(other.ID) })
			m.checkin()
			started := f.clock.Now()
			localMemoryStop(m.attempt(local.ID), started)
			if tc.legacy {
				m.attempt(local.ID).stopAt = time.Time{}
			}
			if tc.cancelBeforeReport {
				f.clock.Advance(time.Second)
				if _, err := f.node.Queue.Cancel(f.ctx, local.ID); err != nil {
					t.Fatal(err)
				}
			}
			m.checkin()

			spec := class(ordinaryXPU("waiter", 20, ""), "production")
			if tc.explicitDeadline {
				by := started.Add(8 * time.Second)
				spec.Advanced = &contract.Advanced{StartBy: &by}
			}
			waiter := f.submit(spec)
			f.tick()
			m.checkin()
			if !tc.explicitDeadline && !tc.legacy {
				by := started.Add(12 * time.Second)
				// An older report can omit timing after the first one was saved.
				m.attempt(local.ID).stopAt = time.Time{}
				f.restart()
				m.checkin()
				f.tick()
				if h := f.job(waiter.ID).Hold; h == nil || h.Kind != contract.ReasonReleasing || h.By == nil || !h.By.Equal(by) {
					t.Fatalf("waiter hold after queue restart = %+v, want release by %s", h, by)
				}
				for f.clock.Now().Before(by.Add(-time.Second)) {
					f.step()
					if m.stopped(other.ID) != nil || m.runs(waiter.ID) {
						t.Fatal("waiter displaced the alternate while the original release was forecast")
					}
				}
			}
			f.until("one alternate yield", func() bool { return m.stopped(other.ID) != nil })
			if m.runs(waiter.ID) || !m.runs(local.ID) {
				t.Fatal("forecast was treated as exact release")
			}
			if stop := m.stopped(other.ID); stop.Action != contract.ActStop {
				t.Fatalf("XPU alternate received %s", stop.Action)
			}
			if err := m.exit(other.ID, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("waiter starts after alternate releases", m.runsAny(waiter.ID))
			if got := m.attempt(waiter.ID).launch.Devices; !slices.Equal(got, []string{"xpu:1"}) || !m.runs(local.ID) {
				t.Fatalf("waiter devices %v, original still running %v", got, m.runs(local.ID))
			}
		})
	}
}

func TestOrdinaryAlternateYieldSurvivesRouteChange(t *testing.T) {
	for _, tc := range []struct {
		name    string
		release bool
	}{
		{name: "exact release permits next yield", release: true},
		{name: "original deadline permits next yield"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			single := xpuHost
			single.devices = single.devices[:1]
			f := newFleet(t, single, single, single)
			residents := make(map[string]string)
			for i, id := range f.order {
				spec := ordinaryXPU("resident-"+id, 24, "")
				spec.AllowedMachines = []string{id}
				residents[id] = f.submit(spec).ID
				f.until("resident starts", f.machine(f.order[i]).runsAny(residents[id]))
			}
			first := f.machine(f.order[0])
			localMemoryStop(first.attempt(residents[first.id]), f.clock.Now())
			first.checkin()

			waiter := f.submit(class(ordinaryXPU("waiter", 24, ""), "production"))
			f.wait(12 * time.Second)
			var alternate, spare *machine
			f.until("one alternate receives a stop", func() bool {
				for _, id := range f.order[1:] {
					m := f.machine(id)
					if m.stopped(residents[id]) != nil {
						if alternate != nil {
							t.Fatal("two alternates received stops before the first resolved")
						}
						alternate = m
					} else {
						spare = m
					}
				}
				return alternate != nil
			})
			a := alternate.attempt(residents[alternate.id])
			by := a.stopAt.Add(a.stop.Grace + 2*a.stop.StopWindow)
			f.hostOff(contract.HostOff{Machine: alternate.id, Off: true, Reason: "exercise the other route"})
			f.restart()
			for _, id := range f.order {
				f.machine(id).checkin()
			}
			for f.clock.Now().Before(by.Add(-2 * time.Second)) {
				f.step()
				if spare.stopped(residents[spare.id]) != nil || spare.runs(waiter.ID) {
					t.Fatal("route change or restart invalidated the pending alternate")
				}
				if tc.release {
					if err := alternate.exit(residents[alternate.id], 143, nil); err != nil {
						t.Fatal(err)
					}
					break
				}
			}
			f.until("replacement route receives one yield", func() bool { return spare.stopped(residents[spare.id]) != nil })
			if spare.runs(waiter.ID) {
				t.Fatal("waiter started before the replacement route released")
			}
			if err := spare.exit(residents[spare.id], 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("waiter starts after exact release", spare.runsAny(waiter.ID))
		})
	}
}

func TestOrdinaryFirstRouteMaintenanceSerializesFallback(t *testing.T) {
	for _, tc := range []struct {
		name  string
		local bool
	}{
		{name: "queue ordered the original stop"},
		{name: "worker started the original memory stop", local: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wide := xpuHost
			wide.devices = slices.Clone(wide.devices[:1])
			wide.devices[0].MemoryBytes = 48 * gib
			f := newFleet(t, wide, xpuHost)
			original, fallback := f.machine(f.order[0]), f.machine(f.order[1])
			on := func(spec contract.Spec, m *machine) string {
				spec.AllowedMachines = []string{m.id}
				return f.submit(spec).ID
			}
			old := on(ordinaryXPU("original-holder", 48, ""), original)
			a := on(ordinaryXPU("first-fallback-holder", 24, "xpu:0"), fallback)
			b := on(ordinaryXPU("second-fallback-holder", 24, "xpu:1"), fallback)
			f.until("all cards are held", func() bool {
				return original.runs(old) && fallback.runs(a) && fallback.runs(b)
			})
			if tc.local {
				localMemoryStop(original.attempt(old), f.clock.Now())
				original.checkin()
			}
			spec := class(ordinaryXPU("waiter", 40, ""), "production")
			spec.Needs.GPU = &contract.GPUSelection{Shardable: true}
			waiter := f.submit(spec).ID
			f.until("waiter claims the original route", func() bool {
				h := f.job(waiter).Hold
				return original.stopped(old) != nil && h != nil && h.Kind == contract.ReasonReleasing
			})
			if fallback.stopped(a) != nil || fallback.stopped(b) != nil {
				t.Fatal("the original claim also displaced fallback holders")
			}
			firstStop := original.attempt(old)
			by := firstStop.stopAt.Add(firstStop.stop.Grace + 2*firstStop.stop.StopWindow)
			f.hostOff(contract.HostOff{Machine: original.id, Off: true, Reason: "planned maintenance"})
			if now := f.clock.Now(); now.Before(by) {
				f.clock.Advance(by.Sub(now))
			}
			original.checkin()
			fallback.checkin()
			f.until("a fallback holder receives a stop", func() bool {
				return fallback.stopped(a) != nil || fallback.stopped(b) != nil
			})
			if fallback.stopped(a) != nil && fallback.stopped(b) != nil {
				t.Fatal("closing the original host ordered two fallback stops")
			}
			first, second, firstCard := a, b, "xpu:0"
			if fallback.stopped(b) != nil {
				first, second, firstCard = b, a, "xpu:1"
			}
			low := on(ordinaryXPU("lower-rank", 12, firstCard), fallback)
			f.restart()
			original.checkin()
			fallback.checkin()
			f.step()
			if fallback.stopped(second) != nil || fallback.runs(waiter) {
				t.Fatal("restart lost the pending alternate")
			}
			if err := fallback.exit(first, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("second yield follows exact release", func() bool { return fallback.stopped(second) != nil })
			if fallback.runs(low) || fallback.runs(waiter) {
				t.Fatal("first exact release was not reserved for the waiter")
			}
			if err := fallback.exit(second, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("waiter starts after both exact releases", fallback.runsAny(waiter))
			if got := fallback.attempt(waiter).launch.Devices; !slices.Equal(got, []string{"xpu:0", "xpu:1"}) || fallback.runs(low) || !original.runs(old) {
				t.Fatalf("waiter devices %v, lower running %v, original still running %v", got, fallback.runs(low), original.runs(old))
			}
		})
	}
}
