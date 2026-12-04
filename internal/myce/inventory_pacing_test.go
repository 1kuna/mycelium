package myce

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Exercise the observer's real demand/freshness call site, with the same
// heartbeat frequency that formerly drove repeated vendor initialization.
func TestXPUTelemetryDemandInvocationCount(t *testing.T) {
	clock := &workerFakeClock{now: time.Unix(1000, 0)}
	reads, vendors := 0, 0
	p := MachineProbe{OS: "linux", XPUFreeMemory: func(context.Context) (map[string]float64, error) {
		reads++
		return map[string]float64{"0000:01:00.0": 4}, nil
	}, Command: func(context.Context, string, ...string) ([]byte, error) {
		vendors++
		return nil, errors.New("vendor initialization forbidden")
	}, XeActivity: func(context.Context, string) (float64, error) { return 20, nil }}
	w := Worker{Clock: clock}
	card := MachineDevice{ID: "0", Platform: "xpu", Identity: "card", Selector: "0", pciAddress: "0000:01:00.0",
		MemoryMode: "fixed", TotalMemoryGB: 16, BudgetGB: 12, FreeMemoryGB: 12}
	machine := Machine{
		GPU: "xpu", Devices: []MachineDevice{card},
		CapabilityProfile: &CapabilityProfile{OS: "linux", Arch: "amd64"},
		MemoryContainment: &MemoryContainment{State: "available"},
	}
	observer := hostInventoryObserver{
		lane:      hostProbeLane[[]MachineDevice]{clock: clock, known: true, at: clock.Now(), value: []MachineDevice{card}, observation: &ProbeObservation{PeriodSeconds: 3600, CostSeconds: 1, ValidSeconds: 3601}},
		telemetry: hostProbeLane[[]MachineDevice]{clock: clock, timing: probeTiming{base: deviceMemorySamplePeriod}},
	}
	observer.sampleTelemetry = func(ctx context.Context, devices []MachineDevice) ([]MachineDevice, error) {
		w.sampleXPUTelemetry(ctx, p, devices)
		return devices, nil
	}
	step := func() {
		observer.stepTelemetry(t.Context())
		if observer.telemetry.done != nil {
			<-observer.telemetry.done
		}
		observer.stepTelemetry(t.Context())
	}
	for range 600 {
		step()
		clock.Advance(100 * time.Millisecond)
	}
	if reads != 0 {
		t.Fatal("idle/CPU heartbeat polled memory", reads)
	}
	observer.requestTelemetry(&machine, []Job{{Spec: Spec{Needs: ResourceNeeds{Platform: Platform{Required: []string{"xpu"}}}}}})
	start := clock.Now()
	step()
	if !observer.stepTelemetry(t.Context()) || observer.telemetry.pending != nil ||
		observer.telemetry.waitDuration() != deviceMemorySamplePeriod {
		t.Fatal("telemetry must schedule its next wakeup independently of inventory")
	}
	for range 600 {
		got, _ := observer.snapshot()
		if len(got) != 1 || !got[0].MemoryMeasured || !deviceTelemetryFresh(got[0].Telemetry, clock.Now()) {
			t.Fatalf("healthy headroom expired during sampling at %v", clock.Now().Sub(start))
		}
		step()
		clock.Advance(100 * time.Millisecond)
	}
	if reads != 12 || vendors != 0 {
		t.Fatal("demand did not use the device sampling period", reads, vendors)
	}
	got, err := observer.snapshot()
	if len(got) != 1 || got[0].Telemetry == nil || !got[0].Telemetry.At.Equal(start.Add(55*time.Second)) {
		t.Fatal("snapshot renewed or lost the original sample time", got, err)
	}
	observer.requestTelemetry(&machine, nil)
	for range 600 {
		step()
		clock.Advance(100 * time.Millisecond)
	}
	if reads != 12 || vendors != 0 {
		t.Fatal("withdrawn demand continued polling", reads, vendors)
	}
	got, _ = observer.snapshot()
	if got[0].Telemetry != nil || got[0].MemoryMeasured {
		t.Fatal("withdrawn demand renewed stale sharing evidence")
	}

	machine.Capabilities = []string{measuredLinuxRAMCapability, measuredXPUCardCapability}
	observer.requestTelemetry(&machine, nil)
	step()
	got, err = observer.snapshot()
	if err != nil || len(got) != 1 || reads != 13 || vendors != 0 ||
		!deviceTelemetryFresh(got[0].Telemetry, clock.Now()) ||
		got[0].Telemetry.rawFreeGB == nil || *got[0].Telemetry.rawFreeGB != 4 {
		t.Fatalf("measured admission needs a device reading before the first assignment: devices=%+v reads=%d vendors=%d err=%v", got, reads, vendors, err)
	}
	if !got[0].MemoryMeasured || got[0].FreeMemoryGB != 4 || got[0].BudgetGB != 12 || got[0].MemoryMode != "fixed" {
		t.Fatalf("fresh evidence must measure physical headroom and preserve the fixed allowance: %+v", got[0])
	}
	clock.Advance(deviceMemorySampleFreshFor)
	got, _ = observer.snapshot()
	if got[0].MemoryMeasured {
		t.Fatal("stale telemetry marked the fixed allowance as measured")
	}
}
