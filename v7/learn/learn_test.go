package learn

import (
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

const gb = uint64(1) << 30

var cpuVariant = contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 4, FirstRunHost: 2 * gb}

func machine(id, fingerprint string) contract.MachineView {
	return contract.MachineView{ID: id, Inventory: contract.Inventory{
		Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "discrete"},
		LogicalCPUs: 16, RAMBytes: 64 * gb, Fingerprint: fingerprint,
		Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 * gb}}},
		Sample: contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 * gb, ReserveBytes: 4 * gb, FreeBytes: 64 * gb}, {Name: "cuda:0", CapacityBytes: 24 * gb, FreeBytes: 24 * gb}}}}
}

// obs is the k-th observation of work w on machine m.
func obs(k int, m string, outcome contract.Outcome, run time.Duration) contract.Observation {
	return contract.Observation{Work: "w", MemoryWork: "w", Variant: contract.VariantKey(cpuVariant), Machine: m, Fingerprint: "fp1",
		Platform: contract.MachineKind{OS: "linux", Arch: "amd64", MemoryLayout: "discrete"},
		At:       t0.Add(time.Duration(k) * time.Minute), Outcome: outcome, Run: run, CPUCores: 3}
}

// Duration follows the data: after a drift from 60 to 30 minutes the
// decayed mean converges on 30, and its spread narrows as evidence grows.
func TestDurationConverges(t *testing.T) {
	var series []contract.Observation
	for k := range 120 {
		run := 60 * time.Minute
		if k >= 40 {
			run = 30*time.Minute + time.Duration(k%3)*time.Minute
		}
		series = append(series, obs(k, "a", contract.OutcomeAccepted, run))
	}
	e := Build(nil, series, t0.Add(time.Hour*24)).Estimate("", "w", "w", cpuVariant, machine("a", "fp1"), 0)
	if d := e.Duration; d < 30*time.Minute || d > 32*time.Minute {
		t.Fatalf("duration %v, want about 31m", d)
	}
	if e.Spread > 15*time.Minute || e.Samples < horizon/2 {
		t.Fatalf("spread %v samples %.1f", e.Spread, e.Samples)
	}
	one := Build(nil, series[:1], t0.Add(time.Hour)).Estimate("", "w", "w", cpuVariant, machine("a", "fp1"), 0)
	if one.Duration != time.Hour || one.Spread != time.Hour || one.Cores != 3 {
		t.Fatalf("one sample: %+v, want its spread to be the sample itself", one)
	}
	none := Build(nil, nil, t0).Estimate("", "w", "w", cpuVariant, machine("a", "fp1"), 0)
	if none.Duration != contract.Unknown || none.Spread != contract.Unknown || none.Success != 1 || none.Setup != 0 || none.Cores != 4 {
		t.Fatalf("no history: %+v", none)
	}
}

// Planned and cancelled ends teach nothing; faults lower success, and a
// route that only failed stays a route.
func TestOnlyAttributedEndsTeach(t *testing.T) {
	base := []contract.Observation{obs(0, "a", contract.OutcomeAccepted, time.Hour)}
	noisy := append(append([]contract.Observation{}, base...),
		obs(1, "a", contract.OutcomePlanned, time.Minute), obs(2, "a", contract.OutcomeCancelled, time.Minute))
	m := machine("a", "fp1")
	if a, b := Build(nil, base, t0.Add(time.Hour)).Estimate("", "w", "w", cpuVariant, m, 0), Build(nil, noisy, t0.Add(time.Hour)).Estimate("", "w", "w", cpuVariant, m, 0); a != b {
		t.Fatalf("planned or cancelled ends changed the estimate:\n%+v\n%+v", a, b)
	}
	failed := Build(nil, []contract.Observation{obs(0, "a", contract.OutcomeHostFault, 0)}, t0.Add(time.Hour))
	if e := failed.Estimate("", "w", "w", cpuVariant, m, 0); e.Success != 0.5 || e.Duration != contract.Unknown {
		t.Fatalf("one host fault: %+v", e)
	}
	other := machine("b", "fp1")
	other.Inventory.Kind.MemoryLayout = "discrete"
	if e := failed.Estimate("", "w", "w", cpuVariant, other, 0); e.Success != 0.5 {
		t.Fatalf("platform fallback: %+v", e)
	}
	if e := Build(nil, base, t0.Add(-time.Hour)).Estimate("", "w", "w", cpuVariant, m, 0); e.Duration != contract.Unknown {
		t.Fatalf("an observation after now taught: %+v", e)
	}
	// A job's own attempts outrank its kind's: one job failed twice here
	// while the kind succeeded, so that job's success here is its own.
	mixed := []contract.Observation{obs(0, "a", contract.OutcomeAccepted, time.Hour), obs(1, "a", contract.OutcomeAccepted, time.Hour),
		obs(2, "a", contract.OutcomeJobFault, 0), obs(3, "a", contract.OutcomeJobFault, 0)}
	mixed[2].Job, mixed[3].Job = "j1", "j1"
	est := Build(nil, mixed, t0.Add(time.Hour))
	if own, kind := est.Estimate("j1", "w", "w", cpuVariant, m, 0), est.Estimate("j2", "w", "w", cpuVariant, m, 0); own.Success >= kind.Success || own.Success > 0.4 {
		t.Fatalf("own %v, kind %v", own.Success, kind.Success)
	}
}

// Setup is zero when prepared, the measured build when not, and a
// fingerprint change resets the machine's own term.
func TestSetupAndFingerprintReset(t *testing.T) {
	v := cpuVariant
	v.Environment = &contract.EnvironmentRecipe{Key: "env"}
	built := obs(0, "a", contract.OutcomeAccepted, time.Hour)
	built.Variant = contract.VariantKey(v)
	built.Setup = 10 * time.Minute
	est := Build(nil, []contract.Observation{built}, t0.Add(time.Hour))
	m := machine("a", "fp1")
	if e := est.Estimate("", "w", "w", v, m, 0); e.Setup != 10*time.Minute {
		t.Fatalf("unprepared: %v", e.Setup)
	}
	m.Ready = []string{"env"}
	if e := est.Estimate("", "w", "w", v, m, 0); e.Setup != 0 {
		t.Fatalf("prepared: %v", e.Setup)
	}
	if e := est.Estimate("", "w", "w", v, machine("a", "fp2"), 0); e.Setup != contract.Unknown {
		t.Fatalf("after a fingerprint change: %v, want unknown", e.Setup)
	}
	if e := est.Estimate("", "w", "w", v, machine("b", "fp9"), 0); e.Setup != 10*time.Minute {
		t.Fatalf("another machine of the platform: %v", e.Setup)
	}
	staged := built
	staged.StagedBytes, staged.Setup, staged.Staging = 600*gb/10, time.Minute, time.Minute // 1 GiB/s
	staged.Variant = contract.VariantKey(cpuVariant)
	// Staging is the route's own fetch at the machine's measured rate: a
	// holder of the inputs fetches nothing, and a machine with no measured
	// rate cannot price a fetch.
	rated := Build(nil, []contract.Observation{staged}, t0.Add(time.Hour))
	if e := rated.Estimate("", "w", "w", cpuVariant, machine("a", "fp1"), 60*gb); e.Setup != time.Minute {
		t.Fatalf("staging: %v", e.Setup)
	}
	if e := rated.Estimate("", "w", "w", cpuVariant, machine("a", "fp1"), 0); e.Setup != 0 {
		t.Fatalf("holder staging: %v", e.Setup)
	}
	if e := rated.Estimate("", "w", "w", cpuVariant, machine("b", "fp9"), gb); e.Setup != contract.Unknown {
		t.Fatalf("unmeasured fetch: %v", e.Setup)
	}
}

// Memory v2 R5 and R6: E is the window's maximum; a stop over E or a kernel
// kill doubles it, capped at the machine's reach, until the next clean run;
// when the cap can't beat what ended it, the raise stands and the machine is
// too small. First runs take the typed figure, then the family's median,
// then the reach. The planner sizes an unknown discrete peak per card.
func TestMemoryWindowDoublingAndRecovery(t *testing.T) {
	peak := func(k int, bytes uint64, flags contract.PoolPeak) contract.Observation {
		o := obs(k, "a", contract.OutcomeAccepted, time.Hour)
		if flags.OverE || flags.Killed {
			o.Outcome = contract.OutcomeJobFault
		}
		flags.Bytes = bytes
		o.Peaks = map[string]contract.PoolPeak{"ram": flags}
		return o
	}
	m := machine("a", "fp1") // RAM reach 60 GiB
	series := []contract.Observation{peak(0, 10*gb, contract.PoolPeak{Clean: true}), peak(1, 8*gb, contract.PoolPeak{Clean: true})}
	host := func(s []contract.Observation, m contract.MachineView) uint64 {
		return Build(nil, s, t0.Add(time.Hour)).Estimate("", "w", "w", cpuVariant, m, 0).PeakHost
	}
	if e := host(series, m); e != 10*gb {
		t.Fatalf("window max %d", e/gb)
	}
	series = append(series, peak(2, 12*gb, contract.PoolPeak{OverE: true}))
	raised := Build(nil, series, t0.Add(time.Hour)).Estimate("", "w", "w", cpuVariant, m, 0)
	if raised.PeakHost != 24*gb || raised.HostSource != contract.MemoryDoubled {
		t.Fatalf("raised charge = %+v, want doubled 24 GiB", raised)
	}
	small := machine("a", "fp1")
	small.Sample.Pools[0].CapacityBytes, small.Sample.Pools[0].FreeBytes = 20*gb, 20*gb // reach 16: the capped raise still beats 12
	if e := host(series, small); e != 16*gb {
		t.Fatalf("capped %d, want 16", e/gb)
	}
	small.Sample.Pools[0].CapacityBytes, small.Sample.Pools[0].FreeBytes = 16*gb, 16*gb // reach 12: no better than what ended it
	if e := host(series, small); e != 24*gb {
		t.Fatalf("uncapped %d, want 24 so the machine is too small", e/gb)
	}
	killed := append(append([]contract.Observation{}, series...), peak(3, 0, contract.PoolPeak{Killed: true}))
	if e := host(killed, m); e != 48*gb {
		t.Fatalf("kill after raise %d, want 48", e/gb)
	}
	series = append(series, peak(4, 11*gb, contract.PoolPeak{Clean: true}))
	if e := host(series, m); e != 11*gb {
		t.Fatalf("recovered %d, want 11", e/gb)
	}
	acceptedOver := peak(5, 13*gb, contract.PoolPeak{Clean: true, OverE: true})
	acceptedOver.Outcome = contract.OutcomeAccepted
	if e := host(append(series, acceptedOver), m); e != 13*gb {
		t.Fatalf("accepted overshoot taught %d GiB; want measured 13", e/gb)
	}
	cardFailure := peak(6, 0, contract.PoolPeak{OverE: true})
	cardFailure.Peaks = map[string]contract.PoolPeak{"card": {Bytes: 17*gb + gb/2, Expected: 16 * gb, OverE: true}}
	card := contract.Variant{Target: contract.ExecutionTarget{Platform: "cuda"}, Cards: 1}
	cardFailure.Variant = contract.VariantKeyOn(card, m.Inventory.Kind)
	m.Inventory.Devices[0].MemoryBytes = 32 * gb
	if e := Build(nil, []contract.Observation{cardFailure}, t0.Add(time.Hour)).Estimate("", "w", "w", card, m, 0).PeakCard; e != 32*gb {
		t.Fatalf("failed card overshoot taught %d GiB; want doubled and capped at 32", e/gb)
	}
	dirty := []contract.Observation{peak(0, 30*gb, contract.PoolPeak{})}
	if e := host(dirty, m); e != 2*gb {
		t.Fatalf("an unclean run set E to %d; want the typed 2", e/gb)
	}
	untyped := cpuVariant
	untyped.FirstRunHost = 0
	other := peak(0, 6*gb, contract.PoolPeak{Clean: true})
	other.MemoryWork = "other"
	if e := Build(nil, []contract.Observation{other}, t0.Add(time.Hour)).Estimate("", "w", "w", untyped, m, 0).PeakHost; e != 6*gb {
		t.Fatalf("family median %d", e/gb)
	}
	if e := Build(nil, nil, t0).Estimate("", "w", "w", untyped, m, 0).PeakHost; e != 60*gb {
		t.Fatalf("reach %d", e/gb)
	}
	// The reach leaves out the owners' live use: on a machine whose other
	// programs hold 40 GiB, a first run takes the 20 GiB still free, so it
	// can start (a capacity-sized E would wait on them forever).
	busy := machine("a", "fp1")
	busy.Sample.Pools[0].FreeBytes = 24 * gb
	if e := Build(nil, nil, t0).Estimate("", "w", "w", untyped, busy, 0).PeakHost; e != 20*gb {
		t.Fatalf("first run on a busy machine %d GiB, want 20", e/gb)
	}
	gpu := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Cards: 1, FirstRunDevice: 8 * gb}
	if e := Build(nil, nil, t0).Estimate("", "w", "w", gpu, m, 0); e.PeakCard != 8*gb || e.CardSource != contract.MemoryDeclared {
		t.Fatalf("declared discrete card first run: %+v, want 8 GiB declared", e)
	}
	untypedGPU := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Cards: 1}
	if e := Build(nil, nil, t0).Estimate("", "w", "w", untypedGPU, m, 0); e.PeakCard != 0 || e.CardSource != contract.MemoryCapacity {
		t.Fatalf("untyped discrete card first run: %+v, want planner to size the selected card", e)
	}
	unified := machine("a", "fp1")
	unified.Inventory.Kind.MemoryLayout = "unified"
	gpu.FirstRunHost = 2 * gb
	if e := Build(nil, nil, t0).Estimate("", "w", "w", gpu, unified, 0); e.PeakCard != 0 || e.PeakHost != 10*gb {
		t.Fatalf("unified first run: host %d card %d", e.PeakHost/gb, e.PeakCard)
	}
}

func TestNoWallClock(t *testing.T) {
	files, _ := filepath.Glob("*.go")
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if sel, ok := n.(*ast.SelectorExpr); ok {
				if x, ok := sel.X.(*ast.Ident); ok && x.Name == "time" && slices.Contains(strings.Fields("Now Sleep After Tick NewTicker NewTimer Since Until AfterFunc"), sel.Sel.Name) {
					t.Errorf("%s uses time.%s", path, sel.Sel.Name)
				}
			}
			return true
		})
	}
}

// Record retention folds expired observations into State. Every estimate
// built from the folded state plus the retained tail equals the estimate
// from all raw observations, including through a JSON round trip.
func TestFoldedStateMatchesRawHistory(t *testing.T) {
	var series []contract.Observation
	for k := range 90 {
		m := []string{"a", "b"}[k%2]
		outcome := []contract.Outcome{contract.OutcomeAccepted, contract.OutcomeAccepted, contract.OutcomeJobFault, contract.OutcomeHostFault, contract.OutcomePlanned}[k%5]
		o := obs(k, m, outcome, time.Duration(20+k%7)*time.Minute)
		o.Job = []string{"live", "gone"}[k%2]
		o.Setup, o.Staging, o.StagedBytes, o.SaveSeconds = time.Duration(k%4)*time.Minute, 10*time.Second, uint64(k)<<20, float64(k%3)
		o.Peaks = map[string]contract.PoolPeak{"ram": {Bytes: uint64(1+k%5) * gb, Clean: outcome == contract.OutcomeAccepted, OverE: outcome == contract.OutcomeJobFault}}
		series = append(series, o)
	}
	now := t0.Add(48 * time.Hour)
	var state State
	state.Fold(series[:60], func(job string) bool { return job == "live" })
	raw, err := json.Marshal(&state)
	if err != nil {
		t.Fatal(err)
	}
	var restored State
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	full, folded := Build(nil, series, now), Build(&restored, series[60:], now)
	for _, m := range []contract.MachineView{machine("a", "fp1"), machine("b", "fp1"), machine("c", "fp2")} {
		for _, job := range []string{"", "live"} {
			if a, b := full.Estimate(job, "w", "w", cpuVariant, m, gb), folded.Estimate(job, "w", "w", cpuVariant, m, gb); a != b {
				t.Fatalf("job %q on %s: raw %+v, folded %+v", job, m.ID, a, b)
			}
		}
	}
	if restored.Folded != 60 || restored.Interruptions["b"]+restored.Interruptions["a"] != 24 || restored.CleanPeaks["w"].RAM != 2*gb {
		t.Fatalf("readers' aggregates: folded %d, interruptions %v, peaks %+v", restored.Folded, restored.Interruptions, restored.CleanPeaks)
	}
	for k := range restored.Routes {
		if job, scoped := jobOf(k); scoped && job != "live" {
			t.Fatalf("finished job's own route kept: %q", k)
		}
	}
}
