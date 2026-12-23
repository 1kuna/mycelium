package learn

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"mycelium/v7/contract"
)

var t0 = time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

const gb = uint64(1) << 30

var cpuVariant = contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, CPUCores: 4, FirstRunHost: 2 * gb}

func workInput(id string) contract.EstimateInput {
	return contract.EstimateInput{Job: id, Work: "w", MemoryWork: "w"}
}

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
	e := Build(nil, series, t0.Add(time.Hour*24)).Estimate(workInput(""), cpuVariant, machine("a", "fp1"))
	if d := e.Duration; d < 30*time.Minute || d > 32*time.Minute {
		t.Fatalf("duration %v, want about 31m", d)
	}
	if e.Spread > 15*time.Minute || e.Samples < horizon/2 {
		t.Fatalf("spread %v samples %.1f", e.Spread, e.Samples)
	}
	one := Build(nil, series[:1], t0.Add(time.Hour)).Estimate(workInput(""), cpuVariant, machine("a", "fp1"))
	if one.Duration != time.Hour || one.Spread != time.Hour || one.Cores != 3 {
		t.Fatalf("one sample: %+v, want its spread to be the sample itself", one)
	}
	none := Build(nil, nil, t0).Estimate(workInput(""), cpuVariant, machine("a", "fp1"))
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
	if a, b := Build(nil, base, t0.Add(time.Hour)).Estimate(workInput(""), cpuVariant, m), Build(nil, noisy, t0.Add(time.Hour)).Estimate(workInput(""), cpuVariant, m); !reflect.DeepEqual(a, b) {
		t.Fatalf("planned or cancelled ends changed the estimate:\n%+v\n%+v", a, b)
	}
	failed := Build(nil, []contract.Observation{obs(0, "a", contract.OutcomeHostFault, 0)}, t0.Add(time.Hour))
	if e := failed.Estimate(workInput(""), cpuVariant, m); e.Success != 0.5 || e.Duration != contract.Unknown {
		t.Fatalf("one host fault: %+v", e)
	}
	other := machine("b", "fp1")
	other.Inventory.Kind.MemoryLayout = "discrete"
	if e := failed.Estimate(workInput(""), cpuVariant, other); e.Success != 0.5 {
		t.Fatalf("platform fallback: %+v", e)
	}
	if e := Build(nil, base, t0.Add(-time.Hour)).Estimate(workInput(""), cpuVariant, m); e.Duration != contract.Unknown {
		t.Fatalf("an observation after now taught: %+v", e)
	}
	// A job's own attempts outrank its kind's: one job failed twice here
	// while the kind succeeded, so that job's success here is its own.
	mixed := []contract.Observation{obs(0, "a", contract.OutcomeAccepted, time.Hour), obs(1, "a", contract.OutcomeAccepted, time.Hour),
		obs(2, "a", contract.OutcomeJobFault, 0), obs(3, "a", contract.OutcomeJobFault, 0)}
	mixed[2].Job, mixed[3].Job = "j1", "j1"
	est := Build(nil, mixed, t0.Add(time.Hour))
	if own, kind := est.Estimate(workInput("j1"), cpuVariant, m), est.Estimate(workInput("j2"), cpuVariant, m); own.Success >= kind.Success || own.Success > 0.4 {
		t.Fatalf("own %v, kind %v", own.Success, kind.Success)
	}
}

func TestPrewarmCostAfterEviction(t *testing.T) {
	m := machine("a", "fp1")
	m.Prewarm = true
	v := cpuVariant
	v.Environment = &contract.EnvironmentRecipe{Key: "image", ImageKey: "image"}
	v.SidecarEnvironments = []contract.EnvironmentRecipe{*v.Environment, {Key: "other", ImageKey: "other"}}
	in := workInput("")
	in.CompleteSizes, in.Ephemeral = true, true
	build := contract.Observation{At: t0, Machine: m.ID, Fingerprint: m.Inventory.Fingerprint,
		BuildRecipe: "image", Setup: 20 * time.Second}
	prior := &State{}
	prior.Fold([]contract.Observation{build}, nil)
	other := build
	other.BuildRecipe, other.Setup = "other", 7*time.Second
	est := BuildCommitted(prior, []contract.Observation{other})
	cold := est.Estimate(in, v, m)
	if cold.Setup != 27*time.Second || cold.Duration != contract.Unknown || cold.Samples != 0 || len(cold.Comparisons) != 0 {
		t.Fatalf("build must price each absent image once without inventing execution: %+v", cold)
	}
	if got := BuildCommitted(prior, nil).Estimate(in, v, m).Setup; got != contract.Unknown {
		t.Fatalf("missing price, or mutated folded history: %s", got)
	}
	warm := obs(1, "a", contract.OutcomeAccepted, time.Minute)
	warm.Variant = contract.VariantKey(v)
	warm.ReadyEnvironment, warm.Prepared, warm.Setup = true, true, 4*time.Second
	est = BuildCommitted(prior, []contract.Observation{other, warm})
	m.Ready = []string{"other"}
	if got := est.Estimate(in, v, m).Setup; got != 24*time.Second {
		t.Fatalf("one missing image plus warm launch: %s", got)
	}
	m.Ready = append(m.Ready, "image")
	if got := est.Estimate(in, v, m).Setup; got != 4*time.Second {
		t.Fatalf("billed a cached image: %s", got)
	}
	m.Ready = nil
	m.Inventory.Fingerprint = "new"
	if got := est.Estimate(in, v, m).Setup; got != contract.Unknown {
		t.Fatalf("reused build across worker change: %s", got)
	}
}

// Cold launches and prepared launches have separate costs. A fingerprint
// change resets the machine's own term.
func TestSetupAndFingerprintReset(t *testing.T) {
	v := cpuVariant
	v.Environment = &contract.EnvironmentRecipe{Key: "env"}
	built := obs(0, "a", contract.OutcomeAccepted, time.Hour)
	built.Variant = contract.VariantKey(v)
	built.Setup = 10 * time.Minute
	est := Build(nil, []contract.Observation{built}, t0.Add(time.Hour))
	m := machine("a", "fp1")
	if e := est.Estimate(workInput(""), v, m); e.Setup != 10*time.Minute {
		t.Fatalf("unprepared: %v", e.Setup)
	}
	m.Ready = []string{"env"}
	if e := est.Estimate(workInput(""), v, m); e.Setup != 0 {
		t.Fatalf("prepared: %v", e.Setup)
	}
	if e := est.Estimate(workInput(""), v, machine("a", "fp2")); e.Setup != contract.Unknown {
		t.Fatalf("after a fingerprint change: %v, want unknown", e.Setup)
	}
	if e := est.Estimate(workInput(""), v, machine("b", "fp9")); e.Setup != 10*time.Minute {
		t.Fatalf("another machine of the platform: %v", e.Setup)
	}
	warm := built
	warm.Prepared, warm.Staging, warm.Setup, warm.StagedBytes = true, 5*time.Second, 35*time.Second, 50
	// A previous queue could call an 820s private install prepared when
	// another job had this lock cached. The folded record has no policy.
	ambiguous := warm
	ambiguous.Setup = 825 * time.Second
	prior := &State{}
	prior.Fold([]contract.Observation{ambiguous}, nil)
	old := Build(prior, nil, t0.Add(time.Hour))
	in := workInput("")
	in.CompleteSizes = true
	if cost := old.Estimate(in, v, m); cost.Setup != 0 || cost.Duration != time.Hour {
		t.Errorf("ambiguous setup became a warm launch or lost run time: %v %v", cost.Setup, cost.Duration)
	}
	in.Ephemeral = true
	if cost := old.Estimate(in, v, m); cost.Setup != contract.Unknown {
		t.Errorf("ambiguous setup became a private build: %v", cost.Setup)
	}
	// A public lock is only shareable on a worker able to expose it
	// read-only. Gaining that capability cannot validate past timings.
	public, capable := v, m
	public.Environment = &contract.EnvironmentRecipe{Key: "env", PublicPackages: true}
	capable.PublicEnvironments, capable.Inventory.Sandbox = true, []string{"bwrap"}
	if got := old.Estimate(in, public, capable).Setup; got != 0 {
		t.Errorf("public environment inherited an ambiguous install: %v", got)
	}
	in.Ephemeral = false
	in.LegacyPlan = true
	if got := old.Estimate(in, v, m).Setup; got != 820*time.Second {
		t.Errorf("changed an old plan on replay: %v", got)
	}
	in.LegacyPlan = false
	warm.ReadyEnvironment = true
	est = Build(prior, []contract.Observation{built, warm}, t0.Add(time.Hour))
	in.Ephemeral = true
	if got := est.Estimate(in, public, capable).Setup; got != 30*time.Second {
		t.Errorf("confirmed wheel reuse: got %v", got)
	}
	if got := est.Estimate(in, public, m).Setup; got != built.Setup {
		t.Errorf("worker without wheel views used the warm price: got %v", got)
	}
	in.Ephemeral = false
	in.CompleteSizes, in.MissingBytes = true, 20
	if got := est.Estimate(in, v, m).Setup; got != 32*time.Second {
		t.Fatalf("expected 30s launch plus 2s transfer, got %v", got)
	}
	in.MissingBytes = 0
	if got := est.Estimate(in, v, machine("a", "fp1")).Setup; got != built.Setup {
		t.Fatalf("prepared launch changed cold estimate: %v", got)
	}
	m.Inventory.Fingerprint = "fp2"
	if got := est.Estimate(in, v, m).Setup; got != 0 {
		t.Fatalf("old fingerprint leaked through platform estimate: %v", got)
	}
	m.ID = "b"
	if got := est.Estimate(in, v, m).Setup; got != 30*time.Second {
		t.Fatalf("missing prepared platform estimate: %v", got)
	}
	staged := built
	staged.StagedBytes, staged.Setup, staged.Staging = 600*gb/10, time.Minute, time.Minute // 1 GiB/s
	staged.Variant = contract.VariantKey(cpuVariant)
	if e := Build(nil, []contract.Observation{staged}, t0.Add(time.Hour)).Estimate(workInput(""), cpuVariant, machine("a", "fp1")); e.Setup != time.Minute {
		t.Fatalf("staging: %v", e.Setup)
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
		return Build(nil, s, t0.Add(time.Hour)).Estimate(workInput(""), cpuVariant, m).PeakHost
	}
	if e := host(series, m); e != 10*gb {
		t.Fatalf("window max %d", e/gb)
	}
	series = append(series, peak(2, 12*gb, contract.PoolPeak{OverE: true}))
	raised := Build(nil, series, t0.Add(time.Hour)).Estimate(workInput(""), cpuVariant, m)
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
	if e := Build(nil, []contract.Observation{cardFailure}, t0.Add(time.Hour)).Estimate(workInput(""), card, m).PeakCard; e != 32*gb {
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
	if e := Build(nil, []contract.Observation{other}, t0.Add(time.Hour)).Estimate(workInput(""), untyped, m).PeakHost; e != 6*gb {
		t.Fatalf("family median %d", e/gb)
	}
	if e := Build(nil, nil, t0).Estimate(workInput(""), untyped, m).PeakHost; e != 60*gb {
		t.Fatalf("reach %d", e/gb)
	}
	// The reach leaves out the owners' live use: on a machine whose other
	// programs hold 40 GiB, a first run takes the 20 GiB still free, so it
	// can start (a capacity-sized E would wait on them forever).
	busy := machine("a", "fp1")
	busy.Sample.Pools[0].FreeBytes = 24 * gb
	if e := Build(nil, nil, t0).Estimate(workInput(""), untyped, busy).PeakHost; e != 20*gb {
		t.Fatalf("first run on a busy machine %d GiB, want 20", e/gb)
	}
	gpu := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Cards: 1, FirstRunDevice: 8 * gb}
	if e := Build(nil, nil, t0).Estimate(workInput(""), gpu, m); e.PeakCard != 8*gb || e.CardSource != contract.MemoryDeclared {
		t.Fatalf("declared discrete card first run: %+v, want 8 GiB declared", e)
	}
	untypedGPU := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Cards: 1}
	if e := Build(nil, nil, t0).Estimate(workInput(""), untypedGPU, m); e.PeakCard != 0 || e.CardSource != contract.MemoryCapacity {
		t.Fatalf("untyped discrete card first run: %+v, want planner to size the selected card", e)
	}
	unified := machine("a", "fp1")
	unified.Inventory.Kind.MemoryLayout = "unified"
	gpu.FirstRunHost = 2 * gb
	if e := Build(nil, nil, t0).Estimate(workInput(""), gpu, unified); e.PeakCard != 0 || e.PeakHost != 10*gb {
		t.Fatalf("unified first run: host %d card %d", e.PeakHost/gb, e.PeakCard)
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
		o.Prepared = k%2 == 0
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
			if a, b := full.Estimate(workInput(job), cpuVariant, m), folded.Estimate(workInput(job), cpuVariant, m); !reflect.DeepEqual(a, b) {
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

func TestComparisonTimingUsesOnlyCurrentImplementation(t *testing.T) {
	m := machine("a", "fp1")
	m.Inventory.ToolVersions = map[string]string{"cc": "first"}
	v := contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"}, Cards: 1, Tools: []string{"cc"}}
	ids := []string{"cuda:0"}
	var state State
	record := func(k int, run time.Duration) contract.Observation {
		o := obs(k, "a", contract.OutcomeAccepted, run)
		o.Variant = contract.VariantKey(v)
		o.Comparison = contract.Comparison{Devices: ids, Matched: true, Fingerprint: m.Inventory.ComparisonFingerprint(v)}
		return o
	}
	price := func(extra ...contract.Observation) contract.Estimate {
		return BuildCommitted(&state, extra).Estimate(workInput(""), v, m).OnDevices(ids)
	}
	for k := range 12 {
		state.Fold([]contract.Observation{record(k, 10*time.Second)}, nil)
	}
	if e := price(); e.Duration != 10*time.Second || !e.Comparisons.For(ids).Matched {
		t.Fatalf("missing original evidence: %+v", e)
	}
	rolledBack := record(12, 5*time.Second)
	rolledBack.Comparison.Invalidated = true
	if e := price(rolledBack); len(e.Comparisons) != 0 {
		t.Fatalf("rollback reused a proof displaced during execution: %+v", e)
	}
	if e := price(rolledBack, record(13, 3*time.Second)); e.Duration != 3*time.Second {
		t.Fatalf("rollback kept superseded timing: %+v", e)
	}
	m.Inventory.ToolVersions["cc"] = "second"
	if e := price(); len(e.Comparisons) != 0 {
		t.Fatalf("new compiler inherited old evidence: %+v", e)
	}
	fresh := record(12, time.Second)
	if e := price(fresh); e.Duration != time.Second || e.Spread != time.Second {
		t.Fatalf("original times leaked into new proof: %+v", e)
	}
	bad := fresh
	bad.Outcome, bad.Comparison.Matched = contract.OutcomeJobFault, false
	exit := bad
	exit.Comparison = contract.Comparison{Devices: ids, Failed: &contract.FailedTrial{Fingerprint: bad.Comparison.Fingerprint, Job: exit.Job, Revision: "original"}}
	for _, verdict := range []contract.Observation{fresh, bad} {
		c := price(verdict, exit).Comparisons.For(ids)
		if c.Fingerprint == "" || c.Matched != verdict.Comparison.Matched || c.Failed != nil {
			t.Fatalf("command exit changed or disclosed comparison history: %+v", c)
		}
	}
	// A shard trial has no card pin. Changing groups while trying a
	// replacement must not rotate its key a second time after it exits.
	first, second := exit, exit
	first.Comparison = contract.Comparison{Devices: []string{"cuda:0", "cuda:1"}, Failed: &contract.FailedTrial{Fingerprint: "old", Job: "first", Revision: "before"}}
	second.Comparison.Devices = []string{"cuda:1", "cuda:2"}
	first.Job, second.Job = "first", "second"
	token := price(first).Superseded.For(first.Comparison.Devices).TrialRevision(exit.Comparison.Failed.Fingerprint)
	second.Comparison.Failed = &contract.FailedTrial{Fingerprint: exit.Comparison.Failed.Fingerprint, Job: second.Job, Revision: token}
	tried := price(first, second).Superseded.For(second.Comparison.Devices)
	if tried.TrialRevision(exit.Comparison.Failed.Fingerprint) != token || tried.TrialRevision("old") == first.Comparison.Failed.Revision {
		t.Fatalf("retry lost the last shard group: %+v", tried)
	}
	if c := price(bad, fresh).Comparisons.For(ids); c.Matched || c.Timing != nil {
		t.Fatalf("overlapping success priced a mismatch: %+v", c)
	}
	state.Fold([]contract.Observation{fresh}, nil)
	m.Inventory.BinarySHA256 = "changed"
	invalid := record(13, time.Minute)
	invalid.Comparison.Invalidated = true
	invalid.Job = "overlap"
	repriced := BuildCommitted(&state, []contract.Observation{invalid, record(14, 2*time.Second)})
	if got := repriced.Estimate(workInput("overlap"), v, m).OnDevices(ids); got.Duration != 2*time.Second {
		t.Fatalf("job estimate reused invalidated evidence: %+v", got)
	}
	if e := price(invalid); len(e.Comparisons) != 0 || !e.Superseded.For(ids).Invalidated {
		t.Fatalf("in-flight change left a usable proof: %+v", e)
	}
	if e := price(invalid, record(14, 2*time.Second)); e.Duration != 2*time.Second {
		t.Fatalf("requalification inherited invalidated run: %+v", e)
	}
}

// Every kind of work on a machine teaches one cost per resource, by
// comparing each run only with its own kind.
func TestSlowdownLearnedAcrossKinds(t *testing.T) {
	const cores, device = 0.05, 0.5
	series := func(noise float64) []contract.Observation {
		r := rand.New(rand.NewPCG(1, 2))
		var out []contract.Observation
		for k := range 240 {
			kind := k % 6
			load, shared := r.Float64()*10, float64(r.IntN(2))
			run := math.Exp(float64(kind) + 2 + cores*load + device*shared + noise*r.NormFloat64())
			o := obs(k, "a", contract.OutcomeAccepted, secs(run))
			overlap := secs(run * shared)
			o.Work, o.DeviceOverlap, o.Beside = contract.WorkKey(fmt.Sprint(kind)), &overlap, &contract.Load{Cores: load, DiskBytesPerSecond: 1}
			out = append(out, o)
		}
		return out
	}
	price := func(e contract.Estimator, fingerprint string) contract.Estimate {
		in := workInput("")
		in.Work = "3"
		return e.Estimate(in, cpuVariant, machine("a", fingerprint))
	}
	all := series(0.1)
	got := price(BuildCommitted(nil, all), "fp1")
	if s := got.Slowdown; math.Abs(s.Cores-cores) > 0.01 || math.Abs(s.Device-device) > 0.05 || s.Disk != 0 {
		t.Fatalf("learned %+v", s)
	}
	if got.Usual.Cores < 2 || got.Usual.Cores > 8 {
		t.Fatalf("usual conditions: %+v", got.Usual)
	}
	var state, restored State
	state.Fold(all, func(string) bool { return false })
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &restored); err != nil {
		t.Fatal(err)
	}
	if again := price(BuildCommitted(&restored, nil), "fp1"); again.Slowdown != got.Slowdown || again.Usual != got.Usual {
		t.Fatalf("retention changed the slowdown: %+v, %+v", again, got)
	}
	if s := price(BuildCommitted(&restored, nil), "new").Slowdown; s != (contract.Pressure{}) {
		t.Fatalf("changed hardware inherited contention: %+v", s)
	}
	// Two noisy runs of each kind establish nothing, and neither does load
	// that made no difference.
	if s := price(BuildCommitted(nil, series(2)[:12]), "fp1").Slowdown; s.Cores > 0.2 {
		t.Fatalf("noise established a penalty: %+v", s)
	}
	// Runs at almost the same load fit a steep cost. It must not predict
	// more at a load they never saw than the slowest of them took.
	var close []contract.Observation
	for k, run := range []float64{100, 120, 140} {
		o := obs(k, "a", contract.OutcomeAccepted, secs(run))
		o.Work, o.Beside = "3", &contract.Load{Cores: 4 + float64(k)/100, DiskBytesPerSecond: 1}
		close = append(close, o)
	}
	if g := price(BuildCommitted(nil, close), "fp1").Growth(contract.Pressure{Cores: 12}); g < 1 || g > 1.4 {
		t.Fatalf("a run beside 12 more cores was priced at %v times as long", g)
	}
}
