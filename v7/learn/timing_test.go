package learn

import (
	"encoding/json"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestShadowTimingReceipts(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	work := contract.TimingWork{Project: "test", Tool: "tool"}
	history := make(TimingHistory)
	add := func(host, fingerprint string, outcome contract.Outcome, run, setup, release, restore time.Duration) {
		history.Add(contract.Observation{At: at, Machine: host, Fingerprint: fingerprint, Variant: "cpu", Work: "command", Outcome: outcome,
			Timing: &contract.AttemptTiming{TimingWork: work, Inputs: "input", Run: run, Setup: setup, Release: release, Restore: restore, Resuming: true}})
	}
	for range 10 {
		add("here", "old", contract.OutcomeAccepted, time.Hour, time.Hour, time.Hour, time.Hour)
	}
	for range 10 {
		add("here", "current", contract.OutcomeAccepted, time.Second, 2*time.Second, 3*time.Second, 4*time.Second)
		add("here", "current", contract.OutcomeHostFault, time.Hour, 0, 0, 0)
	}
	add("there", "another", contract.OutcomeAccepted, time.Minute, 0, 0, 0)
	q := TimingQuery{TimingWork: work, Work: "command", Inputs: "input", Machine: "here", Fingerprint: "current", Variant: "cpu", Resuming: true}
	if got := history.Predict(q, at); got != (TimingEstimate{}) {
		t.Fatalf("same-timestamp records leaked into prediction: %+v", got)
	}
	now := at.Add(time.Second)
	got := history.Predict(q, now)
	if got.Run != (PhaseEstimate{time.Second, time.Minute, 10, "inputs"}) ||
		got.Setup.Typical != 2*time.Second || got.Release.Typical != 3*time.Second || got.Restore.Typical != 4*time.Second {
		t.Fatalf("unexpected phase estimates: %+v", got)
	}
	q.Elapsed = 7 * time.Second
	if got := history.Predict(q, now); got.Run.Typical != q.Elapsed || got.RunLowerBound != q.Elapsed {
		t.Fatalf("lost the running attempt's own lower bound: %+v", got)
	}
	q.Machine, q.Elapsed = "new", 0
	if got := history.Predict(q, now); got.Run.Scope != "fleet" || got.Run.Samples != 11 {
		t.Fatalf("unseen host should use compatible project evidence: %+v", got)
	}
	q.Project = "another project"
	if got := history.Predict(q, now); got != (TimingEstimate{}) {
		t.Fatalf("cross-project evidence: %+v", got)
	}
}

func TestShadowUsesRetainedReceipts(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	target := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	m := contract.MachineView{ID: "host", Inventory: contract.Inventory{
		Fingerprint: "inventory", Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
	}}
	v := contract.Variant{Target: target}
	o := contract.Observation{At: now, Machine: m.ID, Variant: contract.VariantKeyOn(v, m.Inventory.KindFor(target)), Work: "work", Fingerprint: "inventory",
		Timing: &contract.AttemptTiming{TimingWork: contract.TimingWork{Project: "p"}, Release: time.Second, SaveOnStop: true}}
	data, err := json.Marshal(o)
	if err != nil {
		t.Fatal(err)
	}
	var saved contract.Observation
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	input := contract.EstimateInput{TimingWork: saved.Timing.TimingWork, Work: saved.Work}
	obs := []contract.Observation{saved}
	at := now.Add(time.Second)
	est := Build(nil, obs, at)
	before, after := Build(nil, nil, at).Estimate(input, v, m), est.Estimate(input, v, m)
	if before.Duration != after.Duration || before.Setup != after.Setup || before.SaveTime != after.SaveTime || before.Success != after.Success {
		t.Fatalf("shadow-only receipt changed incumbent timing")
	}
	if got := est.(ShadowEstimator).ShadowTiming(ShadowTimingInput{EstimateInput: input, Elapsed: 6 * time.Second, SaveOnStop: true}, v, m, at); got.Release.Typical != time.Second || got.Run.Samples != 0 || got.RunLowerBound != 6*time.Second {
		t.Fatalf("retained receipt did not teach the release phase only: %+v", got)
	}
}
