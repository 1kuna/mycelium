package core

import (
	"bytes"
	"encoding/json"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/learn"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

func TestLostAttemptBooksObservedOverageBeforeReplacement(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		peak, want uint64
		restart    bool
	}{
		{peak: 6, want: 8},
		{peak: 19, want: 19},
		{peak: 40, want: 30, restart: true},
	} {
		peak := tc.peak
		e := newEnv(t)
		e.cfg.Variants = func(s contract.Spec, extension *contract.Extension) ([]contract.Variant, error) {
			variants, err := cpuVariants(s, extension)
			variants[0].FirstRunHost = uint64(s.Needs.MemoryGB * gib)
			return variants, err
		}
		r := newRig(t, e)
		s := spec("allocate", "fixture")
		s.Needs.MemoryGB = 8
		e.submit(s)
		originalHost := inventory
		originalHost.RAMBytes = 64 * gib
		e.checkinInventory(e.clock.Now(), "original", "one", originalHost)
		e.tick()
		d := find(e.checkinInventory(e.clock.Now(), "original", "one", originalHost), contract.ActStart)
		if d == nil {
			t.Fatal("missing original grant")
		}
		original := d.Ref
		e.q.mu.Lock()
		booking := e.q.attempts[store.AttemptID(original)].Expected["ram"]
		e.q.mu.Unlock()
		if booking != 8*gib {
			t.Fatalf("initial grant: %d bytes, want 8 GiB", booking)
		}
		_, err := e.q.Checkin(e.ctx, contract.Checkin{
			Machine: "original", Session: "one", Attempts: []contract.AttemptReport{running(original)},
			Sample: contract.Sample{At: e.clock.Now(), Attempts: []contract.AttemptReading{
				{Ref: original, HighWater: map[string]uint64{"ram": peak * gib}},
			}},
		})
		must(t, err)
		e.clock.Advance(machineLossGrace)
		if tc.restart {
			e.tick()
			if got := e.lastObs().MemoryFloor["ram"]; got != peak*gib {
				t.Fatalf("before restart: recorded %d bytes, want %d GiB", got, peak)
			}
			r.restart(t)
		}
		e.checkin("replacement", "two")
		e.tick()
		next := find(e.checkin("replacement", "two"), contract.ActStart)
		if next == nil || next.Ref.Attempt != original.Attempt+1 {
			t.Fatalf("peak %d GiB: missing replacement: %+v", peak, next)
		}
		if got, want := next.Launch.Expected["ram"], tc.want*gib; got != want {
			t.Fatalf("replacement booked %d GiB for a %d GiB peak, want %d GiB", got/gib, peak, want/gib)
		}
		if tc.restart {
			e.checkin("replacement", "two", running(next.Ref))
			code := 0
			must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: next.Ref, Machine: "replacement", Session: "two",
				Success: true, ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: true, Run: time.Minute,
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 9 * gib, Clean: true}}}))
			r.restart(t)
			e.submit(s)
			e.checkin("replacement", "two")
			e.tick()
			repeat := find(e.checkin("replacement", "two"), contract.ActStart)
			if repeat == nil || repeat.Launch.Expected["ram"] != 9*gib {
				t.Fatalf("clean run did not replace lost peak: %+v", repeat)
			}
		}
	}
}

func TestRetainedCheckoutMemorySizesNextGrant(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e := newEnv(t)
	e.cfg.Planner, e.cfg.Learn = pour.New(), learn.Build
	e.reopen()
	e.blobs.add(ref(1), ref(2), ref(3), ref(4), ref(5))
	s := spec("tool", "test", "--filter", "fast")
	inv := inventory
	inv.Kind.MemoryLayout = "discrete"
	report := func() contract.CheckinReply { return e.checkinInventory(e.clock.Now(), "a", "one", inv) }
	grant := func(revision int) *contract.Directive {
		t.Helper()
		s.Files = contract.FileManifest{contract.SourceBundle: ref(revision)}
		e.submit(s)
		report()
		e.tick()
		d := find(report(), contract.ActStart)
		if d == nil || d.Launch == nil {
			t.Fatal("missing checkout start")
		}
		return d
	}
	finish := func(d *contract.Directive, peak uint64, private, released bool) {
		t.Helper()
		r := running(d.Ref)
		r.PrivateData = private
		e.checkinInventory(e.clock.Now(), "a", "one", inv, r)
		code := 0
		must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: d.Ref, Machine: "a", Session: "one", Success: true,
			ExitCode: &code, Outcome: contract.OutcomeAccepted, Released: released, Run: time.Minute,
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: peak, Clean: true}}, CPUCores: 6}))
	}
	checkCharge := func(d *contract.Directive, want uint64) {
		t.Helper()
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		src := e.q.attempts[store.AttemptID(d.Ref)].MemorySources["ram"]
		if got := d.Launch.Expected["ram"]; got != want || src != contract.MemoryGuess {
			t.Fatalf("received %d from %q, want %d from the earlier checkout", got, src, want)
		}
	}
	finish(grant(1), 11*gib, false, false)
	e.reopen() // the transient hint is recovered from the retained job and attempt
	if o := e.lastObs(); o.CheckoutMemory == "" {
		t.Fatal("checkout hint lost while the finished attempt was still releasing")
	}
	second := grant(2)
	checkCharge(second, 11*gib)
	finish(second, 2*gib, false, true)
	third := grant(3)
	checkCharge(third, 11*gib)
	finish(third, 4*gib, true, true)
	if o := e.lastObs(); o.CheckoutMemory != "" {
		t.Fatal("a private attempt taught checkout memory")
	}
	data, err := json.Marshal(contract.Observation{CheckoutMemory: "transient-checkout-key"})
	must(t, err)
	if bytes.Contains(data, []byte("transient-checkout-key")) {
		t.Fatal("checkout keys must not be written to observations")
	}
	e.reopen()
	fourth := grant(4)
	checkCharge(fourth, 11*gib)
	e.checkinInventory(e.clock.Now(), "a", "one", inv, running(fourth.Ref))
	must(t, e.q.Complete(e.ctx, contract.AttemptResult{Ref: fourth.Ref, Machine: "a", Session: "one", Released: true,
		Outcome: contract.OutcomeJobFault, Run: time.Minute,
		Cause: &contract.Cause{Operation: "run", Class: "job", Code: "memory_killed"},
		Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 13 * gib, Expected: 11 * gib, Killed: true}}}))
	e.reopen()
	checkCharge(grant(5), 26*gib)
}

func TestReplayMemoryRecipeFromRetainedJob(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	s := spec("work")
	s.Environment = contract.Environment{LockFile: "env.lock", Files: map[string][]byte{"env.lock": []byte("v1")}}
	j := &store.Job{ID: "finished", Spec: s, State: contract.StateSucceeded, Dependency: &contract.DependencyState{
		State: "ready", Files: contract.FileManifest{"input": ref(1)},
	}}
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		if err := tx.PutJob(j); err != nil {
			return err
		}
		return tx.Observe(contract.Observation{
			Job: j.ID, Work: e.q.work(j), At: e.clock.Now(), Outcome: contract.OutcomeAccepted,
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 42, Clean: true}},
		})
	})
	if err != nil {
		t.Fatal(err)
	}
	e.reopen()
	key := e.lastObs().MemoryWork
	if key == "" || key != memoryWork(j) {
		t.Fatalf("replayed memory key %q, want %q", key, memoryWork(j))
	}
	j.Dependency.Files["input"] = ref(2)
	if memoryWork(j) == key {
		t.Fatal("changed dependency bytes reused the retained memory key")
	}
	j.Dependency.Files["input"] = ref(1)
	j.Spec.Environment.Files["env.lock"] = []byte("v2")
	if memoryWork(j) == key {
		t.Fatal("changed lock bytes reused the retained memory key")
	}
}

func TestLostMemoryFloorTracksExactRecipeAndLayout(t *testing.T) {
	const gib = 1 << 30
	v := contract.Variant{Target: contract.ExecutionTarget{Platform: "cuda"}, Cards: 1, FirstRunHost: 8 * gib}
	m := contract.MachineView{Inventory: contract.Inventory{
		Kind:     contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "unified"},
		RAMBytes: 64 * gib,
	}}
	kind := m.Inventory.KindFor(v.Target)
	o := contract.Observation{At: time.Now(), MemoryWork: "recipe", Variant: contract.VariantKeyOn(v, kind), Platform: kind}
	lost := o
	lost.MemoryFloor = map[string]uint64{"ram": 100 * gib}
	e := learn.Build(nil, []contract.Observation{lost}, lost.At)
	same := contract.EstimateInput{MemoryWork: "recipe"}
	if got := e.Estimate(same, v, m).LostHost; got != 100*gib {
		t.Fatalf("same recipe and layout: floor %d, want 100 GiB", got)
	}
	if got := e.Estimate(contract.EstimateInput{MemoryWork: "other"}, v, m).LostHost; got != 0 {
		t.Fatalf("different recipe got floor %d", got)
	}
	other := m
	other.Inventory.Kind.MemoryLayout = "discrete"
	if got := e.Estimate(same, v, other).LostHost; got != 0 {
		t.Fatalf("different layout got floor %d", got)
	}
	o.At = o.At.Add(time.Second)
	o.Outcome = contract.OutcomeAccepted
	o.Peaks = map[string]contract.PoolPeak{"ram": {Bytes: 9 * gib, Clean: true}}
	e = learn.Build(nil, []contract.Observation{lost, o}, o.At)
	if got := e.Estimate(same, v, m); got.LostHost != 0 || got.PeakHost != 9*gib {
		t.Fatalf("clean run: floor %d, quote %d", got.LostHost, got.PeakHost)
	}
}
