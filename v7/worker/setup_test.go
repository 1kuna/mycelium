package worker

import (
	"context"
	"fmt"
	"testing"

	"mycelium/v7/contract"
)

type gatedSetup struct {
	fakeStager
	entered chan contract.AttemptRef
	release chan struct{}
}

func (s gatedSetup) Stage(ctx context.Context, l contract.Launch, dir string) (contract.Staged, error) {
	s.entered <- l.Ref
	select {
	case <-s.release:
		return s.fakeStager.Stage(ctx, l, dir)
	case <-ctx.Done():
		return contract.Staged{}, ctx.Err()
	}
}

func TestAdaptiveSetupAdmission(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cap, firstRun int
	}{
		{name: "configured", cap: 2, firstRun: 2},
		{name: "automatic", firstRun: 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := makeHarness(t)
			h.prober.set(func(s *contract.Sample) {
				s.FreeCPUs = 4
				s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30, ReserveBytes: 1 << 30}}
				s.Disk = []contract.DiskVolume{{ID: "local", StateRoot: true, CacheRoot: true, RoomBytes: 20 << 30}}
			})
			stager := gatedSetup{entered: make(chan contract.AttemptRef, 5), release: make(chan struct{})}
			cfg := h.config()
			cfg.Node.SetupPermits, cfg.Stager = tc.cap, stager
			h.bootWith(cfg)
			h.cycle()

			first := h.api.last().SetupPermits
			t.Logf("healthy setup limit: %d", first)
			var starts []contract.Directive
			for i := 0; i < min(first, tc.firstRun); i++ {
				starts = append(starts, start(contract.AttemptRef{Job: fmt.Sprintf("setup-%d", i), Attempt: 1}))
			}
			h.api.push(contract.CheckinReply{Directives: starts})
			h.cycle()
			h.until(func() bool { return len(stager.entered) == len(starts) }, false)
			if h.runner.count() != 0 {
				t.Fatal("the commands started before the staging gate opened")
			}

			// Withdraw spare capacity while these attempts still own setup.
			h.prober.set(func(s *contract.Sample) { s.FreeCPUs = 1 })
			h.cycle()
			pressured := h.api.last().SetupPermits
			extra := start(contract.AttemptRef{Job: "late-offer", Attempt: 1})
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{extra}})
			h.cycle()
			h.cycle()
			refused, ok := h.report(extra.Ref)
			if !ok || refused.Phase != contract.PhaseRefused || refused.Cause == nil || refused.Cause.Code != contract.CauseSetupBusy {
				t.Fatalf("the late offer crossed the setup window: %+v", refused)
			}

			close(stager.release)
			h.until(func() bool { return h.runner.count() == len(starts) }, false)
			for _, d := range starts {
				h.until(h.phase(d.Ref, contract.PhaseRunning), false)
			}
			t.Logf("busy setup limit: %d; launched together after staging: %d", pressured, h.runner.count())
			if h.runner.count() != tc.firstRun || tc.cap == 0 && pressured != 1 {
				t.Fatalf("want %d concurrent launches and automatic backoff", tc.firstRun)
			}

			h.prober.set(func(s *contract.Sample) { s.FreeCPUs = 4 })
			h.cycle()
			if got := h.api.last().SetupPermits; got != tc.firstRun {
				t.Fatalf("healthy capacity did not recover: %d", got)
			}
		})
	}
}

func TestAdaptiveSetupResourcePressure(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*worker)
		want   int
	}{
		{"healthy", func(*worker) {}, 8},
		{"CPU slice", func(w *worker) { w.cfg.Node.Role, w.cfg.Node.SliceCores = "interactive", 3.5 }, 3},
		{"physical reserve", func(w *worker) { w.sample.Pools[0].FreeBytes = w.sample.Pools[0].ReserveBytes }, 1},
		{"OS memory pressure", func(w *worker) { w.sample.Pools[0].Pressure = true }, 1},
		{"stall with free RAM measured", func(w *worker) { w.sample.Pools[0].Pressure, w.sample.Pools[0].ReclaimableBytes = true, 1 }, 8},
		{"no disk room", func(w *worker) { w.sample.Disk[0].RoomBytes = 0 }, 1},
		{"separate cache full", func(w *worker) {
			w.sample.Disk[0].CacheRoot = false
			w.sample.Disk = append(w.sample.Disk, contract.DiskVolume{CacheRoot: true})
		}, 8},
		{"unpaired writes", func(w *worker) { w.sample.Disk[0].WritesUnpaired = true }, 1},
		{"failed disk sample", func(w *worker) { w.diskFailed = true }, 1},
		{"failed RAM sample", func(w *worker) { w.memoryFailed = true }, 1},
		{"no sample", func(w *worker) { w.sample = contract.Sample{} }, contract.SetupLimit(0)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := worker{
				inventory: contract.Inventory{LogicalCPUs: 8},
				sample: contract.Sample{FreeCPUs: 8,
					Pools: []contract.Pool{{Name: "ram", FreeBytes: 8 << 30, ReserveBytes: 1 << 30}},
					Disk:  []contract.DiskVolume{{StateRoot: true, CacheRoot: true, RoomBytes: 8 << 30}}},
			}
			tc.change(&w)
			if got := w.setupLimitLocked(); got != tc.want {
				t.Fatalf("setup window: got %d, want %d", got, tc.want)
			}
		})
	}
}

func TestATypedCommandAtHomeNeedsNoSetup(t *testing.T) {
	h := makeHarness(t)
	stager := gatedSetup{entered: make(chan contract.AttemptRef, 5), release: make(chan struct{})}
	cfg := h.config()
	cfg.Node.SetupPermits, cfg.Stager = 1, stager
	h.bootWith(cfg)
	h.cycle()
	here, elsewhere := start(contract.AttemptRef{Job: "here", Attempt: 1}), start(contract.AttemptRef{Job: "elsewhere", Attempt: 1})
	here.Launch.Typed = &contract.Typed{Call: "a", Machine: cfg.Node.Host}
	elsewhere.Launch.Typed = &contract.Typed{Call: "b", Machine: "another"}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(contract.AttemptRef{Job: "busy", Attempt: 1}), here, elsewhere}})
	h.cycle()
	h.cycle()
	if r, ok := h.report(here.Ref); ok && r.Phase == contract.PhaseRefused {
		t.Fatalf("it was refused where it was typed: %+v", r.Cause)
	}
	if r, ok := h.report(elsewhere.Ref); !ok || r.Phase != contract.PhaseRefused {
		t.Fatalf("one from elsewhere crossed the limit: %+v", r)
	}
	close(stager.release)
	h.until(func() bool { return h.runner.count() == 2 }, false)
}
