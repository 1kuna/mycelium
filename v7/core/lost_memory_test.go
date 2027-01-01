package core

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLostGPUOverRAMMarksSameJobAcrossRestart(t *testing.T) {
	const gib = 1 << 30
	for _, tc := range []struct {
		name, platform string
		unified        bool
		peak           uint64
		marked         bool
		recovers       bool
	}{
		{"unified over grant", "cuda", true, 89 * gib, true, false},
		{"unified within grant", "cuda", true, 29 * gib, false, false},
		{"discrete over grant", "cuda", false, 89 * gib, false, false},
		{"CPU over grant", "cpu", false, 89 * gib, false, false},
		{"original worker returns", "cuda", true, 89 * gib, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t)
			e.cfg.Variants = func(s contract.Spec, x *contract.Extension) ([]contract.Variant, error) {
				variants, err := cpuVariants(s, x)
				v := &variants[0]
				v.FirstRunHost = 29 * gib
				if tc.platform != "cpu" {
					v.Target.Platform, v.Cards = tc.platform, 1
					if !tc.unified {
						v.FirstRunDevice = 4 * gib
					}
				}
				return variants, err
			}
			r := newRig(t, e)
			station := func(id string) *station {
				w := r.station(id)
				w.Inventory.RAMBytes = 121 * gib
				w.Sample.Pools[0].CapacityBytes, w.Sample.Pools[0].FreeBytes = 121*gib, 121*gib
				if tc.platform != "cpu" {
					w.Inventory.Kind.Platforms = []string{"cpu", tc.platform}
					w.Inventory.Devices = []contract.Device{{ID: "card", Platform: tc.platform, Unified: tc.unified, MemoryBytes: 32 * gib}}
					if tc.unified {
						w.Inventory.Kind.MemoryLayout = "unified"
					} else {
						w.Sample.Pools = append(w.Sample.Pools, contract.Pool{Name: "card", CapacityBytes: 32 * gib, FreeBytes: 32 * gib})
					}
				}
				return w
			}
			s := spec("allocate")
			job := r.queue(t, s)
			original := station("original")
			original.report(t)
			r.plan(t)
			first := original.start(t)
			original.Sample.Attempts = []contract.AttemptReading{
				{Ref: first, HighWater: map[string]uint64{"ram": tc.peak}},
			}
			original.report(t, running(first))
			r.clock.Advance(machineLossGrace)
			r.plan(t)
			if got := e.stored(job.ID).LostOverRAM; got != tc.marked {
				t.Fatalf("after loss: marked %t, want %t", got, tc.marked)
			}
			r.restart(t)
			if got := e.stored(job.ID).LostOverRAM; got != tc.marked {
				t.Fatalf("after restart: marked %t, want %t", got, tc.marked)
			}
			custodian, attempt := original, first
			if tc.recovers {
				live := running(first)
				live.LiveTree = true
				reply := original.report(t, live)
				if find(reply, contract.ActStop) != nil || len(reply.Stale) != 0 {
					t.Fatalf("returning attempt was ordered to stop: %+v", reply)
				}
			} else {
				custodian = station("peer")
				custodian.report(t)
				r.plan(t)
				if tc.marked {
					r.restart(t) // the replacement was planned but has not been delivered
				}
				d := find(custodian.report(t), contract.ActStart)
				if d == nil || d.Ref.Job != job.ID || d.Ref.Attempt != first.Attempt+1 || d.Launch.Expected["ram"] != 29*gib {
					t.Fatalf("expected the same 29 GiB booking for the retry, got %+v", d)
				}
				attempt = d.Ref
				custodian.report(t, running(attempt))
			}
			custodian.finish(t, contract.AttemptResult{Ref: attempt, Success: true, Released: true, Run: time.Minute,
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 12 * gib, Clean: true}}})
			if finished := e.stored(job.ID); finished.State != contract.StateSucceeded || finished.LostOverRAM {
				t.Fatalf("after successful retry: state %s, marked %t", finished.State, finished.LostOverRAM)
			}
			if repeat := r.queue(t, s); e.stored(repeat.ID).LostOverRAM {
				t.Fatal("a new submission inherited the lost job's mark")
			}
		})
	}
}
