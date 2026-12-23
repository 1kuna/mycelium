package scenario

import (
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// Exercise normal submission, planning, grant and release with the fleet's
// injected clock. Each card in this inventory holds 24 GiB.
func TestGPUPlacement(t *testing.T) {
	t.Parallel()
	job := func(name string, device float64) contract.Spec { return sized(gpu(name, device), 4) }
	big := job("big", 30)
	big.Needs.GPU = &contract.GPUSelection{Shardable: true}
	t.Run("oversized model shards and releases both cards", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		m := f.machine("two-gpu-a")
		j := f.submit(big)
		f.until("sharded model starts", m.runsAny(j.ID))
		l := m.attempt(j.ID).launch
		if !slices.Equal(l.Devices, []string{"cuda:0", "cuda:1"}) || l.Expected["cuda:0"] != 15*gib || l.Expected["cuda:1"] != 15*gib || l.WholeDevices {
			t.Fatalf("sharded grant: devices %v, charges %v, whole %v", l.Devices, l.Expected, l.WholeDevices)
		}
		if status := f.job(j.ID).Reason; status != "sharded across 2 cuda cards" {
			t.Fatalf("sharded status: %q", status)
		}
		if err := m.exit(j.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		a, b := f.submit(job("one", 8)), f.submit(job("two", 8))
		f.until("both cards released", func() bool { return m.runs(a.ID) && m.runs(b.ID) })
	})
	t.Run("measured jobs use an idle card before sharing one", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		m := f.machine("two-gpu-a")
		work := job("small", 8)
		work.Needs.GPU = big.Needs.GPU // supports sharding, but fits on one card
		first := f.submit(work)
		f.until("first run starts", m.runsAny(first.ID))
		a := m.attempt(first.ID)
		if err := f.c.Complete(f.ctx, contract.AttemptResult{
			Ref: a.ref, Machine: m.id, Session: m.session, StartedAt: a.began,
			Released: true, Success: true, Outcome: contract.OutcomeAccepted, Outputs: contract.FileManifest{},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 4 * gib, Clean: true}, "card": {Bytes: 8 * gib, Clean: true}},
		}); err != nil {
			t.Fatal(err)
		}
		a.phase = contract.PhaseExited
		blocker := f.submit(job("temporary", 20))
		f.until("first card is occupied", m.runsAny(blocker.ID))
		b := f.submit(keyed(work, "again"))
		f.until("learned job starts on the second card", m.runsAny(b.ID))
		if got := m.attempt(b.ID).launch.Devices; !slices.Equal(got, []string{"cuda:1"}) {
			t.Fatalf("first learned grant has devices %v", got)
		}
		if err := m.exit(blocker.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		c := f.submit(keyed(work, "idle"))
		f.until("another learned job starts", m.runsAny(c.ID))
		if got := m.attempt(c.ID).launch.Devices; !slices.Equal(got, []string{"cuda:0"}) {
			t.Fatalf("second learned grant has devices %v, want the idle card", got)
		}
		d := f.submit(keyed(work, "share"))
		f.until("a third learned job shares a card", m.runsAny(d.ID))
		l := m.attempt(d.ID).launch
		if len(l.Devices) != 1 || l.Expected[l.Devices[0]] != 8*gib || l.WholeDevices {
			t.Fatalf("shared grant: devices %v, charges %v", l.Devices, l.Expected)
		}
		if status := f.job(d.ID).Reason; status != "one shared cuda card" {
			t.Fatalf("shared status: %q", status)
		}
	})
	t.Run("big head holds both cards against small backfill", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		m := f.machine("two-gpu-a")
		a := f.submit(job("in-flight", 12))
		f.until("one card is busy", m.runsAny(a.ID))
		head := f.submit(big)
		f.until("big job waits for both cards", func() bool {
			h := f.job(head.ID).Hold
			return h != nil && h.Kind == contract.ReasonWaitingForRoom && strings.Contains(h.Detail, "needs capacity on 2 cuda cards")
		})
		for _, name := range []string{"backfill-1", "backfill-2", "backfill-3"} {
			f.clock.Advance(time.Second)
			tail := f.submit(job(name, 10))
			f.step()
			f.step()
			if got := f.job(tail.ID); got.Hold == nil || got.Hold.Kind != contract.ReasonBehindHigher {
				view, _ := f.node.Queue.View(f.ctx)
				t.Fatalf("backfill state %s hold %+v, big hold %+v, fences %+v, ranks %v", got.State, got.Hold, f.job(head.ID).Hold, view.Plan.Fences, view.Plan.Ranked)
			}
		}
		if err := m.exit(a.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.until("big job starts first when both cards have room", m.runsAny(head.ID))
	})
	t.Run("one unified GPU uses its RAM reserve", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 40, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 40 * gib, Unified: true}}}
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve = 4 * gib
		f.step()
		j := f.submit(big)
		f.until("big model starts on one unified GPU", m.runsAny(j.ID))
		grant := m.attempt(j.ID).launch
		if len(grant.Devices) != 1 || len(grant.Expected) != 1 || grant.Expected["ram"] != 34*gib {
			t.Fatalf("unified grant: devices %v, charges %v", grant.Devices, grant.Expected)
		}
		oversized := big
		oversized.Needs.MemoryGB = 34
		waits(f, f.submit(keyed(oversized, "oversized-unified")), "36.0 GiB")
	})
	t.Run("a model larger than every card waits with the fix and starts on a larger card", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		j := f.submit(job("not-shardable", 30))
		waits(f, j, "30.0 GiB", "shardable: true")
		f.until("it starts on the larger card", f.join(largeGPU, "late-large").runsAny(j.ID))
	})
	t.Run("a device shortfall that releases cannot clear leaves no fence", func(t *testing.T) {
		f := newFleet(t, smallGPU)
		m := f.machine("small-gpu-a")
		m.deviceUsed = map[string]uint64{"cuda:0": 40 << 20}
		f.step()
		head := f.submit(class(job("uses-nominal-capacity", 16), "deadline"))
		f.until("head reports an allocatable memory shortfall", func() bool {
			hold := f.job(head.ID).Hold
			return hold != nil && strings.Contains(hold.Detail, "usable device memory remains too low")
		})
		view, err := f.node.Queue.View(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(view.Plan.Fences) != 0 {
			t.Fatalf("unreachable head fenced room: %+v", view.Plan.Fences)
		}
		fitting := f.submit(job("fits-usable-memory", 12))
		f.until("fitting job starts while head waits", m.runsAny(fitting.ID))
	})
}

func TestUnifiedGPUQueue(t *testing.T) {
	t.Parallel()
	unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
		devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
	t.Run("first runs share the card and reserve host plus device RAM", func(t *testing.T) {
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve, m.ownerRAM = 4*gib, 5*gib
		f.step()
		a := f.submit(sized(gpu("first", 23), 24))
		f.until("first GPU attempt runs", m.runsAny(a.ID))
		m.attempt(a.ID).foot = 44 * gib
		f.step()
		b := f.submit(sized(gpu("second", 6), 20))
		f.until("both GPU attempts run", func() bool { return m.runs(a.ID) && m.runs(b.ID) })
		for id, ram := range map[string]uint64{a.ID: 47 * gib, b.ID: 26 * gib} {
			l := m.attempt(id).launch
			if l.WholeDevices || !slices.Equal(l.Devices, []string{"cuda:0"}) || len(l.Expected) != 1 || l.Expected["ram"] != ram {
				t.Fatalf("job %s devices %v, whole %t, charges %v", id, l.Devices, l.WholeDevices, l.Expected)
			}
		}
		exclusive := sized(gpu("exclusive", 6), 20)
		exclusive.ExclusiveDevice = true
		c := f.submit(exclusive)
		f.step()
		if h := f.job(c.ID).Hold; h == nil || h.Kind != contract.ReasonWaitingForRoom ||
			!strings.Contains(h.Detail, "exclusive use of the cuda device") {
			t.Fatalf("exclusive hold: %+v", h)
		}
	})
	t.Run("memory waits on the attempts holding it", func(t *testing.T) {
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve, m.ownerRAM = 4*gib, 5*gib
		f.step()
		a := f.submit(sized(gpu("first", 23), 24))
		f.until("first GPU attempt runs", m.runsAny(a.ID))
		m.attempt(a.ID).foot = 44 * gib
		f.step()
		b := f.submit(sized(gpu("large", 104), 10))
		f.step()
		if h := f.job(b.ID).Hold; h == nil || h.Kind != contract.ReasonWaitingForRoom ||
			!strings.Contains(h.Detail, "running attempts") || !strings.Contains(h.Detail, "112.0 GiB") {
			t.Fatalf("memory hold: %+v", h)
		}
	})
	t.Run("sharing beside a service waits for RAM that is free at once", func(t *testing.T) {
		f := newFleet(t, unified)
		f.planner = "pour"
		f.restart()
		m := f.machine("unified-a")
		m.reserve = 4 * gib
		f.step()
		a := f.submit(class(sized(gpu("service", 23), 24), "interactive"))
		f.until("the service runs", m.runsAny(a.ID))
		m.attempt(a.ID).foot = 47 * gib
		m.othersCache = 61 * gib
		f.step()
		b := f.submit(sized(gpu("second", 28), 20))
		f.step()
		h := f.job(b.ID).Hold
		if h == nil || h.Kind != contract.ReasonWaitingForRoom || h.By != nil {
			t.Fatalf("hold: %+v", h)
		}
		for _, text := range []string{"48.0 GiB of RAM free at once", "9.0 GiB is free", "61.0 GiB more is file cache", a.ID} {
			if !strings.Contains(h.Detail, text) {
				t.Errorf("%q does not say %q", h.Detail, text)
			}
		}
		m.othersCache = 0
		f.until("it shares the card once the cache is gone", m.runsAny(b.ID))
	})
	t.Run("idle accelerator advice precedes CPU advice", func(t *testing.T) {
		f := newFleet(t, unified, xpuHost, macGPU)
		m := f.machine("unified-a")
		a := sized(gpu("exclusive", 23), 24)
		a.ExclusiveDevice = true
		first := f.submit(a)
		f.until("exclusive attempt runs", m.runsAny(first.ID))
		b := f.submit(sized(gpu("portable", 6), 20))
		f.step()
		got := f.job(b.ID)
		// Priced port comparisons lead; the idle-room advice follows them.
		idle := slices.DeleteFunc(slices.Clone(got.VariantAdvice), func(a string) bool { return strings.Contains(a, "could move the fleet") })
		if got.Hold == nil || !strings.Contains(got.Hold.Detail, "exclusive") ||
			len(idle) < 3 || !strings.Contains(idle[0], "2 idle xpu cards") ||
			!strings.Contains(idle[1], "metal") || !strings.Contains(idle[2], "cpu") {
			t.Fatalf("wait: %+v, variant advice: %v", got.Hold, got.VariantAdvice)
		}
	})
}

// waits checks that no machine here can run the job and that it says why.
func waits(f *fleet, j contract.Job, why ...string) {
	f.t.Helper()
	f.step()
	h := f.job(j.ID).Hold
	if h == nil || h.Kind != contract.ReasonCantRunAnywhere {
		f.t.Fatalf("hold %+v, want %s", h, contract.ReasonCantRunAnywhere)
	}
	for _, text := range why {
		if !strings.Contains(h.Detail, text) {
			f.t.Fatalf("hold %+v does not say %q", h, text)
		}
	}
}
