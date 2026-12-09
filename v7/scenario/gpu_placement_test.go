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
	job := func(name string, device float64) contract.Spec { return sized(gpu(name, device), 4) }
	big := job("big", 30)
	big.Needs.GPU = &contract.GPUSelection{Shardable: true}
	t.Run("oversized model shards and releases both cards", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		m := f.machine("two-gpu-a")
		j := f.submit(big)
		f.until("sharded model starts", m.runsAny(j.ID))
		l := m.attempt(j.ID).launch
		if !slices.Equal(l.Devices, []string{"cuda:0", "cuda:1"}) || l.Expected["cuda:0"] != 24*gib || l.Expected["cuda:1"] != 24*gib {
			t.Fatalf("sharded grant: devices %v, charges %v", l.Devices, l.Expected)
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
	t.Run("measured jobs pack an occupied card before an empty one", func(t *testing.T) {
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
		blocker := f.submit(job("temporary", 8))
		f.until("first card is occupied", m.runsAny(blocker.ID))
		b := f.submit(keyed(work, "again"))
		f.until("learned job starts on the second card", m.runsAny(b.ID))
		if got := m.attempt(b.ID).launch.Devices; !slices.Equal(got, []string{"cuda:1"}) {
			t.Fatalf("first learned grant has devices %v", got)
		}
		if err := m.exit(blocker.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		c := f.submit(keyed(work, "pack"))
		f.until("another learned job starts", m.runsAny(c.ID))
		l := m.attempt(c.ID).launch
		if !slices.Equal(l.Devices, []string{"cuda:1"}) || l.Expected["cuda:1"] != 8*gib || l.WholeDevices {
			t.Fatalf("packed grant: devices %v, charges %v", l.Devices, l.Expected)
		}
		if status := f.job(c.ID).Reason; status != "one shared cuda card" {
			t.Fatalf("shared status: %q", status)
		}
	})
	t.Run("big head holds both cards against small backfill", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		m := f.machine("two-gpu-a")
		a := f.submit(job("in-flight", 8))
		f.until("one card is busy", m.runsAny(a.ID))
		head := f.submit(big)
		f.until("big job waits for both cards", func() bool {
			h := f.job(head.ID).Hold
			return h != nil && h.Kind == contract.ReasonWaitingForRoom && strings.Contains(h.Detail, "2 free cuda cards")
		})
		for _, name := range []string{"backfill-1", "backfill-2", "backfill-3"} {
			f.clock.Advance(time.Second)
			tail := f.submit(job(name, 8))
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
		peer := f.submit(keyed(oversized, "oversized-unified"))
		f.step()
		if h := f.job(peer.ID).Hold; h == nil || h.Kind != contract.ReasonCantRunAnywhere ||
			!strings.Contains(h.Detail, "one cuda card uses unified RAM") || !strings.Contains(h.Detail, "36.0 GiB") {
			t.Fatalf("oversized unified hold: %+v", h)
		}
	})
	t.Run("non-shardable model explains why it waits", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		j := f.submit(job("not-shardable", 30))
		f.step()
		if h := f.job(j.ID).Hold; h == nil || h.Kind != contract.ReasonCantRunAnywhere ||
			!strings.Contains(h.Detail, "30.0 GiB") || !strings.Contains(h.Detail, "does not support sharding") {
			t.Fatalf("non-shardable hold: %+v", h)
		}
	})
}
