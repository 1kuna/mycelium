package scenario

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
)

func TestEnforcedColdDeviceMemory(t *testing.T) {
	const full = 32*gib - (1 << 20) // the driver itself uses 1 MiB
	for _, enforced := range []bool{false, true} {
		t.Run(fmt.Sprintf("enforced=%t", enforced), func(t *testing.T) {
			var card contract.Device
			if err := json.Unmarshal(fmt.Appendf(nil, `{"id":"xpu:0","platform":"xpu","memory_bytes":%d,"memory_enforced":%t}`, 32*gib, enforced), &card); err != nil {
				t.Fatal(err)
			}
			host := xpuHost
			host.devices = []contract.Device{card}
			f := newFleet(t, host)
			m := f.machine("xpu-a")
			m.deviceUsed = map[string]uint64{card.ID: 1 << 20}
			xpu := func(name string, gb float64) contract.Spec {
				s := sized(gpu(name, gb), 2)
				s.Needs.Platform.Required = []string{"xpu"}
				return s
			}
			resident := f.submit(xpu("resident", 16))
			f.until("resident starts", m.runsAny(resident.ID))
			// The resident releases VRAM after its footprint is read but
			// before device free is sampled. The driver still needs 1 MiB.
			m.attempt(resident.ID).deviceFoot = map[string]uint64{card.ID: 16 * gib}
			m.attempt(resident.ID).deviceActual = map[string]uint64{card.ID: 0}
			f.step()

			notices := make(chan map[string]string, 4)
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				notices <- map[string]string{"id": fmt.Sprint(body["delivery_id"]), "status": fmt.Sprint(body["status"])}
				w.WriteHeader(http.StatusNoContent)
			}))
			defer receiver.Close()
			allow := []string{receiver.Listener.Addr().(*net.TCPAddr).IP.String()}
			if err := f.node.Queue.SetReceiver(f.ctx, "proj", "agent", contract.Receiver{URL: receiver.URL}); err != nil {
				t.Fatal(err)
			}
			deliver := func() func() {
				ctx, cancel := context.WithCancel(f.ctx)
				done := make(chan error, 1)
				go func() { done <- api.Deliver(ctx, f.node.Queue, "", allow, f.clock) }()
				return func() {
					cancel()
					if err := <-done; err != nil {
						t.Error(err)
					}
				}
			}
			stopDelivery := deliver()
			defer func() { stopDelivery() }()
			spec := xpu("newcomer", 0)
			spec.Project = "proj"
			newcomer, err := f.c.Submit(f.ctx, spec, "agent")
			if err != nil {
				t.Fatal(err)
			}
			if !enforced {
				f.step()
				f.step()
				if m.runs(newcomer.ID) || !m.runs(resident.ID) {
					t.Fatal("an uncapped first run must wait behind the resident")
				}
				if err := m.exit(resident.ID, 0, nil); err != nil {
					t.Fatal(err)
				}
				f.until("legacy cold attempt starts after release", m.runsAny(newcomer.ID))
				if got := m.attempt(newcomer.ID).launch.Expected[card.ID]; got != full {
					t.Fatalf("legacy grant = %d, want %d", got, full)
				}
				return
			}
			f.until("cold attempt starts beside resident", m.runsAny(newcomer.ID))
			fail := func(want uint64) { failDeviceGrant(f, m, newcomer.ID, want) }
			fail(full - 16*gib)
			f.step()
			if m.runs(newcomer.ID) || !m.runs(resident.ID) || m.stopped(resident.ID) != nil {
				t.Fatal("retry must leave the resident's growth commitment in place")
			}
			if err := m.exit(resident.ID, 0, nil); err != nil {
				t.Fatal(err)
			}
			for i, grant := range []uint64{2 * (full - 16*gib), full} {
				f.until("memory retry starts", m.runsAny(newcomer.ID))
				fail(grant)
				if i == 1 {
					stopDelivery()
					f.restart()
					stopDelivery = deliver()
				}
			}
			f.until("capacity exhaustion settles", func() bool { return f.job(newcomer.ID).State.Terminal() })
			j := f.job(newcomer.ID)
			if j.DiagnosticCode != "memory_exceeds_fleet" || j.Losses != 0 || !strings.Contains(j.Reason, "Reduce device memory") {
				t.Fatalf("terminal memory outcome: state=%s diagnostic=%s reason=%q losses=%d", j.State, j.DiagnosticCode, j.Reason, j.Losses)
			}
			select {
			case notice := <-notices:
				if notice["id"] != "job-completion/"+j.ID || notice["status"] != "failed" {
					t.Fatalf("unexpected notification %v", notice)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("missing terminal completion")
			}
			f.step()
			if len(notices) != 0 {
				t.Fatal("duplicate completion")
			}
		})
	}
}

func failDeviceGrant(f *fleet, m *machine, id string, want uint64) {
	f.t.Helper()
	a := m.attempt(id)
	var got uint64
	for _, card := range a.launch.Devices {
		got += a.launch.Expected[card]
	}
	if got != want {
		f.t.Fatalf("grant = %d, want %d", got, want)
	}
	err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session,
		Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "run", Class: "job", Code: contract.CauseDeviceMemoryLimit},
		Released: true, StartedAt: a.began, Peaks: map[string]contract.PoolPeak{"card": {Bytes: 4 * gib, Expected: got, Limited: true}}})
	if err != nil {
		f.t.Fatal(err)
	}
	a.phase = contract.PhaseExited
}

func TestDeviceMemoryRetryExcludesMaintenance(t *testing.T) {
	small, large := xpuHost, xpuHost
	small.devices = []contract.Device{{ID: "xpu:0", Platform: "xpu", MemoryBytes: 16 * gib, MemoryEnforced: true}}
	large.name = "large"
	large.devices = []contract.Device{{ID: "xpu:0", Platform: "xpu", MemoryBytes: 32 * gib, MemoryEnforced: true}}
	f := newFleet(t, small, large)
	m := f.machine("xpu-a")
	f.hostOff(contract.HostOff{Machine: "large-b", Off: true, Reason: "service"})
	s := sized(gpu("small-budget", 0), 2)
	s.Needs.Platform.Required = []string{"xpu"}
	j := f.submit(s)
	f.until("first attempt", m.runsAny(j.ID))
	failDeviceGrant(f, m, j.ID, 16*gib)
	f.until("capacity exhaustion settles", func() bool { return f.job(j.ID).State.Terminal() })
	if got := f.job(j.ID); got.DiagnosticCode != "memory_exceeds_fleet" || m.starts != 1 {
		t.Fatalf("after exhausting the active host: diagnostic=%s starts=%d", got.DiagnosticCode, m.starts)
	}
}

func TestDeviceMemoryRetryShardsByUsableReach(t *testing.T) {
	host := xpuHost
	host.devices = slices.Clone(host.devices)
	for i := range host.devices {
		host.devices[i].MemoryEnforced = true
	}
	f := newFleet(t, host)
	m := f.machine("xpu-a")
	m.deviceUsed = map[string]uint64{"xpu:0": 12 * gib, "xpu:1": 12 * gib}
	s := sized(gpu("balanced-retry", 10), 2)
	s.Needs.Platform.Required = []string{"xpu"}
	s.Needs.GPU = &contract.GPUSelection{Shardable: true}
	j := f.submit(s)
	f.until("first attempt", m.runsAny(j.ID))
	failDeviceGrant(f, m, j.ID, 10*gib)
	f.until("larger retry", m.runsAny(j.ID))
	launch := m.attempt(j.ID).launch
	if !slices.Equal(launch.Devices, []string{"xpu:0", "xpu:1"}) || launch.Expected["xpu:0"] != 10*gib || launch.Expected["xpu:1"] != 10*gib {
		t.Fatalf("retry grant: %v, expected %v", launch.Devices, launch.Expected)
	}
}

func TestMixedShardCapsEnforceableSharedCard(t *testing.T) {
	host := xpuHost
	host.devices = slices.Clone(host.devices)
	host.devices[0].MemoryEnforced = true
	f := newFleet(t, host)
	m := f.machine("xpu-a")
	xpu := func(name string, gb float64) contract.Spec {
		s := sized(gpu(name, gb), 2)
		s.Needs.Platform.Required = []string{"xpu"}
		return s
	}
	one := xpu("pinned-resident", 6)
	one.Needs.GPU = &contract.GPUSelection{Devices: []string{"xpu:0"}}
	one.RequirementReasons = map[string]string{"device": "exercise the shared card"}
	resident := f.submit(one)
	f.until("resident on the capped card", m.runsAny(resident.ID))
	both := xpu("shard", 28)
	both.Needs.GPU = &contract.GPUSelection{Shardable: true}
	shard := f.submit(both)
	f.until("mixed shard beside resident", m.runsAny(shard.ID))
	l := m.attempt(shard.ID).launch
	if !slices.Equal(l.Devices, []string{"xpu:0", "xpu:1"}) || !l.EnforceDeviceMemory ||
		!slices.Equal(l.CappedDevices, []string{"xpu:0"}) || l.Expected["xpu:0"] != 14*gib {
		t.Fatalf("mixed shard got cards %v and caps %v against %v", l.Devices, l.CappedDevices, l.Expected)
	}
}

func TestColdGPUCardReach(t *testing.T) {
	const driverBytes = 40 << 20
	for _, tc := range []struct {
		name  string
		fence bool
	}{
		{name: "cold head uses idle card"},
		{name: "cold job backfills beside a fenced head", fence: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFleet(t, xpuHost)
			m := f.machine("xpu-a")
			m.deviceUsed = map[string]uint64{"xpu:0": driverBytes}
			xpu := func(name string, gb float64) contract.Spec {
				spec := sized(gpu(name, gb), 4)
				spec.Needs.Platform.Required = []string{"xpu"}
				return spec
			}
			onBusyCard := func(name string, gb float64) contract.Spec {
				spec := xpu(name, gb)
				spec.Needs.GPU = &contract.GPUSelection{Devices: []string{"xpu:1"}}
				spec.RequirementReasons = map[string]string{"device": "exercise this card's memory pool"}
				return spec
			}
			blocker := onBusyCard("blocker", 16)
			blocker.WallTime = "1h"
			resident := f.submit(blocker)
			f.until("resident starts on second card", m.runsAny(resident.ID))
			f.step() // publish the resident's device footprint
			if tc.fence {
				head := f.submit(class(onBusyCard("head", 22), "deadline"))
				f.until("higher-ranked head fences the busy card", func() bool {
					view, err := f.node.Queue.View(f.ctx)
					if err != nil {
						t.Fatal(err)
					}
					return slices.ContainsFunc(view.Plan.Fences, func(fence contract.Fence) bool {
						return fence.Head == head.ID && fence.Pool == "xpu:1"
					})
				})
			}
			cold := f.submit(xpu("new-recipe", 0))
			f.until("cold recipe starts with the idle card's usable bytes", m.runsAny(cold.ID))
			grant := m.attempt(cold.ID).launch
			if !slices.Equal(grant.Devices, []string{"xpu:0"}) ||
				grant.Expected["xpu:0"] != 24*gib-driverBytes || grant.WholeDevices || !m.runs(resident.ID) {
				t.Fatalf("cold attempt devices %v, charge %v, exclusive %v; resident still running %v",
					grant.Devices, grant.Expected, grant.WholeDevices, m.runs(resident.ID))
			}
		})
	}
}

// Fake-clock scenario tests encoding the unified placement and scheduling
// model (docs/v7/scheduling-model.md). Every subtest is designed to fail on
// the pre-model v7 implementation and pass under the unified model.
func TestSchedulingModel(t *testing.T) {
	// 1. 15-piece XPU fan-out (memory_gb: 0): cold first runs never set
	// device_exclusive; once one piece is measured, siblings learn its
	// host and card peaks and pack several per card across both cards.
	t.Run("15-piece XPU fan-out packs several per card after one sibling is measured", func(t *testing.T) {
		twoXPU := kind{name: "two-xpu", os: "linux", arch: "amd64", cpus: 24, ramGB: 64,
			devices: []contract.Device{
				{ID: "xpu:0", Platform: "xpu", MemoryBytes: 32 * gib},
				{ID: "xpu:1", Platform: "xpu", MemoryBytes: 32 * gib},
			}}
		f := newFleet(t, twoXPU)
		m := f.machine("two-xpu-a")
		m.reserve = 4 * gib

		pieces := make([]contract.FanOutPiece, 15)
		files := contract.FileManifest{"common.py": f.put("print('run')")}
		for i := range pieces {
			key := fmt.Sprintf("shard-%02d", i)
			pieces[i] = contract.FanOutPiece{Key: key, Args: []string{"--shard", key}}
			files[".myce-pieces/"+key+"/input.bin"] = f.put(fmt.Sprintf("payload-%02d", i))
		}
		fan := contract.Spec{
			Name:    "xpu-fanout",
			Project: "proj",
			Run:     contract.RunSpec{Command: []string{"python", "common.py"}},
			Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"xpu"}}, MemoryGB: 0},
			Files:   files,
			Outputs: map[string]string{"out.txt": "out.txt"},
			FanOut:  &contract.FanOut{Pieces: pieces},
		}
		parent := f.submit(fan)
		f.tick() // grant at the old RAM reading, before reporting the new reserve
		f.until("the first cold piece starts", func() bool { return len(m.running()) >= 1 })

		cold := m.running()
		for _, ref := range cold {
			if a := m.attempt(ref.Job); a.launch.WholeDevices {
				t.Fatalf("cold unmeasured XPU piece %s set device_exclusive=true", ref.Job)
			}
			if j := f.job(ref.Job); j.DeviceExclusive == nil || *j.DeviceExclusive {
				t.Fatalf("cold unmeasured XPU piece %s reply reported device_exclusive=%v, want false", ref.Job, j.DeviceExclusive)
			}
		}

		// Finish piece 0 with a clean measurement: 6 GiB RAM, 8.5 GiB card.
		doneRef := cold[0]
		a0 := m.attempt(doneRef.Job)
		cardPeak := 8*gib + gib/2
		if err := f.c.Complete(f.ctx, contract.AttemptResult{
			Ref: a0.ref, Machine: m.id, Session: m.session, StartedAt: a0.began,
			Released: true, Success: true, Outcome: contract.OutcomeAccepted,
			Outputs: contract.FileManifest{"out.txt": f.put("ok")}, Run: 2 * time.Minute,
			Peaks: map[string]contract.PoolPeak{
				"ram":  {Bytes: 6 * gib, Clean: true},
				"card": {Bytes: cardPeak, Clean: true},
			},
		}); err != nil {
			t.Fatal(err)
		}
		m.mu.Lock()
		a0.phase = contract.PhaseExited
		m.mu.Unlock()

		// Sibling learning must survive a queue restart and immediately pack
		// three pieces per card with the measured RAM and card commitments.
		f.restart()
		f.until("six sibling pieces pack onto both cards", func() bool {
			return len(m.running()) == 6
		})
		perCard := map[string]int{}
		sawSibling := false
		for _, ref := range m.running() {
			a := m.attempt(ref.Job)
			if a.launch.WholeDevices {
				t.Fatalf("sibling piece %s set device_exclusive=true", ref.Job)
			}
			for _, dev := range a.launch.Devices {
				perCard[dev]++
			}
			if got := a.launch.Expected[a.launch.Devices[0]]; got != cardPeak {
				t.Fatalf("sibling %s card charge %d, want measured %d", ref.Job, got, cardPeak)
			}
			if got := a.launch.Expected["ram"]; got != 6*gib {
				t.Fatalf("sibling %s ram charge %d, want measured %d", ref.Job, got, 6*gib)
			}
			if j := f.job(ref.Job); len(j.MemoryAttempts) > 0 && j.MemoryAttempts[0].MemoryEnvelope != nil &&
				string(j.MemoryAttempts[0].MemoryEnvelope.Source) == "sibling" {
				sawSibling = true
			}
		}
		if !sawSibling {
			t.Fatal("expected sibling memory_envelope source on packed fan-out pieces")
		}
		if maxOnCard := max(perCard["xpu:0"], perCard["xpu:1"]); maxOnCard < 3 {
			t.Fatalf("expected at least 3 sibling pieces packed onto one card, got per-card counts %v", perCard)
		}

		if parent.ID == "" {
			t.Fatal("missing parent ID")
		}

		// A changed recipe (different Run.Env) must NOT reuse sibling memory
		// from the earlier fan-out.
		changed := contract.Spec{
			Name:    "changed-recipe",
			Project: "proj",
			Run:     contract.RunSpec{Command: []string{"python", "common.py"}, Env: map[string]string{"BATCH_SIZE": "64"}},
			Needs:   contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"xpu"}}, MemoryGB: 12, HostMemoryGB: 10},
			Files:   contract.FileManifest{"common.py": files["common.py"]},
		}
		f.until("all pieces finish", func() bool {
			for _, ref := range m.running() {
				if err := m.exit(ref.Job, 0, map[string]string{"out.txt": "ok"}); err != nil {
					t.Fatal(err)
				}
			}
			return f.job(parent.ID).State == contract.StateSucceeded
		})
		cj := f.submit(changed)
		f.until("changed recipe starts", m.runsAny(cj.ID))
		if got := m.attempt(cj.ID).launch.Expected["ram"]; got != 10*gib {
			t.Fatalf("changed recipe reused sibling RAM: got %d GiB, want declared 10 GiB", got/gib)
		}
	})

	// 2. Small jobs backfill beside a fenced big job (both provable-finish via
	// wall_time and movable resumable/preemptible backfill), and the big job
	// is never starved: it reclaims movable backfill immediately once the real
	// blocker finishes, and blocks new backfill while releasing.
	t.Run("small jobs backfill beside a fenced big job without starving it", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve = 4 * gib // 117 GiB ceiling

		// Teach blocker's duration = 2h so the fence has a known t*.
		blockerSpec := sized(gpu("blocker", 16), 4) // 20 GiB unified
		f.learn(m, blockerSpec, 2*time.Hour)

		blocker := f.submit(keyed(blockerSpec, "run-blocker"))
		f.until("blocker runs", m.runsAny(blocker.ID))

		// Big head needs 110 GiB -> fences the host until t0 + 2h.
		headSpec := sized(class(gpu("big-head", 106), "deadline"), 4)
		head := f.submit(headSpec)
		f.until("head fences the host", func() bool { return f.reason(head.ID) == contract.ReasonWaitingForRoom })

		// (a) Short non-resumable job bounded by wall_time=10m (< 2h) backfills.
		shortWall := sized(gpu("short-wall", 10), 4)
		shortWall.WallTime = "10m"
		sw := f.submit(shortWall)

		// (b) Resumable job with unknown duration backfills as movable backfill.
		movRes := sized(resumable(gpu("movable-resumable", 16)), 4)
		mr := f.submit(movRes)

		// (c) Preemptible job with unknown duration backfills as movable backfill.
		movPre := sized(gpu("movable-preemptible", 16), 4)
		movPre.Preemptible = true
		mp := f.submit(movPre)

		// (d) Unmovable non-resumable job with unknown duration must NOT backfill.
		unmov := sized(gpu("unmovable-unknown", 16), 4)
		um := f.submit(unmov)

		f.until("all three eligible small jobs backfill beside the fence", func() bool {
			return m.runs(sw.ID) && m.runs(mr.ID) && m.runs(mp.ID)
		})
		if m.runs(um.ID) {
			t.Fatal("unmovable unknown-duration job should not backfill behind the fence")
		}
		if r := f.reason(um.ID); r != contract.ReasonBehindHigher {
			t.Fatalf("unmovable job reason %q, want behind_higher", r)
		}

		// Finish short-wall naturally, then finish blocker.
		if err := m.exit(sw.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		if err := m.exit(blocker.ID, 0, nil); err != nil {
			t.Fatal(err)
		}

		// Zero starvation: head IMMEDIATELY stops both movable backfill jobs
		// (without waiting for worthMoving's 15m move cost) and enters releasing.
		f.until("head immediately reclaims movable backfill", func() bool {
			return m.stopped(mr.ID) != nil && m.stopped(mp.ID) != nil
		})
		if r := f.reason(head.ID); r != contract.ReasonReleasing {
			t.Fatalf("head reason while reclaiming = %q, want releasing", r)
		}

		// While head is releasing, a newly arriving movable job must NOT sneak in.
		lateMov := sized(resumable(gpu("late-movable", 10)), 4)
		lm := f.submit(lateMov)
		for range 4 {
			f.step()
		}
		if m.runs(lm.ID) {
			t.Fatal("new movable backfill snuck in while head was releasing")
		}

		// Once movable backfill releases, head starts first.
		if err := m.exit(mr.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		if err := m.exit(mp.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("big head starts immediately after reclaim", m.runsAny(head.ID))
	})

	// 3. Single-card packing beats sharding whenever a model fits one card;
	// an oversized model shards evenly across cards without whole-card hoarding.
	t.Run("model fitting one card packs instead of sharding while oversized model shards", func(t *testing.T) {
		f := newFleet(t, twoGPU) // two 24 GiB discrete CUDA cards
		m := f.machine("two-gpu-a")

		first := sized(gpu("first-10g", 10), 4)
		first.Needs.GPU = &contract.GPUSelection{Shardable: true}
		j1 := f.submit(first)
		f.until("first model starts on one card", m.runsAny(j1.ID))
		if devs := m.attempt(j1.ID).launch.Devices; len(devs) != 1 {
			t.Fatalf("10 GiB shardable model used %v, want 1 card", devs)
		}

		// A second 10 GiB shardable model must PACK onto the same occupied card
		// (leaving card 1 completely empty), never shard and never spread.
		second := sized(gpu("second-10g", 10), 4)
		second.Needs.GPU = &contract.GPUSelection{Shardable: true}
		j2 := f.submit(second)
		f.until("second model packs onto the same occupied card", m.runsAny(j2.ID))
		d1, d2 := m.attempt(j1.ID).launch.Devices, m.attempt(j2.ID).launch.Devices
		if len(d2) != 1 || d2[0] != d1[0] {
			t.Fatalf("second 10 GiB model took %v while first was on %v; want packed onto one card", d2, d1)
		}

		// Clear both and submit a 30 GiB shardable model (> 24 GiB single card):
		// it must shard across both cards at 15 GiB per card with device_exclusive=false.
		_ = m.exit(j1.ID, 0, nil)
		_ = m.exit(j2.ID, 0, nil)
		f.until("cards idle", func() bool { return len(m.running()) == 0 })

		big := sized(gpu("model-30g", 30), 4)
		big.Needs.GPU = &contract.GPUSelection{Shardable: true}
		jb := f.submit(big)
		f.until("oversized model shards across both cards", m.runsAny(jb.ID))
		l := m.attempt(jb.ID).launch
		if !slices.Equal(l.Devices, []string{"cuda:0", "cuda:1"}) || l.Expected["cuda:0"] != 15*gib || l.Expected["cuda:1"] != 15*gib || l.WholeDevices {
			t.Fatalf("sharded grant: devices=%v expected=%v whole=%v", l.Devices, l.Expected, l.WholeDevices)
		}
	})

	// 4. Interactive tier (MY-76): ranks below production and above deadline/batch,
	// preempts lower-tier work immediately, restarts displaced work cleanly, and
	// a long-lived interactive resident yields a turn to conflicting batch work.
	t.Run("interactive takes room, yields one batch turn, and respects production", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve = 4 * gib // 117 GiB ceiling

		// Non-resumable experiment job occupies 80 GiB.
		exp := f.submit(sized(gpu("batch-exp", 76), 4))
		f.until("experiment runs", m.runsAny(exp.ID))

		// Interactive model server (60 GiB) immediately preempts experiment work.
		srvSpec := sized(class(gpu("model-server", 56), "interactive"), 4)
		srv := f.submit(srvSpec)
		f.until("interactive preempts lower-tier experiment immediately", func() bool {
			return m.stopped(exp.ID) != nil && m.stopped(exp.ID).Cause == contract.StopPreempt
		})
		if err := m.exit(exp.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("interactive server starts", m.runsAny(srv.ID))
		if got := f.job(exp.ID); got.State != contract.StateQueued || got.Losses != 0 {
			t.Fatalf("displaced experiment state=%s losses=%d, want queued with 0 losses", got.State, got.Losses)
		}

		// While interactive server holds 60 GiB (57 GiB still free), displaced
		// 80 GiB experiment cannot fit beside it — and must NOT fence the
		// remaining 57 GiB against smaller non-resumable batch jobs!
		small1 := f.submit(sized(gpu("small-batch-1", 20), 4))
		small2 := f.submit(sized(gpu("small-batch-2", 20), 4))
		f.until("small batch jobs run beside resident interactive server", func() bool {
			return m.runs(small1.ID) && m.runs(small2.ID)
		})
		if h := f.job(exp.ID).Hold; h == nil || !strings.Contains(h.Detail, srv.ID) {
			t.Fatalf("waiting big experiment hold %+v should name interactive resident %s", h, srv.ID)
		}

		// Production still outranks interactive and preempts it when needed.
		_ = m.exit(small1.ID, 0, nil)
		_ = m.exit(small2.ID, 0, nil)
		f.until("only interactive runs", func() bool { return len(m.running()) == 1 && m.runs(srv.ID) })
		prod := f.submit(sized(class(gpu("prod-job", 76), "production"), 4))
		f.until("production preempts interactive", func() bool {
			return m.stopped(srv.ID) != nil && m.stopped(srv.ID).Cause == contract.StopPreempt
		})
		if err := m.exit(srv.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("production starts", m.runsAny(prod.ID))
		// Interactive waiting behind production must never preempt production.
		for range 3 {
			f.step()
		}
		if m.stopped(prod.ID) != nil {
			t.Fatal("interactive preempted production")
		}
		_ = m.exit(prod.ID, 0, nil)
		f.until("interactive resumes after production", m.runsAny(srv.ID))
		f.until("persistent batch demand gets a turn", func() bool {
			stop := m.stopped(srv.ID)
			return stop != nil && stop.Cause == contract.StopInteractiveTurn
		})
		// The owed turn survives a queue restart between stop and release.
		f.restart()
		if err := m.exit(srv.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("large experiment takes the room released for it", m.runsAny(exp.ID))
		for range 4 {
			f.step()
		}
		if m.stopped(exp.ID) != nil || m.runs(srv.ID) {
			t.Fatal("interactive reclaimed the experiment's turn")
		}
		_ = m.exit(exp.ID, 0, nil)
		f.until("interactive resumes when the experiment finishes", m.runsAny(srv.ID))
	})

	// 5. Never stuck: unrunnable submissions fail at submit with concrete fixes,
	// unrecoverable RAM exhaustion fails cleanly, non-memory command exits do
	// not double RAM E, and pending discrete-card grants recheck card room.
	t.Run("never stuck: submit refusal, unrecoverable RAM fail, clean non-memory faults, discrete grant recheck", func(t *testing.T) {
		f := newFleet(t, twoGPU) // two 24 GiB CUDA cards, 128 GiB RAM
		m := f.machine("two-gpu-a")
		m.reserve = 4 * gib // 124 GiB static RAM ceiling

		// (a) Unrunnable job fails at submit with actionable fix.
		if _, err := f.c.Submit(f.ctx, sized(gpu("no-shard-30g", 30), 4), ""); err == nil ||
			!strings.Contains(err.Error(), contract.CodeNoQualifiedTarget) ||
			!strings.Contains(err.Error(), "shardable: true") {
			t.Fatalf("expected no_qualified_target suggesting shardable: true, got %v", err)
		}

		// (b) Non-memory command_exit whose RAM peak exceeded E above reserve
		// must NOT double RAM E on the next run.
		buggy := sized(command("script-bug"), 8)
		b1 := f.submit(buggy)
		f.until("script-bug runs", m.runsAny(b1.ID))
		a1 := m.attempt(b1.ID)
		exitCode := 1
		if err := f.c.Complete(f.ctx, contract.AttemptResult{
			Ref: a1.ref, Machine: m.id, Session: m.session, StartedAt: a1.began,
			Released: true, Outcome: contract.OutcomeJobFault, ExitCode: &exitCode,
			Cause: &contract.Cause{Operation: "command", Class: "command_exit", Code: "command_exit"},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 12 * gib, Expected: 8 * gib, Clean: true, OverE: true}},
		}); err != nil {
			t.Fatal(err)
		}
		m.mu.Lock()
		a1.phase = contract.PhaseExited
		m.mu.Unlock()
		f.until("script-bug fails", f.is(b1.ID, contract.StateFailed))

		b2 := f.submit(keyed(buggy, "retry-after-script-bug"))
		f.until("next run starts", m.runsAny(b2.ID))
		if got := m.attempt(b2.ID).launch.Expected["ram"]; got != 8*gib {
			t.Fatalf("non-memory command_exit doubled RAM E to %d GiB, want declared 8 GiB", got/gib)
		}
		_ = m.exit(b2.ID, 0, nil)
		f.until("b2 done", f.is(b2.ID, contract.StateSucceeded))

		// (c) Proven RAM stop whose peak already reached the fleet's largest
		// static RAM ceiling fails with memory_exceeds_fleet instead of stranding.
		huge := sized(command("oom-exceeds-fleet"), 50)
		hj := f.submit(huge)
		f.until("oom job runs", m.runsAny(hj.ID))
		ah := m.attempt(hj.ID)
		if err := f.c.Complete(f.ctx, contract.AttemptResult{
			Ref: ah.ref, Machine: m.id, Session: m.session, StartedAt: ah.began,
			Released: true, Outcome: contract.OutcomeJobFault,
			Cause: &contract.Cause{Operation: "memory", Class: "job", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 124 * gib, Expected: 50 * gib, Clean: true, OverE: true}},
		}); err != nil {
			t.Fatal(err)
		}
		m.mu.Lock()
		ah.phase = contract.PhaseExited
		m.mu.Unlock()
		if got := f.job(hj.ID); got.State != contract.StateFailed {
			t.Fatalf("RAM stop left state=%s reason=%q diagnostic=%q attempts=%+v", got.State, got.Reason, got.DiagnosticCode, got.MemoryAttempts)
		}
		if got := f.job(hj.ID); got.DiagnosticCode != "memory_exceeds_fleet" {
			t.Fatalf("unrecoverable RAM stop diagnostic=%q reason=%q, want memory_exceeds_fleet", got.DiagnosticCode, got.Reason)
		}

		// (d) Pending discrete-card grant is rechecked against fresh card room
		// before delivery: if a resident grew on cuda:0 between plan and
		// check-in, the pending start waits until card room returns.
		res := f.submit(sized(gpu("card-resident", 8), 4))
		f.until("card resident runs", m.runsAny(res.ID))
		ar := m.attempt(res.ID)
		dev := ar.launch.Devices[0]

		pend := f.submit(sized(gpu("card-pending", 10), 4))
		f.tick() // grants card-pending onto the same occupied card (8 + 10 <= 24)
		if j := f.job(pend.ID); j.Attempt != 1 || j.StartedAt != nil {
			t.Fatalf("expected pending grant attempt 1, got attempt=%d started=%v", j.Attempt, j.StartedAt)
		}
		// Resident grows to 20 GiB on the card (4 GiB free < 10 GiB pending E).
		ar.launch.Expected[dev] = 20 * gib
		f.clock.Advance(time.Second)
		m.checkin()
		if m.attempt(pend.ID) != nil {
			t.Fatal("pending discrete-card grant launched after resident grew past card room")
		}
		// Card room returns: same attempt 1 is delivered.
		ar.launch.Expected[dev] = 8 * gib
		f.until("pending discrete-card grant starts once card room returns", m.runsAny(pend.ID))
		if got := m.attempt(pend.ID).ref.Attempt; got != 1 {
			t.Fatalf("pending discrete-card grant used attempt %d, want 1", got)
		}
	})
}
