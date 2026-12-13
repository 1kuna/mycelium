package scenario

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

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

func TestProductionRoutesAroundOverdueXPUMemoryStop(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	m.reserve = 4 * gib
	hung := f.submit(xpuJob("memory-victim", "experiment", "xpu:0"))
	other := f.submit(xpuJob("other-card", "deadline", "xpu:1"))
	f.until("both cards are occupied", func() bool { return m.runs(hung.ID) && m.runs(other.ID) })
	m.ownerRAM = 61*gib - m.attempt(hung.ID).foot - m.attempt(other.ID).foot
	f.until("RAM reserve orders a stop", func() bool { return m.stopped(hung.ID) != nil })
	if stop := m.stopped(hung.ID); stop.Cause != contract.StopMemory || stop.Grace != 0 {
		t.Fatalf("memory stop = %+v, want immediate memory teardown", stop)
	}

	// RAM pressure clears, but the worker still holds both cards. The
	// memory victim will never report an exit in this scenario.
	m.ownerRAM = 0
	m.checkin()
	prod := f.submit(xpuJob("prod", "production", ""))
	f.tick()
	if got := f.reason(prod.ID); got != contract.ReasonReleasing || m.stopped(other.ID) != nil {
		t.Fatalf("within the forecast: production reason %q, other stop %+v", got, m.stopped(other.ID))
	}
	for range 40 {
		f.step()
	}
	if stop := m.stopped(other.ID); stop == nil || stop.Cause != contract.StopPreempt || f.state(prod.ID) != contract.StateQueued {
		t.Fatalf("past the forecast: other stop %+v, production state %s, reason %s", stop, f.state(prod.ID), f.reason(prod.ID))
	}
	if err := m.exit(other.ID, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production starts after the other card releases", m.runsAny(prod.ID))
	if cards := m.attempt(prod.ID).launch.Devices; !slices.Equal(cards, []string{"xpu:1"}) || m.attempt(hung.ID) == nil {
		t.Fatalf("production cards %v, memory victim still held %v", cards, m.attempt(hung.ID) != nil)
	}
}

func xpuJob(name, tier, device string) contract.Spec {
	s := sized(class(gpu(name, 16), tier), 8)
	s.Needs.Platform.Required = []string{"xpu"}
	if device != "" {
		s.Needs.GPU = &contract.GPUSelection{Devices: []string{device}}
		s.RequirementReasons = map[string]string{"device": "exercise this card's memory pool"}
	}
	return s
}

func TestProductionRoutesAroundOverdueXPULocalMemoryStop(t *testing.T) {
	f := newFleet(t, xpuHost)
	m := f.machine("xpu-a")
	original := f.submit(xpuJob("local-memory-victim", "experiment", "xpu:0"))
	other := f.submit(xpuJob("other-card", "deadline", "xpu:1"))
	f.until("both cards are occupied", func() bool { return m.runs(original.ID) && m.runs(other.ID) })
	f.step() // report the starts
	f.step() // return to the idle check-in period before observing the stop
	m.attempt(original.ID).localStop = contract.StopMemory
	m.checkin()
	prod := f.submit(xpuJob("prod", "production", ""))
	f.tick()
	if got := f.reason(prod.ID); got != contract.ReasonReleasing || m.stopped(other.ID) != nil {
		t.Fatalf("first observation: production reason %q, other stop %+v", got, m.stopped(other.ID))
	}
	observed := f.clock.Now()
	var reclaimed time.Time
	for second := range 16 * 60 {
		f.step()
		if second == 13 {
			f.restart()
			m.checkin()
		}
		if reclaimed.IsZero() && m.stopped(other.ID) != nil {
			reclaimed = f.clock.Now()
		}
	}
	if stop := m.stopped(other.ID); stop == nil || stop.Cause != contract.StopPreempt {
		t.Fatalf("after 16 minutes: other stop %+v, production reason %s", stop, f.reason(prod.ID))
	}
	if elapsed := reclaimed.Sub(observed); elapsed < 14*time.Second || elapsed > 16*time.Second {
		t.Fatalf("reclaimed at %s after first observing the stop, want around the 15s idle check-in allowance across restart", elapsed)
	}
	if err := m.exit(other.ID, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("production starts on the other card", m.runsAny(prod.ID))
	if got := m.stopped(original.ID); got != nil || m.attempt(original.ID) == nil {
		t.Fatalf("worker-local victim still held %v, queue directive %+v", m.attempt(original.ID) != nil, got)
	}
}

func TestProductionReplacementStopAcrossHosts(t *testing.T) {
	for _, test := range []string{"original host below reserve", "release before fresh sample", "fresh sample with reduced room"} {
		t.Run(test, func(t *testing.T) {
			single := xpuHost
			single.devices = single.devices[:1]
			f := newFleet(t, single)
			originalHost := f.machine("xpu-a")
			single.devices = xpuHost.devices[1:]
			alternateHost := f.join(single, "xpu-b")
			single.devices = []contract.Device{{ID: "xpu:2", Platform: "xpu", Selector: "2", Fingerprint: "x2", MemoryBytes: 24 * gib}}
			thirdHost := f.join(single, "xpu-c")

			original := f.submit(xpuJob("original", "experiment", "xpu:0"))
			alternate := f.submit(xpuJob("alternate", "experiment", "xpu:1"))
			// Higher stop cost than the non-saving alternate.
			third := f.submit(xpuJob("third", "interactive", "xpu:2"))
			f.until("three cards are occupied", func() bool {
				return originalHost.runs(original.ID) && alternateHost.runs(alternate.ID) && thirdHost.runs(third.ID)
			})
			originalHost.reserve = 4 * gib
			originalHost.ownerRAM = 61*gib - originalHost.attempt(original.ID).foot
			f.until("original host orders a RAM stop", func() bool { return originalHost.stopped(original.ID) != nil })
			if test != "original host below reserve" {
				originalHost.ownerRAM = 0
				originalHost.checkin()
			}
			for range 4 {
				f.step()
			}
			prod := f.submit(xpuJob("prod", "production", ""))
			f.until("production reclaims the alternate", func() bool { return alternateHost.stopped(alternate.ID) != nil })
			ordered := f.clock.Now()
			stop := alternateHost.stopped(alternate.ID)
			if stop.Cause != contract.StopPreempt || stop.Grace != 15*time.Second {
				t.Fatalf("alternate stop = %+v, want 15s grace from the idle check-in period", stop)
			}
			// The drain outlasts its fixed release forecast but finishes
			// before the extra window in the replacement cutoff.
			for f.clock.Now().Sub(ordered) < 2*stop.Grace+2*time.Second {
				f.step()
				if extra := thirdHost.stopped(third.ID); extra != nil {
					t.Fatalf("third stop at %s while alternate still draining: %+v", f.clock.Now().Sub(ordered), extra)
				}
			}
			if err := alternateHost.exit(alternate.ID, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.tick()
			thirdHost.checkin()
			if extra := thirdHost.stopped(third.ID); extra != nil {
				t.Fatalf("third stop between alternate release and its fresh capacity sample: %+v", extra)
			}
			if test == "release before fresh sample" {
				f.restart()
				originalHost.checkin()
				thirdHost.checkin()
				f.tick()
				thirdHost.checkin()
				if extra := thirdHost.stopped(third.ID); extra != nil {
					t.Fatalf("third stop after restart without a fresh sample: %+v", extra)
				}
			}
			if test == "fresh sample with reduced room" {
				alternateHost.deviceUsed = map[string]uint64{"xpu:1": 20 * gib}
				f.step() // the alternate reports a fresh sample, with too little card room
				f.tick()
				thirdHost.checkin()
				if extra := thirdHost.stopped(third.ID); extra == nil || extra.Cause != contract.StopPreempt {
					t.Fatalf("fresh sample before cutoff should permit reclaim when the alternate cannot fit: %+v", extra)
				}
				return
			}
			f.until("production starts on the alternate's card", alternateHost.runsAny(prod.ID))
			if extra := thirdHost.stopped(third.ID); extra != nil {
				t.Fatalf("third stop after alternate released: %+v", extra)
			}
		})
	}
}

func TestProductionReplacementStop(t *testing.T) {
	for _, outcome := range []string{"late release", "late release after restart", "hung replacement", "hung replacement after delayed check-in", "idle route"} {
		t.Run(outcome, func(t *testing.T) {
			three := xpuHost
			three.devices = append(slices.Clone(three.devices), contract.Device{
				ID: "xpu:2", Platform: "xpu", Selector: "2", Fingerprint: "x2", MemoryBytes: 24 * gib,
			})
			f := newFleet(t, three)
			m := f.machine("xpu-a")
			m.reserve = 4 * gib
			third := f.submit(xpuJob("third", "deadline", "xpu:2"))
			replacement := f.submit(xpuJob("replacement", "experiment", "xpu:1"))
			f.until("alternate cards are occupied", func() bool { return m.runs(replacement.ID) && m.runs(third.ID) })
			original := f.submit(xpuJob("original", "experiment", "xpu:0"))
			f.until("original card is occupied", m.runsAny(original.ID))
			m.ownerRAM = 61*gib - m.attempt(original.ID).foot - m.attempt(replacement.ID).foot - m.attempt(third.ID).foot
			f.until("RAM reserve orders original stop", func() bool { return m.stopped(original.ID) != nil })
			m.ownerRAM = 0
			m.checkin()
			prod := f.submit(xpuJob("prod", "production", ""))
			f.until("production reclaims a replacement", func() bool { return m.stopped(replacement.ID) != nil })
			stop := m.stopped(replacement.ID)
			if stop.Cause != contract.StopPreempt || stop.Grace != 3*time.Second {
				t.Fatalf("replacement stop = %+v, want 3s grace", stop)
			}
			ordered := f.clock.Now()
			// The test worker checks in every second, so its control
			// window and this non-saving stop's grace are both 3s.
			forecast := ordered.Add(2 * stop.Grace)
			late := forecast.Add(2 * time.Second)
			if outcome == "hung replacement after delayed check-in" {
				f.step()
				f.clock.Advance(5 * time.Second)
				m.checkin() // the new 10s allowance must not move the committed forecast
				f.tick()
			}
			for f.clock.Now().Before(late) {
				f.step()
				if outcome == "late release after restart" && f.clock.Now().Equal(forecast) {
					f.restart()
					m.checkin()
					f.tick()
					m.checkin()
				}
				if extra := m.stopped(third.ID); extra != nil {
					t.Fatalf("stopped the third card %s after the replacement order: %+v", f.clock.Now().Sub(ordered), extra)
				}
			}
			victim, card, code := replacement, "xpu:1", 143
			switch outcome {
			case "hung replacement", "hung replacement after delayed check-in":
				f.step()
				if extra := m.stopped(third.ID); extra == nil || extra.Cause != contract.StopPreempt {
					t.Fatalf("hung replacement should permit the next stop after one extra control window, got %+v", extra)
				}
				victim, card = third, "xpu:2"
			case "idle route":
				victim, card, code = third, "xpu:2", 0
			}
			if err := m.exit(victim.ID, code, nil); err != nil {
				t.Fatal(err)
			}
			f.until("production starts after exact release", m.runsAny(prod.ID))
			if cards := m.attempt(prod.ID).launch.Devices; !slices.Equal(cards, []string{card}) || m.attempt(original.ID) == nil {
				t.Fatalf("production cards %v, want %s, original still held %v", cards, card, m.attempt(original.ID) != nil)
			}
		})
	}
}

func TestInteractivePreemption(t *testing.T) {
	t.Run("exclusive experiment waits for the interactive card", func(t *testing.T) {
		f := newFleet(t, smallGPU)
		m := f.machine("small-gpu-a")
		server := f.submit(sized(class(gpu("model-server", 6), "interactive"), 4))
		f.until("interactive server starts", m.runsAny(server.ID))
		spec := sized(gpu("exclusive-experiment", 6), 4)
		spec.Advanced = &contract.Advanced{Exclusive: "device"}
		batch := f.submit(spec)

		// Both jobs' memory would fit. The experiment needs the whole card.
		f.wait(time.Minute)
		if stop := m.stopped(server.ID); stop != nil {
			t.Fatalf("experiment stopped the interactive server: %+v", stop)
		}
		if got := f.state(batch.ID); got != contract.StateQueued {
			t.Fatalf("experiment state = %s while the card is occupied, want queued", got)
		}
		if err := m.exit(server.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.until("experiment starts after exact release", m.runsAny(batch.ID))
		if !m.attempt(batch.ID).launch.WholeDevices {
			t.Fatal("experiment did not get an exclusive card")
		}
	})

	for _, delay := range []time.Duration{0, 40 * time.Second} {
		t.Run("production stop delivered after "+delay.String(), func(t *testing.T) {
			f := newFleet(t, smallGPU)
			m := f.machine("small-gpu-a")
			server := f.submit(sized(class(gpu("model-server", 10), "interactive"), 4))
			f.until("interactive server starts", m.runsAny(server.ID))
			prod := f.submit(sized(class(gpu("production-job", 10), "production"), 4))
			f.tick()
			if got := f.state(server.ID); got != contract.StateStopping {
				t.Fatalf("interactive state = %s, want stopping", got)
			}
			f.clock.Advance(delay)
			f.tick()
			m.checkin()
			stop := m.stopped(server.ID)
			if stop == nil || stop.Action != contract.ActStop || stop.Cause != contract.StopPreempt || stop.Save || stop.Grace <= 0 {
				t.Fatalf("stop = %+v, want a graceful non-saving production preemption", stop)
			}
			f.clock.Advance(stop.Grace - time.Nanosecond)
			f.tick()
			for _, d := range m.checkin().Directives {
				if d.Ref == stop.Ref && d.Action == contract.ActKill {
					t.Fatal("queue ordered a kill before the worker's grace elapsed")
				}
			}
			if m.runs(prod.ID) {
				t.Fatal("production started while the server still held the card")
			}
			if err := m.exit(server.ID, 143, nil); err != nil {
				t.Fatal(err)
			}
			f.until("production starts after exact release", m.runsAny(prod.ID))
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

	// 4. Interactive ranks below production and above deadline and batch.
	// Disjoint work can share a machine with an interactive resident.
	t.Run("interactive takes room, shares it, and respects production", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve = 4 * gib // 117 GiB ceiling

		// Non-resumable experiment job occupies 80 GiB.
		batch := sized(gpu("batch-exp", 76), 4)
		batch.Preemptible = true
		exp := f.submit(batch)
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
		// The queue can already have replanned on the spare card.
		if j := f.job(pend.ID); j.Losses != 0 || j.InfrastructureRetries != 0 || j.Starts != 0 {
			t.Fatalf("grant withdrawal: %s losses %d retries %d", j.State, j.Losses, j.InfrastructureRetries)
		}
		f.until("replacement uses the spare card", m.runsAny(pend.ID))
		if slices.Contains(m.attempt(pend.ID).launch.Devices, dev) {
			t.Fatal("replacement used the short card")
		}
		if got := m.attempt(pend.ID).ref.Attempt; got != 2 {
			t.Fatalf("replacement discrete-card grant used attempt %d, want 2", got)
		}
	})
}
