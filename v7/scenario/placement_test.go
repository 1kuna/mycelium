package scenario

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/store"
)

func TestPressureOnlyStopDoesNotTeachMemory(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, reason string
		expected     uint64
	}{
		{"pressure only", "unified memory: footprint 12.00 GiB over its expected 10.00 GiB (free 30.00 GiB, reserve 4.00 GiB, OS pressure true)", 10 * gib},
		{"legacy stop without shortage evidence", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) { checkUnprovenMemoryStop(t, tc.reason, tc.expected) })
	}
}

func TestLaunchHostOOMRaisesNextGrant(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	m.ownerRAM = gib
	j := f.submit(sized(command("spike"), 1))
	f.until("initial grant", m.runsAny(j.ID))
	a := m.attempt(j.ID)
	if got := a.launch.Expected["ram"]; got != gib {
		t.Fatalf("initial grant reserved %d bytes, want 1 GiB", got)
	}
	if err := f.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, Released: true, StartedAt: a.began,
		Outcome: contract.OutcomeHostFault,
		Cause:   &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "the worker needs more RAM"},
		Peaks:   map[string]contract.PoolPeak{"ram": {Bytes: 2 * gib, Expected: gib, OverE: true, Killed: true}},
	}); err != nil {
		t.Fatal(err)
	}
	f.until("wait for worker memory", func() bool { return f.reason(j.ID) == contract.ReasonMemoryHeadroom })
	j = f.job(j.ID)
	if j.State != contract.StateQueued || j.Losses != 0 || j.InfrastructureRetries != 0 ||
		j.ExecutionCause == nil || j.ExecutionCause.Code != contract.CauseMemoryHeadroom {
		t.Fatalf("host OOM: %s, losses %d, retries %d, cause %+v", j.State, j.Losses, j.InfrastructureRetries, j.ExecutionCause)
	}
	if len(j.MemoryAttempts) != 1 || j.MemoryAttempts[0].MemoryPeak == nil || j.MemoryAttempts[0].MemoryPeak.HostGB != 2 {
		t.Fatalf("lost kernel peak: %+v", j.MemoryAttempts)
	}
	f.restart()
	f.clock.Advance(2 * time.Minute)
	m.checkin()
	f.until("unchanged RAM still holds the route", func() bool { return f.reason(j.ID) == contract.ReasonMemoryHeadroom })
	m.ownerRAM = 0
	f.until("retry with more room", func() bool { a := m.attempt(j.ID); return a != nil && a.ref.Attempt == 2 })
	if got := m.attempt(j.ID).launch.Expected["ram"]; got != 4*gib {
		t.Fatalf("retry reserved %d bytes, want twice the 2 GiB kernel peak", got)
	}
}

func TestMemoryLearningFollowsTheSubmittedRecipe(t *testing.T) {
	t.Parallel()
	f := newFleet(t, macGPU)
	m := f.machine("mac-a")
	m.reserve = 4 * gib
	old := sized(command("work"), 4)
	old.Needs.Platform = contract.Platform{Required: []string{"metal"}}
	old.Needs.MemoryGB, old.ExclusiveDevice = 50, true
	old.Run.Env = map[string]string{"KERNEL_MODE": "build"}
	first := f.submit(old)
	f.until("original recipe starts", m.runsAny(first.ID))
	a := m.attempt(first.ID)
	m.ownerRAM = 3 * gib // reach 57 GiB, below the 58 GiB that ended it
	if err := f.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, Released: true, StartedAt: a.began,
		Outcome: contract.OutcomeJobFault,
		Cause:   &contract.Cause{Operation: "memory", Class: "job", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true},
		Peaks:   map[string]contract.PoolPeak{"ram": {Bytes: 58 * gib, Expected: 54 * gib, Clean: true, OverE: true}},
	}); err != nil {
		t.Fatal(err)
	}
	f.until("unchanged recipe waits for greater room", func() bool { return f.reason(first.ID) == contract.ReasonWaitingForRoom })
	f.restart()

	warm := old
	warm.Run.Env = map[string]string{"KERNEL_MODE": "prebuilt"}
	fresh := f.submit(warm)
	f.until("changed command environment starts at its declaration", m.runsAny(fresh.ID))
	if got := m.attempt(fresh.ID).launch.Expected["ram"]; got != 54*gib {
		t.Fatalf("changed recipe received %d GiB, want 54", got/gib)
	}
	m.attempt(fresh.ID).foot = 51 * gib
	if err := m.exit(fresh.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	f.until("original recipe still waits for 60 GiB", func() bool { return f.reason(first.ID) == contract.ReasonWaitingForRoom })

	m.ownerRAM = 0 // 60 GiB live reach; the recorded owners' peak was zero
	f.until("original recipe retries with more room", m.runsAny(first.ID))
	if got := m.attempt(first.ID).launch.Expected["ram"]; got != 60*gib {
		t.Fatalf("original recipe received %d GiB, want the capped retry at 60", got/gib)
	}
	m.attempt(first.ID).foot = 52 * gib
	if err := m.exit(first.ID, 0, nil); err != nil {
		t.Fatal(err)
	}
	old.Needs.MemoryGB = 48
	second := f.submit(old)
	f.until("same recipe starts with the clean peak", m.runsAny(second.ID))
	if got := m.attempt(second.ID).launch.Expected["ram"]; got != 52*gib {
		t.Fatalf("accepted same-recipe peak reserved %d GiB, want 52", got/gib)
	}
}

func checkUnprovenMemoryStop(t *testing.T, reason string, expected uint64) {
	t.Helper()
	f := newFleet(t, macGPU)
	m := f.machine("mac-a")
	m.reserve = 4 * gib
	s := sized(command("work"), 0)
	s.Needs.Platform = contract.Platform{Required: []string{"metal"}}
	s.Needs.MemoryGB, s.ExclusiveDevice = 10, true
	j := f.submit(s)
	f.until("command starts", m.runsAny(j.ID))
	a := m.attempt(j.ID)
	if err := f.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, Released: true, StartedAt: a.began,
		Outcome: contract.OutcomeJobFault,
		Cause:   &contract.Cause{Operation: "memory", Class: "job", Code: contract.CauseMemoryOverExpected, Reason: reason},
		Peaks:   map[string]contract.PoolPeak{"ram": {Bytes: 12 * gib, Expected: expected, Clean: true, OverE: true}},
	}); err != nil {
		t.Fatal(err)
	}
	f.until("memory move retries", func() bool { a := m.attempt(j.ID); return a != nil && a.ref.Attempt == 2 })
	if e := m.attempt(j.ID).launch.Expected["ram"]; e != 10*gib {
		t.Fatalf("pressure-only move charged %d GiB, want 10", e/gib)
	}

	// Restore the pre-fix observation in the fake queue's history to exercise
	// replay from the retained attempt. A second job runs the same work.
	f.close()
	db, err := store.Open(filepath.Join(f.root, "queue", "queue.db"), f.clock)
	if err != nil {
		t.Fatal(err)
	}
	var legacy contract.Observation
	err = db.Read(func(tx *store.Tx) error {
		return tx.Scan(store.Observations, "", nil, func(_ string, data []byte) error {
			return json.Unmarshal(data, &legacy)
		})
	})
	if err == nil {
		legacy.Outcome = contract.OutcomeJobFault
		_, err = db.Write(func(tx *store.Tx) error { return tx.Observe(legacy) })
	}
	db.Close()
	if err != nil || legacy.Job != j.ID {
		t.Fatalf("seed legacy observation: %v, job %q", err, legacy.Job)
	}
	f.open()
	cpu := f.submit(sized(command("cpu"), 4))
	f.until("CPU work shares RAM with the exclusive GPU job", m.runsAny(cpu.ID))
	s.Needs.MemoryGB = 13
	peer := f.submit(s)
	f.until("peer waits for the exclusive GPU", func() bool {
		h := f.job(peer.ID).Hold
		return h != nil && strings.Contains(h.Detail, "exclusive use of the metal device")
	})
	if err := m.exit(j.ID, 1, nil); err != nil {
		t.Fatal(err)
	}
	f.until("peer starts", m.runsAny(peer.ID))
	if e := m.attempt(peer.ID).launch.Expected["ram"]; e != 13*gib {
		t.Fatalf("replayed pressure-only move charged peer %d GiB, want 13", e/gib)
	}
}

// planned is the latest plan's start for job, after one tick.
func (f *fleet) planned(job string) (contract.Start, bool) {
	f.t.Helper()
	f.tick()
	v, err := f.node.Queue.View(f.ctx)
	if err != nil {
		f.t.Fatal(err)
	}
	for _, s := range v.Plan.Starts {
		if s.Job == job {
			return s, true
		}
	}
	return contract.Start{}, false
}

// locked is a job with a uv lock: its route needs a build where the
// machine hasn't prepared the environment.
func locked(name string) (contract.Spec, string) {
	s := command(name)
	s.Environment = contract.Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12",
		Files: map[string][]byte{"uv.lock": []byte("version = 1\n"), "pyproject.toml": []byte("[project]\nname = \"x\"\n")}}
	r := contract.EnvironmentRecipe{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: s.Environment.Files}
	return s, env.RecipeKey(r)
}

// Placement (spec §2.4): hard facts veto, everything else is cost; with no
// history a job places exactly by the tie order.
func TestPlacement(t *testing.T) {
	t.Parallel()
	t.Run("CPU work goes to a CPU machine before a card machine", func(t *testing.T) {
		f := newFleet(t, smallGPU, cpuBox)
		j := f.submit(command("cpu-work"))
		f.until("it starts", func() bool { return f.machine("cpu-b").runs(j.ID) || f.machine("small-gpu-a").runs(j.ID) })
		if !f.machine("cpu-b").runs(j.ID) {
			t.Fatal("CPU work took the card machine while a CPU machine was free")
		}
	})
	t.Run("a prepared environment wins the tie", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		s, key := locked("env-job")
		f.machine("cpu-b").ready = []string{key}
		f.step()
		j := f.submit(s)
		st, ok := f.planned(j.ID)
		f.until("it starts", func() bool { return f.machine("cpu-a").runs(j.ID) || f.machine("cpu-b").runs(j.ID) })
		if ok && (st.Machine != "cpu-b" || st.Prepare) {
			t.Fatalf("start %+v", st)
		}
		if !f.machine("cpu-b").runs(j.ID) {
			t.Fatal("ran where the environment must be built")
		}
	})
	t.Run("a warm input cache wins the tie", func(t *testing.T) {
		f := newFleet(t, cpuBox, cpuBox)
		in := f.put("input bytes")
		f.machine("cpu-b").cached = []string{contract.FileKey(in)}
		f.step()
		s := command("cached")
		s.Files = contract.FileManifest{"in": in}
		j := f.submit(s)
		f.until("it starts", func() bool { return f.machine("cpu-a").runs(j.ID) || f.machine("cpu-b").runs(j.ID) })
		if !f.machine("cpu-b").runs(j.ID) {
			t.Fatal("ran where its input must be fetched")
		}
	})
	t.Run("jobs with a large input wait for its holder within a learned wait", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		far := f.machine("cpu-a")
		corpus := contract.SharedInput{NAS: "corpus.bin", SHA256: strings.Repeat("c", 64), SizeBytes: int64(600 * gib)}
		spec := func() contract.Spec {
			s := sized(command("crunch"), 40) // one per machine at a time
			s.SharedInputs = map[string]contract.SharedInput{"corpus": corpus}
			return s
		}
		// The far machine learns the work's run time and its own fetch
		// rate: 600 GiB in ten minutes.
		warm := f.submit(spec())
		f.until("the first run starts", far.runsAny(warm.ID))
		a := far.attempt(warm.ID)
		a.staged, a.staging = 600*gib, 10*time.Minute
		if err := far.exit(warm.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.step()
		holder := f.join(cpuBox, "holder")
		holder.cached = []string{contract.SharedInputKey(corpus)}
		f.step()
		first := f.submit(spec())
		f.clock.Advance(time.Millisecond) // jobs from one instant have no first
		second := f.submit(spec())
		f.until("the first starts", func() bool { return holder.runs(first.ID) || far.runs(first.ID) })
		if !holder.runs(first.ID) {
			t.Fatal("the first job fetched 600 GiB while the holder was free")
		}
		for range 20 {
			f.step()
			if far.runs(second.ID) {
				t.Fatal("the second job fetched 600 GiB instead of waiting about a minute for the holder")
			}
		}
		if got := f.reason(second.ID); got != string(contract.ReasonFasterElsewhere) {
			t.Fatalf("second waits with %q", got)
		}
		if err := holder.exit(first.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.until("the second starts on the holder", holder.runsAny(second.ID))
	})
}

// Never stuck (spec §2.4 items 8-10, §7.2).
func TestNeverStuck(t *testing.T) {
	t.Parallel()
	t.Run("a route that failed reruns on the only machine after its retry delay", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		m.refuse = &contract.Cause{Operation: "staging", Class: "host", Code: "staging_failed"}
		j := f.submit(command("retry-here"))
		f.until("refused once", func() bool { return m.starts >= 1 })
		m.refuse = nil
		f.step()
		f.step()
		if m.starts != 1 {
			t.Fatalf("the failed start was repeated at once: %d starts", m.starts)
		}
		f.clock.Advance(contract.EnvironmentRetryDelay)
		f.until("it reruns on the same machine", m.runsAny(j.ID))
		if got := f.job(j.ID); got.InfrastructureRetries != 0 || got.State != contract.StateRunning {
			t.Fatalf("after a refused launch: %+v", got)
		}
	})
	t.Run("an evicted environment makes the next start a preparation", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		s, key := locked("evicted")
		m.ready = []string{key}
		f.step()
		first := f.submit(s)
		if st, ok := f.planned(first.ID); ok && st.Prepare {
			t.Fatalf("prepared route marked for preparation: %+v", st)
		}
		f.until("first runs", m.runsAny(first.ID))
		m.exit(first.ID, 0, nil)
		m.ready = nil // the sweep evicted it
		f.step()
		second := f.submit(keyed(s, "second"))
		if st, ok := f.planned(second.ID); ok && !st.Prepare {
			t.Fatalf("an evicted environment started without preparation: %+v", st)
		}
		f.until("second starts, preparing", m.runsAny(second.ID))
	})
	t.Run("a prewarmed job uses an idle card beside work on its sibling", func(t *testing.T) {
		f := newFleet(t, twoGPU)
		m := f.machine("two-gpu-a")
		busy := f.submit(sized(gpu("busy", 20), 8))
		f.until("busy runs", m.runsAny(busy.ID))
		s, key := locked("setup")
		s.Needs = contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, MemoryGB: 8, HostMemoryGB: 8}
		setup := f.submit(s)
		f.step()
		if m.reply.PrepareKey != key || f.job(setup.ID).Attempt != 0 {
			t.Fatal("setup must use background preparation before taking the card")
		}
		m.ready = []string{key}
		f.until("setup starts beside it", m.runsAny(setup.ID))
		if a, b := m.attempt(busy.ID).launch.Devices, m.attempt(setup.ID).launch.Devices; len(a) != 1 || len(b) != 1 || a[0] == b[0] {
			t.Fatalf("cards %v and %v", a, b)
		}
	})
	t.Run("cant_run_anywhere is never scoped to one machine", func(t *testing.T) {
		f := newFleet(t)
		s := gpu("huge", 4)
		s.Needs.MinDeviceMemoryGB = 500
		j := f.submit(s)
		f.join(cpuBox, "cpu-a")
		f.join(smallGPU, "small-gpu-b")
		f.step()
		if h := f.job(j.ID).Hold; h == nil || h.Kind != contract.ReasonCantRunAnywhere || h.Scope != "" {
			t.Fatalf("hold %+v", h)
		}
	})
}

// Memory (memory v2): first-run sizes never overcommit a pool, and a
// measured peak replaces the declared size.
func TestMemory(t *testing.T) {
	t.Parallel()
	t.Run("declared first-run sizes never overcommit RAM", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		a, b := f.submit(sized(command("a"), 40)), f.submit(sized(command("b"), 40))
		for range 5 {
			f.step()
		}
		if m.runs(a.ID) && m.runs(b.ID) {
			t.Fatal("two 40 GiB jobs on a 64 GiB machine")
		}
		if r := f.reason(b.ID); r != contract.ReasonWaitingForRoom && r != contract.ReasonBehindHigher && f.reason(a.ID) == "" {
			t.Fatalf("the second job waits as %q", r)
		}
	})
	t.Run("a measured peak replaces the declared size", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		first := f.submit(sized(command("learn", "x"), 40))
		f.until("first runs", m.runsAny(first.ID))
		m.attempt(first.ID).foot = 3 * gib
		m.exit(first.ID, 0, nil)
		second := f.submit(keyed(sized(command("learn", "x"), 40), "again"))
		f.until("second runs", m.runsAny(second.ID))
		if e := m.attempt(second.ID).launch.Expected["ram"]; e >= 40*gib || e < 3*gib {
			t.Fatalf("expected %d GiB, want the measured 3", e/gib)
		}
	})
	t.Run("pressure withdraws a pending grant without spending a retry", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		j := f.submit(sized(command("hold-grant"), 1))
		f.tick()
		if j := f.job(j.ID); j.Attempt != 1 || j.StartedAt != nil {
			t.Fatalf("expected one pending grant, got attempt %d started %v", j.Attempt, j.StartedAt)
		}
		m.ramPressure = true
		m.checkin()
		for range 8 {
			f.step()
			if j := f.job(j.ID); j.Attempt != 1 || j.StartedAt != nil || j.State != contract.StateQueued || j.Losses != 0 || j.InfrastructureRetries != 0 || m.attempt(j.ID) != nil {
				t.Fatalf("pressure failed to requeue a pending grant: attempt %d state %s started %v", j.Attempt, j.State, j.StartedAt)
			}
		}
		m.ramPressure = false
		f.until("pressure clears and a fresh grant runs", m.runsAny(j.ID))
		if got := m.attempt(j.ID).ref.Attempt; got != 2 {
			t.Fatalf("replacement grant used attempt %d", got)
		}
	})
	t.Run("pending unified grant waits for its full RAM reservation", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve = 4 * gib
		running := f.submit(gpu("resident", 96))
		f.until("resident command starts", m.runsAny(running.ID))
		a := m.attempt(running.ID)
		a.foot, m.ownerRAM = 96*gib, 4*gib
		f.step()
		s := sized(gpu("canary", 2.5), 1)
		pending := f.submit(s)
		f.tick()
		if j := f.job(pending.ID); j.Attempt != 1 || j.StartedAt != nil {
			t.Fatalf("expected one pending grant, got attempt %d started %v", j.Attempt, j.StartedAt)
		}
		a.foot = 111 * gib // 6 GiB free, 2 GiB above the reserve
		f.clock.Advance(time.Second)
		m.checkin()
		if m.attempt(pending.ID) != nil {
			t.Fatal("launch used a grant after the resident exceeded its reservation")
		}
		if a.stop != nil {
			t.Fatalf("resident stopped above the RAM reserve: %+v", a.stop)
		}
		m.ownerRAM = 2 * gib
		f.until("room returns for a fresh grant", m.runsAny(pending.ID))
		if got := m.attempt(pending.ID).ref.Attempt; got != 2 {
			t.Fatalf("replacement grant used attempt %d", got)
		}
	})
	for _, planner := range []string{"plan", "pour"} {
		t.Run("a GPU job waits for a GPU server and others don't "+planner, func(t *testing.T) {
			unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
				devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
			f := newFleet(t, unified)
			f.planner = planner
			f.restart()
			m := f.machine("unified-a")
			m.noGPUServer = true
			m.checkin()
			card, plain := f.submit(gpu("card", 20)), f.submit(sized(command("plain"), 1))
			f.until("the plain command starts", m.runsAny(plain.ID))
			for range 8 {
				f.step()
			}
			if j := f.job(card.ID); j.Attempt != 0 || j.State != contract.StateQueued || j.Hold == nil || !strings.Contains(j.Hold.Detail, contract.NoGPUServerDetail) {
				t.Fatalf("GPU job: attempt %d, state %s, hold %+v", j.Attempt, j.State, j.Hold)
			}
			m.noGPUServer = false
			f.until("the GPU job starts", m.runsAny(card.ID))

			// After losing two servers it doesn't wait for a third.
			for losses := range 2 {
				a := m.attempt(card.ID)
				err := m.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, Released: true, StartedAt: a.began,
					Outcome: contract.OutcomeHostFault, Cause: &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseGPUServerLost}})
				if err != nil {
					t.Fatal(err)
				}
				m.mu.Lock()
				a.phase = contract.PhaseExited
				m.mu.Unlock()
				m.noGPUServer = losses == 1
				f.until("the GPU job starts again", m.runsAny(card.ID))
			}
			if got := f.job(card.ID).Attempt; got != 3 {
				t.Fatalf("attempt %d", got)
			}
		})
	}
	t.Run("unified RAM pressure cannot cycle a fitting load", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
		f := newFleet(t, unified)
		m := f.machine("unified-a")
		m.reserve = 4 * gib
		j := f.submit(gpu("load", 85))
		f.until("command starts", m.runsAny(j.ID))
		a := m.attempt(j.ID)
		for _, foot := range []uint64{69 * gib, 82 * gib, a.launch.Expected["ram"]} {
			a.foot = foot
			m.ramPressure = true
			f.step()
			f.step()
			if got := f.job(j.ID); got.Attempt != 1 || got.Starts != 1 || got.State != contract.StateRunning || a.stop != nil {
				t.Fatalf("pressure moved a fitting load: attempt %d, starts %d, state %s, stop %+v", got.Attempt, got.Starts, got.State, a.stop)
			}
			m.ramPressure = false
			f.step()
		}
		// At the reserve, the job's full E fits exactly. Its own growth
		// consumes its hold, leaving the same zero room for other work.
		m.ownerRAM = uint64(unified.ramGB)*gib - m.reserve - a.foot
		f.step()
		f.step()
		if a.stop != nil {
			t.Fatalf("a load filling its admitted hold was moved: %+v", a.stop)
		}
	})
	t.Run("a memory release cannot reuse the RAM reading in its check-in", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		m.reserve = 4 * gib
		j := f.submit(sized(command("move"), 40))
		f.until("command starts", m.runsAny(j.ID))
		a := m.attempt(j.ID)
		m.ownerRAM = 21 * gib // with the job, only 3 GiB of 64 remains
		f.until("RAM deficit orders a stop", func() bool { return a.stop != nil })
		m.ownerRAM = 0
		a.phase = contract.PhaseReleased
		f.clock.Advance(time.Second)
		m.checkin()
		f.tick()
		if got := f.job(j.ID); got.Attempt != 1 || got.State != contract.StateQueued {
			t.Fatalf("release check-in reused its RAM sample: attempt %d, state %s", got.Attempt, got.State)
		}
		f.restart()
		m.checkin() // the sample still has the release check-in's timestamp
		f.tick()
		if got := f.job(j.ID); got.Attempt != 1 || got.State != contract.StateQueued {
			t.Fatalf("queue restart lost the RAM fence: attempt %d, state %s", got.Attempt, got.State)
		}
		f.until("new RAM reading allows a second attempt", m.runsAny(j.ID))
		if got := m.attempt(j.ID).ref.Attempt; got != 2 {
			t.Fatalf("the job returned on attempt %d", got)
		}
	})
	// A memory stop is a move (spec §2.5): the job retries, at the doubled
	// E (R5), and keeps the stop's reason. The unified host's job failed
	// at 84.39 GiB against its 84 GiB instead of retrying.
	t.Run("a unified device and host share one reservation through a memory move", func(t *testing.T) {
		f := newFleet(t, macGPU)
		m := f.machine("mac-a")
		m.reserve = 4 * gib
		s := sized(command("grow", "y"), 2)
		s.Needs.Platform = contract.Platform{Required: []string{"metal"}}
		s.Needs.MemoryGB = 8
		first := f.submit(s)
		f.until("first runs", m.runsAny(first.ID))
		a := m.attempt(first.ID)
		if a.launch.Expected["ram"] != 10*gib || len(a.launch.Expected) != 1 {
			t.Fatalf("unified expected footprint %+v", a.launch.Expected)
		}
		a.foot = 12 * gib
		m.ownerRAM = 31 * gib
		f.step()
		f.step()
		if a.stop != nil {
			t.Fatalf("unified RAM with 21 GiB free stopped: %+v", a.stop)
		}
		m.ownerRAM = 48 * gib
		f.until("unified RAM reached its reserve", func() bool { return a.stop != nil })
		if a.stop.Cause != contract.StopMemory {
			t.Fatalf("stop at the RAM reserve: %+v", a.stop)
		}
		m.ownerRAM = 0
		m.checkin() // reports room while the stop is still draining
		code := 137
		why := "unified memory: footprint 12.00 GiB over its expected 10.00 GiB (free 4.00 GiB, reserve 4.00 GiB, OS pressure false)"
		f.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session, ExitCode: &code, Released: true,
			Outcome: contract.OutcomeJobFault, Cause: &contract.Cause{Operation: "memory", Class: "job", Code: contract.CauseMemoryOverExpected, Reason: why, RAMAtReserve: true},
			Peaks: map[string]contract.PoolPeak{"ram": {Bytes: 12 * gib, Expected: 10 * gib, Clean: true, OverE: true}}})
		f.tick()
		if j := f.job(first.ID); j.Attempt != 1 || j.State != contract.StateQueued {
			t.Fatalf("memory move reused a reading from before release: attempt %d, state %s", j.Attempt, j.State)
		}
		f.until("the job retries", func() bool { b := m.attempt(first.ID); return b != nil && b.ref.Attempt == 2 && m.runs(first.ID) })
		if e := m.attempt(first.ID).launch.Expected["ram"]; e < 24*gib {
			t.Fatalf("expected %d GiB after a stop over E at 12", e/gib)
		}
		if j := f.job(first.ID); j.State.Terminal() || j.ExecutionCause == nil || j.ExecutionCause.Reason != why {
			t.Fatalf("job %s cause %+v", j.State, j.ExecutionCause)
		}
	})
	t.Run("a device minimum that exceeds one card fits on unified RAM", func(t *testing.T) {
		unified := kind{name: "unified", os: "linux", arch: "arm64", cpus: 16, ramGB: 121, unified: true,
			devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 121 * gib, Unified: true}}}
		discrete := twoGPU
		discrete.devices = slices.Clone(discrete.devices)
		for i := range discrete.devices {
			discrete.devices[i].MemoryBytes = 32 * gib
		}
		f := newFleet(t, discrete, unified)
		m := f.machine("unified-b")
		s := gpu("large", 40)
		s.Needs.MinDeviceMemoryGB, s.Needs.HostMemoryGB = 40, 8
		j := f.submit(s)
		f.until("starts on unified", m.runsAny(j.ID))
		l := m.attempt(j.ID).launch
		if len(l.Devices) != 1 || len(l.Expected) != 1 || l.Expected["ram"] != 48*gib {
			t.Fatalf("unified launch: devices %v, expected %v", l.Devices, l.Expected)
		}
	})
}

// Files (spec §2.3): uploaded inputs travel by digest and stage verified.
func TestFiles(t *testing.T) {
	t.Parallel()
	t.Run("an uploaded input reaches the attempt and fetches verified", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		in := f.put("dataset rows")
		s := command("reader")
		s.Files = contract.FileManifest{"data/in.csv": in}
		j := f.submit(s)
		f.until("running", m.runsAny(j.ID))
		got := m.attempt(j.ID).launch.Inputs["data/in.csv"]
		if data, err := f.fetch(got); err != nil || data != "dataset rows" {
			t.Fatalf("staged %q %v", data, err)
		}
	})
	t.Run("a submit naming bytes never uploaded is refused", func(t *testing.T) {
		f := newFleet(t)
		s := command("ghost")
		s.Files = contract.FileManifest{"in": refOf("not uploaded")}
		if _, err := f.c.Submit(f.ctx, s, ""); code(err) != contract.CodeArtifactUnknown {
			t.Fatalf("got %v", err)
		}
	})
	t.Run("a stored shared input is held like the job's other files", func(t *testing.T) {
		f := newFleet(t)
		corpus := f.put("corpus")
		s := command("shared")
		s.SharedInputs = map[string]contract.SharedInput{"corpus": {SHA256: corpus.SHA256, SizeBytes: corpus.SizeBytes}}
		f.submit(s)
		f.clock.Advance(100 * 3600e9)
		gone, err := f.node.Queue.(contract.FileSweep).CondemnFiles(f.ctx, f.clock.Now().Add(-72*3600e9))
		if err != nil || len(gone) != 0 {
			t.Fatalf("condemned %v %v", gone, err)
		}
	})
}

// Rank (spec §2.4 item 1, MY-68, MY-70): rank is a hard order.
func TestRankOrder(t *testing.T) {
	t.Parallel()
	t.Run("urgent test overtakes low work across projects", func(t *testing.T) {
		f := newFleet(t)
		light := sized(command("light"), 60)
		light.Project, light.JobPriority, light.Preemptible = "light", "low", true
		heavy := sized(command("heavy"), 60)
		heavy.Project, heavy.Class, heavy.JobPriority = "heavy", "test", "urgent"
		l, h := f.submit(light), f.submit(heavy)
		m := f.join(cpuBox, "late")
		f.until("one starts", func() bool { return len(m.running()) > 0 })
		if !m.runs(h.ID) || m.runs(l.ID) {
			t.Fatalf("running %v", m.running())
		}
	})
	t.Run("a lower-ranked job never takes room a waiting higher-ranked job needs", func(t *testing.T) {
		f := newFleet(t, cpuBox)
		m := f.machine("cpu-a")
		holder := f.submit(sized(command("holder"), 40))
		f.until("holder runs", m.runsAny(holder.ID))
		headSpec := sized(command("head"), 60)
		headSpec.JobPriority = "urgent"
		head := f.submit(headSpec)
		low := f.submit(sized(command("low"), 10))
		for range 5 {
			f.step()
		}
		if m.runs(low.ID) {
			t.Fatal("a lower-ranked job took the head's room")
		}
		if r := f.reason(low.ID); r != contract.ReasonBehindHigher && r != contract.ReasonWaitingForRoom {
			t.Fatalf("low waits as %q", r)
		}
		m.exit(holder.ID, 0, nil)
		f.until("the head starts first", m.runsAny(head.ID))
	})
}

// Admission (spec §3.2, §3.3): strict decoding and r6.77's validation codes.
func TestAdmission(t *testing.T) {
	t.Parallel()
	f := newFleet(t)
	post := func(body string) (int, string) {
		req, _ := http.NewRequest(http.MethodPost, f.srv.URL+"/api/jobs", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+f.token)
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		var e contract.APIError
		data, _ := io.ReadAll(res.Body)
		json.NewDecoder(bytes.NewReader(data)).Decode(&e)
		return res.StatusCode, e.Code
	}
	base := `"name":"x","project":"proj","run":{"command":["x"]},"needs":{"platform":{"required":["cpu"]},"memory_gb":0}`
	for _, tc := range []struct{ body, code string }{
		{`{` + base + `,"surprise":1}`, contract.CodeRequestInvalid},
		{`{` + base + `,"resumable":true}`, contract.CodeCheckpointPolicy},
		{`{` + base + `,"advanced":{"worker_data":"keep"}}`, "job_worker_data_unsupported"},
		{`{"name":"x","project":"proj","run":{"command":["x"]},"needs":{"platform":{"required":["tpu"]},"memory_gb":0}}`, "job_platform_invalid"},
		{`{` + base + `,"advanced":{"pin":{"host":"h","reason":"because"}}}`, "job_placement_invalid"},
		{`{"name":"x","project":"proj","run":{"command":[]},"needs":{"platform":{"required":["cpu"]},"memory_gb":0}}`, "job_execution_invalid"},
		{`{"name":"x","project":"proj","run":{"command":["x"]},"needs":{"platform":{"required":["cuda"]},"memory_gb":4,"gpu":{"count":0}}}`, "gpu_selector_invalid"},
		{`{"name":"x","project":"proj","run":{"command":["x"]},"needs":{"platform":{"required":["cuda"]},"memory_gb":4,"gpu":{"devices":["cuda:0","cuda:1"]}}}`, "gpu_selector_invalid"},
		{`{` + base + `,"submission_key":"has space"}`, contract.CodeSubmissionInvalid},
		{`{` + base + `,"advanced":{"exclusive":"host"}}`, "job_spec_invalid"},
	} {
		if status, got := post(tc.body); got != tc.code || status < 400 {
			t.Errorf("%s: %d %q, want %s", tc.body, status, got, tc.code)
		}
	}
}

// Exclusive (advanced.exclusive: device): the job keeps its card alone.
func TestExclusive(t *testing.T) {
	t.Parallel()
	f := newFleet(t, largeGPU)
	m := f.machine("large-gpu-a")
	s := gpu("alone", 8)
	s.Advanced = &contract.Advanced{Exclusive: "device"}
	alone := f.submit(sized(s, 8))
	f.until("it runs", m.runsAny(alone.ID))
	other := f.submit(sized(gpu("other", 8), 8))
	for range 5 {
		f.step()
	}
	if m.runs(other.ID) {
		t.Fatal("another job joined an exclusive card")
	}
	m.exit(alone.ID, 0, nil)
	f.until("the other starts after it", m.runsAny(other.ID))
}

// Idle (MY-52): status shows idle-while-waiting slot-hours live.
func TestIdle(t *testing.T) {
	t.Parallel()
	f := newFleet(t, cpuBox)
	f.hostOff(contract.HostOff{Machine: "cpu-a", Off: true, Reason: "service"})
	f.submit(command("waits"))
	f.step()
	var st contract.CompactStatus
	if err := f.c.Call(f.ctx, http.MethodGet, "/api/status", nil, &st); err != nil {
		t.Fatal(err)
	}
	if st.Numbers.IdleWhileWaitingDefectSlotHours != 0 {
		t.Fatalf("an operator's switch counted as a defect: %+v", st.Numbers)
	}
	if st.Counts["waiting"] != 1 {
		t.Fatalf("counts %v", st.Counts)
	}
}

// learn runs one job of a work to its end so the queue measures it.
func (f *fleet) learn(m *machine, s contract.Spec, run time.Duration) {
	f.t.Helper()
	j := f.submit(s)
	f.until("the measured run starts", m.runsAny(j.ID))
	m.attempt(j.ID).run = run
	if err := m.exit(j.ID, 0, nil); err != nil {
		f.t.Fatal(err)
	}
}

func TestRunningJobPriorityChange(t *testing.T) {
	f := newFleet(t, cpuBox)
	m := f.machine("cpu-a")
	spec := sized(resumable(command("borrower")), 60)
	spec.Project, spec.SubmissionKey = "a", "stable"
	borrower := f.submit(spec)
	f.until("borrower starts", m.runsAny(borrower.ID))
	m.checkin()
	if _, err := m.save(borrower.ID, 1, "s1"); err != nil { // so a stop loses nothing
		t.Fatal(err)
	}
	next := sized(command("next"), 60)
	next.Project = "b"
	waiter := f.submit(next)
	f.step()
	if m.stopped(borrower.ID) != nil {
		t.Fatal("fair share displaced an equal job")
	}
	path := "/api/jobs/" + borrower.ID + "/priority"
	req := contract.PriorityRequest{Project: spec.Project, Priority: "low"}
	if err := f.c.Call(f.ctx, http.MethodPost, path, req, nil); err != nil {
		t.Fatal(err)
	}
	if got := f.submit(spec); got.ID != borrower.ID || got.Spec.JobPriority != "low" {
		t.Fatalf("key replay returned %s at %s", got.ID, got.Spec.JobPriority)
	}
	f.until("normal work reclaims low work", func() bool { return m.stopped(borrower.ID) != nil })
	if m.runs(waiter.ID) {
		t.Fatal("reused room before release")
	}
	if err := m.exit(borrower.ID, 143, nil); err != nil {
		t.Fatal(err)
	}
	f.until("waiter starts after release", m.runsAny(waiter.ID))
}

func TestRankPaths(t *testing.T) {
	t.Parallel()
	t.Run("urgent work reclaims low work immediately", func(t *testing.T) {
		f := newFleet(t, cpuBox)

		m := f.machine("cpu-a")
		light := sized(resumable(command("light")), 60)
		light.Project, light.JobPriority = "light", "low"
		lj := f.submit(light)
		f.until("light runs", m.runsAny(lj.ID))
		m.checkin()
		if _, err := m.save(lj.ID, 1, "s1"); err != nil {
			t.Fatal(err)
		}
		heavy := sized(command("heavy"), 60)
		heavy.Project, heavy.JobPriority = "heavy", "urgent"
		hj := f.submit(heavy)
		f.until("immediate reclaim", func() bool { return m.stopped(lj.ID) != nil })
		d := m.stopped(lj.ID)
		if d == nil || d.Cause != contract.StopRank || !d.Save {
			t.Fatalf("stop %+v", d)
		}
		if err := m.exit(lj.ID, 143, nil); err != nil {
			t.Fatal(err)
		}
		f.until("heavy starts", m.runsAny(hj.ID))
		if got := f.job(lj.ID); got.State != contract.StateQueued || got.InfrastructureRetries != 0 || got.Losses != 0 {
			t.Fatalf("moved job %s retries %d losses %d", got.State, got.InfrastructureRetries, got.Losses)
		}
		// The history names the stop's rank, never the other project's job.
		var history contract.LedgerPage
		if err := f.c.Call(f.ctx, http.MethodGet, client.JobPath(lj.ID, "/ledger"), nil, &history); err != nil {
			t.Fatal(err)
		}
		reasons := map[string]string{}
		for _, e := range history.Entries {
			reasons[e.State] = e.Reason
		}
		if got, want := reasons[string(contract.StateStopping)], "stop: rank (urgent priority experiment, checkpoint requested)"; got != want {
			t.Fatalf("stop recorded as %q, want %q", got, want)
		}
		if got := reasons[string(contract.StateQueued)]; got != "planned: stop planned rank" {
			t.Fatalf("requeue recorded as %q", got)
		}
		if err := m.exit(hj.ID, 0, nil); err != nil {
			t.Fatal(err)
		}
		f.until("low job resumes", m.runsAny(lj.ID))
		if save := m.attempt(lj.ID).launch.Resume; save == nil || save.Generation != 1 {
			t.Fatalf("lost save: %+v", save)
		}
	})
}
