package scenario

import (
	"context"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
)

func TestOrdinaryStopKernelOOM(t *testing.T) {
	for _, tc := range []struct {
		name     string
		verified bool
		peak     uint64
		wantRAM  uint64
		losses   int
		failure  string
	}{
		{name: "verified RAM stop retries free at a higher reservation", verified: true, peak: 12 * gib, wantRAM: 24 * gib},
		{name: "OOM during a drain uses the finite budget", peak: 8 * gib, wantRAM: 16 * gib, losses: 1},
		{name: "verified peak beyond the fleet is terminal", verified: true, peak: 129 * gib, failure: "memory_exceeds_fleet"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFleet(t, twoGPU)
			m := f.machine("two-gpu-a")
			m.reserve = 4 * gib
			j := f.submit(sized(command("oom"), 8))
			f.until("the ordinary job runs", m.runsAny(j.ID))
			a := m.attempt(j.ID)
			m.checkin()
			cause := &contract.Cause{Operation: "stop", Class: "planned", Code: string(contract.StopOwner)}
			var stoppedAt time.Time
			if tc.verified {
				cause = &contract.Cause{Operation: "memory", Class: "planned", Code: contract.CauseMemoryOverExpected, RAMAtReserve: true}
				stoppedAt = f.clock.Now()
			}
			fault := &contract.Cause{Operation: "run", Class: "job", Code: "memory_killed"}
			if err := f.c.Complete(f.ctx, contract.AttemptResult{Ref: a.ref, Machine: m.id, Session: m.session,
				StartedAt: a.began, Released: true, Outcome: contract.OutcomePlanned, Cause: cause,
				ExitFault: fault, MemoryStopAt: stoppedAt,
				Peaks: map[string]contract.PoolPeak{"ram": {Bytes: tc.peak, Expected: a.launch.Expected["ram"], Killed: true, OverE: tc.peak > a.launch.Expected["ram"]}},
			}); err != nil {
				t.Fatal(err)
			}
			a.phase = contract.PhaseExited
			f.tick()
			got := f.job(j.ID)
			stop := got.MemoryAttempts[len(got.MemoryAttempts)-1].Stop
			if stop == nil || stop.Outcome != contract.OutcomePlanned || stop.ExitFault == nil || stop.ExitFault.Code != fault.Code || got.Losses != tc.losses {
				t.Fatalf("stop = %+v, losses = %d", stop, got.Losses)
			}
			if tc.failure != "" {
				if got.State != contract.StateFailed || got.DiagnosticCode != tc.failure {
					t.Fatalf("state = %s, diagnostic = %s", got.State, got.DiagnosticCode)
				}
				return
			}
			if tc.verified && (got.State != contract.StateQueued || got.Attempt != 1) {
				t.Fatalf("memory move used RAM sampled before release: state = %s, attempt = %d", got.State, got.Attempt)
			}
			f.until("retry starts on a fresh RAM sample", m.runsAny(j.ID))
			if b := m.attempt(j.ID); b.ref.Attempt != 2 || b.launch.Expected["ram"] != tc.wantRAM {
				t.Fatalf("retry = %v, RAM = %d, want %d", b.ref, b.launch.Expected["ram"], tc.wantRAM)
			}
		})
	}
}

type killOnlyRunner struct {
	clock contract.Clock
	mu    sync.Mutex
	procs map[contract.AttemptRef]*killOnlyProc
}

type killOnlyProc struct {
	ref     contract.AttemptRef
	dirs    contract.AttemptDirs
	started time.Time
	done    chan contract.Exit
	once    sync.Once
	mu      sync.Mutex
	terms   int
	kills   int
}

func (r *killOnlyRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	p := &killOnlyProc{ref: s.Ref, dirs: s.Dirs, started: r.clock.Now(), done: make(chan contract.Exit, 1)}
	if s.Record != nil {
		if err := s.Record(p.Custody()); err != nil {
			return nil, err
		}
	}
	r.mu.Lock()
	if r.procs == nil {
		r.procs = map[contract.AttemptRef]*killOnlyProc{}
	}
	r.procs[s.Ref] = p
	r.mu.Unlock()
	return p, nil
}

func (r *killOnlyRunner) Adopt(context.Context, contract.Custody, io.Writer, int64) (contract.Process, error) {
	return nil, nil
}

func (r *killOnlyRunner) Exited(contract.Custody) bool { return true }

func (r *killOnlyRunner) proc(job string, attempt int) *killOnlyProc {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.procs[contract.AttemptRef{Job: job, Attempt: attempt}]
}

func (p *killOnlyProc) Ref() contract.AttemptRef { return p.ref }
func (p *killOnlyProc) Custody() contract.Custody {
	return contract.Custody{Ref: p.ref, Leader: 4242, Birth: "birth", Group: "4242", Dirs: p.dirs}
}
func (p *killOnlyProc) Done() <-chan contract.Exit { return p.done }
func (p *killOnlyProc) Terminate() error {
	p.mu.Lock()
	p.terms++
	p.mu.Unlock()
	return nil
}
func (p *killOnlyProc) Kill() error {
	p.mu.Lock()
	p.kills++
	p.mu.Unlock()
	p.finish(contract.Exit{Code: -1, Signaled: true, Cause: &contract.Cause{Operation: "run", Class: "host", Code: contract.CauseExitUnknown}})
	return nil
}
func (p *killOnlyProc) Freeze() error   { return nil }
func (p *killOnlyProc) Thaw(bool) error { return nil }
func (p *killOnlyProc) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{}, nil
}
func (p *killOnlyProc) Started() (time.Time, bool) { return p.started, true }
func (p *killOnlyProc) finish(e contract.Exit)     { p.once.Do(func() { p.done <- e }) }
func (p *killOnlyProc) counts() (terms, kills int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.terms, p.kills
}

type pressureProber struct {
	clock   contract.Clock
	inv     contract.Inventory
	signals chan contract.HostSignal

	mu       sync.Mutex
	free     uint64
	reserve  uint64
	pressure bool
	ramOf    map[contract.AttemptRef]uint64
}

func (p *pressureProber) Inventory(context.Context) (contract.Inventory, error) { return p.inv, nil }
func (p *pressureProber) Signals() <-chan contract.HostSignal                   { return p.signals }
func (p *pressureProber) AllowSleep()                                           {}
func (p *pressureProber) Memory(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	return p.Sample(ctx, attempts)
}
func (p *pressureProber) Sample(_ context.Context, attempts []contract.Process) (contract.Sample, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := contract.Sample{
		At:       p.clock.Now(),
		FreeCPUs: float64(p.inv.LogicalCPUs),
		Pools: []contract.Pool{{
			Name:          "ram",
			CapacityBytes: p.inv.RAMBytes,
			FreeBytes:     p.free,
			ReserveBytes:  p.reserve,
			Pressure:      p.pressure,
		}},
		Disk:  []contract.DiskVolume{{ID: "disk", TotalBytes: 1 << 40, FreeBytes: 1 << 40, FloorBytes: 1 << 30}},
		Owner: contract.OwnerPresence{LendingOn: true, OnExternal: true, Cool: true},
	}
	if len(attempts) == 0 && p.pressure {
		s.Pools[0].FreeBytes = p.inv.RAMBytes - p.reserve
		s.Pools[0].Pressure = false
	}
	for _, d := range p.inv.Devices {
		s.Pools = append(s.Pools, contract.Pool{Name: d.ID, CapacityBytes: d.MemoryBytes, FreeBytes: d.MemoryBytes})
	}
	for _, a := range attempts {
		ram := p.ramOf[a.Ref()]
		if ram == 0 {
			ram = gib
		}
		s.Attempts = append(s.Attempts, contract.AttemptReading{
			Ref: a.Ref(), Footprint: map[string]uint64{"ram": ram}, HighWater: map[string]uint64{"ram": ram},
		})
	}
	return s, nil
}

// Worker-to-queue checks for the 2026-12-11 forced-escalation settlement rule:
// Mycelium's own forced kill after a journaled stop escalation is never a host
// fault, even when the supervisor dies before writing an exit record.
func TestEscalatedStopQueueSettlement(t *testing.T) {
	startRealWorker := func(t *testing.T, inv contract.Inventory, free, reserve uint64) (*fleet, *killOnlyRunner, *pressureProber, func(string, time.Duration, func() bool)) {
		t.Helper()
		f := newFleet(t)
		runner := &killOnlyRunner{clock: f.clock}
		prober := &pressureProber{
			clock: f.clock, inv: inv, signals: make(chan contract.HostSignal, 4),
			free: free, reserve: reserve, ramOf: map[contract.AttemptRef]uint64{},
		}
		node := contract.NodeConfig{
			Host: "worker-a", Roles: []string{"worker"}, Queue: f.srv.URL, Role: "node",
			StateRoot: f.root + "/worker/state", CacheRoot: f.root + "/worker/cache",
		}
		wctx, stop := context.WithCancel(f.ctx)
		done := make(chan error, 1)
		go func() {
			done <- dev.RunWorker(wctx, dev.WorkerConfig{
				Node: node, API: f.c, Transfer: files.NewTransfer(f.srv.URL, f.token, nil),
				Prober: prober, Runner: runner, Clock: f.clock, Version: "v7-scenario",
			})
		}()
		t.Cleanup(func() {
			stop()
			f.clock.Advance(time.Hour)
			<-done
		})
		drive := func(what string, step time.Duration, cond func() bool) {
			t.Helper()
			for range 400 {
				if cond() {
					return
				}
				f.clock.Advance(step)
				f.tick()
				time.Sleep(time.Millisecond)
			}
			t.Fatalf("never settled: %s", what)
		}
		drive("worker joined with RAM sample", time.Second, func() bool {
			v, err := f.node.Queue.View(f.ctx)
			return err == nil && len(v.Machines) == 1 && len(v.Machines[0].Sample.Pools) > 0
		})
		return f, runner, prober, drive
	}

	t.Run("three escalated preemptions requeue with no loss", func(t *testing.T) {
		inv := contract.Inventory{
			LogicalCPUs: 4, RAMBytes: 16 * gib, Chassis: "server", Containment: "none",
			Kind:    contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}},
			Devices: []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Identity: "gpu-0", MemoryBytes: 24 * gib}},
		}
		f, runner, _, drive := startRealWorker(t, inv, 14*gib, 2*gib)
		victim := f.submit(sized(gpu("victim", 16), 2))
		for round := 1; round <= 3; round++ {
			drive("victim attempt running", time.Second, func() bool { return runner.proc(victim.ID, round) != nil })
			vp := runner.proc(victim.ID, round)
			if round >= 3 {
				// Let attempt 3 run past the repeat-stop guard while keeping check-ins fresh.
				until := f.clock.Now().Add(contract.FirstSaveGrace + 10*time.Second)
				drive("attempt 3 passes repeat-stop guard", 5*time.Second, func() bool { return !f.clock.Now().Before(until) })
			}
			prod := f.submit(class(sized(gpu("prod", 16), 2), "production"))
			drive("victim receives preemption TERM", time.Second, func() bool {
				terms, _ := vp.counts()
				return terms > 0
			})
			drive("worker escalates and starts production", time.Second, func() bool {
				return runner.proc(prod.ID, 1) != nil
			})
			if _, kills := vp.counts(); kills != 1 {
				t.Fatalf("round %d: victim kills = %d, want 1", round, kills)
			}
			runner.proc(prod.ID, 1).finish(contract.Exit{Code: 0, CommandExitAt: f.clock.Now().Add(time.Nanosecond)})
			drive("production completes", time.Second, func() bool { return f.job(prod.ID).State == contract.StateSucceeded })
		}
		drive("victim requeues and starts attempt 4", time.Second, func() bool {
			return runner.proc(victim.ID, 4) != nil || f.job(victim.ID).State.Terminal()
		})
		got := f.job(victim.ID)
		if got.State != contract.StateRunning || got.Attempt != 4 || got.Losses != 0 {
			t.Fatalf("victim after 3 escalated preemptions: state=%s attempt=%d diagnostic=%q losses=%d",
				got.State, got.Attempt, got.DiagnosticCode, got.Losses)
		}
		view, err := f.node.Queue.View(f.ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(view.Alerts) != 0 {
			t.Fatalf("unexpected alerts after 3 escalated preemptions: %+v", view.Alerts)
		}
	})

	t.Run("RAM-protection kill over fleet fails with memory_exceeds_fleet and capacity record", func(t *testing.T) {
		inv := contract.Inventory{
			LogicalCPUs: 4, RAMBytes: 16 * gib, Chassis: "server", Containment: "none",
			Kind: contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu"}},
		}
		f, runner, prober, drive := startRealWorker(t, inv, 12*gib, 4*gib)
		j := f.submit(sized(command("too-big"), 8))
		drive("attempt 1 starts", time.Second, func() bool { return runner.proc(j.ID, 1) != nil })
		p1 := runner.proc(j.ID, 1)
		prober.mu.Lock()
		prober.free, prober.pressure = 4*gib, true
		prober.ramOf[p1.ref] = 17 * gib
		prober.mu.Unlock()
		drive("worker kills over-E attempt and queue settles", contract.MemoryPeriod, func() bool {
			return f.job(j.ID).State.Terminal() || runner.proc(j.ID, 2) != nil
		})
		got := f.job(j.ID)
		if got.State != contract.StateFailed || got.Attempt != 1 || got.DiagnosticCode != "memory_exceeds_fleet" || got.Losses != 0 {
			t.Fatalf("RAM-protection kill over fleet: state=%s attempt=%d diagnostic=%q losses=%d",
				got.State, got.Attempt, got.DiagnosticCode, got.Losses)
		}
		history, err := f.node.Queue.CapacityHistory(t0.Add(-time.Minute), f.clock.Now().Add(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(history, func(m contract.CapacityMiss) bool {
			return m.Job == j.ID && m.Cause == contract.CapacityMemory
		}) {
			t.Fatalf("capacity history = %+v, want CapacityMemory for %s", history, j.ID)
		}
	})
}
