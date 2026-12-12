package worker

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// Existing standalone recovery fixtures create records without a running worker.
func writeRecord(root string, rec record) error {
	w := worker{cfg: Config{Node: contract.NodeConfig{StateRoot: root}}}
	return w.writeRecord(rec)
}

type roundAPI struct {
	*fakeAPI
	term uint64
	sent contract.Checkin
	edit func(*contract.CheckinReply)
}

func (api *roundAPI) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	api.sent = c
	reply, err := api.fakeAPI.Checkin(ctx, c)
	if err != nil {
		return reply, err
	}
	reply.Binding = &contract.CheckinBinding{
		Cluster: "test", Machine: c.Machine, Ledger: c.Ledger,
		Session: c.Session, Round: c.Round, Term: api.term,
	}
	if api.edit != nil {
		api.edit(&reply)
	}
	return reply, nil
}

func replicatedWorker(t *testing.T) (*harness, *roundAPI) {
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
	h.root = t.TempDir()
	h.api.custodyProofs = true
	// A real offer requires measured RAM in the check-in.
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30, FreeBytes: 6 << 30, ReserveBytes: 1 << 30}}
	})
	api := &roundAPI{fakeAPI: h.api, term: 4}
	h.bootReplicated(api)
	return h, api
}

func (h *harness) bootReplicated(api *roundAPI) {
	h.t.Helper()
	cfg := h.config()
	cfg.Cluster, cfg.API = "test", api
	w, err := newWorker(cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	ctx, stop := context.WithCancel(h.t.Context())
	h.t.Cleanup(func() { stop(); w.wg.Wait() })
	if err := w.start(ctx); err != nil {
		h.t.Fatal(err)
	}
	h.ctx, h.stop, h.w = ctx, stop, w
}

func (h *harness) crash() {
	h.stop()
	h.w.wg.Wait()
	h.clock.Advance(time.Minute)
}

func (h *harness) expectBound(want bool) {
	h.t.Helper()
	select {
	case <-h.w.bound:
		if !want {
			h.t.Fatal("bound before a confirmed fresh reply")
		}
	default:
		if want {
			h.t.Fatal("worker failed to bind")
		}
	}
}

func packet(t *testing.T, c contract.Checkin) string {
	t.Helper()
	data, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestReplicatedHandoff(t *testing.T) {
	for _, failure := range []string{"before-commit", "lost-reply", "confirm-failed"} {
		t.Run(failure, func(t *testing.T) {
			h, api := replicatedWorker(t)
			h.cycle()
			h.expectBound(true)
			first := h.w.session
			h.crash()
			h.bootReplicated(api)
			second := h.w.session
			block := h.w.handoffPath() + ".tmp"
			switch failure {
			case "before-commit":
				api.offline = true
			case "lost-reply":
				api.drop = 1
			case "confirm-failed":
				api.edit = func(r *contract.CheckinReply) {
					if err := os.Mkdir(block, 0o700); err != nil {
						t.Fatal(err)
					}
					r.Directives = []contract.Directive{start(ref1)}
				}
			}
			h.cycle()
			h.expectBound(false)
			if !h.gone(ref1)() {
				t.Fatal("acted before durable confirmation")
			}
			committed := failure != "before-commit"
			if committed && (api.session != second || api.last().PreviousSession != first) {
				t.Fatal("second handoff did not commit")
			}
			if failure == "confirm-failed" {
				if err := os.Remove(block); err != nil {
					t.Fatal(err)
				}
			}
			wantRetry := api.sent
			wantRetry.Retry = true
			original := packet(t, wantRetry)
			h.crash()
			h.bootReplicated(api)
			third := h.w.session
			api.offline = false
			api.edit = func(r *contract.CheckinReply) {
				r.Binding.Replayed = committed
				r.Directives = []contract.Directive{start(ref1)}
			}
			h.cycle()
			if packet(t, api.last()) != original || api.session != second {
				t.Fatal("restart failed to resolve the exact pending handoff")
			}
			h.expectBound(false)
			if !h.gone(ref1)() {
				t.Fatal("acted on a predecessor's reply")
			}
			api.edit = nil
			h.cycle()
			h.expectBound(true)
			if c := api.last(); api.session != third || c.PreviousSession != second || c.Round != 1 || c.Inventory == nil {
				t.Fatal("successor skipped the committed predecessor or its own inventory")
			}
			h.cycle()
			if c := api.last(); c.Round != 2 || c.PreviousSession != "" {
				t.Fatal("handoff did not settle")
			}
		})
	}
}

func TestReplicatedReplyBinding(t *testing.T) {
	for name, change := range map[string]func(*contract.CheckinReply){
		"missing": func(r *contract.CheckinReply) { r.Binding = nil },
		"cluster": func(r *contract.CheckinReply) { r.Binding.Cluster = "other" },
		"machine": func(r *contract.CheckinReply) { r.Binding.Machine = "other" },
		"ledger":  func(r *contract.CheckinReply) { r.Binding.Ledger = "other" },
		"session": func(r *contract.CheckinReply) { r.Binding.Session = "other" },
		"round":   func(r *contract.CheckinReply) { r.Binding.Round++ },
		"term":    func(r *contract.CheckinReply) { r.Binding.Term = 0 },
		"proofs":  func(r *contract.CheckinReply) { r.CustodyProofs = false },
	} {
		t.Run(name, func(t *testing.T) {
			h, api := replicatedWorker(t)
			api.edit = change
			h.cycle()
			h.expectBound(false)
			api.edit = nil
			h.cycle()
			h.expectBound(true)
		})
	}
}

func TestReplicatedRoundRetry(t *testing.T) {
	h, api := replicatedWorker(t)
	api.drop = 1
	h.w.cycle(h.ctx)
	wantRetry := api.last()
	wantRetry.Retry = true
	want := packet(t, wantRetry)
	h.clock.Advance(time.Minute)
	api.edit = func(r *contract.CheckinReply) {
		r.Binding.Replayed = true
		r.Directives = []contract.Directive{start(ref1)}
	}
	h.cycle()
	if packet(t, api.last()) != want {
		t.Fatal("retry changed the outstanding inventory")
	}
	h.expectBound(false)
	if !h.gone(ref1)() {
		t.Fatal("acted on a replayed directive")
	}
	api.edit = nil
	api.term++
	h.cycle()
	h.expectBound(true)
	if c := api.last(); c.Round != 2 || c.Sample.At.IsZero() {
		t.Fatal("receipt did not advance to a fresh sample")
	}
	h.crash()
	h.bootReplicated(api)
	api.term--
	h.cycle()
	h.expectBound(false)
	api.term++
	h.cycle()
	h.expectBound(true)
}

func TestReplicatedRetryBeforeCommit(t *testing.T) {
	for _, outage := range []time.Duration{firstPeriod / 2, time.Minute} {
		t.Run(outage.String(), func(t *testing.T) {
			testRetryBeforeCommit(t, outage)
		})
	}
}

func testRetryBeforeCommit(t *testing.T, outage time.Duration) {
	h, api := replicatedWorker(t)
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", FreeBytes: 8 << 30}}
	})
	api.offline = true
	h.cycle()
	if api.sent.Sample.MemoryStale || api.sent.Retry {
		t.Fatal("first request did not carry fresh capacity")
	}
	// Capacity can disappear even before the sample's age limit expires.
	h.clock.Advance(outage)
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", FreeBytes: 0}}
	})
	api.offline = false
	// The first delivery never reached the queue. Even a non-replayed
	// response carrying a start must not release it against that sample.
	api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	if c := api.last(); !c.Retry || c.Round != 1 {
		t.Fatal("uncommitted retry did not mark old capacity stale")
	}
	if !h.gone(ref1)() {
		t.Fatal("started from a non-replayed retry after losing capacity")
	}
	h.cycle()
	if c := api.last(); c.Retry || c.Round != 2 || c.Sample.Pools[0].FreeBytes != 0 {
		t.Fatal("next inventory did not report the memory loss")
	}
	api.edit = func(r *contract.CheckinReply) {
		h.clock.Advance(time.Minute)
		r.Directives = []contract.Directive{start(ref1)}
	}
	h.cycle()
	if !h.gone(ref1)() {
		t.Fatal("started after the outstanding sample expired")
	}
}

func (p *fakeProber) LaunchRAM(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	return p.Memory(ctx, attempts)
}

type samplingStager struct {
	fakeStager
	sample func()
}

func (s samplingStager) Stage(ctx context.Context, l contract.Launch, dir string) (contract.Staged, error) {
	s.sample()
	return s.fakeStager.Stage(ctx, l, dir)
}

func TestReplicatedStartRAM(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		free                      uint64
		duringSetup, stale, allow bool
	}{
		{name: "at reserve", free: 1 << 30},
		{name: "short by one byte", free: 2<<30 - 1},
		{name: "exact fit", free: 2 << 30, allow: true},
		{name: "lost during setup", free: 2<<30 - 1, duringSetup: true},
		{name: "aged during setup", free: 6 << 30, duringSetup: true, stale: true, allow: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, api := replicatedWorker(t)
				sample := func() {
					h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = tc.free })
					h.w.observe(h.ctx, false)
					if tc.stale {
						h.clock.Advance(time.Minute)
					}
				}
				if tc.duringSetup {
					h.w.cfg.Stager = samplingStager{sample: sample}
				}
				api.edit = func(r *contract.CheckinReply) {
					if !tc.duringSetup {
						sample()
					}
					r.Directives = []contract.Directive{start(ref1)}
				}
				h.cycle()
				api.edit = nil
				synctest.Wait()
				if c := api.sent; c.Retry || c.Sample.MemoryStale || c.Sample.Pools[0].FreeBytes != 6<<30 {
					t.Fatal("expected a fresh round with ample room")
				}
				if tc.allow {
					if h.runner.count() != 1 {
						t.Fatal("refused a reservation that still fits")
					}
					return
				}
				h.cycle()
				r, ok := h.report(ref1)
				if !ok || r.Phase != contract.PhaseRefused || r.Started || r.Cause == nil ||
					r.Cause.Code != contract.CauseMemoryHeadroom || r.Cause.Operation != "launch" || h.runner.count() != 0 {
					t.Fatalf("missing RAM refusal before start: %+v", r)
				}
			})
		})
	}
}

func TestReplicatedIdleStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		api.push(contract.CheckinReply{Period: 5 * time.Second})
		h.cycle()
		h.clock.Advance(2 * time.Second)
		api.push(contract.CheckinReply{Period: time.Second, Directives: []contract.Directive{start(ref1)}})
		// The heartbeat runs independently of the sampler.
		h.w.cycle(h.ctx)
		synctest.Wait()
		if api.sent.Sample.MemoryStale || h.clock.Now().Sub(api.sent.Sample.At) != 2*time.Second || h.w.currentPeriod() != time.Second {
			t.Fatal("expected a valid idle sample followed by a busy period")
		}
		if h.runner.count() != 1 || h.prober.memoryReads != 1 {
			t.Fatalf("idle offer needs one fresh launch reading: starts=%d readings=%d", h.runner.count(), h.prober.memoryReads)
		}
	})
}

func TestReplicatedStopDuringRAMProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		gate := make(chan struct{})
		resume := sync.OnceFunc(func() { close(gate) })
		defer resume()
		api.edit = func(r *contract.CheckinReply) {
			h.prober.gate = gate
			r.Directives = []contract.Directive{start(ref1)}
		}
		h.cycle()
		api.edit = nil
		synctest.Wait()
		if !h.w.mu.TryLock() {
			t.Fatal("RAM probe held the heartbeat lock")
		}
		h.w.mu.Unlock()
		api.push(contract.CheckinReply{Stale: []contract.AttemptRef{ref1}})
		h.w.cycle(h.ctx)
		resume()
		synctest.Wait()
		if h.prober.memoryReads != 1 || h.runner.count() != 0 {
			t.Fatal("released a superseded attempt after its RAM probe")
		}
	})
}

// Exercise the cache's own setup and qualification runners. The supervisor
// is ready but the caller still has to record custody before releasing it.
type admissionRunner struct {
	contract.Runner
	h                  *harness
	dropAt             string
	prepared, released []string
}

func (r *admissionRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	cmd := s.Command[0]
	r.prepared = append(r.prepared, cmd)
	if r.dropAt == cmd {
		// The periodic sampler has not observed the change.
		r.h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 2<<30 - 1 })
	}
	p := newProc(s.Ref, s.Dirs, r.h.ev)
	if s.Record != nil {
		if err := s.Record(p.Custody()); err != nil {
			return nil, err
		}
	}
	r.released = append(r.released, cmd)
	p.exit(contract.Exit{})
	return p, nil
}

func TestReplicatedQualificationRAM(t *testing.T) {
	for _, step := range []string{"setup", "check"} {
		t.Run(step, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, api := replicatedWorker(t)
				runner := &admissionRunner{h: h, dropAt: step}
				h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
				api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
					l.Check, l.CheckOnly = true, true
					l.Variant.Environment = &contract.EnvironmentRecipe{Binary: "check", Files: map[string][]byte{"extension/check": []byte("fixture")}}
					l.Extension = &contract.Extension{Name: "fixture", Digest: strings.Repeat("a", 64), Variants: []contract.ExtensionVariant{{
						Target: l.Variant.Target, Setup: []string{"setup"}, Check: []string{"check"},
						Execution: contract.ExecutionSpec{Main: contract.ExecutionMember{Command: []string{"run"}}},
						Baselines: map[string]contract.ExtensionBaseline{"extension:fixture": {Input: "in", Output: "out", Measure: "exact"}},
					}}}
				})}})
				h.cycle()
				synctest.Wait()
				h.cycle()
				r, ok := h.report(ref1)
				_, verdict := h.api.result()
				if len(runner.prepared) == 0 || runner.prepared[len(runner.prepared)-1] != step ||
					len(runner.released) != len(runner.prepared)-1 || h.prober.memoryReads != len(runner.prepared) ||
					!ok || r.Started || r.Phase != contract.PhaseRefused || r.Cause == nil || r.Cause.Code != contract.CauseMemoryHeadroom || verdict {
					t.Fatalf("missed RAM refusal at %s release: prepared=%v released=%v report=%+v verdict=%t", step, runner.prepared, runner.released, r, verdict)
				}
			})
		})
	}
}

func TestReplicatedRAMDuringCustodySync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		writes := 0
		h.w.syncFile = func(f *os.File) error {
			if f.Name() == recordPath(h.root, ref1)+".tmp" {
				writes++
				if writes == 2 { // suspended supervisor, after the initial grant
					h.prober.set(func(s *contract.Sample) { s.Pools[0].Pressure = true })
				}
			}
			return f.Sync()
		}
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		h.cycle()
		r, ok := h.report(ref1)
		if writes < 2 || !ok || r.Started || r.Phase != contract.PhaseRefused || r.Cause == nil ||
			r.Cause.Code != contract.CauseMemoryHeadroom || h.runner.count() != 0 {
			t.Fatalf("released the supervisor under RAM pressure: %+v", r)
		}
	})
}

func TestReplicatedConcurrentReservations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		// The first tree holds a GiB even without a measured footprint.
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		second := contract.AttemptRef{Job: "other", Attempt: 1}
		api.edit = func(r *contract.CheckinReply) {
			h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 3<<30 - 1 })
			h.w.observe(h.ctx, false)
			r.Directives = []contract.Directive{start(second)}
		}
		h.cycle()
		api.edit = nil
		synctest.Wait()
		h.cycle()
		r, ok := h.report(second)
		if !ok || r.Cause == nil || r.Cause.Code != contract.CauseMemoryHeadroom || h.runner.count() != 1 {
			t.Fatalf("ignored the other reservation: %+v", r)
		}
	})
}

func TestReplicatedIntentOutlastsSample(t *testing.T) {
	h, api := replicatedWorker(t)
	stall := sync.OnceFunc(func() { h.clock.Advance(time.Minute) })
	h.w.syncFile = func(f *os.File) error {
		stall()
		return f.Sync()
	}
	h.cycle()
	if !api.last().Retry {
		t.Fatal("sent fresh capacity after a stalled handoff sync")
	}
	h.cycle()
	if api.last().Retry {
		t.Fatal("stalled handoff poisoned the next sample")
	}
}

func TestReplicatedHandoffIdentity(t *testing.T) {
	h, api := replicatedWorker(t)
	h.cycle()
	h.crash()
	for _, field := range []string{"cluster", "machine", "ledger"} {
		cfg := h.w.cfg
		switch field {
		case "cluster":
			cfg.Cluster = "other"
		case "machine":
			cfg.Node.Host = "other"
		case "ledger":
			if err := os.Remove(filepath.Join(custodyDir(h.root), ledgerName)); err != nil {
				t.Fatal(err)
			}
		}
		w, err := newWorker(cfg)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.start(t.Context()); err == nil {
			t.Fatalf("accepted handoff for a different %s", field)
		}
	}
	if len(api.checkins) != 1 {
		t.Fatal("sent inventory from a mismatched ledger")
	}
}

func TestReplicatedJournalSync(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("Linux rejects fsync on the null device")
	}
	h, api := replicatedWorker(t)
	// The temporary file accepts writes but cannot be synced.
	block := h.w.handoffPath() + ".tmp"
	if err := os.Symlink(os.DevNull, block); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	if len(api.checkins) != 0 {
		t.Fatal("sent handoff without syncing the intent")
	}
	h.cycle()
	h.expectBound(true)
	if err := os.Symlink(os.DevNull, recordPath(h.root, ref1)+".tmp"); err != nil {
		t.Fatal(err)
	}
	api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	if !h.phase(ref1, contract.PhaseRefused)() {
		t.Fatal("allowed staging without syncing launch custody")
	}
}

func TestReplicatedLedgerDuringCheckin(t *testing.T) {
	h, api := replicatedWorker(t)
	path := filepath.Join(custodyDir(h.root), ledgerName)
	api.edit = func(*contract.CheckinReply) {
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
	}
	h.cycle()
	h.expectBound(false)
	api.edit = nil
	h.cycle()
	if len(api.checkins) != 1 {
		t.Fatal("retried a complete inventory after losing its ledger")
	}
	if err := os.WriteFile(path, []byte(h.w.ledger), 0o600); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	h.expectBound(true)
	api.forgot = true
	h.cycle()
	h.cycle()
	if c := api.last(); c.Inventory == nil || c.Round != 3 {
		t.Fatal("refused round did not refresh inventory")
	}
}

func TestReplicatedRebindFailure(t *testing.T) {
	h, api := replicatedWorker(t)
	api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	h.runner.adopt[ref1] = h.runner.proc(0)
	h.crash()
	h.bootReplicated(api)
	block := recordPath(h.root, ref1) + ".tmp"
	if err := os.Mkdir(block, 0o700); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	h.expectBound(false)
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	h.cycle()
	h.expectBound(true)
	recs, err := readRecords(h.root)
	if err != nil || len(recs) != 1 || recs[0].Session != h.w.session || h.runner.count() != 1 {
		t.Fatalf("failed to rebind the running attempt exactly once: %v", err)
	}
}

func TestReplicatedResultAndRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		block := recordPath(h.root, ref1) + ".tmp"
		failWrite := func() {
			if err := os.Mkdir(block, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		retry := func() {
			if err := os.Remove(block); err != nil {
				t.Fatal(err)
			}
			h.clock.Advance(firstPeriod)
			synctest.Wait()
		}
		failWrite()
		h.runner.proc(0).exit(contract.Exit{})
		synctest.Wait()
		if _, ok := api.result(); ok {
			t.Fatal("delivered a result before recording it")
		}
		retry()
		if _, ok := api.result(); !ok {
			t.Fatal("lost the result on retry")
		}
		failWrite()
		api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
		h.cycle()
		synctest.Wait()
		if !h.phase(ref1, contract.PhaseExited)() {
			t.Fatal("released custody before recording it")
		}
		retry()
		if !h.phase(ref1, contract.PhaseReleased)() {
			t.Fatal("lost release on retry")
		}
		api.drop = 1
		h.cycle()
		if h.gone(ref1)() {
			t.Fatal("forgot release before acknowledgement")
		}
		api.edit = func(r *contract.CheckinReply) { r.Binding.Replayed = true }
		h.cycle()
		if !h.gone(ref1)() {
			t.Fatal("missed the replayed release acknowledgement")
		}
	})
}

func TestReplicatedHeartbeatDuringSync(t *testing.T) {
	for _, stage := range []string{"result", "rebind"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, api := replicatedWorker(t)
				api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
				h.cycle()
				synctest.Wait()
				proc := h.runner.proc(0)
				if stage == "rebind" {
					h.runner.adopt[ref1] = proc
					h.crash()
					h.bootReplicated(api)
				}

				entered, resume := make(chan struct{}), make(chan struct{})
				release := sync.OnceFunc(func() { close(resume) })
				defer release()
				path := recordPath(h.root, ref1) + ".tmp"
				block := sync.OnceFunc(func() {
					close(entered)
					<-resume
				})
				h.w.syncFile = func(f *os.File) error {
					if f.Name() == path {
						block()
					}
					return f.Sync()
				}

				if stage == "result" {
					proc.exit(contract.Exit{})
				} else {
					go h.cycle()
				}
				<-entered
				if !h.w.mu.TryLock() {
					t.Fatal("journal sync held the worker lock")
				}
				h.w.mu.Unlock()
				if stage == "rebind" {
					// The exit races the outstanding session write. Neither
					// record may overwrite the other with its old snapshot.
					proc.exit(contract.Exit{})
					h.clock.Advance(firstPeriod)
				}
				synctest.Wait()
				before := len(api.checkins)
				h.cycle()
				if len(api.checkins) != before+1 || len(api.last().Attempts) != 1 {
					t.Fatal("stalled journal prevented a custody heartbeat")
				}
				if _, ok := api.result(); ok {
					t.Fatal("published the exit during a stalled journal write")
				}
				release()
				synctest.Wait()
				h.cycle()
				synctest.Wait()
				recs, err := readRecords(h.root)
				if err != nil || len(recs) != 1 || recs[0].Session != h.w.session || recs[0].Result == nil {
					t.Fatalf("journal lost the session or result after sync: %v", err)
				}
			})
		})
	}
}
