package worker

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/follow"
	"mycelium/v7/internal/launch"
	"mycelium/v7/runtime"
)

// Existing standalone recovery fixtures create records without a running worker.
func writeRecord(root string, rec record) error {
	w := worker{cfg: Config{Node: contract.NodeConfig{StateRoot: root}}}
	return w.writeRecord(rec)
}

const testCluster = "02000000000000000000000000000000"

type roundAPI struct {
	*fakeAPI
	key  ed25519.PublicKey
	term uint64
	// plain answers as a queue without a cluster.
	plain bool
	sent  contract.Checkin
	edit  func(*contract.CheckinReply)
}

func (api *roundAPI) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	api.sent = c
	reply, err := api.fakeAPI.Checkin(ctx, c)
	if err != nil {
		return reply, err
	}
	if !api.plain {
		reply.Binding = &contract.CheckinBinding{
			Cluster: testCluster, Machine: c.Machine, Ledger: c.Ledger,
			Session: c.Session, Round: c.Round, Term: api.term,
		}
	}
	if api.edit != nil {
		api.edit(&reply)
	}
	for _, d := range reply.Directives {
		if d.Launch != nil && d.Launch.PlannedOn.Session == "" {
			d.Launch.PlannedOn = contract.PlanSample{Session: c.Session, Sequence: c.Sample.Sequence}
		}
	}
	return reply, nil
}

// onBothPaths runs one body against a plain queue and a replicated one: what
// protects work on a worker must not depend on which queue it reports to.
func onBothPaths(t *testing.T, body func(*testing.T, *harness, *roundAPI)) {
	t.Helper()
	for _, plain := range []bool{true, false} {
		name := "replicated"
		if plain {
			name = "plain"
		}
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, api := queueWorker(t, plain)
				body(t, h, api)
			})
		})
	}
}

func replicatedWorker(t *testing.T) (*harness, *roundAPI) { return queueWorker(t, false) }

func queueWorker(t *testing.T, plain bool) (*harness, *roundAPI) {
	h := newHarness(t)
	h.stop()
	h.w.wg.Wait()
	h.root = t.TempDir()
	h.api.custodyProofs = true
	// A real offer requires measured RAM in the check-in.
	h.prober.set(func(s *contract.Sample) {
		s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 8 << 30, FreeBytes: 6 << 30, ReserveBytes: 1 << 30}}
	})
	api := &roundAPI{fakeAPI: h.api, term: 4, plain: plain}
	h.bootQueue(api)
	return h, api
}

func (h *harness) bootQueue(api *roundAPI) {
	h.t.Helper()
	cfg := h.config()
	cfg.API = api
	if !api.plain {
		cfg.Cluster, cfg.SealKey = testCluster, api.key
	}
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
			h.bootQueue(api)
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
			h.bootQueue(api)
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
			if api.sent.DeliverySession != third || api.sent.DeliveryNumber == 0 {
				t.Fatal("predecessor's round did not carry the successor's delivery")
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

func TestReplicatedTerminalHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		key, signer, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		api.key, h.w.cfg.SealKey = key, key
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		first := h.w.session
		live := h.runner.proc(0)
		live.mu.Lock()
		live.verified = true
		live.mu.Unlock()
		h.runner.adopt[ref1] = live
		api.drop = 1
		h.cycle()
		pending := api.sent
		if pending.Round != 2 || len(pending.Attempts) != 1 {
			t.Fatal("expected an outstanding inventory after the initial launch")
		}
		// Add an inventory field this binary does not understand. The
		// original canonicalizer still needs it after a restart.
		original := bytes.Replace(pending.Frozen, []byte(`"sample":{`), []byte(`"sample":{"old_reading":7,`), 1)
		pending.Frozen = original
		if err := h.w.saveHandoff(first, &pending); err != nil {
			t.Fatal(err)
		}
		h.crash()
		h.bootQueue(api)
		generation := contract.TerminalGeneration{Cluster: testCluster, Term: api.term, Index: 19, Sequence: 18, Root: [32]byte{9}, Generation: "export-18"}
		sign := func(g contract.TerminalGeneration) *contract.TerminalSeal {
			return &contract.TerminalSeal{TerminalGeneration: g, Signature: ed25519.Sign(signer, g.SigningBytes())}
		}
		old := generation
		old.Term--
		wrong := generation
		wrong.Cluster = "other"
		forged := sign(generation)
		forged.Root[0]++
		for _, bad := range []*contract.TerminalSeal{sign(old), sign(wrong), forged} {
			api.edit = func(r *contract.CheckinReply) { r.Seal = bad }
			h.cycle()
			if h.w.rounds.seal != nil || !api.sent.Retry || !bytes.Equal(api.sent.Frozen, original) {
				t.Fatal("invalid seal switched authority or lost the original wire inventory")
			}
		}
		api.edit = func(r *contract.CheckinReply) {
			r.Seal = sign(generation)
			r.Directives = []contract.Directive{{Ref: ref1, Action: contract.ActKill}}
		}
		h.cycle()
		h.expectBound(false)
		h.crash()
		h.bootQueue(api)
		for _, name := range []string{"", "other"} {
			api.edit = func(r *contract.CheckinReply) { r.Binding.Generation = name }
			h.cycle()
			if h.w.rounds.pending == nil || !bytes.Equal(api.sent.Frozen, original) {
				t.Fatal("a delayed cluster reply or a different export settled the pending round")
			}
		}
		api.edit = func(r *contract.CheckinReply) {
			r.Binding.Generation = generation.Generation
			r.Binding.Replayed = true
			r.Directives = []contract.Directive{start(ref1)}
		}
		h.cycle()
		h.expectBound(false)
		if h.w.rounds.pending != nil || !bytes.Equal(api.sent.Frozen, original) {
			t.Fatal("exported receipt failed to settle the original inventory")
		}
		api.edit = func(r *contract.CheckinReply) { r.Binding.Generation = generation.Generation }
		h.cycle()
		synctest.Wait()
		h.expectBound(true)
		if api.sent.PreviousSession != first || len(api.sent.Attempts) != 1 || !api.sent.Attempts[0].LiveTree || h.runner.count() != 1 {
			t.Fatalf("lost or duplicated the running tree on return: %+v", api.sent.Attempts)
		}
	})
}

type announcedCluster struct {
	*fakeAPI
	profile contract.QueueCluster
}

func (a announcedCluster) QueueCluster(context.Context) (contract.QueueCluster, error) {
	return a.profile, nil
}

// The queue that continues an ended cluster holds this machine under the
// last session that committed. Whether the unconfirmed round was that one or
// not, the running attempt must be adopted under it, once.
func TestQueueMove(t *testing.T) {
	for _, committed := range []bool{true, false} {
		t.Run(fmt.Sprintf("last round committed=%t", committed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				h, api := replicatedWorker(t)
				key, signer, err := ed25519.GenerateKey(rand.Reader)
				if err != nil {
					t.Fatal(err)
				}
				api.key = key
				h.crash()
				h.bootQueue(api)
				if err := pinQueue(h.root, pinnedQueue{QueueCluster: contract.QueueCluster{Cluster: testCluster, SealKey: key}}); err != nil {
					t.Fatal(err)
				}
				api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
				h.cycle()
				synctest.Wait()
				live := h.runner.proc(0)
				live.mu.Lock()
				live.verified = true
				live.mu.Unlock()
				h.runner.adopt[ref1] = live
				h.crash()
				h.bootQueue(api)
				api.drop, api.offline = 1, !committed
				h.cycle()
				api.offline = false
				held := api.session
				if (held == h.w.session) != committed {
					t.Fatal("the lost round committed under the wrong session")
				}
				sign := func(m contract.QueueMove) contract.QueueMove {
					m.Signature = ed25519.Sign(signer, m.SigningBytes())
					return m
				}
				move := sign(contract.QueueMove{Cluster: testCluster, Term: api.term, Queue: "next"})
				old := sign(contract.QueueMove{Cluster: testCluster, Term: api.term - 1, Queue: "next"})
				other := sign(contract.QueueMove{Cluster: "other", Term: api.term, Queue: "next"})
				forged := move
				forged.Queue = "elsewhere"
				for _, bad := range []contract.QueueMoved{{QueueMove: old}, {QueueMove: other}, {QueueMove: forged}, {QueueMove: move, Session: "stranger"}} {
					api.edit = func(r *contract.CheckinReply) { *r = contract.CheckinReply{Moved: &bad} }
					h.cycle()
					if h.w.upgraded || !api.sent.Retry {
						t.Fatalf("moved on %+v", bad)
					}
				}
				api.edit = func(r *contract.CheckinReply) {
					*r = contract.CheckinReply{Moved: &contract.QueueMoved{QueueMove: move, Session: held}}
				}
				h.w.mu.Lock()
				h.w.off = true
				h.w.mu.Unlock()
				h.cycle() // a restart would turn it On; the move is saved for the next start
				if to, err := MovedTo(h.root); h.w.restarting() || to != "next" || err != nil {
					t.Fatalf("switched Off: restarting=%t, moved to %q, %v", h.w.restarting(), to, err)
				}
				h.w.mu.Lock()
				h.w.off = false
				h.w.mu.Unlock()
				if !h.w.restarting() || !h.w.reexec {
					t.Fatal("a launch can still start after the move")
				}
				if pinned, err := PinnedCluster(h.root); !h.w.upgraded || pinned != nil || err != nil {
					t.Fatalf("did not move: %+v %v", pinned, err)
				}
				h.crash()
				api.session = held // the refused rounds never reached a real queue
				h.boot()
				h.cycle()
				synctest.Wait()
				c := h.api.last()
				if c.Round != 0 || c.PreviousSession != held || h.api.session != h.w.session || len(c.Attempts) != 1 || !c.Attempts[0].LiveTree || h.runner.count() != 1 {
					t.Fatalf("lost or duplicated the running tree: %+v", c)
				}
				h.w.cfg.API = announcedCluster{h.api, contract.QueueCluster{Cluster: testCluster, SealKey: key}}
				if err := h.w.pinCluster(h.ctx); err == nil || !strings.Contains(err.Error(), "moved") {
					t.Fatalf("returned to the ended cluster: %v", err)
				}
			})
		})
	}
}

func TestReplicatedReplyBinding(t *testing.T) {
	t.Run("reply consumed once", func(t *testing.T) {
		h, api := replicatedWorker(t)
		h.w.observe(h.ctx, true)
		c, err := h.w.nextCheckin(h.ctx)
		if err != nil {
			t.Fatal(err)
		}
		reply, err := api.Checkin(h.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		// A full sample checks whether to recover builds while the reply
		// confirms that this session is on disk.
		var sample sync.WaitGroup
		sample.Go(func() { h.w.observe(h.ctx, true) })
		err = h.w.confirmRound(c, reply)
		sample.Wait()
		if err != nil || !h.w.saved {
			t.Fatalf("first reply: saved=%t, err=%v", h.w.saved, err)
		}
		if err := h.w.confirmRound(c, reply); err == nil {
			t.Fatal("accepted a duplicate after confirming the round")
		}
	})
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
	h.prober.set(func(s *contract.Sample) {
		s.FreeCPUs = 4
		s.Pools = []contract.Pool{{Name: "ram", FreeBytes: 8 << 30}}
		s.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, RoomBytes: 8 << 30}}
	})
	api.drop = 1
	h.cycle()
	wantRetry := api.last()
	if wantRetry.SetupPermits != 8 {
		t.Fatalf("initial setup window: %d", wantRetry.SetupPermits)
	}
	first := api.sent
	wantRetry.Retry = true
	want := packet(t, wantRetry)
	h.clock.Advance(time.Minute)
	api.edit = func(r *contract.CheckinReply) {
		r.Binding.Replayed = true
		r.Directives = []contract.Directive{start(ref1)}
	}
	h.prober.set(func(s *contract.Sample) { s.Disk[0].RoomBytes = 0 })
	h.cycle()
	if packet(t, api.last()) != want {
		t.Fatal("retry changed the outstanding inventory")
	}
	if first.DeliverySession != h.w.session || api.sent.DeliverySession != first.DeliverySession || api.sent.DeliveryNumber <= first.DeliveryNumber {
		t.Fatal("retry did not carry a fresh delivery from the same worker process")
	}
	h.expectBound(false)
	if !h.gone(ref1)() {
		t.Fatal("acted on a replayed directive")
	}
	api.edit = nil
	api.term++
	h.cycle()
	h.expectBound(true)
	if c := api.last(); c.Round != 2 || c.Sample.At.IsZero() || c.SetupPermits != 1 {
		t.Fatal("receipt did not advance to a fresh sample")
	}
	h.crash()
	h.bootQueue(api)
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
}

// A reply decided seconds after a fresh reading still starts work the
// worker's current reading fits (12-14: 5-18 s check-ins withheld the fleet).
func TestSlowCheckinStarts(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		api.edit = func(r *contract.CheckinReply) {
			h.clock.Advance(18 * time.Second)
			r.Directives = []contract.Directive{start(ref1)}
		}
		h.cycle()
		api.edit = nil
		synctest.Wait()
		if c := api.sent; c.Retry || c.Sample.MemoryStale {
			t.Fatal("expected a fresh round")
		}
		if h.runner.count() != 1 {
			t.Fatal("a slow reply withheld a start that still fits")
		}
	})
}

type samplingStager struct {
	fakeStager
	sample func()
}

func (s samplingStager) Stage(ctx context.Context, l contract.Launch, dir string) (contract.Staged, error) {
	s.sample()
	return s.fakeStager.Stage(ctx, l, dir)
}

func TestStartRAM(t *testing.T) {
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
			onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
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
				select {
				case <-h.w.wake:
				default:
				}
				h.w.observe(h.ctx, true)
				if len(h.w.wake) == 0 && h.phase(ref1, contract.PhaseRefused)() {
					t.Fatal("post-refusal sample did not wake the heartbeat")
				}
				h.w.cycle(h.ctx)
				r, ok := h.report(ref1)
				if !ok || r.Phase != contract.PhaseRefused || r.Started || r.Cause == nil ||
					r.Cause.Code != contract.CauseMemoryHeadroom || r.Cause.Operation != "launch" || h.runner.count() != 0 {
					t.Fatalf("missing RAM refusal before start: %+v", r)
				}
			})
		})
	}
}

func TestIdleStart(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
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
		if h.runner.count() != 1 || h.prober.memoryReads != 0 || api.sent.Sample.Sequence == 0 {
			t.Fatalf("idle offer must use its planned sample: starts=%d readings=%d", h.runner.count(), h.prober.memoryReads)
		}
	})
}

func TestStopDuringRAMProbe(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		gate := make(chan struct{})
		resume := sync.OnceFunc(func() { close(gate) })
		defer resume()
		writes := 0
		h.w.syncFile = func(f *os.File) error {
			if f.Name() == recordPath(h.root, ref1)+".tmp" {
				writes++
				if writes == 2 {
					h.prober.gate = gate
					h.w.observe(h.ctx, false)
				}
			}
			return f.Sync()
		}
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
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
	pressureAt         string
	silentAt           string
	silentIn           string // contact lapses inside the handoff
	lateAt             string // contact lapses before the released launcher begins it
	holdCheck          bool
	check              *fakeProc
	prepared, released []string
}

func (r *admissionRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	cmd := s.Command[0]
	r.prepared = append(r.prepared, cmd)
	p := newProc(s.Ref, s.Dirs, r.h.ev)
	if s.Observe != nil {
		s.Observe(p)
	}
	if r.dropAt == cmd {
		r.h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 2<<30 - 1 })
		r.h.w.observe(r.h.ctx, false)
	}
	if r.pressureAt == cmd {
		r.h.prober.set(func(s *contract.Sample) { s.Pools[0].Pressure = true })
		r.h.w.observe(r.h.ctx, false)
	}
	if r.silentAt == cmd {
		r.h.clock.Advance(contract.MachineLossGrace)
	}
	if record := s.Record; r.silentIn == cmd {
		s.Record = func(c contract.Custody) error {
			r.h.clock.Advance(contract.MachineLossGrace)
			return record(c)
		}
	}
	if err := s.ReleaseSupervisor(p.Custody(), func() error {
		r.released = append(r.released, cmd)
		return nil
	}); err != nil {
		return nil, err
	}
	if r.holdCheck && cmd == "check" {
		r.check = p
	} else if r.lateAt == cmd {
		p.exit(contract.Exit{Code: 125, Cause: &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseContactLost}})
	} else {
		p.exit(contract.Exit{})
	}
	return p, nil
}

func qualificationStart() contract.Directive {
	return start(ref1, func(l *contract.Launch) {
		l.Check, l.CheckOnly = true, true
		l.Variant.Environment = &contract.EnvironmentRecipe{Binary: "check", Files: map[string][]byte{"extension/check": []byte("fixture")}}
		l.Extension = &contract.Extension{Name: "fixture", Digest: strings.Repeat("a", 64), Variants: []contract.ExtensionVariant{{
			Target: l.Variant.Target, Setup: []string{"setup"}, Check: []string{"check"},
			Execution: contract.ExecutionSpec{Main: contract.ExecutionMember{Command: []string{"run"}}},
			Baselines: map[string]contract.ExtensionBaseline{"extension:fixture": {Input: "in", Output: "out", Measure: "exact"}},
		}}}
	})
}

func TestUnifiedCUDARechecksLaunch(t *testing.T) {
	w := &worker{clock: contract.SystemClock{}, attempts: make(map[contract.AttemptRef]*attempt)}
	w.inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
	w.sample.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 120 << 30, FreeBytes: 59 << 30, ReclaimableBytes: 54 << 30, ReserveBytes: 4 << 30}}
	add := func(ref contract.AttemptRef, gb uint64) *attempt {
		d := start(ref)
		d.Launch.Expected["ram"] = gb << 30
		d.Launch.Devices = []string{"cuda:0"}
		a := &attempt{ref: ref, launch: *d.Launch, launchCtx: t.Context()}
		w.attempts[ref] = a
		return a
	}
	a := add(ref1, 44)
	peer := add(contract.AttemptRef{Job: "peer", Attempt: 1}, 8)
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) || !strings.Contains(causeOf(err, "").Reason, "shared CUDA") {
		t.Fatalf("shared launch after loss of immediately free RAM: %v", err)
	}
	w.sample.Pools[0].ReclaimableBytes = 3 << 30
	if err := w.admitStart(a); err != nil {
		t.Fatalf("exact fit including both unobserved commitments: %v", err)
	}
	// The queue counts a running guess for less than its grant once it is
	// measured. What it has used since counts if that is more, and beside
	// production it counts in full.
	w.counts = map[contract.AttemptRef]map[string]uint64{peer.ref: {"ram": 2 << 30}}
	w.sample.Pools[0].ReclaimableBytes = 9 << 30
	if err := w.admitStart(a); err != nil {
		t.Fatalf("beside a guess that uses little: %v", err)
	}
	peer.reading.HighWater = map[string]uint64{"ram": 3 << 30}
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("beside a guess that has grown since: %v", err)
	}
	peer.reading.HighWater = nil
	a.launch.Class = "production"
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("production beside a guess that may still take its grant: %v", err)
	}
	a.launch.Class = "test"
	peer.phase = contract.PhaseExited
	w.sample.Pools[0].ReclaimableBytes = 54 << 30
	if err := w.admitStart(a); err != nil {
		t.Fatalf("solitary launch: %v", err)
	}
}

// dropProber drops file cache as the machine does: all it can at once, which
// may be less than it offered.
type dropProber struct {
	*fakeProber
	keeps uint64
	err   error
	drops atomic.Int32
}

func (p *dropProber) DropCache(context.Context) error {
	p.drops.Add(1)
	if p.err != nil {
		return p.err
	}
	p.set(func(s *contract.Sample) {
		s.Pools = slices.Clone(s.Pools)
		s.Pools[0].ReclaimableBytes -= s.Pools[0].ReleasableBytes - p.keeps
		s.Pools[0].ReleasableBytes = 0
	})
	return p.err
}

func TestSharedCUDALaunchDropsCacheOnlyToStart(t *testing.T) {
	const gib = uint64(1) << 30
	for _, tt := range []struct {
		name         string
		cache, keeps uint64
		waiting      []uint64 // launches, by the RAM they need
		drops        int32
		detail       string // of each refusal; "" starts
		err          error  // of the drop
		says         string // the refusal
	}{
		{"fits only after a drop", 40, 0, []uint64{46}, 1, "", nil, ""},
		{"fits already", 40, 0, []uint64{9}, 0, "", nil, ""},
		{"would not fit anyway", 30, 0, []uint64{46}, 0, contract.ErrLaunchRAM.Cause.DetailCode, nil, ""},
		{"three wait", 40, 0, []uint64{16, 15, 15}, 1, "", nil, ""},
		{"the drop gives less", 40, 30, []uint64{46}, 1, contract.DetailCacheNotFreed, nil, "after the worker dropped file cache"},
		{"the drop fails", 40, 0, []uint64{46}, 1, contract.DetailCacheNotFreed, errors.New("no helper"), "the worker could not drop file cache"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t)
			prober := &dropProber{fakeProber: h.prober, keeps: tt.keeps * gib, err: tt.err}
			h.w.cfg.Prober = &follow.Mover{Prober: prober} // as on a machine whose jobs can move
			h.w.inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
			fill := func() {
				h.prober.set(func(s *contract.Sample) {
					s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 121 * gib, FreeBytes: 72 * gib, ReserveBytes: 4 * gib,
						ReclaimableBytes: 59 * gib, ReleasableBytes: tt.cache * gib}}
				})
				h.w.observe(h.ctx, false)
			}
			fill()
			add := func(job string, gb uint64) *attempt {
				ref := contract.AttemptRef{Job: job, Attempt: 1}
				d := start(ref)
				d.Launch.Expected["ram"], d.Launch.Devices = gb*gib, []string{"cuda:0"}
				a := &attempt{ref: ref, launch: *d.Launch, launchCtx: h.ctx}
				h.w.attempts[ref] = a
				t.Cleanup(func() { delete(h.w.attempts, ref) })
				return a
			}
			var waiting []*attempt
			for i, gb := range tt.waiting {
				waiting = append(waiting, add(fmt.Sprint("waits", i), gb))
			}
			if len(waiting) == 1 {
				h.w.freeRoom(h.ctx, waiting[0])
				if prober.drops.Load() != 0 {
					t.Fatal("dropped cache for a launch that shares its card with nobody")
				}
			}
			add("peer", 0)
			var launches sync.WaitGroup
			for _, a := range waiting {
				launches.Go(func() { h.w.freeRoom(h.ctx, a) })
			}
			launches.Wait()
			for _, a := range waiting {
				if err := h.w.admitStart(a); (err == nil) != (tt.detail == "") || err != nil && causeOf(err, "").DetailCode != tt.detail || err != nil && !strings.Contains(causeOf(err, "").Reason, tt.says) {
					t.Errorf("%s: %v, want refusal %q saying %q", a.ref.Job, err, tt.detail, tt.says)
				}
			}
			if n := prober.drops.Load(); n != tt.drops {
				t.Errorf("%d drops, want %d", n, tt.drops)
			}
			if tt.drops == 0 {
				return
			}
			// Another program reads its files again and fills that room.
			for _, a := range waiting {
				delete(h.w.attempts, a.ref)
			}
			prober.keeps, prober.err = 0, nil
			fill()
			next := add("next", 46) // granted before that drop, and slow to stage
			more := int32(1)
			if tt.detail != "" { // drops don't help now, and the planner is told
				more = 0
				if n := h.w.sample.Pools[0].ReleasableBytes; n != 0 {
					t.Errorf("the planner is still offered %d bytes of cache", n)
				}
			}
			h.w.freeRoom(h.ctx, next)
			if n := prober.drops.Load(); n != tt.drops+more {
				t.Errorf("%d drops once the cache filled up again, want %d", n, tt.drops+more)
			}
			if err := h.w.admitStart(next); (err == nil) != (more == 1) {
				t.Errorf("launch after the cache filled up again: %v", err)
			}
			if more == 0 {
				h.w.noDropsUntil = h.w.clock.Now()
				fill()
				if h.w.freeRoom(h.ctx, next); prober.drops.Load() != tt.drops+1 {
					t.Error("no drop once the wait was over")
				}
			}
		})
	}
}

// serverRunner keeps no GPU server ready.
type serverRunner struct{ *fakeRunner }

func (serverRunner) KeepGPUServer(context.Context, func()) {}

func (serverRunner) GPUServerMissing() time.Time { return time.Unix(1, 0) }

func (r serverRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if s.GPUServer {
		return nil, contract.ErrNoGPUServer
	}
	return r.fakeRunner.Start(ctx, s)
}

// Only small GPU work needs a server. Without one it goes back to the queue
// untried, with a reading that says why.
func TestGPULaunchWithoutAServerIsHandedBack(t *testing.T) {
	for _, tc := range []struct {
		name, class string
		devices     []string
		whole       bool
		starts      bool
	}{
		{"small GPU job", "batch", []string{"cuda:0"}, false, false},
		{"whole GPU", "batch", []string{"cuda:0"}, true, true},
		{"model server", "interactive", []string{"cuda:0"}, false, true},
		{"no GPU", "batch", nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := makeHarness(t)
			inv, _ := h.prober.Inventory(t.Context())
			inv.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", Unified: true}}
			h.prober.inv = &inv
			cfg := h.config()
			cfg.Runner = serverRunner{h.runner}
			h.bootWith(cfg)
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Class, l.Devices, l.WholeDevices = tc.class, tc.devices, tc.whole
			})}})
			h.cycle()
			if tc.starts {
				h.until(h.phase(ref1, contract.PhaseRunning), true)
				return
			}
			h.until(h.phase(ref1, contract.PhaseRefused), true)
			h.cycle()
			report, _ := h.report(ref1)
			if !report.Cause.ReservationSuperseded() || report.Cause.Reason != contract.NoGPUServerDetail || !h.w.sample.Pools[0].NoGPUServer {
				t.Fatalf("handed back as %+v, with pools %+v", report.Cause, h.w.sample.Pools)
			}
		})
	}
}

func TestSharedLaunchChargesPendingInstaller(t *testing.T) {
	w := &worker{clock: contract.SystemClock{}, attempts: make(map[contract.AttemptRef]*attempt)}
	builder := start(contract.AttemptRef{Job: "builder", Attempt: 1})
	builder.Launch.Expected["ram"] = 2 << 30
	w.attempts[builder.Ref] = &attempt{ref: builder.Ref, launch: *builder.Launch, phase: contract.PhasePreparing}
	d := start(ref1)
	d.Launch.InteractiveReserveGB = 12
	d.Launch.Expected["ram"] = 4 << 30
	a := &attempt{ref: ref1, launch: *d.Launch, launchCtx: t.Context()}
	w.attempts[ref1] = a
	w.sample = contract.Sample{Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 << 30, FreeBytes: 18 << 30}}}
	if err := w.admitStart(a); err != nil {
		t.Fatalf("exact fit: %v", err)
	}
	w.sample.Pools[0].FreeBytes -= 1 << 30
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("released job after owner burst: %v", err)
	}
	w.attempts[builder.Ref].cleanupSince = time.Now()
	w.attempts[builder.Ref].letGo = true
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("released job during builder cleanup: %v", err)
	}
	delete(w.attempts, builder.Ref)
	// A canceled background install has no attempt to charge. It keeps
	// its own reservation until both stop and exit have been confirmed.
	killed, exited := make(chan struct{}), make(chan contract.Exit, 1)
	w.buildCleanup = []preparationCleanup{{ram: 2 << 30, pending: &env.BuildCleanupPending{KillReturned: killed, Exited: exited}}}
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) || !strings.Contains(causeOf(err, "").Reason, "reservations") {
		t.Fatalf("ignored background installer cleanup: %v", err)
	}
	w.sample.Pools[0].FreeBytes += 1 << 30
	if err := w.admitStart(a); err != nil {
		t.Fatalf("charged background cleanup twice: %v", err)
	}
	w.sample.Pools[0].FreeBytes -= 1 << 30
	exited <- contract.Exit{Signaled: true}
	if err := w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("released cleanup RAM before stop returned: %v", err)
	}
	close(killed)
	if err := w.admitStart(a); err != nil || len(w.buildCleanup) != 0 {
		t.Fatalf("reservation survived cleanup: %v", err)
	}
}

func TestSharedQualificationRAM(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t)
		h.prober.set(func(s *contract.Sample) {
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}
		})
		runner := &admissionRunner{h: h, dropAt: "check"}
		h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
		d := qualificationStart()
		d.Launch.InteractiveReserveGB = 1
		h.api.push(contract.CheckinReply{Directives: []contract.Directive{d}})
		h.cycle()
		synctest.Wait()
		h.cycle()
		report, ok := h.report(ref1)
		if !ok || !report.Cause.ReservationSuperseded() || len(runner.released) != 1 || runner.released[0] != "setup" {
			t.Fatalf("setup/check did not recheck the shared reserve: released=%v report=%+v", runner.released, report)
		}
	})
}

// Qualification runs on the attempt's own grant, so an OS hold on new starts
// must not repeat its staging and setup.
func TestQualificationPressure(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		runner := &admissionRunner{h: h, pressureAt: "check"}
		h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
		api.push(contract.CheckinReply{Directives: []contract.Directive{qualificationStart()}})
		h.cycle()
		synctest.Wait()
		if strings.Join(runner.released, ",") != "setup,check" || h.phase(ref1, contract.PhaseRefused)() {
			t.Fatalf("a held grant waited for the OS warning: %v", runner.released)
		}
	})
}

// The check is a check job's command, so it begins only in contact.
func TestCheckJobOutOfContact(t *testing.T) {
	for _, moved := range []bool{false, true} {
		t.Run(fmt.Sprintf("moved=%t", moved), func(t *testing.T) {
			onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
				runner := &admissionRunner{h: h, silentAt: "check"}
				h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
				api.push(contract.CheckinReply{Directives: []contract.Directive{qualificationStart()}})
				h.cycle()
				synctest.Wait()
				if got := strings.Join(runner.released, ","); got != "setup" {
					t.Fatalf("out of contact the job began %s", got)
				}
				want := "setup,check"
				if moved {
					want = "setup"
					api.push(contract.CheckinReply{Stale: []contract.AttemptRef{ref1}})
				}
				h.cycle()
				synctest.Wait()
				if got := strings.Join(runner.released, ","); got != want {
					t.Fatalf("back in contact the job began %s, want %s", got, want)
				}
			})
		})
	}
}

func TestCheckJobLosesContactInHandoff(t *testing.T) {
	for _, tc := range []struct {
		name     string
		runner   admissionRunner
		released string
	}{
		{"recording setup", admissionRunner{silentIn: "setup"}, ""},
		{"launching setup", admissionRunner{lateAt: "setup"}, "setup"},
		{"recording check", admissionRunner{silentIn: "check"}, "setup"},
		{"launching check", admissionRunner{lateAt: "check"}, "setup,check"},
	} {
		t.Run(tc.name, func(t *testing.T) { testCheckJobLosesContact(t, tc.runner, tc.released) })
	}
}

func testCheckJobLosesContact(t *testing.T, runner admissionRunner, released string) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		runner := runner
		runner.h = h
		h.w.cfg.Envs = env.New(t.TempDir(), nil, &runner)
		api.push(contract.CheckinReply{Directives: []contract.Directive{qualificationStart()}})
		h.cycle()
		synctest.Wait()
		h.cycle()
		r, ok := h.report(ref1)
		if _, verdict := h.api.result(); verdict || !ok || r.Phase != contract.PhaseRefused || r.Cause == nil ||
			r.Cause.Code != contract.CauseContactLost || strings.Join(runner.released, ",") != released {
			t.Fatalf("verdict=%t, began %v, %+v", verdict, runner.released, r)
		}
	})
}

func TestQualificationRAM(t *testing.T) {
	for _, step := range []string{"setup", "check"} {
		t.Run(step, func(t *testing.T) {
			onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
				runner := &admissionRunner{h: h, dropAt: step}
				h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
				api.push(contract.CheckinReply{Directives: []contract.Directive{qualificationStart()}})
				h.cycle()
				synctest.Wait()
				h.cycle()
				r, ok := h.report(ref1)
				_, verdict := h.api.result()
				if len(runner.prepared) == 0 || runner.prepared[len(runner.prepared)-1] != step ||
					len(runner.released) != len(runner.prepared)-1 || h.prober.memoryReads != 1 ||
					!ok || r.Started || r.Phase != contract.PhaseRefused || r.Cause == nil || !r.Cause.ReservationSuperseded() || verdict {
					t.Fatalf("missed RAM refusal at %s release: prepared=%v released=%v report=%+v verdict=%t", step, runner.prepared, runner.released, r, verdict)
				}
			})
		})
	}
}

func TestLaunchPressure(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, _ *roundAPI) {
		checkLaunchPressure(t, h, start(ref1))
	})
}

func TestUnifiedCUDALaunchPressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := makeHarness(t)
		h.prober.inv = &contract.Inventory{
			Kind:        contract.MachineKind{OS: "linux", Arch: "arm64", Platforms: []string{"cpu", "cuda"}},
			LogicalCPUs: 8,
			Devices:     []contract.Device{{ID: "cuda:0", Platform: "cuda", Selector: "0", Unified: true}},
		}
		h.prober.set(func(s *contract.Sample) {
			s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 120 << 30, FreeBytes: 90 << 30, ReserveBytes: 4 << 30}}
		})
		h.boot()
		checkLaunchPressure(t, h, start(ref1, func(l *contract.Launch) {
			l.Devices = []string{"cuda:0"}
			l.Variant.Target.Arch, l.Variant.Target.Platform = "arm64", "cuda"
			l.Variant.Cards = 1
			l.Expected["ram"] = 40 << 30
		}))
	})
}

func checkLaunchPressure(t *testing.T, h *harness, directive contract.Directive) {
	t.Helper()
	h.w.cfg.Stager = samplingStager{sample: func() {
		h.prober.set(func(s *contract.Sample) { s.Pools[0].Pressure = true })
		h.w.observe(h.ctx, false)
	}}
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{directive}})
	h.cycle()
	synctest.Wait()
	if h.runner.count() != 1 || !h.phase(ref1, contract.PhaseRunning)() {
		t.Fatal("an OS hold on new starts discarded a staged attempt that had room")
	}
	if !h.w.checkin().Sample.Pools[0].Pressure {
		t.Fatal("the queue was not told to hold new grants")
	}
}

func TestRAMDuringCustodySync(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		var logged bytes.Buffer
		previous := log.Writer()
		log.SetOutput(&logged)
		defer log.SetOutput(previous)
		writes := 0
		h.w.syncFile = func(f *os.File) error {
			if f.Name() == recordPath(h.root, ref1)+".tmp" {
				writes++
				if writes == 2 { // suspended supervisor, after the initial grant
					h.prober.set(func(s *contract.Sample) { s.Pools[0].Pressure, s.Pools[0].FreeBytes = true, 1<<30 })
					h.w.observe(h.ctx, false)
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
			r.Cause.Code != contract.CauseMemoryHeadroom || !strings.Contains(r.Cause.Reason, "reserve") || h.runner.count() != 0 {
			t.Fatalf("released the supervisor without room: %+v", r)
		}
		if got := logged.String(); !strings.Contains(got, "launch refused: ") || !strings.Contains(got, "free_bytes=1073741824 ") || !strings.Contains(got, " room_bytes=0 pressure=true ") {
			t.Fatalf("refusal lost the reading it was decided on: %s", got)
		}
	})
}

func TestStartDeadlineDuringCustodySync(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		startBy := h.clock.Now().Add(time.Minute)
		writes := 0
		h.w.syncFile = func(f *os.File) error {
			if f.Name() == recordPath(h.root, ref1)+".tmp" {
				writes++
				if writes == 2 {
					h.clock.Advance(2 * time.Minute)
				}
			}
			return f.Sync()
		}
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) { l.StartBy = &startBy })}})
		h.cycle()
		synctest.Wait()
		h.cycle()
		r, ok := h.report(ref1)
		if writes < 2 || !ok || r.Started || r.Phase != contract.PhaseRefused || r.Cause == nil ||
			r.Cause.Code != "start_deadline_exceeded" || h.runner.count() != 0 {
			t.Fatalf("released the supervisor after the owner deadline: %+v", r)
		}
	})
}

// A custody write can outlast the queue's patience after the first contact
// check. The command must not begin, and the check-in loop must stay free to
// upgrade: it takes the lock that write holds.
func TestContactLostDuringCustodySync(t *testing.T) {
	for _, upgrading := range []bool{false, true} {
		t.Run(fmt.Sprintf("upgrading=%t", upgrading), func(t *testing.T) {
			onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
				stalled, resume := make(chan struct{}), make(chan struct{})
				writes := 0
				h.w.syncFile = func(f *os.File) error {
					if f.Name() == recordPath(h.root, ref1)+".tmp" {
						if writes++; writes == 2 {
							close(stalled)
							<-resume
						}
					}
					return f.Sync()
				}
				api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
				h.cycle()
				<-stalled
				lapse := func() {
					h.clock.Advance(contract.MachineLossGrace)
					close(resume)
				}
				if upgrading {
					h.w.cfg.Upgrade = func(context.Context, contract.ReleaseTarget) error { lapse(); return nil }
					api.push(contract.CheckinReply{Release: &contract.ReleaseTarget{Version: "next"}})
					h.cycle()
				} else {
					lapse()
				}
				synctest.Wait()
				h.cycle()
				r, ok := h.report(ref1)
				if h.w.upgraded != upgrading || !ok || r.Phase != contract.PhaseRefused || r.Cause == nil ||
					r.Cause.Code != contract.CauseContactLost || h.runner.count() != 0 {
					t.Fatalf("upgraded=%t, %+v", h.w.upgraded, r)
				}
			})
		})
	}
}

// sleepyRunner runs real processes and sends a sleep notice right after the
// worker's last contact check, before the supervisor is released.
type sleepyRunner struct {
	contract.Runner
	h *harness
}

func (r sleepyRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	record := s.Record
	s.Record = func(c contract.Custody) error {
		err := record(c)
		r.h.w.signal(r.h.ctx, contract.SignalSleepSoon)
		return err
	}
	return r.Runner.Start(ctx, s)
}

func TestSleepNoticeBetweenRecordAndRelease(t *testing.T) {
	for _, plain := range []bool{true, false} {
		t.Run(fmt.Sprintf("plain=%t", plain), func(t *testing.T) {
			h, api := queueWorker(t, plain)
			api.loseSleep = true // otherwise the worker also stops the attempt
			h.w.cfg.Runner = sleepyRunner{runtime.New(runtime.Config{}), h}
			ran := filepath.Join(t.TempDir(), "ran")
			api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.Command = []string{"/bin/sh", "-c", `touch "$0"`, ran}
			})}})
			h.cycle()
			var r contract.AttemptResult
			// No check-in: an answered one would rightly let the command begin.
			h.wait(func() (ok bool) { r, ok = h.api.result(); return ok }, false, func() {})
			if _, err := os.Stat(ran); !os.IsNotExist(err) {
				t.Errorf("the command ran after the sleep notice: %v", err)
			}
			if r.Outcome != contract.OutcomeHostFault || r.Cause == nil || r.Cause.Code != contract.CauseContactLost {
				t.Errorf("result %s, cause %+v", r.Outcome, r.Cause)
			}
		})
	}
}

func TestConcurrentReservations(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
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

// The host free reading already excludes each supervisor's resident pages.
// Supply a footprint only for trees actually passed to the sampler.
type footprintProbe struct {
	contract.Prober
}

func (p footprintProbe) Memory(ctx context.Context, procs []contract.Process) (contract.Sample, error) {
	s, err := p.Prober.Memory(ctx, procs)
	for _, proc := range procs {
		s.Attempts = append(s.Attempts, contract.AttemptReading{
			Ref: proc.Ref(), Footprint: map[string]uint64{"ram": 1 << 26}, Clean: true,
		})
	}
	return s, err
}

func TestExactFit(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
			h.w.cfg.Prober = footprintProbe{h.prober}
			grant := ref1
			trees := uint64(1)
			if concurrent {
				runner := &admissionRunner{h: h, holdCheck: true}
				h.w.cfg.Envs = env.New(t.TempDir(), nil, runner)
				api.push(contract.CheckinReply{Directives: []contract.Directive{qualificationStart()}})
				h.cycle()
				synctest.Wait()
				if runner.check == nil {
					t.Fatal("qualification did not launch")
				}
				defer runner.check.exit(contract.Exit{})
				grant.Job = "peer"
				trees++
			}
			writes := 0
			h.w.syncFile = func(f *os.File) error {
				if f.Name() == recordPath(h.root, grant)+".tmp" {
					writes++
					if writes == 2 {
						h.prober.set(func(s *contract.Sample) {
							s.Pools[0].FreeBytes = 1<<30 + trees*(1<<30-1<<26)
						})
						h.w.observe(h.ctx, false)
					}
				}
				return f.Sync()
			}
			api.push(contract.CheckinReply{Directives: []contract.Directive{start(grant)}})
			h.cycle()
			synctest.Wait()
			s := h.w.sample
			if s.Sequence != api.sent.Sample.Sequence+1 || uint64(len(s.Attempts)) != trees || h.runner.count() != 1 {
				t.Fatalf("double-charged a supervisor or missed its sample (qualification=%t): %+v", concurrent, s)
			}
		})
	}
}

// Deliver the second grant while the peer is still live. A separate
// release-time probe would now be blocked with the peer in its process
// list, and finish only after the peer has given up its reservation.
func TestExitDuringSample(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		peer := h.runner.proc(0)
		second := contract.AttemptRef{Job: "peer", Attempt: 1}
		gate := make(chan struct{})
		api.edit = func(r *contract.CheckinReply) {
			h.prober.gate = gate
			h.prober.set(func(s *contract.Sample) {
				s.Attempts = []contract.AttemptReading{{Ref: ref1, Footprint: map[string]uint64{"ram": 1 << 26}}}
			})
			r.Directives = []contract.Directive{start(second)}
		}
		h.cycle()
		synctest.Wait()
		peer.exit(contract.Exit{})
		synctest.Wait()
		if !h.phase(ref1, contract.PhaseExited)() {
			t.Fatal("peer did not exit during release")
		}
		close(gate)
		synctest.Wait()
		if h.runner.count() != 2 {
			t.Fatalf("release rejected the exited peer's reading: starts=%d memory probes=%d", h.runner.count(), h.prober.memoryReads)
		}
	})
}

// The regular sampler can also finish after a peer exits but before
// delivery. Use the newer sample without charging a retired reservation.
func TestCompletedPeerSample(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		h.w.cfg.Prober = footprintProbe{h.prober}
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		synctest.Wait()
		second := contract.AttemptRef{Job: "peer", Attempt: 1}
		api.edit = func(r *contract.CheckinReply) {
			gate := make(chan struct{})
			h.prober.gate = gate
			h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 2 << 30 })
			go h.w.observe(h.ctx, false)
			synctest.Wait()
			h.runner.proc(0).exit(contract.Exit{})
			synctest.Wait()
			if !h.phase(ref1, contract.PhaseExited)() {
				t.Fatal("peer did not exit while the sampler was blocked")
			}
			close(gate)
			synctest.Wait()
			r.Directives = []contract.Directive{start(second)}
		}
		h.cycle()
		synctest.Wait()
		if len(h.w.sample.Attempts) != 1 || h.runner.count() != 2 {
			t.Fatal("an unmatched reading from the exited peer refused a valid grant")
		}
	})
}

func TestUnpairedSample(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, _ *roundAPI) {
		h.cycle()
		seq := h.w.sample.Sequence
		gate := make(chan struct{})
		h.prober.gate = gate
		go h.w.observe(h.ctx, false)
		synctest.Wait()
		a := h.w.newAttempt(*start(ref1).Launch, record{})
		h.w.attempts[ref1] = a
		var spec contract.ProcessSpec
		defer h.w.trackSupervisor(a, &spec)()
		close(gate)
		synctest.Wait()
		h.w.observe(h.ctx, false)
		if h.w.sample.Sequence != seq {
			t.Fatal("published a probe without the new supervisor's footprint")
		}
		spec.Observe(newProc(ref1, a.dirs, h.ev))
		h.w.observe(h.ctx, false)
		if h.w.sample.Sequence != seq+1 {
			t.Fatal("sampler did not resume after pairing")
		}
	})
}

func TestSampleOrder(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, _ *roundAPI) {
		h.cycle()
		first := h.w.sample.Sequence
		h.w.observe(h.ctx, false)
		h.cycle()
		if first == 0 || h.w.sample.Sequence != first+2 {
			t.Fatal("full and memory samples did not share one sequence")
		}
		// The old grant fits by itself. Only a later sample can invalidate
		// it on account of another reservation, including after a restart.
		l := *start(ref1).Launch
		l.PlannedOn = contract.PlanSample{Session: h.w.session, Sequence: h.w.sample.Sequence}
		a := h.w.newAttempt(l, record{})
		peer := *start(contract.AttemptRef{Job: "peer", Attempt: 1}).Launch
		peer.Expected["ram"] = 6 << 30
		h.w.mu.Lock()
		h.w.attempts[a.ref] = a
		h.w.attempts[peer.Ref] = h.w.newAttempt(peer, record{})
		h.w.mu.Unlock()
		if err := h.w.admitStart(a); err != nil {
			t.Fatal("re-evaluated the planned sample")
		}
		a.launch.PlannedOn.Session = "predecessor"
		if err := h.w.admitStart(a); !errors.Is(err, contract.ErrLaunchRAM) || !strings.Contains(causeOf(err, "").Reason, "reservations") {
			t.Fatal("a successor reused the predecessor's sample sequence")
		}
		h.w.mu.Lock() // the log sender reads the attempts
		delete(h.w.attempts, peer.Ref)
		h.w.buildCleanup = []preparationCleanup{{ram: peer.Expected["ram"], pending: &env.BuildCleanupPending{}}}
		h.w.mu.Unlock()
		a.launch.PlannedOn.Session = h.w.session
		if !errors.Is(h.w.admitStart(a), contract.ErrLaunchRAM) {
			t.Fatal("ignored new installer cleanup on the planned reading")
		}
	})
}

func TestRefusalRefresh(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		flush := make(chan struct{})
		h.api.logGate = flush
		logEntered := make(chan struct{})
		h.api.logEntered = logEntered
		api.edit = func(r *contract.CheckinReply) {
			h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 1 << 30 })
			h.w.observe(h.ctx, false) // no room is left for the grant
			r.Directives = []contract.Directive{start(ref1)}
		}
		h.cycle()
		api.edit = nil
		// The log loop and refusal can contend for the spool mutex.
		// Wait for the actual flush instead of waiting for both to park.
		<-logEntered
		// Hold the refusal log flush while a sample begins. Neither the
		// supervisor wake nor this old probe can satisfy the fresh request.
		select {
		case <-h.w.sampleWake:
		default:
		}
		gate := make(chan struct{})
		h.prober.gate = gate
		h.prober.entered = make(chan struct{}, 1)
		go h.w.observe(h.ctx, false)
		<-h.prober.entered
		close(flush)
		synctest.Wait()
		if len(h.w.sampleWake) == 0 || !h.phase(ref1, contract.PhaseRefused)() {
			t.Fatal("RAM refusal did not request a sample")
		}
		close(gate)
		synctest.Wait()
		h.w.cycle(h.ctx)
		if !api.sent.Sample.MemoryStale {
			t.Fatal("heartbeat advertised pre-refusal capacity")
		}
		before := api.sent.Sample.Sequence
		select {
		case <-h.w.wake:
		default:
		}
		h.prober.set(func(s *contract.Sample) { s.Pools[0].FreeBytes = 6 << 30 })
		h.w.observe(h.ctx, true)
		if len(h.w.wake) == 0 {
			t.Fatal("fresh reading did not wake the heartbeat")
		}
		h.w.cycle(h.ctx)
		r, ok := h.report(ref1)
		if !ok || !r.Cause.ReservationSuperseded() || r.RefusedSequence != before || api.sent.Sample.MemoryStale || api.sent.Sample.Sequence <= before {
			t.Fatalf("missing refreshed reservation refusal: %+v", api.sent)
		}
	})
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

func TestRebindFailure(t *testing.T) {
	onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
		api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
		h.cycle()
		h.until(h.phase(ref1, contract.PhaseRunning), false)
		h.runner.adopt[ref1] = h.runner.proc(0)
		h.crash()
		h.bootQueue(api)
		block := recordPath(h.root, ref1) + ".tmp"
		if err := os.Mkdir(block, 0o700); err != nil {
			t.Fatal(err)
		}
		h.cycle()
		h.expectBound(api.plain) // a full disk must not keep releases from a plain worker
		if err := os.Remove(block); err != nil {
			t.Fatal(err)
		}
		h.cycle()
		h.expectBound(true)
		recs, err := readRecords(h.root)
		if err != nil || len(recs) != 1 || recs[0].Session != h.w.session || h.runner.count() != 1 {
			t.Fatalf("failed to rebind the running attempt exactly once: %v", err)
		}
	})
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

func TestHeartbeatDuringSync(t *testing.T) {
	for _, stage := range []string{"result", "rebind"} {
		t.Run(stage, func(t *testing.T) {
			onBothPaths(t, func(t *testing.T, h *harness, api *roundAPI) {
				api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1)}})
				h.cycle()
				synctest.Wait()
				proc := h.runner.proc(0)
				if stage == "rebind" {
					h.runner.adopt[ref1] = proc
					h.crash()
					h.bootQueue(api)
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

func TestReplicatedStagedStart(t *testing.T) {
	t.Run("pin resolves one registered bundle", func(t *testing.T) {
		lock := []byte("version = 1")
		recipe := contract.EnvironmentRecipe{LockFile: "dir/uv.lock"}
		pin := launchPin{header: launch.Header{Launch: contract.Launch{
			Extension: &contract.Extension{Files: map[string][]byte{"dir/uv.lock": lock}},
			Variant:   contract.Variant{Environment: &recipe, SidecarEnvironments: []contract.EnvironmentRecipe{recipe}},
		}}}
		l := pin.materialize(contract.Launch{})
		if !bytes.Equal(l.Variant.Environment.Files["uv.lock"], lock) || !bytes.Equal(l.Variant.SidecarEnvironments[0].Files["uv.lock"], lock) ||
			recipe.Files != nil || pin.header.Launch.Variant.SidecarEnvironments[0].Files != nil {
			t.Fatal("missing lock or mutated pin")
		}
	})
	t.Run("recover verified partial and retire payload", func(t *testing.T) {
		h, _ := replicatedWorker(t)
		w := h.w
		desc := launch.Header{Machine: w.cfg.Node.Host, Session: w.session, Ledger: w.ledger, Launch: *start(ref1).Launch}
		version, header, err := desc.Encode()
		if err != nil {
			t.Fatal(err)
		}
		path, _ := pinPath(h.root, version)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path+".partial", header, 0400); err != nil {
			t.Fatal(err)
		}
		pin, err := w.downloadLaunch(h.ctx, path, version)
		if err != nil || !pin.current() {
			t.Fatalf("failed to recover before rename: %v", err)
		}
		c := contract.Checkin{Staged: []contract.LaunchVersion{version}}
		for _, bad := range []string{"inline", "digest", "ordinal", "missing"} {
			w.launches.pins = []launchPin{pin}
			d := start(ref1)
			d.Permit = &contract.LaunchPermit{Digest: version.Digest}
			switch bad {
			case "inline":
				d.Permit = nil
			case "digest":
				d.Permit.Digest = "other"
			case "ordinal":
				d.Permit.Ordinal = 1
			case "missing":
				if err := os.Rename(pin.path, pin.path+".hidden"); err != nil {
					t.Fatal(err)
				}
			}
			reply := contract.CheckinReply{Offers: c.Staged, Directives: []contract.Directive{d}}
			w.resolveLaunches(c, &reply)
			if reply.Directives[0].Launch != nil {
				t.Fatalf("%s pin authorized a launch", bad)
			}
		}
		if err := os.Rename(pin.path+".hidden", pin.path); err != nil {
			t.Fatal(err)
		}
		private := record{Ref: ref1, Session: w.session, Pin: &version, Launch: desc.Launch, PrivateData: true}
		name, _ := attemptName(ref1)
		private.Dirs = attemptDirs(h.root, name)
		privateLaunch(&private.Launch)
		if err := w.writeRecord(private); err != nil {
			t.Fatal(err)
		}
		records, err := readRecords(h.root)
		if err != nil || len(records) != 1 || !records[0].Launch.NoRetainedData ||
			records[0].Launch.WorkerData != contract.WorkerDataEphemeral || records[0].Launch.CacheOnly || records[0].Launch.RetainEnvironment {
			t.Fatalf("lost installed retention policy on pinned restart: %v", err)
		}
		if err := w.writeRecord(record{Ref: ref1, Session: w.session, Pin: &version, Released: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("retained launch after release")
		}
	})
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		desc := launch.Header{Machine: h.w.cfg.Node.Host, Session: h.w.session, Ledger: h.w.ledger, Launch: *start(ref1).Launch}
		input := contract.FileRef{SHA256: strings.Repeat("1", 64), SizeBytes: 1}
		pad := strings.Repeat("segment/", 1024)
		name := func(i int) string { return fmt.Sprintf("input/%04d/%sdata", i, pad) }
		for i := range 4096 {
			path := name(i)
			if err := desc.Files[launch.Shared].Add(int64(len(path)), sha256.Sum256([]byte(path)), input); err != nil {
				t.Fatal(err)
			}
		}
		version, header, err := desc.Encode()
		if err != nil || version.Bytes < 32<<20 {
			t.Fatalf("short description: %+v %v", version, err)
		}
		source, err := os.CreateTemp(t.TempDir(), "description")
		if err != nil {
			t.Fatal(err)
		}
		defer source.Close()
		if _, err := source.Write(header); err != nil {
			t.Fatal(err)
		}
		for i := range 4096 {
			if err := launch.WriteFile(source, name(i), input); err != nil {
				t.Fatal(err)
			}
		}
		const rate = 100_000_000 / 8
		tick := make(chan struct{})
		var starts []int64
		h.w.cfg.FetchLaunch = func(ctx context.Context, req contract.LaunchRequest, dst io.Writer) error {
			want, offset := req.Version, req.Offset
			if want != version {
				return launch.ErrInvalid
			}
			starts = append(starts, offset)
			for offset < want.Bytes {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-tick:
				}
				size := min(int64(rate), version.Bytes-offset)
				n, err := io.Copy(dst, io.NewSectionReader(source, offset, size))
				if err != nil {
					return err
				}
				offset += n
				if offset == rate {
					return io.ErrUnexpectedEOF
				}
			}
			return nil
		}
		offer := contract.CheckinReply{Offers: []contract.LaunchVersion{version}, Period: firstPeriod}
		h.api.push(offer, offer, offer)
		h.cycle()
		for round := 1; round <= 3; round++ {
			synctest.Wait()
			if c := api.last(); c.Round != uint64(round) || c.Retry || c.Sample.MemoryStale || len(c.Staged)+len(c.Attempts) != 0 || h.runner.count() != 0 {
				t.Fatalf("bulk transfer affected round %d", round)
			}
			h.clock.Advance(firstPeriod)
			tick <- struct{}{}
			synctest.Wait()
			if round < 3 {
				h.cycle()
			}
		}
		if len(starts) != 2 || starts[0] != 0 || starts[1] != rate {
			t.Fatalf("download offsets: %v", starts)
		}
		authorized := contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActStart, Permit: &contract.LaunchPermit{Digest: version.Digest}}}}
		h.api.push(authorized)
		api.drop = 1
		h.cycle()
		if c := api.last(); len(c.Staged) != 1 || c.Staged[0] != version || len(c.Attempts) != 0 {
			t.Fatal("fresh inventory did not include the verified pin")
		}
		api.edit = func(r *contract.CheckinReply) { r.Binding.Replayed = true }
		h.cycle()
		if !api.last().Retry || h.runner.count() != 0 {
			t.Fatal("lost authorization replayed a start")
		}
		api.edit = nil
		h.api.push(authorized)
		h.cycle()
		synctest.Wait()
		if h.runner.count() != 1 || api.last().Retry || api.last().Round != 5 {
			t.Fatalf("launches %d, round %d", h.runner.count(), api.last().Round)
		}
		journal, err := os.Stat(recordPath(h.root, ref1))
		if err != nil || journal.Size() > contract.ControlBytes {
			t.Fatalf("launch journal: %v %v", journal, err)
		}
		h.runner.adopt[ref1] = h.runner.proc(0)
		h.crash()
		h.bootQueue(api)
		h.cycle()
		synctest.Wait()
		if h.runner.count() != 1 || len(api.last().Attempts) != 1 || api.last().Attempts[0].Ref != ref1 || api.last().Attempts[0].Phase != contract.PhaseRunning {
			t.Fatal("restart lost custody or ran another command")
		}
		t.Logf("bytes %d, 100 Mbit/s, interrupted at %d, one launch and %d-byte journal", version.Bytes, starts[1], journal.Size())
	})
}

type cachedStager struct {
	contract.Stager
	keys []string
}

func (s cachedStager) Cached() []string { return s.keys }

func TestReplicatedBulkyEvidence(t *testing.T) {
	t.Run("changing build and command clocks", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			h, api := replicatedWorker(t)
			keys := make([]string, 1024)
			for i := range keys {
				keys[i] = fmt.Sprintf("files/%064x", i)
			}
			h.w.cfg.Stager = cachedStager{h.w.cfg.Stager, keys}
			ctx, cancel := context.WithCancelCause(h.ctx)
			defer cancel(nil)
			began := h.clock.Now()
			a := h.w.newAttempt(*start(ref1).Launch, record{})
			defer a.cancel()
			a.phase, a.mainAt = contract.PhaseRunning, &began
			h.w.attempts[ref1] = a
			h.w.preparations = map[string]*preparation{"build": &preparation{key: "build", id: "active", started: began, ctx: ctx, cancel: cancel, running: true}}
			var uploads int
			h.w.cfg.PublishEvidence = func(_ context.Context, data []byte) (contract.WorkerVersion, error) {
				uploads++
				return contract.VersionOf(data), nil
			}
			var complete int
			for i := range 12 {
				h.api.push(contract.CheckinReply{Needed: map[string]string{"build": "production"}})
				h.clock.Advance(time.Second)
				h.cycle()
				synctest.Wait()
				c := api.last()
				if c.Incomplete {
					continue
				}
				if c.Evidence == nil || !c.LedgerComplete || c.Round != uint64(i+1) {
					t.Fatal("incomplete custody binding")
				}
				if err := c.AttachEvidence(h.w.rounds.evidence); err != nil {
					t.Fatal(err)
				}
				elapsed := c.Environments["build"].BuildElapsed
				if len(c.Attempts) != 1 || c.Attempts[0].RunBeforeReport != time.Second {
					t.Fatal("lost command age at first report")
				}
				if len(c.Cached) != len(keys) || elapsed == nil || *elapsed != h.clock.Now().Sub(began) {
					t.Fatal("heartbeat carried stale evidence")
				}
				complete++
			}
			if complete < 10 || uploads > 2 {
				t.Fatalf("complete rounds=%d uploads=%d", complete, uploads)
			}
			t.Logf("%d complete rounds, %d uploads over 12 changing samples", complete, uploads)
		})
	})
	t.Run("cleanup and application progress", func(t *testing.T) {
		c := contract.Checkin{Machine: "worker", Session: "session", Ledger: "ledger"}
		var version contract.WorkerVersion
		for i := 1; i <= 2; i++ {
			round := c
			round.Environments = map[string]contract.EnvironmentPreparation{"a": {State: contract.EnvironmentBuilding, CleanupElapsed: time.Duration(i) * time.Second}}
			round.Attempts = []contract.AttemptReport{{Ref: contract.AttemptRef{Job: "run", Attempt: 1}, ApplicationProgress: &contract.ProgressReport{Completed: float64(i), AgeSeconds: float64(3 - i)}}}
			bulk := round.DetachEvidence()
			raw, err := json.Marshal(bulk)
			if err != nil {
				t.Fatal(err)
			}
			if i == 2 && version != contract.VersionOf(raw) {
				t.Fatal("volatile progress invalidated the inventory")
			}
			version = contract.VersionOf(raw)
			invalid := round
			invalid.Progress = []contract.AttemptProgress{{Index: 1}}
			if invalid.AttachEvidence(bulk) == nil {
				t.Fatal("invalid progress index")
			}
			if err := round.AttachEvidence(bulk); err != nil {
				t.Fatal(err)
			}
			if round.Environments["a"].CleanupElapsed != time.Duration(i)*time.Second || round.Attempts[0].ApplicationProgress.Completed != float64(i) {
				t.Fatal("lost fresh readings")
			}
		}
	})
	synctest.Test(t, func(t *testing.T) {
		h, api := replicatedWorker(t)
		h.w.inventory.ToolsAsked = []string{strings.Repeat("tool", 20000)}
		allow := make(chan struct{})
		var uploaded []byte
		h.w.cfg.PublishEvidence = func(ctx context.Context, data []byte) (contract.WorkerVersion, error) {
			select {
			case <-allow:
				uploaded = data
				return contract.VersionOf(data), nil
			case <-ctx.Done():
				return contract.WorkerVersion{}, ctx.Err()
			}
		}
		for i := 1; i <= 2; i++ {
			h.cycle()
			c := api.last()
			// Only the evidence is in flight: the sample stays current.
			if !c.Incomplete || c.LedgerComplete || c.Sample.MemoryStale || c.Round != uint64(i) || c.Evidence != nil ||
				len(c.Frozen)+contract.ControlFraming > contract.ControlBytes {
				t.Fatalf("unsafe partial report in round %d", i)
			}
			h.clock.Advance(firstPeriod)
		}
		close(allow)
		synctest.Wait()
		api.drop = 1
		h.cycle()
		c := api.last()
		if c.Incomplete || !c.LedgerComplete || c.Sample.MemoryStale || c.Evidence == nil || *c.Evidence != contract.VersionOf(uploaded) ||
			len(uploaded) < contract.ControlBytes || len(c.Frozen)+contract.ControlFraming > contract.ControlBytes {
			t.Fatal("fresh check-in failed to use the exact committed version")
		}
		h.crash()
		h.bootQueue(api)
		api.edit = func(reply *contract.CheckinReply) { reply.Binding.Replayed = true }
		h.cycle()
		if !api.last().Retry || !bytes.Equal(c.Frozen, api.last().Frozen) {
			t.Fatal("restart lost the pending evidence version")
		}
		api.edit = nil
		details := contract.WorkerDetails{Machine: h.w.cfg.Node.Host, Session: h.w.session, Ledger: h.w.ledger,
			DiskNeed: map[string]uint64{strings.Repeat("v", 80000): 1}, Tools: []string{"job-tool"}}
		data, err := json.Marshal(details)
		if err != nil {
			t.Fatal(err)
		}
		version := contract.VersionOf(data)
		h.w.cfg.FetchDetails = func(ctx context.Context, v contract.WorkerVersion, dst io.Writer) error {
			_, err := dst.Write(data)
			return err
		}
		reply := contract.CheckinReply{Details: &version, Tools: []string{"preflight-tool"}}
		h.api.push(reply, reply)
		h.cycle()
		synctest.Wait()
		if len(h.w.diskNeed) != 0 {
			t.Fatal("used details on the downloading round")
		}
		h.cycle()
		if h.w.diskNeed[strings.Repeat("v", 80000)] != 1 {
			t.Fatal("lost verified volume request")
		}
		synctest.Wait()
		if got := strings.Join(h.w.inventory.ToolsAsked, ","); got != "job-tool,preflight-tool" {
			t.Fatalf("lost tool request while attaching worker details: %s", got)
		}
	})
}

func TestDeclinedLaunchPinReclaimedWhenOfferWithdrawn(t *testing.T) {
	h, _ := replicatedWorker(t)
	w := h.w
	d := start(ref1)
	desc := launch.Header{Machine: w.cfg.Node.Host, Session: w.session, Ledger: w.ledger, Launch: *d.Launch}
	version, raw, err := desc.Encode()
	if err != nil {
		t.Fatal(err)
	}
	path, ok := pinPath(h.root, version)
	if !ok {
		t.Fatal("invalid pin path")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0400); err != nil {
		t.Fatal(err)
	}
	pin, err := readPin(path, version)
	if err != nil {
		t.Fatal(err)
	}
	w.launches.pins = []launchPin{pin}
	expired := w.clock.Now().Add(-time.Second)
	d.Permit = &contract.LaunchPermit{Digest: version.Digest, StartBy: &expired}
	c := contract.Checkin{Staged: w.stagedVersions()}
	reply := contract.CheckinReply{Offers: c.Staged, Directives: []contract.Directive{d}}
	w.resolveLaunches(c, &reply)
	if reply.Directives[0].Launch == nil {
		t.Fatal("fixture did not resolve the launch pin")
	}
	w.apply(reply)
	if len(w.attempts) != 0 {
		t.Fatal("the expired launch started")
	}
	c.Staged = w.stagedVersions()
	w.resolveLaunches(c, &contract.CheckinReply{})
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("withdrawn launch pin remains: %v", err)
	}
}

func TestRepeatedPermitKeepsPinOwnedByAttempt(t *testing.T) {
	root := t.TempDir()
	w := &worker{
		cfg:      Config{Node: contract.NodeConfig{Host: "worker", StateRoot: root}},
		ctx:      t.Context(),
		session:  "session",
		ledger:   "ledger",
		attempts: map[contract.AttemptRef]*attempt{},
	}
	d := start(ref1)
	desc := launch.Header{Machine: w.cfg.Node.Host, Session: w.session, Ledger: w.ledger, Launch: *d.Launch}
	version, raw, err := desc.Encode()
	if err != nil {
		t.Fatal(err)
	}
	path, _ := pinPath(root, version)
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0400); err != nil {
		t.Fatal(err)
	}
	rec := record{Ref: ref1, Session: w.session, Pin: &version, Launch: desc.Launch}
	name, _ := attemptName(ref1)
	rec.Dirs = attemptDirs(root, name)
	if err := os.MkdirAll(custodyDir(root), 0700); err != nil {
		t.Fatal(err)
	}
	if err := w.writeRecord(rec); err != nil {
		t.Fatal(err)
	}

	// Exercise a pin present in both staging and custody when a repeated
	// permit arrives. Losing the offer must leave the journal readable.
	w.resolveLaunches(contract.Checkin{}, &contract.CheckinReply{Offers: []contract.LaunchVersion{version}})
	w.wg.Wait()
	c := contract.Checkin{Staged: w.stagedVersions()}
	if len(c.Staged) != 1 {
		t.Fatalf("offer did not stage the pin: %v", c.Staged)
	}
	w.attempts[ref1] = &attempt{ref: ref1, rec: rec}
	d.Permit = &contract.LaunchPermit{Digest: version.Digest}
	reply := contract.CheckinReply{Directives: []contract.Directive{d}}
	w.resolveLaunches(c, &reply)
	if reply.Directives[0].Launch == nil {
		t.Fatal("repeated permit did not resolve")
	}
	w.apply(reply)
	c.Staged = w.stagedVersions()
	w.resolveLaunches(c, &contract.CheckinReply{})

	if _, err := readRecords(root); err != nil {
		t.Fatalf("attempt lost its verified launch on recovery: %v", err)
	}
}
