package worker

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

// link is one worker's network path to a real queue.
type link struct {
	contract.WorkerAPI
	cut       atomic.Bool // requests don't arrive
	loseStart bool        // the first reply with a start is lost on its way back
	lost      bool        // that happened
	loseSleep bool        // the notice is applied but its reply is lost
	holdSleep bool        // the notice stays in the network, unanswered
	inFlight  func()      // runs while a sleep notice is being applied
	notice    *contract.SleepNotice
	older     *contract.Checkin // the newest check-in from before the worker held an attempt
}

func (l *link) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	if l.cut.Load() {
		return contract.CheckinReply{}, errOffline
	}
	if len(c.Attempts) == 0 {
		l.older = &c
	}
	r, err := l.WorkerAPI.Checkin(ctx, c)
	if l.loseStart && slices.ContainsFunc(r.Directives, func(d contract.Directive) bool { return d.Action == contract.ActStart }) {
		l.loseStart, l.lost = false, true
		return contract.CheckinReply{}, errOffline
	}
	return r, err
}

func (l *link) Sleep(ctx context.Context, n contract.SleepNotice) error {
	l.notice = &n
	if l.holdSleep {
		return errOffline
	}
	err := l.WorkerAPI.Sleep(ctx, n)
	if l.inFlight != nil {
		l.inFlight()
	}
	if l.loseSleep {
		return errOffline
	}
	return err
}

func (l *link) Complete(ctx context.Context, r contract.AttemptResult) error {
	if l.cut.Load() {
		return errOffline
	}
	return l.WorkerAPI.Complete(ctx, r)
}

func (l *link) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	if l.cut.Load() {
		return errOffline
	}
	return l.WorkerAPI.AppendLogs(ctx, b)
}

// heldStager keeps a launch in setup until the test lets it go.
type heldStager struct {
	fakeStager
	entered, leave chan struct{}
}

func (s heldStager) Stage(ctx context.Context, l contract.Launch, d string) (contract.Staged, error) {
	s.entered <- struct{}{}
	select {
	case <-s.leave:
	case <-ctx.Done():
		return contract.Staged{}, ctx.Err()
	}
	return s.fakeStager.Stage(ctx, l, d)
}

// contactQueue is what these tests need of the plain and replicated queues.
type contactQueue interface {
	contract.WorkerAPI
	Tick(context.Context) error
	Submit(context.Context, contract.SubmitRequest) (contract.Job, error)
	Job(context.Context, string) (contract.Job, error)
	SetHostOff(context.Context, contract.HostOff) (contract.HostState, error)
}

func openContactQueue(t *testing.T, clock contract.Clock, replicated bool) (contactQueue, func(*Config)) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := core.Config{Clock: clock, Planner: plan.New(), Variants: env.Variants, Register: env.Register,
		LegacyFingerprint: func(contract.Spec) string { return "" }}
	if !replicated {
		cfg.DB = filepath.Join(t.TempDir(), "queue.db")
		q, err := core.Open(cfg)
		must(err)
		t.Cleanup(func() { q.Close() })
		return q, func(*Config) {}
	}
	ctx, dir, cluster := t.Context(), t.TempDir(), [16]byte{42}
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
	seed, err := paged.Open(dir, cluster, limits)
	must(err)
	must(seed.Update(ctx, seed.Current(), paged.Position{Index: 1, Term: 1}, func(*paged.Batch) error { return nil }))
	root := seed.Current()
	must(seed.RetireWriter(ctx, root))
	must(seed.Close())
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(err)
	profile := contract.QueueCluster{Cluster: hex.EncodeToString(cluster[:]), SealKey: pub}
	generation := contract.TerminalGeneration{Cluster: profile.Cluster, Generation: "contact", Term: root.Term, Index: root.Index, Sequence: root.Sequence, Root: root.Digest}
	seal := contract.TerminalSeal{TerminalGeneration: generation, Signature: ed25519.Sign(key, generation.SigningBytes())}
	m, data, err := core.OpenReturnedMember(context.Background(), store.ReplicaID{Member: 1}, root, seal, profile, dir, t.TempDir(), limits, cfg, api.Alerts,
		func(command.Op, []byte, command.Facts, func(string, any) (bool, error)) (string, any, json.RawMessage, error) {
			return "", nil, nil, nil
		})
	must(err)
	t.Cleanup(func() { m.Close(); data.Close() })
	m.StartServing()
	return m, func(c *Config) {
		c.Cluster, c.SealKey = profile.Cluster, pub
		c.FetchLaunch, c.PublishEvidence, c.FetchDetails = m.FetchLaunch, m.PublishEvidence, m.FetchDetails
		c.FetchDemand, c.ConfirmDemand = m.FetchDemand, m.ConfirmDemand
	}
}

// Every way to lose the network around a start order. In each the job must run
// once: on the machine that is still connected, or on the returning one if the
// queue never gave the job away.
func TestCutAroundAStartRunsTheCommandOnce(t *testing.T) {
	for _, replicated := range []bool{false, true} {
		for _, cut := range []string{"start lost, worker silent", "start lost, worker returns", "in setup", "in setup, back before anyone else can run it", "ready to begin",
			"start lost, machine turned off", "an older check-in arrives late", "an older check-in arrives late, machine turned off",
			"asleep, the notice's reply is lost", "asleep, setup ends with the notice in flight", "asleep, the notice arrives after waking"} {
			t.Run(fmt.Sprintf("replicated=%t/%s", replicated, cut), func(t *testing.T) {
				t.Parallel()
				clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
				q, configure := openContactQueue(t, clock, replicated)
				held := heldStager{entered: make(chan struct{}, 8), leave: make(chan struct{})}
				node := func(host string) (*harness, *link) {
					h := makeHarness(t)
					h.clock, h.prober.clock = clock, clock
					h.prober.set(func(s *contract.Sample) {
						s.FreeCPUs = 8
						s.Pools = []contract.Pool{{Name: "ram", CapacityBytes: 16 << 30, FreeBytes: 12 << 30}}
					})
					l := &link{WorkerAPI: q}
					cfg := h.config()
					cfg.Node.Host, cfg.API = host, l
					if host == "a" {
						cfg.Stager = held
					}
					configure(&cfg)
					h.bootWith(cfg)
					return h, l
				}
				ran := func(h *harness) (n int) {
					for _, e := range h.ev.all() {
						if e == "start" {
							n++
						}
					}
					return n
				}
				a, net := node("a")
				nodes := []*harness{a}
				step := func() {
					t.Helper()
					clock.Advance(contract.IdlePeriod)
					if err := q.Tick(t.Context()); err != nil {
						t.Fatal(err)
					}
					for _, h := range nodes {
						h.cycle()
					}
					time.Sleep(time.Millisecond)
				}
				until := func(what string, cond func() bool) {
					t.Helper()
					for range 300 {
						if cond() {
							return
						}
						step()
					}
					t.Fatalf("never saw %s", what)
				}
				for range 5 {
					step()
				}
				j, err := q.Submit(t.Context(), contract.SubmitRequest{Spec: contract.Spec{Name: "once", Project: "p", Run: contract.RunSpec{Command: []string{"true"}}}})
				if err != nil {
					t.Fatal(err)
				}
				lost := strings.HasPrefix(cut, "start lost")
				net.loseStart = lost
				until("the start order", func() bool { return net.lost || len(held.entered) > 0 })
				if cut != "in setup, back before anyone else can run it" {
					b, _ := node("b")
					nodes = append(nodes, b)
				}
				if cut == "ready to begin" {
					// Setup ends out of contact, so the command waits at its start.
					clock.Advance(contract.MachineLossGrace)
					close(held.leave)
				}
				late, sleeps := strings.HasPrefix(cut, "an older"), strings.HasPrefix(cut, "asleep")
				net.cut.Store(cut != "start lost, worker returns" && cut != "start lost, machine turned off" && !late && !sleeps)
				if late {
					step() // the queue has heard that the worker holds it
				}
				if strings.HasSuffix(cut, "turned off") {
					if _, err := q.SetHostOff(t.Context(), contract.HostOff{Machine: "a", Off: true}); err != nil {
						t.Fatal(err)
					}
				}
				if late {
					close(held.leave)
					until("the command on a", func() bool { return ran(a) == 1 || strings.HasSuffix(cut, "turned off") && ran(nodes[1]) == 1 })
					_, err := q.Checkin(t.Context(), *net.older)
					t.Logf("the queue answered the older check-in with %v", err)
				}
				finish := func() {
					close(held.leave)
					time.Sleep(20 * time.Millisecond) // the command would begin here
				}
				switch cut {
				case "asleep, the notice's reply is lost":
					net.loseSleep = true
					a.w.signal(t.Context(), contract.SignalSleepSoon)
					finish()
				case "asleep, setup ends with the notice in flight":
					net.inFlight = finish
					a.w.signal(t.Context(), contract.SignalSleepSoon)
					a.w.signal(t.Context(), contract.SignalWoke)
				case "asleep, the notice arrives after waking":
					net.holdSleep = true
					a.w.signal(t.Context(), contract.SignalSleepSoon)
					finish()
					if ran(a) != 0 {
						t.Fatal("the command began after the notice was sent")
					}
					until("the command on a", func() bool { return ran(a) == 1 })
					if err := q.Sleep(t.Context(), *net.notice); !errors.Is(err, contract.ErrStale) {
						t.Errorf("the queue answered the late notice with %v", err)
					}
				}
				if len(nodes) == 2 && net.cut.Load() {
					until("the command on b", func() bool { return ran(nodes[1]) == 1 })
				} else if net.cut.Load() {
					for range 40 {
						step()
					}
				}
				if cut != "ready to begin" && !late && !sleeps {
					close(held.leave)
				}
				for range 20 {
					step()
				}
				net.cut.Store(false)
				total := func() (n int) {
					for _, h := range nodes {
						n += ran(h)
					}
					return n
				}
				until("the command", func() bool { return total() > 0 })
				for range 40 {
					step()
				}
				got, err := q.Job(t.Context(), j.ID)
				if err != nil {
					t.Fatal(err)
				}
				if n := total(); n != 1 || got.State != contract.StateRunning {
					t.Errorf("the command began %d times, job %s attempt %d", n, got.State, got.Attempt)
				}
			})
		}
	}
}
