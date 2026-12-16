package shared

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"io"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

func TestForegroundAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := &asyncDriver{commands: make(chan *decisionCall, 16), done: make(chan struct{})}
		d.setTerm(2)
		m := &Member{driver: d}
		send := func(ctx context.Context) <-chan error {
			out := make(chan error, 1)
			go func() {
				_, _, err := m.Decide(ctx, 2, command.Input{Op: command.Checkin}, io.NewSectionReader(bytes.NewReader(nil), 0, 0), command.Facts{}, false, nil)
				out <- err
			}()
			synctest.Wait()
			return out
		}
		var results []<-chan error
		for range cap(d.commands) + 4 {
			ch := send(t.Context())
			select {
			case err := <-ch:
				t.Fatalf("early reply: %v", err)
			default:
			}
			results = append(results, ch)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancelled := send(ctx)
		cancel()
		if err := <-cancelled; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		for _, result := range results {
			call := <-d.commands
			call.done <- decisionReply{}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		}
		for range cap(d.commands) {
			d.commands <- &decisionCall{}
		}
		lost := send(t.Context())
		d.setTerm(0)
		if err := <-lost; !errors.Is(err, ErrUnavailable) {
			t.Fatal(err)
		}
	})
}

func (m *rehearsalMember) program() CommandProgram {
	return CommandProgram{Data: m.data, Replay: m.replay, Prepare: func(ctx context.Context, in command.Input, src *io.SectionReader, f command.Facts) (Candidate, error) {
		b := paged.Binding{Base: m.data.Current(), Next: paged.Position{Index: f.Index, Term: f.Term, Sequence: f.Sequence + 1}, Command: in.ExecutionID(f)}
		seal, err := m.stage(ctx, b, src, 0)
		f.Effects, f.ResultRoot, f.Steps = seal.Effects, seal.Root.Digest, seal.Steps
		return Candidate{Facts: f, Seal: seal}, err
	}}
}

// All Raft calls happen on the test owner. The disk and execution workers
// are real. Deliver messages and release completions only at named edges.
type asyncPair struct {
	t           *testing.T
	ctx         context.Context
	a, b        *asyncDriver
	left, right *rehearsalMember
	queue       []pb.Message
	prepare     chan pb.Entry
	ack         chan confirmation
	clock       *contract.FakeClock
	holdApply   bool
}

func (g *asyncPair) check(err error) {
	g.t.Helper()
	if err != nil {
		g.t.Fatal(err)
	}
}

func newAsyncPair(t *testing.T) *asyncPair {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	g := &asyncPair{t: t, ctx: ctx, clock: contract.NewFakeClock(time.Unix(100, 0)), prepare: make(chan pb.Entry, 1), ack: make(chan confirmation, 1)}
	g.left, g.right = newRehearsalMember(t, 1), newRehearsalMember(t, 2)
	g.a, g.b = g.start(g.left), g.start(g.right)
	g.b.owner.connect(1, [16]byte{1}, [16]byte{2})
	g.check(g.a.owner.raw.Campaign())
	g.until(func() bool { return g.a.leader(2) && g.b.applied.Index == 2 })
	return g
}

func (g *asyncPair) start(m *rehearsalMember) *asyncDriver {
	cfg := Config{Clock: g.clock, Transport: &link{closed: make(chan struct{})}, ReplicaID: testReplicaID(m.member), LocalTimeout: time.Second, CommitTimeout: 2 * time.Second}
	d, err := newAsyncDriver(g.ctx, cfg, m.log, m.program(), testWindow(), func(msg pb.Message) error {
		if msg.To == g.left.member || msg.To == g.right.member {
			g.queue = append(g.queue, msg)
		}
		return nil
	}, func(peer uint64, e pb.Entry) error {
		if peer == g.right.member {
			g.prepare <- e
		}
		return nil
	}, func(_ transferID, ack confirmation) error { g.ack <- ack; return nil })
	g.check(err)
	g.t.Cleanup(func() {
		select {
		case <-d.done:
		default:
			d.shutdown()
		}
	})
	d.bootState.rejoining = false
	return d
}

func (g *asyncPair) until(stop func() bool) {
	g.t.Helper()
	a, b := g.a, g.b
	for !stop() {
		for _, d := range []*asyncDriver{a, b} {
			g.check(d.ready(d.read, nil))
			g.check(d.advanceOwner(g.ctx))
		}
		if stop() {
			return
		}
		if len(g.queue) > 0 {
			msg := g.queue[0]
			g.queue = g.queue[1:]
			to := a
			if msg.To == g.right.member {
				to = b
			}
			g.check(to.receive(g.ctx, peerEvent{message: msg, from: msg.From}))
			continue
		}
		if a.owner.raw.HasReady() || b.owner.raw.HasReady() {
			continue
		}
		apply := b.applyLane.done
		if g.holdApply {
			apply = nil
		}
		select {
		case <-g.ctx.Done():
			g.t.Fatalf("pair stalled: %v / %v", a.owner.raw.BasicStatus(), b.owner.raw.BasicStatus())
		case r := <-a.appendLane.done:
			g.check(a.complete(r))
		case r := <-b.appendLane.done:
			g.check(b.complete(r))
		case r := <-a.applyLane.done:
			g.check(a.complete(r))
		case r := <-apply:
			g.check(b.complete(r))
		case r := <-a.work:
			g.check(a.prepared(r))
		case v := <-b.validation:
			g.check(b.validated(v))
		case ack := <-g.ack:
			g.check(a.confirm(g.right.member, ack))
		case e := <-g.prepare:
			pin, err := g.left.files.pin(e.Data)
			g.check(err)
			raw, err := io.ReadAll(pin.file)
			g.check(err)
			g.check(pin.Close())
			remote := g.right.transfer(g.t, g.left.member, e, raw, e.Term)
			msg := pb.Message{Type: pb.MsgApp, Term: e.Term, Index: remote.transfer.PreviousIndex, LogTerm: remote.transfer.PreviousTerm, From: g.left.member, To: g.right.member, Entries: []pb.Entry{e}}
			g.check(b.receive(g.ctx, peerEvent{from: g.left.member, message: msg, pin: remote, prepare: true}))
		}
	}
}

func (g *asyncPair) call(ctx context.Context) *decisionCall {
	return g.callAt(ctx, g.a.applied.Term)
}
func (g *asyncPair) callAt(ctx context.Context, term uint64) *decisionCall {
	var data bytes.Buffer
	in, err := command.Capture(&data, command.Request{Op: command.SetSetting, First: "key", Body: bytes.NewBufferString("true"), Length: 4})
	g.check(err)
	return &decisionCall{ctx: ctx, term: term, input: in, src: io.NewSectionReader(bytes.NewReader(data.Bytes()), 0, int64(data.Len())), choices: command.Facts{Canonicalizer: 1}, done: make(chan decisionReply, 1)}
}

func TestAsyncPublication(t *testing.T) {
	g := newAsyncPair(t)
	c := g.call(g.ctx)
	c.queued = time.Now()
	g.check(g.a.admit(c))
	g.until(func() bool { return len(g.ack) > 0 })
	if g.a.applied.Index != 2 || g.b.applied.Index != 2 || len(c.done) != 0 || g.a.owner.log.last != 2 {
		t.Fatal("preparation published")
	}
	g.until(func() bool { return g.a.durable == 3 })
	if len(c.done) != 0 {
		t.Fatal("commit answered before apply")
	}
	g.until(func() bool { return len(c.done) > 0 && g.b.applied.Index == 3 })
	reply := <-c.done
	d := reply.candidate.Timing
	if d.Wait <= 0 || d.Prepare <= 0 || d.Agreement <= 0 || d.Apply <= 0 || d.Sync <= 0 || d.Cleanup != 0 {
		t.Fatalf("missing decision phase: %+v", d)
	}
	if reply.err != nil || reply.root.Index != 3 || reply.root != g.left.data.Current() || reply.root != g.right.data.Current() || reply.root.Sequence != 1 {
		t.Fatal(reply)
	}
}

func TestAsyncCancelOrStepDown(t *testing.T) {
	for _, name := range []string{"cancel", "step-down", "stalled preparation", "lost agreement"} {
		t.Run(name, func(t *testing.T) {
			g := newAsyncPair(t)
			ctx, cancel := context.WithCancel(g.ctx)
			defer cancel()
			c := g.call(ctx)
			if name == "stalled preparation" {
				entered := make(chan struct{})
				unblock := make(chan struct{})
				defer close(unblock)
				g.a.program.Prepare = func(context.Context, command.Input, *io.SectionReader, command.Facts) (Candidate, error) {
					close(entered)
					<-unblock
					return Candidate{}, context.Canceled
				}
				g.check(g.a.admit(c))
				g.until(func() bool { return g.a.work != nil })
				<-entered
				g.clock.Advance(time.Second)
				if !g.a.progress.stopped() || len(c.done) > 0 {
					t.Fatal("stalled preparation retained authority")
				}
				return
			}
			g.check(g.a.admit(c))
			g.until(func() bool { return len(g.ack) > 0 })
			switch name {
			case "cancel":
				cancel()
				g.check(g.a.advance())
				g.until(func() bool { return g.a.applied.Index == 3 })
				if !errors.Is((<-c.done).err, context.Canceled) || g.left.data.Current().Sequence != 0 {
					t.Fatal("cancelled reservation ordered")
				}
			case "step-down":
				g.check(g.a.owner.raw.Step(pb.Message{From: 2, To: 1, Type: pb.MsgHeartbeat, Term: 3, Commit: 2}))
				g.check(g.a.advance())
				if !errors.Is((<-c.done).err, ErrUnavailable) || g.a.owner.raw.BasicStatus().RaftState != raft.StateFollower {
					t.Fatal("stale leader replied")
				}
			case "lost agreement":
				g.clock.Advance(2 * time.Second)
				if !g.a.progress.stopped() || len(c.done) > 0 {
					t.Fatal("missed preparation deadline")
				}
			}
		})
	}
}

func TestAsyncStagingWithdrawal(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err = db.Exec("PRAGMA max_page_count=1"); err != nil {
		t.Fatal(err)
	}
	_, full := db.Exec("CREATE TABLE full(id INTEGER PRIMARY KEY)")
	if !storageFault(full) {
		t.Fatalf("missing SQLITE_FULL: %v", full)
	}
	for _, fault := range []error{full, syscall.EIO} {
		t.Run(fault.Error(), func(t *testing.T) {
			g := newAsyncPair(t)
			g.a.program.Prepare = func(context.Context, command.Input, *io.SectionReader, command.Facts) (Candidate, error) {
				return Candidate{}, fault
			}
			c := g.call(g.ctx)
			g.check(g.a.admit(c))
			g.until(func() bool { return g.a.work != nil })
			// Let the owner observe the fault and disconnect itself. Keep
			// the failure installed through the surviving pair's next write.
			failed := g.a
			start := g.clock.Now()
			err := failed.run(g.ctx)
			if !errors.Is(err, ErrWithdrawn) || !errors.Is(err, fault) {
				t.Fatal("lost storage error", err)
			}
			select {
			case <-failed.progress.cfg.Transport.(*link).closed:
			default:
				t.Fatal("failed leader still connected")
			}
			if !errors.Is((<-c.done).err, ErrWithdrawn) {
				t.Fatal("failed leader answered success")
			}
			g.queue = nil
			g.left, g.right = g.right, newRehearsalMember(t, 3)
			g.a, g.b = g.b, g.start(g.right)
			g.b.owner.connect(2, [16]byte{1}, [16]byte{2})
			for range 20 {
				g.clock.Advance(100 * time.Millisecond)
				g.check(g.a.tick())
				if g.a.owner.raw.BasicStatus().RaftState == raft.StatePreCandidate {
					break
				}
			}
			g.until(func() bool { return g.a.leader(3) && g.b.applied.Index == 3 })
			next := g.call(g.ctx)
			g.check(g.a.admit(next))
			g.until(func() bool { return len(next.done) > 0 && g.b.applied.Index == 4 })
			g.check((<-next.done).err)
			if !failed.progress.stopped() || g.clock.Now().Sub(start) >= 75*time.Second || g.left.data.Current() != g.right.data.Current() || g.a.applied.Sequence != 1 {
				t.Fatal("surviving pair missed failover target")
			}
		})
	}
}

func TestAsyncReadIndexContext(t *testing.T) {
	g := newAsyncPair(t)
	ctx, cancel := context.WithCancel(g.ctx)
	first := g.call(ctx)
	first.src = nil
	g.check(g.a.admit(first))
	saved := bytes.Clone(g.a.barrier)
	cancel()
	g.check(g.a.advance())
	if !errors.Is((<-first.done).err, context.Canceled) {
		t.Fatal("cancelled barrier answered")
	}
	next := g.call(g.ctx)
	next.src = nil
	g.check(g.a.admit(next))
	g.a.read(raft.ReadState{Index: g.a.applied.Index, RequestCtx: saved})
	g.check(g.a.advance())
	if g.a.readIndex != 0 || len(next.done) != 0 {
		t.Fatal("delayed barrier satisfied retry")
	}
	g.until(func() bool { return len(next.done) != 0 })
	if reply := <-next.done; reply.err != nil || reply.root != g.left.data.Current() {
		t.Fatal(reply)
	}
}

func TestAsyncSnapshot(t *testing.T) {
	g := newAsyncPair(t)
	c := g.call(g.ctx)
	g.check(g.a.admit(c))
	g.until(func() bool { return len(c.done) > 0 })
	g.check((<-c.done).err)
	snap, err := g.left.log.saveCheckpoint(g.ctx, g.left.data)
	g.check(err)
	g.a.compacting = true
	g.check(g.a.saved(snapshotResult{snap: snap}))
	g.until(func() bool { return !g.a.compacting })
	installed, err := g.a.index.Snapshot()
	g.check(err)
	if installed.Metadata.Index != 3 {
		t.Fatal("lost checkpoint")
	}
	learner := newRehearsalMember(t, 4)
	cfg := Config{Clock: g.clock, Transport: &link{closed: make(chan struct{})}, ReplicaID: testReplicaID(4), LocalTimeout: time.Second, CommitTimeout: 2 * time.Second}
	var replies []pb.Message
	d, err := newAsyncDriver(g.ctx, cfg, learner.log, learner.program(), testWindow(), func(m pb.Message) error { replies = append(replies, m); return nil }, g.a.preparePeer, g.b.replyPeer)
	g.check(err)
	defer d.shutdown()
	source, err := g.left.root.Open(checkpointName(snap))
	g.check(err)
	msg := pb.Message{Type: pb.MsgSnap, From: 1, To: 4, Term: 2, Snapshot: &installed}
	g.check(d.receive(g.ctx, peerEvent{from: 1, message: msg, snapshot: source}))
	if len(replies) != 0 || d.applied.Index != 1 || !d.installing {
		t.Fatal("premature snapshot acknowledgement")
	}
	select {
	case result := <-d.appendLane.done:
		g.check(d.complete(result))
	case <-g.ctx.Done():
		t.Fatal(g.ctx.Err())
	}
	if len(replies) != 1 || replies[0].Type != pb.MsgAppResp || d.applied.Index != 3 || learner.data.Current() != g.left.data.Current() {
		t.Fatal("missing installed checkpoint", replies)
	}
}

func testWindow() replayWindow {
	limits := map[voterPair]pairLimit{}
	for _, pair := range []voterPair{{1, 2}, {2, 3}, {1, 3}} {
		limits[pair] = pairLimit{fixed: 10 * time.Second, step: time.Millisecond, reserved: 100}
	}
	return replayWindow{limits: limits, remaining: map[uint64]uint64{1: 0, 2: 0, 3: 0}}
}

func TestAsyncReplayWindow(t *testing.T) {
	limit := pairLimit{fixed: 10 * time.Second, step: time.Second, reserved: 3}
	if !limit.allows(30, 31) || limit.allows(30, 32) || limit.allows(^uint64(0), 1) || limit.allows(1, ^uint64(0)) {
		t.Fatal("replay budget boundary")
	}
	g := newAsyncPair(t)
	c := g.call(g.ctx)
	g.a.debt.limits[voterPair{1, 2}] = pairLimit{fixed: 73 * time.Second, step: time.Second}
	g.check(g.a.admit(c))
	g.until(func() bool { return len(c.done) > 0 })
	if !errors.Is((<-c.done).err, errReplayDebt) {
		t.Fatal("over-budget proposal admitted")
	}
	g.until(func() bool { return g.a.applied.Index == 3 })
	if g.left.data.Current().Sequence != 0 {
		t.Fatal("rejected command published")
	}
}
func TestAsyncPrepareDuringApply(t *testing.T) {
	g := newAsyncPair(t)
	g.holdApply = true
	first := g.call(g.ctx)
	g.check(g.a.admit(first))
	g.until(func() bool { return len(first.done) > 0 && len(g.b.applyLane.pending) > 0 })
	g.check((<-first.done).err)
	second := g.call(g.ctx)
	g.check(g.a.admit(second))
	g.until(func() bool { return g.b.owner.lanes[1].id.Index == 4 })
	if g.b.applied.Index != 2 || g.b.validation != nil {
		t.Fatal("validation raced prior apply")
	}
	g.holdApply = false
	g.until(func() bool { return len(second.done) > 0 && g.b.applied.Index == 4 })
	g.check((<-second.done).err)
	if g.left.data.Current() != g.right.data.Current() || g.a.applied.Sequence != 2 {
		t.Fatal("lost second decision")
	}
}

func TestAsyncFixedPreparationBudget(t *testing.T) {
	for _, steps := range []int{3, 10} {
		g := newAsyncPair(t)
		prepare := g.a.program.Prepare
		g.a.program.Prepare = func(ctx context.Context, in command.Input, src *io.SectionReader, f command.Facts) (Candidate, error) {
			for range steps {
				g.clock.Advance(500 * time.Millisecond)
				StepCompleted(ctx)
			}
			return prepare(ctx, in, src, f)
		}
		c := g.call(g.ctx)
		g.check(g.a.admit(c))
		g.until(func() bool { return g.a.work != nil })
		err := g.a.prepared(<-g.a.work)
		if steps == 3 {
			g.check(err)
			g.until(func() bool { return len(g.ack) > 0 })
			g.clock.Advance(500 * time.Millisecond)
		} else if !errors.Is(err, ErrWithdrawn) {
			t.Fatal("durable steps renewed preparation budget", err)
		}
		if !g.a.progress.stopped() || g.a.owner.log.last != 2 || len(c.done) != 0 {
			t.Fatal("preparation exceeded fixed deadline")
		}
	}
}
func TestAsyncDegradedService(t *testing.T) {
	g := newAsyncPair(t)
	// The third voter can afford two publications but no replay.
	for _, pair := range []voterPair{{1, 3}, {2, 3}} {
		g.a.debt.limits[pair] = pairLimit{fixed: 72 * time.Second, step: time.Second}
	}
	write := func(index uint64) {
		c := g.call(g.ctx)
		g.check(g.a.admit(c))
		g.until(func() bool { return len(c.done) > 0 && g.b.applied.Index >= index })
		g.check((<-c.done).err)
	}
	write(3)
	write(4)
	if _, ok := g.a.debt.remaining[3]; ok {
		t.Fatal("absent voter counted as ready")
	}
	g.a.maybeCompact(g.ctx)
	if !g.a.compacting {
		t.Fatal("no recovery snapshot requested")
	}
	g.check(g.a.saved(<-g.a.building))
	g.until(func() bool { return !g.a.compacting })
	snap, err := g.a.index.Snapshot()
	g.check(err)
	g.queue = nil
	g.right = newRehearsalMember(t, 3)
	g.b = g.start(g.right)
	g.b.owner.connect(1, [16]byte{1}, [16]byte{2})
	source, err := g.left.root.Open(checkpointName(snap))
	g.check(err)
	msg := pb.Message{Type: pb.MsgSnap, From: 1, To: 3, Term: 2, Snapshot: &snap}
	g.check(g.b.receive(g.ctx, peerEvent{from: 1, message: msg, snapshot: source}))
	g.until(func() bool { return g.b.applied.Index == 4 })
	if g.right.data.Current() != g.left.data.Current() {
		t.Fatal("snapshot mismatch")
	}
	if _, ok := g.a.debt.remaining[3]; ok {
		t.Fatal("snapshot alone requalified voter")
	}
	write(5)
	if g.a.debt.remaining[3] != 1 || g.right.data.Current() != g.left.data.Current() {
		t.Fatal("missing requalification after confirmation")
	}
}
