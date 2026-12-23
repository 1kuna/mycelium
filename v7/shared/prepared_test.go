package shared

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

type rehearsalMember struct {
	*preparedMember
	log              *logStore
	root             *os.Root
	path, projection string
	member           uint64
	reject           bool
	attempts         int
}

func (m *rehearsalMember) reopen(t *testing.T) {
	t.Helper()
	if m.log != nil {
		if err := errors.Join(m.log.db.Close(), m.data.Close()); err != nil {
			t.Fatal(err)
		}
	}
	var err error
	m.log, err = openCommandLog(m.root, filepath.Base(m.path), testReplicaID(m.member))
	if err != nil {
		t.Fatal(err)
	}
	m.files = m.log.segments
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
	m.data, err = paged.Open(m.projection, [16]byte{1}, limits)
	if err != nil {
		t.Fatal(err)
	}
	if m.data.Current().Index == 0 {
		if err := m.data.Update(t.Context(), m.data.Current(), paged.Position{Index: 1, Term: 1}, func(*paged.Batch) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	if err := m.log.recoverApplied(t.Context(), m.data); err != nil {
		t.Fatal(err)
	}
}

func newRehearsalMember(t *testing.T, id uint64) *rehearsalMember {
	t.Helper()
	path := filepath.Join(t.TempDir(), "raft.db")
	if err := bootstrapLog(logPaths(path), testReplicaID(id), pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}}); err != nil {
		t.Fatal(err)
	}
	return openRehearsalMember(t, path, id)
}

func openRehearsalMember(t *testing.T, path string, id uint64) *rehearsalMember {
	t.Helper()
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	m := &rehearsalMember{root: root, member: id, projection: t.TempDir(), path: path, preparedMember: &preparedMember{}}
	m.reopen(t)
	m.replay = m.executeFixture
	t.Cleanup(func() {
		if m.log != nil {
			m.log.db.Close()
			m.data.Close()
		}
		m.root.Close()
	})
	return m
}

func (m *rehearsalMember) executeFixture(ctx context.Context, in command.Input, input *io.SectionReader, f command.Facts) (paged.Seal, error) {
	m.attempts++
	if m.reject {
		return paged.Seal{}, command.ErrIntegrity
	}
	b, err := commandBinding(m.data.Current(), in, f)
	if err != nil {
		return paged.Seal{}, err
	}
	return m.stage(ctx, b, input, f.Steps)
}

func (m *rehearsalMember) stage(ctx context.Context, b paged.Binding, input *io.SectionReader, steps uint64) (paged.Seal, error) {
	if err := m.data.PrepareIndex(ctx); err != nil {
		return paged.Seal{}, err
	}
	for {
		seal, done, err := m.data.StepIndexed(ctx, b, steps, func(batch *paged.Batch, c *paged.Cursor) (bool, error) {
			return true, batch.Put(paged.Key{Space: paged.Receipt, Seq: b.Next.Sequence}, 0, input.Size(), input)
		})
		if err != nil || done {
			return seal, err
		}
		if m.data.Current() != b.Base {
			return paged.Seal{}, paged.ErrCorrupt
		}
	}
}

func (m *rehearsalMember) prepare(t *testing.T, term uint64, value string) (pb.Entry, []byte) {
	t.Helper()
	base := m.data.Current()
	var input, encoded bytes.Buffer
	in, err := command.Capture(&input, command.Request{Op: command.SetSetting, First: "item", Body: bytes.NewBufferString(value), Length: int64(len(value))})
	if err != nil {
		t.Fatal(err)
	}
	f := command.Facts{BaseRoot: base.Digest, BaseIndex: base.Index, BaseTerm: base.Term, Index: base.Index + 1, Sequence: base.Sequence, Term: term, Verdict: 1, Canonicalizer: 1}
	b := paged.Binding{Base: base, Next: paged.Position{Index: f.Index, Term: term, Sequence: f.Sequence + 1}, Command: in.ExecutionID(f)}
	seal, err := m.stage(t.Context(), b, io.NewSectionReader(bytes.NewReader(input.Bytes()), 0, int64(input.Len())), 0)
	if err != nil {
		t.Fatal(err)
	}
	f.ResultRoot, f.Effects, f.Steps = seal.Root.Digest, seal.Effects, seal.Steps
	if err := in.Encode(&encoded, &input, f); err != nil {
		t.Fatal(err)
	}
	return pb.Entry{Index: f.Index, Term: term, Data: encoded.Next(command.DescriptorSize())}, encoded.Bytes()
}

func (m *rehearsalMember) receive(t *testing.T, from uint64, entry pb.Entry, data []byte, senderTerm uint64) {
	t.Helper()
	if err := m.transfer(t, from, entry, data, senderTerm).Close(); err != nil {
		t.Fatal(err)
	}
}
func (m *rehearsalMember) transfer(t *testing.T, from uint64, entry pb.Entry, data []byte, senderTerm uint64) *segmentPin {
	t.Helper()
	_, f, err := command.Inspect(entry.Data)
	if err != nil {
		t.Fatal(err)
	}
	id := transferID{Cluster: m.data.Current().Cluster, From: from, To: m.member, Boot: [16]byte{1}, Connection: [16]byte{2}, SendingTerm: senderTerm, PreviousIndex: f.BaseIndex, PreviousTerm: f.BaseTerm, Index: entry.Index, Term: entry.Term, Length: uint64(len(data)), Descriptor: sha256.Sum256(entry.Data)}
	transfer, err := m.files.receive(t.Context(), id, entry)
	if err != nil {
		t.Fatal(err)
	}
	if err := transfer.fragment(id, 0, data); err != nil {
		t.Fatal(err)
	}
	pin, err := transfer.finish()
	if err != nil {
		t.Fatal(err)
	}
	return pin
}

func TestPreparedIntersection(t *testing.T) {
	ctx := t.Context()
	g := commandGroup{t: t, owners: map[uint64]*commandOwner{}, replicas: map[uint64]*rehearsalMember{}}
	for id := uint64(1); id <= 3; id++ {
		g.start(id)
	}
	if err := g.owners[1].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	g.drain()
	a, b, c := g.replicas[1], g.replicas[2], g.replicas[3]
	leader := g.owners[1]
	base := a.data.Current()
	entry, data := a.prepare(t, base.Term, "true")
	if err := leader.reserve(entry.Data); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*rehearsalMember{a, b} {
		m.receive(t, 1, entry, data, base.Term)
		ack, err := m.validate(ctx, entry)
		if err != nil {
			t.Fatal(err)
		}
		if err := leader.pending.confirm(m.member, ack); err != nil {
			t.Fatal(err)
		}
	}
	// Only the third member gets the actual append. Lose its durable
	// response so the proposer cannot announce commitment.
	g.drop = func(msg pb.Message) bool { return msg.To == 2 || msg.Type == pb.MsgAppResp }
	if err := leader.order(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	g.drain()
	if a.log.last != entry.Index || b.log.last != base.Index || c.log.last != entry.Index || a.log.hard.Commit != base.Index {
		t.Fatal("wrong logging majority")
	}
	if err := errors.Join(a.log.db.Close(), a.data.Close()); err != nil {
		t.Fatal(err)
	}
	a.log = nil
	delete(g.owners, 1)
	g.drop = nil
	g.start(2)
	g.start(3)
	b.reject, c.reject = true, true
	attempts := b.attempts
	g.dissent = 3
	if err := g.owners[3].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	g.drain()
	if !g.fenced || c.data.Current() != base || c.log.hard.Commit != entry.Index+1 || b.data.Current().Index != c.log.hard.Commit || b.attempts != attempts {
		t.Fatalf("recovery fenced=%v committed=%d published=%d executions=%d", g.fenced, c.log.hard.Commit, b.data.Current().Index, b.attempts-attempts)
	}
	if err := b.log.compact(ctx, b.data); err != nil {
		t.Fatal(err)
	}
	b.reopen(t)
	snap, err := b.log.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	f, err := b.root.Open(checkpointName(snap))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := c.log.repairCommitted(ctx, c.data, snap, f); err != nil {
		t.Fatal(err)
	}
	c.reopen(t)
	if b.data.Current() != c.data.Current() {
		t.Fatal("survivor root mismatch")
	}
	if b.data.Current().Sequence != 1 {
		t.Fatal("receipt count")
	}
	b.reject, c.reject = false, false
	g.start(2)
	g.start(3)
	if err := g.owners[2].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	g.drain()
	next, body := b.prepare(t, b.data.Current().Term, "false")
	if err := g.owners[2].reserve(next.Data); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*rehearsalMember{b, c} {
		m.receive(t, 2, next, body, next.Term)
		ack, err := m.validate(ctx, next)
		if err != nil {
			t.Fatal(err)
		}
		if err := g.owners[2].pending.confirm(m.member, ack); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.owners[2].order(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	g.drain()
	if b.data.Current() != c.data.Current() || b.data.Current().Sequence != 2 {
		t.Fatal("repair failed to resume")
	}
}

// This network drives the real Ready/Advance contract. Bulk bytes go
// through the same segment importer before the recipient sees MsgApp.
type commandGroup struct {
	t         *testing.T
	owners    map[uint64]*commandOwner
	replicas  map[uint64]*rehearsalMember
	drop      func(pb.Message) bool
	reused    int
	proposals int
	dissent   uint64
	fenced    bool
}

func (g *commandGroup) start(id uint64) {
	m := g.replicas[id]
	if m == nil {
		m = newRehearsalMember(g.t, id)
		g.replicas[id] = m
	} else {
		if old := g.owners[id]; old != nil {
			old.disconnect()
		}
		m.reopen(g.t)
	}
	o, err := newCommandOwner(g.t.Context(), id, m.log, m.preparedMember)
	if err != nil {
		g.t.Fatal(err)
	}
	g.t.Cleanup(o.disconnect)
	g.owners[id] = o
}

func (g *commandGroup) deliver(msg pb.Message) error {
	target := g.owners[msg.To]
	if target == nil || g.drop != nil && g.drop(msg) {
		return nil
	}
	if msg.Type == pb.MsgSnap {
		source := g.owners[msg.From]
		pin, err := source.member.files.pinName(checkpointName(*msg.Snapshot))
		if err != nil {
			return err
		}
		defer pin.Close()
		return target.acceptSnapshot(g.t.Context(), msg, pin.file, g.deliver)
	}
	if msg.Type != pb.MsgApp || len(msg.Entries) == 0 || msg.Entries[0].Type != pb.EntryNormal || len(msg.Entries[0].Data) == 0 {
		err := target.raw.Step(msg)
		// A removed voter can still have an append response in flight.
		if errors.Is(err, raft.ErrStepPeerNotFound) && msg.Type == pb.MsgAppResp && msg.From == 3 && len(target.log.conf.VotersOutgoing) == 0 && !slices.Contains(target.log.conf.Voters, 3) {
			return nil
		}
		return err
	}
	e := msg.Entries[0]
	id, err := transferFor(target.member.data.Current().Cluster, [16]byte{1}, [16]byte{2}, msg)
	if err != nil {
		return err
	}
	lane := target.lanes[msg.From]
	if lane == nil {
		lane = target.connect(msg.From, id.Boot, id.Connection)
	}
	if lane.pin != nil && lane.id == id {
		g.reused++
		return target.append(msg, id, lane.pin)
	}
	source := g.owners[msg.From]
	pin, err := source.member.files.pin(e.Data)
	if err != nil {
		return err
	}
	defer pin.Close()
	x, err := target.member.files.receive(g.t.Context(), id, e)
	if err != nil {
		return err
	}
	defer x.abort()
	buf := make([]byte, command.Fragment)
	for x.offset < id.Length {
		n, err := pin.file.Read(buf)
		if err != nil {
			return err
		}
		if err := x.fragment(id, x.offset, buf[:n]); err != nil {
			return err
		}
	}
	local, err := x.finish()
	if err != nil {
		return err
	}
	if err := target.staged(id, local); err != nil {
		return err
	}
	return target.append(msg, id, local)
}

func (g *commandGroup) drain() {
	g.t.Helper()
	for range 100 {
		progress := false
	members:
		for id := uint64(1); id <= 5; id++ {
			o := g.owners[id]
			if o == nil || !o.raw.HasReady() {
				continue
			}
			progress = true
			rd := o.raw.Ready()
			if err := o.log.persist(rd); err != nil {
				g.t.Fatal(err)
			}
			if err := o.releaseDurable(rd.Entries); err != nil {
				g.t.Fatal(err)
			}
			if err := o.log.reclaimSegments(); err != nil {
				g.t.Fatal(err)
			}
			for _, entry := range rd.Entries {
				if o.raw.BasicStatus().RaftState == raft.StateLeader && entry.Type == pb.EntryNormal && len(entry.Data) > 0 {
					g.proposals++
				}
			}
			for _, msg := range rd.Messages {
				if err := g.deliver(msg); err != nil {
					g.t.Fatal(err)
				}
			}
			for _, entry := range rd.CommittedEntries {
				if err := o.apply(g.t.Context(), entry); err != nil {
					if id == g.dissent && errors.Is(err, command.ErrIntegrity) {
						// Stop before Advance. Its durable commit survives repair.
						delete(g.owners, id)
						g.fenced = true
						continue members
					}
					g.t.Fatal(err)
				}
			}
			o.raw.Advance(rd)
		}
		if !progress {
			return
		}
	}
	g.t.Fatal("network failed to settle")
}

func TestCommandRaftAgreement(t *testing.T) {
	g := commandGroup{t: t, owners: map[uint64]*commandOwner{}, replicas: map[uint64]*rehearsalMember{}}
	for id := uint64(1); id <= 5; id++ {
		g.start(id)
	}
	leader := g.owners[1]
	if err := leader.raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	g.drain()
	if leader.raw.BasicStatus().RaftState != raft.StateLeader {
		t.Fatal("election failed")
	}
	term := leader.raw.BasicStatus().Term
	for _, allow := range []bool{false, true} {
		entry, body := g.replicas[1].prepare(t, term, "true")
		if err := leader.reserve(entry.Data); err != nil {
			t.Fatal(err)
		}
		if leader.change(pb.ConfChangeV2{}, nil) == nil {
			t.Fatal("membership crossed a reservation")
		}
		for _, id := range []uint64{1, 2} {
			member := g.replicas[id]
			pin := member.transfer(t, 1, entry, body, term)
			target := g.owners[id]
			handle := pin.transfer
			target.connect(handle.From, handle.Boot, handle.Connection)
			if err := target.staged(handle, pin); err != nil {
				t.Fatal(err)
			}
			member.reject = !allow && id == 2
			if err := target.canValidate(handle, entry); err != nil {
				t.Fatal(err)
			}
			ack, err := member.validate(t.Context(), entry)
			if member.reject {
				if !errors.Is(err, command.ErrIntegrity) {
					t.Fatal(err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if err := leader.pending.confirm(id, ack); err != nil {
				t.Fatal(err)
			}
		}
		err := leader.order(func() error { return nil })
		if !allow {
			if err == nil {
				t.Fatal("missing agreement")
			}
			if err := leader.abandon(); err != nil {
				t.Fatal(err)
			}
			g.drain()
			for _, id := range []uint64{1, 2} {
				if _, err := g.replicas[id].root.Stat(segmentName(entry.Data)); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("abandoned segment retained", err)
				}
			}
			if g.proposals != 0 {
				t.Fatal("ordered before validation")
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		g.drain()
		if g.proposals != 1 || g.reused != 1 {
			t.Fatalf("proposals=%d staged appends=%d", g.proposals, g.reused)
		}
	}
	// Keep one learner behind the committed configuration and force
	// Raft to send a checkpoint instead of replaying that prefix.
	g.drop = func(msg pb.Message) bool { return msg.To == 5 || msg.From == 5 }
	change := pb.ConfChangeV2{Transition: pb.ConfChangeTransitionJointExplicit, Changes: []pb.ConfChangeSingle{
		{Type: pb.ConfChangeRemoveNode, NodeID: 3}, {Type: pb.ConfChangeAddNode, NodeID: 4},
	}}
	if leader.change(change, nil) == nil {
		t.Fatal("promoted without a verified applied root")
	}
	if err := leader.change(change, map[uint64]paged.Root{4: g.replicas[4].data.Current()}); err != nil {
		t.Fatal(err)
	}
	g.drain()
	// Lose the derived boundary row as if the member exited between
	// publishing the new configuration and indexing its digest.
	position := g.replicas[2].data.Current()
	if _, err := g.replicas[2].log.db.Exec("DELETE FROM applied_config WHERE idx=?", position.Index); err != nil {
		t.Fatal(err)
	}
	g.start(2)
	if err := g.owners[2].log.matchCommitted(position); err != nil {
		t.Fatal(err)
	}
	if len(g.owners[2].log.conf.VotersOutgoing) != 3 {
		t.Fatal("lost outgoing voters on restart")
	}
	if err := leader.change(pb.ConfChangeV2{}, nil); err != nil {
		t.Fatal(err)
	}
	g.drain()
	if err := leader.log.compact(t.Context(), leader.member.data); err != nil {
		t.Fatal(err)
	}
	g.drop = nil
	for range 3 {
		leader.raw.Tick()
		g.drain()
	}
	g.start(5)
	if raft.IsEmptySnap(g.owners[5].log.checkpoint) {
		t.Fatal("learner did not install checkpoint")
	}
	for _, id := range []uint64{1, 2, 4, 5} {
		o := g.owners[id]
		if len(o.log.conf.VotersOutgoing) != 0 || o.member.data.Current() != leader.member.data.Current() || o.member.data.Current().Sequence != 1 {
			t.Fatalf("membership mismatch on %d", id)
		}
	}
}

func TestCheckpointInterruption(t *testing.T) {
	ctx := t.Context()
	a, b := newRehearsalMember(t, 1), newRehearsalMember(t, 2)
	entry, body := a.prepare(t, 2, "setting")
	a.receive(t, 1, entry, body, 2)
	if err := a.log.persist(raft.Ready{Entries: []pb.Entry{entry}, HardState: pb.HardState{Term: 2, Commit: 2}}); err != nil {
		t.Fatal(err)
	}
	if err := a.applyCommitted(ctx, entry); err != nil {
		t.Fatal(err)
	}
	// Applying a command must never run local collection.
	if n := a.data.Stats().Reclaims; n != 0 {
		t.Fatalf("applied command ran %d pieces of collection", n)
	}
	// The file reached disk, but compaction did not commit.
	if _, err := a.data.SaveAt(ctx, a.root); err != nil {
		t.Fatal(err)
	}
	a.reopen(t)
	if first, _ := a.log.FirstIndex(); first != 2 {
		t.Fatal("lost uncompacted prefix")
	}
	if err := a.log.compact(ctx, a.data); err != nil {
		t.Fatal(err)
	}
	if err := a.log.reclaimSegments(); err != nil {
		t.Fatal(err)
	}
	a.reopen(t)
	snap, err := a.log.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := a.root.ReadFile(checkpointName(snap))
	if err != nil {
		t.Fatal(err)
	}
	before := b.data.Current()
	rd := raft.Ready{Snapshot: snap, HardState: pb.HardState{Term: 3, Commit: entry.Index}}
	if err := b.log.installCheckpoint(ctx, b.data, rd, a.data.Current(), bytes.NewReader(raw[:len(raw)-1])); err == nil {
		t.Fatal("accepted torn image")
	}
	b.reopen(t)
	if b.log.hard.Commit != before.Index || b.data.Current() != before {
		t.Fatal("partial installation")
	}
	bad := rd
	bad.Snapshot.Metadata.ConfState.Voters = []uint64{1, 2, 6}
	if err := b.log.installCheckpoint(ctx, b.data, bad, a.data.Current(), bytes.NewReader(raw)); err == nil {
		t.Fatal("accepted substituted configuration")
	}
	// Crash after the log and checkpoint commit and before the active
	// pointer moves. Only local durable state is available on restart.
	if err := b.root.WriteFile(checkpointName(snap), raw, 0600); err != nil {
		t.Fatal(err)
	}
	interrupted := errors.New("interrupted")
	err = b.data.InstallRaft(ctx, bytes.NewReader(raw), a.data.Current(), func(*paged.View) error {
		if err := b.log.recordCheckpoint(snap, rd.HardState, true); err != nil {
			return err
		}
		return interrupted
	})
	if !errors.Is(err, interrupted) || b.data.Current() != before {
		t.Fatal("exposed unpublished root", err)
	}
	b.reopen(t)
	if b.data.Current() != a.data.Current() || b.log.hard != rd.HardState {
		t.Fatal("lost install on restart")
	}
}

func TestPreparationAbandonedOnElection(t *testing.T) {
	g := commandGroup{t: t, owners: map[uint64]*commandOwner{}, replicas: map[uint64]*rehearsalMember{}}
	for id := uint64(1); id <= 3; id++ {
		g.start(id)
	}
	if err := g.owners[1].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	g.drain()
	a, b := g.replicas[1], g.replicas[2]
	base := a.data.Current()
	entry, raw := a.prepare(t, base.Term, "before")
	if err := g.owners[1].reserve(entry.Data); err != nil {
		t.Fatal(err)
	}
	for _, m := range []*rehearsalMember{a, b} {
		m.receive(t, 1, entry, raw, base.Term)
		ack, err := m.validate(t.Context(), entry)
		if err != nil {
			t.Fatal(err)
		}
		if err := g.owners[1].pending.confirm(m.member, ack); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.owners[1].order(func() error { return paged.ErrBase }); !errors.Is(err, paged.ErrBase) {
		t.Fatal(err)
	}
	delete(g.owners, 1)
	g.start(2)
	g.start(3)
	in, f, err := command.Inspect(entry.Data)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := commandBinding(base, in, f)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.data.RecoverConfirmed(t.Context(), binding); err != nil {
		t.Fatal(err)
	}
	if err := g.owners[3].raw.Campaign(); err != nil {
		t.Fatal(err)
	}
	g.drain()
	if got := b.data.Current(); got.Index != entry.Index || got.Term <= entry.Term || got.Sequence != base.Sequence || got.Digest != base.Digest || g.proposals != 0 {
		t.Fatalf("wrong barrier %+v", got)
	}
	b.reopen(t)
	if err := b.data.VerifyConfirmations(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := b.log.compact(t.Context(), b.data); err != nil {
		t.Fatal(err)
	}
}

// The rehearsal drives Ready and Advance synchronously so tests can stop
// between durability steps. Serving members use asyncStorage.
func newCommandOwner(ctx context.Context, id uint64, log *logStore, m *preparedMember) (*commandOwner, error) {
	if log.segments == nil || m.files != log.segments || m.replay == nil {
		return nil, ErrInvalidBootstrap
	}
	if err := log.recoverApplied(ctx, m.data); err != nil {
		return nil, err
	}
	return makeCommandOwner(id, log, m, log, false)
}

func (o *commandOwner) order(fence func() error) error {
	r := o.pending
	status := o.raw.BasicStatus()
	if r == nil || status.RaftState != raft.StateLeader || status.Commit != o.log.last {
		return ErrUnavailable
	}
	if r.resolved {
		return ErrUnavailable
	}
	pin, err := o.member.files.pin(r.descriptor)
	if err != nil {
		return err
	}
	defer pin.Close()
	return o.orderPinned(pin, fence)
}

func (o *commandOwner) change(change pb.ConfChangeV2, verified map[uint64]paged.Root) error {
	root := o.member.data.Current()
	status := o.raw.BasicStatus()
	if o.pending != nil || status.RaftState != raft.StateLeader || root.Term != status.Term || root.Index != status.Commit || status.Commit != o.log.last {
		return ErrUnavailable
	}
	if err := o.checkChange(change, root, verified); err != nil {
		return err
	}
	return o.raw.ProposeConfChange(change)
}

// A caught-up Raft log alone does not prove a replacement voter can
// serve the prefix. Require its independently verified applied root too.
func (o *commandOwner) checkChange(change pb.ConfChangeV2, base paged.Root, verified map[uint64]paged.Root) error {
	if change.Size() > maxConfigBytes {
		return ErrInvalidBootstrap
	}
	current := o.log.conf
	changer := confchange.Changer{Tracker: tracker.MakeProgressTracker(16, maxDecisionBytes), LastIndex: base.Index}
	cfg, progress, err := confchange.Restore(changer, current)
	if err != nil {
		return err
	}
	changer.Tracker.Config, changer.Tracker.Progress = cfg, progress
	for _, step := range change.Changes {
		if step.NodeID == 0 || raft.IsLocalMsgTarget(step.NodeID) {
			return ErrInvalidBootstrap
		}
		if step.Type == pb.ConfChangeAddNode {
			if !slices.Contains(current.Learners, step.NodeID) || verified[step.NodeID] != base || o.raw.Status().Progress[step.NodeID].Match < base.Index {
				return ErrUnavailable
			}
		}
	}
	switch {
	case change.LeaveJoint():
		cfg, progress, err = changer.LeaveJoint()
	case change.Transition == pb.ConfChangeTransitionJointExplicit:
		cfg, progress, err = changer.EnterJoint(false, change.Changes...)
	case change.Transition == pb.ConfChangeTransitionAuto && len(change.Changes) == 1:
		cfg, progress, err = changer.Simple(change.Changes...)
	default:
		return ErrInvalidBootstrap
	}
	if err != nil {
		return err
	}
	changer.Tracker.Config, changer.Tracker.Progress = cfg, progress
	return verifyMembership(changer.Tracker.ConfState(), base.Index+1)
}

func (o *commandOwner) apply(ctx context.Context, e pb.Entry) error {
	base := o.member.data.Current()
	if e.Index != base.Index+1 || e.Index > o.log.hard.Commit {
		return paged.ErrBase
	}
	var err error
	if e.Type == pb.EntryNormal && len(e.Data) > 0 {
		err = o.member.applyCommitted(ctx, e)
	} else {
		err = o.log.applyMetadata(ctx, o.member.data, e, o.raw.ApplyConfChange)
	}
	if err != nil {
		return err
	}
	if r := o.pending; r != nil && e.Index >= r.want.Index {
		o.pending = nil
	}
	return nil
}

// The owner fences the recipient for snapshot admission. Consume this
// Ready before stepping another message, so a later append cannot share
// the snapshot's durability acknowledgement. The authenticated metadata
// and bulk reader come from separate lanes.
func (o *commandOwner) acceptSnapshot(ctx context.Context, msg pb.Message, src io.Reader, send func(pb.Message) error) error {
	status := o.raw.BasicStatus()
	if msg.Type != pb.MsgSnap || msg.Snapshot == nil || msg.To != status.ID || msg.From == 0 || msg.Term < status.Term || o.raw.HasReady() {
		return ErrUnavailable
	}
	boundary, err := checkpointRoot(*msg.Snapshot)
	if err != nil || boundary.Cluster != o.member.data.Current().Cluster || boundary.Term > msg.Term {
		return errors.Join(err, paged.ErrBase)
	}
	if err := o.raw.Step(msg); err != nil {
		return err
	}
	if !o.raw.HasReady() {
		return nil
	}
	rd := o.raw.Ready()
	if raft.IsEmptySnap(rd.Snapshot) {
		// A matching suffix or a redundant snapshot can advance commit
		// without installing a new generation.
		if err := o.log.persist(rd); err != nil {
			return err
		}
	} else {
		if err := o.log.installCheckpoint(ctx, o.member.data, rd, boundary, src); err != nil {
			return err
		}
		o.log.conf = rd.Snapshot.Metadata.ConfState
		o.pending = nil
	}
	for _, entry := range rd.CommittedEntries {
		if err := o.apply(ctx, entry); err != nil {
			return err
		}
	}
	for _, response := range rd.Messages {
		if err := send(response); err != nil {
			return err
		}
	}
	o.raw.Advance(rd)
	return nil
}

// Save verifies and syncs the file before returning. Pin that exact
// generation by name before the prefix can disappear from the log.
func (s *logStore) compact(ctx context.Context, data *paged.Store) error {
	snap, err := s.saveCheckpoint(ctx, data)
	if err != nil {
		return err
	}
	return s.recordCheckpoint(snap, s.hard, false)
}

// repairCommitted runs only with the owner stopped. Raft ignores a
// MsgSnap at or below commit. Verify the peer's image against the
// recipient's own committed prefix and preserve its vote and log.
func (s *logStore) repairCommitted(ctx context.Context, data *paged.Store, snap pb.Snapshot, src io.Reader) error {
	expected, err := checkpointRoot(snap)
	if err != nil {
		return err
	}
	if err := s.conf.Equivalent(snap.Metadata.ConfState); err != nil {
		return err
	}
	if err := s.matchCommitted(expected); err != nil {
		return err
	}
	return data.InstallCommitted(ctx, src, expected)
}
