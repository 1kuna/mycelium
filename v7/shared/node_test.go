package shared

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/store"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// The network owns serialized messages and can delay or reorder them,
// including across a crash and restart with a different transport.
type packet struct {
	link *link
	to   uint64
	kind pb.MessageType
	data []byte
}

type link struct {
	from   uint64
	net    *network
	closed chan struct{}
}

func (l *link) Send(to uint64, data []byte) {
	var msg pb.Message
	if err := msg.Unmarshal(data); err != nil {
		panic(err)
	}
	l.net.queue = append(l.net.queue, packet{l, to, msg.Type, data})
}

func (l *link) Disconnect() { close(l.closed) }

type replica struct {
	id        store.ReplicaID
	path      string
	queuePath string
	node      *Node
	applied   uint64
	values    []string
}

func (r *replica) apply(e pb.Entry) error {
	if e.Index != r.applied+1 {
		return fmt.Errorf("applied %d after %d", e.Index, r.applied)
	}
	r.applied = e.Index
	if len(e.Data) != 0 {
		r.values = append(r.values, string(e.Data))
	}
	return nil
}

type network struct {
	t         *testing.T
	decisions *files.DecisionStore
	clock     *contract.FakeClock
	peers     [6]*replica // IDs 1..3 vote, 4..5 learn
	queue     []packet
	drop      func(packet) bool
}

func cluster(t *testing.T) *network {
	return newNetwork(t, t.TempDir(), nil, testReplicaID(1))
}

func testReplicaID(member uint64) store.ReplicaID {
	return store.ReplicaID{Cluster: "test", Member: member, Generation: "first", Manifest: sha256.Sum256([]byte("manifest"))}
}

func newNetwork(t *testing.T, root string, source *store.DB, bootstrap store.ReplicaID) *network {
	m := &network{t: t, clock: contract.NewFakeClock(time.Unix(1000, 0))}
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}, Learners: []uint64{4, 5}}
	var journal *store.Journal
	if source != nil {
		var err error
		m.decisions, err = files.OpenDecisions(root, 1)
		if err != nil {
			t.Fatal(err)
		}
		journal, err = source.StartJournal()
		if err != nil {
			t.Fatal(err)
		}
		bootstrap.SealedSeq = source.Seq()
	}
	for id := uint64(1); id <= 5; id++ {
		bootstrap.Member = id
		dir := filepath.Join(root, fmt.Sprint(id))
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		r := &replica{id: bootstrap, path: filepath.Join(dir, "raft.db"), applied: Genesis}
		m.peers[id] = r
		if err := Bootstrap(r.path, r.id, conf); err != nil {
			t.Fatal(err)
		}
		if source != nil {
			r.queuePath = filepath.Join(filepath.Dir(r.path), "queue.db")
			if _, err := journal.BackupSeed(t.Context(), r.queuePath); err != nil {
				t.Fatal(err)
			}
			if err := journal.BindReplica(r.queuePath, r.id); err != nil {
				t.Fatal(err)
			}
		}
		m.start(id)
		t.Cleanup(func() { m.stop(id) })
	}
	m.advance(1) // exchange boot probes before the first explicit campaign
	return m
}

func (m *network) start(id uint64) {
	r := m.peers[id]
	cfg := Config{
		ReplicaID: r.id, Clock: m.clock, Transport: &link{id, m, make(chan struct{})},
		LocalTimeout: 2 * time.Second, CommitTimeout: 4 * time.Second,
	}
	var err error
	if r.queuePath != "" {
		cfg.Decisions = m.decisions
		r.node, err = OpenQueue(r.path, r.queuePath, cfg)
	} else {
		cfg.Applied, cfg.Apply = r.applied, r.apply
		r.node, err = Open(r.path, cfg)
	}
	if err != nil {
		m.t.Fatal(err)
	}
}

func (m *network) stop(id uint64) {
	r := m.peers[id]
	if r.node != nil {
		if err := r.node.Close(); err != nil {
			m.t.Fatal(err)
		}
		r.node = nil
	}
}

func (m *network) deliver(p packet) error {
	select {
	case <-p.link.closed:
		return nil
	default:
	}
	n := m.peers[p.to].node
	if n == nil || n.progress.stopped() || m.drop != nil && m.drop(p) {
		return nil
	}
	return n.Step(p.link.from, p.data)
}

func (m *network) drain() {
	for count := 0; len(m.queue) > 0; count++ {
		if count > 1000 {
			m.t.Fatal("message storm")
		}
		p := m.queue[0]
		m.queue = m.queue[1:]
		if err := m.deliver(p); err != nil {
			m.t.Fatal(err)
		}
	}
}

func (m *network) advance(ticks int) {
	for range ticks {
		m.clock.Advance(100 * time.Millisecond)
		for _, r := range m.peers[1:] {
			if r.node != nil && !r.node.progress.stopped() {
				if err := r.node.Tick(); err != nil {
					m.t.Fatal(err)
				}
			}
		}
		m.drain()
	}
}

func (m *network) campaign() *Node {
	first := m.peers[1].node
	if err := first.Campaign(); err != nil {
		m.t.Fatal(err)
	}
	m.drain()
	return first
}

func (m *network) successor() *Node {
	return m.elect(m.peers[2:4])
}

func (m *network) elect(voters []*replica) *Node {
	for range 70 {
		m.advance(1)
		for _, r := range voters {
			if r.node.LeaderTerm() != 0 {
				return r.node
			}
		}
	}
	m.t.Fatal("voters failed to elect and apply a term barrier")
	return nil
}

func (m *network) propose(n *Node, value string) {
	if err := n.Propose(n.LeaderTerm(), []byte(value)); err != nil {
		m.t.Fatal(err)
	}
}

func (m *network) check(first int, want ...string) {
	m.t.Helper()
	for _, r := range m.peers[first:] {
		if !slices.Equal(r.values, want) {
			m.t.Fatalf("member %d applied %v, want %v", r.id.Member, r.values, want)
		}
	}
}

func TestLeaderLostBeforeAppendReply(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	m.propose(leader, "pending")
	// One other voter persists it. Lose the response before the old leader
	// knows the outcome. Voter 3 and both learners still have shorter logs.
	for _, p := range m.queue {
		if p.to == 2 && p.kind == pb.MsgApp {
			if err := m.deliver(p); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	m.queue = nil
	if m.peers[2].node.log.last != leader.log.last || leader.log.hard.Commit == leader.log.last {
		t.Fatal("missed mid-commit boundary")
	}
	m.check(1)
	m.stop(1)
	next := m.successor()
	if next.cfg.Member != 2 {
		t.Fatal("shorter log won the election")
	}
	m.propose(next, "next")
	m.drain()
	m.check(2, "pending", "next")
	m.start(1)
	m.advance(3)
	m.check(1, "pending", "next")
}

func TestMinorityAndLearnersCannotCommit(t *testing.T) {
	m := cluster(t)
	old := m.campaign()
	m.propose(old, "committed")
	m.drain()
	term := old.LeaderTerm()
	m.drop = func(p packet) bool {
		return (p.link.from == 2 || p.link.from == 3) != (p.to == 2 || p.to == 3)
	}
	m.propose(old, "abandoned")
	m.drain()
	m.check(1, "committed")
	next := m.successor()
	if next.LeaderTerm() <= term || next.log.last != next.log.hard.Commit {
		t.Fatal("expected a ready leader in a newer term with no outstanding proposal")
	}
	if err := next.Propose(term, []byte("stale")); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("stale term accepted: %v", err)
	}
	m.propose(next, "replacement")
	m.drain()
	m.drop = nil
	m.advance(5)
	m.check(1, "committed", "replacement")
	term = next.LeaderTerm()
	for id := uint64(1); id <= 5; id++ {
		m.stop(id)
	}
	for id := uint64(1); id <= 5; id++ {
		m.start(id)
	}
	restarted := m.elect(m.peers[1:4])
	if restarted.LeaderTerm() <= term {
		t.Fatal("restart failed to establish a fresh term")
	}
	m.propose(restarted, "after restart")
	m.drain()
	m.check(1, "committed", "replacement", "after restart")
}

func TestWithdrawnLeaderRejoinsAsFollower(t *testing.T) {
	m := cluster(t)
	old := m.campaign()
	m.drop = func(p packet) bool { return p.link.from == 1 && p.kind == pb.MsgApp }
	m.propose(old, "stalled")
	m.advance(40)
	if !old.progress.stopped() {
		t.Fatal("missed withdrawal")
	}
	m.stop(1)
	// Small messages now get through in both directions, including small
	// appends. Only maximum-sized outbound frames are still lost.
	dropped := 0
	m.drop = func(p packet) bool {
		if p.link.from == 1 && p.kind == pb.MsgApp && len(p.data) == maxAppendFrame {
			dropped++
			return true
		}
		return false
	}
	m.start(1)
	rejoined := m.peers[1].node
	if err := rejoined.Campaign(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("reopened straight into a campaign: %v", err)
	}
	// Give only the old leader enough ticks to win an election. Its log
	// is longer and vote traffic passes, but appends are still broken.
	for range 30 {
		if err := rejoined.Tick(); err != nil {
			t.Fatal(err)
		}
		m.drain()
		if rejoined.raw.BasicStatus().RaftState != raft.StateFollower {
			t.Fatal("automatic campaign before replication recovered")
		}
	}
	next := m.successor()
	m.propose(next, "healthy")
	m.drain()
	m.check(1, "healthy")
	if dropped != 2 {
		t.Fatalf("dropped %d full frames, want one per remote voter", dropped)
	}
	if err := rejoined.Campaign(); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("inbound replication cleared a broken outbound path: %v", err)
	}
	m.drop = nil
	m.advance(41)
	m.stop(next.cfg.Member)
	// Expire the remaining voter's lease while member 1 is still
	// following. Then member 1 can win an explicit fresh election.
	for _, r := range m.peers[2:4] {
		if r.node == nil {
			continue
		}
		for range 10 {
			if err := r.node.Tick(); err != nil {
				t.Fatal(err)
			}
			m.drain()
		}
	}
	if err := rejoined.Campaign(); err != nil {
		t.Fatal(err)
	}
	m.drain()
	m.propose(rejoined, "recovered")
	m.drain()
	m.start(next.cfg.Member)
	m.advance(3)
	m.check(1, "healthy", "recovered")
}

func TestProbeReplyMustBeFresh(t *testing.T) {
	m := cluster(t)
	m.stop(1)
	m.start(1)
	if err := m.peers[1].node.Tick(); err != nil {
		t.Fatal(err)
	}
	if err := m.deliver(m.queue[0]); err != nil {
		t.Fatal(err)
	}
	reply := m.queue[len(m.queue)-1]
	m.queue = nil
	if reply.kind != pb.MsgAppResp || reply.to != 1 {
		t.Fatal("expected voter probe response")
	}
	m.clock.Advance(4 * time.Second)
	reject := func(test string) {
		t.Helper()
		if err := m.deliver(reply); err != nil {
			t.Fatal(err)
		}
		if err := m.peers[1].node.Campaign(); !errors.Is(err, ErrUnavailable) {
			t.Fatalf("%s probe authorized a campaign: %v", test, err)
		}
	}
	reject("expired")
	if err := m.peers[1].node.Tick(); err != nil {
		t.Fatal(err)
	}
	if len(m.queue) != 2 {
		t.Fatal("expected a fresh probe to both voters after expiry")
	}
	reject("superseded in same boot")
	m.stop(1)
	m.start(1)
	if err := m.peers[1].node.Tick(); err != nil {
		t.Fatal(err)
	}
	reject("previous boot")
	m.drain()
	if m.peers[1].node.rejoining {
		t.Fatal("fresh reply failed to release the fence")
	}
}

func TestLargeAppendFrames(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	value := strings.Repeat("large", maxAppendFrame/2)
	m.propose(leader, value)
	var parts []packet
	for _, p := range m.queue {
		if p.kind == pb.MsgApp && p.to == 2 {
			parts = append(parts, p)
		}
	}
	if len(parts) != 3 || len(parts[0].data) != maxAppendFrame || len(parts[1].data) != maxAppendFrame || len(parts[2].data) > maxAppendFrame {
		t.Fatal("append did not use the probed frame bound")
	}
	follower := m.peers[2].node
	last := follower.log.last
	pending := len(m.queue)
	// Keep the leader's proposal live across two shorter receiver
	// deadlines, first with no Tick and then with an idle Tick.
	follower.cfg.CommitTimeout = time.Second
	deliver := func(i int) {
		t.Helper()
		if err := m.deliver(parts[i]); err != nil {
			t.Fatal(err)
		}
	}
	deliver(0)
	deliver(1)
	m.clock.Advance(time.Second / 2)
	deliver(0)
	deliver(1)
	m.clock.Advance(time.Second / 2)
	deliver(2)
	if follower.partial != nil || follower.log.last != last || len(m.queue) != pending {
		t.Fatal("expired tail reached Raft or a duplicate extended the deadline")
	}
	deliver(0)
	m.clock.Advance(time.Second)
	if err := follower.Tick(); err != nil || follower.partial != nil {
		t.Fatalf("idle receiver retained an expired transfer: %v", err)
	}
	deliver(0)
	var mixed pb.Message
	if err := mixed.Unmarshal(parts[1].data); err != nil {
		t.Fatal(err)
	}
	mixed.Context[0] ^= 1
	foreign, err := mixed.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	first := len(follower.partial.data)
	if err := follower.Step(1, foreign); err != nil || len(follower.partial.data) != first {
		t.Fatalf("mixed transfers at the same offset: %v", err)
	}
	for _, i := range []int{0, 2, 0, 1} {
		deliver(i)
	}
	if follower.log.last != last || len(m.queue) != pending {
		t.Fatal("partial append reached Raft")
	}
	var corrupt pb.Message
	if err := corrupt.Unmarshal(parts[2].data); err != nil {
		t.Fatal(err)
	}
	corrupt.Entries[0].Data[0] ^= 1
	data, err := corrupt.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if follower.Step(1, data) == nil || follower.log.last != last || len(m.queue) != pending {
		t.Fatal("corrupt append reached Raft")
	}
	m.drain()
	for _, r := range m.peers[1:] {
		if !slices.Equal(r.values, []string{value}) {
			t.Fatalf("member %d failed to apply exactly one complete large entry", r.id.Member)
		}
	}
}

func TestDecisionSizeLimit(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	last := leader.log.last
	data := make([]byte, maxDecisionBytes+1)
	for _, size := range []int{len(data), maxDecisionBytes - appendHeaderBytes + 1} {
		if err := leader.Propose(leader.LeaderTerm(), data[:size]); !errors.Is(err, ErrDecisionTooLarge) ||
			leader.log.last != last || len(m.queue) != 0 {
			t.Fatalf("%d-byte proposal entered Raft: %v", size, err)
		}
	}
	// A maximum admitted payload must fit even the widest envelope.
	const wide = ^uint64(0)
	msg := pb.Message{Type: pb.MsgApp, From: wide, To: wide, Term: wide, LogTerm: wide, Index: wide, Commit: wide,
		Entries: []pb.Entry{{Index: wide, Term: wide, Data: data[:maxDecisionBytes-appendHeaderBytes]}}}
	if msg.Size() > maxDecisionBytes {
		t.Fatalf("insufficient append header reserve: %d", msg.Size())
	}
	msg.Entries[0].Data = data
	if err := leader.send(msg); !errors.Is(err, ErrDecisionTooLarge) || len(m.queue) != 0 {
		t.Fatalf("oversized append reached transport: %v", err)
	}

	follower := m.peers[2].node
	// A zero tag is invalid protobuf. Oversize must win before decoding
	// even when the sender's message type cannot be determined.
	if err := follower.Step(1, data[:maxAppendFrame+1]); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("oversized ingress reached decoder: %v", err)
	}
	sum := sha256.Sum256(data)
	step := func(part pb.Message) error {
		t.Helper()
		frame, err := part.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return follower.Step(1, frame)
	}
	head := leader.appendFrame(2, sum[:], 0, len(data), data)
	if err := step(head); !errors.Is(err, ErrDecisionTooLarge) || follower.partial != nil {
		t.Fatalf("accepted excessive declared length: %v", err)
	}
	// Lie about the total by one byte. Every individual frame fits, and
	// the digest matches the oversized stream. Reject before growing it.
	for offset := 0; offset < len(data); {
		part := leader.appendFrame(2, sum[:], offset, maxDecisionBytes, data[offset:])
		offset += len(part.Entries[0].Data)
		err := step(part)
		if offset == len(data) {
			if !errors.Is(err, ErrDecisionTooLarge) || follower.partial != nil || follower.log.last != last {
				t.Fatalf("accepted accumulated overflow: %v", err)
			}
		} else if err != nil || cap(follower.partial.data) > maxDecisionBytes {
			t.Fatalf("unexpected reassembly before reaching limit: %v", err)
		}
	}
}

func TestDroppedAppendsWithLiveHeartbeats(t *testing.T) {
	for _, barrier := range []bool{false, true} {
		t.Run(fmt.Sprintf("barrier=%t", barrier), func(t *testing.T) {
			m := cluster(t)
			beats := 0
			drop := func(p packet) bool {
				if p.to == 1 && p.kind == pb.MsgHeartbeatResp {
					beats++
				}
				return p.link.from == 1 && p.kind == pb.MsgApp
			}
			if barrier {
				m.drop = drop
			}
			old := m.campaign()
			if barrier {
				if old.LeaderTerm() != 0 {
					t.Fatal("served before term barrier")
				}
			} else {
				m.drop = drop
				m.propose(old, "lost")
			}
			m.advance(32)
			if beats == 0 || old.raw.BasicStatus().RaftState != raft.StateLeader || old.progress.stopped() {
				t.Fatal("did not hold quorum by heartbeat")
			}
			m.check(1)
			next := m.successor()
			if !old.progress.stopped() {
				t.Fatal("old leader still connected")
			}
			m.propose(next, "healthy")
			m.drain()
			m.check(2, "healthy")
		})
	}
}
