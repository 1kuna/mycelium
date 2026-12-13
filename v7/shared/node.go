package shared

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/memberfs"
	"mycelium/v7/store"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// Transport owns a single incarnation. Send enqueues without waiting for a
// peer. Disconnect must concurrently suppress queued and future sends.
type Transport interface {
	Send(to uint64, data []byte)
	Disconnect()
}

type Config struct {
	store.ReplicaID
	Clock contract.Clock
	Transport
	LocalTimeout, CommitTimeout time.Duration
	// Applied is recovered from the state machine. Apply must persist the
	// supplied index with its effects, including empty term barriers.
	Applied uint64
	Apply   func(pb.Entry) error
}

var (
	ErrUnavailable   = errors.New("shared: no ready leader for that term")
	ErrWithdrawn     = errors.New("shared: member withdrawn")
	ErrFrameTooLarge = errors.New("shared: oversized peer frame")
)

// Node has one owner for all Raft calls. The progress watchdog runs
// independently and can disconnect even a blocked owner.
type Node struct {
	cfg         Config
	raw         *raft.RawNode
	log         *logStore
	queue       *queueState
	applied     uint64
	appliedTerm uint64
	progress    progress
	boot        uint64
	counter     uint64
	rejoining   bool
	probe       []byte
	probeUntil  time.Time
	partial     *partialAppend
}

func Open(path string, cfg Config) (*Node, error) {
	root, err := memberfs.OpenLog(path)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	name := filepath.Base(path)
	if err := withBootstrapLock(root, name, (*os.File).Sync, nil); err != nil {
		return nil, err
	}
	return openNode(root, name, cfg, 0)
}

// OpenQueue recovers a bound queue from its own applied position. The log
// must contain that exact committed position before suffix replay starts.
func OpenQueue(path, queuePath string, cfg Config) (*Node, error) {
	if queuePath == "" {
		return nil, errors.New("shared: missing queue path")
	}
	if cfg.Applied != 0 || cfg.Apply != nil {
		return nil, errors.New("shared: queue supplies its own state machine")
	}
	roots, err := (memberfs.Paths{Log: path, Queue: queuePath}).Open()
	if err != nil {
		return nil, err
	}
	defer roots.Close()
	name := filepath.Base(path)
	if err := withBootstrapLock(roots.Log, name, (*os.File).Sync, nil); err != nil {
		return nil, err
	}
	db, pos, err := store.OpenReplicaAt(roots.Queue, filepath.Base(queuePath), cfg.ReplicaID, cfg.Clock)
	if err != nil {
		return nil, err
	}
	q := &queueState{DB: db}
	cfg.Applied, cfg.Apply = pos.Index, q.apply
	n, err := openNode(roots.Log, name, cfg, pos.Term)
	if err != nil {
		db.Close()
		return nil, err
	}
	n.queue = q
	return n, nil
}

func openNode(root *os.Root, name string, cfg Config, appliedTerm uint64) (*Node, error) {
	if cfg.Apply == nil || cfg.Clock == nil || cfg.Transport == nil || cfg.LocalTimeout <= 0 || cfg.CommitTimeout <= 0 {
		return nil, errors.New("shared: incomplete member configuration")
	}
	log, err := openLogAt(root, name, cfg.ReplicaID)
	if err != nil {
		return nil, err
	}
	if cfg.Applied < Genesis || cfg.Applied > log.hard.Commit {
		log.db.Close()
		return nil, errors.New("shared: invalid applied index")
	}
	if appliedTerm != 0 {
		term, err := log.Term(cfg.Applied)
		if err != nil || term != appliedTerm {
			log.db.Close()
			return nil, errors.New("shared: applied term does not match log")
		}
	}
	raw, err := raft.NewRawNode(&raft.Config{
		ID: cfg.Member, Storage: log, Applied: cfg.Applied,
		HeartbeatTick: 1, ElectionTick: 10, PreVote: true, CheckQuorum: true,
		StepDownOnRemoval: true, DisableProposalForwarding: true, ReadOnlyOption: raft.ReadOnlySafe,
		MaxSizePerMsg: maxAppendFrame, MaxInflightBytes: maxChunkBytes, MaxInflightMsgs: 16,
		MaxCommittedSizePerReady: maxDecisionBytes, MaxUncommittedEntriesSize: maxDecisionBytes,
	})
	if err != nil {
		log.db.Close()
		return nil, err
	}
	n := &Node{cfg: cfg, raw: raw, log: log, applied: cfg.Applied, appliedTerm: appliedTerm}
	n.progress.start(cfg)
	if err := n.run(n.beginBoot); err != nil {
		n.Close()
		return nil, err
	}
	return n, nil
}

func (n *Node) Close() error {
	n.progress.withdraw()
	if n.queue != nil {
		return errors.Join(n.queue.Close(), n.log.db.Close())
	}
	return n.log.db.Close()
}

func (n *Node) Tick() error {
	return n.run(func() error {
		now := n.cfg.Clock.Now()
		n.expirePartial(now)
		if n.queue != nil {
			n.queue.expire(now)
		}
		if n.rejoining {
			// Age the follower's leader lease so it can vote for a
			// successor, without triggering a local election.
			n.raw.TickQuiesced()
			return n.probeVoters()
		}
		n.raw.Tick()
		return nil
	})
}

func (n *Node) Campaign() error {
	if n.rejoining || !slices.Contains(n.log.conf.Voters, n.cfg.Member) {
		return ErrUnavailable
	}
	return n.run(n.raw.Campaign)
}

// Step receives a message from an authenticated peer of this cluster.
// Proposals enter only through the local writer.
func (n *Node) Step(from uint64, data []byte) error {
	if len(data) > maxAppendFrame {
		return ErrFrameTooLarge
	}
	var m pb.Message
	if err := m.Unmarshal(data); err != nil {
		return err
	}
	conf := n.log.conf
	if m.To != n.cfg.Member || m.From != from || from == m.To ||
		!slices.Contains(conf.Voters, from) && !slices.Contains(conf.Learners, from) {
		return errors.New("shared: invalid peer address")
	}
	if m.Term == 0 {
		if m.Type == pb.MsgApp && m.Commit > 0 {
			return n.run(func() error { return n.receivePart(m) })
		}
		return n.run(func() error { return n.handleProbe(m) })
	}
	switch m.Type {
	case pb.MsgApp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgHeartbeat, pb.MsgHeartbeatResp:
	default:
		return errors.New("shared: unsupported peer message")
	}
	return n.run(func() error { return n.raw.Step(m) })
}

// LeaderTerm gates proposal admission on local apply of the new-term
// barrier. It does not authorize reads or acknowledge outstanding proposals.
func (n *Node) LeaderTerm() uint64 {
	status := n.raw.BasicStatus()
	if status.RaftState == raft.StateLeader && n.appliedTerm == status.Term && !n.progress.stopped() {
		return status.Term
	}
	return 0
}

// Propose reports admission only on a custom state machine. Queue nodes
// accept writes only through Write, which binds a request and receipt.
func (n *Node) Propose(term uint64, data []byte) error {
	if n.queue != nil {
		return ErrUnavailable
	}
	return n.run(func() error { return n.order(term, data) })
}

func (n *Node) order(term uint64, data []byte) error {
	if term == 0 || term != n.LeaderTerm() || len(data) == 0 || n.log.last != n.log.hard.Commit {
		return ErrUnavailable
	}
	if len(data) > maxDecisionBytes-appendHeaderBytes {
		return ErrDecisionTooLarge
	}
	if n.queue == nil {
		// Custom callers own their buffers. PrepareDecision already
		// returned an immutable, privately owned entry.
		data = bytes.Clone(data)
	}
	return n.raw.Propose(data)
}

func (n *Node) run(step func() error) error {
	if err := n.progress.begin(); err != nil {
		return err
	}
	defer n.progress.end()
	if err := step(); err != nil {
		return err
	}
	for n.raw.HasReady() {
		rd := n.raw.Ready()
		if err := n.handle(rd); err != nil {
			n.progress.withdraw()
			return err
		}
		n.raw.Advance(rd)
		if n.queue != nil {
			n.advanceRequest(rd.ReadStates)
		}
	}
	if n.progress.stopped() {
		return ErrWithdrawn
	}
	return nil
}

func (n *Node) handle(rd raft.Ready) error {
	if n.raw.BasicStatus().RaftState != raft.StateLeader {
		n.progress.stepDown()
		if n.queue != nil {
			n.queue.stepDown()
		}
	} else if len(rd.Entries) > 0 {
		n.progress.proposed(rd.Entries[0].Index)
	}
	if err := n.log.persist(rd); err != nil {
		return err
	}
	if n.progress.stopped() {
		return ErrWithdrawn
	}
	n.progress.committed(n.log.hard.Commit)
	for _, msg := range rd.Messages {
		if err := n.send(msg); err != nil {
			return err
		}
	}
	for _, entry := range rd.CommittedEntries {
		if entry.Index != n.applied+1 || entry.Index > n.log.hard.Commit || entry.Type != pb.EntryNormal {
			return errors.New("shared: invalid committed sequence")
		}
		if err := n.cfg.Apply(entry); err != nil {
			return err
		}
		if n.progress.stopped() {
			return ErrWithdrawn
		}
		if n.queue != nil {
			if err := n.queue.publish(entry); err != nil {
				return err
			}
		}
		n.applied, n.appliedTerm = entry.Index, entry.Term
	}
	return nil
}

func (n *Node) send(msg pb.Message) error {
	if msg.Type == pb.MsgApp && msg.Size() > maxDecisionBytes {
		return ErrDecisionTooLarge
	}
	// Raft permits one entry larger than MaxSizePerMsg. Keep its immutable
	// data separate so protobuf never copies the full decision per peer.
	if msg.Type == pb.MsgApp && msg.Term != 0 && len(msg.Entries) == 1 && len(msg.Entries[0].Data) > maxAppendFrame {
		entry := msg.Entries[0]
		data := entry.Data
		entry.Data = nil
		msg.Entries = []pb.Entry{entry}
		header, err := msg.Marshal()
		if err != nil {
			return err
		}
		if len(header) > appendHeaderBytes {
			return ErrDecisionTooLarge
		}
		return n.sendParts(msg.To, header, data)
	}
	data, err := msg.Marshal()
	if err != nil {
		return err
	}
	if msg.Type == pb.MsgApp && len(data) > maxAppendFrame {
		if msg.Term == 0 {
			return ErrFrameTooLarge
		}
		return n.sendParts(msg.To, nil, data)
	}
	n.cfg.Send(msg.To, data)
	return nil
}
