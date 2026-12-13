package shared

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// Only the owner calls RawNode. A completed bulk transfer carries the
// immutable entry and connection identity observed at the start of sync.
type commandOwner struct {
	member  *preparedMember
	log     *logStore
	raw     *raft.RawNode
	pending *reservation
	lanes   map[uint64]*bulkLane
}

func newCommandOwner(ctx context.Context, id uint64, log *logStore, m *preparedMember) (*commandOwner, error) {
	if log.segments == nil || m.files != log.segments || m.replay == nil {
		return nil, ErrInvalidBootstrap
	}
	if err := log.recoverApplied(ctx, m.data); err != nil {
		return nil, err
	}
	return makeCommandOwner(id, log, m, log, false)
}

func makeCommandOwner(id uint64, log *logStore, m *preparedMember, storage raft.Storage, async bool) (*commandOwner, error) {
	config := &raft.Config{
		ID: id, Storage: storage, AsyncStorageWrites: async, Applied: m.data.Current().Index,
		HeartbeatTick: 1, ElectionTick: 10, PreVote: true, CheckQuorum: true, StepDownOnRemoval: true,
		DisableProposalForwarding: true, ReadOnlyOption: raft.ReadOnlySafe,
		// Raft always permits the first entry, including the largest descriptor.
		MaxSizePerMsg: 1, MaxInflightBytes: maxDecisionBytes, MaxInflightMsgs: 1,
		MaxCommittedSizePerReady: maxDecisionBytes, MaxUncommittedEntriesSize: maxDecisionBytes,
	}
	if async {
		config.MaxCommittedSizePerReady = 1
	}
	node, err := raft.NewRawNode(config)
	if err != nil {
		return nil, err
	}
	return &commandOwner{member: m, log: log, raw: node, lanes: make(map[uint64]*bulkLane)}, nil
}

func (o *commandOwner) reserve(descriptor []byte) error {
	status := o.raw.BasicStatus()
	root := o.member.data.Current()
	if o.pending != nil || status.RaftState != raft.StateLeader || status.Term != root.Term || root.Index != o.log.last || status.Commit != root.Index {
		return ErrUnavailable
	}
	r, err := reservePosition(root, status.ID, status.Term, o.log.conf, descriptor)
	if err != nil {
		return err
	}
	o.pending = r
	return nil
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

func (o *commandOwner) orderPinned(pin *segmentPin, fence func() error) error {
	r := o.pending
	status := o.raw.BasicStatus()
	if r == nil || status.RaftState != raft.StateLeader || status.Commit != o.log.last || pin == nil || pin.owner != o.member.files || pin.name != segmentName(r.descriptor) {
		return ErrUnavailable
	}
	return r.propose(status.Term, o.log.last, fence, o.raw.Propose)
}

func (o *commandOwner) abandon() error {
	r := o.pending
	status := o.raw.BasicStatus()
	if r == nil || status.RaftState != raft.StateLeader || status.Term != r.want.Term || o.log.last+1 != r.want.Index {
		return ErrUnavailable
	}
	r.resolved = true
	return o.raw.Propose(nil)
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

// Before stepping an append, require the exact completed transfer from
// the current lane. A staging acknowledgement is never a Raft response.
func (o *commandOwner) append(msg pb.Message, id transferID, pin *segmentPin) error {
	if msg.Type != pb.MsgApp || len(msg.Entries) != 1 || pin == nil || pin.owner != o.member.files {
		return command.ErrFormat
	}
	e := msg.Entries[0]
	status := o.raw.BasicStatus()
	lane := o.lanes[id.From]
	if lane == nil || lane.id != id || lane.pin != pin || pin.transfer != id || !id.matches(e) || msg.Term != id.SendingTerm || msg.Term < status.Term || msg.From != id.From || msg.To != id.To || msg.To != status.ID ||
		msg.Index != id.PreviousIndex || msg.LogTerm != id.PreviousTerm || id.Cluster != o.member.data.Current().Cluster || pin.name != segmentName(e.Data) {
		return command.ErrIntegrity
	}
	return o.raw.Step(msg)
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

// Only authenticated connection state can supply boot and incarnation.
// Cross-check every other field before reserving a bulk buffer.
func transferFor(cluster, boot, connection [16]byte, msg pb.Message) (transferID, error) {
	if msg.Type != pb.MsgApp || len(msg.Entries) != 1 {
		return transferID{}, command.ErrFormat
	}
	e := msg.Entries[0]
	in, _, err := command.Inspect(e.Data)
	if err != nil {
		return transferID{}, err
	}
	length, err := in.SegmentSize()
	if err != nil {
		return transferID{}, err
	}
	id := transferID{Cluster: cluster, Boot: boot, Connection: connection, From: msg.From, To: msg.To, SendingTerm: msg.Term,
		PreviousIndex: msg.Index, PreviousTerm: msg.LogTerm, Index: e.Index, Term: e.Term, Length: length, Descriptor: sha256.Sum256(e.Data)}
	if !id.matches(e) {
		return transferID{}, command.ErrIntegrity
	}
	return id, nil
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

// One immutable staged handle per peer. A reconnect discards the handle
// even if the new connection is about to send the same descriptor.
type bulkLane struct {
	boot, connection [16]byte
	id               transferID
	pin              *segmentPin
}

func (l *bulkLane) release() error {
	if l.pin == nil {
		return nil
	}
	pin := l.pin
	l.pin = nil
	return pin.Close()
}

func (o *commandOwner) connect(peer uint64, boot, connection [16]byte) *bulkLane {
	if previous := o.lanes[peer]; previous != nil {
		previous.release()
	}
	l := &bulkLane{boot: boot, connection: connection}
	o.lanes[peer] = l
	return l
}

func (o *commandOwner) disconnect() {
	for peer, l := range o.lanes {
		l.release()
		delete(o.lanes, peer)
	}
}

func (o *commandOwner) staged(id transferID, pin *segmentPin) error {
	lane := o.lanes[id.From]
	status := o.raw.BasicStatus()
	if pin == nil {
		return command.ErrIntegrity
	}
	if lane == nil || lane.boot != id.Boot || lane.connection != id.Connection || id.Cluster != o.member.data.Current().Cluster || id.To != status.ID ||
		id.SendingTerm < status.Term || pin.transfer != id || pin.owner != o.member.files {
		pin.Close()
		return command.ErrIntegrity
	}
	if err := lane.release(); err != nil {
		pin.Close()
		return err
	}
	lane.id, lane.pin = id, pin
	return nil
}

func (o *commandOwner) releaseDurable(entries []pb.Entry) error {
	for _, entry := range entries {
		for _, lane := range o.lanes {
			if lane.pin != nil && lane.id.Index == entry.Index && lane.id.Term <= entry.Term {
				if err := lane.release(); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// Check both when starting validation and when returning its completion.
// An execution finishing after a disconnect can retain its private pin,
// but cannot produce a confirmation for the replacement connection.
func (o *commandOwner) canValidate(id transferID, entry pb.Entry) error {
	lane := o.lanes[id.From]
	status := o.raw.BasicStatus()
	base := o.member.data.Current()
	if lane == nil || lane.pin == nil || lane.id != id || !id.matches(entry) ||
		status.Lead != id.From || status.Term != id.SendingTerm || entry.Term != status.Term ||
		base.Term != status.Term || base.Index != status.Commit || base.Index != o.log.last || base.Index != id.PreviousIndex {
		return ErrUnavailable
	}
	return nil
}
