package shared

import (
	"crypto/sha256"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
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
