package shared

import (
	"crypto/sha256"
	"encoding/binary"
	"io"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
)

const controlFrameLimit = 4096

// The outer frame is fixed width. A peer cannot request allocation of
// nested responses, an arbitrary entry list or an unbounded context.
type peerFrame struct {
	Type                                               pb.MessageType
	From, To, Term, LogTerm, Index, Commit, RejectHint uint64
	Reject                                             bool
	Context, Data                                      uint32
	EntryType                                          pb.EntryType
	EntryTerm, EntryIndex                              uint64
	Prepare, Ack                                       bool
}

func controlType(kind pb.MessageType) bool {
	switch kind {
	case pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgTimeoutNow:
		return true
	}
	return false
}

func (h peerFrame) validate(lane peerLane, from, to uint64) error {
	if h.From != from || h.To != to {
		return errPeerIdentity
	}
	size := uint64(binary.Size(h)) + uint64(h.Context) + uint64(h.Data)
	entry := h.EntryIndex != 0
	if !entry && (h.EntryTerm != 0 || h.EntryType != pb.EntryNormal) {
		return command.ErrFormat
	}
	if lane == controlPeer {
		if size > controlFrameLimit {
			return ErrFrameTooLarge
		}
		if !controlType(h.Type) || h.Prepare || h.Ack || entry || h.Data != 0 {
			return command.ErrFormat
		}
		if h.Term == 0 && (h.Type != pb.MsgAppResp || h.Reject || h.Context != sha256.Size) {
			return command.ErrFormat
		}
		return nil
	}
	if h.Context > controlFrameLimit || h.Data > maxAppendFrame {
		return ErrFrameTooLarge
	}
	if h.Ack {
		if h.Type != pb.MsgAppResp || h.Data != uint32(binary.Size(confirmation{})) || h.Context != 0 || entry || h.Prepare {
			return command.ErrFormat
		}
		return nil
	}
	if h.Type == pb.MsgSnap {
		if entry || h.Prepare || h.Term == 0 || h.Data > maxConfigBytes*3+1024 {
			return command.ErrFormat
		}
		return nil
	}
	if h.Type != pb.MsgApp {
		return command.ErrFormat
	}
	if h.Term == 0 {
		if h.Context != sha256.Size || h.Prepare || entry || h.Data == 0 {
			return command.ErrFormat
		}
		return nil
	}
	if !entry {
		if h.Prepare || h.Data != 0 {
			return command.ErrFormat
		}
		return nil
	}
	if h.EntryIndex != h.Index+1 || h.EntryTerm == 0 || h.EntryTerm > h.Term {
		return command.ErrFormat
	}
	switch h.EntryType {
	case pb.EntryNormal:
		if h.Data == 0 && !h.Prepare {
			return nil
		}
		if int(h.Data) != command.DescriptorSize() {
			return command.ErrFormat
		}
	case pb.EntryConfChangeV2:
		if h.Prepare || h.Data > maxConfigBytes {
			return command.ErrFormat
		}
	default:
		return command.ErrFormat
	}
	return nil
}

type peerPacket struct {
	header        peerFrame
	context, data []byte
	deadline      time.Time
}

func packetFor(m pb.Message, prepare bool, ack *confirmation) (peerPacket, error) {
	if len(m.Responses) > 0 || m.Vote != 0 || len(m.Entries) > 1 || len(m.Context) > controlFrameLimit {
		return peerPacket{}, command.ErrFormat
	}
	h := peerFrame{Type: m.Type, From: m.From, To: m.To, Term: m.Term, LogTerm: m.LogTerm, Index: m.Index, Commit: m.Commit, Reject: m.Reject, RejectHint: m.RejectHint, Context: uint32(len(m.Context)), Prepare: prepare}
	var data []byte
	var err error
	switch {
	case ack != nil:
		h.Ack = true
		data, err = binary.Append(nil, binary.BigEndian, *ack)
	case m.Snapshot != nil:
		if m.Type != pb.MsgSnap || len(m.Entries) != 0 || m.Snapshot.Size() > maxConfigBytes*3+1024 {
			return peerPacket{}, command.ErrFormat
		}
		data, err = m.Snapshot.Marshal()
	case len(m.Entries) == 1:
		e := m.Entries[0]
		h.EntryType, h.EntryTerm, h.EntryIndex = e.Type, e.Term, e.Index
		data = e.Data
	}
	if err != nil {
		return peerPacket{}, err
	}
	if len(data) > maxAppendFrame {
		return peerPacket{}, ErrFrameTooLarge
	}
	h.Data = uint32(len(data))
	return peerPacket{header: h, context: m.Context, data: data}, nil
}

func (p peerPacket) write(w io.Writer) error {
	if err := binary.Write(w, binary.BigEndian, p.header); err != nil {
		return err
	}
	for _, part := range [][]byte{p.context, p.data} {
		if len(part) > 0 {
			if _, err := w.Write(part); err != nil {
				return err
			}
		}
	}
	return nil
}

func readPeerFrame(r io.Reader, lane peerLane, from, to uint64) (peerEvent, error) {
	var h peerFrame
	if err := binary.Read(r, binary.BigEndian, &h); err != nil {
		return peerEvent{}, err
	}
	if err := h.validate(lane, from, to); err != nil {
		return peerEvent{}, err
	}
	m := pb.Message{Type: h.Type, From: h.From, To: h.To, Term: h.Term, LogTerm: h.LogTerm, Index: h.Index, Commit: h.Commit, Reject: h.Reject, RejectHint: h.RejectHint}
	if h.Context > 0 {
		m.Context = make([]byte, h.Context)
		if _, err := io.ReadFull(r, m.Context); err != nil {
			return peerEvent{}, err
		}
	}
	event := peerEvent{from: from, prepare: h.Prepare}
	if h.Ack {
		event.ack = new(confirmation)
		return event, binary.Read(r, binary.BigEndian, event.ack)
	}
	if h.Type == pb.MsgSnap || h.EntryIndex != 0 || h.Type == pb.MsgApp && h.Term == 0 {
		data := make([]byte, h.Data)
		if _, err := io.ReadFull(r, data); err != nil {
			return peerEvent{}, err
		}
		if h.Type == pb.MsgSnap {
			m.Snapshot = new(pb.Snapshot)
			if err := m.Snapshot.Unmarshal(data); err != nil {
				return peerEvent{}, err
			}
		} else {
			m.Entries = []pb.Entry{{Type: h.EntryType, Index: h.EntryIndex, Term: h.EntryTerm, Data: data}}
			if h.Term == 0 && m.Size() != maxAppendFrame {
				return peerEvent{}, command.ErrFormat
			}
		}
	}
	event.message = m
	return event, nil
}
