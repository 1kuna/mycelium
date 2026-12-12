package shared

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Raft's MaxSizePerMsg limits the sum of entry sizes, excludes headers
// and always permits the first entry. Bound the actual serialized frames
// so a recovery probe can exercise the largest send, even for a large job.
const (
	maxAppendFrame = 1 << 20
	// The existing 4 MiB in-flight budget is also a hard ceiling on
	// one encoded append. Reserve space for the Raft message and entry
	// headers at their widest IDs, terms and indexes before proposing.
	maxDecisionBytes  = 4 << 20
	appendHeaderBytes = 128
)

var ErrDecisionTooLarge = errors.New("shared: decision exceeds the encoded append limit")

// Term zero never enters Raft. For a fragmented append, Index is the byte
// offset, Commit the total length and Context the complete message digest.
// Recovery probes use the same framing with total zero.
func (n *Node) appendFrame(to uint64, token []byte, offset, total int, data []byte) pb.Message {
	part := data[:min(len(data), maxAppendFrame)]
	m := pb.Message{
		Type: pb.MsgApp, From: n.cfg.Member, To: to, Context: token,
		Index: uint64(offset), Commit: uint64(total), Entries: []pb.Entry{{Data: part}},
	}
	if excess := m.Size() - maxAppendFrame; excess > 0 {
		m.Entries[0].Data = part[:len(part)-excess]
	}
	return m
}

func (n *Node) sendParts(to uint64, data []byte) error {
	sum := sha256.Sum256(data)
	for offset := 0; offset < len(data); {
		if n.progress.stopped() {
			return ErrWithdrawn
		}
		part := n.appendFrame(to, sum[:], offset, len(data), data[offset:])
		if err := n.send(part); err != nil {
			return err
		}
		offset += len(part.Entries[0].Data)
	}
	return nil
}

// Retain at most one incomplete append, bounded by the commit deadline.
// Treat a gap, reorder or competing transfer as packet loss. Raft retries
// the original message. Never acknowledge or step a partial append.
type partialAppend struct {
	from, total uint64
	sum, data   []byte
	until       time.Time
}

func (n *Node) expirePartial(now time.Time) {
	if n.partial != nil && !now.Before(n.partial.until) {
		n.partial = nil
	}
}

func (n *Node) receivePart(m pb.Message) error {
	if m.Commit > maxDecisionBytes {
		return ErrDecisionTooLarge
	}
	if m.Commit <= maxAppendFrame || len(m.Context) != sha256.Size || len(m.Entries) != 1 ||
		len(m.Entries[0].Data) == 0 || m.Size() > maxAppendFrame {
		return errors.New("shared: invalid append frame")
	}
	now := n.cfg.Clock.Now()
	n.expirePartial(now)
	p := n.partial
	if p == nil || p.from != m.From || p.total != m.Commit || !bytes.Equal(p.sum, m.Context) {
		if m.Index != 0 {
			return nil
		}
		p = &partialAppend{from: m.From, total: m.Commit, sum: m.Context,
			data: make([]byte, 0, m.Commit), until: now.Add(n.cfg.CommitTimeout)}
		n.partial = p
	}
	if uint64(len(p.data)) != m.Index {
		// A duplicate first frame cannot renew the original deadline.
		return nil
	}
	part := m.Entries[0].Data
	if len(part) > cap(p.data)-len(p.data) {
		n.partial = nil
		return ErrDecisionTooLarge
	}
	p.data = append(p.data, part...)
	if uint64(len(p.data)) < p.total {
		return nil
	}
	n.partial = nil
	sum := sha256.Sum256(p.data)
	if !bytes.Equal(sum[:], p.sum) {
		return errors.New("shared: corrupt append")
	}
	var msg pb.Message
	if err := msg.Unmarshal(p.data); err != nil {
		return err
	}
	if msg.From != p.from || msg.To != n.cfg.Member || msg.Type != pb.MsgApp || msg.Term == 0 {
		return errors.New("shared: invalid reassembled append")
	}
	return n.stepPeer(msg)
}
